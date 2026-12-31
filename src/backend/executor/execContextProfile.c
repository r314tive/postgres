/* Backend-local numeric executor contexts for sampled wait reporting. */
#include "postgres.h"

#include "executor/execContextProfile.h"
#include "executor/execdesc.h"
#include "executor/executor.h"
#include "nodes/execnodes.h"
#include "port/atomics.h"
#include "utils/memutils.h"
#include "utils/wait_event.h"

#include "instrument_internal.h"
#include "rescan_internal.h"

ExecContextProfileRequest *ActiveExecContextProfile = NULL;

/* Only the executor follows this ERROR chain. */
static ExecContextProfileErrorScope *error_scopes;

/*
 * A callback can destroy the request arena before PG_FINALLY restores a
 * phase or mask. Value scopes cannot be invalidated in place. Give them a
 * backend-local identity that survives neither reset nor address reuse.
 * The sampler and the common tuple path never walk this list.
 */
static ExecContextProfileRequest *live_requests;
static uint64 last_request_id;

/* No caller retains the mapped address across executor callbacks. */
static ExecContextProfileRequest *publishing;

static inline uint64
context_pair(sig_atomic_t token)
{
	uint32      code = *(volatile uint32 *) my_wait_event_info;

	return ((uint64) code << 32) | (uint32) token;
}

/*
 * Transition of one self-contained object. An observer can see either
 * complete pair across a transition. It never follows a pointer from it.
 * Retain strong ordering at the capture boundaries in the sampler.
 */
static inline void
publish_context(ExecContextProfileRequest *request, sig_atomic_t token)
{
	__atomic_store_n(request->pair, context_pair(token), __ATOMIC_RELAXED);
}

/*
 * Slow scope operations can form long runs of UNKNOWN.  Repeated masks
 * still have separate nesting depth.  Elide only identical complete words.
 * On the ordinary tuple path successive owners are typically distinct.
 */
static inline void
publish_scope(ExecContextProfileRequest *request, sig_atomic_t token)
{
	uint64		value = context_pair(token);

	if (__atomic_load_n(request->pair, __ATOMIC_RELAXED) != value)
		__atomic_store_n(request->pair, value, __ATOMIC_RELAXED);
}

void
ExecContextProfileStartPublishing(ExecContextProfileRequest *request, uint64 *slot)
{
	Assert(publishing == NULL && obs_slot == NULL);
	Assert(request->pair == &request->local_pair);
	__atomic_store_n(slot, context_pair(ExecContextProfileCurrentToken(request)),
					 __ATOMIC_SEQ_CST);
	request->pair = slot;
	publishing = request;
	obs_slot = slot;
}

/* Return ownership to the request before the mapping can be recycled. */
static inline void
use_local_pair(ExecContextProfileRequest *request)
{
	request->local_pair = __atomic_load_n(request->pair, __ATOMIC_RELAXED);
	request->pair = &request->local_pair;
	publishing = NULL;
}

void
ExecContextProfileStopPublishing(void)
{
	obs_slot = NULL;
	if (publishing != NULL)
		use_local_pair(publishing);
}

/* Zero is unregistered; one invalidates all phases; otherwise a phase base. */
typedef sig_atomic_t ExecContextNodeTokens;

struct ExecContextProfileState
{
	ExecContextProfileRequest *request;
	EState	   *estate;
	uint64		execution_id;
	uint32		unsupported_mask;
	sig_atomic_t phases[EXEC_CONTEXT_PHASE_COUNT];
	ExecContextProfileState *previous;
	ExecContextProfileState *next;
	MemoryContextCallback cleanup;
	ExecContextNodeTokens nodes[FLEXIBLE_ARRAY_MEMBER];
};

static void
increment(uint64 *counter)
{
	if (*counter != PG_UINT64_MAX)
		++*counter;
}

static void
unlink_state(void *arg)
{
	ExecContextProfileState *state = arg;
	ExecContextProfileRequest *request = state->request;

	if (request == NULL)
		return;
	if (state->previous)
		state->previous->next = state->next;
	else
		request->states = state->next;
	if (state->next)
		state->next->previous = state->previous;
	state->request = NULL;
}

void
ExecContextProfileDetach(ExecContextProfileRequest *request)
{
	publish_context(request, EXEC_CONTEXT_TOKEN_INACTIVE);
	if (publishing == request)
		use_local_pair(request);
	/* The QueryDesc can outlive or be freed before a reset callback. */
	request->root_query_desc = NULL;
	if (ActiveExecContextProfile == request)
		ActiveExecContextProfile = NULL;
	request->detached = true;
	/* A surrounding catch may free the request before rethrowing the error. */
	for (ExecContextProfileErrorScope *scope = error_scopes;
		 scope != NULL; scope = scope->previous)
	{
		if (scope->request == request)
			scope->request = NULL;
	}
	while (request->states)
	{
		ExecContextProfileState *state = request->states;

		state->estate->es_context_profile = NULL;
		unlink_state(state);
	}
}

static void
cleanup_request(void *arg)
{
	ExecContextProfileRequest *request = arg;
	ExecContextProfileRequest **link = &live_requests;

	ExecContextProfileDetach(request);
	while (*link != request)
		link = &(*link)->next_live;
	*link = request->next_live;
}

ExecContextProfileRequest *
ExecContextProfileCreate(MemoryContext context, uint32 capacity)
{
	ExecContextProfileRequest *request;

	if (capacity < 1 || capacity > 1048576 || capacity > SIG_ATOMIC_MAX)
		elog(ERROR, "executor context capacity must be between 1 and 1048576");
	if (last_request_id == PG_UINT64_MAX)
		elog(ERROR, "executor context request ID exhausted");
	request = MemoryContextAllocZero(context, sizeof(*request));
	request->pair = &request->local_pair;
	request->capacity = capacity;
	request->descriptors = MemoryContextAllocZero(context,
													 (capacity + 1) * sizeof(*request->descriptors));
	request->used = 1;
	request->descriptors[1].token = EXEC_CONTEXT_TOKEN_UNKNOWN;
	request->descriptors[1].phase = EXEC_CONTEXT_PHASE_UNKNOWN;
	request->descriptors[1].node_tag = T_Invalid;
	request->cleanup.func = cleanup_request;
	request->cleanup.arg = request;
	MemoryContextRegisterResetCallback(context, &request->cleanup);
	request->request_id = ++last_request_id;
	request->next_live = live_requests;
	live_requests = request;
	return request;
}

sig_atomic_t
ExecContextProfileSampleToken(ExecContextProfileRequest *request)
{
	return ExecContextProfileCurrentToken(request);
}

static sig_atomic_t
register_token(ExecContextProfileState *state, int node_id,
			   ExecContextProfilePhase phase, NodeTag tag)
{
	ExecContextProfileRequest *request = state->request;
	ExecContextProfileDescriptor *descriptor;
	sig_atomic_t token;

	if (request->used == request->capacity || state->execution_id == 0)
	{
		increment(&request->overflow_count);
		return EXEC_CONTEXT_TOKEN_UNKNOWN;
	}
	token = (sig_atomic_t) (request->used + 1);
	descriptor = &request->descriptors[token];
	descriptor->token = token;
	descriptor->execution_id = state->execution_id;
	descriptor->plan_node_id = node_id;
	descriptor->phase = phase;
	descriptor->node_tag = tag;
	request->used++;
	return token;
}

void
ExecContextProfileInit(QueryDesc *queryDesc)
{
	ExecContextProfileRequest *request = ActiveExecContextProfile;
	EState	   *estate = queryDesc->estate;
	ExecContextProfileState *state;

	if (request == NULL || request->root_query_desc != queryDesc)
		return;
	Assert(!request->detached);
	/* Keep the mutable token table and its owner in a single allocation. */
	state = MemoryContextAllocZero(estate->es_query_cxt,
								   add_size(offsetof(ExecContextProfileState, nodes),
											mul_size(request->capacity + 1,
													 sizeof(ExecContextNodeTokens))));
	state->request = request;
	state->estate = estate;
	if (request->next_execution_id != PG_UINT64_MAX)
		state->execution_id = ++request->next_execution_id;
	if (queryDesc->plannedstmt->parallelModeNeeded)
		state->unsupported_mask |= EXEC_CONTEXT_UNSUPPORTED_PARALLEL;
	request->unsupported_mask |= state->unsupported_mask;
	for (int phase = EXEC_CONTEXT_PHASE_START; phase <= EXEC_CONTEXT_PHASE_END; phase++)
		state->phases[phase] = register_token(state, 0, phase, T_Invalid);
	state->next = request->states;
	if (state->next)
		state->next->previous = state;
	request->states = state;
	state->cleanup.func = unlink_state;
	state->cleanup.arg = state;
	MemoryContextRegisterResetCallback(estate->es_query_cxt, &state->cleanup);
	estate->es_context_profile = state;
}

void
ExecContextProfileRegisterNode(EState *estate, Plan *plan)
{
	ExecContextProfileState *state = estate->es_context_profile;
	ExecContextProfileRequest *request = state->request;
	int			id = plan->plan_node_id;
	ExecContextNodeTokens *entry;

	if (plan->async_capable)
	{
		state->unsupported_mask |= EXEC_CONTEXT_UNSUPPORTED_ASYNC;
		request->unsupported_mask |= EXEC_CONTEXT_UNSUPPORTED_ASYNC;
	}
	/* Planner node IDs start at zero; phase/tag distinguish non-node tokens. */
	if (id < 0 || id > request->capacity)
	{
		increment(&request->invalid_node_id_count);
		return;
	}
	entry = &state->nodes[id];
	if (*entry != 0)
	{
		increment(&request->invalid_node_id_count);
		*entry = EXEC_CONTEXT_TOKEN_UNKNOWN;
		return;
	}
	for (int i = 0; i < 3; i++)
	{
		sig_atomic_t token = register_token(state, id,
											   EXEC_CONTEXT_PHASE_TUPLE + i, nodeTag(plan));

		if (i == 0)
			*entry = token;
	}
}

ExecContextProfileRequest *
ExecContextProfileGetRequest(EState *estate)
{
	return estate && estate->es_context_profile ? estate->es_context_profile->request : NULL;
}

/* The numeric identity is useful to consumers that do not own this state. */
uint64
ExecContextProfileGetExecutionId(EState *estate)
{
	return estate && estate->es_context_profile ? estate->es_context_profile->execution_id : 0;
}

static ExecContextProfileScope
enter_token(ExecContextProfileRequest *request, sig_atomic_t token)
{
	ExecContextProfileScope saved = {request->request_id, ExecContextProfileCurrentToken(request), request->unknown_depth};

	if (request->unknown_depth)
		token = EXEC_CONTEXT_TOKEN_UNKNOWN;
	if (request->detached)
		token = EXEC_CONTEXT_TOKEN_INACTIVE;
	publish_scope(request, token);
	return saved;
}

ExecContextProfileScope
ExecContextProfileEnterInactive(ExecContextProfileRequest *request)
{
	if (request == NULL)
		return (ExecContextProfileScope) {0, 0, 0};
	return enter_token(request, EXEC_CONTEXT_TOKEN_INACTIVE);
}

ExecContextProfileScope
ExecContextProfileEnterUnknown(ExecContextProfileRequest *request, uint32 mask)
{
	ExecContextProfileScope saved;

	if (request == NULL)
		return (ExecContextProfileScope) {0, 0, 0};
	saved = enter_token(request, EXEC_CONTEXT_TOKEN_UNKNOWN);
	request->unknown_depth++;
	request->unsupported_mask |= mask;
	return saved;
}

ExecContextProfileScope
ExecContextProfileEnterPhase(ExecContextProfileState *state, ExecContextProfilePhase phase)
{
	if (state == NULL)
		return (ExecContextProfileScope) {0, 0, 0};
	if (state->unsupported_mask)
		return ExecContextProfileEnterUnknown(state->request, state->unsupported_mask);
	Assert(phase >= EXEC_CONTEXT_PHASE_START && phase <= EXEC_CONTEXT_PHASE_END);
	return enter_token(state->request, state->phases[phase]);
}

static inline sig_atomic_t
node_token(ExecContextProfileState *state, int id,
		   ExecContextProfilePhase phase)
{
	sig_atomic_t token = EXEC_CONTEXT_TOKEN_UNKNOWN;

	Assert(phase >= EXEC_CONTEXT_PHASE_TUPLE && phase <= EXEC_CONTEXT_PHASE_RESCAN);
	/* Capacity is capped at 2^20. Negative IDs fail the unsigned test. */
	if ((unsigned int) id <= state->request->capacity)
	{
		sig_atomic_t base = state->nodes[id];

		if (base > EXEC_CONTEXT_TOKEN_UNKNOWN)
		{
			sig_atomic_t candidate = base + phase - EXEC_CONTEXT_PHASE_TUPLE;

			/* A capacity failure leaves an immutable allocated prefix. */
			if (phase == EXEC_CONTEXT_PHASE_TUPLE || candidate <= state->request->used)
				token = candidate;
		}
	}
	return token;
}

ExecContextProfileScope
ExecContextProfileEnterNode(PlanState *node, ExecContextProfilePhase phase)
{
	ExecContextProfileState *state = node->state->es_context_profile;

	if (state->unsupported_mask)
		return ExecContextProfileEnterUnknown(state->request, state->unsupported_mask);
	return enter_token(state->request, node_token(state, node->plan->plan_node_id, phase));
}

/*
 * Every linked scope is popped either on normal return or in
 * pg_re_throw(), before the corresponding stack frame is abandoned.
 */
static inline void
link_scope(ExecContextProfileErrorScope *scope)
{
	scope->exception_target = PG_exception_stack;
	scope->previous = error_scopes;
	error_scopes = scope;
}

/*
 * The run's PG_FINALLY restores the previous phase.  Install a guard
 * inside its PG_TRY so even the first tuple has an enclosing owner for
 * this exception target.  No phase change or additional masking here.
 */
void
ExecContextProfileGuardRun(ExecContextProfileRequest *request,
						   ExecContextProfileErrorScope *scope)
{
	scope->request = request;
	scope->saved.request_id = request->request_id;
	scope->saved.saved_token = ExecContextProfileCurrentToken(request);
	scope->saved.saved_unknown_depth = request->unknown_depth;
	link_scope(scope);
}

/*
 * Tuple and rescan calls need no private exception handler. Save the handler
 * that encloses the call, so pg_re_throw can restore it before abandoning the
 * caller-owned scope. A handler installed inside the node leaves this scope
 * live, just as an error caught inside a PG_TRY-protected wrapper would.
 */
void
ExecContextProfileEnterNodeScope(PlanState *node, ExecContextProfilePhase phase,
								ExecContextProfileErrorScope *scope)
{
	scope->request = node->state->es_context_profile->request;
	scope->saved = ExecContextProfileEnterNode(node, phase);
	link_scope(scope);
}

void
ExecContextProfileRestoreNodeScope(ExecContextProfileErrorScope *scope)
{
	Assert(error_scopes == scope);
	error_scopes = scope->previous;
	if (scope->request)
		ExecContextProfileRestore(scope->saved);
}

/*
 * ERROR jumps are nested. Only scopes entered under this target are abandoned
 * by this jump; any scopes outside an intervening PG_TRY remain live until its
 * catch/finally finishes or rethrows to their own target. Pop before restoring
 * the request, without allocation, executor traversal, or error reporting.
 */
void
ExecContextProfileUnwind(sigjmp_buf *target)
{
	while (error_scopes != NULL && error_scopes->exception_target == target)
		ExecContextProfileRestoreNodeScope(error_scopes);
}

void
ExecContextProfileRestore(ExecContextProfileScope saved)
{
	ExecContextProfileRequest *request;

	if (saved.request_id == 0)
		return;
	for (request = live_requests; request; request = request->next_live)
	{
		if (request->request_id != saved.request_id)
			continue;

		request->unknown_depth = saved.saved_unknown_depth;
		pg_compiler_barrier();
		publish_scope(request, request->detached ?
			EXEC_CONTEXT_TOKEN_INACTIVE : saved.saved_token);
		return;
	}
	/* The request was already retired by its memory context callback. */
}

/*
 * Detached portals revert to ordinary dispatch.  A different handler or
 * request gets a new linked scope.  Keep its address out of the fast path.
 */
static pg_noinline TupleTableSlot *
ExecProcNodeProfileSlow(PlanState *node)
{
	ExecContextProfileState *state = node->state->es_context_profile;
	ExecContextProfileErrorScope scope;
	TupleTableSlot *result;

	if (state == NULL)
	{
		if (node->instrument)
			node->ExecProcNode = ExecProcNodeInstr;
		else
			node->ExecProcNode = node->ExecProcNodeReal;
		return node->ExecProcNode(node);
	}
	{
		ExecContextProfileRequest *request = state->request;
		uint32		depth = request->unknown_depth;
		uint32		mask = state->unsupported_mask;
		uint64		previous = __atomic_load_n(request->pair, __ATOMIC_RELAXED);
		sig_atomic_t token;
		uint64		value;

		Assert(!request->detached);
		/* A mask dominates any ID, even one missing from the map. */
		if (unlikely((depth | mask) != 0))
			token = EXEC_CONTEXT_TOKEN_UNKNOWN;
		else
			token = node_token(state, node->plan->plan_node_id,
							   EXEC_CONTEXT_PHASE_TUPLE);
		value = context_pair(token);
		scope.request = request;
		scope.saved.request_id = request->request_id;
		scope.saved.saved_token = (sig_atomic_t) (uint32) previous;
		scope.saved.saved_unknown_depth = depth;
		if (previous != value)
			__atomic_store_n(request->pair, value, __ATOMIC_RELAXED);
		/* Publish UNKNOWN before adding this frame's mask. */
		if (unlikely(mask != 0))
		{
			request->unknown_depth++;
			request->unsupported_mask |= mask;
		}
		link_scope(&scope);
	}
	result = node->instrument ? ExecProcNodeInstr(node) : node->ExecProcNodeReal(node);
	Assert(error_scopes == &scope);
	error_scopes = scope.previous;
	if (scope.request)
	{
		/* Do not use the pre-callback state or request. */
		Assert(scope.request->request_id == scope.saved.request_id);
		scope.request->unknown_depth = scope.saved.saved_unknown_depth;
		pg_compiler_barrier();
		publish_scope(scope.request, scope.saved.saved_token);
	}
	return result;
}

/*
 * The current handler discards all node calls made under it.  If
 * the head of the chain belongs to the same request and handler, restoring
 * its saved context has the same effect at the catch site as popping each
 * intermediate node scope.  Intervening handlers and other requests
 * still need their own linked scopes.
 */
static inline ExecContextProfileErrorScope *
try_enter_node(PlanState *node, ExecContextProfilePhase phase, sig_atomic_t *saved)
{
	ExecContextProfileState *state = node->state->es_context_profile;
	ExecContextProfileErrorScope *owner = error_scopes;
	ExecContextProfileRequest *request;
	sig_atomic_t saved_token;
	sig_atomic_t token;

	if (unlikely(!state || !owner))
		return NULL;
	/* Both comparisons are safe after the null checks above. */
	if (unlikely((owner->request != state->request) |
				 (owner->exception_target != PG_exception_stack)))
		return NULL;

	request = state->request;
	/*
	 * On a live request, entering a mask publishes UNKNOWN before
	 * incrementing the depth. Restoration reinstates the saved pair.
	 * UNKNOWN can also mean an unregistered node at depth zero, so
	 * only use the implication in one direction.
	 */
	saved_token = ExecContextProfileCurrentToken(request);
	if (unlikely((saved_token == EXEC_CONTEXT_TOKEN_UNKNOWN) |
				 (state->unsupported_mask != 0)))
		return NULL;

	Assert(!request->detached && request->unknown_depth == 0);
	token = node_token(state, node->plan->plan_node_id, phase);
	publish_context(request, token);
	*saved = saved_token;
	return owner;
}

static inline void
leave_node(ExecContextProfileErrorScope *owner, sig_atomic_t saved_token)
{
	ExecContextProfileRequest *request;

	/*
	 * Keep only the token. Never follow a request pointer
	 * saved across the callback.  Detach clears the linked owner's pointer
	 * before the request can be freed, even if its address is reused.
	 */
	Assert(error_scopes == owner);
	request = owner->request;
	if (request)
	{
		Assert(!request->detached);
		/* Even a callback that leaves a mask behind must restore depth. */
		request->unknown_depth = 0;
		pg_compiler_barrier();
		publish_context(request, saved_token);
	}
}

/*
 * Keep the common no-timer, no-WAL path in this frame. Dispatch the other
 * cases to the normal executor wrapper. Re-read the instrument pointer and
 * its flags on return, just as in ExecProcNodeInstrInline().
 */
static pg_always_inline TupleTableSlot *
profile_instrumented_node(PlanState *node)
{
	NodeInstrumentation *instr = node->instrument;
	TupleTableSlot *result;
	double		n;

	if (instr->instr.need_timer || instr->instr.need_walusage)
		return ExecProcNodeInstr(node);

	InstrStartInline(&instr->instr);
	result = node->ExecProcNodeReal(node);
	instr = node->instrument;
	n = TupIsNull(result) ? 0.0 : 1.0;
	if (unlikely(instr->instr.need_timer || instr->instr.need_walusage))
		InstrStopNode(instr, n);
	else
		InstrStopNodeInline(instr, n);

	return result;
}

TupleTableSlot *
ExecProcNodeProfile(PlanState *node)
{
	ExecContextProfileErrorScope *owner;
	TupleTableSlot *result;
	sig_atomic_t saved;

	owner = try_enter_node(node, EXEC_CONTEXT_PHASE_TUPLE, &saved);
	if (!owner)
		return ExecProcNodeProfileSlow(node);
	result = node->instrument ?
		profile_instrumented_node(node) : node->ExecProcNodeReal(node);

	leave_node(owner, saved);
	return result;
}

static pg_noinline void
ExecReScanProfileSlow(PlanState *node)
{
	ExecContextProfileErrorScope scope;

	ExecContextProfileEnterNodeScope(node, EXEC_CONTEXT_PHASE_RESCAN, &scope);
	ExecReScanImpl(node);
	ExecContextProfileRestoreNodeScope(&scope);
}

void
ExecReScanProfile(PlanState *node)
{
	ExecContextProfileErrorScope *owner;
	sig_atomic_t saved;

	owner = try_enter_node(node, EXEC_CONTEXT_PHASE_RESCAN, &saved);
	if (!owner)
	{
		ExecReScanProfileSlow(node);
		return;
	}
	ExecReScanImpl(node);
	leave_node(owner, saved);
}

const ExecContextProfileDescriptor *
ExecContextProfileGetDescriptor(ExecContextProfileRequest *request, sig_atomic_t token)
{
	return token > 0 && token <= request->used ? &request->descriptors[token] : NULL;
}

uint32
ExecContextProfileGetCount(ExecContextProfileRequest *request)
{
	return request->used;
}

const char *
ExecContextProfilePhaseName(ExecContextProfilePhase phase)
{
	static const char *const names[] =
	{"unknown", "start", "run", "finish", "end", "tuple", "multi", "rescan"};

	return phase >= 0 && phase < EXEC_CONTEXT_PHASE_COUNT ? names[phase] : "unknown";
}
