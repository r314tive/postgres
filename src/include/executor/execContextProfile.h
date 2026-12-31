/* Backend-local executor contexts for sampled wait reporting. */
#ifndef EXEC_CONTEXT_PROFILE_H
#define EXEC_CONTEXT_PROFILE_H

#include <setjmp.h>
#include <signal.h>

#include "nodes/nodes.h"
#include "utils/palloc.h"

struct EState;
struct Plan;
struct PlanState;
struct QueryDesc;

typedef enum ExecContextProfilePhase
{
	EXEC_CONTEXT_PHASE_UNKNOWN,
	EXEC_CONTEXT_PHASE_START,
	EXEC_CONTEXT_PHASE_RUN,
	EXEC_CONTEXT_PHASE_FINISH,
	EXEC_CONTEXT_PHASE_END,
	EXEC_CONTEXT_PHASE_TUPLE,
	EXEC_CONTEXT_PHASE_MULTI,
	EXEC_CONTEXT_PHASE_RESCAN,
	EXEC_CONTEXT_PHASE_COUNT
} ExecContextProfilePhase;

#define EXEC_CONTEXT_TOKEN_INACTIVE ((sig_atomic_t) 0)
#define EXEC_CONTEXT_TOKEN_UNKNOWN ((sig_atomic_t) 1)
#define EXEC_CONTEXT_UNSUPPORTED_ASYNC (1U << 0)
#define EXEC_CONTEXT_UNSUPPORTED_EPQ (1U << 1)
#define EXEC_CONTEXT_UNSUPPORTED_PARALLEL (1U << 2)
#define EXEC_CONTEXT_UNSUPPORTED_PLANNING (1U << 3)
#define EXEC_CONTEXT_UNSUPPORTED_UTILITY (1U << 4)
#define EXEC_CONTEXT_UNSUPPORTED_OTHER (1U << 5)

/* Immutable after registration; token zero has no descriptor. */
typedef struct ExecContextProfileDescriptor
{
	sig_atomic_t token;
	uint64		execution_id;
	int			plan_node_id;
	ExecContextProfilePhase phase;
	NodeTag		node_tag;
} ExecContextProfileDescriptor;

typedef struct ExecContextProfileState ExecContextProfileState;

typedef struct ExecContextProfileRequest
{
	/* One writer. Points to local_pair except during an active capture. */
	uint64     *pair;
	uint32		capacity;
	uint32		used;
	uint64		overflow_count;
	uint64		invalid_node_id_count;
	uint32		unsupported_mask;
	/* Backend mainline state; descriptors are read after capture stops. */
	/* Mainline-only root ownership; never followed by the sampler. */
	struct QueryDesc *root_query_desc;
	ExecContextProfileDescriptor *descriptors;
	uint64		next_execution_id;
	uint32		unknown_depth;
	bool		detached;
	ExecContextProfileState *states;
	MemoryContextCallback cleanup;
	/* Mainline only. A scope may outlive the memory context of its request. */
	uint64		request_id;
	struct ExecContextProfileRequest *next_live;
	uint64      local_pair;
} ExecContextProfileRequest;

/*
 * The word contains a complete snapshot, not a pointer or a guard for
 * another data structure. No cross-location synchronization is needed here.
 */
static inline sig_atomic_t
ExecContextProfileCurrentToken(const ExecContextProfileRequest *request)
{
	return (sig_atomic_t) (uint32) __atomic_load_n(request->pair, __ATOMIC_RELAXED);
}

extern void ExecContextProfileStartPublishing(ExecContextProfileRequest *request,
											 uint64 *slot);
extern void ExecContextProfileStopPublishing(void);

/* Current backend request, owned by one serial EXPLAIN execution. */
extern PGDLLIMPORT ExecContextProfileRequest *ActiveExecContextProfile;

/*
 * Avoid stacking exception handlers for an already masked recursive call.
 * The outer scope owns restoration.  UNKNOWN alone can also mean a missing
 * node, and a new reason must still be recorded in unsupported_mask.
 * Callers entering a scope explicitly must pair it with a restore, including
 * on ERROR.  A nested call cannot be relied on to repair an unbalanced scope.
 */
static inline bool
ExecContextProfileNeedsMask(uint32 mask)
{
	ExecContextProfileRequest *request = ActiveExecContextProfile;

	return request != NULL &&
		(request->unknown_depth == 0 || request->detached ||
		 ExecContextProfileCurrentToken(request) != EXEC_CONTEXT_TOKEN_UNKNOWN ||
		 (request->unsupported_mask & mask) != mask);
}

/* Saved values never reference an executor node or an unwound stack frame. */
typedef struct ExecContextProfileScope
{
	uint64		request_id;
	sig_atomic_t saved_token;
	uint32		saved_unknown_depth;
} ExecContextProfileScope;

/* Pop run, tuple and rescan scopes before unwinding their stack frames. */
typedef struct ExecContextProfileErrorScope
{
	ExecContextProfileScope saved;
	ExecContextProfileRequest *request;
	struct ExecContextProfileErrorScope *previous;
	sigjmp_buf *exception_target;
} ExecContextProfileErrorScope;

extern void ExecContextProfileGuardRun(ExecContextProfileRequest *request,
											ExecContextProfileErrorScope *scope);
extern void ExecContextProfileEnterNodeScope(struct PlanState *node,
											ExecContextProfilePhase phase,
											ExecContextProfileErrorScope *scope);
extern void ExecContextProfileRestoreNodeScope(ExecContextProfileErrorScope *scope);
/* Called immediately before jumping to an ERROR handler; cannot throw. */
extern void ExecContextProfileUnwind(sigjmp_buf *target);

extern ExecContextProfileRequest *ExecContextProfileCreate(MemoryContext context,
														 uint32 capacity);
/* Return the low half of the same single-copy snapshot used by the reader. */
extern sig_atomic_t ExecContextProfileSampleToken(ExecContextProfileRequest *request);
/* Drain the collector first. Surviving portals are detached, not destroyed. */
extern void ExecContextProfileDetach(ExecContextProfileRequest *request);
extern const ExecContextProfileDescriptor *ExecContextProfileGetDescriptor(
	ExecContextProfileRequest *request, sig_atomic_t token);
extern uint32 ExecContextProfileGetCount(ExecContextProfileRequest *request);
extern const char *ExecContextProfilePhaseName(ExecContextProfilePhase phase);
extern ExecContextProfileScope ExecContextProfileEnterInactive(
	ExecContextProfileRequest *request);
extern ExecContextProfileScope ExecContextProfileEnterUnknown(
	ExecContextProfileRequest *request, uint32 unsupported_mask);
extern void ExecContextProfileRestore(ExecContextProfileScope saved);

/* Executor integration; publication itself does not allocate. */
extern void ExecContextProfileInit(struct QueryDesc *queryDesc);
extern void ExecContextProfileRegisterNode(struct EState *estate,
											  struct Plan *plan);
extern ExecContextProfileRequest *ExecContextProfileGetRequest(struct EState *estate);
/* Zero means that this executor is not attached to a live profile. */
extern uint64 ExecContextProfileGetExecutionId(struct EState *estate);
extern ExecContextProfileScope ExecContextProfileEnterNode(struct PlanState *node,
														 ExecContextProfilePhase phase);
extern ExecContextProfileScope ExecContextProfileEnterPhase(ExecContextProfileState *state,
														  ExecContextProfilePhase phase);

#endif
