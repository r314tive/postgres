/*-------------------------------------------------------------------------
 *
 * explain_waits.c
 *    Sampled wait reporting for EXPLAIN ANALYZE.
 *
 * Copyright (c) 2026, PostgreSQL Global Development Group
 *
 * src/backend/commands/explain_waits.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"


#include "access/parallel.h"
#include "commands/explain_format.h"
#include "commands/explain_state.h"
#include "commands/explain_waits.h"
#include "executor/execContextProfile.h"
#include "executor/execdesc.h"
#include "executor/execWaitSample.h"
#include "nodes/execnodes.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"
#include "utils/wait_event.h"

#define EXPLAIN_WAIT_CONTEXTS 4096
#define EXPLAIN_WAIT_SAMPLES 8192

typedef struct WaitNodeKey
{
	uint64		execution_id;
	int			node_id;
} WaitNodeKey;

typedef struct WaitCountKey
{
	WaitNodeKey node;
	uint32		wait_event;
} WaitCountKey;

typedef struct WaitCountEntry
{
	WaitCountKey key;
	uint64		exclusive;
	struct WaitCountEntry *next;
} WaitCountEntry;

typedef struct WaitCounts
{
	uint64		exclusive;
	uint32		event_count;
	WaitCountEntry *events;
} WaitCounts;

typedef struct WaitNodeEntry
{
	WaitNodeKey key;
	WaitCounts	counts;
} WaitNodeEntry;

typedef struct WaitEventEntry
{
	uint32		wait_event;
	uint64		count;
} WaitEventEntry;

typedef struct WaitPopulation
{
	uint32		retained;
	uint64		unknown;
	uint64		inactive;
	uint64		unavailable;
	uint64		node_samples;
	uint64		phase_samples;
	WaitCounts	phases[EXEC_CONTEXT_PHASE_COUNT];
	HTAB	   *nodes;
	HTAB	   *counts;
	HTAB	   *events;
} WaitPopulation;

struct ExplainWaitState
{
	MemoryContext arena;
	ExecContextProfileRequest *request;
	ExecWaitSampler *sampler;
	uint64		root_execution_id;
	bool		stopped;
	WaitPopulation *population;
};

static bool
node_descriptor(const ExecContextProfileDescriptor *descriptor)
{
	return descriptor->plan_node_id >= 0 && descriptor->node_tag != T_Invalid &&
		(descriptor->phase == EXEC_CONTEXT_PHASE_TUPLE ||
		 descriptor->phase == EXEC_CONTEXT_PHASE_MULTI ||
		 descriptor->phase == EXEC_CONTEXT_PHASE_RESCAN);
}

static HTAB *
wait_hash(const char *name, Size keysize, Size entrysize, MemoryContext context)
{
	HASHCTL		ctl;

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = keysize;
	ctl.entrysize = entrysize;
	ctl.hcxt = context;
	return hash_create(name, 128, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
}

static void
count_bucket(WaitPopulation *population, const WaitNodeKey *key,
			 WaitCounts *counts, uint32 wait_event, uint32 weight)
{
	WaitCountKey countkey;
	WaitCountEntry *count;
	bool		found;

	memset(&countkey, 0, sizeof(countkey));
	countkey.node = *key;
	countkey.wait_event = wait_event;
	count = hash_search(population->counts, &countkey, HASH_ENTER, &found);
	if (!found)
	{
		count->exclusive = 0;
		count->next = counts->events;
		counts->events = count;
		counts->event_count++;
	}
	counts->exclusive += weight;
	count->exclusive += weight;
}

static void
count_node(WaitPopulation *population,
		   const ExecContextProfileDescriptor *descriptor, uint32 wait_event, uint32 weight)
{
	WaitNodeKey key;
	WaitNodeEntry *node;
	bool		found;

	memset(&key, 0, sizeof(key));
	key.execution_id = descriptor->execution_id;
	key.node_id = descriptor->plan_node_id;
	node = hash_search(population->nodes, &key, HASH_ENTER, &found);
	if (!found)
		memset(&node->counts, 0, sizeof(node->counts));
	count_bucket(population, &key, &node->counts, wait_event, weight);
	population->node_samples += weight;
}

static void
count_phase(WaitPopulation *population, ExecContextProfilePhase phase,
			uint32 wait_event, uint32 weight)
{
	WaitNodeKey key;

	/* Execution zero is reserved here for non-node phase event buckets. */
	memset(&key, 0, sizeof(key));
	key.node_id = phase;
	count_bucket(population, &key, &population->phases[phase], wait_event, weight);
	population->phase_samples += weight;
}

/* No signal handler reads these tables. Aggregate only stopped scalar tokens. */
static WaitPopulation *
aggregate_population(MemoryContext context, ExecContextProfileRequest *request,
					 uint64 root_execution_id,
					 const ExecWaitSample *samples, uint32 rows, uint32 retained)
{
	WaitPopulation *population;

	Assert(root_execution_id != 0);
	population = MemoryContextAllocZero(context, sizeof(*population));
	population->retained = retained;
	population->nodes = wait_hash("EXPLAIN wait nodes", sizeof(WaitNodeKey),
								  sizeof(WaitNodeEntry), context);
	population->counts = wait_hash("EXPLAIN wait attribution events", sizeof(WaitCountKey),
								   sizeof(WaitCountEntry), context);
	population->events = wait_hash("EXPLAIN wait events", sizeof(uint32),
								   sizeof(WaitEventEntry), context);
	for (uint32 i = 0; i < rows; i++)
	{
		const ExecWaitSample *sample = &samples[i];
		uint32		token = sample->context;
		uint32		weight = 1;
		const ExecContextProfileDescriptor *descriptor;
		WaitEventEntry *event;
		bool		found;

		/* STOP verified the sum before exposing these rows. */
		if (rows < retained)
		{
			weight = (token >> 16) + 1U;
			token &= 0xffffU;
		}
		event = hash_search(population->events, &sample->wait_event, HASH_ENTER, &found);
		if (!found)
			event->count = 0;
		event->count += weight;
		if (token == EXEC_CONTEXT_TOKEN_INACTIVE)
		{
			population->inactive += weight;
			continue;
		}
		if (token == EXEC_CONTEXT_TOKEN_UNKNOWN)
		{
			population->unknown += weight;
			continue;
		}
		if (token > request->used)
		{
			population->unavailable += weight;
			continue;
		}
		descriptor = &request->descriptors[token];
		if (descriptor->token != (sig_atomic_t) token ||
			descriptor->execution_id != root_execution_id)
		{
			/* Never infer a parent from a foreign or malformed identity. */
			population->unavailable += weight;
			continue;
		}
		if (node_descriptor(descriptor))
			count_node(population, descriptor, sample->wait_event, weight);
		else if (descriptor->node_tag == T_Invalid &&
				 descriptor->plan_node_id == 0 &&
				 (descriptor->phase == EXEC_CONTEXT_PHASE_RUN ||
				  descriptor->phase == EXEC_CONTEXT_PHASE_FINISH))
			count_phase(population, descriptor->phase, sample->wait_event, weight);
		else
			population->unavailable += weight;
	}
	Assert(population->node_samples + population->phase_samples +
		   population->unknown + population->inactive + population->unavailable == retained);
	return population;
}

ExplainWaitState *
ExplainWaitCreate(MemoryContext parent, QueryDesc *root)
{
	MemoryContext arena;
	MemoryContext oldcontext = CurrentMemoryContext;
	ExplainWaitState *state;

	if (root == NULL || root->plannedstmt == NULL || root->estate != NULL)
		elog(ERROR, "EXPLAIN waits requires an unstarted root executor");
	if (root->plannedstmt->parallelModeNeeded)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("EXPLAIN with WAITS requires a serial plan")));
	if (ActiveExecContextProfile != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("nested EXPLAIN with WAITS is not supported")));
	if (IsParallelWorker())
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("EXPLAIN with WAITS cannot be started in a parallel worker")));
	arena = AllocSetContextCreate(parent, "EXPLAIN waits", ALLOCSET_DEFAULT_SIZES);
	state = MemoryContextAllocZero(arena, sizeof(*state));
	state->arena = arena;
	PG_TRY();
	{
		state->request = ExecContextProfileCreate(arena, EXPLAIN_WAIT_CONTEXTS);
		/* Bind ownership before ExecutorStart hooks can execute other SQL. */
		state->request->root_query_desc = root;
		ActiveExecContextProfile = state->request;
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(oldcontext);
		if (state->request != NULL)
			ExecContextProfileDetach(state->request);
		MemoryContextDelete(arena);
		PG_RE_THROW();
	}
	PG_END_TRY();
	return state;
}

void
ExplainWaitBeginExecution(ExplainWaitState *state, QueryDesc *queryDesc)
{
	Assert(state != NULL && state->sampler == NULL && !state->stopped);
	if (queryDesc != state->request->root_query_desc ||
		ExecContextProfileGetRequest(queryDesc->estate) != state->request)
		elog(ERROR, "EXPLAIN wait request is not attached to its root executor");
	if (queryDesc->plannedstmt->parallelModeNeeded)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("EXPLAIN with WAITS requires a serial plan")));
	state->root_execution_id = ExecContextProfileGetExecutionId(queryDesc->estate);
	if (state->root_execution_id == 0)
		elog(ERROR, "EXPLAIN wait root execution identity is unavailable");
	state->sampler = ExecWaitSamplerStart(state->arena, state->request,
										 EXPLAIN_WAIT_SAMPLES);
}

void
ExplainWaitStop(ExplainWaitState *state)
{
	if (state == NULL || state->stopped)
		return;
	if (state->sampler != NULL)
		ExecWaitSamplerStop(state->sampler);
	if (ActiveExecContextProfile == state->request)
		ActiveExecContextProfile = NULL;
	state->stopped = true;
}

void
ExplainWaitFinish(ExplainWaitState *state)
{
	if (state == NULL)
		return;
	ExplainWaitStop(state);
	ExecContextProfileDetach(state->request);
	MemoryContextDelete(state->arena);
}

void
ExplainWaitAbort(ExplainWaitState *state)
{
	ExplainWaitFinish(state);
}

static WaitPopulation *
root_population(ExplainWaitState *state)
{
	Assert(state->stopped && state->sampler != NULL);
	if (state->population == NULL)
	{
		const ExecWaitSample *samples;
		uint32		rows;

		samples = ExecWaitSamplerGetRows(state->sampler, &rows);
		state->population = aggregate_population(state->arena, state->request,
			state->root_execution_id, samples, rows,
			ExecWaitSamplerGetRetained(state->sampler));
	}
	return state->population;
}

static void
wait_open_group(const char *type, const char *label, bool labeled, ExplainState *es)
{
	ExplainOpenGroup(type, label, labeled, es);
	if (es->format == EXPLAIN_FORMAT_TEXT)
	{
		ExplainIndentText(es);
		appendStringInfo(es->str, "%s:\n", label != NULL ? label : type);
		es->indent++;
	}
}

static void
wait_close_group(const char *type, const char *label, bool labeled, ExplainState *es)
{
	if (es->format == EXPLAIN_FORMAT_TEXT)
		es->indent--;
	ExplainCloseGroup(type, label, labeled, es);
}

static const char *
wait_event_name(uint32 event)
{
	const char *name;

	if (event == 0)
		return "No wait event reported";
	name = pgstat_get_wait_event(event);
	return name != NULL ? name : "Unknown wait event";
}

static void
print_share(const char *label, uint64 count, uint32 retained, ExplainState *es)
{
	ExplainPropertyFloat(label, "%", retained ? 100.0 * count / retained : 0.0, 2, es);
}

static int
compare_counts(const void *a, const void *b)
{
	uint32		left = (*(WaitCountEntry *const *) a)->key.wait_event;
	uint32		right = (*(WaitCountEntry *const *) b)->key.wait_event;

	return (left > right) - (left < right);
}

static int
compare_events(const void *a, const void *b)
{
	uint32		left = (*(WaitEventEntry *const *) a)->wait_event;
	uint32		right = (*(WaitEventEntry *const *) b)->wait_event;

	return (left > right) - (left < right);
}

static void
print_counts(WaitPopulation *population, WaitCounts *counts, ExplainState *es)
{
	uint32		count = counts != NULL ? counts->event_count : 0;
	WaitCountEntry **events = count ? palloc_array(WaitCountEntry *, count) : NULL;
	uint32		i = 0;
	uint64		exclusive = counts != NULL ? counts->exclusive : 0;

	ExplainPropertyUInteger("Exclusive Samples", NULL, exclusive, es);
	print_share("Exclusive Sample Share", exclusive, population->retained, es);
	ExplainPropertyUInteger("Retained Samples", NULL, population->retained, es);
	if (counts != NULL)
		for (WaitCountEntry *entry = counts->events; entry != NULL; entry = entry->next)
			events[i++] = entry;
	Assert(i == count);
	if (count > 1)
		qsort(events, count, sizeof(*events), compare_counts);
	wait_open_group("Events", "Events", false, es);
	for (i = 0; i < count; i++)
	{
		WaitCountEntry *event = events[i];

		wait_open_group("Event", NULL, true, es);
		ExplainPropertyText("Wait Event", wait_event_name(event->key.wait_event), es);
		ExplainPropertyUInteger("Wait Event Code", NULL, event->key.wait_event, es);
		ExplainPropertyUInteger("Exclusive Samples", NULL, event->exclusive, es);
		print_share("Exclusive Sample Share", event->exclusive, population->retained, es);
		wait_close_group("Event", NULL, true, es);
	}
	wait_close_group("Events", "Events", false, es);
	if (events != NULL)
		pfree(events);
}

static void
print_population(WaitPopulation *population, ExplainState *es)
{
	HASH_SEQ_STATUS scan;
	WaitEventEntry *event;
	uint32		count = hash_get_num_entries(population->events);
	WaitEventEntry **events = count ? palloc_array(WaitEventEntry *, count) : NULL;
	uint32		i = 0;

	ExplainPropertyUInteger("Retained Samples", NULL, population->retained, es);
	ExplainPropertyUInteger("Node Samples", NULL, population->node_samples, es);
	ExplainPropertyUInteger("Phase Samples", NULL, population->phase_samples, es);
	ExplainPropertyUInteger("Unknown Context Samples", NULL, population->unknown, es);
	ExplainPropertyUInteger("Inactive Context Samples", NULL, population->inactive, es);
	ExplainPropertyUInteger("Unavailable Identity Samples", NULL, population->unavailable, es);
	hash_seq_init(&scan, population->events);
	while ((event = hash_seq_search(&scan)) != NULL)
		events[i++] = event;
	Assert(i == count);
	if (count > 1)
		qsort(events, count, sizeof(*events), compare_events);
	wait_open_group("Events", "Events", false, es);
	for (i = 0; i < count; i++)
	{
		event = events[i];
		wait_open_group("Event", NULL, true, es);
		ExplainPropertyText("Wait Event", wait_event_name(event->wait_event), es);
		ExplainPropertyUInteger("Wait Event Code", NULL, event->wait_event, es);
		ExplainPropertyUInteger("Samples", NULL, event->count, es);
		print_share("Sample Share", event->count, population->retained, es);
		wait_close_group("Event", NULL, true, es);
	}
	wait_close_group("Events", "Events", false, es);
	if (events != NULL)
		pfree(events);
}

static void
print_phases(WaitPopulation *population, ExplainState *es)
{
	wait_open_group("Non-Node-Phases", "Non-Node Phases", false, es);
	for (int phase = EXEC_CONTEXT_PHASE_RUN; phase <= EXEC_CONTEXT_PHASE_FINISH; phase++)
	{
		wait_open_group("Phase", NULL, true, es);
		ExplainPropertyText("Phase", ExecContextProfilePhaseName(phase), es);
		print_counts(population, &population->phases[phase], es);
		wait_close_group("Phase", NULL, true, es);
	}
	wait_close_group("Non-Node-Phases", "Non-Node Phases", false, es);
}

void
ExplainWaitPrintNode(ExplainWaitState *state, PlanState *planstate, ExplainState *es)
{
	WaitPopulation *population;
	WaitNodeKey key;
	WaitNodeEntry *node;

	if (state == NULL)
		return;
	population = root_population(state);
	memset(&key, 0, sizeof(key));
	key.execution_id = ExecContextProfileGetExecutionId(planstate->state);
	key.node_id = planstate->plan->plan_node_id;
	if (key.execution_id != state->root_execution_id)
		return;
	node = hash_search(population->nodes, &key, HASH_FIND, NULL);
	wait_open_group("Wait-Samples", "Wait Samples", true, es);
	ExplainPropertyUInteger("Execution ID", NULL, key.execution_id, es);
	ExplainPropertyInteger("Plan Node ID", NULL, key.node_id, es);
	print_counts(population, node != NULL ? &node->counts : NULL, es);
	wait_close_group("Wait-Samples", "Wait Samples", true, es);
}

void
ExplainWaitPrintSummary(ExplainWaitState *state, ExplainState *es)
{
	WaitPopulation *population;

	if (state == NULL)
		return;
	population = root_population(state);
	wait_open_group("Wait-Sampling", "Wait Sampling", true, es);
	ExplainPropertyText("Method", "External sampling with reservoir retention", es);
	ExplainPropertyText("Scope", "Serial root execution; nested executor calls, SPI plan operations and foreign cursors are unknown; parallel plans are rejected", es);
	ExplainPropertyText("Attribution", "Exclusive deepest active root node or non-node Run/Finish phase", es);
	ExplainPropertyText("Sample Share Basis", "All retained observations in this root capture", es);
	ExplainPropertyUInteger("Root Execution ID", NULL, state->root_execution_id, es);
	ExplainPropertyFloat("Capture Window", "ms", ExecWaitSamplerElapsedMs(state->sampler), 3, es);
	ExplainPropertyUInteger("Delivered Observations", NULL,
							ExecWaitSamplerGetDelivered(state->sampler), es);
	ExplainPropertyUInteger("Schedule Resets", NULL,
							ExecWaitSamplerGetScheduleResets(state->sampler), es);
	ExplainPropertyBool("Sampling Failed", ExecWaitSamplerFailed(state->sampler), es);
	ExplainPropertyUInteger("Context Capacity Overflows", NULL, state->request->overflow_count, es);
	ExplainPropertyUInteger("Invalid Context IDs", NULL, state->request->invalid_node_id_count, es);
	ExplainPropertyBool("Unsupported Contexts", state->request->unsupported_mask != 0, es);
	print_population(population, es);
	print_phases(population, es);
	wait_close_group("Wait-Sampling", "Wait Sampling", true, es);
}
