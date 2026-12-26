/*-------------------------------------------------------------------------
 *
 * explain_waits.h
 *    Sampled wait reporting for EXPLAIN ANALYZE.
 *
 * Copyright (c) 2026, PostgreSQL Global Development Group
 *
 * src/include/commands/explain_waits.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef EXPLAIN_WAITS_H
#define EXPLAIN_WAITS_H

#include "utils/palloc.h"

struct ExplainState;
struct PlanState;
struct QueryDesc;
typedef struct ExplainWaitState ExplainWaitState;

extern ExplainWaitState *ExplainWaitCreate(MemoryContext parent,
										 struct QueryDesc *root);
extern void ExplainWaitBeginExecution(ExplainWaitState *state,
									 struct QueryDesc *queryDesc);
extern void ExplainWaitStop(ExplainWaitState *state);
extern void ExplainWaitFinish(ExplainWaitState *state);
extern void ExplainWaitAbort(ExplainWaitState *state);
extern void ExplainWaitPrintNode(ExplainWaitState *state, struct PlanState *planstate,
								 struct ExplainState *es);
extern void ExplainWaitPrintSummary(ExplainWaitState *state, struct ExplainState *es);

#endif
