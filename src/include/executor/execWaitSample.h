/*-------------------------------------------------------------------------
 *
 * execWaitSample.h
 *    Sample reported wait events in the current executor context.
 *
 * Copyright (c) 2026, PostgreSQL Global Development Group
 *
 * src/include/executor/execWaitSample.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef EXEC_WAIT_SAMPLE_H
#define EXEC_WAIT_SAMPLE_H

#include "utils/palloc.h"

struct ExecContextProfileRequest;

#define EXEC_WAIT_SAMPLE_DEFAULT_CAPACITY 8192

typedef struct ExecWaitSample
{
	uint32		context;
	uint32		wait_event;
} ExecWaitSample;

typedef struct ExecWaitSampler ExecWaitSampler;

/* The context request must survive until Stop or context reset. */
extern ExecWaitSampler *ExecWaitSamplerStart(MemoryContext context,
											struct ExecContextProfileRequest *request, uint32 capacity);
extern void ExecWaitSamplerStop(ExecWaitSampler *state);

/* Results are immutable after Stop; the reservoir is not chronological. */
extern const ExecWaitSample *ExecWaitSamplerGetSamples(ExecWaitSampler *state);
extern uint32 ExecWaitSamplerGetRetained(ExecWaitSampler *state);
extern uint64 ExecWaitSamplerGetDelivered(ExecWaitSampler *state);
extern bool ExecWaitSamplerFailed(ExecWaitSampler *state);
extern double ExecWaitSamplerElapsedMs(ExecWaitSampler *state);
extern uint64 ExecWaitSamplerGetScheduleResets(ExecWaitSampler *state);

#endif							/* EXEC_WAIT_SAMPLE_H */
