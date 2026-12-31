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
/*
 * If rows < retained, each row is weighted. Low 16 bits hold the token,
 * high 16 bits hold multiplicity minus one. Otherwise all rows are raw.
 */
extern const ExecWaitSample *ExecWaitSamplerGetRows(ExecWaitSampler *state,
												   uint32 *rows);
extern uint32 ExecWaitSamplerGetRetained(ExecWaitSampler *state);
extern uint64 ExecWaitSamplerGetDelivered(ExecWaitSampler *state);
extern bool ExecWaitSamplerFailed(ExecWaitSampler *state);
extern double ExecWaitSamplerElapsedMs(ExecWaitSampler *state);
extern uint64 ExecWaitSamplerGetScheduleResets(ExecWaitSampler *state);

#endif							/* EXEC_WAIT_SAMPLE_H */
