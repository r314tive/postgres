/*-------------------------------------------------------------------------
 *
 * execWaitSample.c
 *    Collect a reservoir of reported wait states for EXPLAIN.
 *
 * Copyright (c) 2026, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *    src/backend/executor/execWaitSample.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <time.h>

#include "common/pg_prng.h"
#include "executor/execWaitSample.h"
#include "executor/execContextProfile.h"
#include "utils/memutils.h"
#include "utils/wait_event.h"

#define WAIT_SAMPLE_MIN_US 500
#define WAIT_SAMPLE_MAX_US 1500

struct ExecWaitSampler
{
	MemoryContextCallback cleanup;
	ExecContextProfileRequest *request;
	ExecWaitSample *samples;
	uint32		capacity;
	uint32		retained;
	uint32		rows;
	uint64		delivered;
	uint64		schedule_resets;
	pg_prng_state random;
	double		elapsed_ms;
	bool		failed;
	bool		stopped;
	int fd;
	int mapfd;
	uint64 *slot;
	uint64 generation;
};

#ifndef WIN32
static ExecWaitSampler *active_sampler;
#include "observer_impl.inc"

static void
wait_sample_reset(void *arg)
{
	ExecWaitSamplerStop(arg);
}
#endif

/*
 * The caller owns the request until Stop, including on executor errors. The
 * reset callback is a second guard against releasing live capture storage.
 */
ExecWaitSampler *
ExecWaitSamplerStart(MemoryContext context, ExecContextProfileRequest *request,
					 uint32 capacity)
{
#ifdef WIN32
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("EXPLAIN wait sampling is not supported on Windows")));
	return NULL;
#else
	ExecWaitSampler *state;
	uint64		schedule_seed;
	uint32 first_delay;

	if (active_sampler != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("nested EXPLAIN wait sampling is not supported")));
	if (request == NULL || capacity == 0 ||
		capacity > MaxAllocSize / sizeof(ExecWaitSample))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid EXPLAIN wait sampling capacity or context")));

	state = MemoryContextAllocZero(context, sizeof(*state));
	state->samples = MemoryContextAlloc(context,
										mul_size(capacity, sizeof(ExecWaitSample)));
	state->request = request;
	state->capacity = capacity;
	pg_prng_seed(&state->random, pg_prng_uint64(&pg_global_prng_state));
	schedule_seed = pg_prng_uint64(&pg_global_prng_state);
	first_delay = pg_prng_uint64_range(&pg_global_prng_state,
										 WAIT_SAMPLE_MIN_US, WAIT_SAMPLE_MAX_US);
	state->cleanup.func = wait_sample_reset;
	state->cleanup.arg = state;
	MemoryContextRegisterResetCallback(context, &state->cleanup);
	obs_start(state, schedule_seed, first_delay);
	return state;
#endif
}

void
ExecWaitSamplerStop(ExecWaitSampler *state)
{
#ifndef WIN32
	if (state && !state->stopped)
		obs_stop(state);
#endif
}

const ExecWaitSample *
ExecWaitSamplerGetRows(ExecWaitSampler *state, uint32 *rows)
{
	Assert(state->stopped);
	*rows = state->rows;
	return state->samples;
}

uint32
ExecWaitSamplerGetRetained(ExecWaitSampler *state)
{
	Assert(state->stopped);
	return state->retained;
}

uint64
ExecWaitSamplerGetDelivered(ExecWaitSampler *state)
{
	Assert(state->stopped);
	return state->delivered;
}

bool
ExecWaitSamplerFailed(ExecWaitSampler *state)
{
	Assert(state->stopped);
	return state->failed;
}

double
ExecWaitSamplerElapsedMs(ExecWaitSampler *state)
{
	Assert(state->stopped);
	return state->elapsed_ms;
}

uint64
ExecWaitSamplerGetScheduleResets(ExecWaitSampler *state)
{
	Assert(state->stopped);
	return state->schedule_resets;
}
