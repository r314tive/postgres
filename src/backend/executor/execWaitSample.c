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
#include "libpq/pqsignal.h"
#include "port/atomics.h"
#include "portability/instr_time.h"
#include "utils/memutils.h"
#include "utils/timeout.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

#define WAIT_SAMPLE_MIN_US 500
#define WAIT_SAMPLE_MAX_US 1500
#define WAIT_SAMPLE_PRNG_ATTEMPTS 64

struct ExecWaitSampler
{
	MemoryContextCallback cleanup;
	ExecContextProfileRequest *request;
	ExecWaitSample *samples;
	uint32		capacity;
	uint32		retained;
	uint64		delivered;
	uint64		schedule_resets;
	pg_prng_state random;
	struct timespec start;
	double		elapsed_ms;
	bool		failed;
	bool		stopped;
};

#ifndef WIN32
/* Only the signal handler accesses reservoir state while the sampler runs. */
static ExecWaitSampler *volatile active_sampler;
static bool timeout_registered;

static void
wait_sample_timeout(void)
{
	ExecWaitSampler *state = active_sampler;
	ExecWaitSample sample;
	uint64		index;

	if (state == NULL || state->failed)
		return;
	if (state->delivered == PG_UINT64_MAX)
	{
		state->failed = true;
		disable_timeout(EXPLAIN_WAIT_TIMEOUT, false);
		return;
	}

	/* Mainline cannot change the reported wait while this callback runs. */
	sample.wait_event = *(volatile uint32 *) my_wait_event_info;
	state->delivered++;

	/* Algorithm R: sample delivered observations, not nominal timer ticks. */
	if (state->retained < state->capacity)
		index = state->retained++;
	else if (!pg_prng_uint64_range_bounded(&state->random, 0,
										 state->delivered - 1,
										 WAIT_SAMPLE_PRNG_ATTEMPTS, &index))
	{
		state->failed = true;
		disable_timeout(EXPLAIN_WAIT_TIMEOUT, false);
		return;
	}
	if (index < state->capacity)
	{
		/* Retain unknown identity rather than dropping the observation. */
		sample.context = (uint32) ExecContextProfileSampleToken(state->request);
		state->samples[index] = sample;
	}
}

static void
block_sample_signal(sigset_t *saved)
{
	sigset_t	mask;

	sigemptyset(&mask);
	sigaddset(&mask, SIGALRM);
	if (sigprocmask(SIG_BLOCK, &mask, saved) != 0)
		ereport(FATAL,
				(errcode_for_file_access(),
				 errmsg("could not block EXPLAIN wait sampling signal: %m")));
	pg_compiler_barrier();
}

static void
restore_sample_signal(const sigset_t *saved)
{
	pg_compiler_barrier();
	if (sigprocmask(SIG_SETMASK, saved, NULL) != 0)
		ereport(FATAL,
				(errcode_for_file_access(),
				 errmsg("could not restore EXPLAIN wait sampling signal mask: %m")));
}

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
	sigset_t	saved;
	uint64		schedule_seed;
	TimestampTz first;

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
	first = GetCurrentTimestamp();
	if (first > PG_INT64_MAX - WAIT_SAMPLE_MAX_US)
		ereport(ERROR,
				(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
				 errmsg("EXPLAIN wait sampling deadline is out of range")));
	first += pg_prng_uint64_range(&pg_global_prng_state,
										 WAIT_SAMPLE_MIN_US, WAIT_SAMPLE_MAX_US);
	state->cleanup.func = wait_sample_reset;
	state->cleanup.arg = state;
	MemoryContextRegisterResetCallback(context, &state->cleanup);
	if (!timeout_registered)
	{
		RegisterTimeoutWithOptions(EXPLAIN_WAIT_TIMEOUT, wait_sample_timeout,
								   TIMEOUT_NO_LATCH);
		timeout_registered = true;
	}

	block_sample_signal(&saved);
	PG_TRY();
	{
		if (clock_gettime(PG_INSTR_SYSTEM_CLOCK, &state->start) != 0)
		{
			state->failed = true;
			state->stopped = true;
		}
		else
		{
			pg_compiler_barrier();
			active_sampler = state;
			enable_timeout_every_jittered(EXPLAIN_WAIT_TIMEOUT, first,
											  WAIT_SAMPLE_MIN_US, WAIT_SAMPLE_MAX_US,
											  schedule_seed);
		}
	}
	PG_CATCH();
	{
		ExecWaitSamplerStop(state);
		restore_sample_signal(&saved);
		PG_RE_THROW();
	}
	PG_END_TRY();
	restore_sample_signal(&saved);
	return state;
#endif
}

void
ExecWaitSamplerStop(ExecWaitSampler *state)
{
#ifndef WIN32
	sigset_t	saved;
	struct timespec end;

	if (state == NULL || state->stopped)
		return;
	block_sample_signal(&saved);
	PG_TRY();
	{
		if (active_sampler == state)
		{
			active_sampler = NULL;
			pg_compiler_barrier();
			if (clock_gettime(PG_INSTR_SYSTEM_CLOCK, &end) != 0 ||
				end.tv_sec < state->start.tv_sec ||
				(end.tv_sec == state->start.tv_sec &&
				 end.tv_nsec < state->start.tv_nsec))
				state->failed = true;
			else
				state->elapsed_ms =
					((double) end.tv_sec - (double) state->start.tv_sec) * 1000.0 +
					((double) end.tv_nsec - (double) state->start.tv_nsec) / 1000000.0;
			disable_timeout(EXPLAIN_WAIT_TIMEOUT, false);
			state->schedule_resets = get_timeout_jittered_resets(EXPLAIN_WAIT_TIMEOUT);
			state->failed |= get_timeout_jittered_failed(EXPLAIN_WAIT_TIMEOUT);
		}
		else
			state->failed = true;
		state->stopped = true;
	}
	PG_FINALLY();
	{
		restore_sample_signal(&saved);
	}
	PG_END_TRY();
#endif
}

const ExecWaitSample *
ExecWaitSamplerGetSamples(ExecWaitSampler *state)
{
	Assert(state->stopped);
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
