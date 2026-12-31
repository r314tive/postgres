/*-------------------------------------------------------------------------
 *
 * test_explain_waits.c
 *    Test support for EXPLAIN wait sampling and detached cursor dispatch.
 *
 * Copyright (c) 2026, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *    src/test/modules/test_explain_waits/test_explain_waits.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <errno.h>
#include <math.h>
#include <signal.h>
#include <time.h>
#include <unistd.h>

#include "common/pg_prng.h"
#include "executor/execContextProfile.h"
#include "executor/executor.h"
#include "executor/instrument.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "libpq/pqsignal.h"
#include "miscadmin.h"
#include "portability/instr_time.h"
#include "storage/latch.h"
#include "tcop/pquery.h"
#include "utils/builtins.h"
#include "utils/memutils.h"
#include "utils/portal.h"
#include "utils/resowner.h"
#include "utils/timeout.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

PG_MODULE_MAGIC;

PGDLLEXPORT void _PG_init(void);

PG_FUNCTION_INFO_V1(test_explain_waits_instrument);
PG_FUNCTION_INFO_V1(test_explain_waits_wait_sample);
PG_FUNCTION_INFO_V1(test_explain_waits_context);
PG_FUNCTION_INFO_V1(test_explain_waits_nested);
PG_FUNCTION_INFO_V1(test_explain_waits_cursor_sample);
PG_FUNCTION_INFO_V1(test_explain_waits_unprofiled);
PG_FUNCTION_INFO_V1(test_explain_waits_start_probe);
PG_FUNCTION_INFO_V1(test_explain_waits_start_probe_status);
PG_FUNCTION_INFO_V1(test_explain_waits_latch_probe);
PG_FUNCTION_INFO_V1(test_explain_waits_latch_stats);
PG_FUNCTION_INFO_V1(test_explain_waits_timeout_case);
PG_FUNCTION_INFO_V1(test_explain_waits_jitter_case);
PG_FUNCTION_INFO_V1(test_explain_waits_prng_bounds);
PG_FUNCTION_INFO_V1(test_explain_waits_quiet_pair);

static ExecutorStart_hook_type previous_ExecutorStart;
static char instrument_portal[NAMEDATALEN];
static bool start_probe_armed;
static bool start_probe_passed;

static void wait_for_sample(void);

static void
require_context(bool unknown)
{
	ExecContextProfileRequest *request = ActiveExecContextProfile;
	const ExecContextProfileDescriptor *descriptor;

	if (request == NULL || request->detached || request->root_query_desc == NULL)
		elog(ERROR, "test requires a live root-only scalar context");
	if (unknown)
	{
		if (ExecContextProfileCurrentToken(request) != EXEC_CONTEXT_TOKEN_UNKNOWN || request->unknown_depth == 0)
			elog(ERROR, "excluded execution inherited a root token");
		return;
	}
	descriptor = ExecContextProfileGetDescriptor(request, ExecContextProfileCurrentToken(request));
	if (request->unknown_depth != 0 || descriptor == NULL ||
		descriptor->phase != EXEC_CONTEXT_PHASE_TUPLE ||
		descriptor->execution_id != ExecContextProfileGetExecutionId(request->root_query_desc->estate))
		elog(ERROR, "test requires the current root tuple token");
}

static void
run_nested_sql(const char *query)
{
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "test could not connect to SPI");
	if (SPI_execute(query, false, 0) < 0)
		elog(ERROR, "test nested SQL failed");
	SPI_finish();
}

/* Backend-local counters survive a query cancellation. */
static struct
{
	uint64		calls;
	uint64		latch_returns;
	uint64		timeout_returns;
	double		elapsed_ms;
	bool		completed;
}			latch_stats;

static void
test_ExecutorStart(QueryDesc *queryDesc, int eflags)
{
	/* A nested executor must not take an explicitly prebound root request. */
	if (start_probe_armed && ActiveExecContextProfile != NULL &&
		ActiveExecContextProfile->root_query_desc == queryDesc)
	{
		ExecContextProfileRequest *request = ActiveExecContextProfile;

		start_probe_armed = false;
		run_nested_sql("SELECT test_explain_waits_context(true)");
		if (ActiveExecContextProfile != request || request->root_query_desc != queryDesc ||
			request->states != NULL)
			elog(ERROR, "nested ExecutorStart changed root ownership");
		start_probe_passed = true;
	}

	/* PortalStart sets ActivePortal before calling ExecutorStart. */
	if (instrument_portal[0] != '\0' && ActivePortal != NULL &&
		strcmp(ActivePortal->name, instrument_portal) == 0)
		queryDesc->instrument_options |= INSTRUMENT_ROWS;

	if (previous_ExecutorStart != NULL)
		previous_ExecutorStart(queryDesc, eflags);
	else
		standard_ExecutorStart(queryDesc, eflags);
}

void
_PG_init(void)
{
	previous_ExecutorStart = ExecutorStart_hook;
	ExecutorStart_hook = test_ExecutorStart;
}

static Portal
started_portal(const char *name)
{
	Portal		portal = GetPortalByName(name);

	if (portal == NULL || portal->queryDesc == NULL ||
		portal->queryDesc->estate == NULL ||
		portal->queryDesc->planstate == NULL || portal->portalPos == 0)
		elog(ERROR, "test requires a cursor that has fetched at least one row");
	return portal;
}

/* Set the name before opening the cursor; an empty name disables the hook. */
Datum
test_explain_waits_instrument(PG_FUNCTION_ARGS)
{
	char	   *name = text_to_cstring(PG_GETARG_TEXT_PP(0));

	if (strlen(name) >= sizeof(instrument_portal))
		elog(ERROR, "test cursor name is too long");
	strlcpy(instrument_portal, name, sizeof(instrument_portal));
	PG_RETURN_VOID();
}

/*
 * The external observer never arms the backend's sampler timeout. Keep the
 * transition stable long enough for an independent tick. TAP still requires
 * the actual observations and correct attribution in the returned plan.
 */
static void
wait_for_sample(void)
{
	ExecContextProfileRequest *request = ActiveExecContextProfile;
	sig_atomic_t token;
	uint32		unknown_depth;
	instr_time	start;
	instr_time	now;

	CHECK_FOR_INTERRUPTS();
	if (!get_timeout_active(STATEMENT_TIMEOUT) ||
		get_timeout_active(EXPLAIN_WAIT_TIMEOUT))
		elog(ERROR, "test requires statement timeout and no sampler timeout");
	if (request == NULL || request->detached || obs_slot == NULL)
		elog(ERROR, "test requires active external capture");
	token = ExecContextProfileCurrentToken(request);
	unknown_depth = request->unknown_depth;
	if (token == EXEC_CONTEXT_TOKEN_INACTIVE)
		elog(ERROR, "test wait has no active context");
	INSTR_TIME_SET_CURRENT(start);
	do
	{
		CHECK_FOR_INTERRUPTS();
		pg_usleep(1000L);
		INSTR_TIME_SET_CURRENT(now);
		INSTR_TIME_SUBTRACT(now, start);
	} while (INSTR_TIME_GET_MILLISEC(now) < 25.0);
	if (ActiveExecContextProfile != request ||
		ExecContextProfileCurrentToken(request) != token ||
		request->unknown_depth != unknown_depth ||
		get_timeout_active(EXPLAIN_WAIT_TIMEOUT))
		elog(ERROR, "external sample changed mainline context");
}

Datum
test_explain_waits_wait_sample(PG_FUNCTION_ARGS)
{
	wait_for_sample();
	PG_RETURN_VOID();
}

Datum
test_explain_waits_context(PG_FUNCTION_ARGS)
{
	require_context(PG_GETARG_BOOL(0));
	PG_RETURN_BOOL(true);
}

Datum
test_explain_waits_nested(PG_FUNCTION_ARGS)
{
	ExecContextProfileRequest *request = ActiveExecContextProfile;
	sig_atomic_t token;

	require_context(false);
	token = ExecContextProfileCurrentToken(request);
	run_nested_sql(text_to_cstring(PG_GETARG_TEXT_PP(0)));
	require_context(false);
	if (ActiveExecContextProfile != request || ExecContextProfileCurrentToken(request) != token)
		elog(ERROR, "nested SQL did not restore the root tuple token");
	PG_RETURN_BOOL(true);
}

Datum
test_explain_waits_cursor_sample(PG_FUNCTION_ARGS)
{
	if (ActiveExecContextProfile != NULL)
	{
		require_context(true);
		wait_for_sample();
	}
	PG_RETURN_INT32(1);
}

Datum
test_explain_waits_unprofiled(PG_FUNCTION_ARGS)
{
	Portal portal = started_portal(text_to_cstring(PG_GETARG_TEXT_PP(0)));
	PlanState *node = portal->queryDesc->planstate;

	if (ExecContextProfileGetRequest(node->state) != NULL ||
		(ActiveExecContextProfile != NULL &&
		 ActiveExecContextProfile->root_query_desc == portal->queryDesc) ||
		node->ExecProcNode != (node->instrument ? ExecProcNodeInstr : node->ExecProcNodeReal))
		elog(ERROR, "excluded cursor retained profiling ownership or dispatch");
	PG_RETURN_BOOL(true);
}

Datum
test_explain_waits_start_probe(PG_FUNCTION_ARGS)
{
	start_probe_armed = true;
	start_probe_passed = false;
	PG_RETURN_VOID();
}

Datum
test_explain_waits_start_probe_status(PG_FUNCTION_ARGS)
{
	PG_RETURN_BOOL(start_probe_passed && !start_probe_armed);
}

/* Same ordinary caller-side latch reset as pg_sleep, with a fixed end time. */
Datum
test_explain_waits_latch_probe(PG_FUNCTION_ARGS)
{
	int32		milliseconds = PG_GETARG_INT32(0);
	instr_time	start;

	MemSet(&latch_stats, 0, sizeof(latch_stats));
	if (milliseconds < 1 || milliseconds > 5000)
		elog(ERROR, "test wait must be between 1 and 5000 milliseconds");
	INSTR_TIME_SET_CURRENT(start);
	PG_TRY();
	{
		for (;;)
		{
			instr_time	now;
			double		remaining;
			int			events;

			CHECK_FOR_INTERRUPTS();
			INSTR_TIME_SET_CURRENT(now);
			INSTR_TIME_SUBTRACT(now, start);
			remaining = milliseconds - INSTR_TIME_GET_MILLISEC(now);
			if (remaining <= 0)
				break;
			latch_stats.calls++;
			events = WaitLatch(MyLatch,
							 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
							 (long) ceil(remaining), WAIT_EVENT_PG_SLEEP);
			if (events & WL_LATCH_SET)
				latch_stats.latch_returns++;
			if (events & WL_TIMEOUT)
				latch_stats.timeout_returns++;
			ResetLatch(MyLatch);
		}
		latch_stats.completed = true;
	}
	PG_FINALLY();
	{
		instr_time	end;

		INSTR_TIME_SET_CURRENT(end);
		INSTR_TIME_SUBTRACT(end, start);
		latch_stats.elapsed_ms = INSTR_TIME_GET_MILLISEC(end);
	}
	PG_END_TRY();
	PG_RETURN_VOID();
}

Datum
test_explain_waits_latch_stats(PG_FUNCTION_ARGS)
{
	StringInfoData result;

	initStringInfo(&result);
	appendStringInfo(&result,
					 "{\"calls\":" UINT64_FORMAT ",\"latch_returns\":" UINT64_FORMAT
					 ",\"timeout_returns\":" UINT64_FORMAT
					 ",\"elapsed_ms\":%.3f,\"completed\":%s}",
					 latch_stats.calls, latch_stats.latch_returns,
					 latch_stats.timeout_returns, latch_stats.elapsed_ms,
					 latch_stats.completed ? "true" : "false");
	PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(result.data)));
}

#ifndef WIN32

static TimeoutId quiet_timeout = MAX_TIMEOUTS;
static TimeoutId ordinary_timeout = MAX_TIMEOUTS;
static volatile sig_atomic_t timeout_capture;
static volatile sig_atomic_t timeout_count;
static volatile sig_atomic_t timeout_overflow;
static volatile sig_atomic_t timeout_crossing;
static volatile sig_atomic_t timeout_started_before;
static volatile sig_atomic_t timeout_crossed;
static volatile sig_atomic_t timeout_clock_error;
static volatile sig_atomic_t timeout_reason[2];
static volatile sig_atomic_t timeout_latch[2];
static volatile TimestampTz ordinary_deadline;

static int64
timeout_mono_us(void)
{
	struct timespec now;

	if (clock_gettime(PG_INSTR_SYSTEM_CLOCK, &now) != 0)
		return -1;
	return (int64) now.tv_sec * USECS_PER_SEC + now.tv_nsec / 1000;
}

/* No latch reset, allocation or error reporting in the callbacks. */
static void
test_timeout_callback(int reason)
{
	int			saved_errno = errno;
	sig_atomic_t n = timeout_count;

	if (!timeout_capture)
		return;
	if (n >= lengthof(timeout_reason))
		timeout_overflow = true;
	else
	{
		timeout_reason[n] = reason;
		timeout_latch[n] = ((volatile Latch *) MyLatch)->is_set;
		if (reason == 0 && timeout_crossing)
		{
			int64		start = timeout_mono_us();

			timeout_started_before = GetCurrentTimestamp() < ordinary_deadline;
			if (start < 0)
				timeout_clock_error = true;
			else
				for (int i = 0; i < 2000000; i++)
				{
					int64		now = timeout_mono_us();

					if (now < start)
					{
						timeout_clock_error = true;
						break;
					}
					if (GetCurrentTimestamp() >= ordinary_deadline)
					{
						timeout_crossed = true;
						break;
					}
					if (now - start >= 50000)
						break;
				}
		}
		timeout_count = n + 1;
	}
	errno = saved_errno;
}

static void
test_sampler_timeout(void)
{
	test_timeout_callback(0);
}

static void
test_ordinary_timeout(void)
{
	test_timeout_callback(1);
}

static void
timeout_set_mask(int how, const sigset_t *mask, sigset_t *oldmask)
{
	if (sigprocmask(how, mask, oldmask) != 0)
		elog(FATAL, "could not change test signal mask: %m");
}

/* Wait only for our queued standard signal, without replacing its handler. */
static void
timeout_wait_pending(bool wanted)
{
	int64		start = timeout_mono_us();

	for (;;)
	{
		sigset_t	pending;
		int64		now = timeout_mono_us();

		if (start < 0 || now < start || now - start > 250000)
			elog(ERROR, "test SIGALRM delivery exceeded its control window");
		if (sigpending(&pending) != 0)
			elog(ERROR, "could not inspect test signal: %m");
		if ((sigismember(&pending, SIGALRM) == 1) == wanted)
			return;
		CHECK_FOR_INTERRUPTS();
		pg_usleep(100L);
	}
}

#endif

/* Use private timeout IDs so that the real sampler remains usable. */
Datum
test_explain_waits_timeout_case(PG_FUNCTION_ARGS)
{
#ifdef WIN32
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("test timeout cases require POSIX signals")));
	PG_RETURN_NULL();
#else
	char	   *name = text_to_cstring(PG_GETARG_TEXT_PP(0));
	bool		mixed = strcmp(name, "initially_mixed") == 0;
	bool		crossing = strcmp(name, "becomes_due") == 0;
	bool		early = strcmp(name, "not_due") == 0;
	bool		inactive = strcmp(name, "inactive") == 0;
	bool		controlled;
	bool		passed;
	bool		latch_after;
	bool		sampler_active;
	bool		ordinary_active;
	int			count;
	int			expected = mixed || crossing ? 2 : early || inactive ? 0 : 1;
	sigset_t	alarm_mask;
	sigset_t	original_mask;
	TimestampTz future = 0;
	StringInfoData result;

	if (!mixed && !crossing && !early && !inactive &&
		strcmp(name, "sampler_only") != 0)
		elog(ERROR, "unrecognized test timeout case");
	if (ActiveExecContextProfile != NULL || get_timeout_active(EXPLAIN_WAIT_TIMEOUT))
		elog(ERROR, "test timeout cases require a backend without wait sampling");
	sigemptyset(&alarm_mask);
	sigaddset(&alarm_mask, SIGALRM);
	timeout_set_mask(SIG_BLOCK, &alarm_mask, &original_mask);
	PG_TRY();
	{
		TimestampTz now = GetCurrentTimestamp();

		if (sigismember(&original_mask, SIGALRM) == 1)
			elog(ERROR, "test timeout cases require SIGALRM to be unblocked");
		for (int i = 0; i < MAX_TIMEOUTS; i++)
			if (get_timeout_active(i) &&
				get_timeout_finish_time(i) <= now + 250000)
				elog(ERROR, "another timeout is within the test control window");
		if (quiet_timeout == MAX_TIMEOUTS)
			quiet_timeout = RegisterTimeoutWithOptions(USER_TIMEOUT,
													 test_sampler_timeout,
													 TIMEOUT_NO_LATCH);
		if (ordinary_timeout == MAX_TIMEOUTS)
			ordinary_timeout = RegisterTimeout(USER_TIMEOUT, test_ordinary_timeout);
		timeout_count = timeout_overflow = timeout_clock_error = 0;
		timeout_started_before = timeout_crossed = 0;
		timeout_crossing = crossing;
		timeout_capture = true;
		ResetLatch(MyLatch);
		if (crossing)
		{
			ordinary_deadline = now + 20000;
			enable_timeout_at(ordinary_timeout, ordinary_deadline);
		}
		else if (mixed)
			enable_timeout_at(ordinary_timeout, now - 1000);
		if (early || inactive)
		{
			future = now + 100000;
			enable_timeout_at(quiet_timeout, future);
			if (inactive)
				disable_timeout(quiet_timeout, false);
		}
		else
		{
			enable_timeout_at(quiet_timeout, now - 1000);
			timeout_wait_pending(true);
		}
		/* A pending standard signal coalesces with the expired kernel timer. */
		if (kill(MyProcPid, SIGALRM) != 0)
			elog(ERROR, "could not send test SIGALRM: %m");
		timeout_set_mask(SIG_SETMASK, &original_mask, NULL);
		timeout_wait_pending(false);
		timeout_set_mask(SIG_BLOCK, &alarm_mask, NULL);
		count = timeout_count;
		latch_after = ((volatile Latch *) MyLatch)->is_set;
		sampler_active = get_timeout_active(quiet_timeout);
		ordinary_active = get_timeout_active(ordinary_timeout);
		controlled = !timeout_overflow && !timeout_clock_error &&
			(!crossing || (timeout_started_before && timeout_crossed)) &&
			(!early || GetCurrentTimestamp() < future);
		passed = controlled && count == expected && !ordinary_active &&
			sampler_active == early &&
			latch_after == (mixed || crossing || early || inactive);
		if (count > 0)
			passed = passed && timeout_reason[0] == 0 &&
				(timeout_latch[0] != 0) == mixed;
		if (count > 1)
			passed = passed && timeout_reason[1] == 1 && timeout_latch[1];
	}
	PG_FINALLY();
	{
		timeout_set_mask(SIG_BLOCK, &alarm_mask, NULL);
		timeout_capture = false;
		if (ordinary_timeout != MAX_TIMEOUTS)
		{
			disable_timeout(quiet_timeout, false);
			disable_timeout(ordinary_timeout, false);
		}
		/* Do not clear notifications that arrived outside the controlled case. */
		SetLatch(MyLatch);
		timeout_set_mask(SIG_SETMASK, &original_mask, NULL);
	}
	PG_END_TRY();
	CHECK_FOR_INTERRUPTS();
	initStringInfo(&result);
	appendStringInfo(&result,
					 "{\"controlled\":%s,\"passed\":%s,\"callback_count\":%d,"
					 "\"sampler_latch\":%s,\"ordinary_latch\":%s,\"latch_after\":%s,"
					 "\"sampler_active\":%s,\"ordinary_active\":%s}",
					 controlled ? "true" : "false", passed ? "true" : "false", count,
					 count > 0 ? (timeout_latch[0] ? "true" : "false") : "null",
					 count > 1 ? (timeout_latch[1] ? "true" : "false") : "null",
					 latch_after ? "true" : "false", sampler_active ? "true" : "false",
					 ordinary_active ? "true" : "false");
	PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(result.data)));
#endif
}


#ifndef WIN32
static void
invoke_timeout_dispatcher(void)
{
	struct sigaction action;

	if (sigaction(SIGALRM, NULL, &action) != 0 ||
		action.sa_handler == SIG_DFL || action.sa_handler == SIG_IGN)
		elog(FATAL, "could not retain test timeout dispatcher");
#ifdef HAVE_SA_SIGINFO
	if (action.sa_flags & SA_SIGINFO)
	{
		siginfo_t info;

		memset(&info, 0, sizeof(info));
		info.si_signo = SIGALRM;
		info.si_pid = MyProcPid;
		info.si_uid = geteuid();
		action.sa_sigaction(SIGALRM, &info, NULL);
	}
	else
#endif
		action.sa_handler(SIGALRM);
}

static TimeoutId jitter_timeout = MAX_TIMEOUTS;
static TimeoutId jitter_driver_timeout = MAX_TIMEOUTS;
static volatile sig_atomic_t jitter_calls;
static volatile sig_atomic_t jitter_driver_calls;
static volatile sig_atomic_t jitter_clock_ok;
static int jitter_mode;
static TimestampTz jitter_replanned_deadline;

static void
test_jitter_callback(void)
{
	jitter_calls++;
	if (jitter_mode == 4)
		disable_timeout(jitter_timeout, false);
}

/* Deliberately consume an interval in an ordinary callback, not in mainline. */
static void
test_jitter_driver_callback(void)
{
	int64		start = timeout_mono_us();

	jitter_driver_calls++;
	if (start >= 0)
		for (int i = 0; i < 2000000; i++)
		{
			int64		now = timeout_mono_us();

			if (now < start)
				break;
			if (now - start >= 2000)
			{
				jitter_clock_ok = true;
				break;
			}
		}
	if (jitter_mode == 1)
		disable_timeout(jitter_timeout, false);
	else if (jitter_mode == 2)
		enable_timeout_every_jittered(jitter_timeout,
									  GetCurrentTimestamp() - 1000, 1000, 1000, 42);
	else if (jitter_mode == 3)
	{
		jitter_replanned_deadline = GetCurrentTimestamp() + 50000;
		enable_timeout_at(jitter_timeout, jitter_replanned_deadline);
	}
}
#endif

/* Dedicated backend: inspect exactly one dispatcher invocation with SIGALRM held. */
Datum
test_explain_waits_jitter_case(PG_FUNCTION_ARGS)
{
#ifdef WIN32
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("test jitter cases require POSIX signals")));
	PG_RETURN_NULL();
#else
	char	   *name = text_to_cstring(PG_GETARG_TEXT_PP(0));
	bool		controlled = false;
	bool		passed = false;
	bool		active = false;
	bool		latch_after = false;
	int			calls = 0;
	int			driver_calls = 0;
	sigset_t	mask;
	sigset_t	original;
	StringInfoData result;

	if (strcmp(name, "repeat") == 0)
		jitter_mode = 0;
	else if (strcmp(name, "cancel") == 0)
		jitter_mode = 1;
	else if (strcmp(name, "reenable_due") == 0)
		jitter_mode = 2;
	else if (strcmp(name, "replan") == 0)
		jitter_mode = 3;
	else if (strcmp(name, "self_cancel") == 0)
		jitter_mode = 4;
	else
		elog(ERROR, "unrecognized test jitter case");
	if (ActiveExecContextProfile != NULL || get_timeout_active(EXPLAIN_WAIT_TIMEOUT))
		elog(ERROR, "test jitter cases require a backend without wait sampling");
	sigemptyset(&mask);
	sigaddset(&mask, SIGALRM);
	timeout_set_mask(SIG_BLOCK, &mask, &original);
	PG_TRY();
	{
		TimestampTz now = GetCurrentTimestamp();

		if (sigismember(&original, SIGALRM) == 1)
			elog(ERROR, "test jitter cases require SIGALRM to be unblocked");
		for (int i = 0; i < MAX_TIMEOUTS; i++)
			if (get_timeout_active(i) && get_timeout_finish_time(i) <= now + 250000)
				elog(ERROR, "another timeout is within the test control window");
		if (jitter_timeout == MAX_TIMEOUTS)
		{
			jitter_timeout = RegisterTimeout(USER_TIMEOUT, test_jitter_callback);
			jitter_driver_timeout = RegisterTimeout(USER_TIMEOUT, test_jitter_driver_callback);
		}
		jitter_calls = jitter_driver_calls = jitter_clock_ok = 0;
		ResetLatch(MyLatch);
		enable_timeout_every_jittered(jitter_timeout, now - 2000, 1000, 1000, 42);
		enable_timeout_at(jitter_driver_timeout, now - 1000);
		invoke_timeout_dispatcher();
		calls = jitter_calls;
		driver_calls = jitter_driver_calls;
		active = get_timeout_active(jitter_timeout);
		latch_after = ((volatile Latch *) MyLatch)->is_set;
		controlled = jitter_clock_ok && driver_calls == 1 &&
			!get_timeout_active(jitter_driver_timeout);
		passed = controlled && calls == 1 && latch_after &&
			active == (jitter_mode != 1 && jitter_mode != 4) &&
			!get_timeout_jittered_failed(jitter_timeout);
		if (jitter_mode == 3)
			passed = passed && get_timeout_finish_time(jitter_timeout) == jitter_replanned_deadline;
	}
	PG_FINALLY();
	{
		if (jitter_timeout != MAX_TIMEOUTS)
			disable_timeout(jitter_timeout, false);
		if (jitter_driver_timeout != MAX_TIMEOUTS)
			disable_timeout(jitter_driver_timeout, false);
		SetLatch(MyLatch);
		timeout_set_mask(SIG_SETMASK, &original, NULL);
	}
	PG_END_TRY();
	CHECK_FOR_INTERRUPTS();
	initStringInfo(&result);
	appendStringInfo(&result,
					 "{\"controlled\":%s,\"passed\":%s,\"jitter_calls\":%d,"
					 "\"ordinary_calls\":%d,\"jitter_active\":%s,\"latch_after\":%s}",
					 controlled ? "true" : "false", passed ? "true" : "false",
					 calls, driver_calls, active ? "true" : "false",
					 latch_after ? "true" : "false");
	PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(result.data)));
#endif
}

Datum
test_explain_waits_prng_bounds(PG_FUNCTION_ARGS)
{
	const uint64 ranges[][2] = {
		{0, 2}, {0, 8191}, {0, 8192}, {0, PG_UINT64_MAX},
		{PG_UINT64_MAX - 8, PG_UINT64_MAX}
	};
	pg_prng_state state;
	pg_prng_state reference;
	uint64		result;
	uint64		expected;
	bool		rejected = false;

	pg_prng_seed(&state, 42);
	reference = state;
	result = 99;
	if (!pg_prng_uint64_range_bounded(&state, 7, 7, 0, &result) || result != 7 ||
		memcmp(&state, &reference, sizeof(state)) != 0)
		elog(ERROR, "bounded PRNG singleton consumed a random word");
	if (!pg_prng_uint64_range_bounded(&state, 9, 8, 0, &result) || result != 9 ||
		memcmp(&state, &reference, sizeof(state)) != 0)
		elog(ERROR, "bounded PRNG empty range differs from the existing API");
	result = 99;
	if (pg_prng_uint64_range_bounded(&state, 0, 2, 0, &result) || result != 99 ||
		memcmp(&state, &reference, sizeof(state)) != 0)
		elog(ERROR, "bounded PRNG exhausted budget changed result or state");
	for (uint64 seed = 0; seed < 128; seed++)
		for (int i = 0; i < lengthof(ranges); i++)
		{
			pg_prng_seed(&state, seed);
			reference = state;
			expected = pg_prng_uint64_range(&reference, ranges[i][0], ranges[i][1]);
			if (!pg_prng_uint64_range_bounded(&state, ranges[i][0], ranges[i][1], 64, &result) ||
				result != expected || memcmp(&state, &reference, sizeof(state)) != 0)
				elog(ERROR, "bounded PRNG differs from exact rejection sequence");
		}
	/* Find a deterministic rejected first word, then check consumed state. */
	for (uint64 seed = 0; seed < 128 && !rejected; seed++)
	{
		pg_prng_seed(&state, seed);
		reference = state;
		if ((pg_prng_uint64(&reference) >> 62) <= 2)
			continue;
		result = 99;
		if (pg_prng_uint64_range_bounded(&state, 0, 2, 1, &result) || result != 99 ||
			memcmp(&state, &reference, sizeof(state)) != 0)
			elog(ERROR, "bounded PRNG did not reject at its work limit");
		rejected = true;
	}
	if (!rejected)
		elog(ERROR, "test did not reach a rejected PRNG candidate");
	PG_RETURN_BOOL(true);
}


#ifndef WIN32
static TimeoutId quiet_pair_ids[3] = {MAX_TIMEOUTS, MAX_TIMEOUTS, MAX_TIMEOUTS};
static volatile sig_atomic_t quiet_pair_calls[3];
static volatile sig_atomic_t quiet_pair_latch[3];

static void
quiet_pair_callback(int n)
{
	quiet_pair_calls[n]++;
	quiet_pair_latch[n] = ((volatile Latch *) MyLatch)->is_set;
	if (n == 2)
		disable_timeout(quiet_pair_ids[0], false);
}

static void
quiet_pair_first(void)
{
	quiet_pair_callback(0);
}

static void
quiet_pair_second(void)
{
	quiet_pair_callback(1);
}

static void
quiet_pair_ordinary(void)
{
	quiet_pair_callback(2);
}
#endif

Datum
test_explain_waits_quiet_pair(PG_FUNCTION_ARGS)
{
#ifdef WIN32
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("test quiet cases require POSIX signals")));
	PG_RETURN_NULL();
#else
	sigset_t	mask;
	sigset_t	original;
	bool		controlled = false;
	bool		passed = false;
	StringInfoData result;

	sigemptyset(&mask);
	sigaddset(&mask, SIGALRM);
	timeout_set_mask(SIG_BLOCK, &mask, &original);
	PG_TRY();
	{
		TimestampTz now = GetCurrentTimestamp();

		if (sigismember(&original, SIGALRM) == 1)
			elog(ERROR, "test quiet cases require SIGALRM to be unblocked");
		for (int i = 0; i < MAX_TIMEOUTS; i++)
			if (get_timeout_active(i) && get_timeout_finish_time(i) <= now + 250000)
				elog(ERROR, "another timeout is within the test control window");
		quiet_pair_ids[0] = RegisterTimeoutWithOptions(USER_TIMEOUT, quiet_pair_first,
														TIMEOUT_NO_LATCH);
		quiet_pair_ids[1] = RegisterTimeoutWithOptions(USER_TIMEOUT, quiet_pair_second,
														TIMEOUT_NO_LATCH);
		quiet_pair_ids[2] = RegisterTimeout(USER_TIMEOUT, quiet_pair_ordinary);
		for (int i = 0; i < 3; i++)
			quiet_pair_calls[i] = quiet_pair_latch[i] = 0;
		ResetLatch(MyLatch);
		enable_timeout_every_jittered(quiet_pair_ids[0], now - 3000, 10000, 10000, 42);
		enable_timeout_every_jittered(quiet_pair_ids[1], now - 2000, 10000, 10000, 42);
		enable_timeout_at(quiet_pair_ids[2], now - 1000);
		invoke_timeout_dispatcher();
		controlled = quiet_pair_calls[0] == 1 && quiet_pair_calls[1] == 1 &&
			quiet_pair_calls[2] == 1;
		passed = controlled && quiet_pair_latch[0] && quiet_pair_latch[1] &&
			quiet_pair_latch[2] && !get_timeout_active(quiet_pair_ids[0]) &&
			get_timeout_active(quiet_pair_ids[1]) && !get_timeout_active(quiet_pair_ids[2]);
	}
	PG_FINALLY();
	{
		for (int i = 0; i < 3; i++)
			if (quiet_pair_ids[i] != MAX_TIMEOUTS)
				disable_timeout(quiet_pair_ids[i], false);
		SetLatch(MyLatch);
		timeout_set_mask(SIG_SETMASK, &original, NULL);
	}
	PG_END_TRY();
	CHECK_FOR_INTERRUPTS();
	initStringInfo(&result);
	appendStringInfo(&result, "{\"controlled\":%s,\"passed\":%s}",
					 controlled ? "true" : "false", passed ? "true" : "false");
	PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(result.data)));
#endif
}

/* Keep the event visible until a genuine sampler tick, without a fixed sleep. */
PG_FUNCTION_INFO_V1(test_explain_waits_mark);

Datum
test_explain_waits_mark(PG_FUNCTION_ARGS)
{
	uint32		event = WaitEventExtensionNew(PG_GETARG_BOOL(0) ?
										  "ExplainSiblingB" : "ExplainSiblingA");

	pgstat_report_wait_start(event);
	PG_TRY();
	{
		wait_for_sample();
	}
	PG_FINALLY();
	{
		pgstat_report_wait_end();
	}
	PG_END_TRY();
	PG_RETURN_BOOL(true);
}

/* A saved phase must not modify a replacement in the same allocator. */
PG_FUNCTION_INFO_V1(test_explain_waits_retired_scope);

Datum
test_explain_waits_retired_scope(PG_FUNCTION_ARGS)
{
	MemoryContext arena;
	ExecContextProfileRequest *first;
	ExecContextProfileRequest *second;
	ExecContextProfileScope old;
	ExecContextProfileScope current;
	bool		ok;

	arena = AllocSetContextCreate(CurrentMemoryContext,
								  "wait scope test", ALLOCSET_SMALL_SIZES);
	first = ExecContextProfileCreate(arena, 16);
	old = ExecContextProfileEnterUnknown(first, EXEC_CONTEXT_UNSUPPORTED_OTHER);
	MemoryContextReset(arena);
	second = ExecContextProfileCreate(arena, 16);
	current = ExecContextProfileEnterUnknown(second, EXEC_CONTEXT_UNSUPPORTED_OTHER);
	ExecContextProfileRestore(old);
	ok = second->unknown_depth == 1 &&
		ExecContextProfileSampleToken(second) == EXEC_CONTEXT_TOKEN_UNKNOWN;
	ExecContextProfileRestore(current);
	ok = ok && second->unknown_depth == 0 &&
		ExecContextProfileSampleToken(second) == EXEC_CONTEXT_TOKEN_INACTIVE;
	MemoryContextDelete(arena);
	PG_RETURN_BOOL(ok);
}

/* Prime a saved plan, then revalidate it in a later transaction. */
PG_FUNCTION_INFO_V1(test_explain_waits_cached);

Datum
test_explain_waits_cached(PG_FUNCTION_ARGS)
{
	static SPIPlanPtr saved;
	CachedPlan *cplan;

	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "SPI_connect failed");
	if (saved == NULL)
	{
		SPIPlanPtr	plan;

		plan = SPI_prepare("SELECT i FROM public.waits_lock", 0, NULL);
		if (plan == NULL || SPI_keepplan(plan) != 0)
			elog(ERROR, "could not save test plan");
		saved = plan;
	}
	cplan = SPI_plan_get_cached_plan(saved);
	if (cplan == NULL)
		elog(ERROR, "could not fetch cached plan");
	ReleaseCachedPlan(cplan, CurrentResourceOwner);
	SPI_finish();
	PG_RETURN_BOOL(true);
}

/* A committed WITH HOLD cursor reads a tuplestore without ExecutorRun. */
static bool
check_held_slot(TupleTableSlot *slot, DestReceiver *self)
{
	require_context(true);
	return true;
}

PG_FUNCTION_INFO_V1(test_explain_waits_held);

Datum
test_explain_waits_held(PG_FUNCTION_ARGS)
{
	Portal		portal = GetPortalByName("waits_held");
	DestReceiver dest = *None_Receiver;
	sig_atomic_t token;

	require_context(false);
	token = ExecContextProfileCurrentToken(ActiveExecContextProfile);
	if (!PortalIsValid(portal) || !portal->holdStore || portal->queryDesc)
		elog(ERROR, "expected a materialized held cursor");
	dest.receiveSlot = check_held_slot;
	if (PortalRunFetch(portal, FETCH_FORWARD, 1, &dest) != 1)
		elog(ERROR, "expected a row from the held cursor");
	require_context(false);
	if (ExecContextProfileCurrentToken(ActiveExecContextProfile) != token)
		elog(ERROR, "held cursor did not restore the root tuple token");

	/* PortalRun also reaches RunFromStore, bypassing PortalRunFetch. */
	(void) PortalRun(portal, 1, false, &dest, &dest, NULL);
	if (portal->portalPos != 2)
		elog(ERROR, "expected the second row from the held cursor");
	require_context(false);
	if (ExecContextProfileCurrentToken(ActiveExecContextProfile) != token)
		elog(ERROR, "PortalRun did not restore the root tuple token");
	PG_RETURN_BOOL(true);
}
