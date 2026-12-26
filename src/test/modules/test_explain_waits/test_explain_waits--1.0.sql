/* src/test/modules/test_explain_waits/test_explain_waits--1.0.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION test_explain_waits" to load this file. \quit

CREATE FUNCTION test_explain_waits_instrument(text)
RETURNS void
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT PARALLEL UNSAFE;

CREATE FUNCTION test_explain_waits_wait_sample()
RETURNS void
AS 'MODULE_PATHNAME'
LANGUAGE C PARALLEL UNSAFE;

CREATE FUNCTION test_explain_waits_latch_probe(integer)
RETURNS void
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT PARALLEL UNSAFE;

CREATE FUNCTION test_explain_waits_latch_stats()
RETURNS jsonb
AS 'MODULE_PATHNAME'
LANGUAGE C PARALLEL UNSAFE;

-- Use only in a dedicated backend that never runs EXPLAIN WAITS.
CREATE FUNCTION test_explain_waits_timeout_case(text)
RETURNS jsonb
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT PARALLEL UNSAFE;

CREATE FUNCTION test_explain_waits_context(boolean) RETURNS boolean
AS 'MODULE_PATHNAME' LANGUAGE C STRICT PARALLEL UNSAFE;
CREATE FUNCTION test_explain_waits_nested(text) RETURNS boolean
AS 'MODULE_PATHNAME' LANGUAGE C STRICT PARALLEL UNSAFE;
CREATE FUNCTION test_explain_waits_cursor_sample() RETURNS integer
AS 'MODULE_PATHNAME' LANGUAGE C PARALLEL UNSAFE;
CREATE FUNCTION test_explain_waits_unprofiled(text) RETURNS boolean
AS 'MODULE_PATHNAME' LANGUAGE C STRICT PARALLEL UNSAFE;
CREATE FUNCTION test_explain_waits_start_probe() RETURNS void
AS 'MODULE_PATHNAME' LANGUAGE C PARALLEL UNSAFE;
CREATE FUNCTION test_explain_waits_start_probe_status() RETURNS boolean
AS 'MODULE_PATHNAME' LANGUAGE C PARALLEL UNSAFE;

CREATE FUNCTION test_explain_waits_jitter_case(text)
RETURNS jsonb AS 'MODULE_PATHNAME', 'test_explain_waits_jitter_case'
LANGUAGE C STRICT VOLATILE;

CREATE FUNCTION test_explain_waits_prng_bounds()
RETURNS boolean AS 'MODULE_PATHNAME', 'test_explain_waits_prng_bounds'
LANGUAGE C STRICT VOLATILE;

CREATE FUNCTION test_explain_waits_quiet_pair()
RETURNS jsonb AS 'MODULE_PATHNAME', 'test_explain_waits_quiet_pair'
LANGUAGE C STRICT VOLATILE;

CREATE FUNCTION test_explain_waits_mark(boolean)
RETURNS boolean
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT PARALLEL UNSAFE;

CREATE FUNCTION test_explain_waits_retired_scope()
RETURNS boolean
AS 'MODULE_PATHNAME'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

CREATE FUNCTION test_explain_waits_cached()
RETURNS boolean
AS 'MODULE_PATHNAME'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

CREATE FUNCTION test_explain_waits_held()
RETURNS boolean
AS 'MODULE_PATHNAME'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
