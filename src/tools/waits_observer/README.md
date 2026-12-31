# EXPLAIN WAITS with an external reader

This experimental branch builds on the v12 executor context hooks. It moves
sampling into a separate process. The backend publishes a context token and
wait event together in one aligned 64-bit word. A poll reads that word once.
Descriptors stay in the backend. A short wait can be missed and one long
wait can be sampled many times. A sample with event zero still has a context.
It cannot tell whether the backend was on CPU.

## Scope

Use a disposable local cluster on **macOS arm64**, with one serial profiled
query at a time and a trusted reader built from the same checkout. The
private protocol uses native C layouts, lock-free 64-bit atomics and Darwin
socket options. There is no portable wire protocol or automatic worker
management. Keep the socket and mappings in a fresh directory owned by the
test user with mode 0700. Use only synthetic data. This is a measurement
prototype for [CF 6753](https://commitfest.postgresql.org/patch/6753/).

## Build and try it

Run from the root of this checkout as an unprivileged user in a clean Bash
environment. The commands require Clang, Meson, Ninja, a recent Bison and
Flex on PATH, Perl and IPC::Run for TAP. The build, installed files, private
cluster and logs go into a new sibling directory named `waits-v13-lab`.
Only the socket directory is temporary. Keep its absolute path under 70 bytes.

```bash
(
  set -euo pipefail
  umask 077
  src=$PWD
  mkdir ../waits-v13-lab
  cd ../waits-v13-lab
  lab=$PWD
  meson setup build "$src" --prefix="$lab/pg" \
    -Dicu=disabled -Dreadline=disabled -Ddocs=disabled -Dbuildtype=debugoptimized
  ninja -C build -j4
  meson install -C build --no-rebuild --quiet
  clang -O2 -Wall -Werror -DFRONTEND -Ibuild/src/include \
    -I"$src/src/include" -I"$src/src/backend/executor" \
    "$src/src/tools/waits_observer/reader.c" \
    build/src/common/libpgcommon.a build/src/port/libpgport.a -o reader

  export LC_ALL=C
  pg/bin/initdb -D data --no-locale -E UTF8 -A trust >initdb.log
  sock=$(mktemp -d /private/tmp/ew13.XXXXXXXX)
  export CF6753_PROBE="$sock"
  ./reader "$sock" >reader.log 2>&1 &
  peer=$!
  cleanup() {
    if test -f data/postmaster.pid; then
      pg/bin/pg_ctl -D data -m fast -w stop || return 1
    fi
    kill "$peer" 2>/dev/null || true
    wait "$peer" 2>/dev/null || true
    rm -f "$sock/s"
    rmdir "$sock"
  }
  trap cleanup EXIT
  for i in {1..100}; do
    test -S "$sock/s" && break
    kill -0 "$peer"
    sleep 0.05
  done
  test -S "$sock/s"
  pg/bin/pg_ctl -D data -l "$lab/server.log" \
    -o "-c listen_addresses='' -k $sock -p 56413" -w start
  pg/bin/psql -X -v ON_ERROR_STOP=1 -h "$sock" -p 56413 -d postgres <<'SQL'
SET max_parallel_workers_per_gather = 0;
EXPLAIN (ANALYZE, WAITS, TIMING OFF) SELECT pg_sleep(0.1);
EXPLAIN (ANALYZE, WAITS, TIMING OFF, FORMAT JSON) SELECT pg_sleep(0.1);
SQL
  pg/bin/pg_ctl -D data -m fast -w stop
  PG_TEST_USE_UNIX_SOCKET=1 meson test -C build -j 1 --no-rebuild \
    --suite setup --suite regress --suite test_explain_waits --print-errorlogs
)
```

Look for `Wait Sampling` at query level and `Wait Samples` on the Result
node. The sleep usually produces several `PgSleep` samples. Counts vary
with scheduling. Run the tests serially with the reader alive. Check that
the TAP test actually ran.

## Sampling and failure handling

Set `CF6753_PROBE` on the postmaster. The reader listens on `s` in that
directory. The backend creates a local mapping, unlinks its name after the
handshake and can reuse the connection for successive captures. The peer
never follows backend pointers. It draws intervals of 500 to 1500 microseconds
and retains at most 8192 observations by reservoir sampling. After capture
it can group identical retained observations and send their multiplicities.
The raw response remains available if grouping is unsuitable.

A missing reader or failed handshake raises an error when starting WAITS.
A failed final exchange discards the capture and reports sampling failure.
An unprofiled query does not require the reader. The wait reporting hooks
still have a disabled-path check. This branch makes no claim of zero
overhead, parallel attribution, or suitability for production.

## Cost of restoring the executor context

The slow tuple path now saves the prior token from one load of the
published word. An existing mask or an unsupported estate forces UNKNOWN,
so that path can skip the node lookup. An unknown token alone is
insufficient. A missing node ID can also produce UNKNOWN at depth zero,
where a child may still have a valid ID.

On normal return the linked scope supplies the surviving request.
Detaching a request clears the scope pointer before the request can be
freed. Read the current wait event again on return and compare both
halves of the word. The handler and error unwind path are unchanged.

A local comparison against `c07af7b` used PostgreSQL 20devel on native
macOS 26.6.2 arm64, Apple M4 Pro, 48 GiB, Apple Clang 17, Meson
`debugoptimized`, one serial query and an external reader. JIT and
parallel query were disabled. This was a shared desktop without CPU
pinning. Each comparison used 12 paired forward and reverse runs.

One test appended two one-row loopback postgres_fdw scans to a local
750,000-row scan and summed the result, once with buffer accounting
and once without it. With async-capable scans, all 1,500,006 tuple
calls used the slow path. The number of list elements visited during
restoration fell from 1,500,026 to 20. Both versions wrote the mapped
word four times in the executor publisher. This count excludes wait
hooks and capture start and stop.

The median change in main backend CPU with WAITS enabled was −1.74%
in a matched link order and −2.06% in independent default builds.
The latter comparison still showed about 25% extra CPU for WAITS
relative to OFF. The two FDW service backends are excluded. Async
execution still reports unknown context. This test measures the cost
of maintaining that state and provides no new node attribution.

There was no general speedup. In the independent builds a four-query
scan, limit and loop group used 0.48% more CPU, and a repeated hash
build group used 0.52% more. The first group never entered the changed
function. Code placement and run-to-run variation remain relevant.
