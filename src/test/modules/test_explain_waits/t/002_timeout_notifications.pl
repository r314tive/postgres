# Copyright (c) 2026, PostgreSQL Global Development Group

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use JSON::PP;
use Test::More;

plan skip_all => 'EXPLAIN wait sampling is not supported on Windows'
  if $windows_os;

my $node = PostgreSQL::Test::Cluster->new('notifications');
$node->init;
$node->append_conf('postgresql.conf', "autovacuum = off\njit = off\n");
$node->start;
$node->safe_psql('postgres', q[
CREATE EXTENSION test_explain_waits;
CREATE FUNCTION waits_latch_profile(milliseconds integer) RETURNS jsonb
LANGUAGE plpgsql AS $$
DECLARE plan jsonb;
BEGIN
  EXECUTE format('EXPLAIN (ANALYZE, WAITS, TIMING OFF, FORMAT JSON)
                  SELECT test_explain_waits_latch_probe(%s)', milliseconds)
    INTO plan;
  RETURN jsonb_build_object('sampling', plan->0->'Wait Sampling',
                           'probe', test_explain_waits_latch_stats());
END
$$;
CREATE FUNCTION waits_latch_recover(milliseconds integer) RETURNS jsonb
LANGUAGE plpgsql AS $$
DECLARE caught boolean := false; interrupted jsonb; recovered jsonb;
BEGIN
  BEGIN
    PERFORM waits_latch_profile(milliseconds);
  EXCEPTION WHEN query_canceled THEN
    caught := true;
    interrupted := test_explain_waits_latch_stats();
  END;
  recovered := waits_latch_profile(30);
  RETURN jsonb_build_object('caught', caught, 'interrupted', interrupted,
                           'recovered', recovered);
END
$$;
]);

# Both calls and the synthetic timeout must coexist in one backend.
is($node->safe_psql('postgres', q[
  SELECT (waits_latch_profile(50)->'sampling'->>'Delivered Observations')::int > 0;
  SELECT test_explain_waits_timeout_case('sampler_only')->>'passed';
  SELECT (waits_latch_profile(50)->'sampling'->>'Delivered Observations')::int > 0;
]), "t\ntrue\nt", 'dispatcher test leaves the sampler callback intact');

subtest 'notify according to the current due reasons' => sub {
  for my $case ('sampler_only', 'initially_mixed', 'becomes_due', 'not_due', 'inactive')
  {
    my $result = decode_json($node->safe_psql('postgres',
        "SET statement_timeout = '30s'; SELECT test_explain_waits_timeout_case('$case')"));
    note "$case: " . encode_json($result);
    ok($result->{controlled}, "$case reached its intended due-set state");
    ok($result->{passed}, "$case preserves the required latch notification");
  }
};

subtest 'two quiet reasons and an ordinary due reason' => sub {
  my $result = decode_json($node->safe_psql('postgres', q[
    SET statement_timeout = '30s'; SELECT test_explain_waits_quiet_pair();
  ]));
  note 'quiet pair: ' . encode_json($result);
  ok($result->{controlled}, 'all three callbacks ran once');
  ok($result->{passed}, 'ordinary reason notifies before quiet callbacks and cancels pending rearm');
};

subtest 'real latch wait with sampling' => sub {
  my $result = decode_json($node->safe_psql('postgres', q[
    SET statement_timeout = '30s';
    SELECT waits_latch_profile(100);
  ]));
  note 'real latch wait: ' . encode_json($result);
  ok($result->{probe}->{completed}, 'wait completes while capture is enabled');
  ok($result->{probe}->{timeout_returns} > 0, 'WaitLatch reaches its timeout');
  ok($result->{sampling}->{'Retained Samples'} > 0,
    'sampling continues while the caller remains in WaitLatch');
  ok(!$result->{sampling}->{'Sampling Failed'}, 'capture did not fail');
  # The deterministic dispatcher cases above test notification suppression.
  # Do not require a precise return count here: other notifications and early
  # or spurious signals still legitimately wake a latch waiter.
};

subtest 'statement timeout and recovery' => sub {
  my $result = decode_json($node->safe_psql('postgres', q[
    SET statement_timeout = '50ms';
    SELECT waits_latch_recover(5000);
  ]));
  note 'statement timeout: ' . encode_json($result);
  ok($result->{caught}, 'statement timeout still interrupts the profiled wait');
  ok(!$result->{interrupted}->{completed}, 'interrupted wait is not a success');
  ok($result->{recovered}->{probe}->{completed}, 'same backend completes a new wait');
  ok(!$result->{recovered}->{sampling}->{'Sampling Failed'}, 'new capture succeeds');
};

subtest 'explicit cancellation and recovery' => sub {
  my $session = $node->background_psql('postgres');
  $session->query_safe(q[
    SET statement_timeout = '30s';
    CREATE TEMP TABLE latch_recovery_result (data jsonb);
  ]);
  my $pid = $session->query_safe('SELECT pg_backend_pid()');
  $session->query_until(qr/latch_probe_started/, q[
\echo latch_probe_started
INSERT INTO latch_recovery_result SELECT waits_latch_recover(5000);
]);
  $node->poll_query_until('postgres', qq[
    SELECT state = 'active' AND wait_event = 'PgSleep'
    FROM pg_stat_activity WHERE pid = $pid
  ]) or die 'profiled backend did not enter the probe wait';
  is($node->safe_psql('postgres', "SELECT pg_cancel_backend($pid)"), 't',
    'cancel the test backend after observing its wait');
  my $result = decode_json($session->query_safe('SELECT data FROM latch_recovery_result'));
  note 'explicit cancellation: ' . encode_json($result);
  ok($result->{caught}, 'cancellation interrupts the profiled wait');
  ok(!$result->{interrupted}->{completed}, 'cancelled wait is not a success');
  ok($result->{recovered}->{probe}->{completed}, 'same backend completes a new wait');
  ok(!$result->{recovered}->{sampling}->{'Sampling Failed'}, 'new capture succeeds');
  is($session->query_safe('SELECT pg_backend_pid()'), $pid, 'backend is unchanged');
  $session->quit;
};

$node->stop;
done_testing();
