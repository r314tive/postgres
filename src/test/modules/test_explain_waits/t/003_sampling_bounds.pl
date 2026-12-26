# Copyright (c) 2026, PostgreSQL Global Development Group

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use JSON::PP;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('bounds');
$node->init;
$node->append_conf('postgresql.conf', "autovacuum = off\njit = off\n");
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION test_explain_waits');
is($node->safe_psql('postgres', 'SELECT test_explain_waits_prng_bounds()'), 't',
  'bounded PRNG preserves exact boundary draws and reports rejection');

is($node->safe_psql('postgres', 'SELECT test_explain_waits_retired_scope()'), 't',
  'restoring an expired scope leaves the next request intact');

if ($windows_os)
{
  # Sequence advances survive an error in the subtransaction.
  is($node->safe_psql('postgres', q[
    CREATE TEMP SEQUENCE waits_probe;
    PREPARE waits_p(bigint) AS SELECT $1;
    DO $$
    BEGIN
      EXECUTE 'EXPLAIN (ANALYZE, WAITS) EXECUTE waits_p(nextval(''waits_probe''))';
      RAISE EXCEPTION 'expected unsupported WAITS';
    EXCEPTION WHEN feature_not_supported THEN
      NULL;
    END $$;
    SELECT is_called FROM waits_probe;
    DO $$
    BEGIN
      EXECUTE 'EXPLAIN (ANALYZE, WAITS OFF) EXECUTE waits_p(nextval(''waits_probe''))';
    END $$;
    SELECT last_value FROM waits_probe;
  ]), "f\n1", 'reject WAITS before EXECUTE arguments, allow WAITS OFF');
  $node->stop;
  done_testing();
  exit;
}

for my $case ('repeat', 'cancel', 'reenable_due', 'replan', 'self_cancel')
{
  my $result = decode_json($node->safe_psql('postgres',
    "SET statement_timeout = '30s'; SELECT test_explain_waits_jitter_case('$case')"));
  note "$case: " . encode_json($result);
  ok($result->{controlled}, "$case runs one dispatcher with a slow ordinary callback");
  ok($result->{passed}, "$case preserves one jitter callback and scheduling intent");
}

$node->stop;
done_testing();
