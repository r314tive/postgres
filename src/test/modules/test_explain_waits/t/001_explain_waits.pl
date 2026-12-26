# Copyright (c) 2026, PostgreSQL Global Development Group
use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use JSON::PP;
use Test::More;

plan skip_all => 'EXPLAIN wait sampling is not supported on Windows' if $windows_os;
my $node = PostgreSQL::Test::Cluster->new('waits');
$node->init;
$node->append_conf('postgresql.conf', "max_worker_processes=4\nmax_parallel_workers=4\njit=off\n");
$node->start;
$node->safe_psql('postgres', q[
CREATE EXTENSION test_explain_waits;
LOAD 'test_explain_waits';
CREATE FUNCTION waits_explain(query text) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE result jsonb;
BEGIN
  EXECUTE 'EXPLAIN (ANALYZE,WAITS,TIMING OFF,FORMAT JSON) ' || query INTO result;
  RETURN result;
END $$;
CREATE FUNCTION waits_error() RETURNS integer LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'executor error' USING ERRCODE='22012'; END $$;
CREATE FUNCTION waits_catch() RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  BEGIN PERFORM waits_error(); EXCEPTION WHEN division_by_zero THEN NULL; END;
  PERFORM test_explain_waits_context(true);
  PERFORM test_explain_waits_wait_sample();
END $$;
CREATE FUNCTION waits_recover() RETURNS jsonb LANGUAGE plpgsql AS $$
BEGIN
  BEGIN
    PERFORM waits_explain('SELECT waits_error()');
    RAISE EXCEPTION 'expected executor error';
  EXCEPTION WHEN division_by_zero THEN NULL;
  END;
  RETURN waits_explain('SELECT test_explain_waits_wait_sample()');
END $$;
CREATE FUNCTION waits_start_probe() RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE result jsonb;
BEGIN
  PERFORM test_explain_waits_start_probe();
  result := waits_explain('SELECT test_explain_waits_wait_sample()');
  RETURN jsonb_build_object('doc', result, 'probe', test_explain_waits_start_probe_status());
END $$;
CREATE FUNCTION waits_foreign_probe(instrument boolean) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE c refcursor := 'foreign_cursor'; v integer; result jsonb; ordinary boolean;
BEGIN
  PERFORM test_explain_waits_instrument(CASE WHEN instrument THEN 'foreign_cursor' ELSE '' END);
  OPEN c FOR SELECT test_explain_waits_cursor_sample() FROM generate_series(1,8);
  result := waits_explain($q$SELECT test_explain_waits_nested('FETCH NEXT FROM foreign_cursor')$q$);
  ordinary := test_explain_waits_unprofiled('foreign_cursor');
  FETCH c INTO v;
  ordinary := ordinary AND test_explain_waits_unprofiled('foreign_cursor') AND v=1;
  CLOSE c;
  PERFORM test_explain_waits_instrument('');
  RETURN jsonb_build_object('doc',result,'ordinary',ordinary);
END $$;
CREATE TABLE waits_parallel(id integer) WITH (parallel_workers=2);
INSERT INTO waits_parallel SELECT generate_series(1,10000);
ANALYZE waits_parallel;
]);
my $serial = q[SET statement_timeout='30s'; SET max_parallel_workers_per_gather=0;];
sub run_explain {
  my ($query) = @_;
  return decode_json($node->safe_psql('postgres', $serial . "EXPLAIN (ANALYZE,WAITS,TIMING OFF,FORMAT JSON) $query"))->[0];
}
sub check_counts {
  my ($n,$retained) = @_;
  return 0 unless $n->{'Retained Samples'} == $retained && !exists $n->{'Inclusive Samples'};
  my $sum = 0;
  for my $event (@{$n->{Events}}) {
    return 0 if exists $event->{'Inclusive Samples'};
    $sum += $event->{'Exclusive Samples'};
    my $share = $retained ? 100*$event->{'Exclusive Samples'}/$retained : 0;
    return 0 if abs($event->{'Exclusive Sample Share'}-$share)>0.00501;
  }
  return $sum==$n->{'Exclusive Samples'};
}
sub plan_sum {
  my ($plan,$retained) = @_;
  return undef unless check_counts($plan->{'Wait Samples'},$retained);
  my $sum=$plan->{'Wait Samples'}->{'Exclusive Samples'};
  for my $child (@{$plan->{Plans}//[]}) {
    my $part=plan_sum($child,$retained);
    return undef unless defined $part;
    $sum+=$part;
  }
  return $sum;
}
sub check_doc {
  my ($doc)=@_;
  my $p=$doc->{'Wait Sampling'}; my $retained=$p->{'Retained Samples'};
  return 0 unless 0 <= $retained && $retained<=8192 && $retained<=$p->{'Delivered Observations'} && !$p->{'Sampling Failed'};
  return 0 if exists $p->{'Nested Nodes'} || exists $p->{'Parallel Groups'};
  my $events=0; $events += $_->{Samples} for @{$p->{Events}};
  return 0 unless $events==$retained;
  my $nodes=plan_sum($doc->{Plan},$retained); return 0 unless defined $nodes && $nodes==$p->{'Node Samples'};
  my $phases=0;
  for my $phase (@{$p->{'Non-Node Phases'}}) {
    return 0 unless check_counts($phase,$retained);
    $phases+=$phase->{'Exclusive Samples'};
  }
  return 0 unless $phases==$p->{'Phase Samples'};
  return $nodes+$phases+$p->{'Unknown Context Samples'}+$p->{'Inactive Context Samples'}+$p->{'Unavailable Identity Samples'}==$retained;
}
subtest 'exclusive root population' => sub {
  my $empty=run_explain('SELECT 1');
  ok(check_doc($empty),'empty or zero-sample execution keeps the denominator');
  my $doc=run_explain('SELECT test_explain_waits_wait_sample()');
  ok(check_doc($doc),'exclusive node and phase counts partition observations');
  ok($doc->{'Wait Sampling'}->{'Node Samples'}>0,'root tuple receives a genuine retained observation');
  is($doc->{'Wait Sampling'}->{'Unknown Context Samples'},0,'root helper is known');
};
subtest 'interleaved scans keep their own wait events' => sub {
  $node->safe_psql('postgres', q[
    CREATE TABLE waits_left(k int PRIMARY KEY);
    CREATE TABLE waits_right(k int PRIMARY KEY);
    INSERT INTO waits_left SELECT generate_series(1, 15, 2);
    INSERT INTO waits_right SELECT generate_series(2, 16, 2);
    ANALYZE waits_left;
    ANALYZE waits_right;
  ]);
  for my $flip (0, 1)
  {
    my ($l, $r) = $flip ? ('true', 'false') : ('false', 'true');
    my $doc = decode_json($node->safe_psql('postgres', $serial . qq[
      SET enable_seqscan = off;
      SET enable_sort = off;
      SET enable_indexonlyscan = off;
      EXPLAIN (ANALYZE, WAITS, TIMING OFF, FORMAT JSON)
      (SELECT k FROM waits_left
       WHERE k >= 1 AND test_explain_waits_mark($l) ORDER BY k)
      UNION ALL
      (SELECT k FROM waits_right
       WHERE k >= 1 AND test_explain_waits_mark($r) ORDER BY k)
      ORDER BY k
    ]))->[0];
    ok(check_doc($doc), 'samples partition the capture');
    my $root = $doc->{Plan};
    is($root->{'Node Type'}, 'Merge Append', 'scans are interleaved');
    my %expected = (waits_left => $flip ? 'B' : 'A',
                    waits_right => $flip ? 'A' : 'B');
    for my $child (@{$root->{Plans}})
    {
      is($child->{'Node Type'}, 'Index Scan', 'ordered child');
      my $suffix = delete $expected{$child->{'Relation Name'}};
      my @events = map { $_->{'Wait Event'} }
        grep { $_->{'Wait Event'} =~ /^ExplainSibling/ && $_->{'Exclusive Samples'} }
        @{$child->{'Wait Samples'}->{Events}};
      is_deeply(\@events, ["ExplainSibling$suffix"], 'only the assigned event');
    }
    is(scalar keys %expected, 0, 'both relations visited');
    ok(!grep({ $_->{'Wait Event'} =~ /^ExplainSibling/ }
             @{$root->{'Wait Samples'}->{Events}}), 'no sibling event on parent');
  }
};
subtest 'nested SPI relation lock belongs to no outer node' => sub {
  $node->safe_psql('postgres', q[
    CREATE TABLE waits_lock(i int);
    CREATE FUNCTION waits_dynamic() RETURNS int LANGUAGE plpgsql AS $$
    BEGIN EXECUTE 'SELECT i FROM waits_lock'; RETURN 1; END $$;
  ]);
  my $holder = $node->background_psql('postgres');
  my $reader = $node->background_psql('postgres');
  $reader->query_safe(q[SET statement_timeout = '30s'; CREATE TEMP TABLE capture(doc jsonb)]);
  $reader->query_safe('SELECT test_explain_waits_cached()');
  for my $fn (qw(waits_dynamic test_explain_waits_cached)) {
    $reader->query_safe('TRUNCATE capture');
    $holder->query_safe('BEGIN; LOCK TABLE waits_lock IN ACCESS EXCLUSIVE MODE');
    my $pid = $reader->query_safe('SELECT pg_backend_pid()');
    $reader->query_until(qr/starting_capture/, qq[
\\echo starting_capture
INSERT INTO capture SELECT waits_explain('SELECT $fn()');
  ]);
    $node->poll_query_until('postgres', qq[
      SELECT EXISTS (SELECT FROM pg_locks WHERE pid = $pid
        AND relation = 'waits_lock'::regclass AND NOT granted)
    ]) or die 'nested query did not block';
    $holder->query_safe('SELECT pg_sleep(0.1); COMMIT');
    my $doc = decode_json($reader->query_safe('SELECT doc FROM capture'))->[0];
    my $w = $doc->{'Wait Sampling'};
    my ($lock) = grep { $_->{'Wait Event'} eq 'relation' } @{$w->{Events}};
    ok($lock && $lock->{Samples} > 0, 'observed the relation lock');
    ok($w->{'Unknown Context Samples'} >= $lock->{Samples}, 'lock samples fit unknown population');
    is(scalar(grep { $_->{'Wait Event'} eq 'relation' }
        @{$doc->{Plan}{'Wait Samples'}{Events}}), 0, 'no relation wait charged to outer Result');
  }
  $holder->quit;
  $reader->quit;
};

subtest 'excluded nested SQL and caught ERROR restore root token' => sub {
  my $doc=run_explain(q[SELECT test_explain_waits_nested('SELECT waits_catch()')]);
  ok(check_doc($doc),'population remains valid after caught nested ERROR');
  ok($doc->{'Wait Sampling'}->{'Unknown Context Samples'}>0,'excluded nested execution stays unknown');
};
subtest 'ExecutorStart hook cannot steal root ownership' => sub {
  my $result=decode_json($node->safe_psql('postgres',$serial.'SELECT waits_start_probe()'));
  ok($result->{probe},'nested start before root initialization used the unknown mask');
  ok(check_doc($result->{doc}->[0]),'root still starts and completes after the hook');
};
for my $instrument (0,1) {
  subtest 'foreign cursor remains ordinary, instrumentation '.$instrument => sub {
    my $result=decode_json($node->safe_psql('postgres',$serial."SELECT waits_foreign_probe(".($instrument?'true':'false').")"));
    my $doc=$result->{doc}->[0];
    ok(check_doc($doc),'profile containing foreign FETCH keeps denominator');
    ok($doc->{'Wait Sampling'}->{'Unknown Context Samples'}>0,'foreign cursor samples are unknown');
    ok($result->{ordinary},'cursor dispatch is ordinary during and after profile');
  };
}
subtest 'held cursor fetch masks and restores the root tuple token' => sub {
  my $doc = decode_json($node->safe_psql('postgres', $serial . q[
    BEGIN;
    DECLARE waits_held CURSOR WITH HOLD FOR VALUES (1), (2);
    COMMIT;
    EXPLAIN (ANALYZE, WAITS, TIMING OFF, FORMAT JSON)
      SELECT test_explain_waits_held();
  ]))->[0];
  ok(check_doc($doc), 'held cursor preserves the sample population');
};
subtest 'root abort permits same-backend recovery' => sub {
  my $doc=decode_json($node->safe_psql('postgres',$serial.'SELECT waits_recover()'))->[0];
  ok(check_doc($doc),'new profile succeeds after original ERROR');
  ok($doc->{'Wait Sampling'}->{'Node Samples'}>0,'new request receives known node observations');
};
subtest 'parallel plan is rejected before execution' => sub {
  my $settings=q[SET statement_timeout='30s'; SET debug_parallel_query=on;
    SET max_parallel_workers_per_gather=2; SET min_parallel_table_scan_size=0;
    SET parallel_setup_cost=0; SET parallel_tuple_cost=0;];
  my $plan=$node->safe_psql('postgres',$settings.'EXPLAIN (FORMAT JSON) SELECT sum(id) FROM waits_parallel');
  like($plan,qr/Gather/,'fixture really selects a parallel plan');
  my ($stdout,$stderr)=('','');
  my $rc=$node->psql('postgres',$settings.'EXPLAIN (ANALYZE,WAITS) SELECT sum(id) FROM waits_parallel',stdout=>\$stdout,stderr=>\$stderr);
  isnt($rc,0,'WAITS rejects the planned parallel execution');
  like($stderr,qr/serial|parallel/i,'error identifies unsupported scope');
};
$node->stop;
done_testing();
