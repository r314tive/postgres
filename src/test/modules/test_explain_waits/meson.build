# Copyright (c) 2026, PostgreSQL Global Development Group

test_explain_waits_sources = files('test_explain_waits.c')

if host_system == 'windows'
  test_explain_waits_sources += rc_lib_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'test_explain_waits',
    '--FILEDESC', 'test_explain_waits - test EXPLAIN wait sampling',])
endif

test_explain_waits = shared_module('test_explain_waits',
  test_explain_waits_sources,
  kwargs: pg_test_mod_args,
)
test_install_libs += test_explain_waits

test_install_data += files(
  'test_explain_waits.control',
  'test_explain_waits--1.0.sql',
)

tests += {
  'name': 'test_explain_waits',
  'sd': meson.current_source_dir(),
  'bd': meson.current_build_dir(),
  'tap': {
    'tests': [
      't/001_explain_waits.pl',
      't/002_timeout_notifications.pl',
      't/003_sampling_bounds.pl',
    ],
  },
}
