# src/test/modules/test_explain_waits/Makefile

MODULE_big = test_explain_waits
OBJS = \
	$(WIN32RES) \
	test_explain_waits.o
PGFILEDESC = "test_explain_waits - test EXPLAIN wait sampling"

EXTENSION = test_explain_waits
DATA = test_explain_waits--1.0.sql

TAP_TESTS = 1

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = src/test/modules/test_explain_waits
top_builddir = ../../../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif
