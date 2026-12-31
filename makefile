#
# corDB - the coraine NGSI-LD broker's in-process database: its current-state plugins (corDB.so - with
# --troe corDB its history too - and ramDB.so) and ramDB's temporal plugin (troe/ramDB.so, a ring in RAM).
#
# Built against its siblings, as every Cor-Lib is (sources use -I.. and include "corTree/CorNode.h"),
# and against the broker's plugin interface - the DbDriver / TroeDriver headers - in the coraine
# checkout beside it (../coraine/src/lib). The broker resolves the NGSI-LD and Cor-Lib symbols the
# plugin calls at dlopen (it is linked -rdynamic), so the plugin links none of them.
#
#   make                 debug build (-DDEBUG -DCOR_T_ON), the same flags coraine's CMake gives a plugin
#   make BUILD=release   release build (-O2 -g, no traces)
#   make BUILD=coverage  instrumented (--coverage), as coraine's `make coverage` builds the broker
#   make install         into $(PLUGIN_DIR)/db/currentState (corDB.so, ramDB.so) and $(PLUGIN_DIR)/troe/temporal
#   make di / ci         install / clean + install
#   make test            the unit tests (test/) - also test-san, test-tsan, test-valgrind, coverage: README, "Unit tests"
#
# The broker's feature switches the sources read - a plugin must be built as its broker was:
#   COR_FEATURE_SUBSCRIPTIONS=0|1  COR_FEATURE_REGISTRATIONS=0|1   (default 1, as coraine's)
#
# Each flavour keeps its objects AND its plugins in obj/<BUILD> - switching flavours never leaves the other
# flavour's .so in place (a debug build after a release one relinks nothing, so a shared output would be
# the release one). OBJDIR and OUT move both elsewhere - coraine's reduced-build check builds a variant
# per configuration that way, without touching this tree's own builds.
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
CC           ?= gcc
COR_LIBS     ?= ..
CORAINE      ?= $(COR_LIBS)/coraine
PLUGIN_DIR   ?= /opt/seamware/plugins
BUILD        ?= debug
OBJDIR       ?= obj/$(BUILD)
OUT          ?= $(OBJDIR)

#
# The broker's plugin interface is what corDB is built against. Without the coraine checkout beside it
# (the corLibs umbrella builds the stack before coraine exists in a Docker build), corDB skips itself
# with the reason - coraine's own `make di` / `make i` build it. COR_DB_REQUIRED=1 makes that an error.
#
HAVE_CORAINE  = $(wildcard $(CORAINE)/src/lib/db/DbDriver.h)

COR_FEATURE_SUBSCRIPTIONS ?= 1
COR_FEATURE_REGISTRATIONS ?= 1

#
# COR_FEATURE_TYPE_INDEX - 1 | 0: every type's entities in a list of their own (corDbTypeIndex.h), for the
# queries by type; 0 leaves it out of the build, and a query by type walks the store
#
COR_FEATURE_TYPE_INDEX ?= 1

#
# COR_FEATURE_DB_INDEXES - 1 | 0, as the broker's: declared indexes (--dbValueIndexes, the admin API's
# /admin/indexes) - a value index of a declared attribute in every store (corDbValueIndex.h). 0 leaves them out
#
COR_FEATURE_DB_INDEXES ?= 1

#
# COR_WITH_GEOQ - 1 | 0, as the broker's makefile passes it: geo-queries. 0 compiles the broker's
# shared/geoMatch.c without GEOS (every geo match false, every geometry valid - the broker refuses
# geo-queries itself) and links without libgeos_c
#
COR_WITH_GEOQ ?= 1
ifeq ($(filter $(COR_WITH_GEOQ),0 1),)
$(error COR_WITH_GEOQ is 1 or 0, not '$(COR_WITH_GEOQ)')
endif

#
# COR_WITH_TROE_CORDB - 1 | 0, as the broker's makefile passes it: corDB's own temporal history (--troe corDB).
# 0 builds corDB.so without its TRoE part (corDbTroe.c, corDbTroeWrite.c): no troeRegister - the broker then
# offers no --troe corDB - and no history kept (corDbHistoryOn is set by troeRegister only), as ramDB.so. In the
# flags too (COR_FEATURE_TROE_CORDB): a change of it rebuilds and relinks
#
COR_WITH_TROE_CORDB ?= 1
ifeq ($(filter $(COR_WITH_TROE_CORDB),0 1),)
$(error COR_WITH_TROE_CORDB is 1 or 0, not '$(COR_WITH_TROE_CORDB)')
endif

INCLUDE       = -I$(COR_LIBS) -I$(CORAINE)/src/lib -I$(CORAINE)/src/plugins
DEFINES       = -DLOG_ON -DCOR_FEATURE_SUBSCRIPTIONS=$(COR_FEATURE_SUBSCRIPTIONS) -DCOR_FEATURE_REGISTRATIONS=$(COR_FEATURE_REGISTRATIONS) -DCOR_FEATURE_TYPE_INDEX=$(COR_FEATURE_TYPE_INDEX) -DCOR_FEATURE_DB_INDEXES=$(COR_FEATURE_DB_INDEXES) -DCOR_FEATURE_GEOQ=$(COR_WITH_GEOQ) -DCOR_FEATURE_TROE_CORDB=$(COR_WITH_TROE_CORDB) -DCOR_DB_TENANT_RELEASE=$(COR_DB_TENANT_RELEASE) -DCOR_DB_ENTITY_ATTR=$(COR_DB_ENTITY_ATTR)
# The current-state plugin's version; troe/corDbRegister.c defines its own
VERSION_DEF   = -DPLUGIN_VERSION=\"0.2.0\"
CFLAGS        = -Wall -Werror -Wundef -fPIC $(INCLUDE) $(DEFINES) -MMD -MP $(EXTRA_CFLAGS)

ifeq ($(BUILD),debug)
CFLAGS       += -g -DDEBUG -DCOR_T_ON
else ifeq ($(BUILD),release)
CFLAGS       += -O2 -g
else ifeq ($(BUILD),coverage)
CFLAGS       += -g -O0 --coverage -fprofile-update=atomic -DCOR_T_ON
EXTRA_LDFLAGS += --coverage
else ifneq ($(filter $(BUILD),cov san tsan c17 nomock),)
CFLAGS       += -g -DDEBUG -DCOR_T_ON                   # the unit tests' variants: debug, and what EXTRA_CFLAGS adds
else
$(error BUILD must be debug, release or coverage, not '$(BUILD)')
endif

ifeq ($(COR_WITH_GEOQ),1)
LIBS          = -lgeos_c -lm
else
LIBS          = -lm
endif

SOURCES       = corDbGlobals.c corDbIndex.c corDbStore.c corDbLog.c corDbPersist.c corDbReplay.c corDbHistory.c corDbHistoryWrite.c corDbTroe.c corDbTroeWrite.c corDbTimepoint.c corDbRegister.c corDbInit.c corDbClose.c corDbSnapshot.c corDbTenantDrop.c corDbTenantRelease.c corDbContext.c corDbSubscriptionStatsFlush.c \
                corDbEntityCreate.c corDbEntityBulkCreate.c corDbEntityBulkUpdate.c corDbEntityBulkMerge.c \
                corDbEntityBulkDelete.c corDbEntityRetrieve.c corDbEntityQuery.c corDbEntityDelete.c \
                corDbEntityMerge.c corDbEntityReplace.c corDbEntityAttrsSet.c corDbTypeList.c corDbAttrList.c \
                corDbGeoMatch.c corDbDoc.c corDbDocIndex.c corDbSysTimes.c

ifeq ($(COR_FEATURE_TYPE_INDEX),1)
SOURCES      += corDbTypeIndex.c
endif

ifeq ($(COR_WITH_TROE_CORDB),0)
SOURCES      := $(filter-out corDbTroe.c corDbTroeWrite.c,$(SOURCES))
endif

ifeq ($(COR_FEATURE_DB_INDEXES),1)
SOURCES      += corDbIndexes.c corDbValueIndex.c
endif

ifeq ($(COR_FEATURE_SUBSCRIPTIONS),1)
SOURCES      += corDbSubscriptionCreate.c corDbSubscriptionRetrieve.c corDbSubscriptionQuery.c \
                corDbSubscriptionUpdate.c corDbSubscriptionReplace.c corDbSubscriptionDelete.c
endif

ifeq ($(COR_FEATURE_REGISTRATIONS),1)
SOURCES      += corDbRegistrationCreate.c corDbRegistrationRetrieve.c corDbRegistrationQuery.c \
                corDbRegistrationUpdate.c corDbRegistrationDelete.c
endif

#
# The geo matcher is the broker's, shared with its mongoc plugin: compiled from the coraine checkout
#
GEOMATCH      = $(CORAINE)/src/plugins/shared/geoMatch.c

#
# The query's matching, ordering and paging are the broker's too (shared/dbEntityQuery.c, which its MongoDB
# history's timepoint query runs): corDB walks its store and indexes, the shared code judges each entity
#
ENTITYQUERY   = $(CORAINE)/src/plugins/shared/dbEntityQuery.c

#
# DbDriver.tenantRelease - the broker's call to free what a plugin hung on a Tenant, right before the Tenant
# is freed. corDB registers corDbTenantRelease when the DbDriver.h beside it has the field
# (COR_DB_TENANT_RELEASE=1); a coraine checkout from before it builds the plugin without - as before,
# a released tenant's store is then not freed.
#
# DbDriver.entityAttrRetrieve - an entity with one of its attributes - the same way (COR_DB_ENTITY_ATTR=1).
#
COR_DB_ENTITY_ATTR    = $(if $(shell grep -s -l 'DbEntityAttrRetrieveFunc' $(CORAINE)/src/lib/db/DbDriver.h),1,0)
COR_DB_TENANT_RELEASE = $(if $(shell grep -s -l 'DbTenantReleaseFunc' $(CORAINE)/src/lib/db/DbDriver.h),1,0)

#
# The DB plugin interface stamp (coraine's doc/plugin-architecture.md, "The DB plugin interface stamp"):
# a hash of the headers the broker and its DB / TRoE plugins share structs through, by coraine's
# tools/dbAbiStamp.sh - the one definition the broker's CMake uses too. Written into $(OBJDIR)/dbAbiStamp.h
# on every make, rewritten only when it changed. Every plugin here exports it (dbPluginAbi) from the
# broker's shared/dbPluginAbi.c, and every register function checks the broker's against it first: a
# plugin and a broker built against different headers refuse each other instead of corrupting memory.
# A coraine checkout without tools/dbAbiStamp.sh is older than the stamp: an error - a plugin built against
# it would carry no stamp, and check no broker's.
#
ABI_STAMP_SH  = $(CORAINE)/tools/dbAbiStamp.sh
ABI_PLUGIN    = $(CORAINE)/src/plugins/shared/dbPluginAbi.c
ABI_OBJECT    = $(OBJDIR)/dbPluginAbi.o

OBJECTS       = $(SOURCES:%.c=$(OBJDIR)/%.o) $(OBJDIR)/geoMatch.o $(OBJDIR)/dbEntityQuery.o $(ABI_OBJECT)
TROE_OBJECTS  = $(OBJDIR)/troe/ramDbRegister.o $(ABI_OBJECT)

#
# ramDB - corDB in RAM only: the same sources built with COR_DB_RAM_ONLY=1 - no disk options, no
# history (corDbTroe.c left out: no troeRegister, so the broker refuses --troe corDB with it). For a
# deployment that wants the fastest pub/sub and accepts that a restart starts empty.
#
RAM_OBJDIR    = $(OBJDIR)/ram
RAM_SOURCES   = $(filter-out corDbTroe.c corDbTroeWrite.c,$(SOURCES))
RAM_OBJECTS   = $(RAM_SOURCES:%.c=$(RAM_OBJDIR)/%.o) $(OBJDIR)/geoMatch.o $(OBJDIR)/dbEntityQuery.o $(ABI_OBJECT)

DEPS          = $(OBJECTS:.o=.d) $(TROE_OBJECTS:.o=.d) $(RAM_SOURCES:%.c=$(RAM_OBJDIR)/%.d) $(TEST_OBJECTS:.o=.d)

#
# corDBTest - the unit tests: test/*Test.c, and the runner every cor library uses for its own (../corBase/corUnitTest.c).
# They call corDB.so's functions through its headers, linked with its objects - no broker, no dlopen: test/testBroker.c
# stands in for the few functions that are the broker's (its tenants). `make test` builds and runs them; they stay in obj/.
#
TEST          = $(OBJDIR)/corDBTest
TEST_SOURCES  = $(wildcard test/*Test.c) test/mocks.c
TEST_HELPERS  = test/testBroker.c test/testDb.c
TEST_OBJECTS  = $(TEST_SOURCES:%.c=$(OBJDIR)/%.o) $(TEST_HELPERS:%.c=$(OBJDIR)/%.o) $(OBJDIR)/test/corUnitTest.o
TEST_DIRS     = corNgsild corJsonld corHash corRest corHttp corArgs corJson corTree corAlloc corLog corBase
TEST_ARCHIVES = $(foreach d,$(TEST_DIRS),$(COR_LIBS)/$(d)/lib$(d).a)

#
# The mocks - test/mocks.h names the system's functions that a test can replace: the linker sends the calls to them
#
MOCKS         = $(shell awk -F', *' '/^COR_MOCK/ { print $$2 }' test/mocks.h)
TEST_LIBS     = $(LIBS) -lssl -lcrypto -lmicrohttpd -lpthread -ldl -Wl,--export-dynamic-symbol=coraineDbAbi $(MOCKS:%=-Wl,--wrap=%) $(TEST_LDFLAGS)

PLUGIN        = $(OUT)/corDB.so
RAM_PLUGIN    = $(OUT)/ramDB.so
TROE_PLUGIN   = $(OUT)/troe/ramDB.so

ifeq ($(HAVE_CORAINE),)
ifeq ($(COR_DB_REQUIRED),1)
$(error corDB: $(CORAINE)/src/lib/db/DbDriver.h not found - the coraine checkout must be beside corDB)
endif
all install i di ci cdi debug:
	@echo "corDB: skipped - no coraine checkout at $(CORAINE) (the broker's plugin interface); coraine's make di builds it"
clean:
	rm -rf obj *~
.PHONY: all install i di ci cdi debug clean
else

ifeq ($(wildcard $(ABI_STAMP_SH)),)
ifneq ($(MAKECMDGOALS),clean)
$(error corDB: $(ABI_STAMP_SH) not found - the coraine checkout beside corDB is older than the DB plugin interface stamp)
endif
endif

ifeq ($(wildcard $(ENTITYQUERY)),)
ifneq ($(MAKECMDGOALS),clean)
$(error corDB: $(ENTITYQUERY) not found - the coraine checkout beside corDB is older than its shared entity query (coraine#664))
endif
endif

all: $(PLUGIN) $(TROE_PLUGIN) $(RAM_PLUGIN)

$(RAM_PLUGIN): $(RAM_OBJECTS)
	@mkdir -p $(dir $@)
	$(CC) -shared $(RAM_OBJECTS) -o $@ $(LIBS) $(EXTRA_LDFLAGS)

$(PLUGIN): $(OBJECTS)
	@mkdir -p $(dir $@)
	$(CC) -shared $(OBJECTS) -o $@ $(LIBS) $(EXTRA_LDFLAGS)

$(TROE_PLUGIN): $(TROE_OBJECTS)
	@mkdir -p $(dir $@)
	$(CC) -shared $(TROE_OBJECTS) -o $@ $(EXTRA_LDFLAGS)

#
# The flags are a dependency: a change of BUILD, a feature switch or EXTRA_CFLAGS rebuilds everything
#
$(OBJDIR)/.flags: FORCE
	@mkdir -p $(OBJDIR)
	@echo '$(CC) $(CFLAGS)' | cmp -s - $@ || echo '$(CC) $(CFLAGS)' > $@
FORCE:

$(OBJDIR)/troe/%.o: troe/%.c $(OBJDIR)/.flags
	@mkdir -p $(dir $@)
	$(CC) $(CFLAGS) -c $< -o $@

$(OBJDIR)/%.o: %.c $(OBJDIR)/.flags
	@mkdir -p $(dir $@)
	$(CC) $(CFLAGS) $(VERSION_DEF) -DCOR_DB_RAM_ONLY=0 -c $< -o $@

$(RAM_OBJDIR)/%.o: %.c $(OBJDIR)/.flags
	@mkdir -p $(dir $@)
	$(CC) $(CFLAGS) $(VERSION_DEF) -DCOR_DB_RAM_ONLY=1 -c $< -o $@

#
# geoMatch.o, dbEntityQuery.o and dbPluginAbi.o are compiled from the coraine checkout ($(CORAINE)) - which coraine's makefile
# names, and which may be a worktree that is gone by the next build. -MP gives each header of the .d file a
# rule of its own; the source gets one here, so a .d naming a checkout that is no more is no error: the
# object is rebuilt anyway, CORAINE being in the flags
#
$(OBJDIR)/geoMatch.o: $(GEOMATCH) $(OBJDIR)/.flags
	$(CC) $(CFLAGS) -c $< -o $@
	@echo '$<:' >> $(@:.o=.d)

$(OBJDIR)/dbEntityQuery.o: $(ENTITYQUERY) $(OBJDIR)/.flags
	$(CC) $(CFLAGS) -c $< -o $@
	@echo '$<:' >> $(@:.o=.d)

$(OBJDIR)/dbAbiStamp.h: FORCE
	@mkdir -p $(OBJDIR)
	@COR_LIBS=$(COR_LIBS) $(ABI_STAMP_SH) --header $@

$(OBJDIR)/dbPluginAbi.o: $(ABI_PLUGIN) $(OBJDIR)/dbAbiStamp.h $(OBJDIR)/.flags
	$(CC) $(CFLAGS) -I$(OBJDIR) -c $< -o $@
	@echo '$<:' >> $(@:.o=.d)

#
# The tests: their objects need the broker's stamp (testBroker.c exports it as the broker does) and the runner
#
$(TEST): $(OBJECTS) $(TEST_OBJECTS) $(TEST_ARCHIVES)
	$(CC) -o $@ $(TEST_OBJECTS) $(OBJECTS) -Wl,--start-group $(TEST_ARCHIVES) -Wl,--end-group $(TEST_LIBS)

$(OBJDIR)/test/%.o: test/%.c $(OBJDIR)/dbAbiStamp.h $(OBJDIR)/.flags
	@mkdir -p $(dir $@)
	$(CC) $(CFLAGS) $(VERSION_DEF) -D_GNU_SOURCE -DCOR_DB_RAM_ONLY=0 -I. -I$(OBJDIR) -c $< -o $@

# The crash/disk tests fork many children that each wait seconds for a background pause; a loaded CI runner
# stretches that, so the harness hang-timeout is raised here from its 20 s default (the sanitizer build already
# uses 120 s). It only caps a true hang - a passing test still ends in milliseconds to a few seconds.
$(OBJDIR)/test/corUnitTest.o: $(COR_LIBS)/corBase/corUnitTest.c $(OBJDIR)/.flags
	@mkdir -p $(dir $@)
	$(CC) $(CFLAGS) -D_GNU_SOURCE -DCOR_UNIT_TEST_ALARM=120 -c $< -o $@

#
# test            the unit tests; T="<text> ..." - only those with the text in their name: make test T=corDbLog
# test-san        under the address and undefined-behaviour sanitizers
# test-tsan       under the thread sanitizer
# test-valgrind   under valgrind: an error or a leak fails the test it is in
# coverage        the lines each source file has, and how many of them the tests ran. The counters of a run go to a new
#                 directory, obj/cov/run.*: no run adds to another's
#
# COR_DB_TEST_STEP=<n>: the tests that go through every byte of a file go through every n-th - each is a store recovered in a
# process of its own, slow under a checker. COR_TREE_HEAP=malloc: the trees' nodes from malloc, where a checker sees each - corTree's
# own heap is a 32 GB range of addresses
#
test: $(TEST)
	$(TEST) $(T)

test-san:
	$(MAKE) BUILD=san EXTRA_CFLAGS="$(EXTRA_CFLAGS) -U_FORTIFY_SOURCE -fsanitize=address,undefined -fno-sanitize-recover=undefined" \
	        TEST_LDFLAGS="-fsanitize=address,undefined" obj/san/corDBTest
	COR_TREE_HEAP=malloc COR_DB_TEST_STEP=5 obj/san/corDBTest $(T)

test-tsan:
	$(MAKE) BUILD=tsan EXTRA_CFLAGS="$(EXTRA_CFLAGS) -O1 -U_FORTIFY_SOURCE -fsanitize=thread" TEST_LDFLAGS="-fsanitize=thread" obj/tsan/corDBTest
	TSAN_OPTIONS="suppressions=test/tsan.supp atexit_sleep_ms=0" COR_DB_TEST_STEP=29 obj/tsan/corDBTest $(T)

#
# valgrind looks for debug information in every file that is mapped, the store's logs too, and some versions (Ubuntu 24.04's) say
# of each that it has none: two lines, thousands of them in a run. Only those two are left out - the exit status is valgrind's
#
VG_NOISE = -e '/^==[0-9]*== warning: connection to image .*\.cor failed$$/d' -e '/^==[0-9]*== *cannot read program headers *$$/d'

test-valgrind: SHELL = /bin/bash
test-valgrind: $(TEST)
	set -o pipefail; COR_TREE_HEAP=malloc COR_DB_TEST_STEP=67 valgrind -q --vgdb=no --leak-check=full --errors-for-leak-kinds=definite,indirect --error-exitcode=9 $(TEST) $(T) 2>&1 | sed -u $(VG_NOISE)

coverage:
	$(MAKE) BUILD=cov EXTRA_CFLAGS="$(EXTRA_CFLAGS) -O0 --coverage -fprofile-update=atomic -DCOR_TEST_COVERAGE" TEST_LDFLAGS=--coverage obj/cov/corDBTest
	@run=$$(mktemp -d $(CURDIR)/obj/cov/run.XXXXXX);                                                                           \
	cp obj/cov/*.gcno obj/cov/test/*.gcno $$run;                                                                               \
	GCOV_PREFIX=$$run GCOV_PREFIX_STRIP=99 obj/cov/corDBTest $(T) > obj/cov/test.log || { cat obj/cov/test.log; exit 1; };      \
	for f in $(SOURCES) troe/ramDbRegister.c; do                                                                               \
	  o=$$run/$$(basename $$f .c).o; test $$f = troe/ramDbRegister.c && o=$$run/ramDbRegisterTest.o;                            \
	  gcov -n -o $$o $$f 2> /dev/null | grep -A1 "/\?$$f'$$" | sed -n "s/^Lines executed:\([0-9.]*\)% of \([0-9]*\)/\1 \2 $$(basename $$f)/p"; \
	done | sort -n | awk '{ hit += $$1 * $$2 / 100; all += $$2; printf "%6.1f %%  %4d  %s\n", $$1, $$2, $$3 }                   \
	                      END { printf "%6.1f %%  %4d  all\n", 100 * hit / all, all }'

install: all
	mkdir -p $(PLUGIN_DIR)/db/currentState $(PLUGIN_DIR)/troe/temporal
	$(call installFile,$(PLUGIN),$(PLUGIN_DIR)/db/currentState/corDB.so)
	$(call installFile,$(TROE_PLUGIN),$(PLUGIN_DIR)/troe/temporal/ramDB.so)
	rm -f $(PLUGIN_DIR)/troe/temporal/corDB.so                  # the ring's old name: --troe corDB is corDB.so's own now
	$(call installFile,$(RAM_PLUGIN),$(PLUGIN_DIR)/db/currentState/ramDB.so)

i:     install
di:    install
ci:    clean install
cdi:   clean install
debug: all

#
# installFile <file> <path> - a NEW file at <path>: copied beside it, then renamed over it.
#
# Never `cp` onto an installed plugin: cp rewrites the existing file in place - the same inode - and
# a running broker has that inode mapped (dlopen). Its code then changes under it, and the broker
# dies of SIGSEGV within seconds, in whichever thread next runs plugin code (corPeriodic, once a
# second). A rename leaves the running broker its old file; the next start loads the new one.
#
installFile = cp -p $(1) $(dir $(2)).$(notdir $(2)).new && mv -f $(dir $(2)).$(notdir $(2)).new $(2)

clean:
	rm -rf obj *~

-include $(DEPS)

.PHONY: all install i di ci cdi debug clean test test-san test-tsan test-valgrind coverage FORCE

endif
