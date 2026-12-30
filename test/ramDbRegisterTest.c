//
// FILE            ramDbRegisterTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// ramDB's temporal plugin (--troe ramDB): a ring of the last 256 events. It is a plugin of its own, with corDB's function
// names, so it is compiled in here.
//
#include <stdio.h>                                       // snprintf
#include <string.h>                                      // memset

#include "corRest/CorRestState.h"                        // corRest
#include "corTree/corTreeLookup.h"                       // corTreeLookup

#undef  PLUGIN_VERSION
#define troeRegister ramDbTroeRegister
#include "troe/ramDbRegister.c"
#undef  troeRegister

#include "testDb.h"                                      // request, text



// -----------------------------------------------------------------------------
//
// dump -
//
static TroeDriver driver;

static CorNode* dump(void)
{
  request();

  CorNode* rootP = corTreeObject(corRest.kallocP, NULL);

  driver.dumpInfo(corRest.kallocP, rootP);
  return corTreeLookup(rootP, "events");
}

static int count(CorNode* arrayP)
{
  int n = 0;

  for (CorNode* nP = arrayP->value.head; nP != NULL; nP = nP->next)
    ++n;
  return n;
}

static void event(TroeOp op, const char* entityId, const char* entityType, const char* attrName, const char* datasetId, uint64_t ns)
{
  TroeEvent ev;

  memset(&ev, 0, sizeof(ev));
  ev.op           = op;
  ev.entityId     = entityId;
  ev.entityType   = entityType;
  ev.attrName     = attrName;
  ev.datasetId    = datasetId;
  ev.modifiedAtNs = ns;

  COR_CHECK_INT((attrName != NULL) ? driver.attrEvent(&ev) : driver.entityEvent(&ev), TROE_OK);
}

COR_TEST(theRing)
{
  static const TroeOp opV[]   = { TroeOpEntityCreated, TroeOpEntityReplaced, TroeOpEntityDeleted, TroeOpAttrCreated, TroeOpAttrModified, TroeOpAttrReplaced, TroeOpAttrDeleted, (TroeOp) 99 };
  static const char*  nameV[] = { "entityCreated", "entityReplaced", "entityDeleted", "attrCreated", "attrModified", "attrReplaced", "attrDeleted", "unknown" };

  dbDirNew();
  ramDbTroeRegister(&driver);
  COR_CHECK_STR(driver.alias, "ramDB");
  COR_CHECK_INT(driver.init(), TROE_OK);
  COR_CHECK_STR(text(dump()), "[]");

  event(TroeOpAttrModified, "urn:e:1", "Room", "temp", "urn:ds:1", 17);
  event(TroeOpEntityDeleted, NULL, NULL, NULL, NULL, 18);
  COR_CHECK_STR(text(dump()), "[{\"op\":\"attrModified\",\"modifiedAtNs\":17,\"entityId\":\"urn:e:1\",\"entityType\":\"Room\",\"attrName\":\"temp\",\"datasetId\":\"urn:ds:1\"},"
                              "{\"op\":\"entityDeleted\",\"modifiedAtNs\":18}]");

  for (int ix = 0; ix < 8; ix++)
    event(opV[ix], "urn:e:1", NULL, NULL, NULL, 100 + ix);

  CorNode* eventP = dump()->value.head->next->next;
  for (int ix = 0; ix < 8; ix++, eventP = eventP->next)
    COR_CHECK_STR(corTreeLookup(eventP, "op")->value.s, nameV[ix]);

  // The last 256, the oldest first
  for (int ix = 0; ix < 1000; ix++)
  {
    char id[40];

    snprintf(id, sizeof(id), "urn:n:%d", ix);
    event(TroeOpEntityCreated, id, "Room", NULL, NULL, ix);
  }
  COR_CHECK_INT(count(dump()), 256);
  COR_CHECK_STR(corTreeLookup(dump()->value.head, "entityId")->value.s, "urn:n:744");
  COR_CHECK_STR(corTreeLookup(dump()->value.tail, "entityId")->value.s, "urn:n:999");
}

#if defined(__linux__)
#include <malloc.h>                                      // mallinfo2
#include "mocks.h"                                       // mallocMock

#if defined(__linux__)    // mocks
static void* noMalloc(size_t size) { return NULL; }

//
// The memory is that of 256 events, however many there have been
//
COR_TEST(theRingsMemory)
{
  char name[1001];

  dbDirNew();
  ramDbTroeRegister(&driver);
  driver.init();
  memset(name, 'n', 1000);
  name[1000] = 0;

  for (int ix = 0; ix < 256; ix++)
    event(TroeOpAttrModified, name, name, name, name, ix);

  size_t before = mallinfo2().uordblks;

  for (int ix = 0; ix < 10000; ix++)
    event(TroeOpAttrModified, name, name, name, name, ix);
  COR_CHECK(mallinfo2().uordblks < before + 100000);

  // No memory: the event without its names
  mallocMock = noMalloc;
  event(TroeOpAttrModified, "urn:e:1", "Room", "temp", NULL, 7);
  mallocMock = __real_malloc;
  COR_CHECK_STR(text(dump()->value.tail), "{\"op\":\"attrModified\",\"modifiedAtNs\":7}");

  driver.close();
  COR_CHECK_STR(text(dump()), "[]");
  event(TroeOpAttrModified, "urn:e:1", "Room", "temp", NULL, 8);
  COR_CHECK_INT(count(dump()), 1);
  driver.close();
}
#endif  // __linux__
#endif  // mocks
