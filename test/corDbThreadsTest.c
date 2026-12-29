//
// FILE            corDbThreadsTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// Many at once: requests that write and read, the temporal API, tenants that come and go, and the threads of the store - which
// sync, snapshot and roll meanwhile. What a write changes together is seen together, never what was before it after it; and
// the next start has every write that was answered.
//
#include <pthread.h>                                     // pthread_create
#include <stdio.h>                                       // snprintf
#include <stdlib.h>                                      // free
#include <string.h>                                      // strcmp

#include "corNgsild/ldQParse.h"                          // ldQParseStored
#include "corAlloc/corAllocStrdup.h"                     // corAllocStrdup
#include "corRest/CorRestState.h"                        // corRest
#include "corTree/corTreeBuilder.h"                      // corTreeArray
#include "corTree/corTreeLookup.h"                       // corTreeLookup
#include "db/DbQueryFilter.h"                            // DbQueryFilter
#include "troe/TroeDriver.h"                             // TroeDriver

#include "corDB/corDbGlobals.h"                          // corDbSnapshotEvery
#include "corDB/corDbHistory.h"                          // corDbHistoryOn
#include "corDB/corDbStore.h"                            // corDbStoreOf
#include "corDB/test/testDb.h"                           // dbRun

extern void troeRegister(TroeDriver* driverP);

enum { Writers = 4, IdsEach = 25 };

static int  doneV[Writers][IdsEach];                     // the last value that was answered (atomic); 0: none
static bool over = false;
static int  writes;                                      // of each writer



static CorNode* pairOf(int w, int ix, int value)
{
  return entity("{'id':'urn:E:%d:%d','type':'T%d','urn:a':{'type':'Property','value':%d},'urn:b':{'type':'Property','value':%d}}", w, ix, w, value, value);
}

static void* writer(void* arg)
{
  int  w = (int) (long) arg;
  char id[40];

  for (int n = 1; n <= writes; n++)
  {
    int           ix      = (n * 7) % IdsEach;
    LdMergeReport report  = { NULL };
    CorNode*      oldP    = NULL;
    int           resultV[1];
    int           r;

    snprintf(id, sizeof(id), "urn:E:%d:%d", w, ix);
    request();
    if (doneV[w][ix] == 0)
      r = db.entityCreate(&tenant0, id, pairOf(w, ix, n));
    else if ((n % 3) == 0)
      r = db.entityReplace(&tenant0, id, pairOf(w, ix, n), &oldP);
    else if ((n % 3) == 1)
    {
      CorNode* arrayP = corTreeArray(corRest.kallocP, NULL);
      corTreeChildAdd(arrayP, pairOf(w, ix, n));
      r = db.entityBulkUpdate(&tenant0, arrayP, resultV);
    }
    else
      r = db.entityAttrsSet(&tenant0, id, entity("{'urn:a':{'type':'Property','value':%d},'urn:b':{'type':'Property','value':%d}}", n, n), true, corRest.requestStartTime, &report);

    COR_CHECK_INT(r, DB_OK);
    COR_CHECK_INT(corRest.out.lateStatus, 0);
    __atomic_store_n(&doneV[w][ix], n, __ATOMIC_RELEASE);

    if ((n % 50) == 0)                                   // one that comes and goes
    {
      snprintf(id, sizeof(id), "urn:G:%d", w);
      COR_CHECK_INT(entityPut(&tenant0, "{'id':'%s','type':'Gone'}", id), DB_OK);
      request();
      COR_CHECK_INT(db.entityDelete(&tenant0, id), DB_OK);
    }
  }

  requestEnd();
  return NULL;
}

static bool pairIs(CorNode* entityP, int atLeast)
{
  int a = (int) corTreeLookup(corTreeLookup(corTreeLookup(entityP, "urn:a"), "@none"), "value")->value.i;
  int b = (int) corTreeLookup(corTreeLookup(corTreeLookup(entityP, "urn:b"), "@none"), "value")->value.i;

  return COR_CHECK_INT(a, b) && COR_CHECK(a >= atLeast);
}

static void* reader(void* arg)
{
  int seed = (int) (long) arg;

  for (int n = seed; __atomic_load_n(&over, __ATOMIC_ACQUIRE) == false; n += 13)
  {
    int  w  = n % Writers;
    int  ix = (n / Writers) % IdsEach;
    char text[60];

    if (testStep() > 50)                                 // valgrind runs one thread at a time: the writers' turn
      msSleep(5);
    request();
    if ((n % 2) == 0)
    {
      CorNode* entityP = NULL;
      int      atLeast = __atomic_load_n(&doneV[w][ix], __ATOMIC_ACQUIRE);

      snprintf(text, sizeof(text), "urn:E:%d:%d", w, ix);
      int r = db.entityRetrieve(&tenant0, text, &entityP);
      if ((atLeast > 0) && COR_CHECK_INT(r, DB_OK))
        pairIs(entityP, atLeast);
    }
    else
    {
      DbQueryFilter filter = { 0 };
      CorNode*      arrayP = NULL;
      char*         typeV[2] = { text, NULL };
      char          q[40];

      snprintf(text, sizeof(text), "T%d", w);
      snprintf(q, sizeof(q), "urn:a>=%d", n % 200);
      filter.typeV   = ((n % 3) == 0) ? NULL : typeV;
      filter.unpaged = true;
      filter.count   = true;
      filter.qExpr   = ldQParseStored(corAllocStrdup(corRest.kallocP, q), corRest.kallocP);
      if (COR_CHECK_INT(db.entityQuery(&tenant0, &filter, &arrayP), DB_OK))
      {
        int got = 0;
        for (CorNode* eP = arrayP->value.head; eP != NULL; eP = eP->next, got++)
          pairIs(eP, n % 200);
        COR_CHECK_INT(filter.totalCount, got);
      }
    }
  }

  requestEnd();
  return NULL;
}

static void* historian(void* arg)
{
  (void) arg;

  for (int n = 0; __atomic_load_n(&over, __ATOMIC_ACQUIRE) == false; n++)
  {
    TroeQueryFilter filter;
    TroeRangeInfo   range;
    CorNode*        entityP = NULL;
    char            id[40];

    msSleep(1);                                          // a query holds the history: not all the time
    request();
    memset(&filter, 0, sizeof(filter));
    memset(&range,  0, sizeof(range));
    filter.timeproperty = "modifiedAt";
    snprintf(id, sizeof(id), "urn:E:%d:%d", n % Writers, n % IdsEach);
    int atLeast = __atomic_load_n(&doneV[n % Writers][n % IdsEach], __ATOMIC_ACQUIRE);
    int r       = troe.entityTemporalRetrieve(&tenant0, id, &filter, &entityP, &range);
    if ((atLeast > 0) && COR_CHECK_INT(r, TROE_OK))
    {
      int last = 0;
      for (CorNode* iP = corTreeLookup(entityP, "urn:a")->value.head; iP != NULL; iP = iP->next)
      {
        int v = (int) corTreeLookup(iP, "value")->value.i;
        if (v > last)
          last = v;
      }
      COR_CHECK(last >= atLeast);
    }

    if ((n % 5) == 0)
    {
      request();
      COR_CHECK(troe.entityTemporalCreate(&tenant0, json("{'id':'urn:H:1','type':'H','p':{'type':'Property','value':%d}}", n)) >= 0);
    }
  }

  requestEnd();
  return NULL;
}

static void* tenants(void* arg)
{
  (void) arg;

  for (int n = 0; __atomic_load_n(&over, __ATOMIC_ACQUIRE) == false; n++)
  {
    Tenant* tP = tenantGetOrCreate("office");

    if (testStep() > 50)
      msSleep(20);
    for (int ix = 0; ix < 5; ix++)
      COR_CHECK_INT(entityPut(tP, "{'id':'urn:E:%d','type':'T','p':{'type':'Property','value':%d}}", ix, n), DB_OK);
    COR_CHECK_INT(db.tenantDrop(tP), DB_OK);
    if ((n % 2) == 0)
      COR_CHECK_INT(db.tenantRelease(tP), DB_OK);
  }

  requestEnd();
  return NULL;
}

static void manyAtOnce(void* path)
{
  pthread_t writerV[Writers];
  pthread_t readerV[5];

  for (int ix = 0; ix < Writers; ix++)
    pthread_create(&writerV[ix], NULL, writer, (void*) (long) ix);
  for (int ix = 0; ix < 3; ix++)
    pthread_create(&readerV[ix], NULL, reader, (void*) (long) ix);
  pthread_create(&readerV[3], NULL, tenants, NULL);
  if (corDbHistoryOn)
    pthread_create(&readerV[4], NULL, historian, NULL);

  for (int ix = 0; ix < Writers; ix++)
    pthread_join(writerV[ix], NULL);
  __atomic_store_n(&over, true, __ATOMIC_RELEASE);
  for (int ix = 0; ix < (corDbHistoryOn ? 5 : 4); ix++)
    pthread_join(readerV[ix], NULL);

  for (int w = 0; w < Writers; w++)
  {
    for (int ix = 0; ix < IdsEach; ix++)
    {
      char     id[40];
      CorNode* entityP = NULL;

      request();
      snprintf(id, sizeof(id), "urn:E:%d:%d", w, ix);
      if (COR_CHECK_INT(db.entityRetrieve(&tenant0, id, &entityP), DB_OK))
        pairIs(entityP, doneV[w][ix]);
    }
  }
  db.tenantDrop(tenantGetOrCreate("office"));
  dbDumpTo(path);
}

static void atOnce(int ix)
{
  logNew();
  corDbHistoryOn     = (ix != 1);
  corDbSync          = (ix == 0) ? "request" : "interval";
  corDbSyncInterval  = 5;
  corDbSnapshotEvery = 1;
  corDbLockPrefer    = (ix == 2) ? "writes" : "reads";
  corDbIndexesOption = (ix == 2) ? "" : "urn:a";
  writes             = ((testStep() == 1) ? 1500 : (testStep() > 50) ? 100 : 200) / ((ix == 0) ? 3 : 1);

  COR_CHECK_INT(dbRun(DbCrash, manyAtOnce, (void*) dbPath("was")), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, dbDumpTo, (void*) dbPath("is")), DbRanOk);
  COR_CHECK(dumpsEqual(dbPath("is"), dbPath("was")));
}

COR_TEST(manyThreads)
{
  dbDirNew();
  troeRegister(&troe);
  dbParallel(3, atOnce);
}



// -----------------------------------------------------------------------------
//
// aReadWhileTheHistoryIsBusy - a temporal query holds the history, and a write waits for it: a read of the entities does not
//
static int step = 0;

static void* writeWaits(void* arg)
{
  (void) arg;
  COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:E:2','type':'T','urn:a':{'type':'Property','value':1}}"), DB_OK);
  __atomic_store_n(&step, 2, __ATOMIC_RELEASE);
  requestEnd();
  return NULL;
}

static void* readDoesNot(void* arg)
{
  CorNode* entityP = NULL;

  (void) arg;
  do
  {
    msSleep(1);
    request();                                           // the write is in the store before it waits
  } while (db.entityRetrieve(&tenant0, "urn:E:2", &entityP) != DB_OK);

  int no = 0;
  __atomic_compare_exchange_n(&step, &no, 1, false, __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE);
  requestEnd();
  return NULL;
}

static void historyBusy(void* arg)
{
  pthread_t writeTid;
  pthread_t readTid;

  (void) arg;
  COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:E:1','type':'T','urn:a':{'type':'Property','value':1}}"), DB_OK);

  CorDbStore* storeP = corDbStoreOf(&tenant0);

  pthread_mutex_lock(&storeP->histMutex);                // as a query of the history does

  pthread_create(&writeTid, NULL, writeWaits,  NULL);
  pthread_create(&readTid,  NULL, readDoesNot, NULL);
  for (int ms = 0; (ms < 3000) && (__atomic_load_n(&step, __ATOMIC_ACQUIRE) == 0); ms++)
    msSleep(1);
  COR_CHECK_INT(__atomic_load_n(&step, __ATOMIC_ACQUIRE), 1);

  pthread_mutex_unlock(&storeP->histMutex);
  pthread_join(writeTid, NULL);
  pthread_join(readTid, NULL);
}

COR_TEST(aReadWhileTheHistoryIsBusy)
{
  dbDirNew();
  corDbHistoryOn = true;
  COR_CHECK_INT(dbRun(DbClose, historyBusy, NULL), DbRanOk);
}
