//
// FILE            corDbReplayTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <stdlib.h>                                      // free
#include <string.h>                                      // strcmp

#include "corRest/CorRestState.h"                        // corRest

#include "corDB/corDbReplay.h"                           // corDbReplay
#include "corDB/corDbStore.h"                            // corDbStoreOf

#include "mocks.h"                                       // mallocMock
#include "testDb.h"                                      // dbRun



static uint64_t seq = 0;

static bool replay(CorDbLogOp op, CorNode* bodyP)
{
  CorDbLogRecord rec = { op, ++seq, requestTime, bodyP };

  return corDbReplay(corDbStoreOf(&tenant0), &rec) == CorDbReplayOk;
}

static bool storeIs(const char* expected)
{
  char* buf = dbDump(&tenant0);
  bool  ok  = COR_CHECK_STR(buf, expected);

  free(buf);
  return ok;
}



// -----------------------------------------------------------------------------
//
// everyOp - put, put again (in its place), delete, delete again (nothing to do)
//
static void everyOp(void* unused)
{
  request();
  COR_CHECK(replay(CorDbLogEntityPut, json("{'id':'E1','type':'T','createdAt':1,'modifiedAt':1}")));
  COR_CHECK(replay(CorDbLogEntityPut, json("{'id':'E2','type':'T','a':{'@none':{'type':'Property','value':1,'createdAt':5,'modifiedAt':6}},'createdAt':5,'modifiedAt':6}")));
  COR_CHECK(replay(CorDbLogEntityPut, json("{'id':'E1','type':'U','createdAt':1,'modifiedAt':2}")));
  storeIs("entity {\"createdAt\":1,\"id\":\"E1\",\"modifiedAt\":2,\"type\":\"U\"}\n"
          "entity {\"a\":{\"@none\":{\"createdAt\":5,\"modifiedAt\":6,\"type\":\"Property\",\"value\":1}},\"createdAt\":5,\"id\":\"E2\",\"modifiedAt\":6,\"type\":\"T\"}\n");

  COR_CHECK(replay(CorDbLogAttrsPut, json("{'id':'E2','attrs':{'b':{'@none':{'type':'Property','value':2,'createdAt':7,'modifiedAt':7}},'modifiedAt':7},'deleted':['a','none',3]}")));
  COR_CHECK(replay(CorDbLogEntityDelete, json("{'id':'E1'}")));
  COR_CHECK(replay(CorDbLogEntityDelete, json("{'id':'E1'}")));

  for (int ix = 0; ix < 2; ix++)
  {
    COR_CHECK(replay(CorDbLogSubPut, json("{'id':'S1','n':%d}", ix)));
    COR_CHECK(replay(CorDbLogSubPut, json("{'id':'S2','n':%d}", ix)));
    COR_CHECK(replay(CorDbLogRegPut, json("{'id':'R1','n':%d}", ix)));
    COR_CHECK(replay(CorDbLogDocPut, json("{'id':'G1','collection':'goals','doc':{'id':'G1','n':%d}}", ix)));
    COR_CHECK(replay(CorDbLogDocPut, json("{'id':'G2','collection':'goals','doc':{'id':'G2','n':%d}}", ix)));
  }
  storeIs("entity {\"b\":{\"@none\":{\"createdAt\":7,\"modifiedAt\":7,\"type\":\"Property\",\"value\":2}},\"createdAt\":5,\"id\":\"E2\",\"modifiedAt\":7,\"type\":\"T\"}\n"
          "sub {\"id\":\"S1\",\"n\":1}\nsub {\"id\":\"S2\",\"n\":1}\nreg {\"id\":\"R1\",\"n\":1}\n"
          "goals {\"id\":\"G1\",\"n\":1}\ngoals {\"id\":\"G2\",\"n\":1}\n");

  for (int ix = 0; ix < 2; ix++)
  {
    COR_CHECK(replay(CorDbLogEntityDelete, json("{'id':'E2'}")));
    COR_CHECK(replay(CorDbLogSubDelete, json("{'id':'S1'}")));
    COR_CHECK(replay(CorDbLogSubDelete, json("'S2'")));                        // the id alone is a body too
    COR_CHECK(replay(CorDbLogRegDelete, json("{'id':'R1'}")));
    COR_CHECK(replay(CorDbLogDocDelete, json("{'id':'G1','collection':'goals'}")));
    COR_CHECK(replay(CorDbLogDocDelete, json("{'id':'G2','collection':'goals'}")));
  }
  storeIs("");
}

COR_TEST(replayOfEveryOperation)
{
  dbDirNew();
  COR_CHECK_INT(dbRun(DbClose, everyOp, NULL), DbRanOk);
}



static void refused(void* unused)
{
  request();
  COR_CHECK(replay(CorDbLogEntityPut, NULL) == false);
  COR_CHECK(replay(CorDbLogEntityPut, json("{'type':'T'}")) == false);
  COR_CHECK(replay(CorDbLogEntityPut, json("{'id':3}")) == false);
  COR_CHECK(replay(CorDbLogAttrsPut, json("{'id':'E1','attrs':{}}")) == false);
  COR_CHECK(replay(CorDbLogAttrsDelete, json("{'id':'E1','attrs':['a']}")) == false);
  COR_CHECK(replay(CorDbLogBatchBegin, json("{'id':'E1'}")) == false);
  COR_CHECK(replay((CorDbLogOp) 99, json("{'id':'E1'}")) == false);
  COR_CHECK(replay(CorDbLogDocPut, json("{'id':'E1','doc':{}}")) == false);
  COR_CHECK(replay(CorDbLogDocPut, json("{'id':'E1','collection':3,'doc':{}}")) == false);
  COR_CHECK(replay(CorDbLogDocPut, json("{'id':'E1','collection':'goals'}")) == false);
  COR_CHECK(replay(CorDbLogDocPut, json("{'id':'E1','collection':'goals','doc':3}")) == false);
  storeIs("");
  COR_CHECK(logHas("changes attributes of 'E1', which is not in the store"));
}

COR_TEST(replayOfWhatNoBrokerWrites)
{
  dbDirNew();
  COR_CHECK_INT(dbRun(DbClose, refused, NULL), DbRanOk);
}
