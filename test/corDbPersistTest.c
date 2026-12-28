//
// FILE            corDbPersistTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <stdio.h>                                       // snprintf
#include <stdlib.h>                                      // free
#include <string.h>                                      // strcmp
#include <sys/stat.h>                                    // chmod
#include <unistd.h>                                      // truncate

#include "corRest/CorRestState.h"                        // corRest

#include "corDB/corDbGlobals.h"                          // corDbSync
#include "corDB/corDbLog.h"                              // corDbLogNext
#include "corDB/corDbPersist.h"                          // corDbPersistSyncWait
#include "corDB/corDbStore.h"                            // CorDbStore

#include "mocks.h"                                       // fdatasyncMock
#include "testDb.h"                                      // dbRun



// -----------------------------------------------------------------------------
//
// states - the store after each request: state.<the number of the log's last record> (dbDumpAll's text)
//
static void stateKeep(Tenant* tP)
{
  CorDbStore* storeP = (CorDbStore*) tP->pluginData;

  dbDumpTo((void*) dbPath("state.%llu", (unsigned long long) storeP->persistP->seq));
}

typedef struct Writes
{
  int       n;
  uint64_t  seed;
} Writes;

static void writes(void* arg)
{
  Writes* wP = (Writes*) arg;

  rndSeed(wP->seed);
  stateKeep(&tenant0);
  for (int ix = 0; ix < wP->n; ix++)
  {
    randomWrite(&tenant0);
    stateKeep(&tenant0);
  }
}



// -----------------------------------------------------------------------------
//
// recovered - a start on the files as they are: is the store the one 'state' names?
//
static bool recovered(const char* state)
{
  const char* got = dbPath("recovered");

  unlink(got);
  if (!COR_CHECK_INT(dbRun(DbCrash, dbDumpTo, (void*) got), DbRanOk))
    return false;

  return COR_CHECK(dumpsEqual(got, state));
}



// -----------------------------------------------------------------------------
//
// recordEnds - where each record of a log ends: endV[k] the end of record number k+1; how many
//
static int recordEnds(const char* path, int* endV, int size)
{
  long long      len;
  char*          buf = fileRead(path, &len);
  int            off = 0;
  int            n   = 0;
  CorDbLogRecord rec;

  request();
  while ((n < size) && (corDbLogNext(buf, (int) len, &off, corRest.kallocP, &rec) == CorDbLogOk))
    endV[n++] = off;

  free(buf);
  return n;
}



COR_TEST(whatIsWrittenIsThereAfterACrash)
{
  Writes w = { 300, 0 };

  dbDirNew();
  for (int seed = 1; seed <= 6; seed++)
  {
    char last[64];

    w.seed = seed;
    dirEmpty(dbDir);
    COR_CHECK_INT(dbRun(DbCrash, writes, &w), DbRanOk);

    int endV[2000];

    snprintf(last, sizeof(last), "state.%d", recordEnds(dbPath("db/_/log-000000.cor"), endV, 2000));
    recovered(dbPath("%s", last));                       // from the log
    COR_CHECK_INT(dbRun(DbClose, NULL, NULL), DbRanOk);  // ... which a stop makes a snapshot of
    COR_CHECK(fileIs(dbPath("db/_/snap-000001.cor")));
    recovered(dbPath("%s", last));                       // from the snapshot
  }
  COR_CHECK(logHas("corDbPersist.c") && (logHas("did not apply") == false) && (logHas("torn") == false));
}



// -----------------------------------------------------------------------------
//
// cut - the log cut at every byte of its last records: what is whole is there, and the log goes on after it
//
static void writeMore(void* arg)
{
  COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:E:more','type':'Room'}"), DB_OK);
  dbDumpTo(arg);
}

static void cuts(int tail)                              // what follows the cut: 0 nothing, 1 zeros, 2 what is not a record
{
  Writes w = { 150, 11 };
  int    endV[500];

  dbDirNew();
  COR_CHECK_INT(dbRun(DbCrash, writes, &w), DbRanOk);
  dirCopy(dbDir, dbPath("orig"));

  int n    = recordEnds(dbPath("orig/_/log-000000.cor"), endV, 500);
  int from = endV[n - 8];

  if (!COR_CHECK(n > 40))
    return;

  for (int at = from; at <= endV[n - 1]; at += testStep())
  {
    dirCopy(dbPath("orig"), dbDir);

    const char* path = dbPath("db/_/log-000000.cor");

    truncate(path, at);
    if (tail == 1)
      truncate(path, at + 5000);
    else if (tail == 2)
    {
      long long len;
      char*     buf = fileRead(path, &len);

      buf      = realloc(buf, len + 100);
      memset(&buf[len], 0x5A, 100);
      fileWrite(path, buf, len + 100);
      free(buf);
    }

    //
    // The whole records: those before the cut - and the one cut, if what it lost were zeros and zeros follow
    //
    int ends[500];
    int k     = recordEnds(path, ends, 500);
    int whole = 0;

    while ((whole < n) && (endV[whole] <= at))
      ++whole;
    COR_CHECK((k == whole) || ((tail == 1) && (k == whole + 1)));

    //
    // A batch is several records: a cut inside it has no state of its own
    //
    if (fileIs(dbPath("state.%d", k)) && (recovered(dbPath("state.%d", k)) == false))
    {
      printf("  cut at %d, after record %d\n", at, k);
      break;
    }

    if ((at == from) || (at == endV[n - 1]) || (at % 37 == 0))
    {
      unlink(dbPath("more"));
      COR_CHECK_INT(dbRun(DbCrash, writeMore, (void*) dbPath("more")), DbRanOk);
      if (recovered(dbPath("more")) == false)
        break;
    }
  }
}

COR_TEST(cutAtEveryByte)                { cuts(0); }
COR_TEST(cutAtEveryByteThenZeros)       { cuts(1); }
COR_TEST(cutAtEveryByteThenSomething)   { cuts(2); }



COR_TEST(aByteOfTheLogChanged)
{
  Writes w = { 150, 12 };
  int    endV[500];

  dbDirNew();
  COR_CHECK_INT(dbRun(DbCrash, writes, &w), DbRanOk);
  dirCopy(dbDir, dbPath("orig"));

  int       n  = recordEnds(dbPath("orig/_/log-000000.cor"), endV, 500);
  int       k  = n - 6;                                  // the record that is damaged, from 0
  long long len;
  char*     buf = fileRead(dbPath("orig/_/log-000000.cor"), &len);

  if (!COR_CHECK(n > 40))
    return;

  while ((k > 0) && (fileIs(dbPath("state.%d", k)) == false))
    --k;

  for (int at = endV[k - 1]; at < endV[k]; at += testStep())
  {
    dirCopy(dbPath("orig"), dbDir);
    buf[at] ^= 0x10;
    fileWrite(dbPath("db/_/log-000000.cor"), buf, len);
    buf[at] ^= 0x10;

    if (recovered(dbPath("state.%d", k)) == false)
    {
      printf("  byte %d\n", at);
      break;
    }
  }
  free(buf);
}



// -----------------------------------------------------------------------------
//
// segment - a log or a snapshot of a store's own making: 'n' entities urn:E:<first>..., their sequence from 'seq'
//
static void segment(const char* path, uint64_t seq, int first, int n, bool sameSeq)
{
  CorBinBuffer out = { NULL, 0, 0 };

  request();
  for (int ix = 0; ix < n; ix++)
    corDbLogEncode(&out, CorDbLogEntityPut, sameSeq ? seq : seq + ix, 1, json("{'id':'urn:E:%d','type':'Room','createdAt':%d,'modifiedAt':%d}", first + ix, first + ix, first + ix));

  fileWrite(path, out.buf, out.len);
  free(out.buf);
}

static int entityCount(void)
{
  DbQueryFilter filter;
  CorNode*      arrayP = NULL;

  memset(&filter, 0, sizeof(filter));
  filter.count = true;
  request();
  COR_CHECK_INT(db.entityQuery(&tenant0, &filter, &arrayP), DB_OK);

  return (int) filter.totalCount;
}

static void countIs(void* arg)
{
  COR_CHECK_INT(entityCount(), *(int*) arg);
}

static void storeNew(void)
{
  dirEmpty(dbDir);
  mkdir(dbPath("db/_"), 0755);
}



COR_TEST(snapshotCutAnywhereStopsTheStart)
{
  Writes w = { 150, 13 };
  int    endV[500];

  dbDirNew();
  COR_CHECK_INT(dbRun(DbClose, writes, &w), DbRanOk);
  dirCopy(dbDir, dbPath("orig"));

  int       n = recordEnds(dbPath("orig/_/snap-000001.cor"), endV, 500);
  long long len;
  char*     buf = fileRead(dbPath("orig/_/snap-000001.cor"), &len);

  if (!COR_CHECK((n > 5) && (endV[n - 1] == len)))
    return;

  for (int at = endV[n - 3] + 1; at < len; at += testStep())
  {
    if (at == endV[n - 2])
      continue;                                          // between two records: the format has no mark at the end to tell

    dirCopy(dbPath("orig"), dbDir);
    truncate(dbPath("db/_/snap-000001.cor"), at);
    if (!COR_CHECK_INT(dbRun(DbCrash, NULL, NULL), DbRefused))
      break;
    COR_CHECK(logHas("a damaged record at byte"));

    //
    // Zeros where the end should be: a file system that lost the last blocks. Not the space a log is allocated ahead
    //
    if (at + 400 < len)
      continue;

    dirCopy(dbPath("orig"), dbDir);
    truncate(dbPath("db/_/snap-000001.cor"), at);
    truncate(dbPath("db/_/snap-000001.cor"), len);

    int endsNow[500];
    if (recordEnds(dbPath("db/_/snap-000001.cor"), endsNow, 500) == n)
      continue;                                          // what was cut were zeros

    if (!COR_CHECK_INT(dbRun(DbCrash, NULL, NULL), DbRefused))
    {
      printf("  zeros from byte %d of %lld\n", at, len);
      break;
    }
  }

  //
  // Whole records, then zeros: the file is as long as it was written, and not what was written
  //
  dirCopy(dbPath("orig"), dbDir);
  truncate(dbPath("db/_/snap-000001.cor"), endV[n - 2]);
  truncate(dbPath("db/_/snap-000001.cor"), len);
  COR_CHECK_INT(dbRun(DbCrash, NULL, NULL), DbRefused);

  free(buf);
}



COR_TEST(aByteOfASnapshotChangedStopsTheStart)
{
  Writes    w = { 150, 14 };
  long long len;

  dbDirNew();
  COR_CHECK_INT(dbRun(DbClose, writes, &w), DbRanOk);
  char* buf = fileRead(dbPath("db/_/snap-000001.cor"), &len);

  for (int at = 0; at < len; at += 53)
  {
    buf[at] ^= 1;
    fileWrite(dbPath("db/_/snap-000001.cor"), buf, len);
    buf[at] ^= 1;
    if (!COR_CHECK_INT(dbRun(DbCrash, NULL, NULL), DbRefused))
      break;
  }

  fileWrite(dbPath("db/_/snap-000001.cor"), buf, len);
  COR_CHECK_INT(dbRun(DbCrash, NULL, NULL), DbRanOk);
  free(buf);
}



//
// What a death between two steps of a snapshot leaves
//
COR_TEST(leftoversOfASnapshot)
{
  int n = 5;

  dbDirNew();
  storeNew();
  segment(dbPath("db/_/snap-000003.cor"), 9, 0, 3, true);          // the snapshot: records 1-9
  segment(dbPath("db/_/log-000003.cor"), 10, 3, 2, false);         // what came after it
  segment(dbPath("db/_/snap-000002.cor"), 5, 50, 3, true);         // older: not deleted yet
  segment(dbPath("db/_/log-000001.cor"), 1, 60, 3, false);
  segment(dbPath("db/_/log-000002.cor"), 4, 70, 3, false);
  segment(dbPath("db/_/snap-000004.tmp"), 11, 80, 3, true);        // half written, never renamed
  fileWrite(dbPath("db/_/log-000002.cor.ztmp"), "x", 1);           // a compression that did not end
  fileWrite(dbPath("db/_/log-x.cor"), "x", 1);                     // not corDB's
  fileWrite(dbPath("db/_/log-.cor"), "x", 1);
  fileWrite(dbPath("db/_/notes"), "x", 1);

  COR_CHECK_INT(dbRun(DbCrash, countIs, &n), DbRanOk);
  COR_CHECK(fileIs(dbPath("db/_/snap-000003.cor")) && fileIs(dbPath("db/_/log-000003.cor")));
  COR_CHECK(!fileIs(dbPath("db/_/snap-000002.cor")) && !fileIs(dbPath("db/_/log-000001.cor")) && !fileIs(dbPath("db/_/log-000002.cor")));
  COR_CHECK(!fileIs(dbPath("db/_/snap-000004.tmp")) && !fileIs(dbPath("db/_/log-000002.cor.ztmp")));
  COR_CHECK(fileIs(dbPath("db/_/log-x.cor")) && fileIs(dbPath("db/_/log-.cor")) && fileIs(dbPath("db/_/notes")));
}



COR_TEST(aGapInTheSequence)
{
  int           n   = 3;
  CorBinBuffer  out = { NULL, 0, 0 };

  dbDirNew();

  //
  // Inside a segment: the log ends before it
  //
  storeNew();
  segment(dbPath("db/_/log-000000.cor"), 1, 0, 3, false);
  segment(dbPath("a"), 5, 10, 3, false);
  long long len;
  long long aLen;
  char*     buf = fileRead(dbPath("db/_/log-000000.cor"), &len);
  char*     a   = fileRead(dbPath("a"), &aLen);
  buf = realloc(buf, len + aLen);
  memcpy(&buf[len], a, aLen);
  fileWrite(dbPath("db/_/log-000000.cor"), buf, len + aLen);
  segment(dbPath("db/_/log-000001.cor"), 8, 20, 3, false);
  COR_CHECK_INT(dbRun(DbCrash, countIs, &n), DbRanOk);
  COR_CHECK(logHas("after 3 - a gap"));
  COR_CHECK(fileIs(dbPath("db/_/log-000001.cor.torn")) && !fileIs(dbPath("db/_/log-000001.cor")));

  //
  // Between two segments: the later one is set aside
  //
  storeNew();
  segment(dbPath("db/_/log-000000.cor"), 1, 0, 3, false);
  segment(dbPath("db/_/log-000001.cor"), 5, 10, 3, false);
  COR_CHECK_INT(dbRun(DbCrash, countIs, &n), DbRanOk);
  COR_CHECK(fileIs(dbPath("db/_/log-000001.cor.torn")));

  //
  // Between a snapshot and its log: the records in between are lost, and what follows them is not a store that was
  //
  storeNew();
  segment(dbPath("db/_/snap-000001.cor"), 9, 0, 3, true);
  segment(dbPath("db/_/log-000001.cor"), 12, 10, 3, false);
  COR_CHECK_INT(dbRun(DbCrash, countIs, &n), DbRanOk);
  COR_CHECK(fileIs(dbPath("db/_/log-000001.cor.torn")));

  free(buf);
  free(a);
  free(out.buf);
}



COR_TEST(aTornRecordInAnOlderSegmentStopsTheStart)
{
  long long len;

  dbDirNew();
  storeNew();
  segment(dbPath("db/_/log-000000.cor"), 1, 0, 3, false);
  segment(dbPath("db/_/log-000001.cor"), 4, 10, 3, false);
  free(fileRead(dbPath("db/_/log-000000.cor"), &len));
  truncate(dbPath("db/_/log-000000.cor"), len - 3);
  COR_CHECK_INT(dbRun(DbCrash, NULL, NULL), DbRefused);
  COR_CHECK(logHas("the broker does not start on a store it cannot trust"));
}



COR_TEST(manySegments)
{
  int n = 60;

  dbDirNew();
  storeNew();
  for (int ix = 0; ix < 40; ix++)                        // more than the lists begin with
    segment(dbPath("db/_/log-%06d.cor", 39 - ix), 1 + (39 - ix) * 3 / 2, 39 - ix, (39 - ix) % 2 + 1, false);

  n = 41;
  COR_CHECK_INT(dbRun(DbCrash, countIs, &n), DbRanOk);
  fileWrite(dbPath("db/_/log-000050.cor"), "", 0);       // made, and nothing written yet
  COR_CHECK_INT(dbRun(DbClose, countIs, &n), DbRanOk);
  COR_CHECK_INT(dirCount(dbPath("db/_"), ""), 2);
  COR_CHECK_INT(dbRun(DbCrash, countIs, &n), DbRanOk);
}
