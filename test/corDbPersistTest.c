//
// FILE            corDbPersistTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <dlfcn.h>                                       // dlopen
#include <errno.h>                                       // ENOSPC
#include <fcntl.h>                                       // O_CREAT
#include <pthread.h>                                     // pthread_create
#include <stdio.h>                                       // snprintf
#include <stdlib.h>                                      // free
#include <string.h>                                      // strcmp
#include <sys/stat.h>                                    // chmod
#include <sys/mman.h>                                    // mmap
#include <sys/uio.h>                                     // writev
#include <unistd.h>                                      // truncate

#include "corRest/CorRestState.h"                        // corRest
#include "corTree/corTreeLookup.h"                       // corTreeLookup

#include "corDB/corDbGlobals.h"                          // corDbSync
#include "corDB/corDbHistory.h"                          // corDbHistoryOn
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

    COR_CHECK(truncate(path, at) == 0);
    if (tail == 1)
      COR_CHECK(truncate(path, at + 5000) == 0);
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
    COR_CHECK(truncate(dbPath("db/_/snap-000001.cor"), at) == 0);
    if (!COR_CHECK_INT(dbRun(DbCrash, NULL, NULL), DbRefused))
      break;
    COR_CHECK(logHas("a damaged record at byte"));

    //
    // Zeros where the end should be: a file system that lost the last blocks. Not the space a log is allocated ahead
    //
    if (at + 400 < len)
      continue;

    dirCopy(dbPath("orig"), dbDir);
    COR_CHECK(truncate(dbPath("db/_/snap-000001.cor"), at) == 0);
    COR_CHECK(truncate(dbPath("db/_/snap-000001.cor"), len) == 0);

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
  COR_CHECK(truncate(dbPath("db/_/snap-000001.cor"), endV[n - 2]) == 0);
  COR_CHECK(truncate(dbPath("db/_/snap-000001.cor"), len) == 0);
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
  COR_CHECK(truncate(dbPath("db/_/log-000000.cor"), len - 3) == 0);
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



#if defined(__linux__)    // mocks
// -----------------------------------------------------------------------------
//
// aWriteBehindOneThatFailed - the log has no room for a create; another request, let in before that, writes to the entity
//
// The entity is in memory, not in the log: a change of it that is logged and acknowledged is a change of nothing after a crash.
//
static __thread int fallocFails = 0;                     // calls, of the thread that sets it: the flusher allocates ahead, and
                                                         // on a slow disk it would take the failure meant for a write
static int       fallocWaits = 0;                        // ms before the first of them
static bool      failing     = false;                    // in it

static int fallocNoRoom(int fd, off_t from, off_t len)
{
  if (fallocFails == 0)
    return __real_posix_fallocate(fd, from, len);

  __atomic_store_n(&failing, true, __ATOMIC_RELEASE);
  msSleep(fallocWaits);
  --fallocFails;
  return ENOSPC;
}

static void padded(int ix, int size, int expected)
{
  request();
  char* pad = malloc(size + 1);
  memset(pad, 'x', size);
  pad[size] = 0;
  CorNode* eP = entity("{'id':'urn:E:%d','type':'Room','pad':{'type':'Property','value':'%s'}}", ix, pad);
  free(pad);
  char id[20];
  snprintf(id, sizeof(id), "urn:E:%d", ix);
  COR_CHECK_INT(db.entityCreate(&tenant0, id, eP), expected);
}

static bool behindKept = false;

static void* behind(void* unused)
{
  LdMergeReport report = { NULL };

  request();
  CorNode* fragmentP = entity("{'n':{'type':'Property','value':7}}");

  while (__atomic_load_n(&failing, __ATOMIC_ACQUIRE) == false)
    msSleep(1);

  int r = db.entityAttrsSet(&tenant0, "urn:E:1", fragmentP, true, corRest.requestStartTime, &report);
  behindKept = (r == DB_OK) && (corRest.out.lateStatus == 0);
  if (getenv("COR_DB_TEST_KEEP") != NULL) printf("  behind: %d, late %d\n", r, corRest.out.lateStatus);
  corRestP = NULL;
  return NULL;
}

static void behindLife(void* arg)
{
  pthread_t tid;

  padded(0, 1000, DB_OK);
  msSleep(50);                                           // the first flush; the next is a minute away: the room is what there is
  fallocWaits = 200;
  fallocFails = 1;
  pthread_create(&tid, NULL, behind, NULL);
  padded(1, 9 * 1024 * 1024, DB_OK);                     // more than there is ahead: allocated by the write itself
  COR_CHECK(corRest.out.lateStatus == 503);
  pthread_join(tid, NULL);

  *(bool*) arg = behindKept;
}

static void behindCheck(void* arg)
{
  CorNode* eP = NULL;

  request();
  int r = db.entityRetrieve(&tenant0, "urn:E:1", &eP);

  if (*(bool*) arg == true)
    COR_CHECK((r == DB_OK) && (corTreeLookup(eP, "n") != NULL));
  else
    COR_CHECK((r == DB_OK) || (r == DB_NOT_FOUND));
}

COR_TEST(aWriteBehindOneThatFailed)
{
  dbDirNew();
  bool* keptP = __real_mmap(NULL, 4096, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);

  corDbSyncInterval   = 60000;
  posix_fallocateMock = fallocNoRoom;
  COR_CHECK_INT(dbRun(DbCrash, behindLife, keptP), DbRanOk);
  posix_fallocateMock = NULL;
  COR_CHECK_INT(dbRun(DbCrash, behindCheck, keptP), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// aRepairAsAWriteFails - the pause is there, and a repair begins, before the write that failed has marked its log
//
static int pausedLines = 0;

static ssize_t writePausedSlowly(int fd, const struct iovec* v, int n)
{
  bool pausedLine = false;

  for (int ix = 0; ix < n; ix++)
    pausedLine = pausedLine || (memmem(v[ix].iov_base, v[ix].iov_len, "PAUSED", 6) != NULL);

  if (pausedLine && (__atomic_fetch_add(&pausedLines, 1, __ATOMIC_ACQ_REL) == 0))
    msSleep(300);                                        // the flusher's round is every 5 ms

  return __real_writev(fd, v, n);
}

static const char* slowDir = NULL;                       // the tenant whose disk takes its time: the flusher is there, past the other one

static int fdatasyncSlowly(int fd)
{
  char link[64];
  char path[300];

  snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
  ssize_t len = readlink(link, path, sizeof(path) - 1);
  path[(len > 0) ? len : 0] = 0;

  if (strstr(path, slowDir) != NULL)
    msSleep(100);

  return __real_fdatasync(fd);
}

static void repairedTooEarly(void* arg)
{
  int     ix   = *(int*) arg;
  Tenant* tP   = (ix == 0) ? &tenant0 : tenantGetOrCreate("second");
  char*   pad  = malloc(9 * 1024 * 1024 + 1);

  memset(pad, 'x', 9 * 1024 * 1024);
  pad[9 * 1024 * 1024] = 0;
  COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:E:1','type':'Room'}"), DB_OK);
  COR_CHECK_INT(entityPut(tenantGetOrCreate("second"), "{'id':'urn:E:1','type':'Room'}"), DB_OK);
  msSleep(50);

  slowDir       = (ix == 0) ? "/db/second/" : "/db/_/";
  fdatasyncMock = fdatasyncSlowly;
  msSleep(150);
  writevMock    = writePausedSlowly;
  fallocFails   = 1;
  COR_CHECK_INT(entityPut(tP, "{'id':'urn:E:2','type':'Room','pad':{'type':'Property','value':'%s'}}", pad), DB_OK);   // more than there is ahead
  COR_CHECK_INT(corRest.out.lateStatus, 503);
  COR_CHECK(__atomic_load_n(&pausedLines, __ATOMIC_ACQUIRE) > 0);
  free(pad);

  for (int ms = 0; (ms < 9000 * testMul()) && db.paused(NULL, 0, NULL); ms += 10)
    msSleep(10);
  COR_CHECK(db.paused(NULL, 0, NULL) == false);

  COR_CHECK_INT(entityPut(tP, "{'id':'urn:E:3','type':'Room'}"), DB_OK);                                               // resumed: written, and kept
  COR_CHECK_INT(corRest.out.lateStatus, 0);
  dbDumpTo((void*) dbPath("was"));
}

static void repairAsAWriteFails(int ix)
{
  logNew();
  posix_fallocateMock = fallocNoRoom;
  COR_CHECK_INT(dbRun(DbCrash, repairedTooEarly, &ix), DbRanOk);
  posix_fallocateMock = NULL;
  COR_CHECK_INT(dbRun(DbCrash, dbDumpTo, (void*) dbPath("is")), DbRanOk);
  COR_CHECK(dumpsEqual(dbPath("is"), dbPath("was")));
}
#endif  // mocks


#if defined(__linux__)
COR_TEST(aRepairAsAWriteFails)
{
  dbDirNew();
  dbParallel(2, repairAsAWriteFails);                    // whichever tenant the flusher takes first
}
#endif  // __linux__



#if defined(__linux__)    // mocks
// -----------------------------------------------------------------------------
//
// aFailureDuringTheRepair - the log fails again when the repair has written the store anew and is about to say so
//
static int stage = 0;                                    // 1: a repair is awaited, 2: its snapshot is written, 3: go on

static ssize_t writevSnapshotSeen(int fd, const struct iovec* v, int n)
{
  if (__atomic_load_n(&stage, __ATOMIC_ACQUIRE) == 1)
  {
    for (int ix = 0; ix < n; ix++)
    {
      if (memmem(v[ix].iov_base, v[ix].iov_len, "snapshot of '': ", 16) != NULL)
      {
        __atomic_store_n(&stage, 2, __ATOMIC_RELEASE);
        while (__atomic_load_n(&stage, __ATOMIC_ACQUIRE) == 2)
          msSleep(1);
        break;
      }
    }
  }

  return __real_writev(fd, v, n);
}

static uint64_t logNumber(CorDbPersist* pP)
{
  pthread_mutex_lock(&pP->mutex);
  uint64_t n = pP->log.n;
  pthread_mutex_unlock(&pP->mutex);

  return n;
}

static void duringRepairLife(void* unused)
{
  CorDbPersist* pP = ((CorDbStore*) tenant0.pluginData)->persistP;

  padded(0, 1000, DB_OK);
  msSleep(50);

  stage       = 1;
  fallocFails = 1;
  padded(1, 40 * 1024 * 1024, DB_OK);
  COR_CHECK_INT(corRest.out.lateStatus, 503);

  for (int ms = 0; (ms < 20000 * testMul()) && (__atomic_load_n(&stage, __ATOMIC_ACQUIRE) == 1); ms++)
    msSleep(1);
  if (COR_CHECK_INT(__atomic_load_n(&stage, __ATOMIC_ACQUIRE), 2) == false)
    return;

  //
  // The repair's snapshot is there. Held here, the repair goes on to its end but for the mutex it needs - and another write
  // fails: one that was let in before the pause, as far as the log can tell
  //
  pthread_mutex_lock(&pP->ioMutex);
  __atomic_store_n(&stage, 3, __ATOMIC_RELEASE);
  msSleep(100);

  CorNode* bodyP;

  request();
  fallocFails = 1;
  char* pad = malloc(40 * 1024 * 1024);
  memset(pad, 'x', 40 * 1024 * 1024 - 1);
  pad[40 * 1024 * 1024 - 1] = 0;
  bodyP = json("{'id':'urn:E:2','type':'Room','pad':'%s','createdAt':1,'modifiedAt':1}", pad);
  free(pad);
  corDbPersistAppend(pP, CorDbLogEntityPut, bodyP);
  COR_CHECK_INT(corDbPersistSyncWait(), CorDbNotLogged);
  pthread_mutex_unlock(&pP->ioMutex);

  uint64_t snapN = logNumber(pP);

  for (int ms = 0; (ms < 5000 * testMul()) && db.paused(NULL, 0, NULL); ms += 10)
    msSleep(10);
  COR_CHECK(db.paused(NULL, 0, NULL) == false);
  COR_CHECK(logNumber(pP) > snapN);                          // resumed after a snapshot taken after the last failure
}

COR_TEST(aFailureDuringTheRepair)
{
  dbDirNew();
  posix_fallocateMock = fallocNoRoom;
  writevMock          = writevSnapshotSeen;
  COR_CHECK_INT(dbRun(DbCrash, duringRepairLife, NULL), DbRanOk);
}
#endif  // mocks


// -----------------------------------------------------------------------------
//
// moreThan2GiB - a compressed snapshot of 33 records of 64 MiB: what one file may hold has no such limit
//
// Each record deletes an entity that is not there, whose id is 64 MiB long: nothing of it stays in the store.
//
typedef size_t (*Compress)(void* dst, size_t dstCap, const void* src, size_t srcLen, int level);

static size_t frame(char** outP, const char* buf, size_t len)
{
  Compress compress = (Compress) dlsym(dlopen("libzstd.so.1", RTLD_NOW), "ZSTD_compress");

  *outP = malloc(len / 100 + 100000);
  return (compress != NULL) ? compress(*outP, len / 100 + 100000, buf, len, 1) : 0;
}

COR_TEST(moreThan2GiB)
{
  if (testStep() > 1)                                    // under a checker: not enough memory, or time
  {
    COR_CHECK(true);
    return;
  }

  enum { MIB64 = 64 * 1024 * 1024 };
  CorBinBuffer out  = { NULL, 0, 0 };
  char*        id   = malloc(MIB64);
  char*        z    = NULL;
  int          none = 0;
  CorNode      body = { 0 };

  dbDirNew();
  storeNew();
  request();
  memset(id, 'x', MIB64 - 1);
  id[MIB64 - 1] = 0;
  body.type     = CorString;
  body.value.s  = id;
  corDbLogEncode(&out, CorDbLogEntityDelete, 9, 1, &body);

  size_t n   = frame(&z, out.buf, out.len);
  char*  all = malloc(33 * n);

  if (COR_CHECK((n > 0) && (n < 1000000)))
  {
    for (int ix = 0; ix < 33; ix++)
      memcpy(&all[ix * n], z, n);
    fileWrite(dbPath("db/_/snap-000001.cor"), all, 33 * n);
    COR_CHECK_INT(dbRun(DbCrash, countIs, &none), DbRanOk);
    COR_CHECK(logHas("33 records replayed"));
  }

  free(all);
  free(z);
  free(id);
  free(out.buf);
}



//
// A frame's header says how much it holds, and a damaged one says anything
//
COR_TEST(aDamagedCompressedFile)
{
  char*        z   = NULL;
  long long    len = 0;

  dbDirNew();
  storeNew();
  segment(dbPath("a"), 9, 0, 3, true);

  char*  buf = fileRead(dbPath("a"), &len);
  size_t n   = frame(&z, buf, len);
  int    three = 3;

  fileWrite(dbPath("db/_/snap-000001.cor"), z, n);
  COR_CHECK_INT(dbRun(DbCrash, countIs, &three), DbRanOk);

  for (size_t at = 4; at < n; at++)                      // every byte after the magic, and every length
  {
    for (int bit = 0; bit < 8; bit += 1 + testStep() / 5)
    {
      z[at] ^= 1 << bit;
      storeNew();
      fileWrite(dbPath("db/_/snap-000001.cor"), z, n);
      z[at] ^= 1 << bit;

      DbRan ran = dbRun(DbCrash, countIs, &three);       // refused - or, for a bit without a meaning, as it was
      if (!COR_CHECK((ran == DbRefused) || (ran == DbRanOk)))
        break;
    }
  }
  for (size_t at = 4; at < n; at++)
  {
    storeNew();
    fileWrite(dbPath("db/_/snap-000001.cor"), z, at);
    if (!COR_CHECK_INT(dbRun(DbCrash, NULL, NULL), DbRefused))
      break;
  }

  //
  // A good frame of 8 MiB, and one that says it holds 2^63 bytes: the sum is less than nothing
  //
  static const char huge[] = { 0x28, (char) 0xB5, 0x2F, (char) 0xFD, (char) 0xC0, 0x58, 0, 0, 0, 0, 0, 0, 0, (char) 0x80, 0x01, 0, 0 };
  char*             zeros  = calloc(1, 8 * 1024 * 1024);

  free(z);
  n = frame(&z, zeros, 8 * 1024 * 1024);
  memcpy(&z[n], huge, sizeof(huge));
  storeNew();
  fileWrite(dbPath("db/_/snap-000001.cor"), z, n + sizeof(huge));
  COR_CHECK_INT(dbRun(DbCrash, NULL, NULL), DbRefused);
  COR_CHECK(logHas("a damaged zstd frame at byte"));

  free(zeros);
  free(buf);
  free(z);
}



// -----------------------------------------------------------------------------
//
// What is in --dbDir and is no tenant's: a directory of the file system's, a file somebody left
//
static void tenantsAre(void* arg)
{
  char names[200] = "";

  for (Tenant* tP = tenantList; tP != NULL; tP = tP->next)
    snprintf(&names[strlen(names)], sizeof(names) - strlen(names), "%s,", tP->name);
  COR_CHECK_STR(names, (char*) arg);
}

static void inTenant(void* arg)
{
  Tenant* tP = tenantGetOrCreate((char*) arg);

  if (COR_CHECK(tP != NULL))
    COR_CHECK_INT(entityPut(tP, "{'id':'urn:E:1','type':'Room'}"), DB_OK);
}

COR_TEST(whatIsNoTenants)
{
  dbDirNew();
  COR_CHECK_INT(dbRun(DbClose, inTenant, "office_1"), DbRanOk);
  mkdir(dbPath("db/lost+found"), 0700);
  mkdir(dbPath("db/%%4"), 0700);
  mkdir(dbPath("db/%%zz"), 0700);
  mkdir(dbPath("db/%%+1"), 0700);
  mkdir(dbPath("db/.hidden"), 0700);
  fileWrite(dbPath("db/notes"), "a file", 6);

  COR_CHECK_INT(dbRun(DbClose, tenantsAre, "office_1,"), DbRanOk);
  COR_CHECK_INT(dirCount(dbDir, "lost"), 1);
  COR_CHECK_INT(dirCount(dbPath("db/lost+found"), ""), 0);
  COR_CHECK(logHas("lost+found' is not a tenant directory - left alone"));
}



#if defined(__linux__)    // mocks
// -----------------------------------------------------------------------------
//
// A tenant whose log cannot be opened: no write to it is acknowledged - the tenant is not there
//
static const char* noOpen = "";                          // what a path that cannot be opened to write to has in it

static int openRefused(const char* path, int flags, int mode)
{
  if ((noOpen[0] != 0) && ((flags & O_CREAT) != 0) && (strstr(path, noOpen) != NULL))
  {
    errno = ENOSPC;
    return -1;
  }

  return __real_open(path, flags, mode);
}

static int mkdirRefused(const char* path, mode_t mode)
{
  if (strcmp(noOpen, "mkdir") == 0)
  {
    errno = ENOSPC;
    return -1;
  }

  return __real_mkdir(path, mode);
}

static void noLog(void* arg)
{
  const char* whatV[] = { "/office/log-", "mkdir", "/office/hist-" };

  for (int ix = 0; ix < 3; ix++)
  {
    noOpen = whatV[ix];
    request();
    Tenant* tP = tenantGetOrCreate("office");

    if (!COR_CHECK(tP == NULL))
      break;
  }

  noOpen = "";                                           // there is room again
  Tenant* tP = tenantGetOrCreate("office");
  if (COR_CHECK(tP != NULL))
  {
    COR_CHECK_INT(entityPut(tP, "{'id':'urn:E:1','type':'Room'}"), DB_OK);

    //
    // Dropped, and used again: its store is made anew by the first request - or not
    //
    COR_CHECK_INT(db.tenantDrop(tP), DB_OK);
    noOpen = "/office/log-";
    COR_CHECK_INT(entityPut(tP, "{'id':'urn:E:2','type':'Room'}"), DB_ERR);
    COR_CHECK_INT(corRest.out.lateStatus, 503);

    CorNode* nodeP = NULL;
    COR_CHECK_INT(db.entityRetrieve(tP, "urn:E:2", &nodeP), DB_ERR);
    noOpen = "";
    COR_CHECK_INT(entityPut(tP, "{'id':'urn:E:3','type':'Room'}"), DB_OK);
  }
}

COR_TEST(noLogNoTenant)
{
  dbDirNew();
  openMock       = openRefused;
  mkdirMock      = mkdirRefused;
  corDbHistoryOn = true;
  COR_CHECK_INT(dbRun(DbClose, noLog, NULL), DbRanOk);

  //
  // The default tenant's, and one that was there: the broker does not start
  //
  noOpen = "/_/log-";
  dirEmpty(dbPath("db/_"));
  COR_CHECK_INT(dbRun(DbClose, NULL, NULL), DbRefused);
  noOpen = "/office/log-";
  COR_CHECK_INT(dbRun(DbClose, NULL, NULL), DbRefused);
  noOpen = "";
  COR_CHECK_INT(dbRun(DbClose, NULL, NULL), DbRanOk);
}
#endif  // mocks


// -----------------------------------------------------------------------------
//
// --dbCompress, and what can fail of it: a finished segment stays as it was, and nothing is lost
//
enum { ZOk, ZWrite, ZSync, ZRename, ZRead, ZOpen, ZBuffer, ZFrame, ZQueue, ZLibrary, ZUnpack, ZNewest, ZSteps };

#if defined(__linux__)    // mocks
static int  zStep;
static int  zFailed;
static bool zThere;                                      // a compressed segment is in the store
static int  zNewestOpen;                                 // its open by number refused

static bool zNow(int step)
{
  return (zStep == step) && (__atomic_add_fetch(&zFailed, 1, __ATOMIC_SEQ_CST) == 1);
}

static ssize_t writeZ(int fd, const void* buf, size_t n)
{
  if ((n >= 4) && (memcmp(buf, "\x28\xB5\x2F\xFD", 4) == 0) && zNow(ZWrite))
  {
    errno = ENOSPC;
    return -1;
  }
  return __real_write(fd, buf, n);
}

static int   ztmpFd = -1;
static int   openZ(const char* path, int flags, int mode)
{
  size_t len  = strlen(path);
  bool   tmp  = (len > 5) && (strcmp(&path[len - 5], ".ztmp") == 0);

  if ((tmp && zNow(ZOpen)) || ((zStep == ZNewest) && zThere && (strstr(path, "log-000000.cor") != NULL) && (__atomic_add_fetch(&zFailed, 1, __ATOMIC_SEQ_CST) == zNewestOpen)))
  {
    errno = EMFILE;
    return -1;
  }

  int fd = __real_open(path, flags, mode);
  if (tmp)
    __atomic_store_n(&ztmpFd, fd, __ATOMIC_RELEASE);
  return fd;
}

static int fdatasyncZ(int fd)
{
  if ((fd == __atomic_load_n(&ztmpFd, __ATOMIC_ACQUIRE)) && zNow(ZSync))
  {
    errno = EIO;
    return -1;
  }
  return __real_fdatasync(fd);
}

static int renameZ(const char* from, const char* to)
{
  if ((strstr(from, ".ztmp") != NULL) && zNow(ZRename))
  {
    errno = EIO;
    return -1;
  }
  return __real_rename(from, to);
}

static ssize_t readZ(int fd, void* buf, size_t n)
{
  if ((n == 64 * 1024 * 1024) && zNow(ZRead))
  {
    errno = EIO;
    return -1;
  }
  return __real_read(fd, buf, n);
}

static __thread int afterBuffer = 0;
static void* mallocZ(size_t n)
{
  if (n == 64 * 1024 * 1024)
  {
    afterBuffer = 1;
    if (zNow(ZBuffer))
      return NULL;
  }
  else if ((afterBuffer == 1) && (n > 100) && zNow(ZFrame))
    return NULL;
  else if (zThere && (n == (size_t) zFailed) && (zStep == ZUnpack))
    return NULL;
  return __real_malloc(n);
}

static void* reallocZ(void* p, size_t n)
{
  if ((p == NULL) && (n > 16000) && (n < 20000) && zNow(ZQueue))
    return NULL;
  return __real_realloc(p, n);
}

static void* noDlopen(const char* file, int mode)  { (void) file; (void) mode; return NULL; }

static void untilCompressed(void* arg)
{
  countIs(arg);
  for (int ms = 0; (ms < 5000 * testMul()) && !logHas("compressed: ") && !logHas("it stays as it is") && !((zStep == ZQueue) && (zFailed > 0)); ms += 10)
    msSleep(10);
}

static void oneMore(void* arg)
{
  (void) arg;
  COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:more','type':'Room'}"), DB_OK);
  COR_CHECK_INT(corRest.out.lateStatus, 0);
}

static void compressing(int ix)
{
  int       n = 6;
  long long len;

#ifdef __OPTIMIZE__
  if (ix == ZRead)                                       // glibc's fortified read(): not the mock's
    return;
#endif

  logNew();
  storeNew();
  segment(dbPath("db/_/log-000000.cor"), 1, 0, 3, false);
  segment(dbPath("db/_/log-000001.cor"), 4, 10, 3, false);
  corDbCompress = true;
  zStep         = (ix < ZLibrary) ? ix : ZOk;
  writeMock     = writeZ;
  openMock      = openZ;
  fdatasyncMock = fdatasyncZ;
  renameMock    = renameZ;
  readMock      = readZ;
  mallocMock    = mallocZ;
  reallocMock   = reallocZ;
  COR_CHECK_INT(dbRun(DbCrash, untilCompressed, &n), DbRanOk);

  char* buf = fileRead(dbPath("db/_/log-000000.cor"), &len);
  if (!COR_CHECK_INT(buf[0] == 0x28, zStep == ZOk) || !COR_CHECK_INT(dirCount(dbPath("db/_"), ""), 2))
    printf("  step %d\n", ix);
  free(buf);
  corDbCompress = false;
  COR_CHECK_INT(dbRun(DbCrash, countIs, &n), DbRanOk);                       // read as it is, whatever it is

  if (ix < ZLibrary)
    return;

  //
  // The compressed segment, and what can fail of reading it: no start - and all of it there at the next
  //
  zStep  = ix;
  zThere = true;
  if (ix == ZLibrary)
  {
    dlopenMock = noDlopen;
    COR_CHECK_INT(dbRun(DbCrash, NULL, NULL), DbRefused);
    COR_CHECK(logHas("libzstd.so.1 is not there to read it"));
    dlopenMock = __real_dlopen;
  }
  else if (ix == ZUnpack)
  {
    int endV[4];

    segment(dbPath("a"), 1, 0, 3, false);
    COR_CHECK_INT(recordEnds(dbPath("a"), endV, 4), 3);
    zFailed = endV[2];                                                       // what it holds, unpacked
    COR_CHECK_INT(dbRun(DbCrash, NULL, NULL), DbRefused);
    COR_CHECK(logHas("decompressing"));
  }
  else
  {
    //
    // The newest: the log goes on in a segment after it - also if it cannot be looked at just then
    //
    n = 4;
    unlink(dbPath("db/_/log-000001.cor"));
    dirCopy(dbPath("db"), dbPath("as"));
    for (zNewestOpen = 0; zNewestOpen <= 4; zNewestOpen++)
    {
      openMock = __real_open;
      dirEmpty(dbPath("db"));
      dirCopy(dbPath("as"), dbPath("db"));
      zFailed  = 0;
      openMock = openZ;
      DbRan ran = dbRun(DbCrash, oneMore, NULL);                             // it may refuse to start; what it took is there
      openMock = __real_open;
      COR_CHECK((ran == DbRefused) || (ran == DbRanOk));
      COR_CHECK((zNewestOpen != 0) || (ran == DbRanOk));
      if (ran == DbRanOk && (COR_CHECK_INT(dbRun(DbCrash, countIs, &n), DbRanOk) == false))
        printf("  open number %d refused\n", zNewestOpen);
    }
    return;
  }

  zStep = ZOk;
  COR_CHECK_INT(dbRun(DbCrash, countIs, &n), DbRanOk);
}
#endif  // mocks


#if defined(__linux__)
COR_TEST(whatFailsOfCompressing)
{
  dbDirNew();
  dbParallel(ZSteps, compressing);
}
#endif  // __linux__
