//
// FILE            corDbHistoryLogTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The history's log (hist-N.cor) when the disk fails: it is written anew from memory. Whatever fails on the way, and
// wherever a crash comes, the next start has the whole history. And the segments: rolled, compressed.
//
#if defined(__linux__)
#include <errno.h>                                       // EIO
#include <fcntl.h>                                       // O_CREAT
#include <stdio.h>                                       // snprintf
#include <stdlib.h>                                      // free
#include <string.h>                                      // strstr
#include <unistd.h>                                      // readlink

#include "corRest/CorRestState.h"                        // corRest
#include "corTree/corTreeLookup.h"                       // corTreeLookup
#include "troe/TroeDriver.h"                             // TroeDriver

#include "corDB/corDbGlobals.h"                          // corDbCompress
#include "corDB/corDbHistory.h"                          // corDbHistoryOn
#include "corDB/corDbPersist.h"                          // corDbPersistPaused

#include "mocks.h"                                       // fdatasyncMock
#include "testDb.h"                                      // dbRun

extern void troeRegister(TroeDriver* driverP);



// -----------------------------------------------------------------------------
//
// historyTo - the whole history, into a file: a dbRun function
//
static void historyTo(void* path)
{
  FILE*           fP     = fopen((const char*) path, "w");
  TroeQueryFilter filter;
  TroeRangeInfo   range;
  CorNode*        arrayP = NULL;

  request();
  memset(&filter, 0, sizeof(filter));
  memset(&range,  0, sizeof(range));
  filter.timeproperty = "modifiedAt";
  COR_CHECK_INT(troe.entityTemporalQuery(&tenant0, &filter, &arrayP, &range), TROE_OK);
  for (CorNode* eP = arrayP->value.head; eP != NULL; eP = eP->next)
    fprintf(fP, "%s\n", text(eP));
  fclose(fP);
}



// -----------------------------------------------------------------------------
//
// The steps of writing it anew, each of which fails once
//
typedef enum Step { StepNone, StepOpen, StepWrite, StepSync, StepRename, StepDir, StepReopen, StepMemory, StepTruncate, StepMap, StepStat, StepLate, Steps, StepAllocation } Step;

static Step step;
static int  failed      = 0;                             // how often it did
static bool armed       = false;                         // the repair has begun
static bool syncFails   = false;                         // the open segment's
static int  renames     = 0;
static int  copies      = 0;
static bool copying     = false;

#if defined(__linux__)    // mocks
static bool fdIs(int fd, const char* what, const char* what2)
{
  char link[64];
  char path[600];

  snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
  ssize_t n = readlink(link, path, sizeof(path) - 1);

  path[(n > 0) ? n : 0] = 0;
  return (strstr(path, what) != NULL) && (strstr(path, what2) != NULL);
}

static bool failsNow(Step s)
{
  return (armed == true) && (step == s) && (__atomic_fetch_add(&failed, 1, __ATOMIC_SEQ_CST) == 0);
}

static int fdatasyncHist(int fd)
{
  if ((syncFails == true) && fdIs(fd, "/hist-", ".cor"))
  {
    syncFails = false;
    armed     = true;
    errno     = EIO;
    return -1;
  }
  if (fdIs(fd, "/hist-", ".tmp") && failsNow(StepSync))
  {
    errno = EIO;
    return -1;
  }
  return __real_fdatasync(fd);
}

static int openHist(const char* path, int flags, int mode)
{
  bool hist = (strstr(path, "/hist-") != NULL);

  if ((hist && (strstr(path, ".tmp") != NULL) && failsNow(StepOpen)) ||
      (hist && (strstr(path, ".cor") != NULL) && (renames > 0) && failsNow(StepReopen)))
  {
    errno = EACCES;
    return -1;
  }
  return __real_open(path, flags, mode);
}

static ssize_t writeHist(int fd, const void* buf, size_t n)
{
  if (fdIs(fd, "/hist-", ".tmp") && failsNow(StepWrite))
  {
    errno = ENOSPC;
    return -1;
  }
  return __real_write(fd, buf, n);
}

static int renameHist(const char* from, const char* to)
{
  if (strstr(to, "/hist-") == NULL)
    return __real_rename(from, to);

  if (failsNow(StepRename))
  {
    errno = EIO;
    return -1;
  }

  int r = __real_rename(from, to);

  if (armed == true)
    ++renames;
  if ((armed == true) && (copying == true))              // a crash here: the old segments and the new one
    dirCopy(dbDir, dbPath("copy%d", copies++));
  return r;
}

static int fsyncDir(int fd)
{
  if ((renames > 0) && failsNow(StepDir))
  {
    errno = EIO;
    return -1;
  }
  return __real_fsync(fd);
}

static void* mallocHist(size_t size)
{
  if ((size == 64 * 1024) && failsNow(StepMemory))
  {
    errno = ENOMEM;
    return NULL;
  }
  return __real_malloc(size);
}

static int ftruncateHist(int fd, off_t len)
{
  if ((renames > 0) && fdIs(fd, "/hist-", ".cor") && failsNow(StepTruncate))
  {
    errno = EIO;
    return -1;
  }
  return __real_ftruncate(fd, len);
}

static void* mmapHist(void* p, size_t len, int prot, int flags, int fd, off_t off)
{
  if ((renames > 0) && (fd >= 0) && fdIs(fd, "/hist-", ".cor") && failsNow(StepMap))
  {
    errno = ENOMEM;
    return MAP_FAILED;
  }
  return __real_mmap(p, len, prot, flags, fd, off);
}

static int fstatHist(int fd, struct stat* sP)
{
  if ((renames > 0) && fdIs(fd, "/hist-", ".cor") && failsNow(StepStat))
  {
    errno = EIO;
    return -1;
  }
  return __real_fstat(fd, sP);
}
#endif  // mocks


//
// Of writing it anew, one allocation refused
//
static __thread int  repairing = 0;                      // this thread writes the history anew: its allocations
static int           refuseAt  = 0;

#if defined(__linux__)    // mocks
static bool refusedNow(void)
{
  return (repairing > 0) && (repairing++ == refuseAt) && (__atomic_fetch_add(&failed, 1, __ATOMIC_SEQ_CST) == 0);
}

static void* mallocAnew(size_t size)
{
  if ((size == 64 * 1024) && (armed == true))            // its first
    repairing = 1;
  return refusedNow() ? NULL : __real_malloc(size);
}

static void* reallocAnew(void* p, size_t size)     { return refusedNow() ? NULL : __real_realloc(p, size); }
static void* callocAnew(size_t n, size_t size)     { return refusedNow() ? NULL : __real_calloc(n, size);  }

static void mocksOn(void)
{
  fstatMock     = fstatHist;
  fdatasyncMock = fdatasyncHist;
  openMock      = openHist;
  writeMock     = writeHist;
  renameMock    = renameHist;
  fsyncMock     = fsyncDir;
  mallocMock    = (step == StepAllocation) ? mallocAnew  : mallocHist;
  reallocMock   = (step == StepAllocation) ? reallocAnew : __real_realloc;
  callocMock    = (step == StepAllocation) ? callocAnew  : __real_calloc;
  ftruncateMock = ftruncateHist;
  mmapMock      = mmapHist;
}
#endif  // mocks


static void someHistory(int n)
{
  for (int ix = 0; ix < n; ix++)
  {
    COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:e:%d','type':['T','U'],'p':{'type':'Property','value':%d}}", ix, ix), DB_OK);
    request();
    COR_CHECK_INT(troe.entityTemporalAttrsAdd(&tenant0, "urn:e:0", json("{'q':{'type':'Property','value':%d}}", ix)), TROE_OK);
    COR_CHECK_INT(corRest.out.lateStatus, 0);
  }
  request();
  COR_CHECK_INT(db.entityDelete(&tenant0, "urn:e:1"), DB_OK);
}

static bool pausedUntil(bool wanted, int ms)
{
  for (; ms > 0; ms -= 5)
  {
    if (corDbPersistPaused(NULL, 0, NULL) == wanted)
      return true;
    msSleep(5);
  }

  return false;
}

static void withoutHistory(void* argP)
{
  COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:old','type':'T','p':{'type':'Property','value':1}}"), DB_OK);
}

static void repairedLife(void* argP)
{
  LdMergeReport report = { NULL };

  someHistory(20);

  // An entity older than the history has no 'created' event there: a type added with no attribute is a record of its own
  request();
  COR_CHECK_INT(db.entityAttrsSet(&tenant0, "urn:old", entity("{'p':{'type':'Property','value':3}}"), true, corRest.requestStartTime, &report), DB_OK);
  request();
  COR_CHECK_INT(troe.entityTemporalAttrsAdd(&tenant0, "urn:old", json("{'type':['T','Late']}")), TROE_OK);

  mocksOn();
  copying = (step == StepNone);
  request();
  syncFails = true;
  COR_CHECK_INT(troe.entityTemporalAttrsAdd(&tenant0, "urn:e:0", json("{'q':{'type':'Property','value':'the last'}}")), TROE_OK);
  COR_CHECK(pausedUntil(true, testPauseMs()));
  historyTo((void*) dbPath("before"));
  COR_CHECK(pausedUntil(false, testPauseMs()));
  if ((step != StepNone) && (step != StepLate))
  {
    if (COR_CHECK(failed > ((step == StepTruncate) ? 0 : 1)) == false)   // it was met, and passed the next time
      printf("  step %d: %d\n", step, failed);
  }
  COR_CHECK(logHas("written anew from memory"));
  COR_CHECK_INT(dirCount(dbPath("db/_"), "hist-"), 1);

  if (step == StepLate)                                  // and it goes on in the new segment
  {
    request();
    COR_CHECK_INT(troe.entityTemporalAttrsAdd(&tenant0, "urn:e:0", json("{'q':{'type':'Property','value':'after'}}")), TROE_OK);
    historyTo((void*) dbPath("before"));
  }

  if (copying == true)
  {
    FILE* fP = fopen(dbPath("copies"), "w");
    fprintf(fP, "%d", copies);
    fclose(fP);
  }
}

static void historyAnew(int ix)
{
  logNew();
  step = (Step) ix;

  corDbHistoryOn = false;
  COR_CHECK_INT(dbRun(DbClose, withoutHistory, NULL), DbRanOk);
  corDbHistoryOn = true;
  COR_CHECK_INT(dbRun(DbCrash, repairedLife, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, historyTo, (void*) dbPath("after")), DbRanOk);
  if (COR_CHECK(dumpsEqual(dbPath("after"), dbPath("before"))) == false)
    printf("  step %d\n", ix);

  if (step != StepNone)
    return;

  // A crash just after the rename: old segments and the new one
  char* n = fileRead(dbPath("copies"), NULL);
  COR_CHECK((n != NULL) && (atoi(n) > 0));
  for (int c = 0; (n != NULL) && (c < atoi(n)); c++)
  {
    snprintf(dbDir, sizeof(dbDir), "%s/copy%d", testDir, c);
    COR_CHECK_INT(dbRun(DbCrash, historyTo, (void*) dbPath("after")), DbRanOk);
    COR_CHECK(dumpsEqual(dbPath("after"), dbPath("before")));
    COR_CHECK_INT(dirCount(dbPath("copy%d/_", c), "hist-"), 1);           // the old ones deleted
    COR_CHECK_INT(dbRun(DbCrash, historyTo, (void*) dbPath("after")), DbRanOk);
    COR_CHECK(dumpsEqual(dbPath("after"), dbPath("before")));
  }
  free(n);
}

// -----------------------------------------------------------------------------
//
// The history written anew with one allocation of it refused, each in turn: not written - the next try, a second later, writes it
//
static void withoutMemory(int ix)
{
  logNew();
  step     = StepAllocation;
  refuseAt = 1 + ix;

  corDbHistoryOn = false;
  COR_CHECK_INT(dbRun(DbClose, withoutHistory, NULL), DbRanOk);
  corDbHistoryOn = true;
  COR_CHECK_INT(dbRun(DbCrash, repairedLife, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, historyTo, (void*) dbPath("after")), DbRanOk);
  if (COR_CHECK(dumpsEqual(dbPath("after"), dbPath("before"))) == false)
    printf("  allocation %d\n", refuseAt);
}

COR_TEST(theHistoryAnewWithoutMemory)
{
  dbDirNew();
  troeRegister(&troe);
  dbParallel(8, withoutMemory);
}



COR_TEST(theHistoryOnAFailingDisk)
{
  dbDirNew();
  troeRegister(&troe);
  dbParallelMax = 1;                                     // the pause here engages and clears on the broker's flusher thread (a sync of
                                                         // the failing disk); run one broker at a time so that thread is not starved of
                                                         // the CPU on a small, loaded CI runner - the wait for it is then milliseconds, not tens of seconds
  dbParallel(Steps, historyAnew);
}



#if defined(__linux__)    // mocks
// -----------------------------------------------------------------------------
//
// One record that the space allocated ahead does not hold, and no more to be had: the write is told, and is there once it is
//
static bool full = false;

static int fallocateFull(int fd, off_t from, off_t len)
{
  return (full && (len > 30 * 1024 * 1024)) ? ENOSPC : __real_posix_fallocate(fd, from, len);     // the record's, not what is allocated ahead
}

static __thread bool noRealloc = false;

static void* reallocNot(void* p, size_t size)
{
  if (noRealloc && (size > 1000000))
  {
    errno = ENOMEM;
    return NULL;
  }
  return __real_realloc(p, size);
}

static void oneBigRecord(void* argP)
{
  int   how = *(int*) argP;
  int   len = ((testStep() > 10) ? 40 : 60) * 1024 * 1024;
  char* big = malloc(len + 1);

  memset(big, 'x', len);
  big[len] = 0;
  posix_fallocateMock = fallocateFull;
  reallocMock         = reallocNot;

  someHistory(3);
  request();
  CorNode* bodyP = json("{'q':{'type':'Property','value':'%s'}}", big);

  if (how == 0)
    full = true;
  else
    noRealloc = true;
  COR_CHECK_INT(troe.entityTemporalAttrsAdd(&tenant0, "urn:e:0", bodyP), (how == 0) ? TROE_OK : TROE_ERR);
  noRealloc = false;
  if (how == 0)
  {
    COR_CHECK_INT(corRest.out.lateStatus, 503);
    COR_CHECK(logHas("could not take a record"));
    full = false;
    COR_CHECK(pausedUntil(false, testPauseMs()));
  }

  request();
  COR_CHECK_INT(troe.entityTemporalAttrsAdd(&tenant0, "urn:e:0", json("{'q':{'type':'Property','value':1}}")), TROE_OK);
  COR_CHECK_INT(corRest.out.lateStatus, 0);
  historyTo((void*) dbPath("before"));
  free(big);
}
#endif  // mocks


static void bigRecord(int ix)
{
  logNew();
  COR_CHECK_INT(dbRun(DbCrash, oneBigRecord, &ix), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, historyTo, (void*) dbPath("after")), DbRanOk);
  COR_CHECK(dumpsEqual(dbPath("after"), dbPath("before")));
}

COR_TEST(aRecordWithNoRoom)
{
  dbDirNew();
  troeRegister(&troe);
  dbParallel(2, bigRecord);
}



// -----------------------------------------------------------------------------
//
// --dbCompress: a segment rolls at 64 MiB, and is compressed once it is finished - the history's and the log's
//
static void manyBytes(void* argP)
{
  int   len = 9 * 1024 * 1024;
  char* big = malloc(len + 1);

  memset(big, 'x', len);
  big[len] = 0;

  for (int ix = 0; ix < 18; ix++)
  {
    request();
    COR_CHECK(troe.entityTemporalCreate(&tenant0, json("{'id':'urn:big','type':'T','q':{'type':'Property','value':'%d%s'}}", ix, big)) >= 0);
    COR_CHECK_INT(corRest.out.lateStatus, 0);
  }
  for (int ms = 0; (ms < 8000) && (logHas("compressed") == false); ms += 10)
    msSleep(10);
  free(big);
  COR_CHECK(dirCount(dbPath("db/_"), "hist-") >= 3);
}

static void manyBytesThere(void* argP)
{
  TroeQueryFilter filter;
  TroeRangeInfo   range;
  CorNode*        entityP = NULL;

  memset(&filter, 0, sizeof(filter));
  memset(&range,  0, sizeof(range));
  filter.timeproperty = "modifiedAt";
  COR_CHECK_INT(troe.entityTemporalRetrieve(&tenant0, "urn:big", &filter, &entityP, &range), TROE_OK);

  int ix = 0;
  for (CorNode* iP = corTreeLookup(entityP, "q")->value.head; iP != NULL; iP = iP->next, ix++)
  {
    const char* s = corTreeLookup(iP, "value")->value.s;

    COR_CHECK_INT(atoi(s), ix);
    COR_CHECK_INT(strlen(s), 9 * 1024 * 1024 + ((ix < 10) ? 1 : 2));
  }
  COR_CHECK_INT(ix, 18);
}

COR_TEST(compressedSegments)
{
  COR_CHECK(testStep() >= 1);
  if (testStep() > 50)                                   // under valgrind: not the time for it
    return;

  dbDirNew();
  troeRegister(&troe);
  corDbCompress = true;
  COR_CHECK_INT(dbRun(DbCrash, manyBytes, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbClose, manyBytesThere, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, manyBytesThere, NULL), DbRanOk);
}
#endif  // __linux__
