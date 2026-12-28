//
// FILE            corDbStartTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The start and the stop of the store: what is wrong with the options is said, and each call to the system of a start, of a
// stop and of the end of a tenant fails in turn. It starts with all there is or not at all, and the next start has it all.
//
#if defined(__linux__)
#include <errno.h>                                       // EIO
#include <fcntl.h>                                       // O_CREAT
#include <stdio.h>                                       // snprintf
#include <stdlib.h>                                      // free
#include <string.h>                                      // strstr
#include <sys/file.h>                                    // flock
#include <unistd.h>                                      // close

#include "corArgs/corArgs.h"                             // corArgInfoV
#include "corRest/CorRestState.h"                        // corRest
#include "troe/TroeDriver.h"                             // TroeDriver

#include "corDB/corDbGlobals.h"                          // corDbSync
#include "corDB/corDbHistory.h"                          // corDbHistoryOn

#include "mocks.h"                                       // openMock
#include "testDb.h"                                      // dbRun

extern void troeRegister(TroeDriver* driverP);



// -----------------------------------------------------------------------------
//
// The calls to the system, counted in the thread that starts the store - number 'failAt' fails
//
static __thread bool counting = false;
static int*          callsP;                             // shared: how many there were
static int           failAt   = 0;
static int           failWith = EIO;

static bool fails(const char* call)
{
  if (counting == false)
    return false;

  if (++*callsP != failAt)
    return false;

  snprintf((char*) &callsP[2], 20, "%s", call);
  errno = failWith;
  return true;
}

static int            openFails(const char* path, int flags, int mode)         { return fails("open")      ? -1 : __real_open(path, flags, mode); }
static ssize_t        readFails(int fd, void* buf, size_t n)                   { return fails("read")      ? -1 : __real_read(fd, buf, n); }
static ssize_t        writeFails(int fd, const void* buf, size_t n)            { return fails("write")     ? -1 : __real_write(fd, buf, n); }
static int            fsyncFails(int fd)                                       { return fails("fsync")     ? -1 : __real_fsync(fd); }
static int            fdatasyncFails(int fd)                                   { return fails("fdatasync") ? -1 : __real_fdatasync(fd); }
static int            renameFails(const char* from, const char* to)            { return fails("rename")    ? -1 : __real_rename(from, to); }
static int            unlinkFails(const char* path)                            { return fails("unlink")    ? -1 : __real_unlink(path); }
static int            mkdirFails(const char* path, mode_t mode)                { return fails("mkdir")     ? -1 : __real_mkdir(path, mode); }
static int            statFails(const char* path, struct stat* sP)             { return fails("stat")      ? -1 : __real_stat(path, sP); }
static int            fstatFails(int fd, struct stat* sP)                      { return fails("fstat")     ? -1 : __real_fstat(fd, sP); }
static int            truncateFails(const char* path, off_t len)               { return fails("truncate")  ? -1 : __real_truncate(path, len); }
static int            ftruncateFails(int fd, off_t len)                        { return fails("ftruncate") ? -1 : __real_ftruncate(fd, len); }
static int            flockFails(int fd, int op)                               { return fails("flock")     ? -1 : __real_flock(fd, op); }
static void*          mmapFails(void* p, size_t len, int prot, int flags, int fd, off_t off) { return ((fd >= 0) && fails("mmap")) ? MAP_FAILED : __real_mmap(p, len, prot, flags, fd, off); }
static DIR*           opendirFails(const char* path)                           { return fails("opendir")   ? NULL : __real_opendir(path); }
static struct dirent* readdirFails(DIR* dirP)                                  { return fails("readdir")   ? NULL : __real_readdir(dirP); }
static int            threadFails(pthread_t* tP, const pthread_attr_t* aP, void* (*f)(void*), void* arg) { return fails("pthread_create") ? EAGAIN : __real_pthread_create(tP, aP, f, arg); }
static void*          mallocFails(size_t size)                                 { return fails("malloc")    ? NULL : __real_malloc(size); }
static void*          callocFails(size_t n, size_t size)                       { return fails("calloc")    ? NULL : __real_calloc(n, size); }
static void*          reallocFails(void* p, size_t size)                       { return fails("realloc")   ? NULL : __real_realloc(p, size); }

static void mocksSet(bool memory)
{
  openMock = openFails;  readMock = readFails;  writeMock = writeFails;  fsyncMock = fsyncFails;  fdatasyncMock = fdatasyncFails;
  renameMock = renameFails;  unlinkMock = unlinkFails;  mkdirMock = mkdirFails;  statMock = statFails;  fstatMock = fstatFails;
  truncateMock = truncateFails;  ftruncateMock = ftruncateFails;  flockMock = flockFails;  mmapMock = mmapFails;
  opendirMock = opendirFails;  readdirMock = readdirFails;  pthread_createMock = threadFails;

  if (memory == true)
  {
    openMock = __real_open;  readMock = __real_read;  writeMock = __real_write;  fsyncMock = __real_fsync;  fdatasyncMock = __real_fdatasync;
    statMock = __real_stat;  fstatMock = __real_fstat;  opendirMock = __real_opendir;  readdirMock = __real_readdir;
    mallocMock = mallocFails;  callocMock = callocFails;  reallocMock = reallocFails;
  }
}



// -----------------------------------------------------------------------------
//
// The store of the test: two tenants, more than one segment, a snapshot, a history, a file that a crash left and a torn record
//
static void allDumpTo(void* path)
{
  dbDumpTo(path);

  if (corDbHistoryOn == false)
    return;

  FILE* fP = fopen((const char*) path, "a");

  for (int t = 0; t < 2; t++)
  {
    TroeQueryFilter filter;
    TroeRangeInfo   range;
    CorNode*        arrayP = NULL;

    request();
    memset(&filter, 0, sizeof(filter));
    memset(&range,  0, sizeof(range));
    filter.timeproperty = "modifiedAt";
    COR_CHECK_INT(troe.entityTemporalQuery((t == 0) ? &tenant0 : tenantGetOrCreate("second"), &filter, &arrayP, &range), TROE_OK);
    for (CorNode* eP = arrayP->value.head; eP != NULL; eP = eP->next)
      fprintf(fP, "history %s\n", text(eP));
  }

  fclose(fP);
}

static void someWrites(void* argP)
{
  for (int ix = 0; ix < 60; ix++)
    randomWrite((ix % 3 == 0) ? tenantGetOrCreate("second") : &tenant0);
}

static void someWritesAndDump(void* path)
{
  someWrites(NULL);
  allDumpTo(path);
}

static void storeNew(void)
{
  rndSeed(5);
  COR_CHECK_INT(dbRun(DbClose, someWrites, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, someWritesAndDump, (void*) dbPath("before")), DbRanOk);
  fileWrite(dbPath("db/_/snap-000009.tmp"), "x", 1);
  fileWrite(dbPath("db/_/hist-000009.tmp"), "x", 1);
  fileWrite(dbPath("db/_/log-000000.cor.ztmp"), "x", 1);
}

static void countOff(void* path)
{
  counting = false;
  allDumpTo(path);
}

static void eachFails(bool memory, int from, int step)
{
  int calls = 1000000;

  callsP = __real_mmap(NULL, 4096, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
  storeNew();
  dirCopy(dbDir, dbPath("orig"));
  mocksSet(memory);

  for (failAt = from; failAt <= calls; failAt += step)
  {
    dirCopy(dbPath("orig"), dbDir);
    *callsP  = 0;
    counting = true;
    DbRan ran = dbRun(DbCrash, countOff, (void*) dbPath("is"));
    counting = false;

    bool ok = (ran == DbRefused) || (COR_CHECK_INT(ran, DbRanOk) && COR_CHECK(dumpsEqual(dbPath("is"), dbPath("before"))));

    if ((ran == DbRanOk) && (*callsP < failAt))
      calls = *callsP;

    ok = ok && COR_CHECK_INT(dbRun(DbCrash, allDumpTo, (void*) dbPath("is")), DbRanOk) && COR_CHECK(dumpsEqual(dbPath("is"), dbPath("before")));
    if (ok == false)
    {
      printf("  call %d (%s) failed, the start %s\n", failAt, (char*) &callsP[2], (ran == DbRefused) ? "refused" : "went on");
      return;
    }
  }
}

static void callsOfAStart(int ix)        { logNew(); eachFails(false, 1 + ix, 8 * testStep()); }
static void allocationsOfAStart(int ix)  { logNew(); setenv("COR_TREE_HEAP", "malloc", 1); corDbHistoryOn = (ix % 2 == 0); eachFails(true, 1 + ix, 3 * 8 * testStep()); }

COR_TEST(eachCallOfAStart)
{
  dbDirNew();
  troeRegister(&troe);
  dbParallel(8, callsOfAStart);
}

COR_TEST(theAllocationsOfAStart)
{
  dbDirNew();
  troeRegister(&troe);
  dbParallel(8, allocationsOfAStart);
}



// -----------------------------------------------------------------------------
//
// The stop
//
static void writesThenCount(void* path)
{
  someWritesAndDump(path);
  mocksSet(false);
  counting = true;
}

static void callsOfAStop(int ix)
{
  int calls = 1000000;

  logNew();
  callsP = __real_mmap(NULL, 4096, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);

  for (failAt = 1 + ix; failAt <= calls; failAt += 8 * testStep())
  {
    dirEmpty(dbDir);
    *callsP = 0;
    if (!COR_CHECK_INT(dbRun(DbClose, writesThenCount, (void*) dbPath("before")), DbRanOk) ||
        !COR_CHECK_INT(dbRun(DbCrash, allDumpTo, (void*) dbPath("is")), DbRanOk) ||
        !COR_CHECK(dumpsEqual(dbPath("is"), dbPath("before"))))
    {
      printf("  call %d (%s) failed\n", failAt, (char*) &callsP[2]);
      return;
    }
    if (*callsP < failAt)
      calls = *callsP;
  }
}

COR_TEST(eachCallOfAStop)
{
  dbDirNew();
  troeRegister(&troe);
  corDbSyncInterval = 500;
  dbParallel(8, callsOfAStop);
}



// -----------------------------------------------------------------------------
//
// What does not start, and what it says
//
static void refused(const char* why)
{
  if ((COR_CHECK_INT(dbRun(DbCrash, NULL, NULL), DbRefused) == false) || (COR_CHECK(logHas(why)) == false))
    printf("  expected: %s\n", why);
}

COR_TEST(whatDoesNotStart)
{
  static char longDir[700];
  static CorArgInfo argV[2];

  dbDirNew();

  corDbLockPrefer = "nobody";
  refused("--dbLockPrefer 'nobody'");
  corDbLockPrefer = "writes";
  COR_CHECK_INT(dbRun(DbClose, NULL, NULL), DbRanOk);
  corDbLockPrefer = "reads";

  corDbSync = "often";
  refused("--dbSync 'often'");
  corDbSync = "none";
  COR_CHECK_INT(dbRun(DbClose, NULL, NULL), DbRanOk);
  corDbSync = "interval";

  corDbDir = "";
  refused("--dbDir ''");

  snprintf(longDir, sizeof(longDir), "%s/", testDir);
  while (strlen(longDir) < 640)
    strcat(longDir, "x");
  corDbDir = longDir;
  refused("File name too long");

  fileWrite(dbPath("file"), "x", 1);
  corDbDir = (char*) dbPath("file/db");
  refused("Not a directory");
  corArgInfoV = argV;
  argV[0].longName = "--dbDir";
  argV[1].type     = CorArgEnd;
  argV[0].from     = CorArgFromDefaultValue;
  refused("(the default)");
  corArgInfoV = NULL;
  corDbDir    = dbDir;

  // Another process has it
  int fd = open(dbDir, O_RDONLY);
  COR_CHECK_INT(flock(fd, LOCK_EX | LOCK_NB), 0);
  refused("is in use by another process");
  close(fd);

  // The storage format
  static const struct { const char* text; const char* why; } formatV[] =
  {
    { "",                     "a storage format version is expected"      },
    { "one",                  "is not a storage format version"           },
    { "1x",                   "is not a storage format version"           },
    { "0",                    "is not a storage format version"           },
    { "-1",                   "is not a storage format version"           },
    { "99999999999999999999", "is not a storage format version"           },
    { "2\n",                  "It was written by a newer release"         }
  };

  for (unsigned ix = 0; ix < sizeof(formatV) / sizeof(formatV[0]); ix++)
  {
    fileWrite(dbPath("db/_storageFormat"), formatV[ix].text, strlen(formatV[ix].text));
    refused(formatV[ix].why);
  }
  unlink(dbPath("db/_storageFormat"));
  COR_CHECK_INT(dbRun(DbClose, NULL, NULL), DbRanOk);
  COR_CHECK(logHas("has no storage format recorded"));
  fileWrite(dbPath("db/_storageFormat"), "1", 1);
  COR_CHECK_INT(dbRun(DbClose, NULL, NULL), DbRanOk);
}

static void* noLibrary(const char* file, int mode)  { return NULL; }
static void* noSymbol(void* handle, const char* name) { return (strncmp(name, "ZSTD", 4) == 0) ? NULL : __real_dlsym(handle, name); }

COR_TEST(noZstd)
{
  dbDirNew();
  corDbCompress = true;
  dlsymMock     = noSymbol;
  refused("lacks a function corDB needs");
  dlsymMock     = __real_dlsym;
  dlopenMock    = noLibrary;
  refused("--dbCompress needs libzstd.so.1");
}
#endif  // __linux__
