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
#include "corDB/corDbLog.h"                              // corDbLogEncode

#include "mocks.h"                                       // openMock
#include "testDb.h"                                      // dbRun

extern void troeRegister(TroeDriver* driverP);



#if defined(__linux__)    // mocks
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
#endif  // mocks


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

#if defined(__linux__)    // mocks
static void someWritesAndDump(void* path)
{
  someWrites(NULL);
  allDumpTo(path);
}
#endif  // mocks


//
// lastRecord - where the records of a file end, and the sequence number of the last one
//
static uint64_t lastRecord(const char* path, char** bufP, long long* endP)
{
  CorDbLogRecord rec = { 0 };
  long long      len = 0;
  int            off = 0;
  uint64_t       seq = 0;

  *bufP = fileRead(path, &len);
  while ((*bufP != NULL) && (corDbLogNext(*bufP, (int) len, &off, corRest.kallocP, &rec) == CorDbLogOk))
    seq = rec.seq;
  *endP = off;
  return seq;
}

//
// recordAdd - a record at the end of a file's, 'ahead' after the number that is next
//
static void recordAdd(const char* path, CorDbLogOp op, int ahead, CorNode* bodyP)
{
  char*        buf;
  long long    end;
  uint64_t     seq = lastRecord(path, &buf, &end);
  CorBinBuffer out = { NULL, 0, 0 };

  COR_CHECK(corDbLogEncode(&out, op, seq + 1 + ahead, requestTime, bodyP));
  char* all = malloc(end + out.len + 1);
  if (end > 0)
    memcpy(all, buf, end);
  memcpy(&all[end], out.buf, out.len);
  fileWrite(path, all, end + out.len);
  free(all);
  free(buf);
  free(out.buf);
}

#if defined(__linux__)    // mocks
static const char* newest(const char* kind)              // the open segment of the default tenant's log, or history
{
  int n = 0;

  while (fileIs(dbPath("db/_/%s-%06d.cor", kind, n)) == false)
    ++n;
  while (fileIs(dbPath("db/_/%s-%06d.cor", kind, n + 1)))
    ++n;
  return dbPath("db/_/%s-%06d.cor", kind, n);
}
#endif  // mocks


static bool gaps = false;                                // records that are not after the last one, and a segment after them

#if defined(__linux__)    // mocks
static void gapsMake(void)
{
  static const char* kindV[] = { "log", "hist" };

  for (int ix = 0; ix < 2; ix++)
  {
    const char* path = newest(kindV[ix]);
    int         n    = atoi(strrchr(path, '-') + 1);

    request();
    CorNode* bodyP = (ix == 0) ? entity("{'id':'urn:lost','type':'T'}") : json("{'id':'urn:lost','type':'T','entityOp':'created','at':5}");
    CorDbLogOp op  = (ix == 0) ? CorDbLogEntityPut : CorDbLogHistInstance;
    recordAdd(path, op, 3, bodyP);
    recordAdd(dbPath("db/_/%s-%06d.cor", kindV[ix], n + 1), op, 900, bodyP);
  }
}

static void storeNew(void)
{
  rndSeed(5);
  COR_CHECK_INT(dbRun(DbClose, someWrites, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, someWritesAndDump, (void*) dbPath("before")), DbRanOk);
  fileWrite(dbPath("db/_/snap-000009.tmp"), "x", 1);
  fileWrite(dbPath("db/_/hist-000009.tmp"), "x", 1);
  fileWrite(dbPath("db/_/log-000000.cor.ztmp"), "x", 1);
  if (gaps)
    gapsMake();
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
#endif  // mocks


static void callsOfAStart(int ix)        { logNew(); eachFails(false, 1 + ix, 8 * testStep()); }
static void allocationsOfAStart(int ix)  { logNew(); setenv("COR_TREE_HEAP", "malloc", 1); corDbHistoryOn = (ix % 2 == 0); eachFails(true, 1 + ix, 3 * 8 * testStep()); }

COR_TEST(eachCallOfAStart)
{
  dbDirNew();
  troeRegister(&troe);
  dbParallel(8, callsOfAStart);
}

COR_TEST(eachCallOfAStartWithGaps)
{
  dbDirNew();
  troeRegister(&troe);
  gaps = true;
  dbParallel(8, callsOfAStart);
}

#if defined(__linux__)    // mocks
//
// A segment after a gap that cannot be set aside has the name of the next one: the store does not start on it - a snapshot rolls
// the log into that file, and the next start would stop at the old record in it
//
static int renameTornFails(const char* from, const char* to)
{
  if (strstr(to, ".torn") != NULL)
  {
    errno = EACCES;
    return -1;
  }
  return __real_rename(from, to);
}

static void rolledAndWritten(void* path)
{
  int   len = 300 * 1024;
  char* big = malloc(len + 1);

  memset(big, 'x', len);
  big[len] = 0;
  for (int ix = 0; ix < 8; ix++)
    COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:big:%d','type':'T','p':{'type':'Property','value':'%s'}}", ix, big), DB_OK);
  free(big);
  for (int ms = 0; (ms < 5000) && (fileIs(dbPath("db/_/snap-000002.cor")) == false); ms++)
    msSleep(1);
  COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:last','type':'T'}"), DB_OK);
  allDumpTo(path);
}

COR_TEST(aSegmentNotSetAside)
{
  dbDirNew();
  troeRegister(&troe);
  corDbSyncInterval  = 5;
  corDbSnapshotEvery = 1;
  gaps               = true;
  storeNew();
  renameMock = renameTornFails;
  if (dbRun(DbCrash, rolledAndWritten, (void*) dbPath("before")) == DbRefused)
    renameMock = __real_rename;
  COR_CHECK_INT(dbRun(DbCrash, allDumpTo, (void*) dbPath("is")), DbRanOk);
  COR_CHECK(dumpsEqual(dbPath("is"), dbPath("before")));
}
#endif  // mocks


COR_TEST(theAllocationsOfAStart)
{
  dbDirNew();
  troeRegister(&troe);
  dbParallel(8, allocationsOfAStart);
}



#if defined(__linux__)    // mocks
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
#endif  // mocks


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



// -----------------------------------------------------------------------------
//
// Records that are whole, and say nothing that can be done: the log tells, and what comes after them is there
//
COR_TEST(recordsThatDoNotApply)
{
  static const struct { int op; const char* body; } histV[] =
  {
    { CorDbLogEntityPut,    "{'id':'urn:e','type':'T'}"                                        },
    { CorDbLogHistInstance, "{'id':'urn:e','type':'T'}"                                        },
    { CorDbLogHistInstance, "{'id':1,'attr':'p','instance':{}}"                                },
    { CorDbLogHistInstance, "{'id':'urn:e','attr':'p'}"                                        },
    { CorDbLogHistInstance, "{'id':'urn:e','histOp':1}"                                        },
    { CorDbLogHistInstance, "{'histOp':'types'}"                                               },
    { CorDbLogHistInstance, "{'id':'urn:nobody','histOp':'types','type':'T'}"                  },
    { CorDbLogHistInstance, "{'id':'urn:known','histOp':'types'}"                              },
    { CorDbLogHistInstance, "{'id':'urn:known','histOp':'types','type':1}"                     },
    { CorDbLogHistInstance, "{'id':'urn:known','histOp':'attrRemoved','attr':'none'}"          },
    { CorDbLogHistInstance, "{'id':'urn:known','histOp':'instanceRemoved','attr':'p'}"         },
    { CorDbLogHistInstance, "{'id':'urn:known','histOp':'instanceRemoved','attr':'p','instanceId':'urn:none'}"  },
    { CorDbLogHistInstance, "{'id':'urn:known','histOp':'instanceModified','attr':'p','instanceId':'urn:i'}"    },
    { CorDbLogHistInstance, "{'id':'urn:known','histOp':'something','attr':'p','instanceId':'urn:i'}"           }
  };

  dbDirNew();
  troeRegister(&troe);
  COR_CHECK_INT(dbRun(DbClose, allDumpTo, (void*) dbPath("before")), DbRanOk);    // with the second tenant

  char path[200];
  snprintf(path, sizeof(path), "%s/_/hist-000000.cor", dbDir);
  request();
  recordAdd(path, CorDbLogHistInstance, 0, json("{'id':'urn:known','type':'T','attr':'p','instanceId':'urn:i','instance':{'type':'Property','value':1,'createdAt':5,'modifiedAt':5}}"));
  COR_CHECK_INT(dbRun(DbCrash, allDumpTo, (void*) dbPath("before")), DbRanOk);

  char* was = fileRead(dbPath("before"), NULL);
  COR_CHECK((was != NULL) && (strstr(was, "urn:known") != NULL) && (strstr(was, "\"value\":1") != NULL));

  for (unsigned ix = 0; ix < sizeof(histV) / sizeof(histV[0]); ix++)
  {
    request();
    recordAdd(path, histV[ix].op, 0, json("%s", histV[ix].body));
    COR_CHECK_INT(dbRun(DbCrash, allDumpTo, (void*) dbPath("is")), DbRanOk);
    if (!COR_CHECK(dumpsEqual(dbPath("is"), dbPath("before"))))
      printf("  %s\n", histV[ix].body);
  }
  COR_CHECK(logHas("is not a history record"));
  COR_CHECK(logHas("is incomplete"));

  request();                                             // and the ones after them do
  recordAdd(path, CorDbLogHistInstance, 0, json("{'id':'urn:late','type':'T','attr':'p','instance':{'type':'Property','value':2,'createdAt':5,'modifiedAt':5}}"));
  COR_CHECK_INT(dbRun(DbCrash, allDumpTo, (void*) dbPath("is")), DbRanOk);
  char* is = fileRead(dbPath("is"), NULL);
  COR_CHECK((is != NULL) && (strstr(is, "urn:late") != NULL));
  free(is);
  free(was);

  // Without --troe corDB: the history is left as it is
  long long len = 0;
  long long now = 0;
  char*     h1  = fileRead(path, &len);
  corDbHistoryOn = false;
  COR_CHECK_INT(dbRun(DbClose, someWrites, NULL), DbRanOk);
  COR_CHECK(logHas("this broker runs without --troe corDB - left as it is"));
  char*     h2  = fileRead(path, &now);
  COR_CHECK((now == len) && (h2 != NULL) && (memcmp(h1, h2, len) == 0));
  free(h1);
  free(h2);
}



// -----------------------------------------------------------------------------
//
// --dbDir: relative, with parents to be made
//
static void oneWrite(void* arg)  { COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:E:1','type':'T'}"), DB_OK); }
static void oneThere(void* arg)  { char* is = dbDump(&tenant0); COR_CHECK(strstr(is, "urn:E:1") != NULL); free(is); }

COR_TEST(whereItIs)
{
  static char longDir[900];
  int         len;

  dbDirNew();
  COR_CHECK_INT(chdir(testDir), 0);

  static const char* dirV[] = { "here", "a/b/c", "./d//e/" };
  for (int ix = 0; ix < 3; ix++)
  {
    corDbDir = (char*) dirV[ix];
    COR_CHECK_INT(dbRun(DbCrash, oneWrite, NULL), DbRanOk);
    COR_CHECK_INT(dbRun(DbCrash, oneThere, NULL), DbRanOk);
    COR_CHECK(fileIs(dbPath("%s/_storageFormat", dirV[ix])));
  }

  // Every length, up to too long: a store whose names are not cut, or none
  bool refusedOne = false;
  for (int n = 440; n < 620; n += 4)
  {
    len = snprintf(longDir, sizeof(longDir), "%s", testDir);
    while (len < n)
      len += snprintf(&longDir[len], sizeof(longDir) - len, "/%.*s", (n - len - 1 < 100) ? ((n - len > 1) ? n - len - 1 : 1) : 100,
                      "ddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd");
    corDbDir = longDir;
    DbRan ran = dbRun(DbClose, oneWrite, NULL);
    if (ran == DbRefused)
      refusedOne = true;
    else if (!COR_CHECK_INT(ran, DbRanOk) || !COR_CHECK_INT(dbRun(DbCrash, oneThere, NULL), DbRanOk))
      printf("  --dbDir of %d bytes\n", len);
  }
  COR_CHECK(refusedOne);
  COR_CHECK_INT(chdir("/"), 0);
}

#if defined(__linux__)    // mocks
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
#endif  // mocks
