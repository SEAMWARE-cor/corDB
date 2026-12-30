//
// FILE            corDbTenantTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The tenants of a --dbDir: dropped - and the broker gone in the middle of it -, released, reserved, and what is not one's.
//
#if defined(__linux__)
#include <errno.h>                                       // EACCES
#include <stdio.h>                                       // snprintf
#include <stdlib.h>                                      // free
#include <string.h>                                      // strstr
#include <sys/stat.h>                                    // mkdir
#include <unistd.h>                                      // readlink

#include "troe/TroeDriver.h"                             // TroeDriver

#include "corDB/corDbGlobals.h"                          // corDbSync
#include "corDB/corDbHistory.h"                          // corDbHistoryOn
#include "corDB/test/mocks.h"                            // unlinkMock
#include "corDB/test/testDb.h"                           // dbRun

extern void troeRegister(TroeDriver* driverP);



// -----------------------------------------------------------------------------
//
// A drop, and a crash before each of its calls: the next start has the tenant with all it had, or no such tenant
//
static int  copies   = 0;
static bool copying  = false;
static int  failing  = 0;                                // so many calls to unlink fail
static char dropped[20];

static void copy(void)
{
  if (copying == false)
    return;

  copying = false;
  dirCopy(dbDir, dbPath("copy%d", copies++));
  copying = true;
}

#if defined(__linux__)    // mocks
static int unlinkSeen(const char* path)
{
  copy();
  if ((failing > 0) && (failing-- > 0))
  {
    errno = EACCES;
    return -1;
  }
  return __real_unlink(path);
}

static int renameSeen(const char* from, const char* to)
{
  copy();
  int r = __real_rename(from, to);
  copy();
  return r;
}
#endif  // mocks


static void officeFill(void* arg)
{
  Tenant* tP = tenantGetOrCreate("office");

  for (int ix = 0; ix < 40; ix++)
    randomWrite(tP);
}

#if defined(__linux__)    // mocks
static void officeDrop(void* arg)
{
  Tenant* tP = tenantGetOrCreate("office");
  char*   was;

  officeFill(NULL);
  entityPut(&tenant0, "{'id':'urn:E:1','type':'Room'}");
  was = dbDump(tP);
  fileWrite(dbPath("office"), was, strlen(was));
  free(was);

  unlinkMock = unlinkSeen;
  renameMock = renameSeen;
  copying    = true;
  COR_CHECK_INT(db.tenantDrop(tP), DB_OK);
  copy();
  copying    = false;
  snprintf(dropped, sizeof(dropped), "%d", copies);
  fileWrite(dbPath("copies"), dropped, strlen(dropped));
}
#endif  // mocks


static void officeNow(void* path)
{
  char* is = dbDump(tenantGetOrCreate("office"));

  fileWrite(path, is, strlen(is));
  free(is);
}

COR_TEST(aDropCutShort)
{
  dbDirNew();
  troeRegister(&troe);
  rndSeed(8);
  COR_CHECK_INT(dbRun(DbClose, officeFill, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, officeDrop, NULL), DbRanOk);

  char* was  = fileRead(dbPath("office"), NULL);
  char* n    = fileRead(dbPath("copies"), NULL);
  bool  gone = false;

  COR_CHECK((n != NULL) && (atoi(n) >= 3));
  for (int ix = 0; (n != NULL) && (ix < atoi(n)); ix++)
  {
    snprintf(dbDir, sizeof(dbDir), "%s/copy%d", testDir, ix);
    COR_CHECK_INT(dbRun(DbCrash, officeNow, (void*) dbPath("is")), DbRanOk);

    char* is = fileRead(dbPath("is"), NULL);
    if ((strcmp(is, was) != 0) || gone)                  // gone, and it stays so
    {
      gone = true;
      if (!COR_CHECK_STR(is, ""))
        printf("  copy %d\n", ix);
    }
    free(is);
  }
  COR_CHECK(gone);
  free(was);
  free(n);
}



#if defined(__linux__)    // mocks
// -----------------------------------------------------------------------------
//
// --dbCompress: a finished segment waits for the compressor while its tenant is dropped, and used again. The new tenant's log
// has the old one's name, and is not finished
//
static bool held    = false;                             // the compressor is in a sync
static bool letGo   = false;
#endif  // mocks


static const char* heldFile;                             // the end of its path

#if defined(__linux__)    // mocks
static int fdatasyncHeld(int fd)
{
  char link[64];
  char path[600] = "";

  snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
  ssize_t n = readlink(link, path, sizeof(path) - 1);
  path[(n > 0) ? n : 0] = 0;

  if (strstr(path, heldFile) != NULL)
  {
    __atomic_store_n(&held, true, __ATOMIC_RELEASE);
    while (__atomic_load_n(&letGo, __ATOMIC_ACQUIRE) == false)
      msSleep(1);
  }

  return __real_fdatasync(fd);
}

static void segmentFill(Tenant* tP)                      // more than the 64 MiB of one
{
  int   len = 9 * 1024 * 1024;
  char* big = malloc(len + 1);

  memset(big, 'x', len);
  big[len] = 0;
  for (int ix = 0; ix < 9; ix++)
    COR_CHECK_INT(entityPut(tP, "{'id':'urn:big:%d','type':'T','p':{'type':'Property','value':'%s'}}", ix, big), DB_OK);
  free(big);
}

static void droppedWhileItWaits(void* path)
{
  Tenant* tP = tenantGetOrCreate("office");

  fdatasyncMock = fdatasyncHeld;
  segmentFill(&tenant0);
  for (int ms = 0; (ms < 8000) && (__atomic_load_n(&held, __ATOMIC_ACQUIRE) == false); ms++)
    msSleep(1);
  COR_CHECK(held);

  segmentFill(tP);
  msSleep(400);                                          // the flusher queues it: every 10 ms
  COR_CHECK_INT(db.tenantDrop(tP), DB_OK);
  COR_CHECK_INT(entityPut(tP, "{'id':'urn:E:1','type':'Room'}"), DB_OK);
  __atomic_store_n(&letGo, true, __ATOMIC_RELEASE);
  for (int ms = 0; (ms < 5000) && (logHas("/_/log-000000.cor' compressed") == false); ms += 10)
    msSleep(10);
  msSleep(400);
  COR_CHECK_INT(entityPut(tP, "{'id':'urn:E:2','type':'Room'}"), DB_OK);
  officeNow(path);
}
#endif  // mocks


COR_TEST(droppedBeforeItIsCompressed)
{
  COR_CHECK(testStep() >= 1);
  if (testStep() > 50)                                   // under valgrind: 64 MiB of log, not the time for it
    return;

  dbDirNew();
  heldFile           = "/_/log-000000.cor.ztmp";
  corDbCompress      = true;
  corDbSyncInterval  = 10;
  corDbSnapshotEvery = 65536;
  COR_CHECK_INT(dbRun(DbCrash, droppedWhileItWaits, (void*) dbPath("was")), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, officeNow, (void*) dbPath("is")), DbRanOk);
  COR_CHECK(dumpsEqual(dbPath("is"), dbPath("was")));
}



#if defined(__linux__)    // mocks
// -----------------------------------------------------------------------------
//
// --dbSync request: a write whose tenant is dropped before the disk has it is answered - there is nothing left to wait for
//
static void* writer(void* tenantP)
{
  entityPut((Tenant*) tenantP, "{'id':'urn:E:2','type':'Room'}");
  return NULL;
}

static void writtenThenDropped(void* arg)
{
  Tenant*   tP = tenantGetOrCreate("office");
  pthread_t otherTid;
  pthread_t writerTid;

  COR_CHECK_INT(entityPut(tP, "{'id':'urn:E:1','type':'Room'}"), DB_OK);
  fdatasyncMock = fdatasyncHeld;
  pthread_create(&otherTid, NULL, writer, &tenant0);     // the flusher in the default tenant's sync, past the office
  while (__atomic_load_n(&held, __ATOMIC_ACQUIRE) == false)
    msSleep(1);
  pthread_create(&writerTid, NULL, writer, tP);
  msSleep(100);
  COR_CHECK_INT(db.tenantDrop(tP), DB_OK);
  __atomic_store_n(&letGo, true, __ATOMIC_RELEASE);
  pthread_join(otherTid, NULL);
  pthread_join(writerTid, NULL);
}
#endif  // mocks


COR_TEST(droppedBeforeItsSync)
{
  dbDirNew();
  heldFile  = "/_/log-000000.cor";
  corDbSync = "request";
  COR_CHECK_INT(dbRun(DbCrash, writtenThenDropped, NULL), DbRanOk);
}



#if defined(__linux__)    // mocks
// -----------------------------------------------------------------------------
//
// A drop that cannot delete, or not rename: the tenant is gone all the same, and at the next start the files are
//
static int renameFails(const char* from, const char* to)
{
  if (strstr(to, "/.dropped-") != NULL)
  {
    errno = EACCES;
    return -1;
  }
  return __real_rename(from, to);
}

static void dropThatFails(void* arg)
{
  Tenant* tP = tenantGetOrCreate("office");

  COR_CHECK_INT(entityPut(tP, "{'id':'urn:E:1','type':'Room'}"), DB_OK);
  unlinkMock = unlinkSeen;
  failing    = 1;
  COR_CHECK_INT(db.tenantDrop(tP), DB_OK);
  COR_CHECK(logHas("log-000000.cor' not deleted: Permission denied"));
  COR_CHECK(logHas("not deleted: Directory not empty"));
  COR_CHECK_INT(dirCount(dbDir, "office"), 0);

  // Used again, and dropped again: what the first drop left is deleted by the second
  COR_CHECK_INT(entityPut(tP, "{'id':'urn:E:2','type':'Room'}"), DB_OK);
  COR_CHECK_INT(db.tenantDrop(tP), DB_OK);
  COR_CHECK_INT(dirCount(dbDir, ".dropped-"), 0);

  COR_CHECK_INT(entityPut(tP, "{'id':'urn:E:3','type':'Room'}"), DB_OK);
  renameMock = renameFails;
  COR_CHECK_INT(db.tenantDrop(tP), DB_OK);
  COR_CHECK(logHas("renaming its directory"));
  COR_CHECK_INT(dirCount(dbDir, "office"), 0);

  renameMock = __real_rename;
  COR_CHECK_INT(entityPut(tP, "{'id':'urn:E:4','type':'Room'}"), DB_OK);
  failing = 1;
  COR_CHECK_INT(db.tenantDrop(tP), DB_OK);
  COR_CHECK_INT(dirCount(dbDir, ".dropped-"), 1);
}
#endif  // mocks


COR_TEST(aDropThatCannotDelete)
{
  dbDirNew();
  COR_CHECK_INT(dbRun(DbClose, dropThatFails, NULL), DbRanOk);
  COR_CHECK_INT(dirCount(dbDir, ".dropped-"), 1);
  COR_CHECK_INT(dbRun(DbCrash, officeNow, (void*) dbPath("is")), DbRanOk);
  char* is = fileRead(dbPath("is"), NULL);
  COR_CHECK_STR(is, "");
  free(is);
  COR_CHECK_INT(dirCount(dbDir, ".dropped-"), 0);

  mkdir(dbPath("db/.dropped-lab"), 0700);                // one that stays
  mkdir(dbPath("db/.dropped-lab/there"), 0700);
  COR_CHECK_INT(dbRun(DbCrash, NULL, NULL), DbRanOk);
  COR_CHECK(logHas("of a dropped tenant, not deleted"));
}



// -----------------------------------------------------------------------------
//
// The names: every one has its own directory, whatever is in it, and is found again
//
static const char* nameV[] = { "office", "a-b", "a_b", "a.b", ".hidden", "lost+found", "caf\303\251", "a%5fb", "x y" };

enum { Names = sizeof(nameV) / sizeof(nameV[0]) };

static void namesPut(void* arg)
{
  for (int ix = 0; ix < Names; ix++)
    COR_CHECK_INT(entityPut(tenantGetOrCreate(nameV[ix]), "{'id':'urn:E:%d','type':'Room'}", ix), DB_OK);
}

static void namesThere(void* arg)
{
  extern Tenant* tenantList;
  int            tenants = 0;

  for (Tenant* tP = tenantList; tP != NULL; tP = tP->next)
    ++tenants;
  COR_CHECK_INT(tenants, Names + 1);                     // all found at the start - and 'lab', reserved below

  for (int ix = 0; ix < Names; ix++)
  {
    char* is = dbDump(tenantGetOrCreate(nameV[ix]));
    if (!COR_CHECK((strstr(is, "urn:E:") != NULL) && (atoi(&strstr(is, "urn:E:")[6]) == ix)))
      printf("  tenant '%s'\n", nameV[ix]);
    free(is);
  }
}



// -----------------------------------------------------------------------------
//
// Reserved tenants: a directory apart from an ordinary tenant's
//
static void reservedPut(void* arg)
{
  COR_CHECK(tenantReserve("lab"));
  Tenant* tP = tenantGetOrCreate("lab");
  COR_CHECK_INT(entityPut(tP, "{'id':'urn:E:reserved','type':'Room'}"), DB_OK);
}

static void reservedThere(void* arg)
{
  COR_CHECK(tenantIsReserved("lab"));                    // its directory says so
  char* is = dbDump(tenantGetOrCreate("lab"));
  COR_CHECK(strstr(is, "urn:E:reserved") != NULL);
  free(is);
}

static void ordinaryThere(void* arg)
{
  COR_CHECK(tenantIsReserved("lab") == false);           // an ordinary tenant's data wins
  char* is = dbDump(tenantGetOrCreate("lab"));
  COR_CHECK(strstr(is, "urn:E:ordinary") != NULL);
  free(is);
}

static void ordinaryPut(void* arg)
{
  COR_CHECK_INT(entityPut(tenantGetOrCreate("lab"), "{'id':'urn:E:ordinary','type':'Room'}"), DB_OK);
}

COR_TEST(theNamesOfTenants)
{
  dbDirNew();
  COR_CHECK_INT(dbRun(DbClose, reservedPut, NULL), DbRanOk);
  COR_CHECK_INT(dirCount(dbDir, "_r-lab"), 1);
  COR_CHECK_INT(dirCount(dbDir, "lab"), 0);
  COR_CHECK_INT(dbRun(DbCrash, reservedThere, NULL), DbRanOk);

  COR_CHECK_INT(dbRun(DbClose, namesPut, NULL), DbRanOk);
  mkdir(dbPath("db/lost+found"), 0700);                  // not one of ours: the tenant of that name has another
  mkdir(dbPath("db/bad%%zz"), 0700);
  COR_CHECK_INT(dbRun(DbCrash, namesThere, NULL), DbRanOk);
  COR_CHECK(logHas("lost+found' is not a tenant directory"));
  COR_CHECK(logHas("bad%zz' is not a tenant directory"));
}

COR_TEST(reservedOrNot)
{
  // An ordinary tenant's directory, and the name reserved by an option
  dbDirNew();
  COR_CHECK_INT(dbRun(DbClose, ordinaryPut, NULL), DbRanOk);
  COR_CHECK(tenantReserve("lab"));
  COR_CHECK_INT(dbRun(DbClose, ordinaryThere, NULL), DbRanOk);
  COR_CHECK(logHas("'lab' is not reserved"));

  // Both directories
  dirCopy(dbPath("db/lab"), dbPath("db/_r-lab"));
  tenantUnreserve("lab");
  COR_CHECK_INT(dbRun(DbClose, ordinaryThere, NULL), DbRanOk);
  COR_CHECK(logHas("_r-lab' left alone - 'lab' is an ordinary tenant's too"));
  COR_CHECK_INT(dirCount(dbDir, "_r-lab"), 1);

  // More of them than can be reserved
  for (int ix = 0; ix < TENANT_RESERVED_MAX; ix++)
    COR_CHECK(tenantReserve(dbPath("n%d", ix) + strlen(testDir) + 1));
  dirCopy(dbPath("db/lab"), dbPath("db/_r-other"));
  COR_CHECK_INT(dbRun(DbClose, NULL, NULL), DbRanOk);
  COR_CHECK(logHas("the tenant 'other' could not be reserved - left alone"));
}



#if defined(__linux__)    // mocks
// -----------------------------------------------------------------------------
//
// A snapshot being written while its tenant is dropped, or released
//
static bool release = false;

static ssize_t writeHeld(int fd, const void* buf, size_t n)
{
  char link[64];
  char path[600] = "";

  snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
  ssize_t len = readlink(link, path, sizeof(path) - 1);
  path[(len > 0) ? len : 0] = 0;

  if ((strstr(path, "/office/snap-") != NULL) && (__atomic_exchange_n(&held, true, __ATOMIC_ACQ_REL) == false))
  {
    while (__atomic_load_n(&letGo, __ATOMIC_ACQUIRE) == false)
      msSleep(1);
  }

  return __real_write(fd, buf, n);
}

static void* letItGo(void* arg)
{
  msSleep(60);
  __atomic_store_n(&letGo, true, __ATOMIC_RELEASE);
  return NULL;
}

static void whileASnapshot(void* path)
{
  Tenant*   tP  = tenantGetOrCreate("office");
  int       len = 300 * 1024;
  char*     big = malloc(len + 1);
  pthread_t tid;

  memset(big, 'x', len);
  big[len]  = 0;
  writeMock = writeHeld;
  for (int ix = 0; (ix < 40) && (__atomic_load_n(&held, __ATOMIC_ACQUIRE) == false); ix++)
  {
    COR_CHECK_INT(entityPut(tP, "{'id':'urn:big:%d','type':'T','p':{'type':'Property','value':'%s'}}", ix, big), DB_OK);
    msSleep(3);
  }
  free(big);
  for (int ms = 0; (ms < 5000) && (__atomic_load_n(&held, __ATOMIC_ACQUIRE) == false); ms++)
    msSleep(1);
  COR_CHECK(held);
  COR_CHECK_INT(entityPut(tP, "{'id':'urn:last','type':'T'}"), DB_OK);
  if (release)
    officeNow(path);
  else
    fileWrite(path, "", 0);

  pthread_create(&tid, NULL, letItGo, NULL);
  if (release)
    COR_CHECK_INT(db.tenantRelease(tP), DB_OK);
  else
  {
    COR_CHECK_INT(db.tenantDrop(tP), DB_OK);
    COR_CHECK_INT(dirCount(dbDir, "office"), 0);
    COR_CHECK_INT(db.tenantRelease(tP), DB_OK);
  }
  pthread_join(tid, NULL);
  msSleep(50);
}


COR_TEST(whileASnapshotIsWritten)
{
  corDbSyncInterval  = 5;
  corDbSnapshotEvery = 1;

  for (int turn = 0; turn < 2; turn++)
  {
    release = (turn == 1);
    dbDirNew();
    COR_CHECK_INT(dbRun(DbCrash, whileASnapshot, (void*) dbPath("was")), DbRanOk);
    COR_CHECK_INT(dbRun(DbCrash, officeNow, (void*) dbPath("is")), DbRanOk);
    COR_CHECK(dumpsEqual(dbPath("is"), dbPath("was")));
  }
}
#endif  // __linux__


// -----------------------------------------------------------------------------
//
// While serving: a tenant that cannot be opened just then - no file descriptor, no memory - is a request that fails. The broker
// goes on, and so does the tenant once it can
//
static __thread int failNumber = 0;                      // the call about a 'late' tenant that fails - of the request's thread
static __thread int calls      = 0;

static bool failsLate(const char* path)
{
  return (failNumber != 0) && (strstr(path, "/late") != NULL) && (++calls == failNumber);
}

static DIR* opendirLate(const char* path)
{
  if (failsLate(path) == false)
    return __real_opendir(path);
  errno = EMFILE;
  return NULL;
}

static int openLate(const char* path, int flags, int mode)
{
  if (failsLate(path) == false)
    return __real_open(path, flags, mode);
  errno = EMFILE;
  return -1;
}

static void lateLife(void* argP)
{
  int refusals = 0;

  (void) argP;
  opendirMock = opendirLate;
  openMock    = openLate;

  COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:E:0','type':'Room'}"), DB_OK);
  for (int number = 1; number <= 8; number++)
  {
    char name[20];

    snprintf(name, sizeof(name), "late%d", number);
    calls      = 0;
    failNumber = number;
    request();
    Tenant* tP = tenantGetOrCreate(name);
    failNumber = 0;

    if (tP == NULL)
    {
      ++refusals;
      request();
      tP = tenantGetOrCreate(name);                      // the next request
    }
    if (COR_CHECK(tP != NULL))
      COR_CHECK_INT(entityPut(tP, "{'id':'urn:E:%d','type':'Room'}", number), DB_OK);
  }
  COR_CHECK(refusals >= 2);
  COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:E:2','type':'Room'}"), DB_OK);
  dbDumpTo((void*) dbPath("was"));
}

COR_TEST(aTenantOpenedWhileServing)
{
  dbDirNew();
  COR_CHECK_INT(dbRun(DbCrash, lateLife, NULL), DbRanOk);
  opendirMock = __real_opendir;
  openMock    = __real_open;
  COR_CHECK_INT(dbRun(DbCrash, dbDumpTo, (void*) dbPath("is")), DbRanOk);
  COR_CHECK(dumpsEqual(dbPath("is"), dbPath("was")));
}
#endif  // mocks
