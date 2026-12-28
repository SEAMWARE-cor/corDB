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

static void officeFill(void* arg)
{
  Tenant* tP = tenantGetOrCreate("office");

  for (int ix = 0; ix < 40; ix++)
    randomWrite(tP);
}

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



// -----------------------------------------------------------------------------
//
// --dbCompress: a finished segment waits for the compressor while its tenant is dropped, and used again. The new tenant's log
// has the old one's name, and is not finished
//
static bool held    = false;                             // the compressor is in a sync
static bool letGo   = false;

static const char* heldFile;                             // the end of its path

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

  heldFile      = "/_/log-000000.cor.ztmp";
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

COR_TEST(droppedBeforeItIsCompressed)
{
  dbDirNew();
  corDbCompress      = true;
  corDbSyncInterval  = 10;
  corDbSnapshotEvery = 65536;
  COR_CHECK_INT(dbRun(DbCrash, droppedWhileItWaits, (void*) dbPath("was")), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, officeNow, (void*) dbPath("is")), DbRanOk);
  COR_CHECK(dumpsEqual(dbPath("is"), dbPath("was")));
}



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
  heldFile      = "/_/log-000000.cor";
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

COR_TEST(droppedBeforeItsSync)
{
  dbDirNew();
  corDbSync = "request";
  COR_CHECK_INT(dbRun(DbCrash, writtenThenDropped, NULL), DbRanOk);
}
#endif  // __linux__
