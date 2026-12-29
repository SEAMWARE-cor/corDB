//
// FILE            corDbDiskTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// A disk that fails, and a machine that loses its power. What was acknowledged is there after a new start - whatever failed -
// and what was not does not keep the store from starting.
//
#if defined(__linux__)    // all of it is mocks
#include <errno.h>                                       // EIO
#include <fcntl.h>                                       // O_CREAT
#include <pthread.h>                                     // pthread_mutex_t
#include <stdio.h>                                       // snprintf
#include <stdlib.h>                                      // free
#include <string.h>                                      // memcmp
#include <sys/mman.h>                                    // mmap
#include <sys/stat.h>                                    // fstat
#include <unistd.h>                                      // readlink

#include "corNgsild/ldEntityMerge.h"                     // LdMergeReport
#include "corRest/CorRestState.h"                        // corRest
#include "corTree/corTreeBuilder.h"                      // corTreeArray
#include "corTree/corTreeLookup.h"                       // corTreeLookup

#include "corDB/corDbGlobals.h"                          // corDbSync
#include "corDB/corDbHistory.h"                          // corDbHistoryOn

#include "mocks.h"                                       // fdatasyncMock
#include "testDb.h"                                      // dbRun



// -----------------------------------------------------------------------------
//
// The disk - what of the files would be there after a power cut
//
// A file: its pages as the last sync that reported success left them. A sync that fails marks its pages clean without
// writing them (Linux): a later one that succeeds does not bring them back - unless they were written to again.
// A directory: its names. They are changed by creating, renaming and deleting files, in order, and on the disk by a sync of the
// directory; without one, the first few of the changes since the last may be.
//
enum { PAGE = 4096, FILES = 400, CHANGES = 2000 };

typedef struct DiskFile
{
  ino_t      ino;
  char*      disk;                                       // what a power cut leaves
  char*      seen;                                       // what the last sync, good or not, saw
  long long  size;
  long long  from;                                       // the files are appended to: before this, nothing changes any more
} DiskFile;

typedef struct DiskName
{
  char       path[200];
  ino_t      ino;                                        // 0: no such name
} DiskName;

static int              failOneIn = 0;                   // one call in so many fails (0: none), see fails()
static bool             diskOn = false;
static pthread_mutex_t  diskMutex = PTHREAD_RECURSIVE_MUTEX_INITIALIZER_NP;
static DiskFile         fileV[FILES];
static int              files = 0;
static DiskName         nameV[FILES];                    // on the disk
static int              names = 0;
static DiskName         changeV[CHANGES];                // since: not known to be
static int              changes = 0;

static DiskFile* diskFile(ino_t ino)
{
  for (int ix = 0; ix < files; ix++)
  {
    if (fileV[ix].ino == ino)
      return &fileV[ix];
  }

  if (files == FILES)
  {
    printf("  more than %d files\n", FILES);
    _exit(3);
  }

  memset(&fileV[files], 0, sizeof(fileV[0]));
  fileV[files].ino = ino;
  return &fileV[files++];
}

#if defined(__linux__)    // mocks
static void diskGrow(DiskFile* fP, long long size)
{
  if (size > fP->size)
  {
    fP->disk = __real_realloc(fP->disk, size);
    fP->seen = __real_realloc(fP->seen, size);
    memset(&fP->disk[fP->size], 0, size - fP->size);
    memset(&fP->seen[fP->size], 0, size - fP->size);
  }

  fP->size = size;                                       // cut: what comes back is zeros
}

static void diskSync(int fd, bool ok)
{
  struct stat st;

  __real_fstat(fd, &st);

  DiskFile* fP  = diskFile(st.st_ino);

  if (st.st_size == 0)
  {
    fP->size = 0;
    fP->from = 0;
    return;
  }

  char* cur = __real_mmap(NULL, st.st_size, PROT_READ, MAP_SHARED, fd, 0);

  if (cur == MAP_FAILED)                                 // open for writing only
  {
    char path[64];

    snprintf(path, sizeof(path), "/proc/self/fd/%d", fd);
    int rfd = __real_open(path, O_RDONLY, 0);
    cur = __real_mmap(NULL, st.st_size, PROT_READ, MAP_SHARED, rfd, 0);
    close(rfd);
  }

  diskGrow(fP, st.st_size);
  //
  // From some pages before the last that had changed: of a record being copied, the end may be there before its beginning
  //
  long long last = fP->from;
  long long at   = (last > 64 * PAGE) ? last - 64 * PAGE : 0;
  int       same = 0;

  for (; (at < st.st_size) && ((at <= last) || (same < 64)); at += PAGE)
  {
    long long n = (st.st_size - at < PAGE) ? st.st_size - at : PAGE;

    if (memcmp(&cur[at], &fP->seen[at], n) != 0)
    {
      memcpy(&fP->seen[at], &cur[at], n);
      if (ok)
        memcpy(&fP->disk[at], &fP->seen[at], n);
      fP->from = at;
      same     = 0;
    }
    else
      ++same;
  }
  munmap(cur, st.st_size);
}

static void diskChange(const char* path, ino_t ino)
{
  if (changes == CHANGES)
  {
    printf("  more than %d changes of names\n", CHANGES);
    _exit(3);
  }

  snprintf(changeV[changes].path, sizeof(changeV[0].path), "%s", path);
  changeV[changes++].ino = ino;
}
#endif  // mocks


static void diskChangeApply(DiskName* cP)
{
  int ix = 0;

  while ((ix < names) && (strcmp(nameV[ix].path, cP->path) != 0))
    ++ix;

  if ((ix == names) && (names < FILES))
    ++names;
  nameV[ix] = *cP;
}

#if defined(__linux__)    // mocks
static void diskDirSync(int fd)
{
  char link[64];
  char dir[200];
  int  kept = 0;

  snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
  ssize_t n = readlink(link, dir, sizeof(dir) - 1);
  dir[n] = 0;

  for (int ix = 0; ix < changes; ix++)
  {
    const char* slash = strrchr(changeV[ix].path, '/');

    if (((slash - changeV[ix].path) == n) && (strncmp(changeV[ix].path, dir, n) == 0))
      diskChangeApply(&changeV[ix]);
    else
      changeV[kept++] = changeV[ix];
  }
  changes = kept;
}
#endif  // mocks


//
// diskPowerCut - the files as they are on the disk, in 'to' - with some, at random, of what was not synced yet
//
static void diskPowerCut(const char* to)
{
  pthread_mutex_lock(&diskMutex);                        // for good: nothing reaches the disk any more
  diskOn    = false;
  failOneIn = 0;

  int some = rnd(changes + 1);

  for (int ix = 0; ix < some; ix++)
    diskChangeApply(&changeV[ix]);

  mkdir(to, 0755);

  for (int pass = 0; pass < 2; pass++)                   // the directories first
  {
    for (int ix = 0; ix < names; ix++)
    {
      char path[400];
      bool isDir = (strchr(&nameV[ix].path[strlen(dbDir) + 1], '/') == NULL) && (strstr(nameV[ix].path, "_storageFormat") == NULL);

      snprintf(path, sizeof(path), "%s%s", to, &nameV[ix].path[strlen(dbDir)]);
      if ((nameV[ix].ino == 0) || (isDir != (pass == 0)))
        continue;

      if (isDir)
        mkdir(path, 0755);
      else
      {
        DiskFile* fP = diskFile(nameV[ix].ino);
        fileWrite(path, fP->disk, fP->size);
      }
    }
  }
}



// -----------------------------------------------------------------------------
//
// The failures - one call in 'failOneIn' fails, while failuresLeft lasts
//
static int  failuresLeft = 0;
static bool failSyncs    = true;
static int  slowOneIn    = 0;

#if defined(__linux__)    // mocks
static bool fails(void)
{
  if ((failOneIn == 0) || (failuresLeft <= 0) || (rnd(failOneIn) != 0))
    return false;

  --failuresLeft;
  return true;
}

static bool inDb(const char* path)
{
  return strncmp(path, dbDir, strlen(dbDir)) == 0;
}

//
// slow - a disk takes its time, and not always the same: what runs beside it gets further, or not
//
static void slow(void)
{
  if (slowOneIn != 0)
  {
    pthread_mutex_lock(&diskMutex);
    int ms = (rnd(slowOneIn) == 0) ? rnd(6) : 0;
    pthread_mutex_unlock(&diskMutex);

    if (ms > 0)
      msSleep(ms);
  }
}

static int fdatasyncDisk(int fd)
{
  slow();
  pthread_mutex_lock(&diskMutex);
  bool bad = failSyncs && fails();
  if (diskOn)
    diskSync(fd, bad == false);
  pthread_mutex_unlock(&diskMutex);

  errno = EIO;
  return bad ? -1 : 0;
}

static int fsyncDisk(int fd)
{
  struct stat st;

  slow();
  pthread_mutex_lock(&diskMutex);
  bool bad = failSyncs && fails();
  __real_fstat(fd, &st);

  if (diskOn && S_ISDIR(st.st_mode))
  {
    if (bad == false)
      diskDirSync(fd);
  }
  else if (diskOn)
    diskSync(fd, bad == false);
  pthread_mutex_unlock(&diskMutex);

  errno = EIO;
  return bad ? -1 : 0;
}

static int openDisk(const char* path, int flags, int mode)
{
  struct stat st;

  slow();
  pthread_mutex_lock(&diskMutex);

  bool isNew = inDb(path) && ((flags & O_CREAT) != 0) && (__real_stat(path, &st) != 0);

  if (isNew && fails())
  {
    pthread_mutex_unlock(&diskMutex);
    errno = ENOSPC;
    return -1;
  }

  int fd = __real_open(path, flags, mode);

  if (diskOn && isNew && (fd >= 0))
  {
    __real_fstat(fd, &st);
    for (int ix = 0; ix < files; ix++)
    {
      if (fileV[ix].ino == st.st_ino)                    // a deleted file's number, used again
      {
        fileV[ix].ino = 1;
        break;
      }
    }
    diskChange(path, st.st_ino);
  }

  pthread_mutex_unlock(&diskMutex);
  return fd;
}

static int mkdirDisk(const char* path, mode_t mode)
{
  pthread_mutex_lock(&diskMutex);
  int r = __real_mkdir(path, mode);
  if (diskOn && (r == 0) && inDb(path))
    diskChange(path, 2);
  pthread_mutex_unlock(&diskMutex);

  return r;
}

static int renameDisk(const char* from, const char* to)
{
  struct stat st;

  slow();

  pthread_mutex_lock(&diskMutex);
  if (fails())
  {
    pthread_mutex_unlock(&diskMutex);
    errno = EIO;
    return -1;
  }

  __real_stat(from, &st);
  int r = __real_rename(from, to);
  if (diskOn && (r == 0) && inDb(from))
  {
    diskChange(from, 0);
    diskChange(to, st.st_ino);
  }
  pthread_mutex_unlock(&diskMutex);

  return r;
}

static int unlinkDisk(const char* path)
{
  slow();
  pthread_mutex_lock(&diskMutex);
  int r = __real_unlink(path);
  if (diskOn && (r == 0) && inDb(path))
    diskChange(path, 0);
  pthread_mutex_unlock(&diskMutex);

  return r;
}

static int fallocateDisk(int fd, off_t from, off_t len)
{
  slow();
  pthread_mutex_lock(&diskMutex);
  bool bad = fails();
  pthread_mutex_unlock(&diskMutex);

  return bad ? ENOSPC : __real_posix_fallocate(fd, from, len);
}

static ssize_t writeDisk(int fd, const void* buf, size_t n)
{
  char path[64];
  char is[300];

  snprintf(path, sizeof(path), "/proc/self/fd/%d", fd);
  ssize_t len = readlink(path, is, sizeof(is) - 1);
  is[(len > 0) ? len : 0] = 0;

  if (inDb(is) == false)                                 // the log of the broker, not the store's files
    return __real_write(fd, buf, n);

  pthread_mutex_lock(&diskMutex);
  bool bad   = fails();
  bool less  = (n > 10) && (failOneIn != 0) && (rnd(3) == 0);
  bool again = (failOneIn != 0) && (rnd(5) == 0);
  pthread_mutex_unlock(&diskMutex);

  if (bad || again)
  {
    errno = bad ? ENOSPC : EINTR;
    return -1;
  }

  return __real_write(fd, buf, less ? 1 + n / 2 : n);
}

static int ftruncateDisk(int fd, off_t len)
{
  slow();
  pthread_mutex_lock(&diskMutex);
  bool bad = fails();
  pthread_mutex_unlock(&diskMutex);

  errno = EIO;
  return bad ? -1 : __real_ftruncate(fd, len);
}

static void* mmapDisk(void* p, size_t len, int prot, int flags, int fd, off_t off)
{
  if (fd >= 0)
  {
    pthread_mutex_lock(&diskMutex);
    bool bad = fails();
    pthread_mutex_unlock(&diskMutex);

    if (bad)
    {
      errno = ENOMEM;
      return MAP_FAILED;
    }
  }

  return __real_mmap(p, len, prot, flags, fd, off);
}

static void diskMocks(void)
{
  fdatasyncMock       = fdatasyncDisk;
  fsyncMock           = fsyncDisk;
  openMock            = openDisk;
  mkdirMock           = mkdirDisk;
  renameMock          = renameDisk;
  unlinkMock          = unlinkDisk;
  posix_fallocateMock = fallocateDisk;
  writeMock           = writeDisk;
  ftruncateMock       = ftruncateDisk;
  mmapMock            = mmapDisk;
}

static void diskMocksOff(void)
{
  fdatasyncMock       = NULL;
  fsyncMock           = NULL;
  openMock            = NULL;
  mkdirMock           = NULL;
  renameMock          = NULL;
  unlinkMock          = NULL;
  posix_fallocateMock = NULL;
  writeMock           = NULL;
  ftruncateMock       = NULL;
  mmapMock            = NULL;
}
#endif  // mocks


// -----------------------------------------------------------------------------
//
// The model - for each id, the value its last acknowledged write left (0: no such entity), and those of the writes after it
//             that were answered with an error: the store may hold any of them
//
enum { IDS = 12, MAYBES = 400 };

typedef struct Model
{
  int  value[IDS];
  int  maybeV[IDS][MAYBES];
  int  maybes[IDS];
  int  acked;
  int  notKept;
  int  refused;
  int  seed;
} Model;

static Model* modelP;

static const char* idOf(int id)
{
  static char buf[IDS][20];

  snprintf(buf[id], sizeof(buf[id]), "urn:E:%d", id);
  return buf[id];
}

static void wrote(int id, int value, int r)
{
  if (r != DB_OK)
  {
    ++modelP->refused;
    return;                                              // nothing was changed
  }

  if (corRest.out.lateStatus == 0)
  {
    ++modelP->acked;
    modelP->value[id]  = value;
    modelP->maybes[id] = 0;
  }
  else
  {
    ++modelP->notKept;
    if (modelP->maybes[id] < MAYBES)
      modelP->maybeV[id][modelP->maybes[id]++] = value;
  }
}

static void modelWrite(int value)
{
  int           id     = rnd(IDS);
  int           other  = rnd(IDS);
  LdMergeReport report = { NULL };
  CorNode*      oldP   = NULL;

  request();

  switch (rnd(6))
  {
  case 0:
    wrote(id, 0, db.entityDelete(&tenant0, idOf(id)));
    break;

  case 1:
    wrote(id, value, db.entityReplace(&tenant0, idOf(id), entity("{'id':'%s','type':'Room','n':{'type':'Property','value':%d}}", idOf(id), value), &oldP));
    break;

  case 2:
    wrote(id, value, db.entityAttrsSet(&tenant0, idOf(id), entity("{'n':{'type':'Property','value':%d}}", value), true, corRest.requestStartTime, &report));
    break;

  case 3:
  {
    int      rV[2]  = { DB_OK, DB_OK };
    CorNode* arrayP = corTreeArray(corRest.kallocP, NULL);

    corTreeChildAdd(arrayP, entity("{'id':'%s','type':'Room','n':{'type':'Property','value':%d}}", idOf(id), value));
    if (other != id)
      corTreeChildAdd(arrayP, entity("{'id':'%s','type':'Floor','n':{'type':'Property','value':%d}}", idOf(other), value));

    int r = db.entityBulkUpdate(&tenant0, arrayP, rV);
    wrote(id, value, (r == DB_OK) ? rV[0] : r);
    if (other != id)
      wrote(other, value, (r == DB_OK) ? rV[1] : r);
    break;
  }

  default:
    wrote(id, value, db.entityCreate(&tenant0, idOf(id), entity("{'id':'%s','type':'Room','n':{'type':'Property','value':%d},'pad':{'type':'Property','value':'%0*d'}}",
                                                               idOf(id), value, 1 + (int) rnd(3000), 7)));
  }
}

static int valueOf(int id)
{
  CorNode* entityP = NULL;

  request();
  if (db.entityRetrieve(&tenant0, idOf(id), &entityP) != DB_OK)
    return 0;

  CorNode* nP = corTreeLookup(entityP, "n");
  CorNode* iP = (nP != NULL) ? corTreeLookup(nP, "@none") : NULL;

  return (iP != NULL) ? (int) corTreeLookup(iP, "value")->value.i : -1;
}

static void modelCheck(void* unused)
{
  for (int id = 0; id < IDS; id++)
  {
    int  is = valueOf(id);
    bool ok = (is == modelP->value[id]);

    for (int ix = 0; ix < modelP->maybes[id]; ix++)
      ok = ok || (is == modelP->maybeV[id][ix]);

    if (ok == false)
      printf("  seed %d: %s is %d, and the last write acknowledged left %d (%d after it were not)\n", modelP->seed, idOf(id), is, modelP->value[id], modelP->maybes[id]);
    COR_CHECK(ok);
  }
}

#if defined(__linux__)    // mocks
static void modelNew(int seed)
{
  modelP       = __real_mmap(NULL, sizeof(Model), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
  modelP->seed = seed;
}
#endif  // mocks


// -----------------------------------------------------------------------------
//
// failingLife - writes, with the failures on for the middle third of them; then the power goes
//
static void failingLife(void* arg)
{
  int n = *(int*) arg;

  for (int ix = 1; ix <= n; ix++)
  {
    if (ix == n / 3)
      failOneIn = 2 + rnd(20);
    if (ix == 2 * n / 3)
    {
      failOneIn = 0;

      for (int ms = 0; (ms < 5000) && db.paused(NULL, 0, NULL); ms += 10)
        msSleep(10);                                     // until it has repaired itself
      COR_CHECK(db.paused(NULL, 0, NULL) == false);
    }

    modelWrite(ix);
    if (rnd(8) == 0)
      msSleep(rnd(8));
  }

  if (diskOn)
    diskPowerCut(dbPath("cut"));
}

static void oneDisk(int seed, bool power, const char* sync, int fail)
{
  int n = (testStep() > 10) ? 120 : 300;

  logNew();
  rndSeed(seed + 1);
  modelNew(seed);
  corDbSync          = (char*) sync;
  corDbSnapshotEvery = (seed % 3 == 0) ? 64 : 0;         // 0: one after the other
  corDbCompress      = (seed % 4 == 1);
  failuresLeft       = fail;
  diskOn             = power;
  slowOneIn          = seed % 5;                         // 0: never
  diskMocks();
  COR_CHECK_INT(dbRun(DbCrash, failingLife, &n), DbRanOk);
  diskMocksOff();

  if (power)
    dirCopy(dbPath("cut"), dbDir);
  if (COR_CHECK_INT(dbRun(DbClose, modelCheck, NULL), DbRanOk) == false)
  {
    char* log = fileRead(dbPath("corDB.log"), NULL);

    printf("  seed %d - the broker's log:\n%s\n", seed, log);
    free(log);
  }
  COR_CHECK_INT(dbRun(DbClose, modelCheck, NULL), DbRanOk);
  COR_CHECK(modelP->acked > n / 10);

  if (getenv("COR_DB_TEST_KEEP") != NULL)
    printf("  seed %d: %d writes acknowledged, %d not kept, %d refused\n", seed, modelP->acked, modelP->notKept, modelP->refused);
}

static void crashSeed(int ix)      { oneDisk(ix, false, "interval", 0); }
static int  seedFrom = 0;

static int seedOf(int ix)                                // COR_DB_TEST_SEED=<n>: others than the usual ones
{
  const char* more = getenv("COR_DB_TEST_SEED");

  return ix + seedFrom + ((more != NULL) ? 24 * atoi(more) : 0);
}

static void failSeed(int ix)       { oneDisk(seedOf(ix), false, "interval", 1 + ix + seedFrom); }
static void powerSeed(int ix)      { oneDisk(ix, true,  "request",  0); }
static void powerFailSeed(int ix)  { oneDisk(seedOf(ix), true,  "request",  1 + ix + seedFrom); }

#if defined(__linux__)    // mocks
//
// The disk of these tests is one: a page written after one behind it is on it too, once synced. (A copy of a record under way,
// as a sync comes by, may have its end there and not yet its beginning)
//
COR_TEST(theDiskItself)
{
  dbDirNew();

  char      path[300];
  char      page[PAGE];
  long long len = 0;

  snprintf(path, sizeof(path), "%s/file", dbDir);
  diskOn = true;
  int fd = openDisk(path, O_RDWR | O_CREAT, 0600);

  memset(page, 'x', sizeof(page));
  COR_CHECK_INT(__real_ftruncate(fd, 200 * PAGE), 0);
  for (int ix = 11; ix >= 10; ix--)
  {
    COR_CHECK_INT(pwrite(fd, page, PAGE, ix * PAGE), PAGE);
    COR_CHECK_INT(fdatasyncDisk(fd), 0);
  }

  struct stat st;
  COR_CHECK_INT(fstat(fd, &st), 0);
  DiskFile* fP = diskFile(st.st_ino);
  len = fP->size;
  COR_CHECK_INT(len, 200 * PAGE);
  COR_CHECK(memcmp(&fP->disk[11 * PAGE], page, PAGE) == 0);
  COR_CHECK(memcmp(&fP->disk[10 * PAGE], page, PAGE) == 0);
  close(fd);
}
#endif  // mocks


COR_TEST(crash)                    { dbDirNew(); dbParallel(testStep() > 10 ? 3 : 16, crashSeed); }
COR_TEST(failuresAndACrash)        { dbDirNew(); seedFrom = 0; dbParallel(testStep() > 10 ? 2 : 8, failSeed); }
COR_TEST(failuresAndACrash2)       { dbDirNew(); seedFrom = 8; dbParallel(testStep() > 10 ? 2 : 8, failSeed); }
COR_TEST(failuresAndACrash3)       { dbDirNew(); seedFrom = 16; dbParallel(testStep() > 10 ? 2 : 8, failSeed); }
COR_TEST(powerCut)                 { dbDirNew(); dbParallel(testStep() > 10 ? 3 : 16, powerSeed); }
COR_TEST(failuresAndAPowerCut)     { dbDirNew(); seedFrom = 0; dbParallel(testStep() > 10 ? 2 : 8, powerFailSeed); }
COR_TEST(failuresAndAPowerCut2)    { dbDirNew(); seedFrom = 8; dbParallel(testStep() > 10 ? 2 : 8, powerFailSeed); }
COR_TEST(failuresAndAPowerCut3)    { dbDirNew(); seedFrom = 16; dbParallel(testStep() > 10 ? 2 : 8, powerFailSeed); }
#endif  // __linux__
