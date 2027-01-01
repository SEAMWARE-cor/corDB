//
// FILE            corDbPersist.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// Persistence - doc/persistence.md § 2, § 5, § 5a, § 6.
//
//   <--dbDir>/<tenant>/snap-000041.cor   the store as of a sequence number: every entity, subscription
//                                       and registration, as PUT records - recovery is one replay loop
//   <--dbDir>/<tenant>/log-000041.cor    every write after that snapshot
//
// A snapshot is taken under the tenant's write lock, at a segment switch: the records up to it go to
// log-N, the snapshot is snap-N+1, the writes after it go to log-N+1. Written as .tmp, synced,
// renamed: a snapshot is complete or not there. Only then are snap-N and log-N deleted.
//
// A tenant's directory is its name with every byte outside [A-Za-z0-9-] written %XX - a tenant name is
// whatever the NGSILD-Tenant header said, '/' and '..' included - and the default tenant's is '_',
// which no escaped name can be. A reserved tenant's (coraine's tenantReserve - corCep's rules) is
// TENANT_RESERVED_DB_MARK, "_r-", before its escaped name: apart from every ordinary tenant's, as '_' is.
//
#define _GNU_SOURCE                                    // pthread_setname_np
#include <dlfcn.h>                                     // dlopen, dlsym
#include <errno.h>                                     // errno
#include <fcntl.h>                                     // open, O_*
#include <pthread.h>                                   // pthread_*
#include <stdarg.h>                                    // va_list
#include <stdbool.h>                                   // bool
#include <stdint.h>                                    // uint64_t
#include <stdio.h>                                     // snprintf
#include <stdlib.h>                                    // free
#include <string.h>                                    // strcmp, strerror, strlen
#include <dirent.h>                                    // opendir, readdir
#include <sys/file.h>                                  // flock
#include <sys/mman.h>                                  // mmap, munmap
#include <sys/statvfs.h>                              // fstatvfs
#include <sys/stat.h>                                  // mkdir
#include <time.h>                                      // clock_gettime
#include <unistd.h>                                    // write, fdatasync, close

#include "corLog/corLog.h"                             // COR_E, COR_I, COR_W
#include "corArgs/corArgsInit.h"                       // corArgInfoV
#include "corAlloc/CorAlloc.h"                      // CorAlloc
#include "corAlloc/corAllocBufferInit.h"               // corAllocBufferInit
#include "corAlloc/corAllocBufferReset.h"              // corAllocBufferReset
#include "corBase/corMemory.h"                         // corMalloc, corCalloc, corRealloc
#include "corBase/corCrc32c.h"                         // corCrc32c
#include "corBase/corCoLoop.h"                         // corCoBlocking
#include "corTree/CorNode.h"                           // CorNode
#include "corTree/corTreeNodeCopy.h"                   // corTreeNodeCopy
#include "corTree/corTreeBuilder.h"                    // corTreeChildRemove, corTreeChildAdd
#include "corTree/corTreeLookup.h"                     // corTreeLookup
#include "corRest/CorRestState.h"                      // corRestP

#include "db/Tenant.h"                                 // Tenant, tenantGetOrCreate, tenantReserve, tenantIsReserved



// -----------------------------------------------------------------------------
//
// CORDB_RESERVED_TENANTS - the broker has reserved tenants (coraine's Tenant.h: TENANT_RESERVED_DB_MARK, a
// Tenant's 'reserved'). Built against a coraine from before them, corDB keeps every tenant in the directory
// of its name, as it always did.
//
#ifdef TENANT_RESERVED_DB_MARK
#define CORDB_RESERVED_TENANTS  1
#else
#define CORDB_RESERVED_TENANTS  0
#endif

#include "corDB/corDbIndex.h"                         // corDbEntityId
#include "corDB/corDbGlobals.h"                        // corDbDir, corDbSync, corDbSyncInterval
#include "corDB/corDbLog.h"                            // corDbLogEncode
#include "corDB/corDbHistory.h"                        // corDbHistoryEntity, corDbHistoryInstanceAdd
#include "corDB/corDbReplay.h"                         // corDbReplay
#include "corDB/corDbStore.h"                          // CorDbStore
#include "corDB/corDbPersist.h"                        // Own interface



// -----------------------------------------------------------------------------
//
// SyncMode - --dbSync
//
typedef enum SyncMode
{
  SyncInterval,                                        // the flusher syncs every --dbSyncInterval ms
  SyncRequest,                                         // ... and a write waits for its record's sync
  SyncNone                                             // written, never synced
} SyncMode;



// -----------------------------------------------------------------------------
//
// The flusher's state. 'flushMutex' guards the list head, 'kicked' and 'stopping', 'walkers' and
// 'reapList'. The flusher and the snapshotter walk the list WITHOUT the mutex: a node is added at the
// head only, and a node taken out (corDbPersistRelease) goes to 'reapList', freed when no walk is under
// way - a walk that took the head before the node was taken out may be standing on it, and goes on from
// its 'next', which is left as it was. A walk that starts later cannot reach it.
//
static SyncMode         syncMode     = SyncInterval;
static CorDbPersist*    persistList  = NULL;
static int              walkers      = 0;              // walks of persistList under way
static CorDbPersist*    reapList     = NULL;           // out of persistList, freed when 'walkers' is 0
static pthread_mutex_t  flushMutex   = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t   kickCond;                     // the flusher waits on it: the interval, or a kick
static pthread_cond_t   syncedCond   = PTHREAD_COND_INITIALIZER;   // --dbSync request waits on it
static bool             kicked       = false;
static bool             stopping     = false;
static bool             flusherUp    = false;
static pthread_t        flusherTid;
static pthread_cond_t   snapCond     = PTHREAD_COND_INITIALIZER;   // the snapshotter waits on it
static bool             snapKicked   = false;
static pthread_t        snapTid;



// -----------------------------------------------------------------------------
//
// What this thread appended under the write lock it holds - for corDbPersistSyncWait, called by the
// lock's release. Set and read with no yield between: a coroutine cannot yield holding a pthread lock.
//
static __thread CorDbPersist* pendingP      = NULL;
static __thread uint64_t      pendingSeq    = 0;
static __thread bool          pendingFailed = false;   // a record of it could not be put in a log



// -----------------------------------------------------------------------------
//
// nowNs - the record's system time
//
static uint64_t nowNs(void)
{
  struct timespec ts;

  clock_gettime(CLOCK_REALTIME, &ts);
  return (uint64_t) ts.tv_sec * 1000000000ULL + (uint64_t) ts.tv_nsec;
}



// -----------------------------------------------------------------------------
//
// monoMs - CLOCK_MONOTONIC in ms, for the repair's schedule
//
static int64_t monoMs(void)
{
  struct timespec ts;

  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (int64_t) ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}



// -----------------------------------------------------------------------------
//
// The pause - broker-wide, as the disk the logs are on usually is
//
// The first log of any tenant that cannot take a record, be synced or be allocated ahead pauses the
// broker (pauseSet). While paused, a write to a store with a log is refused before it touches anything
// (corDbStoreWriteRefused) - the store in memory never gets ahead of the disk by more than the writes
// that were under way. The snapshotter repairs (repair): a tenant whose log failed is written anew from
// memory (a snapshot - it holds every write the failed log left out), every log is allocated ahead
// again, and the pause ends. A failure while a repair runs is a new pause ('pauseGen'): that repair does
// not end it.
//
// A history is not in a snapshot: a tenant whose history log failed has its history written anew from
// memory instead (histRewrite), as segments of their own that replace every older one.
//
static bool             paused        = false;         // atomic
static uint64_t         pauseGen      = 0;             // atomic - one more at every failure
static uint64_t         pausedAtNs    = 0;             // pauseMutex
static char             pauseReason[200];             // pauseMutex
static pthread_mutex_t  pauseMutex    = PTHREAD_MUTEX_INITIALIZER;
static int              repairDelayMs = 1000;          // the next try after a failed one: doubled up to 16 s (flushMutex)
static int64_t          repairAtMs    = 0;             // monoMs of the next try (flushMutex)



// -----------------------------------------------------------------------------
//
// tenantText - "the default tenant" or "tenant 'name'", for the pause's reason
//
static __thread char tenantTextBuf[96];

static const char* tenantText(CorDbPersist* pP)
{
  if (pP->tenant[0] == 0)
    return "the default tenant";

  snprintf(tenantTextBuf, sizeof(tenantTextBuf), "tenant '%s'", pP->tenant);
  return tenantTextBuf;
}



// -----------------------------------------------------------------------------
//
// pauseSet - a log failed: the broker pauses (said once), and the repair starts over
//
static void pauseSet(const char* fmt, ...)
{
  char    why[sizeof(pauseReason)];
  va_list ap;

  va_start(ap, fmt);
  vsnprintf(why, sizeof(why), fmt, ap);
  va_end(ap);

  __atomic_add_fetch(&pauseGen, 1, __ATOMIC_ACQ_REL);

  pthread_mutex_lock(&pauseMutex);

  bool first = (__atomic_load_n(&paused, __ATOMIC_ACQUIRE) == false);

  if (first)
  {
    snprintf(pauseReason, sizeof(pauseReason), "%s", why);
    pausedAtNs = nowNs();
    __atomic_store_n(&paused, true, __ATOMIC_RELEASE);
  }

  pthread_mutex_unlock(&pauseMutex);

  if (first)
    COR_E("corDB: PAUSED - %s: every write is refused (503) until the logs can be written again - the broker tries every few seconds", why);
}



// -----------------------------------------------------------------------------
//
// failedFrom - record 'seq' and every one after it may not be on the disk (failedFromSeq, failedFromHistSeq)
//
// The first of the failures counts until the repair: a load stops at the first record it cannot trust.
//
static void failedFrom(uint64_t* fromP, uint64_t seq)
{
  uint64_t from = __atomic_load_n(fromP, __ATOMIC_ACQUIRE);

  while ((from == 0) || (seq < from))
  {
    if (__atomic_compare_exchange_n(fromP, &from, seq, false, __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE))
      return;
  }
}



// -----------------------------------------------------------------------------
//
// corDbPersistPaused -
//
bool corDbPersistPaused(char* reason, int reasonLen, uint64_t* sinceNsP)
{
  if (__atomic_load_n(&paused, __ATOMIC_ACQUIRE) == false)
    return false;

  if ((reason != NULL) || (sinceNsP != NULL))
  {
    pthread_mutex_lock(&pauseMutex);
    if (reason != NULL)
      snprintf(reason, reasonLen, "%s", pauseReason);
    if (sinceNsP != NULL)
      *sinceNsP = pausedAtNs;
    pthread_mutex_unlock(&pauseMutex);
  }

  return true;
}



// -----------------------------------------------------------------------------
//
// corDbPersistPausedWait - wait until the pause is 'wanted' (true: engaged, false: cleared), 'ms' at most; false if it times out
//
// For the disk-failure tests. The pause engages on the flusher's failed sync and clears on the
// snapshotter's repair, both on their own threads; a test thread that polls for that edge wakes on its
// own timer and so competes for the CPU with the very threads it waits on - three brokers' worth at a
// time under dbParallel, on a loaded CI runner the engage was seen to take a minute. This hands the CPU
// over instead: it kicks a flush round (its failed sync is the engage) and then blocks on 'syncedCond',
// which every flush round and every repair broadcasts, so it wakes only once such a thread has run.
//
bool corDbPersistPausedWait(bool wanted, int ms)
{
  struct timespec until;

  clock_gettime(CLOCK_REALTIME, &until);
  until.tv_sec  += ms / 1000;
  until.tv_nsec += (long) (ms % 1000) * 1000000L;
  if (until.tv_nsec >= 1000000000L)
  {
    until.tv_sec  += 1;
    until.tv_nsec -= 1000000000L;
  }

  pthread_mutex_lock(&flushMutex);

  kicked = true;                                        // a flush round now - its failed sync is the engage
  pthread_cond_signal(&kickCond);

  while (__atomic_load_n(&paused, __ATOMIC_ACQUIRE) != wanted)
  {
    if (pthread_cond_timedwait(&syncedCond, &flushMutex, &until) == ETIMEDOUT)
      break;
  }

  bool ok = (__atomic_load_n(&paused, __ATOMIC_ACQUIRE) == wanted);
  pthread_mutex_unlock(&flushMutex);

  return ok;
}



// -----------------------------------------------------------------------------
//
// walkBegin / walkNext / walkEnd - a walk of persistList without flushMutex (see 'reapList' above)
//
// walkBegin and walkEnd are called holding flushMutex. walkEnd hands back the nodes that can be freed
// now - the caller frees them (reapFree) after it has let the mutex go.
//
static CorDbPersist* walkBegin(void)
{
  ++walkers;
  return persistList;
}

static CorDbPersist* walkNext(CorDbPersist* pP)
{
  return (CorDbPersist*) __atomic_load_n(&pP->next, __ATOMIC_ACQUIRE);
}

static CorDbPersist* walkEnd(void)
{
  CorDbPersist* deadP = NULL;

  if ((--walkers == 0) && (reapList != NULL))
  {
    deadP    = reapList;
    reapList = NULL;
  }

  return deadP;
}



// -----------------------------------------------------------------------------
//
// persistFree - a node's memory; its segments are closed already
//
static void persistFree(CorDbPersist* pP)
{
  free(pP->histBuf.buf);
  free(pP->buf.buf);
  pthread_mutex_destroy(&pP->mutex);
  pthread_mutex_destroy(&pP->ioMutex);
  free(pP);
}

static void reapFree(CorDbPersist* deadP)
{
  while (deadP != NULL)
  {
    CorDbPersist* nextP = deadP->reapNext;

    persistFree(deadP);
    deadP = nextP;
  }
}



// -----------------------------------------------------------------------------
//
// passedBy - dropped or released: no flush, no snapshot
//
static bool passedBy(CorDbPersist* pP)
{
  return (__atomic_load_n(&pP->dropped, __ATOMIC_ACQUIRE) == true) || (__atomic_load_n(&pP->closed, __ATOMIC_ACQUIRE) == true);
}



// -----------------------------------------------------------------------------
//
// DROPPED - what the directory of a tenant being dropped is called, before its name; no tenant's own begins with a '.'
//
#define DROPPED  ".dropped-"



// -----------------------------------------------------------------------------
//
// tenantDir - the tenant's directory name, escaped (see the top of the file); a reserved tenant's after "_r-"
//
static void tenantDir(const char* name, bool reserved, char* out, int outSize)
{
  if (name[0] == 0)
  {
    snprintf(out, outSize, "_");
    return;
  }

  static const char hex[] = "0123456789ABCDEF";
  int               o     = 0;

#if CORDB_RESERVED_TENANTS
  if (reserved == true)
  {
    o = snprintf(out, outSize, "%s", TENANT_RESERVED_DB_MARK);
    if (o >= outSize)
      o = outSize - 1;
  }
#else
  (void) reserved;
#endif

  for (const unsigned char* p = (const unsigned char*) name; *p != 0 && o < outSize - 4; p++)
  {
    if (((*p >= 'a') && (*p <= 'z')) || ((*p >= 'A') && (*p <= 'Z')) || ((*p >= '0') && (*p <= '9')) || (*p == '-'))
      out[o++] = (char) *p;
    else
    {
      out[o++] = '%';
      out[o++] = hex[*p >> 4];
      out[o++] = hex[*p & 0xF];
    }
  }

  out[o] = 0;
}



// -----------------------------------------------------------------------------
//
// writeAll - n bytes to fd, through short writes and EINTR
//
static bool writeAll(int fd, const char* buf, int n)
{
  while (n > 0)
  {
    ssize_t w = write(fd, buf, n);

    if (w < 0)
    {
      if (errno == EINTR)
        continue;
      return false;
    }

    buf += w;
    n   -= (int) w;
  }

  return true;
}



// -----------------------------------------------------------------------------
//
// syncDir - a directory's names on the disk: a file made, renamed or deleted in it is so after a power cut only then
//
// False: they may not be (said why). A file system that cannot sync a directory (EINVAL) has no more to give.
//
static bool syncDir(const char* dir)
{
  int  fd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  bool ok = (fd >= 0) && ((fsync(fd) == 0) || (errno == EINVAL));

  if (ok == false)
    COR_E("corDB: syncing the directory '%s': %s", dir, strerror(errno));

  if (fd >= 0)
    close(fd);

  return ok;
}



// -----------------------------------------------------------------------------
//
// filePath - <dir>/<kind>-<n>.<suffix>
//
static void filePath(CorDbPersist* pP, const char* kind, unsigned int n, const char* suffix, char* out, int outSize)
{
  snprintf(out, outSize, "%s/%s-%06u.%s", pP->dir, kind, n, suffix);
}



// -----------------------------------------------------------------------------
//
// zstd - --dbCompress: the snapshots and the finished segments, compressed
//
// libzstd is loaded when it is needed - --dbCompress, or a compressed file to read at a start - and
// never linked: a corDB without the option carries no dependency for it. The five functions are
// declared here (zstd's stable API), so no header is needed to build either.
//
// A compressed file is a sequence of zstd frames, one per 64 MiB of what it holds (a snapshot's: per 4 MiB): a 1 GiB segment is
// compressed and decompressed without ever being one buffer. It replaces the file it compresses with
// a rename - a compressed file is always whole, never torn - and keeps its name: the first four bytes
// (zstd's magic) tell it from a log or a snapshot, whose first byte is 'c'.
//
typedef size_t             (*ZstdCompressFunc)(void* dst, size_t dstCap, const void* src, size_t srcLen, int level);
typedef size_t             (*ZstdDecompressFunc)(void* dst, size_t dstCap, const void* src, size_t srcLen);
typedef size_t             (*ZstdBoundFunc)(size_t srcLen);
typedef unsigned long long (*ZstdContentSizeFunc)(const void* src, size_t srcLen);
typedef size_t             (*ZstdFrameSizeFunc)(const void* src, size_t srcLen);
typedef unsigned           (*ZstdIsErrorFunc)(size_t code);

static struct
{
  pthread_mutex_t      mutex;
  bool                 tried;
  bool                 ok;
  ZstdCompressFunc     compress;
  ZstdDecompressFunc   decompress;
  ZstdBoundFunc        bound;
  ZstdContentSizeFunc  contentSize;
  ZstdFrameSizeFunc    frameSize;
  ZstdIsErrorFunc      isError;
} zstd = { PTHREAD_MUTEX_INITIALIZER, false, false, NULL, NULL, NULL, NULL, NULL, NULL };

#define ZSTD_FRAME      (64 * 1024 * 1024)            // what one frame holds, at most
#define ZSTD_LEVEL      3                             // zstd's default: ~400 MB/s a core to compress

static bool zstdLoad(void)
{
  pthread_mutex_lock(&zstd.mutex);

  if (zstd.tried == false)
  {
    void* libP = dlopen("libzstd.so.1", RTLD_NOW | RTLD_LOCAL);

    zstd.tried = true;

    if (libP == NULL)
      COR_E("corDB: libzstd.so.1 cannot be loaded (%s)", dlerror());
    else
    {
      zstd.compress    = (ZstdCompressFunc)    dlsym(libP, "ZSTD_compress");
      zstd.decompress  = (ZstdDecompressFunc)  dlsym(libP, "ZSTD_decompress");
      zstd.bound       = (ZstdBoundFunc)       dlsym(libP, "ZSTD_compressBound");
      zstd.contentSize = (ZstdContentSizeFunc) dlsym(libP, "ZSTD_getFrameContentSize");
      zstd.frameSize   = (ZstdFrameSizeFunc)   dlsym(libP, "ZSTD_findFrameCompressedSize");
      zstd.isError     = (ZstdIsErrorFunc)     dlsym(libP, "ZSTD_isError");
      zstd.ok          = (zstd.compress != NULL) && (zstd.decompress != NULL) && (zstd.bound != NULL) &&
                         (zstd.contentSize != NULL) && (zstd.frameSize != NULL) && (zstd.isError != NULL);
      if (zstd.ok == false)
        COR_E("corDB: libzstd.so.1 lacks a function corDB needs");
    }
  }

  pthread_mutex_unlock(&zstd.mutex);
  return zstd.ok;
}

static bool zstdIs(const char* buf, long long len)
{
  return (len >= 4) && ((unsigned char) buf[0] == 0x28) && ((unsigned char) buf[1] == 0xB5) && ((unsigned char) buf[2] == 0x2F) && ((unsigned char) buf[3] == 0xFD);
}

//
// zstdWrite - 'len' bytes compressed into fd, as one frame; false: not written (said why)
//
static bool zstdWrite(int fd, const char* buf, size_t len, const char* path)
{
  size_t cap = zstd.bound(len);
  char*  out = (char*) corMalloc(cap);

  if (out == NULL)
  {
    COR_E("corDB: compressing '%s': out of memory", path);
    return false;
  }

  size_t n  = zstd.compress(out, cap, buf, len, ZSTD_LEVEL);
  bool   ok = (zstd.isError(n) == 0) && writeAll(fd, out, (int) n);

  if (ok == false)
    COR_E("corDB: compressing '%s': %s", path, zstd.isError(n) ? "zstd refused" : strerror(errno));

  free(out);
  return ok;
}

//
// zstdUnpack - a compressed file's bytes, decompressed (malloc'd, *lenP); NULL: not (said why)
//
static char* zstdUnpack(const char* buf, long long len, long long* lenP, const char* path)
{
  if (zstdLoad() == false)
  {
    COR_E("corDB: '%s' is compressed (zstd), and libzstd.so.1 is not there to read it", path);
    return NULL;
  }

  long long total = 0;

  for (long long off = 0; off < len; )
  {
    size_t             fsize = zstd.frameSize(&buf[off], (size_t) (len - off));
    unsigned long long csize = zstd.isError(fsize) ? (0ULL - 2) : zstd.contentSize(&buf[off], fsize);

    if (csize > 0x7FFFFFFF)                            // unknown, an error - or more than a buffer a frame is made of can hold
    {
      COR_E("corDB: '%s': a damaged zstd frame at byte %lld", path, off);
      return NULL;
    }

    total += (long long) csize;
    off   += (long long) fsize;
  }

  char* out = (char*) corMalloc((total > 0) ? (size_t) total : 1);

  if (out == NULL)
  {
    COR_E("corDB: decompressing '%s': out of memory", path);
    return NULL;
  }

  long long done = 0;

  for (long long off = 0; off < len; )
  {
    size_t fsize = zstd.frameSize(&buf[off], (size_t) (len - off));
    size_t n     = zstd.decompress(&out[done], (size_t) (total - done), &buf[off], fsize);

    if (zstd.isError(n))
    {
      COR_E("corDB: '%s': a damaged zstd frame at byte %lld", path, off);
      free(out);
      return NULL;
    }

    done += (long long) n;
    off  += (long long) fsize;
  }

  *lenP = done;
  return out;
}



// -----------------------------------------------------------------------------
//
// The segments - mapped, appended to by a copy
//
// A segment is mapped once, MAP_SHARED, over more address space than it will ever hold (it rolls at
// 1 GiB), and the file is allocated ahead of its records, SEG_STEP at a time. An append copies the
// record in, under the tenant's write lock: the page is the kernel's page cache, so a broker that dies
// after the copy has lost nothing - the kernel writes it out. The flusher's fdatasync (every
// --dbSyncInterval ms, or at once for a --dbSync request writer) is what survives the MACHINE dying.
// Before, records waited in a buffer of the process for the flusher's write(): a crash, kill -9 or
// an OOM kill lost up to --dbSyncInterval ms of acknowledged writes.
//
// posix_fallocate, not ftruncate: a page of a sparse file that the file system cannot back when it is
// first written kills the process (SIGBUS) - a full disk would. Allocated ahead, a full disk is an
// error at the allocation: the write is reported as not persistent, and the broker goes on.
//
// While open, the file is longer than its records and the rest is zeros; recovery reads a header of
// zeros as the end (loadFile). A finished segment is cut to its length.
//
#define SEG_ROLL      (1024ULL * 1024 * 1024)
#define SEG_HEADROOM  (256ULL * 1024 * 1024)           // address space past the roll, for the record that crosses it
#define SEG_STEP      (4ULL * 1024 * 1024)
#define SEG_RESERVE      (8ULL * 1024 * 1024)        // allocated ahead of the records by the flusher (segTopUp): at least,
#define SEG_RESERVE_MAX  (512ULL * 1024 * 1024)      // and at most



// -----------------------------------------------------------------------------
//
// segOpen - <kind>-<n>.cor opened (created if need be) and mapped, its records' length its size;
// 'need': the record it is opened for
//
static bool segOpen(CorDbPersist* pP, const char* kind, unsigned int n, CorDbSeg* sP, unsigned long long need)
{
  CorDbSeg    seg = { -1, NULL, 0, 0, 0, SEG_RESERVE, 0, n, "" };
  struct stat st;

  filePath(pP, kind, n, "cor", seg.path, sizeof(seg.path));

  seg.fd = open(seg.path, O_RDWR | O_CREAT | O_CLOEXEC, 0600);
  if (seg.fd < 0)
  {
    COR_E("corDB: log segment '%s': %s", seg.path, strerror(errno));
    return false;
  }

  if (fstat(seg.fd, &st) != 0)
  {
    COR_E("corDB: log segment '%s': %s", seg.path, strerror(errno));
    close(seg.fd);
    return false;
  }

  seg.len      = (unsigned long long) st.st_size;
  seg.toppedAt = seg.len;                              // the write rate is measured from here (segTopUp)
  seg.alloc    = seg.len;
  seg.mapLen = SEG_ROLL + SEG_HEADROOM;

  if (seg.len + need + SEG_STEP > seg.mapLen)
    seg.mapLen = seg.len + need + SEG_STEP;

  seg.map = (char*) mmap(NULL, seg.mapLen, PROT_READ | PROT_WRITE, MAP_SHARED, seg.fd, 0);
  if (seg.map == MAP_FAILED)
  {
    COR_E("corDB: mapping the log segment '%s': %s", seg.path, strerror(errno));
    close(seg.fd);
    return false;
  }

  if (seg.len == 0)
    pP->dirDirty = true;                               // its name goes to the disk with its first records (flushLocked)

  *sP = seg;
  return true;
}



// -----------------------------------------------------------------------------
//
// segFinish - unmapped, cut to its records, synced (unless --dbSync none) and closed
//
static bool segFinish(CorDbSeg* sP, bool sync)
{
  bool ok = true;

  if (sP->fd < 0)
    return true;

  if (sP->map != NULL)
    munmap(sP->map, sP->mapLen);

  if (ftruncate(sP->fd, (off_t) sP->len) != 0)
  {
    COR_E("corDB: cutting the log segment '%s' to its %llu bytes: %s", sP->path, sP->len, strerror(errno));
    ok = false;
  }

  if (sync && (fdatasync(sP->fd) != 0))
  {
    COR_E("corDB: fdatasync of the log segment '%s': %s - its last records may NOT be on the disk", sP->path, strerror(errno));
    ok = false;
  }

  close(sP->fd);
  sP->fd  = -1;
  sP->map = NULL;

  return ok;
}



// -----------------------------------------------------------------------------
//
// segRoll - the next segment takes over; the open one goes to 'retired', for the flusher. Under
// 'mutex'. False: no next segment, the open one goes on.
//
static bool segRoll(CorDbPersist* pP, CorDbSeg* sP, const char* kind, unsigned long long need)
{
  CorDbSeg next;

  if (pP->retiredN == (int) (sizeof(pP->retired) / sizeof(pP->retired[0])))
  {
    COR_E("corDB: '%s': %d segments wait for the flusher - '%s' goes on", pP->tenant, pP->retiredN, sP->path);
    return false;
  }

  if (segOpen(pP, kind, sP->n + 1, &next, need) == false)
  {
    COR_E("corDB: no next log segment - '%s' goes on", sP->path);
    return false;
  }

  next.reserve = sP->reserve;                          // the write rate is the same
  pP->retired[pP->retiredN++] = *sP;
  *sP = next;

  return true;
}



// -----------------------------------------------------------------------------
//
// segTopUp - the segment allocated ahead of its records - rolled first when that would cross the roll. The flusher's,
// every round, under ioMutex
//
// So a write's record goes into space that was allocated before the write: a full disk is found here,
// while what is left still holds the writes under way - not by a write that has changed the store
// already. A burst that outruns it (more than the reserve in one round) still grows it in segAppend.
//
// That a write outruns it is not only the full disk's problem: it then allocates under the tenant's write lock, and an
// allocation waits for the file system's journal, seconds on a disk that a snapshot keeps busy. A round is as long as its
// fdatasync, so the reserve follows what was written in the last one: four times that, SEG_RESERVE at least and
// SEG_RESERVE_MAX at most, and it goes down by an eighth per round. The allocation itself is made without 'mutex'.
//
static bool segTopUp(CorDbPersist* pP, CorDbSeg* sP, const char* kind)
{
  pthread_mutex_lock(&pP->mutex);

  if (sP->fd < 0)
  {
    pthread_mutex_unlock(&pP->mutex);
    return true;
  }

  unsigned long long rollAt  = corDbCompress ? (64ULL * 1024 * 1024) : SEG_ROLL;
  unsigned long long reserve = sP->reserve - sP->reserve / 8;
  unsigned long long round   = sP->len - sP->toppedAt;

  if (reserve < 4 * round)        reserve = 4 * round;
  if (reserve < SEG_RESERVE)      reserve = SEG_RESERVE;
  if (reserve > SEG_RESERVE_MAX)  reserve = SEG_RESERVE_MAX;

  if ((sP->len + SEG_RESERVE > rollAt) && (segRoll(pP, sP, kind, 0) == false))
  {
    pthread_mutex_unlock(&pP->mutex);
    return false;
  }

  sP->reserve  = reserve;
  sP->toppedAt = sP->len;

  unsigned long long len   = sP->len;
  unsigned long long want  = len + reserve;
  unsigned long long alloc = sP->alloc;
  int                fd    = sP->fd;                  // open as long as ioMutex is held, rolled or not

  if (want > sP->mapLen)
    want = sP->mapLen;

  pthread_mutex_unlock(&pP->mutex);

  if (alloc + reserve / 4 >= want)                     // not every round: three quarters of it left
    return true;

  //
  // A reserve is space nobody else can use, the next snapshot included: an eighth of what is free at most
  //
  struct statvfs vfs;

  if ((reserve > SEG_RESERVE) && (fstatvfs(fd, &vfs) == 0))
  {
    unsigned long long most = (unsigned long long) vfs.f_bavail * vfs.f_frsize / 8;

    if (most < SEG_RESERVE)
      most = SEG_RESERVE;

    if (want > len + most)
      want = len + most;

    if (alloc >= want)
      return true;
  }

  int e = posix_fallocate(fd, (off_t) alloc, (off_t) (want - alloc));

  if ((e != 0) && (reserve > SEG_RESERVE))             // no room for the whole reserve: the smallest one will do
  {
    want = len + SEG_RESERVE;
    e    = (alloc >= want) ? 0 : posix_fallocate(fd, (off_t) alloc, (off_t) (want - alloc));
  }

  if (e != 0)
  {
    COR_E("corDB: allocating log segment '%s' ahead, to %llu bytes: %s", sP->path, want, strerror(e));
    return false;
  }

  pthread_mutex_lock(&pP->mutex);
  if ((sP->fd == fd) && (sP->alloc < want))
    sP->alloc = want;
  pthread_mutex_unlock(&pP->mutex);

  return true;
}



// -----------------------------------------------------------------------------
//
// segAppend - one record copied into the open segment, which rolls at 1 GiB. Under 'mutex'.
//
static bool segAppend(CorDbPersist* pP, CorDbSeg* sP, const char* kind, const char* rec, int n)
{
  //
  // --dbCompress rolls at 64 MiB: a segment is compressed once finished, and a history - never dropped
  // by a snapshot - is mostly finished segments then, not one open GiB
  //
  unsigned long long rollAt = corDbCompress ? (64ULL * 1024 * 1024) : SEG_ROLL;

  if ((sP->len >= rollAt) || (sP->len + (unsigned long long) n > sP->mapLen))
    segRoll(pP, sP, kind, (unsigned long long) n);

  if (sP->len + (unsigned long long) n > sP->mapLen)
  {
    COR_E("corDB: a record of %d bytes does not fit in '%s'", n, sP->path);
    return false;
  }

  if (sP->len + (unsigned long long) n > sP->alloc)
  {
    unsigned long long want = sP->len + (unsigned long long) n + SEG_STEP;

    if (want > sP->mapLen)
      want = sP->mapLen;

    int e = posix_fallocate(sP->fd, (off_t) sP->alloc, (off_t) (want - sP->alloc));

    if (e != 0)
    {
      COR_E("corDB: allocating log segment '%s' to %llu bytes: %s", sP->path, want, strerror(e));
      return false;
    }

    sP->alloc = want;
  }

  memcpy(&sP->map[sP->len], rec, n);
  sP->len += (unsigned long long) n;

  return true;
}



// -----------------------------------------------------------------------------
//
// The segments to compress - finished ones (synced, cut to their records, closed), queued by the
// flusher and at a start, compressed by the snapshot thread after its snapshots. One thread for the
// compression and for the snapshots that drop old segments: a segment is never compressed while a
// snapshot deletes it, nor renamed back into being after it was deleted.
//
typedef struct CompressItem
{
  char  path[600];
  char  dir[512];
} CompressItem;

static pthread_mutex_t  compressMutex = PTHREAD_MUTEX_INITIALIZER;
static CompressItem*    compressV     = NULL;
static int              compressN     = 0;
static int              compressSize  = 0;
static bool             compressDue   = false;        // under flushMutex: the snapshot thread has segments waiting
static pthread_cond_t   compressedCond = PTHREAD_COND_INITIALIZER;
static char             compressingDir[512] = "";     // under compressMutex: the directory of the one being compressed

static void compressQueue(const char* path, const char* dir)
{
  pthread_mutex_lock(&compressMutex);

  if (compressN == compressSize)
  {
    int           size = (compressSize == 0) ? 16 : compressSize * 2;
    CompressItem* v    = (CompressItem*) corRealloc(compressV, size * sizeof(CompressItem));

    if (v == NULL)
    {
      pthread_mutex_unlock(&compressMutex);
      return;                                        // stays uncompressed: a start queues it again
    }

    compressV    = v;
    compressSize = size;
  }

  snprintf(compressV[compressN].path, sizeof(compressV[compressN].path), "%s", path);
  snprintf(compressV[compressN].dir,  sizeof(compressV[compressN].dir),  "%s", dir);
  ++compressN;

  pthread_mutex_unlock(&compressMutex);

  pthread_mutex_lock(&flushMutex);
  compressDue = true;
  pthread_mutex_unlock(&flushMutex);
}

//
// fileCompressed - is it? Yes, too, if it cannot be read: the log then goes on in a new segment, and that is never wrong
//
static bool fileCompressed(const char* path)
{
  char head[4];
  int  fd = open(path, O_RDONLY | O_CLOEXEC);

  if (fd < 0)
    return (errno != ENOENT);

  ssize_t n = read(fd, head, 4);

  close(fd);
  return (n < 0) || ((n == 4) && zstdIs(head, 4));
}

//
// compressFile - a finished segment compressed in place: <path>.ztmp written and synced, renamed over it
//
static void compressFile(const char* path, const char* dir)
{
  int fd = open(path, O_RDONLY | O_CLOEXEC);

  if (fd < 0)
    return;                                          // gone - a snapshot dropped it

  struct stat st;
  char        head[4];

  if ((fstat(fd, &st) != 0) || (st.st_size == 0) || (read(fd, head, 4) != 4) || zstdIs(head, 4) || (lseek(fd, 0, SEEK_SET) != 0))
  {
    close(fd);
    return;                                          // empty, or compressed already
  }

  char  tmp[700];
  char* buf = (char*) corMalloc(ZSTD_FRAME);

  snprintf(tmp, sizeof(tmp), "%s.ztmp", path);

  int  ofd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
  bool ok  = (buf != NULL) && (ofd >= 0);

  while (ok)
  {
    ssize_t got = 0;

    while (got < ZSTD_FRAME)
    {
      ssize_t n = read(fd, &buf[got], ZSTD_FRAME - got);

      if ((n < 0) && (errno == EINTR))
        continue;
      if (n < 0)
        ok = false;
      if (n <= 0)
        break;
      got += n;
    }

    if ((ok == false) || (got == 0))
      break;

    ok = zstdWrite(ofd, buf, (size_t) got, path);
  }

  ok = ok && (fdatasync(ofd) == 0);

  struct stat zst;
  bool        statOk = ok && (fstat(ofd, &zst) == 0);

  if (ofd >= 0)
    close(ofd);
  close(fd);
  free(buf);

  if (ok && (rename(tmp, path) == 0))
  {
    syncDir(dir);
    if (statOk)
      COR_I("corDB: '%s' compressed: %lld -> %lld bytes", path, (long long) st.st_size, (long long) zst.st_size);
  }
  else
  {
    unlink(tmp);
    COR_E("corDB: compressing '%s' failed - it stays as it is", path);
  }
}

//
// compressForget - a directory's segments no longer wait, and none is being compressed: its names can be used again
//
static void compressForget(const char* dir)
{
  int kept = 0;

  pthread_mutex_lock(&compressMutex);

  for (int ix = 0; ix < compressN; ix++)
  {
    if (strcmp(compressV[ix].dir, dir) == 0)
      continue;
    if (kept != ix)
      compressV[kept] = compressV[ix];
    ++kept;
  }
  compressN = kept;

  while (strcmp(compressingDir, dir) == 0)
    pthread_cond_wait(&compressedCond, &compressMutex);

  pthread_mutex_unlock(&compressMutex);
}

static void compressDrain(void)
{
  for (;;)
  {
    CompressItem item;

    pthread_mutex_lock(&compressMutex);
    if (compressingDir[0] != 0)
    {
      compressingDir[0] = 0;
      pthread_cond_broadcast(&compressedCond);
    }
    if (compressN == 0)
    {
      pthread_mutex_unlock(&compressMutex);
      return;
    }
    item = compressV[--compressN];
    strcpy(compressingDir, item.dir);
    pthread_mutex_unlock(&compressMutex);

    compressFile(item.path, item.dir);
  }
}



// -----------------------------------------------------------------------------
//
// flushLocked - the retired segments finished, the open ones synced; under 'ioMutex'
//
// The records are in the segments already (segAppend): what a flush adds is the sync. 'mutex' only to
// read how far the logs go - the fds stay valid without it: only this function and a snapshot (both
// under ioMutex) close a segment.
//
static void flushLocked(CorDbPersist* pP)
{
  CorDbSeg retired[sizeof(pP->retired) / sizeof(pP->retired[0])];

  pthread_mutex_lock(&pP->mutex);

  uint64_t           last     = pP->seq;
  uint64_t           histLast = pP->histSeq;
  int                logFd    = pP->log.fd;
  int                histFd   = pP->hist.fd;
  unsigned long long appended = pP->appended;
  int                retiredN = pP->retiredN;
  bool               dirDirty = pP->dirDirty;

  pP->dirDirty = false;
  memcpy(retired, pP->retired, retiredN * sizeof(CorDbSeg));
  pP->retiredN = 0;
  pthread_mutex_unlock(&pP->mutex);

  bool sync   = (syncMode != SyncNone);
  bool ok     = true;
  bool histOk = true;

  //
  // A new segment's name: records in a file the directory does not have are not there after a power cut. False: of the
  // log or of the history - as for a retired segment below
  //
  if (sync && dirDirty && (syncDir(pP->dir) == false))
  {
    pthread_mutex_lock(&pP->mutex);
    pP->dirDirty = true;
    pthread_mutex_unlock(&pP->mutex);
    ok = false;
  }

  //
  // The retired segments first - they hold the older records - then the history, then the log: a
  // write's history and its current state reach the disk in the same round, before syncedSeq says the
  // write is there, so --dbSync request covers both
  //
  for (int i = 0; i < retiredN; i++)
  {
    bool finished = segFinish(&retired[i], sync);

    if (finished && corDbCompress)
      compressQueue(retired[i].path, pP->dir);       // compressed by the snapshot thread

    ok = finished && ok;
  }

  bool retiredOk = ok;                                 // a retired segment is of the log or of the history

  if (sync && (histFd >= 0) && (fdatasync(histFd) != 0))
  {
    COR_E("corDB: fdatasync of the history log '%s': %s - what was appended may NOT be on the disk", pP->hist.path, strerror(errno));
    histOk = false;
  }

  if (ok && histOk)
    __atomic_store_n(&pP->syncedHistSeq, histLast, __ATOMIC_RELEASE);

  if (sync && (logFd >= 0) && (fdatasync(logFd) != 0))
  {
    COR_E("corDB: fdatasync of the log '%s': %s - what was appended may NOT be on the disk", pP->log.path, strerror(errno));
    ok = false;
  }

  pP->sinceSnapBytes  += appended - pP->flushedAppended;
  pP->flushedAppended  = appended;

  //
  // A snapshot is due after --dbSnapshotEvery MiB of log AND at least as much log as the last
  // snapshot was big. Every 64 MiB alone, a growing store was snapshotted whole, under its write
  // lock, again and again - 8 times in 10 s of creates, the work growing with the square of the
  // store. Tied to the snapshot's size, the snapshots cost in proportion to what is written.
  //
  unsigned long long every = (unsigned long long) corDbSnapshotEvery * 1024 * 1024;

  if ((pP->snapshotting == false) && (pP->sinceSnapBytes >= every) && (pP->sinceSnapBytes >= pP->lastSnapBytes))
    __atomic_store_n(&pP->snapshotDue, true, __ATOMIC_RELAXED);

  if (ok && histOk)
    __atomic_store_n(&pP->syncedSeq, last, __ATOMIC_RELEASE);
  else
  {
    __atomic_store_n(&pP->failed, true, __ATOMIC_RELEASE);

    //
    // What this round should have synced, from the first record not synced before it, may not be on
    // the disk - nor, for a load that stops at the first bad record, anything after it
    //
    if (ok == false)
      failedFrom(&pP->failedFromSeq, __atomic_load_n(&pP->syncedSeq, __ATOMIC_ACQUIRE) + 1);

    bool hist = ((histOk == false) || ((retiredOk == false) && (histFd >= 0)));

    if (hist)
      failedFrom(&pP->failedFromHistSeq, __atomic_load_n(&pP->syncedHistSeq, __ATOMIC_ACQUIRE) + 1);

    if (hist)
      __atomic_store_n(&pP->histFailed, true, __ATOMIC_RELEASE);

    pauseSet("a sync of the %s of %s failed", hist ? "history log" : "log", tenantText(pP));
  }

  //
  // The next round's records: allocated now, ahead of the writes
  //
  bool topped = segTopUp(pP, &pP->log, "log") && segTopUp(pP, &pP->hist, "hist");

  if (topped == false)
    pauseSet("the log of %s cannot be allocated ahead", tenantText(pP));
}



// -----------------------------------------------------------------------------
//
// flushOne - one tenant's buffer, written and synced
//
static void flushOne(CorDbPersist* pP)
{
  if (passedBy(pP))
    return;

  pthread_mutex_lock(&pP->ioMutex);
  flushLocked(pP);
  pthread_mutex_unlock(&pP->ioMutex);
}



// -----------------------------------------------------------------------------
//
// nameNumber - the n of "<kind>-<n>.<suffix>"; false if the name is not one
//
static bool nameNumber(const char* name, const char* kind, const char* suffix, unsigned int* nP)
{
  int kindLen = strlen(kind);

  if ((strncmp(name, kind, kindLen) != 0) || (name[kindLen] != '-'))
    return false;

  char*         endP;
  unsigned long n = strtoul(&name[kindLen + 1], &endP, 10);

  if ((endP == &name[kindLen + 1]) || (*endP != '.') || (strcmp(&endP[1], suffix) != 0))
    return false;

  *nP = (unsigned int) n;
  return true;
}



// -----------------------------------------------------------------------------
//
// dropBefore - the snapshots and log segments older than segment n deleted: n's snapshot holds them
//
static void dropBefore(CorDbPersist* pP, unsigned int n)
{
  DIR* dirP = opendir(pP->dir);

  if (dirP == NULL)
    return;

  struct dirent* entryP;

  while ((entryP = readdir(dirP)) != NULL)
  {
    unsigned int k;

    if ((nameNumber(entryP->d_name, "snap", "cor", &k) || nameNumber(entryP->d_name, "log", "cor", &k)) && (k < n))
    {
      char path[1024];

      snprintf(path, sizeof(path), "%s/%s", pP->dir, entryP->d_name);
      if (unlink(path) != 0)
        COR_W("corDB: deleting '%s': %s", path, strerror(errno));
    }
  }

  closedir(dirP);
}



// -----------------------------------------------------------------------------
//
// Chunks - an encoded snapshot, in buffers of about 64 MiB: no one buffer for the whole store, which
// past 2 GiB is more than a CorBinBuffer can hold
//
typedef struct Chunks
{
  CorBinBuffer*  v;
  int            n;
  int            size;
} Chunks;



// -----------------------------------------------------------------------------
//
// chunkCurrent - the buffer the next record goes into; a new one once the current is 64 MiB
//
static CorBinBuffer* chunkCurrent(Chunks* cP)
{
  if ((cP->n > 0) && (cP->v[cP->n - 1].len < 64 * 1024 * 1024))
    return &cP->v[cP->n - 1];

  if (cP->n == cP->size)
  {
    int           size = (cP->size == 0) ? 8 : cP->size * 2;
    CorBinBuffer* v    = (CorBinBuffer*) corRealloc(cP->v, size * sizeof(CorBinBuffer));

    if (v == NULL)
      return NULL;

    cP->v    = v;
    cP->size = size;
  }

  CorBinBuffer* bP = &cP->v[cP->n++];

  bP->buf  = NULL;
  bP->len  = 0;
  bP->size = 0;

  return bP;
}



// -----------------------------------------------------------------------------
//
// chunksFree -
//
static void chunksFree(Chunks* cP)
{
  for (int i = 0; i < cP->n; i++)
    free(cP->v[i].buf);

  free(cP->v);
}



// -----------------------------------------------------------------------------
//
// encodeArray - every member of a store array as a record of 'op'
//
static bool encodeArray(CorNode* arrayP, CorDbLogOp op, Chunks* cP, uint64_t seq, uint64_t t)
{
  for (CorNode* nodeP = arrayP->value.head; nodeP != NULL; nodeP = nodeP->next)
  {
    CorBinBuffer* bP = chunkCurrent(cP);

    if ((bP == NULL) || (corDbLogEncode(bP, op, seq, t, nodeP) == false))
      return false;
  }

  return true;
}



// -----------------------------------------------------------------------------
//
// encodeDocs - every document of every collection as a CorDbLogDocPut record: { id, collection, doc }
//
static bool encodeDocs(CorNode* docsP, Chunks* cP, uint64_t seq, uint64_t t)
{
  for (CorNode* collP = (docsP != NULL) ? docsP->value.head : NULL; collP != NULL; collP = collP->next)
  {
    for (CorNode* dP = collP->value.head; dP != NULL; dP = dP->next)
    {
      CorNode* idP = corTreeLookup(dP, "id");

      if ((idP == NULL) || (idP->type != CorString))
        continue;

      CorNode  rec  = { 0 };
      CorNode  id   = { 0 };
      CorNode  coll = { 0 };
      CorNode  doc  = *dP;                            // shallow: the store's node is never relinked

      rec.type  = CorObject;
      id.type   = CorString;  id.name   = (char*) "id";          id.value.s   = idP->value.s;
      coll.type = CorString;  coll.name = (char*) "collection";  coll.value.s = collP->name;
      doc.name  = (char*) "doc";
      doc.next  = NULL;

      rec.value.head = &id;
      id.next        = &coll;
      coll.next      = &doc;
      rec.value.tail = &doc;

      CorBinBuffer* bP = chunkCurrent(cP);

      if ((bP == NULL) || (corDbLogEncode(bP, CorDbLogDocPut, seq, t, &rec) == false))
        return false;
    }
  }

  return true;
}



// -----------------------------------------------------------------------------
//
// SNAPSHOT_* - the read lock is held for SLICE_US at a time; the file is written and synced a PIECE at a time, a piece
// every PIECE_US at most (200 MB/s)
//
enum { SNAPSHOT_SLICE_US = 100, SNAPSHOT_PIECE = 4 * 1024 * 1024, SNAPSHOT_PIECE_US = 20 * 1000 };



// -----------------------------------------------------------------------------
//
// usSince - microseconds since 't0'
//
static long usSince(const struct timespec* t0P)
{
  struct timespec now;

  clock_gettime(CLOCK_MONOTONIC, &now);
  return (now.tv_sec - t0P->tv_sec) * 1000000 + (now.tv_nsec - t0P->tv_nsec) / 1000;
}



// -----------------------------------------------------------------------------
//
// snapAside - is the snapshot to leave the disk and the lock to the writers? Not at a stop, nor with the writes paused (a
// repair): nobody writes then, and both are waited for
//
static bool snapAside(void)
{
  return (__atomic_load_n(&stopping, __ATOMIC_ACQUIRE) == false) && (__atomic_load_n(&paused, __ATOMIC_ACQUIRE) == false);
}



// -----------------------------------------------------------------------------
//
// snapWrite - what is encoded so far, written to the snapshot's file and synced; its buffers are used again
//
// The log is on the same disk. A snapshot written at once and synced at its end - 1.4 GiB - kept the disk busy for
// seconds, and a write to the log that needs the file system's journal waits for as long, under the tenant's lock: every
// writer stood still for up to 1.5 s. So a piece at a time, and between two pieces the disk is the log's: for as long as
// the piece took, and no more than 200 MB/s on a disk that takes them faster than it can go on doing.
//
static bool snapWrite(int fd, const char* path, Chunks* cP, bool compress, unsigned long long* bytesP)
{
  struct timespec t0;

  clock_gettime(CLOCK_MONOTONIC, &t0);

  for (int i = 0; i < cP->n; i++)
  {
    CorBinBuffer* bP = &cP->v[i];

    if ((compress ? zstdWrite(fd, bP->buf, (size_t) bP->len, path) : writeAll(fd, bP->buf, bP->len)) == false)
      return false;

    *bytesP += (unsigned long long) bP->len;
    bP->len  = 0;
  }

  if (fdatasync(fd) != 0)
    return false;

  if (snapAside())
  {
    long tookUs  = usSince(&t0);
    long pauseUs = SNAPSHOT_PIECE_US - tookUs;

    if (pauseUs < tookUs)   pauseUs = tookUs;
    if (pauseUs > 1000000)  pauseUs = 1000000;

    struct timespec pause = { pauseUs / 1000000, (pauseUs % 1000000) * 1000 };
    nanosleep(&pause, NULL);
  }

  return true;
}



// -----------------------------------------------------------------------------
//
// snapshot - the tenant's store as snap-N+1, the log continued in log-N+1, the older files deleted
//
// True: written - *seqP (if given) is the last record it holds; every one up to it is on the disk.
//
// Under the write lock only the start: what is buffered goes to log-N, the segment switches, the
// cursor is set on the first entity. Then the store is encoded in slices of SNAPSHOT_SLICE_US, each
// under the READ lock - readers run beside it, writers between the slices - and written as it goes (snapWrite).
//
// So the snapshot is not the store at one instant, and does not need to be: the records are effects
// (a whole entity put, an id deleted), and recovery replays log-N+1 - every write since the start -
// on top of it. A write that a slice saw is replayed to the same state; one it missed is replayed to
// its state; an entity deleted after a slice took it is deleted again. The creation order holds: a
// slice walks the list in its order, and an entity created during the snapshot is at its end in both.
//
// Held under the write lock, the whole store was encoded at once and every writer waited: p99 of a
// create 241 ms while a growing store was snapshotted.
//
// A snapshot that fails leaves snap-N and every log after it - recovery replays the longer way,
// nothing is lost.
//
static bool snapshot(CorDbPersist* pP, uint64_t* seqP)
{
  CorDbStore*     storeP = pP->storeP;
  Chunks          snap   = { NULL, 0, 0 };
  bool            ok     = false;
  unsigned int    n;
  struct timespec t0;
  struct timespec t1;

  uint64_t        seq    = 0;
  long            maxUs  = 0;                          // the longest any writer could have waited on it

  //
  // The start. ioMutex first - the flusher waits - then, under the tenant's write lock, only what
  // touches no disk but an open: the sequence, the cursor, and the log switched to a new segment, the
  // one this snapshot's log will be. The old segment is synced and cut after the lock (flushLocked):
  // a writer never waits for the disk here (syncing under the lock was a create's p99 of 123 ms).
  //
  // Lock order: ioMutex, then the tenant's lock, then 'mutex' - as everywhere: a writer takes the
  // tenant's lock and 'mutex', the flusher ioMutex and 'mutex'.
  //
  // The snapshot is CLAIMED under ioMutex, before the store is touched: a drop or a release marks the
  // node under ioMutex too and then waits for 'snapshotting' to go false - so either this sees the mark
  // and leaves the store alone, or the drop/release waits until this is done with it.
  //
  pthread_mutex_lock(&pP->ioMutex);

  if (passedBy(pP))
  {
    pthread_mutex_unlock(&pP->ioMutex);
    return false;
  }

  pP->snapshotting = true;

  clock_gettime(CLOCK_MONOTONIC, &t0);
  pthread_rwlock_wrlock(&storeP->lock);
  pthread_mutex_lock(&pP->mutex);

  ok                  = segRoll(pP, &pP->log, "log", 0);
  n                   = pP->log.n;
  seq                 = pP->seq;
  __atomic_store_n(&pP->snapshotDue, false, __ATOMIC_RELAXED);

  if (ok)
  {
    storeP->snapCursor  = storeP->entities->value.head;
    pP->snapshotting    = true;
    pP->sinceSnapBytes  = 0;                           // the new segment is what this snapshot's log will be
    pP->flushedAppended = pP->appended;                // and what went before it is not
  }

  pthread_mutex_unlock(&pP->mutex);
  pthread_rwlock_unlock(&storeP->lock);
  clock_gettime(CLOCK_MONOTONIC, &t1);
  maxUs = (t1.tv_sec - t0.tv_sec) * 1000000 + (t1.tv_nsec - t0.tv_nsec) / 1000;

  bool rolled = ok;

  if (ok)                                              // the new segment, before the old one's sync: that takes as long as the disk wants
    segTopUp(pP, &pP->log, "log");

  if (ok == false)
    COR_E("corDB: snapshot of '%s': no new log segment - no snapshot", pP->tenant);

  flushLocked(pP);                                     // the old segment synced and cut
  pthread_mutex_unlock(&pP->ioMutex);

  if (ok == false)                                     // the cursor goes: no slices to walk it
  {
    pthread_rwlock_wrlock(&storeP->lock);
    storeP->snapCursor = NULL;
    pthread_rwlock_unlock(&storeP->lock);
  }

  pthread_mutex_lock(&flushMutex);                     // its flush may have synced what a --dbSync request writer waits for
  pthread_cond_broadcast(&syncedCond);
  pthread_mutex_unlock(&flushMutex);

  //
  // The slices, under the read lock - the cursor is moved by writers in between (corDbIndex.c)
  //
  uint64_t           t        = nowNs();
  bool               done     = (ok == false);
  bool               compress = corDbCompress && zstdLoad();   // a piece is one zstd frame
  unsigned long long bytes    = 0;
  int                fileErr  = 0;                     // the file's errno: no snapshot, the log goes on
  int                fd       = -1;
  char               tmpPath[600];
  char               snapPath[600];

  filePath(pP, "snap", n, "tmp", tmpPath, sizeof(tmpPath));
  filePath(pP, "snap", n, "cor", snapPath, sizeof(snapPath));

  if (ok && ((fd = open(tmpPath, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600)) < 0))
    fileErr = (errno != 0) ? errno : EIO;

  while (done == false)
  {
    clock_gettime(CLOCK_MONOTONIC, &t0);
    pthread_rwlock_rdlock(&storeP->lock);

    CorNode* eP = storeP->snapCursor;

    for (int k = 1; (eP != NULL) && ok && (fileErr == 0); k++, eP = eP->next)
    {
      if (((k % 16) == 0) && (usSince(&t0) >= SNAPSHOT_SLICE_US))
        break;

      CorBinBuffer* bP = chunkCurrent(&snap);

      ok = (bP != NULL) && corDbLogEncode(bP, CorDbLogEntityPut, seq, t, eP);
    }

    storeP->snapCursor = eP;

    if ((eP == NULL) || (ok == false) || (fileErr != 0))
    {
      //
      // The last slice: the subscriptions and registrations, few, whole
      //
      if (ok && (fileErr == 0))
      {
        ok = encodeArray(corTreeLookup(storeP->tree, "subscriptions"), CorDbLogSubPut, &snap, seq, t) &&
             encodeArray(corTreeLookup(storeP->tree, "registrations"), CorDbLogRegPut, &snap, seq, t) &&
             encodeDocs(corTreeLookup(storeP->tree, "docs"), &snap, seq, t);
      }
      storeP->snapCursor = NULL;
      done               = true;
    }

    pthread_rwlock_unlock(&storeP->lock);
    clock_gettime(CLOCK_MONOTONIC, &t1);

    long us = (t1.tv_sec - t0.tv_sec) * 1000000 + (t1.tv_nsec - t0.tv_nsec) / 1000;
    if (us > maxUs)
      maxUs = us;

    if (ok && (fileErr == 0) && (snap.n > 0) && (done || (snap.n > 1) || (snapAside() && (snap.v[0].len >= SNAPSHOT_PIECE))))
    {
      if (snapWrite(fd, tmpPath, &snap, compress, &bytes) == false)
        fileErr = (errno != 0) ? errno : EIO;
    }

    //
    // The writers in between two slices. glibc's rwlock prefers readers: released and taken straight
    // back, the read lock went to this thread again before a woken writer ran. A fixed 50 us pause let
    // two or three batches in per slice of a millisecond - writers had 5 % of the lock while a snapshot
    // lasted, and a write that held it 3 us longer lost a third of its rate (coraine doc/performance.md,
    // "corDB's type index"). Now the snapshot waits until no writer waits, for three times as long as
    // its slice took at most: writers get three quarters of the lock or more, and the snapshot goes on
    // under a steady stream of them. With no writer waiting it goes on at once, as fast as before.
    //
    if ((done == false) && snapAside())
    {
      struct timespec pause = { 0, 10 * 1000 };
      struct timespec now;
      long            waitedUs = 0;

      do
      {
        nanosleep(&pause, NULL);
        clock_gettime(CLOCK_MONOTONIC, &now);
        waitedUs = (now.tv_sec - t1.tv_sec) * 1000000 + (now.tv_nsec - t1.tv_nsec) / 1000;
      } while ((__atomic_load_n(&storeP->writersWaiting, __ATOMIC_RELAXED) > 0) && (waitedUs < 3 * us));
    }
  }

  long lockedMs = maxUs / 1000;

  if (fd >= 0)
    close(fd);

  chunksFree(&snap);

  if (__atomic_load_n(&pP->dropped, __ATOMIC_ACQUIRE) == true)   // dropped while it was taken: no file
  {
    if (fd >= 0)
      unlink(tmpPath);
    pthread_mutex_lock(&pP->ioMutex);
    pP->snapshotting = false;
    pthread_mutex_unlock(&pP->ioMutex);
    return false;
  }

  if (ok == false)
  {
    if (rolled)                                        // else said already
      COR_E("corDB: snapshot of '%s': out of memory - no snapshot", pP->tenant);
    if (fd >= 0)
      unlink(tmpPath);
    pthread_mutex_lock(&pP->ioMutex);
    pP->snapshotting = false;
    pthread_mutex_unlock(&pP->ioMutex);
    return false;
  }

  errno = fileErr;                                     // for the message below

  bool renamed = (fileErr == 0) && (rename(tmpPath, snapPath) == 0);

  if (renamed && (syncDir(pP->dir) == false))
  {
    //
    // The snapshot may not be there after a power cut: the files it replaces stay, for the next one to delete
    //
    COR_E("corDB: snapshot of '%s': '%s' may not be on the disk - the log since the last snapshot is kept", pP->tenant, snapPath);

    pthread_mutex_lock(&pP->ioMutex);
    pP->snapshotting = false;
    pthread_mutex_unlock(&pP->ioMutex);
    return false;
  }

  if (renamed)
  {
    dropBefore(pP, n);

    pthread_mutex_lock(&pP->ioMutex);                  // the flusher's counters
    pP->lastSnapBytes = bytes;
    pP->snapshotting  = false;
    pthread_mutex_unlock(&pP->ioMutex);

    COR_I("corDB: snapshot of '%s': %llu bytes as '%s' (writers held at most %ld ms at a time)", pP->tenant, bytes, snapPath, lockedMs);

    if (seqP != NULL)
      *seqP = seq;

    return true;
  }
  else
  {
    COR_E("corDB: snapshot of '%s' to '%s': %s - the log since the last snapshot is kept", pP->tenant, tmpPath, strerror(errno));
    unlink(tmpPath);

    pthread_mutex_lock(&pP->ioMutex);
    pP->snapshotting = false;
    pthread_mutex_unlock(&pP->ioMutex);
  }

  return false;
}



// -----------------------------------------------------------------------------
//
// flushAll - every tenant's buffer, the waiters of --dbSync request woken, then the snapshots due
//
static void flushAll(void)
{
  pthread_mutex_lock(&flushMutex);
  CorDbPersist* headP = walkBegin();
  pthread_mutex_unlock(&flushMutex);

  for (CorDbPersist* pP = headP; pP != NULL; pP = walkNext(pP))
    flushOne(pP);

  bool due = false;

  for (CorDbPersist* pP = headP; pP != NULL; pP = walkNext(pP))
    due = due || (__atomic_load_n(&pP->snapshotDue, __ATOMIC_RELAXED) && (passedBy(pP) == false));

  pthread_mutex_lock(&flushMutex);
  CorDbPersist* deadP = walkEnd();
  pthread_cond_broadcast(&syncedCond);
  bool repairDue = (__atomic_load_n(&paused, __ATOMIC_ACQUIRE) == true) && (monoMs() >= repairAtMs);

  if (due || compressDue || repairDue)
  {
    snapKicked = true;
    pthread_cond_signal(&snapCond);                    // the snapshots are the snapshotter's - a sync never waits behind one
  }
  pthread_mutex_unlock(&flushMutex);

  reapFree(deadP);
}



// -----------------------------------------------------------------------------
//
// HistOut - the history being written anew: hist-<first>.tmp, hist-<first+1>.tmp ... each up to the
// roll, through one buffer
//
typedef struct HistOut
{
  CorDbPersist*       pP;
  unsigned int        first;                           // the number of its first segment
  unsigned int        n;                               // the one being written
  int                 fd;
  unsigned long long  fileLen;
  unsigned long long  rollAt;
  uint64_t            seq;                             // the last record's
  uint64_t            t;
  CorBinBuffer        buf;
} HistOut;



// -----------------------------------------------------------------------------
//
// histOutFlush - the buffer into the open file
//
static bool histOutFlush(HistOut* oP)
{
  if (oP->buf.len == 0)
    return true;

  bool ok = writeAll(oP->fd, oP->buf.buf, oP->buf.len);

  oP->fileLen += (unsigned long long) oP->buf.len;
  oP->buf.len  = 0;

  return ok;
}



// -----------------------------------------------------------------------------
//
// histOutOpen - the next .tmp segment
//
static bool histOutOpen(HistOut* oP, unsigned int n)
{
  char path[600];

  filePath(oP->pP, "hist", n, "tmp", path, sizeof(path));

  oP->fd      = open(path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
  oP->n       = n;
  oP->fileLen = 0;

  if (oP->fd < 0)
  {
    COR_E("corDB: the history of '%s' written anew: '%s': %s", oP->pP->tenant, path, strerror(errno));
    return false;
  }

  return true;
}



// -----------------------------------------------------------------------------
//
// histOutClose - the open file's buffer written and synced, the file closed
//
static bool histOutClose(HistOut* oP)
{
  if (oP->fd < 0)
    return true;

  bool ok = histOutFlush(oP) && (fdatasync(oP->fd) == 0);

  if (ok == false)
    COR_E("corDB: the history of '%s' written anew: segment %u: %s", oP->pP->tenant, oP->n, strerror(errno));

  close(oP->fd);
  oP->fd = -1;

  return ok;
}



// -----------------------------------------------------------------------------
//
// histOutRecord - one record, numbered; a new segment first when it would cross the roll
//
static bool histOutRecord(HistOut* oP, const char* body, int bodyLen)
{
  unsigned long long recLen = COR_DB_LOG_HEADER_LEN + (unsigned long long) bodyLen;

  if ((oP->fileLen + oP->buf.len > 0) && (oP->fileLen + oP->buf.len + recLen > oP->rollAt))
  {
    if ((histOutClose(oP) == false) || (histOutOpen(oP, oP->n + 1) == false))
      return false;
  }

  if (corDbLogAppendEncoded(&oP->buf, CorDbLogHistInstance, oP->seq + 1, oP->t, body, bodyLen, corCrc32c(0, body, bodyLen)) == false)
  {
    COR_E("corDB: the history of '%s' written anew: out of memory", oP->pP->tenant);
    return false;
  }

  ++oP->seq;

  return (oP->buf.len < 4 * 1024 * 1024) || histOutFlush(oP);
}



// -----------------------------------------------------------------------------
//
// histOutEntity - an entity's history as records: its instances, attribute by attribute in the order
// they were written, then its lifecycle events
//
// Replayed (histReplay), they make the same entity: the same attributes in the same order, the same
// instances, the same lifecycle (lifeV, createdAtNs, deletedAtNs). The events come last and carry the
// entity's types as they are now: a 'created' or 'replaced' sets them exactly, after the instances'
// records added theirs - the types an instance was written with may be ones a replace took away since.
// An entity with no event gets its types from a "types" record, after those its instances add.
//
static bool histOutEntity(HistOut* oP, CorDbHistEntity* eP, CorAlloc* kaP)
{
  for (CorDbHistAttr* aP = eP->attrs; aP != NULL; aP = aP->next)
  {
    for (int i = 0; i < aP->instances; i++)
    {
      if (histOutRecord(oP, aP->instanceV[i].body, aP->instanceV[i].bodyLen) == false)
        return false;
    }
  }

  const char* types = corDbHistoryEntityTypesJoined(eP, kaP);

  for (int i = 0; i < eP->lifeN; i++)
  {
    const char*  op = (eP->lifeV[i].op == 'd') ? "deleted" : ((eP->lifeV[i].op == 'r') ? "replaced" : "created");
    CorBinBuffer event;

    if (corDbHistoryEntityEventEncode(eP->id, types, op, eP->lifeV[i].atNs, kaP, &event) == false)
    {
      COR_E("corDB: the history of '%s' written anew: out of memory", oP->pP->tenant);
      free(event.buf);
      return false;
    }

    bool ok = histOutRecord(oP, event.buf, event.len);

    free(event.buf);
    if (ok == false)
      return false;
  }

  //
  // No event: the types its instances were written with, and those that came with none (corDbTroeAttrsAdd)
  //
  if ((eP->lifeN == 0) && (types != NULL))
  {
    CorBinBuffer op = { NULL, 0, 0 };
    bool         ok = corDbHistoryTypesEncode(eP->id, types, kaP, &op) && histOutRecord(oP, op.buf, op.len);

    free(op.buf);
    if (ok == false)
    {
      COR_E("corDB: the history of '%s' written anew: the types of an entity could not be written", oP->pP->tenant);
      return false;
    }
  }

  return true;
}



// -----------------------------------------------------------------------------
//
// histDropBefore - the history segments before n deleted (finished ones compressed, too)
//
static void histDropBefore(CorDbPersist* pP, unsigned int n)
{
  DIR* dirP = opendir(pP->dir);

  if (dirP == NULL)
    return;

  struct dirent* entryP;

  while ((entryP = readdir(dirP)) != NULL)
  {
    unsigned int k;

    if (nameNumber(entryP->d_name, "hist", "cor", &k) && (k < n))
    {
      char path[1024];

      snprintf(path, sizeof(path), "%s/%s", pP->dir, entryP->d_name);
      if (unlink(path) != 0)
        COR_W("corDB: deleting '%s': %s", path, strerror(errno));
    }
  }

  closedir(dirP);
}



// -----------------------------------------------------------------------------
//
// histOutUndo - the new segments deleted, renamed or not, after a failure: the next try writes them again
//
// From the first on: without it, what is left of the others comes after a gap (recover). None may stay: the open segment's
// successor has the number of the first of them, and would be appended to.
//
static void histOutUndo(CorDbPersist* pP, unsigned int first, unsigned int last)
{
  char path[600];

  for (unsigned int n = first; n <= last; n++)
  {
    filePath(pP, "hist", n, "cor", path, sizeof(path));
    unlink(path);
    filePath(pP, "hist", n, "tmp", path, sizeof(path));
    unlink(path);
  }
}



// -----------------------------------------------------------------------------
//
// histRewrite - a tenant's history written anew from memory, replacing every history segment
//
// The history in memory holds every record the failed log lost: a write applies its history there
// before it appends it to the log. Written as new segments, hist-K.tmp, hist-K+1.tmp ... (K after the
// open segment), their records numbered from 1 - each one synced, then renamed to .cor from the LAST
// to the first, the directory synced, and only then the older segments deleted. The appends go on in
// the last new segment.
//
// Recovery takes a segment whose first record is number 1, after others, as the start of the history:
// the ones before it are what it replaced (loadFile, LoadRestart). A death before hist-K is renamed
// leaves hist-K+1 ... after the old segments - a gap, set aside: the history is the old segments, as
// it was before the repair.
//
// Under ioMutex (no flush of the tenant meanwhile) and the history mutex (no drain, no temporal write,
// no temporal read): the history does not change while it is written, and every append after it goes
// to the new segments. True: written - the history log can be appended to again.
//
static bool histRewrite(CorDbPersist* pP)
{
  CorDbStore* storeP = pP->storeP;
  bool        ok     = true;

  pthread_mutex_lock(&pP->ioMutex);

  if (passedBy(pP) || (pP->hist.fd < 0))
  {
    pthread_mutex_unlock(&pP->ioMutex);
    return true;
  }

  pthread_mutex_lock(&storeP->histMutex);

  if (storeP->historyP == NULL)                        // dropped meanwhile
  {
    pthread_mutex_unlock(&storeP->histMutex);
    pthread_mutex_unlock(&pP->ioMutex);
    return true;
  }

  enum { ARENA_INIT = 64 * 1024 };
  char*    arenaBuf = (char*) corMalloc(ARENA_INIT);
  CorAlloc arena;
  HistOut  out;

  memset(&out, 0, sizeof(out));
  out.pP     = pP;
  out.first  = pP->hist.n + 1;
  out.fd     = -1;
  out.rollAt = corDbCompress ? (64ULL * 1024 * 1024) : SEG_ROLL;
  out.t      = nowNs();

  ok = (arenaBuf != NULL) && histOutOpen(&out, out.first);

  if (arenaBuf != NULL)
    corAllocBufferInit(&arena, arenaBuf, ARENA_INIT, 1024 * 1024, NULL, "corDB history rewrite");

  int entities = 0;

  for (CorDbHistEntity* eP = storeP->historyP->first; ok && (eP != NULL); eP = eP->next)
  {
    ok = histOutEntity(&out, eP, &arena);

    if ((++entities % 1000) == 0)
      corAllocBufferReset(&arena, true);
  }

  ok = histOutClose(&out) && ok;

  if (arenaBuf != NULL)
  {
    corAllocBufferReset(&arena, false);
    free(arenaBuf);
  }
  free(out.buf.buf);

  unsigned int last = out.n;
  char         tmpPath[600];
  char         corPath[600];

  //
  // Renamed from the last to the first: hist-K, which makes them the history, comes last
  //
  for (unsigned int n = last + 1; ok && (n > out.first); n--)
  {
    filePath(pP, "hist", n - 1, "tmp", tmpPath, sizeof(tmpPath));
    filePath(pP, "hist", n - 1, "cor", corPath, sizeof(corPath));

    if (rename(tmpPath, corPath) != 0)
    {
      COR_E("corDB: the history of '%s' written anew: renaming '%s': %s", pP->tenant, tmpPath, strerror(errno));
      ok = false;
    }
  }

  if ((ok == false) || (syncDir(pP->dir) == false))
  {
    histOutUndo(pP, out.first, last);
    pthread_mutex_unlock(&storeP->histMutex);
    pthread_mutex_unlock(&pP->ioMutex);
    return false;
  }

  //
  // The appends go on in the last new segment; the old ones - open, retired - closed unsynced, deleted
  //
  CorDbSeg seg;

  pthread_mutex_lock(&pP->mutex);

  ok = segOpen(pP, "hist", last, &seg, 0);

  if (ok)
  {
    int kept = 0;

    for (int ix = 0; ix < pP->retiredN; ix++)
    {
      unsigned int k;
      const char*  base = strrchr(pP->retired[ix].path, '/');

      if (nameNumber((base != NULL) ? &base[1] : pP->retired[ix].path, "hist", "cor", &k))
        segFinish(&pP->retired[ix], false);
      else
        pP->retired[kept++] = pP->retired[ix];
    }
    pP->retiredN = kept;

    segFinish(&pP->hist, false);
    pP->hist    = seg;
    pP->histSeq = out.seq;

    __atomic_store_n(&pP->syncedHistSeq,     out.seq, __ATOMIC_RELEASE);
    __atomic_store_n(&pP->failedFromHistSeq, 0,       __ATOMIC_RELEASE);
    __atomic_store_n(&pP->histFailed,        false,   __ATOMIC_RELEASE);
    __atomic_add_fetch(&pP->histRewrites, 1, __ATOMIC_ACQ_REL);
  }

  pthread_mutex_unlock(&pP->mutex);
  pthread_mutex_unlock(&storeP->histMutex);

  if (ok)
  {
    histDropBefore(pP, out.first);

    if (corDbCompress)                                 // the new segments but the open one are finished
    {
      for (unsigned int n = out.first; n < last; n++)
      {
        filePath(pP, "hist", n, "cor", corPath, sizeof(corPath));
        compressQueue(corPath, pP->dir);
      }
    }

    COR_I("corDB: the history of '%s' written anew from memory - %llu records in %u segments (hist-%u to hist-%u)",
          pP->tenant, (unsigned long long) out.seq, last - out.first + 1, out.first, last);
  }
  else
  {
    COR_E("corDB: the history of '%s' written anew, but its last segment does not open - the next try writes it again", pP->tenant);
    histOutUndo(pP, out.first, last);
  }

  pthread_mutex_unlock(&pP->ioMutex);

  return ok;
}



// -----------------------------------------------------------------------------
//
// repair - the broker paused: every tenant whose log failed written anew from memory - its history too,
// if its history log failed - every log allocated ahead again. True: the logs can be written - the pause
// may end
//
static bool repair(void)
{
  pthread_mutex_lock(&flushMutex);
  CorDbPersist* headP = walkBegin();
  pthread_mutex_unlock(&flushMutex);

  bool ok = true;

  for (CorDbPersist* pP = headP; (pP != NULL) && ok; pP = walkNext(pP))
  {
    if (passedBy(pP))
      continue;

    //
    // Under 'mutex': an append that fails begins the pause and then marks its log, holding it. Read without, the mark could be
    // missed - and the pause ended with a log that no repair wrote anew
    //
    pthread_mutex_lock(&pP->mutex);
    bool failed     = __atomic_load_n(&pP->failed, __ATOMIC_ACQUIRE);
    bool histFailed = __atomic_load_n(&pP->histFailed, __ATOMIC_ACQUIRE);
    pthread_mutex_unlock(&pP->mutex);

    if (histFailed)
      ok = histRewrite(pP);

    if (ok && failed)
    {
      uint64_t gen = __atomic_load_n(&pauseGen, __ATOMIC_ACQUIRE);
      uint64_t seq = 0;

      ok = snapshot(pP, &seq);

      //
      // No failure since: what failed is in the snapshot. Under both mutexes - a sync fails under the one, an append under the
      // other, and one that fails now is either seen here or marks the log as failed again after this
      //
      pthread_mutex_lock(&pP->ioMutex);
      pthread_mutex_lock(&pP->mutex);

      bool repaired = ok && (gen == __atomic_load_n(&pauseGen, __ATOMIC_ACQUIRE));

      if (repaired)
      {
        if (__atomic_load_n(&pP->syncedSeq, __ATOMIC_ACQUIRE) < seq)
          __atomic_store_n(&pP->syncedSeq, seq, __ATOMIC_RELEASE);
        __atomic_store_n(&pP->failedFromSeq, 0, __ATOMIC_RELEASE);
        __atomic_store_n(&pP->failed, false, __ATOMIC_RELEASE);
      }

      pthread_mutex_unlock(&pP->mutex);
      pthread_mutex_unlock(&pP->ioMutex);

      if (repaired)
      {
        COR_I("corDB: the log of '%s' written anew from memory - every write it had failed to keep is on the disk", pP->tenant);
      }
    }

    if (ok)
    {
      pthread_mutex_lock(&pP->ioMutex);
      ok = segTopUp(pP, &pP->log, "log") && segTopUp(pP, &pP->hist, "hist");
      pthread_mutex_unlock(&pP->ioMutex);
    }
  }

  pthread_mutex_lock(&flushMutex);
  CorDbPersist* deadP = walkEnd();
  pthread_mutex_unlock(&flushMutex);

  reapFree(deadP);

  return ok;
}



// -----------------------------------------------------------------------------
//
// repairTry - one try, on the snapshotter: the pause ended if it repaired, else the next try later
//
static void repairTry(void)
{
  uint64_t gen = __atomic_load_n(&pauseGen, __ATOMIC_ACQUIRE);
  bool     ok  = repair();

  pthread_mutex_lock(&pauseMutex);

  if (ok && (gen == __atomic_load_n(&pauseGen, __ATOMIC_ACQUIRE)))
  {
    long secs = (long) ((nowNs() - pausedAtNs) / 1000000000ULL);

    __atomic_store_n(&paused, false, __ATOMIC_RELEASE);
    pthread_mutex_unlock(&pauseMutex);

    COR_I("corDB: RESUMED - the logs can be written again, writes are taken again (paused %ld s)", secs);
    ok = true;
  }
  else
  {
    pthread_mutex_unlock(&pauseMutex);
    ok = false;
  }

  pthread_mutex_lock(&flushMutex);
  repairDelayMs = ok ? 1000 : ((repairDelayMs >= 8000) ? 16000 : 2 * repairDelayMs);
  repairAtMs    = monoMs() + repairDelayMs;
  pthread_cond_broadcast(&syncedCond);                 // a --dbSync request writer waits for the repair
  pthread_mutex_unlock(&flushMutex);
}



// -----------------------------------------------------------------------------
//
// snapshotter - takes the snapshots the flusher found due, on a thread of its own
//
// A snapshot of a big store takes seconds; on the flusher's thread, every sync of every tenant - and
// every --dbSync request writer - waited for it.
//
static void* snapshotter(void* unused)
{
  (void) unused;

  pthread_mutex_lock(&flushMutex);

  while (stopping == false)
  {
    while ((snapKicked == false) && (stopping == false))
      pthread_cond_wait(&snapCond, &flushMutex);

    snapKicked = false;
    if (stopping)
      break;

    CorDbPersist* headP     = walkBegin();
    bool          repairDue = (__atomic_load_n(&paused, __ATOMIC_ACQUIRE) == true) && (monoMs() >= repairAtMs);
    pthread_mutex_unlock(&flushMutex);

    if (repairDue)
      repairTry();

    for (CorDbPersist* pP = headP; pP != NULL; pP = walkNext(pP))
    {
      if (__atomic_load_n(&pP->snapshotDue, __ATOMIC_RELAXED) && (passedBy(pP) == false))
        snapshot(pP, NULL);                            // claims it, or passes it by - see snapshot()
    }

    pthread_mutex_lock(&flushMutex);
    compressDue = false;
    CorDbPersist* deadP = walkEnd();
    pthread_mutex_unlock(&flushMutex);

    reapFree(deadP);

    compressDrain();                                 // after the snapshots: what they dropped is not compressed for nothing

    pthread_mutex_lock(&flushMutex);
  }

  pthread_mutex_unlock(&flushMutex);
  return NULL;
}



// -----------------------------------------------------------------------------
//
// flusher - every --dbSyncInterval ms, or at once when a --dbSync request writer waits
//
// A kick that comes while a round runs is taken by the next round: the writers that arrive during
// one fdatasync share the next one - group commit.
//
static void* flusher(void* unused)
{
  (void) unused;

  pthread_mutex_lock(&flushMutex);

  while (stopping == false)
  {
    if (kicked == false)
    {
      struct timespec deadline;

      clock_gettime(CLOCK_MONOTONIC, &deadline);
      deadline.tv_sec  += corDbSyncInterval / 1000;
      deadline.tv_nsec += (long) (corDbSyncInterval % 1000) * 1000000L;
      if (deadline.tv_nsec >= 1000000000L)
      {
        deadline.tv_sec  += 1;
        deadline.tv_nsec -= 1000000000L;
      }

      pthread_cond_timedwait(&kickCond, &flushMutex, &deadline);
    }

    kicked = false;
    pthread_mutex_unlock(&flushMutex);

    flushAll();

    pthread_mutex_lock(&flushMutex);
  }

  pthread_mutex_unlock(&flushMutex);
  return NULL;
}



// -----------------------------------------------------------------------------
//
// mkdirSynced - a directory made, unless it is there, and its name on the disk
//
static bool mkdirSynced(const char* path)
{
  if (mkdir(path, 0700) != 0)
    return errno == EEXIST;

  char        parent[512];
  const char* slash = strrchr(path, '/');

  if (slash == NULL)
    snprintf(parent, sizeof(parent), ".");
  else
    snprintf(parent, sizeof(parent), "%.*s", (slash == path) ? 1 : (int) (slash - path), path);

  return syncDir(parent);
}



// -----------------------------------------------------------------------------
//
// mkdirs - the directory and every missing parent (mkdir -p)
//
static bool mkdirs(const char* path)
{
  char p[512];

  if (snprintf(p, sizeof(p), "%s", path) >= (int) sizeof(p))
  {
    errno = ENAMETOOLONG;
    return false;
  }

  for (char* sP = &p[1]; *sP != 0; sP++)
  {
    if (*sP != '/')
      continue;

    *sP = 0;
    if (mkdirSynced(p) == false)
      return false;
    *sP = '/';
  }

  return mkdirSynced(p);
}



// -----------------------------------------------------------------------------
//
// The storage format of the store (doc/persistence.md § 4a) - one integer, in <--dbDir>/_storageFormat,
// as text. A corDB refuses a --dbDir in a newer format than the newest it knows: what a newer release
// wrote, an older one misreads - a record of a newer version is not even recognised as one, and a log's
// last segment is cut at the first record it does not recognise.
//
// '_' is escaped in a tenant's directory name (%5F), so no tenant's directory is called that.
//
// -----------------------------------------------------------------------------
//
// StorageFormat - one format this corDB reads and writes, and the step that brings a store in the
// format before it up to it
//
// A change to the files that a corDB before it would misread is a new line here, newest last - and
// its upgrade step, if a store in the older format is not read as it is.
//
typedef struct StorageFormat
{
  int          version;
  const char*  what;
  bool       (*upgrade)(void);                         // NULL: the format before it is read as it is
} StorageFormat;

static const StorageFormat formatV[] =
{
  { 1, "records of version 1 (doc/persistence.md § 4), snapshots and history segments as coraine 0.5.0 writes them", NULL }
};




// -----------------------------------------------------------------------------
//
// storageFormatRead - the version in <--dbDir>/_storageFormat: 0 if there is no such file, -1 if it cannot
// be read or is not a version (said why)
//
static int storageFormatRead(const char* path)
{
  int fd = open(path, O_RDONLY | O_CLOEXEC);

  if (fd < 0)
  {
    if (errno == ENOENT)
      return 0;

    COR_E("corDB: '%s': %s", path, strerror(errno));
    return -1;
  }

  char    buf[32];
  ssize_t n = read(fd, buf, sizeof(buf) - 1);

  close(fd);

  if (n <= 0)
  {
    COR_E("corDB: '%s': empty, or not readable - a storage format version is expected", path);
    return -1;
  }

  buf[n] = 0;

  char* endP;
  long  version = strtol(buf, &endP, 10);

  if ((endP == buf) || ((*endP != 0) && (*endP != '\n')) || (version <= 0) || (version > 0x7FFFFFFF))
  {
    COR_E("corDB: '%s': '%s' is not a storage format version", path, buf);
    return -1;
  }

  return (int) version;
}



// -----------------------------------------------------------------------------
//
// storageFormatWrite - the version in <--dbDir>/_storageFormat: a .tmp written, synced, renamed
//
static bool storageFormatWrite(const char* path, int version)
{
  char tmp[608];                                       // the path (at most 599 bytes) + ".tmp"
  char text[32];
  int  len = snprintf(text, sizeof(text), "%d\n", version);

  snprintf(tmp, sizeof(tmp), "%s.tmp", path);

  int  fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
  bool ok = (fd >= 0) && writeAll(fd, text, len) && (fsync(fd) == 0);

  if (fd >= 0)
    ok = (close(fd) == 0) && ok;

  if ((ok == false) || (rename(tmp, path) != 0))
  {
    COR_E("corDB: '%s': %s", path, strerror(errno));
    unlink(tmp);
    return false;
  }

  return syncDir(corDbDir);
}



// -----------------------------------------------------------------------------
//
// storageFormatHasData - anything in --dbDir but the storage format file?
//
static bool storageFormatHasData(void)
{
  DIR*  dirP = opendir(corDbDir);
  bool  data = false;

  for (struct dirent* entryP = (dirP != NULL) ? readdir(dirP) : NULL; entryP != NULL; entryP = readdir(dirP))
  {
    if ((strcmp(entryP->d_name, ".") != 0) && (strcmp(entryP->d_name, "..") != 0) && (strncmp(entryP->d_name, "_storageFormat", 14) != 0))
      data = true;
  }

  if (dirP != NULL)
    closedir(dirP);

  return data;
}



// -----------------------------------------------------------------------------
//
// storageFormat - --dbDir's storage format checked, upgraded to this corDB's and recorded; false: a newer
// format than this corDB knows, or the file could not be read or written (said why) - not to be used
//
static bool storageFormat(void)
{
  int  newest = formatV[sizeof(formatV) / sizeof(formatV[0]) - 1].version;
  char path[600];

  if (snprintf(path, sizeof(path), "%s/_storageFormat", corDbDir) >= (int) sizeof(path))
  {
    COR_E("corDB: --dbDir '%s' too long", corDbDir);
    return false;
  }

  int found = storageFormatRead(path);

  if (found < 0)
    return false;

  if (found > newest)
  {
    COR_E("corDB: --dbDir '%s' is in storage format %d - this build of corDB knows formats up to %d. "
          "It was written by a newer release of coraine, and this one would misread it: run the release that wrote it, or a newer one. "
          "A downgrade is not supported once a newer release has written to a store",
          corDbDir, found, newest);
    return false;
  }

  if (found == newest)
    return true;

  if ((found == 0) && (storageFormatHasData() == false))
    COR_I("corDB: --dbDir '%s' is new - storage format %d", corDbDir, newest);
  else
  {
    //
    // The upgrade steps of every format after the one found, in order
    //
    for (unsigned int ix = 0; ix < sizeof(formatV) / sizeof(formatV[0]); ix++)
    {
      if ((formatV[ix].version > found) && (formatV[ix].upgrade != NULL) && (formatV[ix].upgrade() == false))
      {
        COR_E("corDB: --dbDir '%s': the upgrade to storage format %d (%s) failed", corDbDir, formatV[ix].version, formatV[ix].what);
        return false;
      }
    }

    if (found == 0)
      COR_I("corDB: --dbDir '%s' has no storage format recorded (written before formats were) - read as it is, now storage format %d", corDbDir, newest);
    else
      COR_I("corDB: --dbDir '%s' upgraded from storage format %d to %d", corDbDir, found, newest);
  }

  return storageFormatWrite(path, newest);
}



// -----------------------------------------------------------------------------
//
// dbDirIsDefault - --dbDir not given (command line, configuration file, environment): its default
//
static bool dbDirIsDefault(void)
{
  for (int ix = 0; (corArgInfoV != NULL) && (corArgInfoV[ix].type != CorArgEnd); ix++)
  {
    if ((corArgInfoV[ix].longName != NULL) && (strcmp(corArgInfoV[ix].longName, "--dbDir") == 0))
      return corArgInfoV[ix].from == CorArgFromDefaultValue;
  }

  return false;
}



// -----------------------------------------------------------------------------
//
// dirLock - --dbDir held by this process for as long as it runs: false if another process holds it
//
// Two processes on one --dbDir - two brokers, or coraine-import beside a broker - would each append to the
// same logs and write snapshots over each other's: the store is lost, and nothing says so. The lock is
// flock on the directory itself - a file in it would be data to storageFormatHasData - and the kernel lets
// it go when the process ends, however it ends: a broker killed with -9 leaves no stale lock behind. It is
// taken before --daemon detaches or after it, either way: a lock held by an open file description is the
// child's too, and the parent that exits does not release it.
//
// A file system that cannot lock (an NFS mount without a lock manager) is a warning, not a refusal: the
// store still works there, only without the guard.
//
static int dirLockFd = -1;

static bool dirLock(void)
{
  dirLockFd = open(corDbDir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);

  if (dirLockFd == -1)
  {
    COR_E("corDB: --dbDir '%s': %s", corDbDir, strerror(errno));
    return false;
  }

  if (flock(dirLockFd, LOCK_EX | LOCK_NB) == 0)
    return true;

  if (errno == EWOULDBLOCK)
  {
    COR_E("corDB: --dbDir '%s' is in use by another process (a broker, or coraine-import) - one --dbDir is one process's", corDbDir);
    close(dirLockFd);
    dirLockFd = -1;
    return false;
  }

  COR_W("corDB: --dbDir '%s' could not be locked (%s) - nothing keeps a second process from using it too", corDbDir, strerror(errno));
  return true;
}



// -----------------------------------------------------------------------------
//
// corDbPersistInit -
//
bool corDbPersistInit(void)
{
  if (corDbDir == NULL)                                // ramDB: no disk
    return true;

  if (corDbDir[0] == 0)
  {
    COR_E("corDB: --dbDir '' - corDB keeps its store on disk; --database ramDB is the store in RAM only");
    return false;
  }

  if      (strcmp(corDbSync, "interval") == 0) syncMode = SyncInterval;
  else if (strcmp(corDbSync, "request")  == 0) syncMode = SyncRequest;
  else if (strcmp(corDbSync, "none")     == 0) syncMode = SyncNone;
  else
  {
    COR_E("corDB: --dbSync '%s': interval, request or none", corDbSync);
    return false;
  }

  if (corDbCompress && (zstdLoad() == false))
  {
    COR_E("corDB: --dbCompress needs libzstd.so.1 (zstd) - not found");
    return false;
  }

  if (mkdirs(corDbDir) == false)
  {
    if (dbDirIsDefault())
      COR_E("corDB: --dbDir '%s' (the default): %s - give a --dbDir this user can write to, or --database ramDB for a store in RAM only", corDbDir, strerror(errno));
    else
      COR_E("corDB: --dbDir '%s': %s", corDbDir, strerror(errno));
    return false;
  }

  if (dirLock() == false)
    return false;

  //
  // Before anything in it is read or written: a store in a newer format is left as it is
  //
  if (storageFormat() == false)
    return false;

  pthread_condattr_t attr;

  pthread_condattr_init(&attr);
  pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
  pthread_cond_init(&kickCond, &attr);
  pthread_condattr_destroy(&attr);

  int e = pthread_create(&flusherTid, NULL, flusher, NULL);

  if (e != 0)
  {
    COR_E("corDB: no flusher thread: %s", strerror(e));
    return false;
  }

  pthread_setname_np(flusherTid, "corDbFlusher");     // not one of the broker's own threads, to whoever looks (top, gdb, /proc)

  e = pthread_create(&snapTid, NULL, snapshotter, NULL);

  if (e != 0)
  {
    COR_E("corDB: no snapshot thread: %s", strerror(e));
    return false;
  }

  pthread_setname_np(snapTid, "corDbSnapshot");
  flusherUp = true;
  COR_I("corDB: persistent in '%s' (--dbSync %s, every %d ms)", corDbDir, corDbSync, corDbSyncInterval);
  return true;
}



// -----------------------------------------------------------------------------
//
// histReplay - one history record into the tenant's history (corDbHistory.h)
//
static CorDbReplayed histReplay(CorDbStore* storeP, CorDbLogRecord* recP, CorAlloc* kaP)
{
  if ((recP->op != CorDbLogHistInstance) || (recP->bodyP == NULL))
  {
    COR_E("corDB: history record %llu: op %d is not a history record", (unsigned long long) recP->seq, recP->op);
    return CorDbReplayNot;
  }

  CorNode* idP    = corTreeLookup(recP->bodyP, "id");
  CorNode* typeP  = corTreeLookup(recP->bodyP, "type");
  CorNode* attrP  = corTreeLookup(recP->bodyP, "attr");
  CorNode* dsP    = corTreeLookup(recP->bodyP, "datasetId");
  CorNode* delP   = corTreeLookup(recP->bodyP, "deletedAt");
  CorNode* instP  = corTreeLookup(recP->bodyP, "instance");

  //
  // A temporal-API write (corDbTroeWrite.c): applied by the same code that applied it live
  //
  if (corTreeLookup(recP->bodyP, "histOp") != NULL)
  {
    int r = corDbHistoryOpApply(storeP->historyP, recP->bodyP, kaP);

    return (r == -3) ? CorDbReplayNoMemory : ((r == -1) ? CorDbReplayNot : CorDbReplayOk);
  }

  CorNode* opP = corTreeLookup(recP->bodyP, "entityOp");

  if ((idP != NULL) && (idP->type == CorString) && (opP != NULL) && (opP->type == CorString))
  {
    //
    // An entity-level record: created, replaced, deleted
    //
    CorNode*         atP = corTreeLookup(recP->bodyP, "at");
    CorDbHistEntity* eP  = corDbHistoryEntity(storeP->historyP, idP->value.s, ((typeP != NULL) && (typeP->type == CorString)) ? typeP->value.s : NULL, true);

    if (eP == NULL)
      return CorDbReplayNoMemory;

    if ((typeP != NULL) && (typeP->type == CorString) && (strcmp(opP->value.s, "deleted") != 0))
    {
      if (corDbHistoryEntityTypes(storeP->historyP, eP, typeP->value.s, true) == false)   // created / replaced: exactly these
        return CorDbReplayNoMemory;
    }

    uint64_t atNs = ((atP != NULL) && (atP->type == CorInt)) ? (uint64_t) atP->value.i : 0;

    return (corDbHistoryEntityEventApply(eP, opP->value.s, atNs) == true) ? CorDbReplayOk : CorDbReplayNoMemory;
  }

  if ((idP == NULL) || (idP->type != CorString) || (attrP == NULL) || (attrP->type != CorString) || (instP == NULL))
  {
    COR_E("corDB: history record %llu is incomplete", (unsigned long long) recP->seq);
    return CorDbReplayNot;
  }

  CorDbHistEntity* eP = corDbHistoryEntity(storeP->historyP, idP->value.s, ((typeP != NULL) && (typeP->type == CorString)) ? typeP->value.s : NULL, true);

  if (eP == NULL)
    return CorDbReplayNoMemory;

  uint64_t deletedAtNs = ((delP != NULL) && (delP->type == CorInt)) ? (uint64_t) delP->value.i : 0;

  //
  // The record keeps the instanceId beside the instance: handed back to it, so the replay keeps the id
  // the instance was given, not a new one
  //
  CorNode* instanceIdP = corTreeLookup(recP->bodyP, "instanceId");

  if ((instanceIdP != NULL) && (corTreeLookup(instP, "instanceId") == NULL))
  {
    corTreeChildRemove(recP->bodyP, instanceIdP);
    corTreeChildAdd(instP, instanceIdP);
  }

  CorDbInstance* iP = corDbHistoryInstanceAdd(storeP->historyP, eP, attrP->value.s, ((dsP != NULL) && (dsP->type == CorString)) ? dsP->value.s : NULL,
                                              instP, deletedAtNs, kaP);

  return (iP != NULL) ? CorDbReplayOk : CorDbReplayNoMemory;
}



// -----------------------------------------------------------------------------
//
// setAside - a segment after a gap: renamed <name>.torn, out of every later replay but kept
//
static bool setAside(const char* path)
{
  char torn[700];

  snprintf(torn, sizeof(torn), "%s.torn", path);

  if (rename(path, torn) == 0)
  {
    COR_W("corDB: '%s' comes after a gap in the log - set aside as '%s', not replayed", path, torn);
    return true;
  }

  //
  // Its name is the next segment's: the log would go on in it, after records that are not the log's
  //
  COR_E("corDB: setting '%s' aside: %s", path, strerror(errno));
  return false;
}



// -----------------------------------------------------------------------------
//
// recordNext - the record at *offP of a file, which may be longer than an int says: a snapshot is as big as its store
//
static CorDbLogStatus recordNext(const char* buf, long long len, long long* offP, CorAlloc* kaP, CorDbLogRecord* recP)
{
  long long      left   = len - *offP;
  int            off    = 0;
  CorDbLogStatus status = corDbLogNext(&buf[*offP], (left > 0x7FFFFFFF) ? 0x7FFFFFFF : (int) left, &off, kaP, recP);

  *offP += off;
  return status;
}



// -----------------------------------------------------------------------------
//
// loadFile - one snapshot or log segment replayed into the store (§ 6); false if it cannot be trusted
//
// Record by record until the end or the first record that is short or fails its CRC - what a death
// in mid-write leaves. In the LAST log segment that is a torn tail: the file is truncated there, so
// the records appended after the restart follow the last good one and a later replay reaches them.
// Anywhere else - a snapshot, an older segment - it is damage, and the broker does not start on it.
//
// Each record decodes into a scratch arena and is cloned into the store, as a request's tree is.
// The arena is emptied every 1000 records: memory stays bounded whatever the file's length.
//
typedef enum LoadResult
{
  LoadOk,                                              // read to its end (a tail of zeros or a torn record cut)
  LoadGap,                                             // the sequence jumped: the log ends there, and so do the segments after it
  LoadRestart,                                         // a history segment whose first record is number 1: the history written anew (histRewrite) - nothing applied
  LoadFail
} LoadResult;

static LoadResult loadFile(CorDbPersist* pP, CorDbStore* storeP, const char* path, bool tornIsTail, int* recordsP, bool history, uint64_t* expectP)
{
  int fd = open(path, O_RDONLY | O_CLOEXEC);

  if (fd < 0)
  {
    COR_E("corDB: '%s': %s", path, strerror(errno));
    return LoadFail;
  }

  struct stat st;

  if (fstat(fd, &st) != 0)
  {
    COR_E("corDB: '%s': %s", path, strerror(errno));
    close(fd);
    return LoadFail;
  }

  if (st.st_size == 0)
  {
    close(fd);
    return LoadOk;
  }

  //
  // A log segment a run before this one filled, and died before it synced: its records are read, and new ones follow them.
  // A finished segment is not synced by anybody after this
  //
  if ((expectP != NULL) && (syncMode != SyncNone) && (fdatasync(fd) != 0))
  {
    COR_E("corDB: fdatasync of '%s': %s", path, strerror(errno));
    close(fd);
    return LoadFail;
  }

  long long len = (long long) st.st_size;
  char*     buf = (char*) corMalloc(len);
  long long got = 0;

  while ((buf != NULL) && (got < len))
  {
    ssize_t n = read(fd, &buf[got], len - got);

    if ((n < 0) && (errno == EINTR))
      continue;
    if (n <= 0)
      break;
    got += n;
  }

  close(fd);

  if ((buf == NULL) || (got < len))
  {
    COR_E("corDB: reading '%s': %s", path, (buf == NULL) ? "out of memory" : strerror(errno));
    free(buf);
    return LoadFail;
  }

  //
  // A compressed file (--dbCompress): read as what it holds. It is always whole - it replaced its
  // segment with a rename - so anything but a clean end in it is damage, not a torn tail to cut
  //
  bool compressed = zstdIs(buf, len);

  if (compressed)
  {
    long long ulen = 0;
    char*     ubuf = zstdUnpack(buf, len, &ulen, path);

    free(buf);
    if (ubuf == NULL)
      return LoadFail;

    buf = ubuf;
    len = ulen;
  }

  enum { ARENA_INIT = 64 * 1024 };
  char*          arenaBuf = (char*) corMalloc(ARENA_INIT);
  CorAlloc       arena;
  long long      off      = 0;
  int            failed   = 0;
  CorDbLogStatus status   = CorDbLogEnd;
  CorDbLogRecord rec;

  if (arenaBuf == NULL)
  {
    free(buf);
    return LoadFail;
  }

  corAllocBufferInit(&arena, arenaBuf, ARENA_INIT, 1024 * 1024, NULL, "corDB replay");

  long long recOff = 0;
  bool      gap    = false;

  //
  // The sequence: a log segment's records follow each other, +1 each (the first one of a replay
  // follows whatever came before - a snapshot, possibly empty). A record that does not is after a
  // gap - pages the machine wrote out of order before it died, past the last sync - and the log ends
  // before it: replaying past a gap would build a store no write ever made.
  //
  bool restart  = false;
  bool noMemory = false;

  while ((recOff = off, status = recordNext(buf, len, &off, &arena, &rec)) == CorDbLogOk)
  {
    if (history && (expectP != NULL) && (*expectP != 0) && (recOff == 0) && (rec.seq == 1))
    {
      restart = true;                                  // the history starts again here - the segments before it are replaced
      break;
    }

    if (expectP != NULL)
    {
      if ((*expectP != 0) && (rec.seq != *expectP))
      {
        gap = true;
        off = recOff;
        break;
      }

      *expectP = rec.seq + 1;
    }

    CorDbReplayed r = (history == true) ? histReplay(storeP, &rec, &arena) : corDbReplay(storeP, &rec);

    if (r == CorDbReplayNoMemory)
    {
      noMemory = true;
      break;
    }

    if (r == CorDbReplayNot)
      ++failed;                                        // said why; the next records still apply

    if (history == true)
      pP->histSeq = rec.seq;
    else
      pP->seq = rec.seq;

    if ((++*recordsP % 1000) == 0)
      corAllocBufferReset(&arena, true);
  }

  //
  // Zeros from a torn record to the end: the space allocated ahead of a segment's records
  // (segAppend) - not damage, the end. A snapshot (no expectP) is not allocated ahead: there they are damage
  //
  bool zeros = (status == CorDbLogTorn) && (gap == false) && (expectP != NULL);

  for (long long i = off; zeros && (i < len); i++)
    zeros = (buf[i] == 0);

  corAllocBufferReset(&arena, false);
  free(arenaBuf);
  free(buf);

  if (restart)
    return LoadRestart;

  //
  // Not the end of the log, and nothing is cut: the next start, with the memory it takes, reads all of it
  //
  if (noMemory || (status == CorDbLogUnread))
  {
    COR_E("corDB: '%s': record %llu at byte %lld could not be %s%s - the broker does not start with a part of a store", path, (unsigned long long) rec.seq, recOff,
          noMemory ? "applied" : "decoded", noMemory ? ": out of memory" : "");
    return LoadFail;
  }

  if (failed != 0)
    COR_W("corDB: '%s': %d records did not apply - see above", path, failed);

  if (compressed && ((gap && (off != 0)) || ((status == CorDbLogTorn) && (gap == false))))
  {
    COR_E("corDB: '%s' (compressed, so whole when it was written) does not decode to its end - byte %lld of %lld", path, off, len);
    return LoadFail;
  }

  if (gap && (off == 0))
  {
    setAside(path);                                    // all of it after the gap: kept, not replayed
    return LoadGap;
  }

  if (gap)
  {
    COR_W("corDB: '%s': record %llu at byte %lld, after %llu - a gap; the log ends before it, and the %lld bytes from there are cut",
          path, (unsigned long long) rec.seq, off, (unsigned long long) (*expectP - 1), len - off);
    if (truncate(path, off) != 0)
    {
      COR_E("corDB: cutting '%s' at its gap: %s", path, strerror(errno));
      return LoadFail;
    }
    return LoadGap;
  }

  if (status != CorDbLogTorn)
    return LoadOk;

  if (zeros)                                           // cut, so the file is its records
  {
    if (truncate(path, off) != 0)
    {
      COR_E("corDB: cutting the allocated tail of '%s': %s", path, strerror(errno));
      return LoadFail;
    }
    return LoadOk;
  }

  if (tornIsTail == false)
  {
    COR_E("corDB: '%s': a damaged record at byte %lld of %lld", path, off, len);
    return LoadFail;
  }

  COR_W("corDB: '%s': a torn record at byte %lld of %lld - the %lld bytes after the last good record are cut", path, off, len, len - off);

  if (truncate(path, off) != 0)
  {
    COR_E("corDB: cutting the torn tail of '%s': %s", path, strerror(errno));
    return LoadFail;
  }

  return LoadOk;
}



// -----------------------------------------------------------------------------
//
// uintCompare - for qsort
//
static int uintCompare(const void* aP, const void* bP)
{
  unsigned int a = *(const unsigned int*) aP;
  unsigned int b = *(const unsigned int*) bP;

  return (a < b) ? -1 : (a > b);
}



// -----------------------------------------------------------------------------
//
// recover - the newest snapshot, then every log segment from it on, in order (§ 6)
//
// Also what a death between two steps of a snapshot leaves: a .tmp (never renamed - deleted), and
// files older than the newest snapshot (its rename made them redundant - deleted). The log continues
// in the newest segment.
//
static bool recover(CorDbPersist* pP, CorDbStore* storeP)
{
  DIR* dirP = opendir(pP->dir);

  if (dirP == NULL)
  {
    COR_E("corDB: '%s': %s", pP->dir, strerror(errno));
    return false;
  }

  unsigned int   snapN    = 0;
  bool           haveSnap = false;
  unsigned int*  logV     = NULL;
  int            logs     = 0;
  int            logSize  = 0;
  unsigned int*  histV    = NULL;
  int            hists    = 0;
  int            histSize = 0;
  struct dirent* entryP;

  while ((errno = 0, entryP = readdir(dirP)) != NULL)
  {
    unsigned int k;

    size_t nameLen = strlen(entryP->d_name);

    if ((nameLen > 5) && (strcmp(&entryP->d_name[nameLen - 5], ".ztmp") == 0))
    {
      char path[1024];

      snprintf(path, sizeof(path), "%s/%s", pP->dir, entryP->d_name);
      unlink(path);                                    // an interrupted compression: the segment is as it was
    }
    else if (nameNumber(entryP->d_name, "snap", "tmp", &k) || nameNumber(entryP->d_name, "hist", "tmp", &k))
    {
      char path[1024];

      snprintf(path, sizeof(path), "%s/%s", pP->dir, entryP->d_name);
      unlink(path);                                    // an interrupted snapshot, or history written anew (histRewrite)
    }
    else if (nameNumber(entryP->d_name, "snap", "cor", &k))
    {
      if ((haveSnap == false) || (k > snapN))
        snapN = k;
      haveSnap = true;
    }
    else if (nameNumber(entryP->d_name, "hist", "cor", &k))
    {
      if (hists == histSize)
      {
        histSize = (histSize == 0) ? 16 : histSize * 2;

        unsigned int* v = (unsigned int*) corRealloc(histV, histSize * sizeof(unsigned int));
        if (v == NULL)
        {
          COR_E("corDB: '%s': out of memory", pP->dir);
          closedir(dirP);
          free(logV);
          free(histV);
          return false;
        }
        histV = v;
      }

      histV[hists++] = k;
    }
    else if (nameNumber(entryP->d_name, "log", "cor", &k))
    {
      if (logs == logSize)
      {
        logSize = (logSize == 0) ? 16 : logSize * 2;

        unsigned int* v = (unsigned int*) corRealloc(logV, logSize * sizeof(unsigned int));
        if (v == NULL)
        {
          COR_E("corDB: '%s': out of memory", pP->dir);
          closedir(dirP);
          free(logV);
          free(histV);
          return false;
        }
        logV = v;
      }

      logV[logs++] = k;
    }
  }

  int e = errno;

  closedir(dirP);

  if (e != 0)                                        // a file may not have been seen: a part of a store is not a store
  {
    COR_E("corDB: reading the directory '%s': %s", pP->dir, strerror(e));
    free(logV);
    free(histV);
    return false;
  }

  if (logs > 1)                                      // qsort(NULL, 0) is undefined: a store with no log yet
    qsort(logV, logs, sizeof(unsigned int), uintCompare);

  struct timespec t0;
  struct timespec t1;
  int             records = 0;
  bool            ok      = true;
  char            path[600];

  clock_gettime(CLOCK_MONOTONIC, &t0);

  pP->log.n = haveSnap ? snapN : 0;

  struct stat st;

  if (haveSnap)
  {
    filePath(pP, "snap", snapN, "cor", path, sizeof(path));
    ok = (loadFile(pP, storeP, path, false, &records, false, NULL) == LoadOk);

    if (stat(path, &st) == 0)
      pP->lastSnapBytes = (unsigned long long) st.st_size;
  }

  //
  // The first record after a snapshot follows the snapshot's last - an empty one (records 0) does not say which that was
  //
  uint64_t expect = (records > 0) ? pP->seq + 1 : 0;
  bool     gap    = false;

  for (int i = 0; (ok == true) && (i < logs); i++)
  {
    if (haveSnap && (logV[i] < snapN))
      continue;

    filePath(pP, "log", logV[i], "cor", path, sizeof(path));

    if (gap)
    {
      ok = setAside(path);
      continue;
    }

    LoadResult r = loadFile(pP, storeP, path, (i == logs - 1), &records, false, &expect);

    ok        = (r != LoadFail);
    gap       = (r == LoadGap);
    pP->log.n = logV[i];

    if (stat(path, &st) == 0)                          // after a torn tail's cut
      pP->sinceSnapBytes += (unsigned long long) st.st_size;
  }

  free(logV);

  //
  // The history: every segment, oldest first - no snapshot bounds it (retention will). Without
  // --troe corDB a history found here is left alone: it is not this run's to read, nor to drop.
  //
  if (hists > 1)                                     // qsort(NULL, 0) is undefined: a store with no history
    qsort(histV, hists, sizeof(unsigned int), uintCompare);

  if ((ok == true) && (hists > 0) && (storeP->historyP == NULL))
    COR_W("corDB: tenant '%s' has a history (%d segments) and this broker runs without --troe corDB - left as it is", pP->tenant, hists);

  expect = 0;
  gap    = false;

  for (int i = 0; (ok == true) && (storeP->historyP != NULL) && (i < hists); i++)
  {
    filePath(pP, "hist", histV[i], "cor", path, sizeof(path));

    if (gap)
    {
      ok = setAside(path);
      continue;
    }

    LoadResult r = loadFile(pP, storeP, path, (i == hists - 1), &records, true, &expect);

    if (r == LoadRestart)
    {
      //
      // The history written anew from memory (histRewrite) - a death came before the segments it
      // replaced were deleted. They go now, and the history is read again from this one
      //
      COR_W("corDB: '%s' starts the history of %s written anew - the older segments it replaced (%d) are deleted", path, tenantText(pP), i);

      corDbHistoryFree(storeP->historyP);
      memset(storeP->historyP, 0, sizeof(CorDbHistory));
      pP->histSeq = 0;
      expect      = 0;

      for (int j = 0; j < i; j++)
      {
        char oldPath[600];

        filePath(pP, "hist", histV[j], "cor", oldPath, sizeof(oldPath));
        if (unlink(oldPath) != 0)
          COR_W("corDB: deleting '%s': %s", oldPath, strerror(errno));
      }

      --i;                                             // this segment again, as the first
      continue;
    }

    ok         = (r != LoadFail);
    gap        = (r == LoadGap);
    pP->hist.n = histV[i];
  }

  free(histV);

  if (ok == false)
    return false;

  if (haveSnap && syncDir(pP->dir))                    // renamed by a run that died before it synced the directory, perhaps
    dropBefore(pP, snapN);

  pP->syncedSeq     = pP->seq;
  pP->syncedHistSeq = pP->histSeq;

  clock_gettime(CLOCK_MONOTONIC, &t1);
  long ms = (t1.tv_sec - t0.tv_sec) * 1000 + (t1.tv_nsec - t0.tv_nsec) / 1000000;

  if (records > 0)
    COR_I("corDB: tenant '%s': %d records replayed in %ld ms (sequence %llu)", pP->tenant, records, ms, (unsigned long long) pP->seq);

  return true;
}



// -----------------------------------------------------------------------------
//
// corDbPersistOpen -
//
CorDbPersist* corDbPersistOpen(Tenant* tenantP, CorDbStore* storeP)
{
  if (flusherUp == false)
    return NULL;

  CorDbPersist* pP = (CorDbPersist*) corCalloc(1, sizeof(CorDbPersist));

  if (pP == NULL)
    return NULL;

  char dir[256];

#if CORDB_RESERVED_TENANTS
  tenantDir(tenantP->name, tenantP->reserved, dir, sizeof(dir));
#else
  tenantDir(tenantP->name, false, dir, sizeof(dir));
#endif
  if (snprintf(pP->dir, sizeof(pP->dir), "%s/%s", corDbDir, dir) >= (int) sizeof(pP->dir))
  {
    COR_E("corDB: --dbDir '%s' too long for the tenant '%s'", corDbDir, tenantP->name);
    free(pP);
    return NULL;
  }

  //
  // Its name is synced when it was there already, too: the run that made it may have died before it did
  //
  if (((mkdir(pP->dir, 0700) != 0) && (errno != EEXIST)) || (syncDir(corDbDir) == false))
  {
    COR_E("corDB: tenant directory '%s': %s - the tenant cannot be opened", pP->dir, strerror(errno));
    free(pP);
    return NULL;
  }

  snprintf(pP->tenant, sizeof(pP->tenant), "%s", tenantP->name);
  pP->storeP = storeP;

  //
  // No store, then: a start ends there (corDbInit), and a broker that serves goes on without the tenant - the next request for
  // it tries again
  //
  if (recover(pP, storeP) == false)
  {
    COR_E("corDB: tenant '%s': its files in '%s' could not be read - the broker does not start on a store it cannot trust", tenantP->name, pP->dir);
    free(pP);
    return NULL;
  }

  //
  // The log goes on in its newest segment - unless that one was compressed (finished, rolled, and the
  // next one never written): records appended after a zstd frame would be lost on the next start
  //
  char path[600];

  filePath(pP, "log", pP->log.n, "cor", path, sizeof(path));
  if (fileCompressed(path))
    pP->log.n += 1;

  filePath(pP, "hist", pP->hist.n, "cor", path, sizeof(path));
  if (fileCompressed(path))
    pP->hist.n += 1;

  if (segOpen(pP, "log", pP->log.n, &pP->log, 0) == false)
  {
    COR_E("corDB: tenant '%s' cannot be opened - no log to keep its writes in", tenantP->name);
    free(pP);
    return NULL;
  }

  pP->dirDirty = true;                                 // the segments a run before this one made: their names synced in the first round
  pP->hist.fd  = -1;
  if ((storeP->historyP != NULL) && (segOpen(pP, "hist", pP->hist.n, &pP->hist, 0) == false))
  {
    COR_E("corDB: tenant '%s' cannot be opened - no log to keep its history in", tenantP->name);
    segFinish(&pP->log, false);
    free(pP);
    return NULL;
  }

  pthread_mutex_init(&pP->mutex, NULL);
  pthread_mutex_init(&pP->ioMutex, NULL);

  //
  // --dbCompress: the finished segments a previous run left uncompressed (it ran without the option,
  // or stopped before its snapshot thread got to them) - every segment before the open ones
  //
  if (corDbCompress)
  {
    DIR* dirP = opendir(pP->dir);

    for (struct dirent* entryP = (dirP != NULL) ? readdir(dirP) : NULL; entryP != NULL; entryP = readdir(dirP))
    {
      unsigned int k;
      bool         logSeg  = nameNumber(entryP->d_name, "log",  "cor", &k) && (k < pP->log.n);
      bool         histSeg = (logSeg == false) && nameNumber(entryP->d_name, "hist", "cor", &k) && (pP->hist.fd >= 0) && (k < pP->hist.n);

      if (logSeg || histSeg)
      {
        filePath(pP, logSeg ? "log" : "hist", k, "cor", path, sizeof(path));
        compressQueue(path, pP->dir);
      }
    }

    if (dirP != NULL)
      closedir(dirP);
  }

  pthread_mutex_lock(&flushMutex);
  __atomic_store_n(&pP->next, persistList, __ATOMIC_RELEASE);
  persistList = pP;
  pthread_mutex_unlock(&flushMutex);

  return pP;
}



// -----------------------------------------------------------------------------
//
// logPut - the record in pP->buf, encoded or not, into the log's segment; under 'mutex'
//
// Not possible: the write is not persistent (said why), and the broker pauses. The sequence number is not used - a log's
// numbers have no gap (loadFile reads one as the end of the log) - so a write that was let in before the pause gets it. That
// one is not kept either: it may be a change of the very entity whose record is missing. The record after the last is
// where the log fails, and what is there from now on waits for the repair (corDbPersistSyncWait).
//
static void logPut(CorDbPersist* pP, bool encoded)
{
  if (encoded == false)
  {
    COR_E("corDB: out of memory for the log of '%s' - a write is NOT persistent", pP->tenant);
    pauseSet("out of memory for the log of %s", tenantText(pP));
  }
  else if (segAppend(pP, &pP->log, "log", pP->buf.buf, pP->buf.len) == false)
    pauseSet("the log of %s could not take a record", tenantText(pP));
  else
  {
    ++pP->seq;
    pP->appended += (unsigned long long) pP->buf.len;
    pendingP      = pP;
    pendingSeq    = pP->seq;
    return;
  }

  __atomic_store_n(&pP->failed, true, __ATOMIC_RELEASE);
  failedFrom(&pP->failedFromSeq, pP->seq + 1);
  pendingFailed = true;
  pendingP      = pP;
  pendingSeq    = pP->seq;
}



// -----------------------------------------------------------------------------
//
// corDbPersistAppend -
//
void corDbPersistAppend(CorDbPersist* pP, CorDbLogOp op, CorNode* bodyP)
{
  if (pP == NULL)
    return;

  uint64_t t = nowNs();

  pthread_mutex_lock(&pP->mutex);

  pP->buf.len = 0;
  logPut(pP, corDbLogEncode(&pP->buf, op, pP->seq + 1, t, bodyP));

  pthread_mutex_unlock(&pP->mutex);
}



// -----------------------------------------------------------------------------
//
// corDbPersistAppendId -
//
void corDbPersistAppendId(CorDbPersist* pP, CorDbLogOp op, const char* id)
{
  if (pP == NULL)
    return;

  CorNode idNode = { 0 };

  idNode.type    = CorString;
  idNode.value.s = (char*) id;

  corDbPersistAppend(pP, op, &idNode);
}



// -----------------------------------------------------------------------------
//
// corDbPersistAppendAttrs -
//
// The body is built of COPIES of the entity's member nodes - the node struct only: its children are
// the entity's own, read by the encoder and touched by nobody while the write lock is held. Nothing
// is cloned for the record.
//
#define ATTRS_MAX  64

static bool named(const char* name, const char** names, int n)
{
  for (int i = 0; i < n; i++)
  {
    if ((names[i] != NULL) && (strcmp(names[i], name) == 0))
      return true;
  }

  return false;
}

typedef struct AttrsBody
{
  CorNode setV[ATTRS_MAX];
  CorNode delV[ATTRS_MAX];
  CorNode idN;
  CorNode attrsN;
  CorNode deletedN;
  CorNode bodyN;
} AttrsBody;

//
// attrsBody - the ATTRS_PUT body of 'names' in 'entityP', built in *bP; NULL: too many names, or no id
//
static CorNode* attrsBody(CorNode* entityP, const char** names, int n, AttrsBody* bP)
{
  const char* id = corDbEntityId(entityP);

  if ((n > ATTRS_MAX) || (id == NULL))
    return NULL;

  int nSet = 0;
  int nDel = 0;

  memset(&bP->idN,      0, sizeof(CorNode));
  memset(&bP->attrsN,   0, sizeof(CorNode));
  memset(&bP->deletedN, 0, sizeof(CorNode));
  memset(&bP->bodyN,    0, sizeof(CorNode));

  //
  // The members, in the entity's order: one the write added is at its end, and replay appends it
  // there too
  //
  for (CorNode* mP = entityP->value.head; mP != NULL; mP = mP->next)
  {
    if ((mP->name == NULL) || (strcmp(mP->name, "id") == 0) || (named(mP->name, names, n) == false))
      continue;

    corTreeNodeCopy(&bP->setV[nSet], mP);   // the store's node: a scalar is 32 bytes (CorNode.h)
    bP->setV[nSet].next = NULL;
    if (nSet > 0)
      bP->setV[nSet - 1].next = &bP->setV[nSet];
    ++nSet;
  }

  //
  // The names the entity no longer has: deleted by the write (an attribute set to null in a merge)
  //
  for (int i = 0; i < n; i++)
  {
    if ((names[i] == NULL) || (strcmp(names[i], "id") == 0) || (corTreeLookup(entityP, names[i]) != NULL) || named(names[i], names, i))
      continue;

    memset(&bP->delV[nDel], 0, sizeof(CorNode));
    bP->delV[nDel].name    = (char*) "";
    bP->delV[nDel].type    = CorString;
    bP->delV[nDel].value.s = (char*) names[i];
    if (nDel > 0)
      bP->delV[nDel - 1].next = &bP->delV[nDel];
    ++nDel;
  }

  bP->idN.name    = (char*) "id";
  bP->idN.type    = CorString;
  bP->idN.value.s = (char*) id;

  bP->attrsN.name       = (char*) "attrs";
  bP->attrsN.type       = CorObject;
  bP->attrsN.value.head = (nSet > 0) ? &bP->setV[0] : NULL;
  bP->attrsN.value.tail = (nSet > 0) ? &bP->setV[nSet - 1] : NULL;
  bP->idN.next          = &bP->attrsN;

  if (nDel > 0)
  {
    bP->deletedN.name       = (char*) "deleted";
    bP->deletedN.type       = CorArray;
    bP->deletedN.value.head = &bP->delV[0];
    bP->deletedN.value.tail = &bP->delV[nDel - 1];
    bP->attrsN.next         = &bP->deletedN;
  }

  bP->bodyN.type       = CorObject;
  bP->bodyN.value.head = &bP->idN;
  bP->bodyN.value.tail = (nDel > 0) ? &bP->deletedN : &bP->attrsN;

  return &bP->bodyN;
}

void corDbPersistAppendAttrs(CorDbPersist* pP, CorNode* entityP, const char** names, int n)
{
  if (pP == NULL)
    return;

  AttrsBody body;
  CorNode*  bodyP = attrsBody(entityP, names, n, &body);

  if (bodyP == NULL)
    corDbPersistAppend(pP, CorDbLogEntityPut, entityP);
  else
    corDbPersistAppend(pP, CorDbLogAttrsPut, bodyP);
}



// -----------------------------------------------------------------------------
//
// corDbPersistPreAddAttrs - an ATTRS_PUT body encoded now, before the lock (as corDbPersistPreAdd);
// its index - with lenV[ix] -1 when it could not be (too many names: the caller logs the entity)
//
int corDbPersistPreAddAttrs(CorDbPre* preP, CorNode* entityP, const char** names, int n)
{
  AttrsBody body;

  return corDbPersistPreAdd(preP, attrsBody(entityP, names, n, &body));
}



// -----------------------------------------------------------------------------
//
// corDbPersistHistAppend -
//
void corDbPersistHistAppend(CorDbPersist* pP, const char* body, int bodyLen)
{
  if (pP == NULL)
    return;

  uint32_t crc = corCrc32c(0, body, bodyLen);
  uint64_t t   = nowNs();

  pthread_mutex_lock(&pP->mutex);

  if (pP->hist.fd < 0)                                 // no history log: looked at under 'mutex', a roll replaces the segment
  {
    pthread_mutex_unlock(&pP->mutex);
    return;
  }

  pP->histBuf.len = 0;
  if (corDbLogAppendEncoded(&pP->histBuf, CorDbLogHistInstance, pP->histSeq + 1, t, body, bodyLen, crc) == false)
  {
    COR_E("corDB: out of memory for the history log of '%s' - a history record is NOT persistent", pP->tenant);
    __atomic_store_n(&pP->failed, true, __ATOMIC_RELEASE);
    __atomic_store_n(&pP->histFailed, true, __ATOMIC_RELEASE);
    pauseSet("out of memory for the history log of %s", tenantText(pP));
  }
  else if (segAppend(pP, &pP->hist, "hist", pP->histBuf.buf, pP->histBuf.len) == true)
    ++pP->histSeq;
  else
  {
    __atomic_store_n(&pP->failed, true, __ATOMIC_RELEASE);
    __atomic_store_n(&pP->histFailed, true, __ATOMIC_RELEASE);
    pauseSet("the history log of %s could not take a record", tenantText(pP));
  }

  pthread_mutex_unlock(&pP->mutex);
}



// -----------------------------------------------------------------------------
//
// corDbPersistHistPending -
//
void corDbPersistHistPending(CorDbPersist* pP)
{
  if (pP == NULL)
    return;

  pendingP   = pP;
  pendingSeq = 0;                                      // none of its records is in the store's log
}



// -----------------------------------------------------------------------------
//
// corDbPersistOn - is there a log to write to (--dbDir)
//
bool corDbPersistOn(void)
{
  return flusherUp;
}



// -----------------------------------------------------------------------------
//
// corDbPersistPreAdd - one more body, encoded now; its index
//
int corDbPersistPreAdd(CorDbPre* preP, CorNode* bodyP)
{
  if (preP->full)
    return -1;

  if (preP->n == preP->size)
  {
    int size = (preP->size == 0) ? 4 : preP->size * 2;
    int*      offV = (int*)      corRealloc(preP->offV, size * sizeof(int));
    int*      lenV = (offV != NULL) ? (int*) corRealloc(preP->lenV, size * sizeof(int)) : NULL;
    uint32_t* crcV = (lenV != NULL) ? (uint32_t*) corRealloc(preP->crcV, size * sizeof(uint32_t)) : NULL;

    if (offV != NULL) preP->offV = offV;
    if (lenV != NULL) preP->lenV = lenV;
    if (crcV != NULL) preP->crcV = crcV;
    if (crcV == NULL)
    {
      preP->full = true;
      return -1;
    }

    preP->size = size;
  }

  int ix = preP->n++;

  preP->offV[ix] = preP->buf.len;
  preP->lenV[ix] = -1;

  if ((bodyP != NULL) && (corDbLogBodyEncode(&preP->buf, bodyP, &preP->lenV[ix], &preP->crcV[ix]) == false))
    preP->lenV[ix] = -1;

  return ix;
}



// -----------------------------------------------------------------------------
//
// corDbPersistAppendPre - the record of a pre-encoded body; under the write lock
//
void corDbPersistAppendPre(CorDbPersist* pP, CorDbLogOp op, CorDbPre* preP, int ix, CorNode* bodyP)
{
  if (pP == NULL)
    return;

  if ((ix < 0) || (ix >= preP->n) || (preP->lenV[ix] < 0))
  {
    corDbPersistAppend(pP, op, bodyP);                 // not pre-encoded: here, as before
    return;
  }

  uint64_t t = nowNs();

  pthread_mutex_lock(&pP->mutex);

  pP->buf.len = 0;
  logPut(pP, corDbLogAppendEncoded(&pP->buf, op, pP->seq + 1, t, &preP->buf.buf[preP->offV[ix]], preP->lenV[ix], preP->crcV[ix]));

  pthread_mutex_unlock(&pP->mutex);
}



// -----------------------------------------------------------------------------
//
// corDbPersistPreFree - the cleanup behind COR_DB_PRE
//
void corDbPersistPreFree(CorDbPre* preP)
{
  free(preP->buf.buf);
  free(preP->offV);
  free(preP->lenV);
  free(preP->crcV);
}



// -----------------------------------------------------------------------------
//
// SyncWait - the record a request waits for
//
typedef struct SyncWait
{
  CorDbPersist*  pP;
  uint64_t       seq;
  uint64_t       histSeq;                              // the history appended by then: a write's history is drained after its lock,
                                                       // maybe after the flush that synced its own record
  uint64_t       histRewrites;                         // pP->histRewrites then: once it moved, that history is on the disk
  bool           synced;                               // out: on the disk - false: a failed sync may have lost it
} SyncWait;



// -----------------------------------------------------------------------------
//
// syncWait - kick the flusher, wait for its round to have synced 'seq' (or failed to)
//
// The failure is the round's that should have synced the record: a later round that syncs does not
// bring back what a failed fdatasync dropped - the repair (a snapshot from memory, the history written
// anew) does. A rewritten history numbers its records from 1 again: the history a write waits for is on
// the disk once a rewrite came after it, whatever the numbers. A stop ends the wait - the close syncs
// what is left.
//
static void syncWait(void* arg)
{
  SyncWait*       wP      = (SyncWait*) arg;
  struct timespec until;
  bool            waiting = false;                      // for the repair

  pthread_mutex_lock(&flushMutex);

  while (true)
  {
    if (passedBy(wP->pP))                              // dropped meanwhile: no flush comes, and nothing is left to keep
    {
      wP->synced = true;
      break;
    }

    uint64_t fromSeq     = __atomic_load_n(&wP->pP->failedFromSeq,     __ATOMIC_ACQUIRE);
    uint64_t fromHistSeq = __atomic_load_n(&wP->pP->failedFromHistSeq, __ATOMIC_ACQUIRE);
    bool     rewritten   = (__atomic_load_n(&wP->pP->histRewrites, __ATOMIC_ACQUIRE) != wP->histRewrites);
    bool     covered     = ((fromSeq != 0) && (wP->seq >= fromSeq)) || ((rewritten == false) && (fromHistSeq != 0) && (wP->histSeq >= fromHistSeq));

    if (covered)
    {
      //
      // Its record may be lost - unless the repair writes the store anew from memory, which holds it. It
      // waits for that, 10 s at most
      //
      if (stopping)
      {
        wP->synced = false;
        break;
      }

      if (waiting == false)
      {
        clock_gettime(CLOCK_REALTIME, &until);
        until.tv_sec += 10;
        waiting       = true;
      }

      if (pthread_cond_timedwait(&syncedCond, &flushMutex, &until) == ETIMEDOUT)
      {
        wP->synced = false;
        break;
      }

      continue;
    }

    if ((__atomic_load_n(&wP->pP->syncedSeq, __ATOMIC_ACQUIRE) >= wP->seq) && (rewritten || (__atomic_load_n(&wP->pP->syncedHistSeq, __ATOMIC_ACQUIRE) >= wP->histSeq)))
    {
      wP->synced = true;
      break;
    }

    if (stopping == true)
    {
      wP->synced = true;
      break;
    }

    kicked = true;
    pthread_cond_signal(&kickCond);
    pthread_cond_wait(&syncedCond, &flushMutex);
  }

  pthread_mutex_unlock(&flushMutex);
}



// -----------------------------------------------------------------------------
//
// corDbPersistSyncWait -
//
// In a coroutine the wait runs on a thread of its own and the loop serves the rest (corCoBlocking);
// on a worker thread it is a plain wait. Either way, after the tenant's lock is released.
//
CorDbKeep corDbPersistSyncWait(void)
{
  CorDbPersist* pP     = pendingP;
  SyncWait      w      = { pP, pendingSeq, 0, 0, false };
  bool          failed = pendingFailed;

  pendingP      = NULL;
  pendingFailed = false;

  if (failed == true)
    return CorDbNotLogged;

  if (pP == NULL)
    return CorDbKept;

  //
  // With any --dbSync: a record at or after the first one a failed sync may have lost is not kept,
  // whether its own sync is still to come or not - a load stops before it
  //
  uint64_t fromSeq = __atomic_load_n(&pP->failedFromSeq, __ATOMIC_ACQUIRE);

  if ((fromSeq != 0) && (w.seq >= fromSeq))
    return CorDbNotSynced;

  //
  // Its history: appended by this thread or by another one that drained it (corDbHistoryDrain) - so what tells is the
  // log's state, not what this thread saw. With --dbSync request, a failed sync is waited out (syncWait)
  //
  if (__atomic_load_n(&pP->histFailed, __ATOMIC_ACQUIRE) == true)
  {
    if (__atomic_load_n(&pP->failedFromHistSeq, __ATOMIC_ACQUIRE) == 0)
      return CorDbNotLogged;
    if (syncMode != SyncRequest)
      return CorDbNotSynced;
  }

  if (syncMode != SyncRequest)
    return CorDbKept;

  pthread_mutex_lock(&pP->mutex);
  w.histSeq      = pP->histSeq;                        // drained before this (corDbStoreUnlock): it covers this write's history
  w.histRewrites = pP->histRewrites;                   // set with histSeq, under 'mutex'
  pthread_mutex_unlock(&pP->mutex);

  CorRestState* savedP = corRestP;                     // corCoBlocking: the thread may be rebound meanwhile

  corCoBlocking(syncWait, &w);
  corRestP = savedP;

  return (w.synced == true) ? CorDbKept : CorDbNotSynced;
}



// -----------------------------------------------------------------------------
//
// unescape - a tenant directory's name back to the tenant's (tenantDir's inverse); false if it is not one
//
static bool unescape(const char* dir, char* out, int outSize)
{
  int o = 0;

  for (const char* p = dir; *p != 0; p++)
  {
    if (o >= outSize - 1)
      return false;

    if (*p != '%')
    {
      out[o++] = *p;
      continue;
    }

    unsigned int c;

    if ((p[1] == 0) || (p[2] == 0) || (sscanf(&p[1], "%2X", &c) != 1))
      return false;

    out[o++] = (char) c;
    p += 2;
  }

  out[o] = 0;
  return (o > 0);
}



// -----------------------------------------------------------------------------
//
// dirDelete - a directory and the files in it; false: it is still there (errno says why)
//
static bool dirDelete(const char* dir)
{
  DIR* dirP = opendir(dir);

  if (dirP == NULL)
    return (errno == ENOENT);

  struct dirent* entryP;
  char           path[1400];

  while ((entryP = readdir(dirP)) != NULL)
  {
    if ((strcmp(entryP->d_name, ".") == 0) || (strcmp(entryP->d_name, "..") == 0))
      continue;

    snprintf(path, sizeof(path), "%s/%s", dir, entryP->d_name);
    if (unlink(path) != 0)
      COR_W("corDB: '%s' not deleted: %s", path, strerror(errno));
  }

  closedir(dirP);
  return (rmdir(dir) == 0);
}



// -----------------------------------------------------------------------------
//
// corDbPersistTenants - every tenant with a directory in --dbDir, created and loaded
//
// At start, before the broker loads its subscription and registration caches - which walk the
// tenants it knows. The default tenant's store is built by corDbInit itself.
//
bool corDbPersistTenants(void)
{
  if (flusherUp == false)
    return true;

  DIR* dirP = opendir(corDbDir);

  if (dirP == NULL)
  {
    COR_E("corDB: --dbDir '%s': %s", corDbDir, strerror(errno));
    return false;
  }

  bool ok = true;

  struct dirent* entryP;

  while ((errno = 0, entryP = readdir(dirP)) != NULL)
  {
    if (strncmp(entryP->d_name, DROPPED, sizeof(DROPPED) - 1) == 0)   // a drop that did not get to its end (corDbPersistDrop)
    {
      char gone[1024];

      snprintf(gone, sizeof(gone), "%s/%s", corDbDir, entryP->d_name);
      if (dirDelete(gone) == false)
        COR_W("corDB: '%s', of a dropped tenant, not deleted: %s", gone, strerror(errno));
      continue;
    }

    if ((entryP->d_name[0] == '.') || (strcmp(entryP->d_name, "_") == 0) || (strncmp(entryP->d_name, "_storageFormat", 14) == 0))
      continue;                                        // not a tenant: the default tenant's, the storage format (and its .tmp)

    char        name[256];
    const char* escaped  = entryP->d_name;
#if CORDB_RESERVED_TENANTS
    int         markLen  = strlen(TENANT_RESERVED_DB_MARK);
    bool        reserved = (strncmp(escaped, TENANT_RESERVED_DB_MARK, markLen) == 0);

    if (reserved == true)
      escaped = &escaped[markLen];
#endif

    if (unescape(escaped, name, sizeof(name)) == false)
    {
      COR_W("corDB: '%s/%s' is not a tenant directory - left alone", corDbDir, entryP->d_name);
      continue;
    }

    //
    // A directory, and by the name this tenant's has: 'lost+found', at the root of a file system of its own, is not
    //
    char        own[512];
    char        ownPath[1024];
    struct stat ownStat;

#if CORDB_RESERVED_TENANTS
    tenantDir(name, reserved, own, sizeof(own));
#else
    tenantDir(name, false, own, sizeof(own));
#endif
    snprintf(ownPath, sizeof(ownPath), "%s/%s", corDbDir, entryP->d_name);

    bool isOwn = (strcmp(own, entryP->d_name) == 0) && (stat(ownPath, &ownStat) == 0);

    if ((isOwn == false) && (strcmp(own, entryP->d_name) == 0) && (errno != ENOENT))
    {
      COR_E("corDB: '%s': %s - the broker does not start without it", ownPath, strerror(errno));
      ok = false;
      break;
    }

    if ((isOwn == false) || (S_ISDIR(ownStat.st_mode) == 0))
    {
      COR_W("corDB: '%s' is not a tenant directory - left alone", ownPath);
      continue;
    }

#if CORDB_RESERVED_TENANTS
    //
    // A reserved tenant's directory reserves the name - whether or not --reservedTenants (or the plugin that
    // reserves it, loaded later) says so: its data is here, and an ordinary tenant of the name would not find it
    //
    // An ordinary tenant's directory of the name too: that one is served (ordinary data wins), this one left alone
    if (reserved == true)
    {
      char        ordinary[512];
      char        path[1024];
      struct stat st;

      tenantDir(name, false, ordinary, sizeof(ordinary));
      snprintf(path, sizeof(path), "%s/%s", corDbDir, ordinary);
      if (stat(path, &st) == 0)
      {
        COR_E("corDB: '%s/%s' left alone - '%s' is an ordinary tenant's too ('%s' is served); nothing deleted", corDbDir, entryP->d_name, name, path);
        continue;
      }
    }

    if ((reserved == true) && (tenantReserve(name) == false))
    {
      COR_E("corDB: '%s/%s': the tenant '%s' could not be reserved - left alone", corDbDir, entryP->d_name, name);
      continue;
    }

    //
    // An ordinary tenant's directory, and the name reserved (--reservedTenants): made a reserved tenant, in a
    // directory of its own, this one's data would never be seen. Ordinary data wins - the name stays an ordinary
    // tenant's; the broker starts
    //
    if ((reserved == false) && (tenantIsReserved(name) == true))
    {
      tenantUnreserve(name);
      COR_W("corDB: '%s' is not reserved - '%s/%s' holds an ordinary tenant's data under the name; move it, or reserve another name",
            name, corDbDir, entryP->d_name);
    }
#endif

    Tenant* tP = tenantGetOrCreate(name);

    if ((tP == NULL) || (corDbStoreOf(tP) == NULL))    // built - and so loaded - now, not on the first request
    {
      COR_E("corDB: '%s/%s': the tenant '%s' could not be opened - the broker does not start without it", corDbDir, entryP->d_name, name);
      ok = false;
      break;
    }
  }

  if ((entryP == NULL) && (errno != 0))              // a tenant may not have been seen
  {
    COR_E("corDB: reading --dbDir '%s': %s", corDbDir, strerror(errno));
    ok = false;
  }

  closedir(dirP);
  return ok;
}



// -----------------------------------------------------------------------------
//
// corDbPersistClose -
//
void corDbPersistClose(void)
{
  if (flusherUp == false)
    return;

  pthread_mutex_lock(&flushMutex);
  __atomic_store_n(&stopping, true, __ATOMIC_RELEASE);  // read without the mutex by a snapshot under way (snapWrite)
  pthread_cond_signal(&kickCond);
  pthread_cond_signal(&snapCond);
  pthread_mutex_unlock(&flushMutex);

  pthread_join(flusherTid, NULL);
  pthread_join(snapTid, NULL);                         // a snapshot it is taking is finished first
  flusherUp = false;

  //
  // The last round: no request runs any more, so what is in a buffer now is all there will be.
  // Then a snapshot per tenant (§ 5a step 3) - the next start loads it and has no log to replay. A
  // stop killed during the snapshots has lost nothing: the logs are written and synced already.
  //
  flushAll();

  for (CorDbPersist* pP = persistList; pP != NULL; pP = pP->next)
  {
    if ((pP->sinceSnapBytes != 0) && (passedBy(pP) == false))   // written since the last snapshot
      snapshot(pP, NULL);
  }

  CorDbPersist* nextP;

  for (CorDbPersist* pP = persistList; pP != NULL; pP = nextP)
  {
    nextP = pP->next;

    if (pP->dropped == false)
    {
      segFinish(&pP->log, true);                       // cut to its records, synced whatever --dbSync says
      segFinish(&pP->hist, true);
    }

    if (__atomic_load_n(&pP->failed, __ATOMIC_ACQUIRE) == true)
      COR_E("corDB: the log of '%s' had a write error - what it lost is in the errors above", pP->tenant);

    //
    // Its store forgets it: a tenant released after the stop (a Snapshot's, by a capture that ends late)
    // finds no log to release
    //
    if (pP->dropped)
      pP->storeP->droppedPersistP = NULL;
    else
      pP->storeP->persistP = NULL;

    persistFree(pP);
  }

  persistList = NULL;

  reapFree(reapList);                                  // released, and no walk ended since: none runs now
  reapList = NULL;
  COR_I("corDB: logs written and synced");

  if (dirLockFd != -1)                                 // the logs are closed: --dbDir is free for the next process
  {
    close(dirLockFd);
    dirLockFd = -1;
  }
}



// -----------------------------------------------------------------------------
//
// corDbPersistDropping -
//
void corDbPersistDropping(CorDbPersist* pP)
{
  if (pP != NULL)
    __atomic_store_n(&pP->dropped, true, __ATOMIC_RELEASE);
}



// -----------------------------------------------------------------------------
//
// corDbPersistDrop -
//
void corDbPersistDrop(CorDbPersist* pP)
{
  if (pP == NULL)
    return;

  pthread_mutex_lock(&pP->ioMutex);                    // see snapshot(): the claim and the mark under one mutex
  __atomic_store_n(&pP->dropped, true, __ATOMIC_RELEASE);
  pthread_mutex_unlock(&pP->ioMutex);

  //
  // A snapshot in progress ends at its next slice - the store was emptied and its cursor cleared under
  // the write lock (corDbTenantDrop) - and writes no file once it sees the mark
  //
  for (;;)
  {
    pthread_mutex_lock(&pP->ioMutex);
    bool snapshotting = pP->snapshotting;
    pthread_mutex_unlock(&pP->ioMutex);

    if (snapshotting == false)
      break;

    struct timespec pause = { 0, 1000 * 1000 };
    nanosleep(&pause, NULL);
  }

  pthread_mutex_lock(&pP->ioMutex);
  pthread_mutex_lock(&pP->mutex);

  segFinish(&pP->log,  false);
  segFinish(&pP->hist, false);

  for (int ix = 0; ix < pP->retiredN; ix++)
    segFinish(&pP->retired[ix], false);
  pP->retiredN = 0;

  pthread_mutex_unlock(&pP->mutex);
  pthread_mutex_unlock(&pP->ioMutex);

  compressForget(pP->dir);

  //
  // Out of the tenants' directories in one step, on the disk before a file of it is deleted: whenever the broker ends, the next
  // start has all of the tenant or nothing. What is left of it is deleted then
  //
  char gone[1024];

  snprintf(gone, sizeof(gone), "%s/" DROPPED "%s", corDbDir, &pP->dir[strlen(corDbDir) + 1]);
  dirDelete(gone);                                     // what an earlier drop of it left, if any

  if (rename(pP->dir, gone) != 0)
  {
    COR_W("corDB: dropping tenant '%s': renaming its directory '%s': %s", pP->tenant, pP->dir, strerror(errno));
    strcpy(gone, pP->dir);
  }
  else if (syncMode != SyncNone)
    syncDir(corDbDir);

  if (dirDelete(gone) == false)
    COR_W("corDB: dropping tenant '%s': its directory '%s' not deleted: %s", pP->tenant, gone, strerror(errno));
  else
    COR_I("corDB: tenant '%s' dropped - its directory '%s' deleted", pP->tenant, pP->dir);
}



// -----------------------------------------------------------------------------
//
// corDbPersistRelease -
//
void corDbPersistRelease(CorDbPersist* pP)
{
  if (pP == NULL)
    return;

  //
  // Marked under ioMutex, then a snapshot that claimed the node before the mark is waited for - see
  // snapshot(). After that no thread of this file touches the tenant's store.
  //
  pthread_mutex_lock(&pP->ioMutex);
  __atomic_store_n(&pP->closed, true, __ATOMIC_RELEASE);
  pthread_mutex_unlock(&pP->ioMutex);

  for (;;)
  {
    pthread_mutex_lock(&pP->ioMutex);
    bool snapshotting = pP->snapshotting;
    pthread_mutex_unlock(&pP->ioMutex);

    if (snapshotting == false)
      break;

    struct timespec pause = { 0, 1000 * 1000 };
    nanosleep(&pause, NULL);
  }

  //
  // A tenant that was not dropped keeps its files: what is buffered is written and synced, the segments
  // cut and closed - as corDbPersistClose does for every tenant at a stop
  //
  if (__atomic_load_n(&pP->dropped, __ATOMIC_ACQUIRE) == false)
  {
    pthread_mutex_lock(&pP->ioMutex);
    flushLocked(pP);

    pthread_mutex_lock(&pP->mutex);
    segFinish(&pP->log,  true);
    segFinish(&pP->hist, true);
    for (int ix = 0; ix < pP->retiredN; ix++)
      segFinish(&pP->retired[ix], true);
    pP->retiredN = 0;
    pthread_mutex_unlock(&pP->mutex);
    pthread_mutex_unlock(&pP->ioMutex);

    if (__atomic_load_n(&pP->failed, __ATOMIC_ACQUIRE) == true)
      COR_E("corDB: the log of '%s' had a write error - what it lost is in the errors above", pP->tenant);
  }

  COR_T(0, "corDB: the log of '%s' released", pP->tenant);

  //
  // Out of the list. Freed now if no walk is under way, else by the last walk to end (walkEnd)
  //
  CorDbPersist* deadP = NULL;

  pthread_mutex_lock(&flushMutex);

  CorDbPersist** prevPP = &persistList;

  while ((*prevPP != NULL) && (*prevPP != pP))
    prevPP = &(*prevPP)->next;

  if (*prevPP == pP)
    __atomic_store_n(prevPP, (CorDbPersist*) __atomic_load_n(&pP->next, __ATOMIC_ACQUIRE), __ATOMIC_RELEASE);

  pP->reapNext = reapList;
  reapList     = pP;

  if (walkers == 0)
  {
    deadP    = reapList;
    reapList = NULL;
  }

  pthread_mutex_unlock(&flushMutex);

  reapFree(deadP);                                     // pP among them, perhaps - not to be touched below
}
