//
// FILE            testDb.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <dirent.h>                                      // opendir
#include <errno.h>                                       // errno
#include <fcntl.h>                                       // open
#include <stdarg.h>                                      // va_list
#if defined(__linux__)
#include <signal.h>                                      // SIGKILL
#include <sys/prctl.h>                                   // prctl
#endif
#if defined(__has_include)
#if __has_include(<valgrind/valgrind.h>)
#include <valgrind/valgrind.h>                           // VALGRIND_CLO_CHANGE
#endif
#endif
#include <pthread.h>                                     // pthread_mutex_lock
#include <stddef.h>                                      // offsetof
#include <stdio.h>                                       // snprintf
#include <stdlib.h>                                      // mkdtemp
#include <string.h>                                      // strcmp
#include <sys/mman.h>                                    // mmap
#include <sys/stat.h>                                    // mkdir
#include <sys/wait.h>                                    // waitpid
#include <time.h>                                        // nanosleep
#include <unistd.h>                                      // fork

#include "corAlloc/corAllocBufferInit.h"                 // corAllocBufferInit
#include "corAlloc/corAlloc.h"                           // corAlloc
#include "corJson/corJsonParse.h"                        // corJsonParse
#include "corJson/corJsonRender.h"                       // corJsonFastRender
#include "corJson/corJsonRenderSize.h"                   // corJsonFastRenderSize
#include "corJsonld/corJsonld.h"                         // corLdInit
#include "corLog/corLogInit.h"                           // corLogInit
#include "corNgsild/corNgsild.h"                         // ldApiEntityToDbModel, ldInit
#include "corNgsild/ldCoreTermIds.h"                     // ldCoreTermIdsInit
#include "corNgsild/ldExtensionTerms.h"                  // ldTemporalTermsAdd
#include "corRest/CorRestState.h"                        // corRest
#include "corRest/corRestStateInit.h"                    // corRestStateInit
#include "corNgsild/ldEntityMerge.h"                     // ldEntityMerge
#include "corTree/corTreeBuilder.h"                      // corTreeArray
#include "corTree/corTreeLookup.h"                       // corTreeLookup

#include "corDB/corDbGlobals.h"                          // corDbDir

#include "testDb.h"                                      // Own interface



#ifdef COR_TEST_COVERAGE
extern void __gcov_dump(void);
#endif

extern void dbRegister(DbDriver* driverP);

char            testDir[64];
char            dbDir[128];
uint64_t        requestTime = 1700000000000000000ULL;

static char     logPath[128];
static int*     failuresP;                               // shared with the lives of the test
static int*     startedP;
static int      failedHere;                              // in this process
static uint64_t rndState = 1;
static pid_t    ownerPid;



// -----------------------------------------------------------------------------
//
// dbChecked - a failed check, seen by the process that made this one too
//
bool dbChecked(bool ok)
{
  if ((ok == false) && (failuresP != NULL))
  {
    __atomic_add_fetch(failuresP, 1, __ATOMIC_SEQ_CST);
    ++failedHere;
  }

  return ok;
}



//
// dbCheck, ... - the runner's checks, from any thread: one at a time
//
static pthread_mutex_t checkMutex = PTHREAD_MUTEX_INITIALIZER;

bool dbCheck(bool ok, const char* text, const char* file, int line)
{
  pthread_mutex_lock(&checkMutex);
  dbChecked(corUnitTestCheck(ok, text, file, line));
  pthread_mutex_unlock(&checkMutex);
  return ok;
}

bool dbCheckInt(long long value, long long expected, const char* text, const char* file, int line)
{
  pthread_mutex_lock(&checkMutex);
  bool ok = dbChecked(corUnitTestCheckInt(value, expected, text, file, line));
  pthread_mutex_unlock(&checkMutex);
  return ok;
}

bool dbCheckStr(const char* value, const char* expected, const char* text, const char* file, int line)
{
  pthread_mutex_lock(&checkMutex);
  bool ok = dbChecked(corUnitTestCheckStr(value, expected, text, file, line));
  pthread_mutex_unlock(&checkMutex);
  return ok;
}



// -----------------------------------------------------------------------------
//
// noDownload - the core @context is built in; nothing else is asked for
//
static char* noDownload(const char* url, int* statusCodeP)
{
  *statusCodeP = 404;
  return NULL;
}



// -----------------------------------------------------------------------------
//
// dirEmpty - a directory and what is in it
//
void dirEmpty(const char* path)
{
  DIR* dirP = opendir(path);

  if (dirP == NULL)
    return;

  for (struct dirent* eP = readdir(dirP); eP != NULL; eP = readdir(dirP))
  {
    char        sub[600];
    struct stat st;

    if ((strcmp(eP->d_name, ".") == 0) || (strcmp(eP->d_name, "..") == 0))
      continue;

    snprintf(sub, sizeof(sub), "%s/%s", path, eP->d_name);
    if (lstat(sub, &st) != 0)
      continue;

    if (S_ISDIR(st.st_mode))
    {
      chmod(sub, 0755);
      dirEmpty(sub);
      rmdir(sub);
    }
    else
      unlink(sub);
  }

  closedir(dirP);
}



// -----------------------------------------------------------------------------
//
// testDirRemove - at the end of the test's own process, not of the lives it forked
//
static void testDirRemove(void)
{
  if ((getpid() == ownerPid) && (strncmp(testDir, "/tmp/corDBTest.", 15) == 0) && (getenv("COR_DB_TEST_KEEP") == NULL))
  {
    dirEmpty(testDir);
    rmdir(testDir);
  }
}



// -----------------------------------------------------------------------------
//
// dbDirNew - the test's directory, the log, the core @context: once per test
//
void dbDirNew(void)
{
  static CorAlloc contextAlloc;
  static char     contextBuffer[64 * 1024];

  ownerPid = getpid();
  snprintf(testDir, sizeof(testDir), "/tmp/corDBTest.XXXXXX");
  if (mkdtemp(testDir) == NULL)
  {
    printf("  no directory: %s\n", strerror(errno));
    exit(1);
  }
  atexit(testDirRemove);

  snprintf(dbDir, sizeof(dbDir), "%s/db", testDir);
  mkdir(dbDir, 0755);

  failuresP = mmap(NULL, 4096, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
  startedP  = &failuresP[1];                             // [2...]: dbParallel's processes'

  logNew();

  corAllocBufferInit(&contextAlloc, contextBuffer, sizeof(contextBuffer), 256 * 1024, NULL, "context");
  if ((corLdInit(&contextAlloc, NULL, noDownload, NULL) != 0) || (ldTemporalTermsAdd(&contextAlloc) != 0) || (ldCoreTermIdsInit(&contextAlloc) != 0) || (ldInit() != 0))
  {
    printf("  no core @context\n");
    exit(1);
  }

  corDbDir          = dbDir;
  corDbSyncInterval = 5;
}



// -----------------------------------------------------------------------------
//
// leakCheck - valgrind's search for leaks when this process ends: off while a store is open - it is not freed in a crash, and the
// search reads all that is mapped, past the end of a log's file too
//
static void leakCheck(bool on)
{
#ifdef VALGRIND_CLO_CHANGE
  if (on)
    VALGRIND_CLO_CHANGE("--leak-check=full");
  else
    VALGRIND_CLO_CHANGE("--leak-check=no");
#else
  (void) on;
#endif
}



// -----------------------------------------------------------------------------
//
// dbInitHere -
//
bool dbInitHere(void)
{
  leakCheck(false);
  dbRegister(&db);
  request();

  return db.init() == 0;
}



// -----------------------------------------------------------------------------
//
// endWithParent - a test that is stopped takes its processes with it
//
static void endWithParent(void)
{
#if defined(__linux__)
  prctl(PR_SET_PDEATHSIG, SIGKILL);
#endif
}



// -----------------------------------------------------------------------------
//
// testMul - how many times slower this flavour runs than a plain debug build, for sizing the hang catchers
//           and the disk-failure tests' background-pause waits. A sanitiser instruments every memory access,
//           valgrind far more, and on a loaded CI runner the forked children share few cores on top of that.
//           Keyed off COR_DB_TEST_STEP (testStep): 1 plain, 5 asan/ubsan, 29 tsan, 67 valgrind.
//
static int testMul(void)
{
  int s = testStep();

  return (s > 50) ? 6 : (s > 10) ? 4 : (s > 3) ? 2 : 1;
}



// -----------------------------------------------------------------------------
//
// testPauseMs - how long the disk-failure tests wait for a background persist pause to engage or clear before
//               giving up: a few milliseconds unloaded, but it grows with the flavour's slowness
//
int testPauseMs(void)
{
  return 60000 * testMul();                              // one engage-or-clear wait at most (if the engage fails the store is not
                                                         // paused, so the clear check returns at once), so this stays under the broker's alarm
}



// -----------------------------------------------------------------------------
//
// dbRun -
//
DbRan dbRun(DbEnd end, void (*func)(void* arg), void* arg)
{
  int status = 0;

  *startedP = 0;
  fflush(NULL);

  pid_t pid = fork();

  if (pid == 0)
  {
    endWithParent();
    alarm(90 * testMul());                               // a hang catcher, not a deadline: the disk-failure tests run a broker
                                                         // that waits seconds for a background persist pause to engage and clear,
                                                         // which a sanitiser or valgrind on a loaded runner stretches - so it
                                                         // scales with the flavour; still only a true hang trips it
    failedHere = 0;

    if (dbInitHere() == false)
    {
      fflush(stdout);
#ifdef COR_TEST_COVERAGE
      __gcov_dump();
#endif
      _exit(1);
    }

    *startedP = 1;
    if (func != NULL)
      func(arg);

    if (end == DbClose)
    {
      db.close();
      leakCheck(true);
    }

    fflush(stdout);
#ifdef COR_TEST_COVERAGE
    __gcov_dump();
#endif
    _exit((failedHere == 0) ? 0 : 3);
  }

  if ((pid < 0) || (waitpid(pid, &status, 0) != pid))
    return DbFailed;

  if (WIFSIGNALED(status))
  {
    printf("  a broker's life ended by signal %d (%s)\n", WTERMSIG(status), strsignal(WTERMSIG(status)));
    dbChecked(false);
    return DbFailed;
  }

  if (WEXITSTATUS(status) == 3)
    return DbFailed;

  if (WEXITSTATUS(status) == 0)
    return DbRanOk;

  if ((*startedP == 0) && (WEXITSTATUS(status) == 1))
    return DbRefused;

  printf("  a broker's life ended with status %d\n", WEXITSTATUS(status));
  dbChecked(false);
  return DbFailed;
}



// -----------------------------------------------------------------------------
//
// dbParallel -
//
static void parallelWait(int n, const pid_t* pidV, int started)
{
  int   status = 0;
  pid_t pid    = waitpid(-1, &status, 0);

  if ((pid > 0) && (status == 0))
    return;

  for (int ix = 0; ix < started; ix++)
  {
    if (pidV[ix] == pid)
      printf("  process %d of %d ended with status 0x%x\n", ix, n, status);
  }
  dbChecked(corUnitTestCheck(false, "a process ended well", __FILE__, __LINE__));
}

int dbParallelMax = 3;                                   // how many of dbParallel's children run at once (plus a store process under
                                                         // each). A test whose pause engages or clears on the broker's flusher thread
                                                         // (a sync of a failing disk, not a synchronous refusal) lowers this so the
                                                         // brokers do not oversubscribe a small runner and starve that thread.

void dbParallel(int n, void (*func)(int ix))
{
  pid_t pidV[64];
  int   running = 0;

  if (testMul() > 1)                                     // a sanitiser or valgrind run, slow and heavily oversubscribed on CI:
    alarm(150 * testMul());                              // give the whole test more than corUnitTest's default before it is taken for hung

  for (int ix = 0; ix < n; ix++)
  {
    if (running == dbParallelMax)                        // each has a store's process below it: on a small runner, fewer at once
    {
      parallelWait(n, pidV, ix);
      --running;
    }

    fflush(NULL);
    pidV[ix] = fork();

    if (pidV[ix] == 0)
    {
      endWithParent();
      alarm(120 * testMul());                            // a hang catcher, not a deadline: the disk-failure tests wait seconds
                                                         // for a background pause to engage or clear, which a sanitiser or
                                                         // valgrind on a loaded runner stretches - so it scales with the flavour

      snprintf(&testDir[strlen(testDir)], sizeof(testDir) - strlen(testDir), "/%d", ix);
      mkdir(testDir, 0755);
      snprintf(dbDir, sizeof(dbDir), "%s/db", testDir);
      mkdir(dbDir, 0755);
      startedP = &failuresP[2 + ix];
      failedHere = 0;
      func(ix);
      fflush(stdout);
#ifdef COR_TEST_COVERAGE
      __gcov_dump();
#endif
      _exit(0);
    }

    if (pidV[ix] < 0)
      dbChecked(corUnitTestCheck(false, "a process started", __FILE__, __LINE__));
    else
      ++running;
  }

  for (; running > 0; running--)
    parallelWait(n, pidV, n);

  corUnitTestCheckInt(*failuresP, 0, "the checks that failed in the processes", __FILE__, __LINE__);
}



// -----------------------------------------------------------------------------
//
// dbPath -
//
const char* dbPath(const char* fmt, ...)
{
  static char pathV[16][600];
  static int  ix = 0;
  char*       out = pathV[ix++ % 16];
  int         len = snprintf(out, sizeof(pathV[0]), "%s/", testDir);
  va_list     ap;

  va_start(ap, fmt);
  vsnprintf(&out[len], sizeof(pathV[0]) - len, fmt, ap);
  va_end(ap);

  return out;
}



// -----------------------------------------------------------------------------
//
// fileRead -
//
char* fileRead(const char* path, long long* lenP)
{
  int         fd = open(path, O_RDONLY);
  struct stat st;

  if (lenP != NULL)
    *lenP = 0;
  if (fd < 0)
    return NULL;

  fstat(fd, &st);

  char*     buf = malloc(st.st_size + 1);
  long long len = 0;

  while (len < st.st_size)
  {
    ssize_t n = read(fd, &buf[len], st.st_size - len);

    if (n <= 0)
      break;
    len += n;
  }
  close(fd);

  buf[len] = 0;
  if (lenP != NULL)
    *lenP = len;

  return buf;
}



// -----------------------------------------------------------------------------
//
// fileWrite -
//
void fileWrite(const char* path, const char* buf, long long len)
{
  int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);

  if (fd < 0)
  {
    printf("  '%s' cannot be written: %s\n", path, strerror(errno));
    dbChecked(false);
    return;
  }

  for (long long done = 0; done < len; )
  {
    ssize_t n = write(fd, &buf[done], len - done);

    if (n <= 0)
      break;
    done += n;
  }
  close(fd);
}



// -----------------------------------------------------------------------------
//
// fileIs -
//
bool fileIs(const char* path)
{
  struct stat st;

  return stat(path, &st) == 0;
}



// -----------------------------------------------------------------------------
//
// dirCopy -
//
void dirCopy(const char* from, const char* to)
{
  mkdir(to, 0755);
  dirEmpty(to);

  DIR* dirP = opendir(from);

  if (dirP == NULL)
    return;

  for (struct dirent* eP = readdir(dirP); eP != NULL; eP = readdir(dirP))
  {
    char        a[600];
    char        b[600];
    struct stat st;

    if ((strcmp(eP->d_name, ".") == 0) || (strcmp(eP->d_name, "..") == 0))
      continue;

    snprintf(a, sizeof(a), "%s/%s", from, eP->d_name);
    snprintf(b, sizeof(b), "%s/%s", to,   eP->d_name);
    if (stat(a, &st) != 0)
      continue;

    if (S_ISDIR(st.st_mode))
      dirCopy(a, b);
    else
    {
      long long len;
      char*     buf = fileRead(a, &len);

      if (buf != NULL)
      {
        fileWrite(b, buf, len);
        free(buf);
      }
    }
  }

  closedir(dirP);
}



// -----------------------------------------------------------------------------
//
// dirCount -
//
int dirCount(const char* path, const char* prefix)
{
  DIR* dirP = opendir(path);
  int  n    = 0;

  if (dirP == NULL)
    return -1;

  for (struct dirent* eP = readdir(dirP); eP != NULL; eP = readdir(dirP))
  {
    if (((eP->d_name[0] != '.') || (prefix[0] == '.')) && (strncmp(eP->d_name, prefix, strlen(prefix)) == 0))
      ++n;
  }
  closedir(dirP);

  return n;
}



// -----------------------------------------------------------------------------
//
// logNew -
//
void logNew(void)
{
  snprintf(logPath, sizeof(logPath), "%s/corDB.log", testDir);
  corLogInit("corDB", testDir, false, "INFO", NULL, false, false);
}



// -----------------------------------------------------------------------------
//
// logHas -
//
bool logHas(const char* what)
{
  long long len = 0;
  char*     buf = fileRead(logPath, &len);
  bool      has = false;

  // Not one string: a message may have a zero in it
  for (long long ix = 0; (has == false) && (buf != NULL) && (ix < len); ix += (long long) strlen(&buf[ix]) + 1)
    has = (strstr(&buf[ix], what) != NULL);

  if (buf != NULL) free(buf);

  return has;
}



// -----------------------------------------------------------------------------
//
// testStep -
//
int testStep(void)
{
  const char* step = getenv("COR_DB_TEST_STEP");

  return ((step != NULL) && (atoi(step) > 0)) ? atoi(step) : 1;
}



// -----------------------------------------------------------------------------
//
// msSleep -
//
void msSleep(int ms)
{
  struct timespec ts = { ms / 1000, (ms % 1000) * 1000000L };

  nanosleep(&ts, NULL);
}



// -----------------------------------------------------------------------------
//
// request -
//
void request(void)
{
  if (corRest.kallocP != NULL)
    corRestStateRelease();

  corRestStateInit(NULL, "/", "GET");
  corRest.requestStartTime = __atomic_add_fetch(&requestTime, 1000000000ULL, __ATOMIC_SEQ_CST);
}

void requestEnd(void)
{
  if (corRest.kallocP != NULL)
    corRestStateRelease();
}



// -----------------------------------------------------------------------------
//
// parse - JSON written with ' for ", in the request's memory
//
static CorNode* parse(const char* fmt, va_list ap)
{
  va_list ap2;

  va_copy(ap2, ap);
  int   len = vsnprintf(NULL, 0, fmt, ap2);
  char* buf = corAlloc(corRest.kallocP, len + 1);
  va_end(ap2);
  vsnprintf(buf, len + 1, fmt, ap);

  for (char* p = buf; *p != 0; p++)
  {
    if (*p == '\'')
      *p = '"';
  }

  CorNode* nodeP = corJsonParse(corRest.corJsonP, buf);

  if (nodeP == NULL)
  {
    printf("  not JSON: %s\n", fmt);
    exit(1);
  }

  return nodeP;
}



// -----------------------------------------------------------------------------
//
// json -
//
CorNode* json(const char* fmt, ...)
{
  va_list ap;

  va_start(ap, fmt);
  CorNode* nodeP = parse(fmt, ap);
  va_end(ap);

  return nodeP;
}



// -----------------------------------------------------------------------------
//
// valueMembersMark - the members that hold an Attribute's value, marked as the expansion marks them: no sub-attributes
//
static void valueMembersMark(CorNode* nodeP)
{
  static const char* nameV[] = { "value", "object", "languageMap", "vocab", "json", "valueList", "objectList" };

  for (CorNode* childP = nodeP->value.head; childP != NULL; childP = childP->next)
  {
    bool isValue = false;

    for (unsigned ix = 0; (childP->name != NULL) && (ix < sizeof(nameV) / sizeof(nameV[0])); ix++)
      isValue = isValue || (strcmp(childP->name, nameV[ix]) == 0);

    if (isValue == true)
      childP->flags |= KJF_ATTR_TERM;
    else if ((childP->type == CorObject) || (childP->type == CorArray))
      valueMembersMark(childP);
  }
}

static CorNode* storeForm(CorNode* entityP)
{
  valueMembersMark(entityP);
  ldApiEntityToDbModel(entityP, corRest.kallocP, 0);
  return entityP;
}



// -----------------------------------------------------------------------------
//
// entity -
//
CorNode* entity(const char* fmt, ...)
{
  va_list ap;

  va_start(ap, fmt);
  CorNode* nodeP = parse(fmt, ap);
  va_end(ap);

  return storeForm(nodeP);
}



// -----------------------------------------------------------------------------
//
// text -
//
const char* text(CorNode* nodeP)
{
  if (nodeP == NULL)
    return "NULL";

  char* buf = corAlloc(corRest.kallocP, corJsonFastRenderSize(nodeP) + 16);

  corJsonFastRender(nodeP, buf);
  return buf;
}



// -----------------------------------------------------------------------------
//
// entityPut -
//
int entityPut(Tenant* tP, const char* fmt, ...)
{
  va_list ap;

  request();
  va_start(ap, fmt);
  CorNode* entityP = storeForm(parse(fmt, ap));
  va_end(ap);

  return db.entityCreate(tP, corTreeLookup(entityP, "id")->value.s, entityP);
}



// -----------------------------------------------------------------------------
//
// membersSorted - a copy with the members by name, 'levels' deep: JSON gives their order no meaning
//
CorNode* membersSorted(CorNode* nodeP, int levels)
{
  if ((levels == 0) || (nodeP->type != CorObject))
    return nodeP;

  CorNode* outP = corTreeObject(corRest.kallocP, nodeP->name);
  CorNode* v[200];
  int      n = 0;

  for (CorNode* childP = nodeP->value.head; (childP != NULL) && (n < 200); childP = childP->next)
  {
    CorNode* copyP = (CorNode*) corAlloc(corRest.kallocP, sizeof(CorNode));
    int      ix    = n++;

    CorNode* fromP = membersSorted(childP, levels - 1);
    bool     tail  = (fromP->type == CorObject) || (fromP->type == CorArray);

    memcpy(copyP, fromP, tail ? sizeof(CorNode) : offsetof(CorNode, value.tail));      // only a container has a tail
    copyP->next = NULL;

    for (; (ix > 0) && (strcmp(v[ix - 1]->name, copyP->name) > 0); ix--)
      v[ix] = v[ix - 1];
    v[ix] = copyP;
  }

  for (int ix = 0; ix < n; ix++)
    corTreeChildAdd(outP, v[ix]);

  return outP;
}



// -----------------------------------------------------------------------------
//
// lines - an array's elements, one line each
//
static void lines(FILE* fP, const char* what, CorNode* arrayP)
{
  if (arrayP == NULL)
    return;

  for (CorNode* nodeP = arrayP->value.head; nodeP != NULL; nodeP = nodeP->next)
    fprintf(fP, "%s %s\n", what, text(membersSorted(nodeP, 3)));
}



// -----------------------------------------------------------------------------
//
// tenantDump -
//
static void tenantDump(FILE* fP, Tenant* tP)
{
  CorNode*           arrayP = NULL;
  DbQueryFilter      filter;
  static const char* collectionV[] = { "goals", "places" };

  memset(&filter, 0, sizeof(filter));
  filter.unpaged = true;

  int r = db.entityQuery(tP, &filter, &arrayP);
  if (r != DB_OK)
    fprintf(fP, "entityQuery: %d\n", r);
  lines(fP, "entity", arrayP);

  lines(fP, "sub", db.subscriptionList(tP));
  lines(fP, "reg", db.registrationList(tP));

  for (int ix = 0; ix < 2; ix++)
  {
    arrayP = NULL;
    db.docQuery(tP, collectionV[ix], &arrayP);
    lines(fP, collectionV[ix], arrayP);
  }
}



// -----------------------------------------------------------------------------
//
// dbDump -
//
char* dbDump(Tenant* tP)
{
  char*  buf = NULL;
  size_t len = 0;
  FILE*  fP  = open_memstream(&buf, &len);

  tenantDump(fP, tP);
  fclose(fP);

  return buf;
}



// -----------------------------------------------------------------------------
//
// tenantCompare - by name
//
static int tenantCompare(const void* aP, const void* bP)
{
  return strcmp((*(Tenant* const*) aP)->name, (*(Tenant* const*) bP)->name);
}



// -----------------------------------------------------------------------------
//
// dbDumpAll -
//
char* dbDumpAll(void)
{
  char*   buf = NULL;
  size_t  len = 0;
  FILE*   fP  = open_memstream(&buf, &len);
  Tenant* tV[64];
  int     tN  = 0;

  tV[tN++] = &tenant0;
  for (Tenant* tP = tenantList; (tP != NULL) && (tN < 64); tP = tP->next)
    tV[tN++] = tP;
  qsort(tV, tN, sizeof(tV[0]), tenantCompare);

  for (int ix = 0; ix < tN; ix++)
  {
    fprintf(fP, "tenant '%s'%s\n", tV[ix]->name, (tV[ix]->reserved == true) ? " reserved" : "");
    tenantDump(fP, tV[ix]);
  }
  fclose(fP);

  return buf;
}



// -----------------------------------------------------------------------------
//
// dbDumpTo -
//
void dbDumpTo(void* path)
{
  char* buf = dbDumpAll();

  fileWrite((const char*) path, buf, strlen(buf));
  free(buf);
}



// -----------------------------------------------------------------------------
//
// dumpsEqual -
//
bool dumpsEqual(const char* path, const char* expectedPath)
{
  char* is     = fileRead(path, NULL);
  char* should = fileRead(expectedPath, NULL);
  bool  ok     = (is != NULL) && (should != NULL) && (strcmp(is, should) == 0);

  if ((is == NULL) || (should == NULL))
    printf("  no file '%s'\n", (is == NULL) ? path : expectedPath);
  else if (ok == false)
  {
    char* a = is;
    char* b = should;

    while (true)
    {
      int aLen = strcspn(a, "\n");
      int bLen = strcspn(b, "\n");

      if ((aLen != bLen) || (memcmp(a, b, aLen) != 0))
      {
        printf("  is:        %.*s\n  should be: %.*s\n", aLen, a, bLen, b);
        break;
      }

      a += aLen + (a[aLen] == '\n');
      b += bLen + (b[bLen] == '\n');
    }
  }

  if (is     != NULL) free(is);
  if (should != NULL) free(should);

  return dbChecked(ok);
}



// -----------------------------------------------------------------------------
//
// rndSeed / rnd -
//
void rndSeed(uint64_t seed)
{
  rndState = seed * 0x9E3779B97F4A7C15ULL + 1;
}

unsigned rnd(unsigned n)
{
  rndState ^= rndState << 13;
  rndState ^= rndState >> 7;
  rndState ^= rndState << 17;

  return (unsigned) ((rndState >> 11) % n);
}



// -----------------------------------------------------------------------------
//
// attrRandom - an attribute's JSON: every type, a datasetId at times, a sub-attribute at times, no '}' at its end
//
static const char* attrRandom(void)
{
  static char buf[8][400];
  static int  ix = 0;
  char*       out = buf[ix++ % 8];
  int         v   = rnd(1000);
  int         len;

  if (rnd(4) == 0)                                       // a value that several entities have
    v = rnd(6);

  switch (rnd(12))
  {
  case 10: len = snprintf(out, 400, (v % 2) ? "{'type':'Property','value':'2026-01-01T00:00:%02dZ'" : "{'type':'Property','value':'10:00:%02d'", v % 60);  break;
  case 11: len = snprintf(out, 400, (v % 2) ? "{'type':'TemporalProperty','dateTimeValue':'2026-01-01T00:00:%02dZ'" : "{'type':'TemporalProperty','timeValue':'10:00:%02d'", v % 60);  break;
  case 7:  len = snprintf(out, 400, "{'type':'Property','value':[%d,'s%d',%s,%d.5,%d]", v, v, (v % 2) ? "true" : "false", v, v);  break;
  case 8:  len = snprintf(out, 400, "{'type':'Property','value':%s", (v % 2) ? "true" : "false");                                break;
  case 9:  len = snprintf(out, 400, "{'type':'Property','value':-%d.5", v);                                                     break;
  case 0:  len = snprintf(out, 400, "{'type':'Property','value':%d", v);                                                        break;
  case 1:  len = snprintf(out, 400, "{'type':'Property','value':'s%d','observedAt':'2026-01-01T00:00:%02dZ'", v, v % 60);        break;
  case 2:  len = snprintf(out, 400, "{'type':'Relationship','object':'urn:E:%d'", v);                                            break;
  case 3:  len = snprintf(out, 400, "{'type':'GeoProperty','value':{'type':'Point','coordinates':[%d.5,%d]}", v % 90, v % 80);   break;
  case 4:  len = snprintf(out, 400, "{'type':'LanguageProperty','languageMap':{'en':'l%d','es':'m'}", v);                        break;
  case 5:  len = snprintf(out, 400, "{'type':'Property','value':{'a':[%d,null,true],'b':{'c':%d.25}}", v, v);                    break;
  default: len = snprintf(out, 400, "{'type':'Property','value':%d,'urn:unit':{'type':'Property','value':'u%d'}", v, v % 3);         break;
  }

  if (rnd(4) == 0)
    len += snprintf(&out[len], 400 - len, ",'datasetId':'urn:d:%u'", rnd(3));

  snprintf(&out[len], 400 - len, "}");
  return out;
}

static CorNode* entityRandom(int id)
{
  if (rnd(10) == 0)
    return entity("{'id':'urn:E:%d','type':'Room'}", id);
  if (rnd(3) == 0)
    return entity("{'id':'urn:E:%d','type':['Room','Office'],'scope':'/a/b','urn:temp':%s,'urn:level':%s}", id, attrRandom(), attrRandom());

  return entity("{'id':'urn:E:%d','type':'%s','urn:temp':%s,'urn:x:%u':%s}", id, (rnd(2) == 0) ? "Room" : "Floor", attrRandom(), rnd(4), attrRandom());
}

static CorNode* fragmentRandom(int id)
{
  switch (rnd(5))
  {
  case 0:  return entity("{'id':'urn:E:%d','urn:temp':'urn:ngsi-ld:null'}", id);
  case 1:  return entity("{'id':'urn:E:%d','type':'Office','urn:level':%s}", id, attrRandom());
  case 2:  return entity("{'id':'urn:E:%d','scope':['/a','/c'],'urn:temp':%s}", id, attrRandom());
  default: return entity("{'id':'urn:E:%d','urn:x:%u':%s}", id, rnd(4), attrRandom());
  }
}

static const char* idText(const char* kind, int id)
{
  static char buf[8][40];
  static int  ix = 0;
  char*       out = buf[ix++ % 8];

  snprintf(out, 40, "urn:%s:%d", kind, id);
  return out;
}



// -----------------------------------------------------------------------------
//
// merged - retrieve, merge, write back: what the broker does for a merge
//
static void merged(Tenant* tP, int id)
{
  CorNode*      entityP = NULL;
  LdMergeReport report  = { NULL };

  if (db.entityRetrieve(tP, idText("E", id), &entityP) != DB_OK)
    return;

  if (ldEntityMerge(entityP, fragmentRandom(id), &report, corRest.requestStartTime, corRest.kallocP) == false)
    return;                                              // 400: an attribute's type changed

  db.entityChangesApply(tP, idText("E", id), entityP, &report);
}

static void bulk(Tenant* tP, int kind)
{
  int           n        = 1 + rnd(4);
  int           first    = rnd(randomIds - 2);
  CorNode*      arrayP   = corTreeArray(corRest.kallocP, NULL);
  int           resultsV[4] = { DB_OK, DB_OK, DB_OK, DB_OK };
  const char*   idV[4];
  CorNode*      targetsV[4] = { NULL, NULL, NULL, NULL };
  LdMergeReport reportsV[4];

  memset(reportsV, 0, sizeof(reportsV));

  for (int ix = 0; ix < n; ix++)
  {
    idV[ix] = idText("E", first + ix);
    corTreeChildAdd(arrayP, (kind == 2) ? fragmentRandom(first + ix) : entityRandom(first + ix));
  }

  if      (kind == 0) db.entityBulkCreate(tP, arrayP, resultsV);
  else if (kind == 1) db.entityBulkUpdate(tP, arrayP, resultsV);
  else if (kind == 3) db.entityBulkDelete(tP, idV, n, resultsV, targetsV);
  else
  {
    db.entityBulkRetrieve(tP, arrayP, targetsV);

    int ix = 0;
    for (CorNode* fP = arrayP->value.head; fP != NULL; fP = fP->next, ix++)
    {
      if (targetsV[ix] == NULL)
        resultsV[ix] = DB_NOT_FOUND;
      else if (ldEntityMerge(targetsV[ix], fP, &reportsV[ix], corRest.requestStartTime, corRest.kallocP) == false)
        resultsV[ix] = DB_BAD_INPUT;
    }
    db.entityBulkChangesApply(tP, arrayP, targetsV, reportsV, resultsV);
  }
}

int randomIds = 10;

void randomWrite(Tenant* tP)
{
  int           id     = rnd(randomIds);
  LdMergeReport report = { NULL };

  request();

  switch (rnd(22))
  {
  case 0: case 1: case 2:
  {
    CorNode* eP = entityRandom(id);
    db.entityCreate(tP, idText("E", id), eP);
    break;
  }
  case 3: case 4:  merged(tP, id);                                                                                              break;
  case 5: case 6:
    db.entityAttrsSet(tP, idText("E", id), entity("{'urn:temp':%s,'urn:x:1':%s}", attrRandom(), attrRandom()), rnd(2) == 0, corRest.requestStartTime, &report);
    break;
  case 7:  { CorNode* oldP = NULL; db.entityReplace(tP, idText("E", id), entityRandom(id), &oldP); break; }
  case 8:  db.entityDelete(tP, idText("E", id));                                                                                break;
  case 9:  case 10: bulk(tP, 0);                                                                                                break;
  case 11: bulk(tP, 1);                                                                                                         break;
  case 12: bulk(tP, 2);                                                                                                         break;
  case 13: bulk(tP, 3);                                                                                                         break;
  case 14: db.subscriptionCreate(tP, idText("S", id % 3), json("{'id':'urn:S:%d','type':'Subscription','n':%u}", id % 3, rnd(100)));   break;
  case 15: db.subscriptionUpdate(tP, idText("S", id % 3), json("{'n':%u,'m':{'k':1}}", rnd(100)));                              break;
  case 16: db.subscriptionReplace(tP, idText("S", id % 3), json("{'id':'urn:S:%d','r':%u}", id % 3, rnd(100)));                 break;
  case 17: (rnd(3) == 0) ? db.subscriptionDelete(tP, idText("S", id % 3)) : db.registrationDelete(tP, idText("R", id % 3));     break;
  case 18: db.registrationCreate(tP, idText("R", id % 3), json("{'id':'urn:R:%d','n':%u}", id % 3, rnd(100)));                  break;
  case 19: db.registrationUpdate(tP, idText("R", id % 3), json("{'id':'urn:R:%d','u':%u}", id % 3, rnd(100)));                 break;
  case 20:
    if (db.docCreate(tP, (id % 2) ? "goals" : "places", idText("G", id), json("{'id':'urn:G:%d','n':%u}", id, rnd(100))) != DB_OK)
      db.docReplace(tP, (id % 2) ? "goals" : "places", idText("G", id), json("{'id':'urn:G:%d','n':%u,'again':true}", id, rnd(100)));
    break;
  default: db.docDelete(tP, (id % 2) ? "goals" : "places", idText("G", id));                                                    break;
  }
}
