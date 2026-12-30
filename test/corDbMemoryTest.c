//
// FILE            corDbMemoryTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// No memory: each function of the driver, with each of its allocations refused in turn. It says that it failed and has
// changed nothing, or that it did it and has - in the store, and in what the next start finds.
//
#if defined(__linux__)
#include <errno.h>                                       // errno, ENOMEM
#include <fcntl.h>                                       // O_CREAT
#include <stdbool.h>                                     // bool
#include <stdio.h>                                       // printf
#include <stdlib.h>                                      // free
#include <string.h>                                      // strcmp, memset
#include <sys/mman.h>                                    // mmap

#include "corNgsild/ldEntityMerge.h"                     // ldEntityMerge
#include "corAlloc/corAlloc.h"                           // corAlloc
#include "corRest/CorRestState.h"                        // corRest
#include "corTree/corTreeBuilder.h"                      // corTreeArray, corTreeChildAdd
#include "corTree/corTreeLookup.h"                       // corTreeLookup, corTreeChildRemove
#include "db/DbQueryFilter.h"                            // DbQueryFilter
#include "troe/TroeDriver.h"                             // TroeDriver

#include "corDB/corDbGlobals.h"                          // corDbSyncInterval
#include "corDB/corDbDoc.h"                             // corDbDocMerge
#include "corDB/corDbHistory.h"                          // corDbHistoryOn
#include "corDB/test/mocks.h"                            // mallocMock, callocMock, reallocMock
#include "corDB/test/testDb.h"                           // dbRun, dbDump, entity, json



#if defined(__linux__)    // mocks
// -----------------------------------------------------------------------------
//
// The allocations of this thread, counted - number 'refuseAt' refused, and with 'refuseOn' all after it
//
static __thread int allocations;
static __thread int refuseAt = 0;                        // 0: none
static bool         refuseOn = false;

static bool refused(void)
{
  if (refuseAt == 0)
    return false;

  ++allocations;
  if ((allocations != refuseAt) && ((refuseOn == false) || (allocations < refuseAt)))
    return false;

  errno = ENOMEM;
  return true;
}

static void* mallocRefused(size_t size)            { return refused() ? NULL : __real_malloc(size);     }
static void* callocRefused(size_t n, size_t size)  { return refused() ? NULL : __real_calloc(n, size);  }
static void* reallocRefused(void* p, size_t size)  { return refused() ? NULL : __real_realloc(p, size); }
#endif  // mocks


// -----------------------------------------------------------------------------
//
// The functions - each on a store with three entities, a subscription, a registration and a document; what they are given is
// made before the memory runs out (prepared), as the broker makes it
//
typedef struct Work
{
  CorNode*       treeP;
  CorNode*       mergedV[3];
  LdMergeReport  reportV[3];
  int            resultsV[3];
} Work;

static CorNode* threeP(void)
{
  CorNode* arrayP = corTreeArray(corRest.kallocP, NULL);

  for (int ix = 0; ix < 3; ix++)
    corTreeChildAdd(arrayP, entity("{'id':'urn:E:%d','type':['Room','Lab%d'],'temp':{'type':'Property','value':%d,'unit':{'type':'Property','value':'C'}},'name':{'type':'Property','value':'n'}}", 2 + ix, ix, ix));
  return arrayP;
}

static void mergeInto(Work* wP, int ix, const char* id, CorNode* fragmentP)
{
  db.entityRetrieve(&tenant0, id, &wP->mergedV[ix]);
  COR_CHECK(ldEntityMerge(wP->mergedV[ix], fragmentP, &wP->reportV[ix], corRest.requestStartTime, corRest.kallocP));
}

static void newEntity(Work* wP)    { wP->treeP = entity("{'id':'urn:E:9','type':['Lab','Room'],'scope':['/a','/b'],'temp':{'type':'Property','value':[1,2,'x']},'at':{'type':'GeoProperty','value':{'type':'Point','coordinates':[1,2]}}}"); }
static void sameEntity(Work* wP)   { wP->treeP = entity("{'id':'urn:E:2','type':['Lab','Room'],'temp':{'type':'Property','value':[1,2,'x']}}"); }
static void attrs(Work* wP)        { wP->treeP = entity("{'temp':{'type':'Property','value':'warm'},'new':{'type':'Relationship','object':'urn:E:1'}}"); }
static void entities(Work* wP)     { wP->treeP = threeP(); }
static void sub(Work* wP)          { wP->treeP = json("{'id':'urn:S:1','type':'Subscription','a':{'b':[1,2]},'c':'d'}"); }
static void sub0(Work* wP)         { wP->treeP = json("{'id':'urn:S:0','type':'Subscription','a':{'b':[1,2]},'c':'d'}"); }
static void reg0(Work* wP)         { wP->treeP = json("{'id':'urn:R:0','type':'ContextSourceRegistration','a':{'b':[1,2]},'c':'d'}"); }
static void subPatch(Work* wP)     { wP->treeP = json("{'a':{'x':'y'},'n':null,'z':[1,{'k':2}]}"); }
static void merge(Work* wP)        { mergeInto(wP, 0, "urn:E:2", entity("{'id':'urn:E:2','type':'Lab','temp':{'type':'Property','value':'warm'},'new':{'type':'Property','value':{'a':[1]}},'name':'urn:ngsi-ld:null'}")); }

static void merges(Work* wP)
{
  wP->treeP = threeP();
  int ix = 0;
  for (CorNode* eP = wP->treeP->value.head; eP != NULL; eP = eP->next, ix++)
  {
    if (ix < 2)
      mergeInto(wP, ix, (ix == 0) ? "urn:E:2" : "urn:E:3", eP);
    else
      wP->resultsV[ix] = DB_NOT_FOUND;                   // urn:E:4 is not there
  }
}

static Tenant* atP = &tenant0;                            // the tenant of the functions

static int create(Work* wP)        { return db.entityCreate(atP, "urn:E:9", wP->treeP); }
static int replace(Work* wP)       { CorNode* oldP = NULL; return db.entityReplace(atP, "urn:E:2", wP->treeP, &oldP); }
static int attrsSet(Work* wP)      { return db.entityAttrsSet(atP, "urn:E:2", wP->treeP, true, corRest.requestStartTime, &wP->reportV[0]); }
static int changesApply(Work* wP)  { return db.entityChangesApply(atP, "urn:E:2", wP->mergedV[0], &wP->reportV[0]); }
static int delete(Work* wP)        { (void) wP; return db.entityDelete(atP, "urn:E:1"); }
static int bulkCreate(Work* wP)    { return db.entityBulkCreate(atP, wP->treeP, wP->resultsV); }
static int bulkUpdate(Work* wP)    { return db.entityBulkUpdate(atP, wP->treeP, wP->resultsV); }
static int bulkApply(Work* wP)     { return db.entityBulkChangesApply(atP, wP->treeP, wP->mergedV, wP->reportV, wP->resultsV); }
static int bulkDelete(Work* wP)    { const char* idV[] = { "urn:E:3", "urn:E:7", "urn:E:1" }; return db.entityBulkDelete(atP, idV, 3, wP->resultsV, wP->mergedV); }

static int subCreate(Work* wP)     { return db.subscriptionCreate(atP, "urn:S:1", wP->treeP); }
static int subUpdate(Work* wP)     { return db.subscriptionUpdate(atP, "urn:S:0", wP->treeP); }
static int subReplace(Work* wP)    { return db.subscriptionReplace(atP, "urn:S:0", wP->treeP); }
static int subDelete(Work* wP)     { (void) wP; return db.subscriptionDelete(atP, "urn:S:0"); }
static int subStats(Work* wP)      { (void) wP; return db.subscriptionStatsFlush(atP, "urn:S:0", 1, 2, 3, 4, 5); }
static int regCreate(Work* wP)     { return db.registrationCreate(atP, "urn:S:1", wP->treeP); }
static int regUpdate(Work* wP)     { return db.registrationUpdate(atP, "urn:R:0", wP->treeP); }
static int regDelete(Work* wP)     { (void) wP; return db.registrationDelete(atP, "urn:R:0"); }
static int regStats(Work* wP)      { (void) wP; return db.registrationStatsFlush(atP, "urn:R:0", 1, 2, 3, 4, 5); }
static int docCreate(Work* wP)     { return db.docCreate(atP, "places", "urn:S:1", wP->treeP); }
static int docReplace(Work* wP)    { return db.docReplace(atP, "goals", "urn:G:0", wP->treeP); }
static int docMerge(Work* wP)      { return corDbDocMerge(atP, "goals", "urn:G:0", wP->treeP); }
static int docDelete(Work* wP)     { (void) wP; return db.docDelete(atP, "goals", "urn:G:0"); }

static struct Function
{
  const char*  name;
  void       (*prepare)(Work* wP);
  int        (*function)(Work* wP);
} functionV[] =
{
  { "entityCreate",           newEntity,  create       },
  { "entityReplace",          sameEntity, replace      },
  { "entityAttrsSet",         attrs,      attrsSet     },
  { "entityChangesApply",     merge,      changesApply },
  { "entityDelete",           NULL,       delete       },
  { "entityBulkCreate",       entities,   bulkCreate   },
  { "entityBulkUpdate",       entities,   bulkUpdate   },
  { "entityBulkChangesApply", merges,     bulkApply    },
  { "entityBulkDelete",       NULL,       bulkDelete   },
  { "subscriptionCreate",     sub,        subCreate    },
  { "subscriptionUpdate",     subPatch,   subUpdate    },
  { "subscriptionReplace",    sub0,       subReplace   },
  { "subscriptionDelete",     NULL,       subDelete    },
  { "subscriptionStatsFlush", NULL,       subStats     },
  { "registrationCreate",     sub,        regCreate    },
  { "registrationUpdate",     reg0,       regUpdate    },
  { "registrationDelete",     NULL,       regDelete    },
  { "registrationStatsFlush", NULL,       regStats     },
  { "docCreate",              sub,        docCreate    },
  { "docReplace",             sub,        docReplace   },
  { "docDelete",              NULL,       docDelete    },
  { "docMerge",               subPatch,   docMerge     },
};

enum { FUNCTIONS = sizeof(functionV) / sizeof(functionV[0]) };

static int (*functions[FUNCTIONS])(Work* wP);
static int nothing(Work* wP) { (void) wP; return DB_OK; }

#if defined(__linux__)    // mocks
static void storeFill(void)
{
  for (int ix = 1; ix <= 3; ix++)
    COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:E:%d','type':'Room','temp':{'type':'Property','value':%d},'name':{'type':'Property','value':'n%d'}}", ix, ix, ix), DB_OK);
  db.subscriptionCreate(&tenant0, "urn:S:0", json("{'id':'urn:S:0','a':1,'n':2}"));
  db.registrationCreate(&tenant0, "urn:R:0", json("{'id':'urn:R:0','a':1,'n':2}"));
  db.docCreate(&tenant0, "goals", "urn:G:0", json("{'id':'urn:G:0','a':1,'n':2}"));

  //
  // The indexes built, for the write to keep
  //
  DbQueryFilter filter = { 0 };
  CorNode*      arrayP = NULL;
  char*         typeV[] = { "Room", NULL };

  filter.typeV = typeV;
  filter.count = true;
  db.entityQuery(&tenant0, &filter, &arrayP);
}

static int byType(const char* type)
{
  DbQueryFilter filter = { 0 };
  CorNode*      arrayP = NULL;
  char*         typeV[] = { (char*) type, NULL };

  filter.typeV = typeV;
  filter.count = true;
  COR_CHECK_INT(db.entityQuery(&tenant0, &filter, &arrayP), DB_OK);

  return filter.totalCount;
}
#endif  // mocks


// -----------------------------------------------------------------------------
//
// one - a function, with its allocation 'at' refused: what it said, and what the store holds then
//
static int   functionIx;
static int   at;
static int*  sharedP;                                    // [0]: its allocations [1]: what it returned [2..]: a batch's results

#if defined(__linux__)    // mocks
static void one(void* arg)
{
  struct Function* fP = &functionV[functionIx];
  Work             work;

  storeFill();

  mallocMock  = mallocRefused;
  callocMock  = callocRefused;
  reallocMock = reallocRefused;

  request();
  memset(&work, 0, sizeof(work));
  if (fP->prepare != NULL)
    fP->prepare(&work);
  corAlloc(corRest.kallocP, 100000);                     // the request's own memory: the next piece has to be allocated

  allocations = 0;
  refuseAt    = (at != 0) ? at : 1000000;                // 0: none refused, only counted
  sharedP[1]  = fP->function(&work);
  sharedP[0]  = allocations;
  refuseAt    = 0;
  for (int ix = 0; ix < 3; ix++)
    sharedP[2 + ix] = work.resultsV[ix];

  if (corRest.out.lateStatus != 0)
    sharedP[1] = 1;                                      // done, and it may not be kept: the client is told so

  request();
  dbDumpTo(arg);
  byType("Room");                                        // a debug build compares it with a walk of the store
  byType("Lab");
  byType("Lab0");
}




// -----------------------------------------------------------------------------
//
// lineOf - the line of a dump that is about this one's entity, subscription, registration or document; "": none
//
static const char* lineOf(const char* dump, const char* line)
{
  static char  bufV[2][4096];
  static int   ix = 0;
  char         key[80];
  char         id[60] = "";
  const char*  idP = strstr(line, "\"id\":\"");

  if (idP != NULL)
    sscanf(idP, "\"id\":\"%50[^\"]", id);
  snprintf(key, sizeof(key), "\"id\":\"%s\"", id);

  for (const char* p = dump; *p != 0; p += strcspn(p, "\n") + 1)
  {
    char* buf = bufV[ix % 2];

    snprintf(buf, sizeof(bufV[0]), "%.*s", (int) strcspn(p, "\n"), p);
    if ((strncmp(buf, line, 3) == 0) && (strstr(buf, key) != NULL))
    {
      ++ix;
      return buf;
    }
  }

  return "";
}

//
// linesAre - every line of 'which' (all there was, or is to be): in the dump as it was, or as it is to be, or either (NULL)
//
static bool linesAre(const char* dump, const char* which, const char* before, const char* after, int result)
{
  static const char* batchV[FUNCTIONS][3] =                     // the ids of a batch's results
  {
    [5] = { "urn:E:2", "urn:E:3", "urn:E:4" }, [6] = { "urn:E:2", "urn:E:3", "urn:E:4" }, [7] = { "urn:E:2", "urn:E:3", "urn:E:4" },
    [8] = { "urn:E:3", "urn:E:7", "urn:E:1" }
  };

  for (const char* p = which; *p != 0; p += strcspn(p, "\n") + 1)
  {
    char line[4096];

    snprintf(line, sizeof(line), "%.*s", (int) strcspn(p, "\n"), p);

    bool is  = strcmp(lineOf(dump, line), lineOf(before, line)) == 0;
    bool new = strcmp(lineOf(dump, line), lineOf(after, line)) == 0;
    int  r   = result;

    for (int ix = 0; (r != 1) && (batchV[functionIx][0] != NULL) && (ix < 3); ix++)
    {
      if (strstr(line, batchV[functionIx][ix]) != NULL)
        r = (result == DB_OK) || (batchV[functionIx][0] != NULL) ? sharedP[2 + ix] : result;
    }

    if ((r == 1) ? ((is == false) && (new == false)) : ((r == DB_OK) ? (new == false) : (is == false)))
    {
      printf("  %s, allocation %d%s refused, returned %d: %s\n    is %s\n", functionV[functionIx].name, at, refuseOn ? " and on" : "", sharedP[1], line, lineOf(dump, line));
      return false;
    }
  }

  return true;
}

static void refusals(int ix)
{
  char* before;
  char* after;

  //
  // The nodes of the trees from malloc, which can be refused - but not for entityAttrsSet: it is corNgsild that changes the
  // entity there, and it takes a node for granted
  //
  if (strcmp(functionV[ix].name, "entityAttrsSet") != 0)
    setenv("COR_TREE_HEAP", "malloc", 1);
  else
    unsetenv("COR_TREE_HEAP");

  functionIx = ix;
  sharedP    = __real_mmap(NULL, 4096, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);

  at = 0;
  dirEmpty(dbDir);
  COR_CHECK_INT(dbRun(DbCrash, one, (void*) dbPath("after")), DbRanOk);
  COR_CHECK_INT(sharedP[1], DB_OK);
  int allocationsOfIt = sharedP[0];
  after = fileRead(dbPath("after"), NULL);

  functionV[ix].function = nothing;
  dirEmpty(dbDir);
  COR_CHECK_INT(dbRun(DbCrash, one, (void*) dbPath("before")), DbRanOk);
  functionV[ix].function = functions[ix];
  before = fileRead(dbPath("before"), NULL);

  for (int mode = 0; mode < 2; mode++)
  {
    refuseOn = mode;

    for (at = 1; at <= allocationsOfIt; at += testStep())
    {
      dirEmpty(dbDir);
      if (!COR_CHECK_INT(dbRun(DbCrash, one, (void*) dbPath("is")), DbRanOk))
      {
        printf("  %s, allocation %d%s refused\n", functionV[ix].name, at, refuseOn ? " and on" : "");
        return;
      }

      char* is = fileRead(dbPath("is"), NULL);
      if (!COR_CHECK(linesAre(is, before, before, after, sharedP[1]) && linesAre(is, after, before, after, sharedP[1])))
        return;

      COR_CHECK_INT(dbRun(DbCrash, dbDumpTo, (void*) dbPath("next")), DbRanOk);
      char* next   = fileRead(dbPath("next"), NULL);
      int   result = (sharedP[1] == 1) ? 1 : 0;
      if (!COR_CHECK(linesAre(next, before, result ? before : is, result ? after : is, result) && linesAre(next, after, result ? before : is, result ? after : is, result)))
      {
        printf("  - after the next start\n");
        return;
      }

      free(is);
      free(next);
    }
  }

  free(before);
  free(after);
}
#endif  // mocks


// -----------------------------------------------------------------------------
//
// With the history: what was done is in it - or the log says that it could not be - and the next start has the same, or, when
// there was no memory left at all and the log says so, what the history in memory misses
//
extern void troeRegister(TroeDriver* driverP);

#if defined(__linux__)    // mocks
static const char* attrsText(CorNode* entityP)
{
  static const char* nameV[] = { "type", "createdAt", "modifiedAt", "scope" };

  if (entityP == NULL)
    return "none";

  CorNode* copyP = membersSorted(entityP, 4);

  for (int ix = 0; ix < 4; ix++)
  {
    CorNode* nP = corTreeLookup(copyP, nameV[ix]);

    if (nP != NULL)
      corTreeChildRemove(copyP, nP);
  }

  return text(copyP);
}

static void historyDumpTo(void* path)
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

static long long logFrom;

static bool*     saidP;                                   // shared: the log said that there was no memory

static void oneWithHistory(void* arg)
{
  one((void*) dbPath("is"));

  char*     log    = fileRead(dbPath("corDB.log"), NULL);
  bool      said   = (strstr(&log[logFrom], "out of memory") != NULL);

  *saidP = said;
  request();

  for (int ix = 1; (said == false) && (ix < 10); ix++)
  {
    char     id[20];
    CorNode* storeP = NULL;
    CorNode* atP    = NULL;

    snprintf(id, sizeof(id), "urn:E:%d", ix);
    db.entityRetrieve(&tenant0, id, &storeP);
    troe.entityAtRetrieve(&tenant0, id, requestTime, TROE_AT_MODIFIED, &atP);
    COR_CHECK_STR(attrsText(atP), attrsText(storeP));
  }
  free(log);

  historyDumpTo(arg);
}

static void refusalsWithHistory(int ix)
{
  setenv("COR_TREE_HEAP", "malloc", 1);
  logNew();
  troeRegister(&troe);
  if (functions[ix] == attrsSet)
    unsetenv("COR_TREE_HEAP");

  functionIx = ix;
  sharedP    = __real_mmap(NULL, 4096, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
  saidP      = (bool*) &sharedP[10];

  int allocationsOfIt = 0;

  for (int mode = 0; mode < 2; mode++)
  {
    refuseOn = mode;

    for (at = 0; at <= allocationsOfIt; at += (at == 0) ? 1 : testStep())
    {
      dirEmpty(dbDir);
      long long len = 0;
      char*     log = fileRead(dbPath("corDB.log"), &len);

      if (log != NULL) free(log);
      logFrom = len;

      if (!COR_CHECK_INT(dbRun(DbCrash, oneWithHistory, (void*) dbPath("was")), DbRanOk) ||
          !COR_CHECK_INT(dbRun(DbCrash, historyDumpTo, (void*) dbPath("next")), DbRanOk) ||
          (!(refuseOn && *saidP) && !COR_CHECK(dumpsEqual(dbPath("next"), dbPath("was")))))
      {
        printf("  %s, allocation %d%s of %d refused\n", functionV[ix].name, at, refuseOn ? " and on" : "", allocationsOfIt);
        return;
      }

      if (at == 0)
      {
        allocationsOfIt = sharedP[0];
        COR_CHECK_INT(sharedP[1], DB_OK);
      }
    }
  }
}
#endif  // mocks


COR_TEST(noMemoryForAWriteWithHistory)
{
  for (int ix = 0; ix < FUNCTIONS; ix++)
    functions[ix] = functionV[ix].function;

  dbDirNew();
  corDbSyncInterval = 1000;
  dbParallel(9, refusalsWithHistory);                    // the functions that write entities
}

#if defined(__linux__)    // mocks
COR_TEST(noMemoryForAWrite)
{
  for (int ix = 0; ix < FUNCTIONS; ix++)
    functions[ix] = functionV[ix].function;

  dbDirNew();
  dbParallel(FUNCTIONS, refusals);
}
#endif  // __linux__


// -----------------------------------------------------------------------------
//
// Every write while the store is paused: refused, with the pause's 503, and nothing changed
//
static int fallocateNever(int fd, off_t from, off_t len)   { (void) fd; (void) from; (void) len; return ENOSPC; }

static void allRefused(void* arg)
{
  (void) arg;

  storeFill();
  posix_fallocateMock = fallocateNever;

  char* pad = malloc(9 * 1024 * 1024 + 1);               // more than there is ahead: this write pauses it, if the flusher has not
  memset(pad, 'x', 9 * 1024 * 1024);
  pad[9 * 1024 * 1024] = 0;
  entityPut(&tenant0, "{'id':'urn:big','type':'Pad','pad':{'type':'Property','value':'%s'}}", pad);
  COR_CHECK_INT(corRest.out.lateStatus, 503);
  free(pad);
  COR_CHECK(db.paused(NULL, 0, NULL));

  char* before = dbDump(&tenant0);

  for (int ix = 0; ix < FUNCTIONS; ix++)
  {
    Work work;

    request();
    memset(&work, 0, sizeof(work));
    if (functionV[ix].prepare != NULL)
      functionV[ix].prepare(&work);

    if (!COR_CHECK_INT(functionV[ix].function(&work), DB_ERR) || !COR_CHECK_INT(corRest.out.lateStatus, 503))
      printf("  %s\n", functionV[ix].name);
  }

  request();
  COR_CHECK_INT(troe.entityTemporalCreate(&tenant0, json("{'id':'urn:E:1','type':'T','p':{'type':'Property','value':1}}")), TROE_ERR);
  COR_CHECK_INT(corRest.out.lateStatus, 503);
  request();
  COR_CHECK(troe.entityTemporalDelete(&tenant0, "urn:E:1") != TROE_OK);
  COR_CHECK_INT(corRest.out.lateStatus, 503);

  char* after = dbDump(&tenant0);
  COR_CHECK_STR(after, before);
  free(after);
  free(before);
}

COR_TEST(noWriteWhilePaused)
{
  dbDirNew();
  troeRegister(&troe);
  COR_CHECK_INT(dbRun(DbCrash, allRefused, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// A tenant that was released, and whose log cannot be opened again: an error, for every write and every read - not an empty store
//
static int openNot(const char* path, int flags, int mode)
{
  if ((strstr(path, "closed") == NULL) || ((flags & O_CREAT) == 0))
    return __real_open(path, flags, mode);

  errno = EMFILE;
  return -1;
}

static void withoutStore(void* arg)
{
  (void) arg;

  storeFill();
  Tenant* closedP = tenantGetOrCreate("closed");

  COR_CHECK_INT(entityPut(closedP, "{'id':'urn:E:1','type':'Room'}"), DB_OK);
  COR_CHECK_INT(db.tenantRelease(closedP), DB_OK);
  openMock = openNot;

  for (int ix = 0; ix < FUNCTIONS; ix++)
  {
    Work work;

    request();
    memset(&work, 0, sizeof(work));
    atP = &tenant0;
    if (functionV[ix].prepare != NULL)
      functionV[ix].prepare(&work);

    atP = closedP;
    if (!COR_CHECK_INT(functionV[ix].function(&work), DB_ERR) || !COR_CHECK_INT(corRest.out.lateStatus, 503))
      printf("  %s\n", functionV[ix].name);
  }

  DbQueryFilter   filter    = { 0 };
  TroeQueryFilter temporal  = { 0 };
  TroeRangeInfo   range     = { 0 };
  CorNode*        nodeP     = NULL;

  request();
  filter.limit          = 10;
  temporal.timeproperty = "modifiedAt";
  COR_CHECK_INT(db.entityRetrieve(atP, "urn:E:1", &nodeP),                    DB_ERR);
  COR_CHECK_INT(db.entityQuery(atP, &filter, &nodeP),                         DB_ERR);
  COR_CHECK_INT(db.typeList(atP, true, &nodeP),                               DB_ERR);
  COR_CHECK_INT(db.attrList(atP, true, &nodeP),                               DB_ERR);
  COR_CHECK_INT(db.subscriptionRetrieve(atP, "urn:S:0", &nodeP),              DB_ERR);
  COR_CHECK_INT(db.subscriptionQuery(atP, 10, 0, &nodeP),                    DB_ERR);
  COR_CHECK_INT(db.registrationRetrieve(atP, "urn:R:0", &nodeP),              DB_ERR);
  COR_CHECK_INT(db.registrationQuery(atP, 10, 0, &nodeP),                    DB_ERR);
  COR_CHECK_INT(db.docRetrieve(atP, "goals", "urn:G:0", &nodeP),              DB_ERR);
  COR_CHECK_INT(db.docQuery(atP, "goals", &nodeP),                            DB_ERR);
  COR_CHECK_INT(troe.entityTemporalRetrieve(atP, "urn:E:1", &temporal, &nodeP, &range), TROE_ERR);
  COR_CHECK_INT(troe.entityTemporalQuery(atP, &temporal, &nodeP, &range),     TROE_ERR);
  COR_CHECK_INT(troe.entityAtRetrieve(atP, "urn:E:1", 1000, TROE_AT_MODIFIED, &nodeP),  TROE_ERR);

  openMock = NULL;                                       // it can again, and all of it is there
  COR_CHECK_INT(db.entityRetrieve(atP, "urn:E:1", &nodeP), DB_OK);
}

COR_TEST(aTenantWithoutItsStore)
{
  dbDirNew();
  troeRegister(&troe);
  COR_CHECK_INT(dbRun(DbCrash, withoutStore, NULL), DbRanOk);
}


// -----------------------------------------------------------------------------
//
// Many documents, now and then an allocation refused: what is there is what was said to be - by an index, without one, or by
// one built again
//
static __thread bool now = false;                        // refusing, one in 'oneIn'
static __thread int  oneIn;

static bool nowAndThen(void)                       { return now && (rnd(oneIn) == 0); }
static void* mallocNow(size_t size)                { return nowAndThen() ? NULL : __real_malloc(size);     }
static void* callocNow(size_t n, size_t size)      { return nowAndThen() ? NULL : __real_calloc(n, size);  }
static void* reallocNow(void* p, size_t size)      { return nowAndThen() ? NULL : __real_realloc(p, size); }

enum { Docs = 6000 };                                    // the index grows twice, or is built that big
static char isThere[Docs + 1];

static void manyDocuments(int seed)
{
  int ids = 0;
  int refusedN = 0;
  int ops = Docs / ((testStep() > 3) ? 10 : 1);

  setenv("COR_TREE_HEAP", "malloc", 1);
  if (!COR_CHECK(dbInitHere()))
    return;

  rndSeed(seed + 1);
  mallocMock  = mallocNow;
  callocMock  = callocNow;
  reallocMock = reallocNow;

  while (ids < ops)
  {
    int  what = rnd(10);
    int  ix   = (what < 6) ? ids++ : rnd(ids + 1);
    char id[20];
    int  r;

    snprintf(id, sizeof(id), "urn:D:%d", ix);
    request();
    CorNode* docP = json("{'id':'%s','n':%d}", id, ix);
    corAlloc(corRest.kallocP, 100000);

    oneIn = 3 + seed * 20;
    now   = (seed != 0);
    if (what < 6)
      r = db.docCreate(&tenant0, "goals", id, docP);
    else if (what < 8)
      r = db.docDelete(&tenant0, "goals", id);
    else
      r = db.docReplace(&tenant0, "goals", id, docP);
    now = false;

    if (r == DB_OK)
      isThere[ix] = (what < 6) ? 1 : ((what < 8) ? 0 : 1);
    else if (r == DB_ERR)
      ++refusedN;
    else if (!COR_CHECK_INT(r, DB_NOT_FOUND) || !COR_CHECK_INT(isThere[ix], 0))
      return;

    int      at     = rnd(ids + 1);
    CorNode* foundP = NULL;

    request();
    snprintf(id, sizeof(id), "urn:D:%d", at);
    if (!COR_CHECK_INT(db.docRetrieve(&tenant0, "goals", id, &foundP), isThere[at] ? DB_OK : DB_NOT_FOUND))
    {
      printf("  seed %d, %d documents made, %s\n", seed, ids, id);
      return;
    }
  }

  COR_CHECK((refusedN > 0) == (seed != 0));

  for (int ix = 0; ix < ids; ix++)
  {
    CorNode* foundP = NULL;
    char     id[20];

    request();
    snprintf(id, sizeof(id), "urn:D:%d", ix);
    if (!COR_CHECK_INT(db.docRetrieve(&tenant0, "goals", id, &foundP), isThere[ix] ? DB_OK : DB_NOT_FOUND))
      return;
  }
  db.close();
}

COR_TEST(manyDocumentsWithoutMemory)
{
  dbDirNew();
  dbParallel(6, manyDocuments);
}
#endif  // mocks
