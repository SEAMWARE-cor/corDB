//
// FILE            corDbWriteTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The writes of entities: what they answer when there is something to say no to, and that nothing is changed then
//
#include <math.h>                                        // INFINITY
#include <stdbool.h>                                     // bool
#include <stdio.h>                                       // snprintf
#include <stdlib.h>                                      // free
#include <string.h>                                      // strcmp, strstr, memset

#include "corNgsild/ldEntityMerge.h"                     // ldEntityMerge
#include "corAlloc/corAlloc.h"                           // corAlloc
#include "corRest/CorRestState.h"                        // corRest
#include "corTree/corTreeBuilder.h"                      // corTreeArray, corTreeChildAdd
#include "corTree/corTreeLookup.h"                       // corTreeLookup

#include "shared/geoMatch.h"                              // geoEntityValidate
#include "corDB/corDbGeoMatch.h"                         // corDbGeoValid
#include "corDB/corDbEntityMerge.h"                      // corDbEntityChangesApplyIf
#include "corDB/test/testDb.h"                           // dbRun, dbDump, entity, json



// -----------------------------------------------------------------------------
//
// The geometries - one that is, one whose sides cross each other, one with nothing in it
//
#define GOOD   "'at':{'type':'GeoProperty','value':{'type':'Polygon','coordinates':[[[0,0],[2,0],[2,2],[0,2],[0,0]]]}}"
#define BOWTIE "'at':{'type':'GeoProperty','value':{'type':'Polygon','coordinates':[[[0,0],[2,2],[2,0],[0,2],[0,0]]]}}"
#define EMPTY  "'at':{'type':'GeoProperty','value':{'type':'Polygon'}}"

static const char* badV[] = { BOWTIE, EMPTY };

static CorNode* three(const char* first, const char* second, const char* third)
{
  CorNode* arrayP = corTreeArray(corRest.kallocP, NULL);

  corTreeChildAdd(arrayP, entity("{'id':'urn:E:1','type':'Room',%s}", first));
  corTreeChildAdd(arrayP, entity("{'id':'urn:E:2','type':'Room',%s}", second));
  corTreeChildAdd(arrayP, entity("{'id':'urn:E:3','type':'Room',%s}", third));

  return arrayP;
}

static void merged(const char* id, const char* fragment, CorNode** mergedPP, LdMergeReport* reportP)
{
  COR_CHECK_INT(db.entityRetrieve(&tenant0, id, mergedPP), DB_OK);
  COR_CHECK(ldEntityMerge(*mergedPP, entity("{'id':'%s','type':'Room',%s}", id, fragment), reportP, corRest.requestStartTime, corRest.kallocP));
}

//
// unchanged - the store is as it was: 'was' (freed)
//
static void unchanged(char* was, int line)
{
  char* is = dbDump(&tenant0);

  if (!COR_CHECK_STR(is, was))
    printf("  the write of line %d\n", line);
  free(is);
  free(was);
}

static void refusedGeometry(void* arg)
{
  (void) arg;

  for (int ix = 0; ix < 2; ix++)
  {
    const char*   bad = badV[ix];
    CorNode*      oldP;
    CorNode*      mergedV[3] = { NULL };
    LdMergeReport reportV[3];
    int           resultsV[3];
    char*         was;

    memset(reportV, 0, sizeof(reportV));

    // One entity at a time
    COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:E:0','type':'Room',%s}", bad), DB_INVALID_GEOMETRY);
    if (ix == 0)
      COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:E:1','type':'Room',%s}", GOOD), DB_OK);
    COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:E:1','type':'Room',%s}", bad), DB_ALREADY_EXISTS);

    request();
    was = dbDump(&tenant0);
    COR_CHECK_INT(db.entityReplace(&tenant0, "urn:E:1", entity("{'id':'urn:E:1','type':'Room',%s}", bad), &oldP), DB_INVALID_GEOMETRY);
    COR_CHECK_INT(db.entityReplace(&tenant0, "urn:E:7", entity("{'id':'urn:E:7','type':'Room',%s}", bad), &oldP), DB_NOT_FOUND);
    unchanged(was, __LINE__);

    request();
    was = dbDump(&tenant0);
    COR_CHECK_INT(db.entityAttrsSet(&tenant0, "urn:E:1", entity("{%s}", bad), true, corRest.requestStartTime, &reportV[0]), DB_INVALID_GEOMETRY);
    COR_CHECK_INT(db.entityAttrsSet(&tenant0, "urn:E:7", entity("{%s}", bad), true, corRest.requestStartTime, &reportV[0]), DB_NOT_FOUND);
    unchanged(was, __LINE__);

    request();
    memset(reportV, 0, sizeof(reportV));
    was = dbDump(&tenant0);
    merged("urn:E:1", bad, &mergedV[0], &reportV[0]);
    if (ix == 0)                                         // merged into the good one, an empty one leaves the coordinates
    {
      COR_CHECK_INT(db.entityChangesApply(&tenant0, "urn:E:1", mergedV[0], &reportV[0]), DB_INVALID_GEOMETRY);
      unchanged(was, __LINE__);
    }
    else
      free(was);

    // In a batch: the others are written
    request();
    COR_CHECK_INT(db.entityBulkCreate(&tenant0, three(bad, bad, GOOD), resultsV), (ix == 0) ? DB_OK : DB_ERR);
    COR_CHECK_INT(resultsV[0], DB_ALREADY_EXISTS);
    COR_CHECK_INT(resultsV[1], DB_INVALID_GEOMETRY);
    COR_CHECK_INT(resultsV[2], (ix == 0) ? DB_OK : DB_ALREADY_EXISTS);

    request();
    COR_CHECK_INT(db.entityBulkUpdate(&tenant0, three(bad, bad, "'n':{'type':'Property','value':1}," GOOD), resultsV), DB_OK);
    COR_CHECK_INT(resultsV[0], DB_INVALID_GEOMETRY);
    COR_CHECK_INT(resultsV[1], DB_NOT_FOUND);
    COR_CHECK_INT(resultsV[2], DB_OK);

    request();
    memset(reportV, 0, sizeof(reportV));
    memset(resultsV, 0, sizeof(resultsV));
    resultsV[1] = DB_NOT_FOUND;
    merged("urn:E:1", bad, &mergedV[0], &reportV[0]);
    merged("urn:E:3", "'m':{'type':'Property','value':2}", &mergedV[2], &reportV[2]);
    COR_CHECK_INT(db.entityBulkChangesApply(&tenant0, three(bad, bad, GOOD), mergedV, reportV, resultsV), DB_OK);
    COR_CHECK_INT(resultsV[0], (ix == 0) ? DB_INVALID_GEOMETRY : DB_OK);
    COR_CHECK_INT(resultsV[1], DB_NOT_FOUND);
    COR_CHECK_INT(resultsV[2], DB_OK);

    char* is = dbDump(&tenant0);

    COR_CHECK(strstr(is, "urn:E:0") == NULL);
    COR_CHECK(strstr(is, "urn:E:2") == NULL);
    COR_CHECK(strstr(is, "[2,2],[2,0]") == NULL);        // nothing of the one that crosses itself
    COR_CHECK(strstr(is, "\"n\":") != NULL);
    COR_CHECK(strstr(is, "\"m\":") != NULL);
    free(is);
  }
}

COR_TEST(refusedGeometryOfEveryWrite)
{
  dbDirNew();
  COR_CHECK_INT(dbRun(DbCrash, refusedGeometry, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, dbDumpTo, (void*) dbPath("next")), DbRanOk);

  char* next = fileRead(dbPath("next"), NULL);
  COR_CHECK((strstr(next, "urn:E:3") != NULL) && (strstr(next, "[2,2],[2,0]") == NULL));
  free(next);
}



// -----------------------------------------------------------------------------
//
// Batches with something else in them than good entities
//
static void oddBatches(void* arg)
{
  (void) arg;
  int           resultsV[4] = { 7, 7, 7, 7 };
  CorNode*      mergedV[4]  = { NULL };
  LdMergeReport reportV[4];
  const char*   idV[1]      = { "urn:E:1" };
  char*         was         = dbDump(&tenant0);

  memset(reportV, 0, sizeof(reportV));

  // No array, nothing in it
  COR_CHECK_INT(db.entityBulkCreate(&tenant0, NULL, resultsV), DB_ERR);
  COR_CHECK_INT(db.entityBulkUpdate(&tenant0, NULL, resultsV), DB_ERR);
  COR_CHECK_INT(db.entityBulkCreate(&tenant0, json("{}"), resultsV), DB_ERR);
  COR_CHECK_INT(db.entityBulkUpdate(&tenant0, json("{}"), resultsV), DB_ERR);
  COR_CHECK_INT(db.entityBulkRetrieve(&tenant0, NULL, mergedV), DB_ERR);
  COR_CHECK_INT(db.entityBulkRetrieve(&tenant0, json("{}"), mergedV), DB_ERR);
  COR_CHECK_INT(db.entityBulkChangesApply(&tenant0, NULL, mergedV, reportV, resultsV), DB_ERR);
  COR_CHECK_INT(db.entityBulkChangesApply(&tenant0, json("{}"), mergedV, reportV, resultsV), DB_ERR);

  db.entityBulkCreate(&tenant0, json("[]"), resultsV);
  db.entityBulkUpdate(&tenant0, json("[]"), resultsV);
  db.entityBulkRetrieve(&tenant0, json("[]"), mergedV);
  db.entityBulkChangesApply(&tenant0, json("[]"), mergedV, reportV, resultsV);
  db.entityBulkDelete(&tenant0, idV, 0, resultsV, mergedV);
  COR_CHECK_INT(resultsV[0], 7);

  // No id, or one that is not a string
  COR_CHECK_INT(db.entityBulkCreate(&tenant0, json("[{'type':'Room'},{'id':1,'type':'Room'}]"), resultsV), DB_ERR);
  COR_CHECK_INT(resultsV[0], DB_ERR);
  COR_CHECK_INT(resultsV[1], DB_ERR);
  COR_CHECK_INT(resultsV[2], 7);
  resultsV[0] = resultsV[1] = 7;
  COR_CHECK_INT(db.entityBulkUpdate(&tenant0, json("[{'type':'Room'},{'id':1,'type':'Room'}]"), resultsV), DB_ERR);
  COR_CHECK_INT(resultsV[0], DB_ERR);
  COR_CHECK_INT(resultsV[1], DB_ERR);
  db.entityBulkRetrieve(&tenant0, json("[{'type':'Room'},{'id':1,'type':'Room'}]"), mergedV);
  COR_CHECK((mergedV[0] == NULL) && (mergedV[1] == NULL));

  COR_CHECK_INT(db.entityBulkDelete(&tenant0, idV, 1, resultsV, mergedV), DB_ERR);
  COR_CHECK_INT(resultsV[0], DB_NOT_FOUND);
  unchanged(was, __LINE__);

  // The same id twice: the first one is created. An update: the last one stays
  request();
  COR_CHECK_INT(db.entityBulkCreate(&tenant0, json("[{'id':'urn:E:1','type':'Room','n':{'@none':{'type':'Property','value':1}}},{'id':'urn:E:1','type':'Room','n':{'@none':{'type':'Property','value':2}}}]"), resultsV), DB_OK);
  COR_CHECK_INT(resultsV[0], DB_OK);
  COR_CHECK_INT(resultsV[1], DB_ALREADY_EXISTS);
  was = dbDump(&tenant0);
  COR_CHECK(strstr(was, "\"value\":1}") != NULL);
  free(was);

  COR_CHECK_INT(db.entityBulkUpdate(&tenant0, json("[{'id':'urn:E:1','type':'Room','n':{'@none':{'type':'Property','value':3}}},{'id':'urn:E:1','type':'Room','n':{'@none':{'type':'Property','value':4}}}]"), resultsV), DB_OK);
  COR_CHECK_INT(resultsV[0], DB_OK);
  COR_CHECK_INT(resultsV[1], DB_OK);
  was = dbDump(&tenant0);
  COR_CHECK(strstr(was, "\"value\":4}") != NULL);
  free(was);

  // Retrieved twice: two copies, for two merges
  db.entityBulkRetrieve(&tenant0, json("[{'id':'urn:E:1'},{'id':'urn:E:9'},{'id':'urn:E:1'}]"), mergedV);
  COR_CHECK((mergedV[0] != NULL) && (mergedV[1] == NULL));

  // Its deletion, twice in a batch; the entity as it was is handed out once
  CorNode*    oldV[3] = { NULL, NULL, NULL };
  const char* twiceV[3] = { "urn:E:1", "urn:E:1", "urn:E:9" };

  COR_CHECK_INT(db.entityBulkDelete(&tenant0, twiceV, 3, resultsV, oldV), DB_OK);
  COR_CHECK_INT(resultsV[0], DB_OK);
  COR_CHECK_INT(resultsV[1], DB_NOT_FOUND);
  COR_CHECK_INT(resultsV[2], DB_NOT_FOUND);
  COR_CHECK((oldV[0] != NULL) && (oldV[1] == NULL) && (oldV[2] == NULL));
}

COR_TEST(batchesWithOddThings)
{
  dbDirNew();
  COR_CHECK_INT(dbRun(DbCrash, oddBatches, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// Merges - of many attributes at once (more than are listed by name), with deleted ones, and only if not changed since
//
static CorNode* attributes(const char* id, int n, int value, bool deleted)
{
  char* buf = corAlloc(corRest.kallocP, 100 + n * 80);
  int   len = snprintf(buf, 100, "{'id':'%s','type':'Room'", id);

  for (int ix = 0; ix < n; ix++)
  {
    if (deleted && (ix % 3 == 0))
      len += snprintf(&buf[len], 80, ",'a%d':'urn:ngsi-ld:null'", ix);
    else
      len += snprintf(&buf[len], 80, ",'a%d':{'type':'Property','value':%d}", ix, value + ix);
  }
  snprintf(&buf[len], 80, "}");

  return entity("%s", buf);
}

//
// asMerged - the entity in the store is the one the merge made
//
static void asMerged(const char* id, CorNode* mergedP)
{
  CorNode* isP = NULL;

  COR_CHECK_INT(db.entityRetrieve(&tenant0, id, &isP), DB_OK);
  for (CorNode* mP = mergedP->value.head; mP != NULL; mP = mP->next)
  {
    CorNode* nP = corTreeLookup(isP, mP->name);

    if (COR_CHECK(nP != NULL))
      COR_CHECK_STR(text(nP), text(mP));
  }
  for (CorNode* nP = isP->value.head; nP != NULL; nP = nP->next)
    COR_CHECK(corTreeLookup(mergedP, nP->name) != NULL);
}

static void manyAttributes(void* arg)
{
  int           n = *(int*) arg;
  CorNode*      mergedV[2];
  LdMergeReport reportV[2];
  int           resultsV[2];
  CorNode*      arrayP;

  for (int round = 0; round < 2; round++)                // new attributes, then others and some deleted
  {
    for (int ix = 0; ix < 2; ix++)
    {
      const char* id = (ix == 0) ? "urn:E:1" : "urn:E:2";

      if (round == 0)
        entityPut(&tenant0, "{'id':'%s','type':'Room','b':{'type':'Property','value':0}}", id);
    }

    request();
    memset(mergedV, 0, sizeof(mergedV));
    memset(reportV, 0, sizeof(reportV));
    COR_CHECK_INT(db.entityRetrieve(&tenant0, "urn:E:1", &mergedV[0]), DB_OK);
    COR_CHECK(ldEntityMerge(mergedV[0], attributes("urn:E:1", n, round * 100, round == 1), &reportV[0], corRest.requestStartTime, corRest.kallocP));
    COR_CHECK_INT(db.entityChangesApply(&tenant0, "urn:E:1", mergedV[0], &reportV[0]), DB_OK);
    asMerged("urn:E:1", mergedV[0]);

    request();
    memset(mergedV, 0, sizeof(mergedV));
    memset(reportV, 0, sizeof(reportV));
    memset(resultsV, 0, sizeof(resultsV));
    arrayP = corTreeArray(corRest.kallocP, NULL);
    corTreeChildAdd(arrayP, attributes("urn:E:1", 3, 7, false));
    corTreeChildAdd(arrayP, attributes("urn:E:2", n, round * 100, round == 1));
    COR_CHECK_INT(db.entityBulkRetrieve(&tenant0, arrayP, mergedV), DB_OK);
    COR_CHECK(ldEntityMerge(mergedV[0], arrayP->value.head, &reportV[0], corRest.requestStartTime, corRest.kallocP));
    COR_CHECK(ldEntityMerge(mergedV[1], arrayP->value.tail, &reportV[1], corRest.requestStartTime, corRest.kallocP));
    COR_CHECK_INT(db.entityBulkChangesApply(&tenant0, arrayP, mergedV, reportV, resultsV), DB_OK);
    COR_CHECK_INT(resultsV[0], DB_OK);
    COR_CHECK_INT(resultsV[1], DB_OK);
    asMerged("urn:E:1", mergedV[0]);
    asMerged("urn:E:2", mergedV[1]);

    request();
    memset(reportV, 0, sizeof(reportV));
    COR_CHECK_INT(db.entityAttrsSet(&tenant0, "urn:E:2", attributes("urn:E:2", n, round * 200, false), true, corRest.requestStartTime, &reportV[0]), DB_OK);
    COR_CHECK_INT(db.entityRetrieve(&tenant0, "urn:E:2", &mergedV[1]), DB_OK);
    COR_CHECK(corTreeLookup(mergedV[1], "a0") != NULL);
  }

  dbDumpTo((void*) dbPath("is%d", n));
}

COR_TEST(mergesOfManyAttributes)
{
  static int nV[] = { 1, 57, 58, 59, 60, 61, 62, 63, 64, 65, 200 };

  dbDirNew();
  for (int ix = 0; ix < (int) (sizeof(nV) / sizeof(nV[0])); ix++)
  {
    dirEmpty(dbDir);
    if (!COR_CHECK_INT(dbRun(DbCrash, manyAttributes, &nV[ix]), DbRanOk))
      printf("  %d attributes\n", nV[ix]);
    COR_CHECK_INT(dbRun(DbCrash, dbDumpTo, (void*) dbPath("next%d", nV[ix])), DbRanOk);
    COR_CHECK(dumpsEqual(dbPath("next%d", nV[ix]), dbPath("is%d", nV[ix])));
  }
}

static void ifNotChanged(void* arg)
{
  (void) arg;
  CorNode*      mergedP;
  LdMergeReport report = { NULL };

  entityPut(&tenant0, "{'id':'urn:E:1','type':'Room','n':{'type':'Property','value':1}}");
  int64_t createdAt = (int64_t) corRest.requestStartTime;

  request();
  merged("urn:E:1", "'n':{'type':'Property','value':2}", &mergedP, &report);
  COR_CHECK_INT(corDbEntityChangesApplyIf(&tenant0, "urn:E:1", mergedP, &report, createdAt + 1), DB_CHANGED);
  COR_CHECK_INT(corDbEntityChangesApplyIf(&tenant0, "urn:E:1", mergedP, &report, createdAt), DB_OK);
  COR_CHECK_INT(corDbEntityChangesApplyIf(&tenant0, "urn:E:1", mergedP, &report, createdAt), DB_CHANGED);
  COR_CHECK_INT(corDbEntityChangesApplyIf(&tenant0, "urn:E:1", mergedP, &report, (int64_t) corRest.requestStartTime), DB_OK);
  COR_CHECK_INT(corDbEntityChangesApplyIf(&tenant0, "urn:E:9", mergedP, &report, 0), DB_NOT_FOUND);

  //
  // Nothing changed, nothing to say it did, and a report with odd things in it: the entity stays
  //
  char* was = dbDump(&tenant0);

  report.changes = json("[]");
  COR_CHECK_INT(db.entityChangesApply(&tenant0, "urn:E:1", mergedP, &report), DB_OK);
  report.changes = json("[{'attr':'n'},{'reason':'attributeModified'},{'attr':1,'reason':'attributeModified'},{'attr':'n','reason':2}]");
  COR_CHECK_INT(db.entityChangesApply(&tenant0, "urn:E:1", mergedP, &report), DB_OK);
  report.changes = NULL;
  COR_CHECK_INT(db.entityChangesApply(&tenant0, "urn:E:1", mergedP, &report), DB_OK);
  unchanged(was, __LINE__);
}

COR_TEST(mergesOnlyIfNotChanged)
{
  dbDirNew();
  COR_CHECK_INT(dbRun(DbCrash, ifNotChanged, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// The entities of a batch, read for it: the slots of one id share one copy, the first's; a slot that has its entity already is
// left as it is, and is nobody's first
//
// "Ez" and "FY" have the same djb2 hash, and so has every id made of so many of the two
//
static void collidingId(char* id, int ix)
{
  strcpy(id, "urn:E:");
  for (int bit = 0; bit < 7; bit++)
    memcpy(&id[6 + 2 * bit], (((ix >> bit) & 1) == 0) ? "Ez" : "FY", 2);
  id[20] = 0;
}

static void batchRead(int n, int ids, bool colliding)
{
  static CorNode  hadV[1];                               // what a slot had
  CorNode**       targetV = calloc(n, sizeof(CorNode*));
  int*            idIxV   = calloc(n, sizeof(int));
  int*            firstV  = calloc(ids, sizeof(int));    // 1 + the slot
  char            id[40];

  request();
  CorNode* arrayP = corTreeArray(corRest.kallocP, NULL);

  for (int ix = 0; ix < n; ix++)
  {
    idIxV[ix] = rnd(ids);
    if (colliding)
      collidingId(id, idIxV[ix]);
    else
      snprintf(id, sizeof(id), "urn:E:%d", idIxV[ix]);

    corTreeChildAdd(arrayP, (rnd(50) == 0) ? json("{'type':'Room'}") : json("{'id':'%s','type':'Room'}", id));
    if (corTreeLookup(arrayP->value.tail, "id") == NULL)
      idIxV[ix] = -1;
    if (rnd(20) == 0)
      targetV[ix] = hadV;
  }

  COR_CHECK_INT(db.entityBulkRetrieve(&tenant0, arrayP, targetV), DB_OK);

  int  ix   = 0;
  bool ok   = true;
  for (CorNode* fragP = arrayP->value.head; ok && (fragP != NULL); fragP = fragP->next, ix++)
  {
    int at = idIxV[ix];

    if (targetV[ix] == hadV)
      continue;

    if ((at == -1) || ((at % 3) == 0))                   // no id, or no such entity
      ok = COR_CHECK(targetV[ix] == NULL);
    else if (firstV[at] != 0)
      ok = COR_CHECK(targetV[ix] == targetV[firstV[at] - 1]);
    else
    {
      firstV[at] = ix + 1;
      ok         = COR_CHECK(targetV[ix] != NULL) &&
                   COR_CHECK_STR(corTreeLookup(targetV[ix], "id")->value.s, corTreeLookup(fragP, "id")->value.s) &&
                   COR_CHECK(corTreeLookup(targetV[ix], "createdAt") != NULL);
    }
    if (ok == false)
      printf("  slot %d of %d, %d ids\n", ix, n, ids);
  }

  free(firstV);
  free(idIxV);
  free(targetV);
}

COR_TEST(theEntitiesOfABatch)
{
  char id[40];

  dbDirNew();
  if (!COR_CHECK(dbInitHere()))
    return;

  rndSeed(7);
  for (int ix = 0; ix < 1000; ix++)
  {
    if ((ix % 3) == 0)
      continue;
    entityPut(&tenant0, "{'id':'urn:E:%d','type':'Room'}", ix);
    collidingId(id, ix % 128);
    if ((ix < 128) && !COR_CHECK_INT(entityPut(&tenant0, "{'id':'%s','type':'Room'}", id), DB_OK))
      return;
  }

  for (int n = 1; n <= 40; n++)
  {
    batchRead(n, 1 + n / 2, false);
    batchRead(n, 1 + n / 2, true);
  }
  batchRead(1000, 1000, false);
  batchRead(1000, 128,  true);
  batchRead(testStep() > 3 ? 1000 : 20000, 1000, false);

  db.close();
}



// -----------------------------------------------------------------------------
//
// corDbGeoValid: what the shared check says of any geometry, asked or not
//
COR_TEST(validGeometries)
{
  static const struct { const char* value; bool valid; } geoV[] =
  {
    { "{'type':'Point','coordinates':[1,2]}",                                         true  },
    { "{'type':'Point','coordinates':[1.5,-2,3]}",                                    true  },
    { "{'coordinates':[1.5,-2.25],'type':'Point'}",                                   true  },
    { "{'type':'Point','coordinates':[1000,2000]}",                                   true  },
    { "{'type':'Point','coordinates':[1]}",                                           false },
    { "{'type':'Point','coordinates':['1','2']}",                                     false },
    { "{'type':'Point','coordinates':7}",                                             false },
    { "{'type':'Point'}",                                                             false },
    { "{'coordinates':[1,2]}",                                                        false },
    { "{'type':'Pint','coordinates':[1,2]}",                                          false },
    { "{'type':7,'coordinates':[1,2]}",                                               false },
    { "{'type':'LineString','coordinates':[[1,2],[3,4]]}",                            true  },
    { "{'type':'Polygon','coordinates':[[[0,0],[2,0],[2,2],[0,2],[0,0]]]}",           true  },
    { "{'type':'Polygon','coordinates':[[[0,0],[2,2],[2,0],[0,2],[0,0]]]}",           false },
    { "{'type':'Polygon','coordinates':[]}",                                          true  },
    { "7",                                                                            true  }
  };

  dbDirNew();
  if (!COR_CHECK(dbInitHere()))
    return;

  for (unsigned ix = 0; ix < sizeof(geoV) / sizeof(geoV[0]); ix++)
  {
    static const char* fmtV[] =
    {
      "{'id':'urn:E:1','type':'Room','at':{'type':'GeoProperty','value':%s}}",
      "{'id':'urn:E:1','n':{'type':'Property','value':{'type':'Polygon'}},'at':[{'type':'GeoProperty','value':{'type':'Point','coordinates':[1,2]}},{'type':'GeoProperty','datasetId':'urn:d','value':%s}]}",
      "{'id':'urn:E:1','at':{'type':'Property','value':%s}}",
      "{'at':{'value':%s,'type':'GeoProperty'}}"
    };

    for (int fx = 0; fx < 4; fx++)
    {
      char        text[500];
      const char* atV[]    = { "at" };
      const char* otherV[] = { "n", "else" };

      request();
      snprintf(text, sizeof(text), fmtV[fx], geoV[ix].value);
      CorNode* entityP = entity("%s", text);
      if (!COR_CHECK_INT(corDbGeoValid(entityP, NULL, -1), geoEntityValidate(entityP)) ||
          !COR_CHECK_INT(corDbGeoValid(entityP, atV, 1), geoEntityValidateAttrs(entityP, atV, 1)) ||
          !COR_CHECK_INT(corDbGeoValid(entityP, otherV, 2), true) ||
          ((fx != 2) && (strstr(geoV[ix].value, "[]") == NULL) && !COR_CHECK_INT(corDbGeoValid(entityP, NULL, -1), geoV[ix].valid)))
        printf("  %s\n", text);
    }
  }

  // Only the attributes asked about: a geometry that is not one, in another, is not looked at
  request();
  CorNode*    twoP     = entity("{'at':{'type':'GeoProperty','value':{'type':'Point','coordinates':[1,2]}},'bad':{'type':'GeoProperty','value':{'type':'Polygon'}}}");
  const char* goodV[]  = { "at", "a", "type" };
  const char* badV[]   = { "at", "bad" };
  const char* closeV[] = { "ba", "badly" };
  COR_CHECK_INT(corDbGeoValid(twoP, goodV, 3), true);
  COR_CHECK_INT(corDbGeoValid(twoP, badV, 2), false);
  COR_CHECK_INT(corDbGeoValid(twoP, closeV, 2), true);
  COR_CHECK_INT(corDbGeoValid(twoP, NULL, 0), true);
  COR_CHECK_INT(corDbGeoValid(twoP, NULL, -1), false);

  // No number of JSON - of a request that is not JSON, perhaps
  request();
  CorNode* entityP = entity("{'at':{'type':'GeoProperty','value':{'type':'Point','coordinates':[1.5,2.5]}}}");
  corTreeLookup(corTreeLookup(entityP->value.head->value.head, "value"), "coordinates")->value.head->value.f = INFINITY;
  COR_CHECK_INT(corDbGeoValid(entityP, NULL, -1), geoEntityValidate(entityP));
  COR_CHECK_INT(corDbGeoValid(entityP, NULL, -1), false);

  COR_CHECK_INT(corDbGeoValid(NULL, NULL, -1), true);
  COR_CHECK_INT(corDbGeoValid(json("[]"), NULL, -1), true);
  db.close();
}
