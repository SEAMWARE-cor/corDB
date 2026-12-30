//
// FILE            corDbReadTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The reads that are not queries of entities: the lists of types and attributes, one entity or a part of it, the stored
// @contexts, the snapshots, subscriptions and registrations a page at a time - and the store of a tenant that goes
//
#include <stdio.h>                                       // snprintf
#include <stdlib.h>                                      // free
#include <string.h>                                      // strcmp, strstr

#include "corRest/CorRestState.h"                        // corRest
#include "corNgsild/LdGeoRel.h"                          // ldGeoRelParse
#include "corTree/corTreeBuilder.h"                      // corTreeChildAdd
#include "corTree/corTreeLookup.h"                       // corTreeLookup
#include "db/Tenant.h"                                   // tenantGetOrCreate

#include "corDB/corDbDoc.h"                              // corDbDocMerge
#include "corDB/corDbGlobals.h"                          // corDbLockPrefer
#include "corDB/test/testDb.h"                           // dbRun, entityPut, json, text



static void lists(void* arg)
{
  (void) arg;
  CorNode* arrayP = NULL;

  COR_CHECK_INT(db.typeList(&tenant0, true, &arrayP), DB_OK);
  COR_CHECK_STR(text(arrayP), "[]");
  COR_CHECK_INT(db.attrList(&tenant0, true, &arrayP), DB_OK);
  COR_CHECK_STR(text(arrayP), "[]");

  entityPut(&tenant0, "{'id':'urn:E:1','type':'Room','temp':{'type':'Property','value':1},'at':{'type':'GeoProperty','value':{'type':'Point','coordinates':[1,2]}}}");
  entityPut(&tenant0, "{'id':'urn:E:2','type':['Room','Lab'],'scope':'/a','temp':{'type':'Relationship','object':'urn:E:1'},'name':{'type':'LanguageProperty','languageMap':{'en':'x'}}}");
  entityPut(&tenant0, "{'id':'urn:E:3','type':'Room','temp':[{'type':'Property','value':1},{'type':'Property','value':2,'datasetId':'urn:d:1'}]}");

  request();
  COR_CHECK_INT(db.typeList(&tenant0, false, &arrayP), DB_OK);
  COR_CHECK_STR(text(arrayP), "[{\"typeIri\":\"Room\",\"attrs\":[\"temp\",\"at\",\"name\"]},{\"typeIri\":\"Lab\",\"attrs\":[\"temp\",\"name\"]}]");
  COR_CHECK_INT(db.typeList(&tenant0, true, &arrayP), DB_OK);
  COR_CHECK_STR(text(arrayP), "[{\"typeIri\":\"Room\",\"attrs\":[\"temp\",\"at\",\"name\"],\"attrTypes\":{\"temp\":[\"Property\",\"Relationship\"],\"at\":[\"GeoProperty\"],\"name\":[\"LanguageProperty\"]},\"entityCount\":3},"
                              "{\"typeIri\":\"Lab\",\"attrs\":[\"temp\",\"name\"],\"attrTypes\":{\"temp\":[\"Relationship\"],\"name\":[\"LanguageProperty\"]},\"entityCount\":1}]");
  COR_CHECK_INT(db.attrList(&tenant0, false, &arrayP), DB_OK);
  COR_CHECK_STR(text(arrayP), "[{\"attrIri\":\"temp\"},{\"attrIri\":\"at\"},{\"attrIri\":\"name\"}]");
  COR_CHECK_INT(db.attrList(&tenant0, true, &arrayP), DB_OK);
  COR_CHECK_STR(text(arrayP), "[{\"attrIri\":\"temp\",\"typeNames\":[\"Room\",\"Lab\"],\"attrTypes\":[\"Property\",\"Relationship\"],\"attrCount\":4},"
                              "{\"attrIri\":\"at\",\"typeNames\":[\"Room\"],\"attrTypes\":[\"GeoProperty\"],\"attrCount\":1},"
                              "{\"attrIri\":\"name\",\"typeNames\":[\"Room\",\"Lab\"],\"attrTypes\":[\"LanguageProperty\"],\"attrCount\":1}]");

  //
  // An entity of twenty types
  //
  entityPut(&tenant0, "{'id':'urn:E:4','type':['T0','T1','T2','T3','T4','T5','T6','T7','T8','T9','T10','T11','T12','T13','T14','T15','T16','T17','T18','T19'],'x':{'type':'Property','value':1}}");
  request();
  COR_CHECK_INT(db.typeList(&tenant0, false, &arrayP), DB_OK);
  COR_CHECK(strstr(text(arrayP), "\"T19\"") != NULL);
}

COR_TEST(theListsOfTypesAndAttributes)
{
  dbDirNew();
  COR_CHECK_INT(dbRun(DbCrash, lists, NULL), DbRanOk);
}



static void parts(void* arg)
{
  (void) arg;
  CorNode* eP    = NULL;
  CorNode* typeP = NULL;

  entityPut(&tenant0, "{'id':'urn:E:1','type':['Room','Lab'],'scope':'/a','temp':{'type':'Property','value':1,'unit':{'type':'Property','value':'C'}},'name':{'type':'Property','value':'n'}}");
  request();

  COR_CHECK_INT(db.entityTypes(&tenant0, "urn:E:1", &typeP), DB_OK);
  COR_CHECK_STR(text(typeP), "[\"Room\",\"Lab\"]");
  COR_CHECK_INT(db.entityTypes(&tenant0, "urn:E:2", &typeP), DB_NOT_FOUND);

  // One attribute, and what the entity itself has: as in the whole entity
  CorNode* wholeP = NULL;
  COR_CHECK_INT(db.entityRetrieve(&tenant0, "urn:E:1", &wholeP), DB_OK);
  COR_CHECK_INT(db.entityAttrRetrieve(&tenant0, "urn:E:1", "temp", &eP), DB_OK);
  COR_CHECK(corTreeLookup(eP, "name") == NULL);
  for (CorNode* mP = wholeP->value.head; mP != NULL; mP = mP->next)
  {
    if ((strcmp(mP->name, "name") != 0) && COR_CHECK(corTreeLookup(eP, mP->name) != NULL))
      COR_CHECK_STR(text(corTreeLookup(eP, mP->name)), text(mP));
  }

  COR_CHECK_INT(db.entityAttrRetrieve(&tenant0, "urn:E:1", "none", &eP), DB_OK);
  COR_CHECK((corTreeLookup(eP, "id") != NULL) && (corTreeLookup(eP, "temp") == NULL) && (corTreeLookup(eP, "name") == NULL));
  COR_CHECK_INT(db.entityAttrRetrieve(&tenant0, "urn:E:2", "temp", &eP), DB_NOT_FOUND);
  COR_CHECK_INT(db.entityRetrieve(&tenant0, "urn:E:2", &eP), DB_NOT_FOUND);

  // Does it match a geo-query: the broker's question, for a subscription
  request();
  eP = entity("{'id':'urn:E:3','type':'Room','at':{'type':'GeoProperty','value':{'type':'Point','coordinates':[1,1]}}}");
  LdGeoRel* relP = ldGeoRelParse("within", corRest.kallocP);
  if (COR_CHECK(relP != NULL))
  {
    COR_CHECK(db.geoMatchFunc(eP, relP, "Polygon", "[[[0,0],[2,0],[2,2],[0,2],[0,0]]]", "at"));
    COR_CHECK(db.geoMatchFunc(eP, relP, "Polygon", "[[[2,2],[4,2],[4,4],[2,4],[2,2]]]", "at") == false);
    COR_CHECK(db.geoMatchFunc(eP, relP, "Polygon", "[[[0,0],[2,0],[2,2],[0,2],[0,0]]]", "elsewhere") == false);
  }
}

COR_TEST(partsOfAnEntity)
{
  dbDirNew();
  COR_CHECK_INT(dbRun(DbCrash, parts, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// The stored @contexts
//
static void contextsAre(const char* expected)
{
  DbContextRow* rowsV = NULL;
  int           rows  = 77;
  char          buf[1000] = "";
  int           len = 0;

  COR_CHECK_INT(db.contextList(corRest.kallocP, &rowsV, &rows), DB_OK);
  for (int ix = 0; ix < rows; ix++)
    len += snprintf(&buf[len], sizeof(buf) - len, "%s %s %d %s\n", rowsV[ix].id, (rowsV[ix].url != NULL) ? rowsV[ix].url : "-", rowsV[ix].kind, rowsV[ix].body);
  COR_CHECK_STR(buf, expected);
}

static void contexts(void* arg)
{
  (void) arg;
  DbContextRow row;

  contextsAre("");
  COR_CHECK_INT(db.contextSave("urn:C:1", "http://a.org/c", 2, "{\"@context\":{\"a\":\"urn:x:a\"}}"), DB_OK);
  COR_CHECK_INT(db.contextSave("urn:C:2", NULL, 1, NULL), DB_OK);
  COR_CHECK_INT(db.contextSave("urn:C:3", "http://b.org/c", 1, "x"), DB_OK);
  contextsAre("urn:C:1 http://a.org/c 2 {\"@context\":{\"a\":\"urn:x:a\"}}\nurn:C:2 - 1 \nurn:C:3 http://b.org/c 1 x\n");

  COR_CHECK_INT(db.contextSave("urn:C:2", "http://c.org/c", 3, "y"), DB_OK);    // again: in its place
  COR_CHECK_INT(db.contextDelete("urn:C:1"), DB_OK);
  COR_CHECK_INT(db.contextDelete("urn:C:1"), DB_NOT_FOUND);

  COR_CHECK_INT(db.contextGet("urn:C:2", corRest.kallocP, &row), DB_OK);
  COR_CHECK_STR(row.id, "urn:C:2");
  COR_CHECK_STR(row.url, "http://c.org/c");
  COR_CHECK_STR(row.body, "y");
  COR_CHECK_INT(row.kind, 3);
  COR_CHECK_INT(db.contextGet("urn:C:1", corRest.kallocP, &row), DB_NOT_FOUND);
  contextsAre("urn:C:2 http://c.org/c 3 y\nurn:C:3 http://b.org/c 1 x\n");
}

static void contextsNext(void* arg)
{
  (void) arg;
  contextsAre("urn:C:2 http://c.org/c 3 y\nurn:C:3 http://b.org/c 1 x\n");
}

COR_TEST(theStoredContexts)
{
  dbDirNew();
  COR_CHECK_INT(dbRun(DbCrash, contexts, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbClose, contextsNext, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, contextsNext, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// Snapshots and documents
//
static void snapshots(void* arg)
{
  (void) arg;
  CorNode* arrayP = NULL;
  CorNode* docP   = NULL;

  COR_CHECK_INT(db.snapshotQuery(&tenant0, &arrayP), DB_OK);
  COR_CHECK_STR(text(arrayP), "[]");
  COR_CHECK_INT(db.docRetrieve(&tenant0, "snapshots", "urn:S:1", &docP), DB_NOT_FOUND);
  COR_CHECK_INT(db.docReplace(&tenant0, "snapshots", "urn:S:1", json("{'a':1}")), DB_NOT_FOUND);
  COR_CHECK_INT(db.docDelete(&tenant0, "snapshots", "urn:S:1"), DB_NOT_FOUND);
  COR_CHECK_INT(db.snapshotUpdate(&tenant0, "urn:S:1", json("{'a':1}")), DB_NOT_FOUND);

  COR_CHECK_INT(db.snapshotCreate(&tenant0, "urn:S:1", json("{'type':'Snapshot','status':'new','n':1,'o':{'a':1}}")), DB_OK);
  COR_CHECK_INT(db.snapshotCreate(&tenant0, "urn:S:1", json("{'type':'Snapshot'}")), DB_ALREADY_EXISTS);
  COR_CHECK_INT(db.snapshotCreate(&tenant0, "urn:S:2", json("{'type':'Snapshot'}")), DB_OK);

  // Members set, added and taken away; the id and the type are not touched
  COR_CHECK_INT(db.snapshotUpdate(&tenant0, "urn:S:1", json("{'id':'urn:S:9','type':'Other','status':'ready','n':null,'none':null,'p':[1,2]}")), DB_OK);
  COR_CHECK_INT(db.snapshotQuery(&tenant0, &arrayP), DB_OK);
  COR_CHECK_STR(text(arrayP), "[{\"id\":\"urn:S:1\",\"type\":\"Snapshot\",\"status\":\"ready\",\"o\":{\"a\":1},\"p\":[1,2]},{\"id\":\"urn:S:2\",\"type\":\"Snapshot\"}]");
  COR_CHECK_INT(corDbDocMerge(&tenant0, "snapshots", "urn:S:2", NULL), DB_OK);
  COR_CHECK_INT(db.docRetrieve(&tenant0, "snapshots", "urn:S:2", &docP), DB_OK);
  COR_CHECK_STR(text(docP), "{\"id\":\"urn:S:2\",\"type\":\"Snapshot\"}");

  COR_CHECK_INT(db.snapshotDelete(&tenant0, "urn:S:2"), DB_OK);
  COR_CHECK_INT(db.snapshotDelete(&tenant0, "urn:S:2"), DB_NOT_FOUND);
}

static void snapshotsNext(void* arg)
{
  (void) arg;
  CorNode* arrayP = NULL;

  COR_CHECK_INT(db.snapshotQuery(&tenant0, &arrayP), DB_OK);
  COR_CHECK_STR(text(arrayP), "[{\"id\":\"urn:S:1\",\"type\":\"Snapshot\",\"status\":\"ready\",\"o\":{\"a\":1},\"p\":[1,2]}]");
}

COR_TEST(snapshotsAreDocuments)
{
  dbDirNew();
  COR_CHECK_INT(dbRun(DbCrash, snapshots, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, snapshotsNext, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// Subscriptions and registrations, a page at a time
//
static void pages(int (*query)(Tenant*, int, int, CorNode**), const char* letter)
{
  static const struct { int limit; int offset; const char* ids; } pageV[] =
  {
    { 0, 0, "01234" }, { 2, 0, "01" }, { 2, 2, "23" }, { 2, 4, "4" }, { 2, 5, "" }, { 2, 9, "" }, { 0, 3, "34" }, { 9, 1, "1234" }
  };

  for (int ix = 0; ix < (int) (sizeof(pageV) / sizeof(pageV[0])); ix++)
  {
    CorNode* arrayP = NULL;
    char     ids[20];
    int      n = 0;

    COR_CHECK_INT(query(&tenant0, pageV[ix].limit, pageV[ix].offset, &arrayP), DB_OK);
    for (CorNode* sP = arrayP->value.head; sP != NULL; sP = sP->next)
    {
      const char* id = corTreeLookup(sP, "id")->value.s;

      COR_CHECK_INT(id[4], letter[0]);
      ids[n++] = id[6];
    }
    ids[n] = 0;
    COR_CHECK_STR(ids, pageV[ix].ids);
  }
}

static void subscriptions(void* arg)
{
  (void) arg;
  CorNode* outP = NULL;
  char     id[20];

  for (int ix = 0; ix < 5; ix++)
  {
    snprintf(id, sizeof(id), "urn:S:%d", ix);
    COR_CHECK_INT(db.subscriptionCreate(&tenant0, id, json("{'id':'%s','n':%d}", id, ix)), DB_OK);
    COR_CHECK_INT(db.subscriptionCreate(&tenant0, id, json("{'id':'%s','n':%d}", id, ix)), DB_ALREADY_EXISTS);
    snprintf(id, sizeof(id), "urn:R:%d", ix);
    COR_CHECK_INT(db.registrationCreate(&tenant0, id, json("{'id':'%s','n':%d}", id, ix)), DB_OK);
    COR_CHECK_INT(db.registrationCreate(&tenant0, id, json("{'id':'%s','n':%d}", id, ix)), DB_ALREADY_EXISTS);
  }

  pages(db.subscriptionQuery, "S");
  pages(db.registrationQuery, "R");

  COR_CHECK_INT(db.subscriptionRetrieve(&tenant0, "urn:S:3", &outP), DB_OK);
  COR_CHECK_STR(text(outP), "{\"id\":\"urn:S:3\",\"n\":3}");
  COR_CHECK_INT(db.registrationRetrieve(&tenant0, "urn:R:3", &outP), DB_OK);
  COR_CHECK_STR(text(outP), "{\"id\":\"urn:R:3\",\"n\":3}");

  // None of these is there
  COR_CHECK_INT(db.subscriptionRetrieve(&tenant0, "urn:S:7", &outP), DB_NOT_FOUND);
  COR_CHECK_INT(db.subscriptionUpdate(&tenant0, "urn:S:7", json("{'n':1}")), DB_NOT_FOUND);
  COR_CHECK_INT(db.subscriptionReplace(&tenant0, "urn:S:7", json("{'n':1}")), DB_NOT_FOUND);
  COR_CHECK_INT(db.subscriptionDelete(&tenant0, "urn:S:7"), DB_NOT_FOUND);
  COR_CHECK_INT(db.subscriptionStatsFlush(&tenant0, "urn:S:7", 1, 0, 0, 0, 0), DB_NOT_FOUND);
  COR_CHECK_INT(db.registrationRetrieve(&tenant0, "urn:R:7", &outP), DB_NOT_FOUND);
  COR_CHECK_INT(db.registrationUpdate(&tenant0, "urn:R:7", json("{'n':1}")), DB_NOT_FOUND);
  COR_CHECK_INT(db.registrationDelete(&tenant0, "urn:R:7"), DB_NOT_FOUND);
  COR_CHECK_INT(db.registrationStatsFlush(&tenant0, "urn:R:7", 1, 0, 0, 0, 0), DB_NOT_FOUND);

  //
  // Statistics: added to what is there, a time takes the last one's place - and none given, nothing done
  //
  COR_CHECK_INT(db.subscriptionReplace(&tenant0, "urn:S:0", json("{'id':'urn:S:0','notification':{'timesSent':'x','lastFailure':7}}")), DB_OK);
  COR_CHECK_INT(db.subscriptionStatsFlush(&tenant0, "urn:S:0", 0, 0, 0, 0, 0), DB_OK);
  COR_CHECK_INT(db.subscriptionStatsFlush(&tenant0, "urn:S:0", 3, 0, 100, 90, 0), DB_OK);
  COR_CHECK_INT(db.subscriptionStatsFlush(&tenant0, "urn:S:0", 2, 1, 200, 0, 210), DB_OK);
  COR_CHECK_INT(db.subscriptionRetrieve(&tenant0, "urn:S:0", &outP), DB_OK);
  COR_CHECK_STR(text(outP), "{\"id\":\"urn:S:0\",\"notification\":{\"timesSent\":5,\"lastFailure\":210,\"lastNotification\":200,\"lastSuccess\":90,\"timesFailed\":1}}");

  COR_CHECK_INT(db.registrationStatsFlush(&tenant0, "urn:R:0", 0, 0, 5, 0, 0), DB_OK);
  COR_CHECK_INT(db.registrationStatsFlush(&tenant0, "urn:R:0", 1, 2, 0, 30, 0), DB_OK);
  COR_CHECK_INT(db.registrationStatsFlush(&tenant0, "urn:R:0", 1, 0, 0, 0, 40), DB_OK);
  COR_CHECK_INT(db.registrationRetrieve(&tenant0, "urn:R:0", &outP), DB_OK);
  COR_CHECK_STR(text(outP), "{\"id\":\"urn:R:0\",\"n\":0,\"timesSent\":2,\"timesFailed\":2,\"lastSuccess\":30,\"lastFailure\":40}");
}

COR_TEST(subscriptionsAndRegistrations)
{
  dbDirNew();
  COR_CHECK_INT(dbRun(DbCrash, subscriptions, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// What the start refuses, and what it takes
//
static void one(void* arg)
{
  (void) arg;
  COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:E:%d','type':'Room'}", (int) (requestTime % 1000)), DB_OK);
}

COR_TEST(whomTheLockPrefers)
{
  dbDirNew();
  corDbLockPrefer = "nobody";
  COR_CHECK_INT(dbRun(DbCrash, one, NULL), DbRefused);
  COR_CHECK(logHas("--dbLockPrefer 'nobody': reads or writes"));
  corDbLockPrefer = "writes";
  COR_CHECK_INT(dbRun(DbCrash, one, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// A tenant that goes: dropped with all it has, or released - its files stay
//
static void tenantsGo(void* arg)
{
  (void) arg;
  Tenant* t1 = tenantGetOrCreate("t1");
  Tenant* t2 = tenantGetOrCreate("t2");
  char*   was;

  for (int ix = 0; ix < 30; ix++)
  {
    randomWrite(t1);
    randomWrite(t2);
  }

  COR_CHECK_INT(db.tenantDrop(t1), DB_OK);
  COR_CHECK_INT(db.tenantDrop(t1), DB_OK);               // there is nothing any more
  COR_CHECK_INT(dirCount(dbPath("db"), "t1"), 0);
  COR_CHECK_INT(dirCount(dbPath("db"), "t2"), 1);

  // Used again: new, and empty
  was = dbDump(t1);
  COR_CHECK_STR(was, "");
  free(was);
  COR_CHECK_INT(entityPut(t1, "{'id':'urn:E:1','type':'Room'}"), DB_OK);

  was = dbDump(t2);
  fileWrite(dbPath("t2"), was, (long long) strlen(was));
  free(was);
  COR_CHECK_INT(db.tenantRelease(t2), DB_OK);
  COR_CHECK_INT(db.tenantRelease(t2), DB_OK);
  COR_CHECK_INT(db.tenantDrop(t2), DB_OK);
  COR_CHECK_INT(dirCount(dbPath("db"), "t2"), 1);
}

static void tenantsNext(void* arg)
{
  (void) arg;
  char* is = dbDump(tenantGetOrCreate("t2"));

  char* was = fileRead(dbPath("t2"), NULL);
  COR_CHECK_STR(is, was);
  free(was);
  free(is);
  is = dbDump(tenantGetOrCreate("t1"));
  COR_CHECK((strstr(is, "urn:E:1") != NULL) && (strchr(is, '\n') == is + strlen(is) - 1));
  free(is);
}

COR_TEST(tenantsThatGo)
{
  dbDirNew();
  COR_CHECK_INT(dbRun(DbCrash, tenantsGo, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, tenantsNext, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbClose, tenantsNext, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, tenantsNext, NULL), DbRanOk);
}
