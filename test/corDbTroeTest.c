//
// FILE            corDbTroeTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The temporal history (--troe corDB): what the temporal API writes and reads, against a model kept by the test; the
// history after a crash; and an entity as it was at a point in time, against the store as it was then.
//
#include <errno.h>                                       // ENOSPC
#include <stdio.h>                                       // snprintf
#include <stdlib.h>                                      // free
#include <string.h>                                      // strcmp

#include "corNgsild/LdGeoRel.h"                          // LdGeoNear
#include "corNgsild/ldCheckDateTime.h"                   // ldIsoToNanoseconds
#include "corNgsild/ldEntityMerge.h"                     // ldEntityMerge
#include "corNgsild/ldQParse.h"                          // ldQParseStored
#include "corNgsild/ldSysTimestamp.h"                    // ldSysTimestampToIso
#include "corNgsild/ldTypes.h"                           // LdAttrLanguageProperty
#include "corNgsild/ldEntityMatch.h"                     // ldEntitySelectorsCompile
#include "corNgsild/LdEntitySelector.h"                  // LdEntitySelector
#include "corNgsild/LdTypeExpr.h"                        // LdTypeExpr
#include "corRest/CorRestState.h"                        // corRest
#include "corTree/corTreeChildCount.h"                   // corTreeChildCount
#include "corTree/corTreeBuilder.h"                      // corTreeArray
#include "corTree/corTreeLookup.h"                       // corTreeLookup
#include "troe/TroeDriver.h"                             // TroeDriver

#include "corDB/corDbGlobals.h"                          // corDbSync
#include "corDB/corDbHistory.h"                          // corDbHistoryOn

#include "mocks.h"                                       // posix_fallocateMock
#include "testDb.h"                                      // dbRun

extern void troeRegister(TroeDriver* driverP);

TroeDriver troe;



// -----------------------------------------------------------------------------
//
// troeNew - a test's store, with its history
//
static void troeNew(void)
{
  dbDirNew();
  troeRegister(&troe);
  COR_CHECK_INT(troe.init(), TROE_OK);
}



// -----------------------------------------------------------------------------
//
// filterNew - a temporal query of everything
//
static TroeRangeInfo range;

static TroeQueryFilter filterNew(void)
{
  memset(&range, 0, sizeof(range));                      // its texts are the last request's
  TroeQueryFilter filter;

  memset(&filter, 0, sizeof(filter));
  filter.timeproperty   = "modifiedAt";
  filter.limit          = 100000;
  filter.limitGiven     = true;
  filter.geoMinDistance = -1;
  filter.geoMaxDistance = -1;

  return filter;
}



// -----------------------------------------------------------------------------
//
// query - its answer, as text
//

static CorNode* queryTree(TroeQueryFilter* fP)
{
  CorNode* arrayP = NULL;

  memset(&range, 0, sizeof(range));
  COR_CHECK_INT(troe.entityTemporalQuery(&tenant0, fP, &arrayP, &range), TROE_OK);
  return arrayP;
}

static const char* ids(CorNode* arrayP)
{
  static char buf[4000];
  int         len = 0;

  buf[0] = 0;
  for (CorNode* eP = (arrayP != NULL) ? arrayP->value.head : NULL; (eP != NULL) && (len < 3800); eP = eP->next)
    len += snprintf(&buf[len], sizeof(buf) - len, "%s%s", (len > 0) ? " " : "", corTreeLookup(eP, "id")->value.s);

  return buf;
}

static CorNode* retrieve(const char* id, TroeQueryFilter* fP, int expected)
{
  CorNode* entityP = NULL;

  memset(&range, 0, sizeof(range));
  COR_CHECK_INT(troe.entityTemporalRetrieve(&tenant0, id, fP, &entityP, &range), expected);
  return entityP;
}



// -----------------------------------------------------------------------------
//
// values - the values of an attribute's instances, in the answer's order
//
static const char* values(CorNode* entityP, const char* attrName)
{
  static char buf[8][4000];
  static int  ix  = 0;
  char*       out = buf[ix++ % 8];
  int         len = 0;
  CorNode*    aP  = (entityP != NULL) ? corTreeLookup(entityP, attrName) : NULL;

  out[0] = 0;
  for (CorNode* iP = (aP != NULL) ? aP->value.head : NULL; (iP != NULL) && (len < 3900); iP = iP->next)
  {
    CorNode* vP = corTreeLookup(iP, "value");

    len += snprintf(&out[len], sizeof(buf[0]) - len, "%s%s", (len > 0) ? " " : "", (vP != NULL) ? text(vP) : "-");
  }

  return out;
}

static const char* instanceIdOf(CorNode* entityP, const char* attrName, int n)
{
  CorNode* iP = corTreeLookup(entityP, attrName)->value.head;

  for (; n > 0; n--)
    iP = iP->next;
  return corTreeLookup(iP, "instanceId")->value.s;
}



// -----------------------------------------------------------------------------
//
// histDumpTo - every history of every tenant the test has, into a file: a dbRun function
//
static void histDumpTo(void* path)
{
  FILE* fP = fopen((const char*) path, "w");

  for (int t = 0; t < 2; t++)
  {
    Tenant*         tP     = (t == 0) ? &tenant0 : tenantGetOrCreate("second");
    TroeQueryFilter filter = filterNew();
    CorNode*        arrayP = NULL;

    request();
    memset(&range, 0, sizeof(range));
    COR_CHECK_INT(troe.entityTemporalQuery(tP, &filter, &arrayP, &range), TROE_OK);

    for (CorNode* eP = arrayP->value.head; eP != NULL; eP = eP->next)
    {
      CorNode* oneP = NULL;                              // whole: a query leaves out what has no instance on the axis

      COR_CHECK_INT(troe.entityTemporalRetrieve(tP, corTreeLookup(eP, "id")->value.s, &filter, &oneP, &range), TROE_OK);
      fprintf(fP, "%s\n", text(oneP));
    }
  }

  fclose(fP);
}



// -----------------------------------------------------------------------------
//
// temporalWrite - one request of the temporal API's, on a few entities, so that they meet
//
static void temporalWrite(Tenant* tP)
{
  static const char* attrV[] = { "speed", "level", "place" };
  static const char* dsV[]   = { "", ",'datasetId':'urn:ds:a'", ",'datasetId':'urn:ds:b'" };
  char               id[40];
  const char*        attr    = attrV[rnd(3)];

  request();
  snprintf(id, sizeof(id), "urn:e:%u", rnd(8));

  CorNode*        entityP = NULL;
  TroeQueryFilter filter  = filterNew();
  const char*     instId  = "urn:none";

  troe.entityTemporalRetrieve(tP, id, &filter, &entityP, &range);
  if ((entityP != NULL) && (corTreeLookup(entityP, attr) != NULL))
    instId = instanceIdOf(entityP, attr, 0);

  switch (rnd(8))
  {
  case 0:
  case 1:
    troe.entityTemporalCreate(tP, json("{'id':'%s','type':%s,'%s':[{'type':'Property','value':%u%s},{'type':'Property','value':%u,'observedAt':'2026-01-01T00:00:%02uZ'}],"
                                       "'level':{'type':'Property','value':'one'}}",
                                       id, (rnd(2) == 0) ? "'Room'" : "['Room','Hall']", attr, rnd(100), dsV[rnd(3)], rnd(100), rnd(60)));
    break;
  case 2:
    troe.entityTemporalAttrsAdd(tP, id, json("{'%s':[{'type':'Property','value':%u%s}]}", attr, rnd(100), dsV[rnd(3)]));
    break;
  case 3:
    troe.entityTemporalAttrsAdd(tP, id, json("{'type':'T%u'}", rnd(5)));
    break;
  case 4:
    if (rnd(4) == 0)
      troe.entityTemporalDelete(tP, id);
    break;
  case 5:
    troe.entityTemporalAttrDelete(tP, id, attr, (rnd(2) == 0) ? "urn:ds:a" : NULL, rnd(3) == 0);
    break;
  case 6:
    troe.entityTemporalInstanceModify(tP, id, attr, instId, json("{'type':'Property','value':'changed %u','observedAt':'2026-02-01T00:00:%02uZ'}", rnd(100), rnd(60)));
    break;
  case 7:
    troe.entityTemporalInstanceDelete(tP, id, attr, instId);
    break;
  }

  COR_CHECK_INT(corRest.out.lateStatus, 0);
}



// -----------------------------------------------------------------------------
//
// A crash, and all of the history is there: that of the store's writes and of the temporal API's
//
static void lifeOfWrites(void* argP)
{
  for (int ix = 0; ix < 150; ix++)
  {
    Tenant* tP = (rnd(4) == 0) ? tenantGetOrCreate("second") : &tenant0;

    if (rnd(2) == 0)
      randomWrite(tP);
    else
      temporalWrite(tP);
  }

  histDumpTo((void*) dbPath("before"));
}

COR_TEST(theHistoryAfterACrash)
{
  troeNew();

  for (int life = 0; life < 8; life++)
  {
    rndSeed(100 + life);
    corDbSync     = (life % 3 == 2) ? (char*) "request" : corDbSync;
    corDbCompress = (life >= 4);

    COR_CHECK_INT(dbRun((life % 2 == 0) ? DbCrash : DbClose, lifeOfWrites, NULL), DbRanOk);
    requestTime += 1000 * 1000000000ULL;
    COR_CHECK_INT(dbRun(DbCrash, histDumpTo, (void*) dbPath("after")), DbRanOk);
    if (COR_CHECK(dumpsEqual(dbPath("after"), dbPath("before"))) == false)
      break;
  }
}



// -----------------------------------------------------------------------------
//
// What the temporal API writes, step by step
//
static void theWrites(void* argP)
{
  const char* id = "urn:room:1";

  request();
  COR_CHECK_INT(troe.entityTemporalCreate(&tenant0, NULL), TROE_ERR);
  COR_CHECK_INT(troe.entityTemporalCreate(&tenant0, json("{'type':'Room'}")), TROE_ERR);
  COR_CHECK_INT(troe.entityTemporalCreate(&tenant0, json("{'id':'','type':'Room'}")), TROE_ERR);
  COR_CHECK_INT(troe.entityTemporalCreate(&tenant0, json("{'id':1,'type':'Room'}")), TROE_ERR);
  COR_CHECK_INT(troe.entityTemporalAttrsAdd(&tenant0, id, json("{'a':{'type':'Property','value':1}}")), TROE_NOT_FOUND);
  COR_CHECK_INT(troe.entityTemporalDelete(&tenant0, id), TROE_NOT_FOUND);
  COR_CHECK_INT(troe.entityTemporalAttrDelete(&tenant0, id, "a", NULL, true), TROE_NOT_FOUND);
  COR_CHECK_INT(troe.entityTemporalInstanceDelete(&tenant0, id, "a", "urn:i:1"), TROE_NOT_FOUND);
  COR_CHECK_INT(troe.entityTemporalInstanceModify(&tenant0, id, "a", "urn:i:1", json("{'type':'Property','value':1}")), TROE_NOT_FOUND);

  COR_CHECK_INT(troe.entityTemporalCreate(&tenant0, json("{'id':'%s','type':['Room','Hall'],'scope':'/a','@context':'x','note':7,"
                                                         "'t':[{'type':'Property','value':1,'instanceId':'urn:mine'},{'type':'Property','value':2},7,"
                                                         "{'type':'Property','value':3,'datasetId':'urn:ds:a'}],"
                                                         "'n':{'type':'LanguageProperty','languageMap':{'en':'one'}}}", id)), TROE_OK);

  TroeQueryFilter filter  = filterNew();
  CorNode*        entityP = retrieve(id, &filter, TROE_OK);

  COR_CHECK_STR(text(corTreeLookup(entityP, "type")), "[\"Room\",\"Hall\"]");
  COR_CHECK_STR(values(entityP, "t"), "1 2 3");
  COR_CHECK(strcmp(instanceIdOf(entityP, "t", 0), "urn:mine") != 0);        // the system's to give (§ 11.2.2)
  COR_CHECK(corTreeLookup(corTreeLookup(entityP, "n")->value.head, "languageMap") != NULL);
  COR_CHECK(corTreeLookup(entityP, "note") == NULL);
  COR_CHECK_STR(corTreeLookup(corTreeLookup(entityP, "t")->value.tail, "datasetId")->value.s, "urn:ds:a");

  char instV[2][100];
  snprintf(instV[0], sizeof(instV[0]), "%s", instanceIdOf(entityP, "t", 0));
  snprintf(instV[1], sizeof(instV[1]), "%s", instanceIdOf(entityP, "t", 1));

  // There already: appended, its new types too
  request();
  COR_CHECK_INT(troe.entityTemporalCreate(&tenant0, json("{'id':'%s','type':'Office','t':{'type':'Property','value':4}}", id)), TROE_UPDATED);
  COR_CHECK_INT(troe.entityTemporalAttrsAdd(&tenant0, id, json("{'type':['Room','Attic'],'t':[{'type':'Property','value':5}]}")), TROE_OK);
  entityP = retrieve(id, &filter, TROE_OK);
  COR_CHECK_STR(values(entityP, "t"), "1 2 4 5 3");
  COR_CHECK_STR(text(corTreeLookup(entityP, "type")), "[\"Room\",\"Hall\",\"Office\",\"Attic\"]");

  // One instance: a fragment, a bare instance, only its observedAt, one that is none
  request();
  COR_CHECK_INT(troe.entityTemporalInstanceModify(&tenant0, id, "t", instV[0], json("{'t':[{'type':'Property','value':'x'}]}")), TROE_OK);
  COR_CHECK_INT(troe.entityTemporalInstanceModify(&tenant0, id, "t", instV[1], json("{'t':{'type':'Property','value':22}}")), TROE_OK);
  request();
  COR_CHECK_INT(troe.entityTemporalInstanceModify(&tenant0, id, "t", instV[1], json("{'type':'Property','observedAt':'2026-03-01T00:00:00Z'}")), TROE_OK);
  COR_CHECK_INT(troe.entityTemporalInstanceModify(&tenant0, id, "t", "urn:other", json("{'type':'Property','value':1}")), TROE_NOT_FOUND);
  COR_CHECK_INT(troe.entityTemporalInstanceModify(&tenant0, id, "t", instV[1], NULL), TROE_ERR);
  COR_CHECK_INT(troe.entityTemporalInstanceModify(&tenant0, id, "t", instV[1], json("{'id':'x'}")), TROE_ERR);
  entityP = retrieve(id, &filter, TROE_OK);
  COR_CHECK_STR(values(entityP, "t"), "4 5 \"x\" 22 3");               // by modifiedAt

  for (CorNode* iP = corTreeLookup(entityP, "t")->value.head; iP != NULL; iP = iP->next)
  {
    if (strcmp(corTreeLookup(iP, "instanceId")->value.s, instV[1]) == 0)
    {
      COR_CHECK_STR(corTreeLookup(iP, "observedAt")->value.s, "2026-03-01T00:00:00Z");
      COR_CHECK(strcmp(corTreeLookup(iP, "createdAt")->value.s, corTreeLookup(iP, "modifiedAt")->value.s) < 0);
    }
  }

  COR_CHECK_INT(troe.entityTemporalInstanceDelete(&tenant0, id, "t", instV[0]), TROE_OK);
  COR_CHECK_INT(troe.entityTemporalInstanceDelete(&tenant0, id, "t", instV[0]), TROE_NOT_FOUND);
  COR_CHECK_STR(values(retrieve(id, &filter, TROE_OK), "t"), "4 5 22 3");

  // An attribute: a datasetId's, the default ones, all
  COR_CHECK_INT(troe.entityTemporalAttrDelete(&tenant0, id, "t", "urn:ds:a", false), TROE_OK);
  COR_CHECK_STR(values(retrieve(id, &filter, TROE_OK), "t"), "4 5 22");
  COR_CHECK_INT(troe.entityTemporalAttrsAdd(&tenant0, id, json("{'t':[{'type':'Property','value':6,'datasetId':'urn:ds:b'}]}")), TROE_OK);
  COR_CHECK_INT(troe.entityTemporalAttrDelete(&tenant0, id, "t", NULL, false), TROE_OK);
  COR_CHECK_STR(values(retrieve(id, &filter, TROE_OK), "t"), "6");
  COR_CHECK_INT(troe.entityTemporalAttrDelete(&tenant0, id, "t", NULL, true), TROE_OK);
  COR_CHECK(corTreeLookup(retrieve(id, &filter, TROE_OK), "t") == NULL);
  COR_CHECK_INT(troe.entityTemporalAttrDelete(&tenant0, id, "t", NULL, true), TROE_NOT_FOUND);

  COR_CHECK_INT(troe.entityTemporalDelete(&tenant0, id), TROE_OK);
  COR_CHECK_INT(troe.entityTemporalDelete(&tenant0, id), TROE_NOT_FOUND);
  retrieve(id, &filter, TROE_NOT_FOUND);
}

COR_TEST(theTemporalWrites)
{
  troeNew();
  COR_CHECK_INT(dbRun(DbCrash, theWrites, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// Every kind of attribute, as the temporal API gives it, and as the store had it
//
static void theKinds(void* argP)
{
  static const char* kindV[][3] =
  {
    { "Property",         "value",       "1"                       },
    { "GeoProperty",      "value",       "{'type':'Point','coordinates':[1,2]}" },
    { "Relationship",     "object",      "'urn:x:1'"               },
    { "LanguageProperty", "languageMap", "{'en':'one'}"            },
    { "VocabProperty",    "vocab",       "'one'"                   },
    { "JsonProperty",     "json",        "{'a':[1]}"               },
    { "ListProperty",     "valueList",   "[1,2]"                   },
    { "ListRelationship", "objectList",  "['urn:x:1','urn:x:2']"   },
    { "TemporalProperty", "dateTimeValue", "'2026-01-01T00:00:00Z'" },
    { "TemporalProperty", "dateValue",   "'2026-01-01'"            },
    { "TemporalProperty", "timeValue",   "'10:00:00Z'"             }
  };
  TroeQueryFilter filter = filterNew();

  for (unsigned ix = 0; ix < sizeof(kindV) / sizeof(kindV[0]); ix++)
  {
    char id[40];

    snprintf(id, sizeof(id), "urn:kind:%u", ix);
    COR_CHECK_INT(entityPut(&tenant0, "{'id':'%s','type':'T','scope':['/a','/b'],'p':{'type':'%s','%s':%s,'observedAt':'2026-01-01T00:00:00Z'}}", id, kindV[ix][0], kindV[ix][1], kindV[ix][2]), DB_OK);

    CorNode* entityP = retrieve(id, &filter, TROE_OK);
    CorNode* instP   = corTreeLookup(entityP, "p")->value.head;
    CorNode* valueP  = corTreeLookup(instP, kindV[ix][1]);

    COR_CHECK_STR(corTreeLookup(instP, "type")->value.s, kindV[ix][0]);
    if (COR_CHECK(valueP != NULL))
      COR_CHECK_STR(text(valueP), text(json("%s", kindV[ix][2])));
    else
      printf("  %s: %s\n", kindV[ix][1], text(instP));
    COR_CHECK_STR(corTreeLookup(instP, "observedAt")->value.s, "2026-01-01T00:00:00Z");
    COR_CHECK(corTreeLookup(instP, "@form") == NULL);

    // Gone: a tombstone
    request();
    COR_CHECK_INT(db.entityDelete(&tenant0, id), DB_OK);
    entityP = retrieve(id, &filter, TROE_OK);
    COR_CHECK(corTreeLookup(entityP, "deletedAt") != NULL);
  }

  // An attribute that goes, of a kind that has a map
  COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:lang','type':'T','p':{'type':'LanguageProperty','languageMap':{'en':'one'}},'q':{'type':'Property','value':1}}"), DB_OK);
  request();
  COR_CHECK_INT(db.entityReplace(&tenant0, "urn:lang", entity("{'id':'urn:lang','type':'T'}"), 0), DB_OK);
  CorNode* entityP = retrieve("urn:lang", &filter, TROE_OK);
  COR_CHECK_STR(text(corTreeLookup(corTreeLookup(entityP, "p")->value.tail, "languageMap")), "{\"@none\":\"urn:ngsi-ld:null\"}");
  COR_CHECK_STR(values(entityP, "q"), "1 \"urn:ngsi-ld:null\"");
  COR_CHECK(corTreeLookup(corTreeLookup(entityP, "q")->value.tail, "deletedAt") != NULL);
}

COR_TEST(theKindsOfAttributes)
{
  troeNew();
  COR_CHECK_INT(dbRun(DbCrash, theKinds, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// What an entity has beside its attributes - its Scope, its expiresAt -: set, changed, as it was, gone; by a replace, and by a
// merge. And a time as the store keeps it, a number and its form
//
static const char* scopes(CorNode* entityP)              // of each instance: its value, or its languageMap
{
  char* buf = corAlloc(corRest.kallocP, 1000);
  int   len = 0;

  buf[0] = 0;
  CorNode* sP = corTreeLookup(entityP, "scope");
  for (CorNode* iP = (sP != NULL) ? sP->value.head : NULL; iP != NULL; iP = iP->next)
    len += snprintf(&buf[len], 1000 - len, "%s ", text(corTreeLookup(iP, "value")));
  return buf;
}

static int replaced(const char* fmt, const char* more)
{
  CorNode* oldP = NULL;

  request();
  return db.entityReplace(&tenant0, "urn:e", entity(fmt, more), &oldP);
}

static int merged(const char* json)
{
  CorNode*      mergedP = NULL;
  LdMergeReport report  = { NULL };

  request();
  db.entityRetrieve(&tenant0, "urn:e", &mergedP);
  COR_CHECK(ldEntityMerge(mergedP, entity("%s", json), &report, corRest.requestStartTime, corRest.kallocP));
  return db.entityChangesApply(&tenant0, "urn:e", mergedP, &report);
}

static void besideTheAttributes(void* argP)
{
  static const char* e      = "{'id':'urn:e','type':'T'%s}";
  TroeQueryFilter    filter = filterNew();

  COR_CHECK_INT(entityPut(&tenant0, e, ",'scope':['/a','/b'],'expiresAt':1767225600000000000"), DB_OK);
  COR_CHECK_INT(replaced(e, ",'scope':['/a','/b'],'expiresAt':1767225600000000000"), DB_OK);      // the same
  COR_CHECK_INT(replaced(e, ",'scope':['/a','/c'],'expiresAt':1767225660000000000"), DB_OK);
  COR_CHECK_INT(replaced(e, ",'scope':['/a','/c','/d'],'expiresAt':1767225660000000000"), DB_OK);
  COR_CHECK_INT(replaced(e, ",'scope':'/a'"), DB_OK);
  COR_CHECK_INT(replaced(e, ",'scope':'/a'"), DB_OK);
  COR_CHECK_INT(replaced(e, ""), DB_OK);

  CorNode* entityP = retrieve("urn:e", &filter, TROE_OK);
  COR_CHECK_STR(scopes(entityP), "[\"/a\",\"/b\"] [\"/a\",\"/c\"] [\"/a\",\"/c\",\"/d\"] \"/a\" \"urn:ngsi-ld:null\" ");
  COR_CHECK_STR(values(entityP, "expiresAtHistory"), "\"2026-01-01T00:00:00Z\" \"2026-01-01T00:01:00Z\" \"urn:ngsi-ld:null\"");
  COR_CHECK(corTreeLookup(corTreeLookup(entityP, "expiresAtHistory")->value.tail, "deletedAt") != NULL);

  // By a merge
  COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:f','type':'T'}"), DB_OK);
  request();
  COR_CHECK_INT(db.entityDelete(&tenant0, "urn:e"), DB_OK);
  request();
  COR_CHECK_INT(troe.entityTemporalDelete(&tenant0, "urn:e"), TROE_OK);
  COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:e','type':'T'}"), DB_OK);
  COR_CHECK_INT(merged("{'scope':'/m','expiresAt':1767225600000000000,'p':{'type':'Property','value':1}}"), DB_OK);
  COR_CHECK_INT(merged("{'p':{'type':'Property','value':2}}"), DB_OK);
  COR_CHECK_INT(merged("{'scope':'/n','expiresAt':1767225660000000000}"), DB_OK);
  COR_CHECK_INT(merged("{'scope':'urn:ngsi-ld:null','expiresAt':'urn:ngsi-ld:null','p':'urn:ngsi-ld:null'}"), DB_OK);
  entityP = retrieve("urn:e", &filter, TROE_OK);
  COR_CHECK_STR(scopes(entityP), "\"/m\" \"/n\" \"urn:ngsi-ld:null\" ");
  COR_CHECK_STR(values(entityP, "expiresAtHistory"), "\"2026-01-01T00:00:00Z\" \"2026-01-01T00:01:00Z\" \"urn:ngsi-ld:null\"");
  COR_CHECK_STR(values(entityP, "p"), "1 2 \"urn:ngsi-ld:null\"");

  // Times, as the store keeps them
  static const char* formV[][3] =
  {
    { "'@form':'Time',", "36005000000000",       "timeValue"     },
    { "'@form':'Date',", "1767225600000000000",  "dateValue"     },
    { "",                "1767225600000000000",  "dateTimeValue" }
  };
  static const char* renderedV[] = { "10:00:05Z", "2026-01-01", "2026-01-01T00:00:00Z" };
  for (int ix = 0; ix < 3; ix++)
  {
    char id[20];
    snprintf(id, sizeof(id), "urn:time:%d", ix);
    COR_CHECK_INT(entityPut(&tenant0, "{'id':'%s','type':'T','t':{'type':'TemporalProperty',%s'value':%s}}", id, formV[ix][0], formV[ix][1]), DB_OK);
    CorNode* instP = corTreeLookup(retrieve(id, &filter, TROE_OK), "t")->value.head;
    CorNode* vP    = corTreeLookup(instP, formV[ix][2]);
    if (COR_CHECK((vP != NULL) && (vP->type == CorString)))
      COR_CHECK_STR(vP->value.s, renderedV[ix]);
    else
      printf("  %s\n", text(instP));
    COR_CHECK(corTreeLookup(instP, "@form") == NULL);
    COR_CHECK(corTreeLookup(instP, "value") == NULL);
  }
}

COR_TEST(scopeExpiresAtAndTimes)
{
  troeNew();
  COR_CHECK_INT(dbRun(DbCrash, besideTheAttributes, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// Model - the instances of one attribute, as they were given
//
typedef struct Model
{
  int       value;
  int       ds;                                          // -1: none
  uint64_t  observedNs;                                  // 0: none
  uint64_t  modifiedNs;
} Model;

enum { INSTANCES = 60 };

static const char* iso(uint64_t ns)
{
  char* buf = corAlloc(corRest.kallocP, 40);

  ldSysTimestampToIso((long long) ns, buf, 40);
  return buf;
}

//
// before - is A before B in the page's order: the default instance first, then by datasetId; by the time - one without it
// last - and equal times as written
//
static bool before(Model* v, int a, int b, bool observed, bool backward)
{
  if (v[a].ds != v[b].ds)
    return v[a].ds < v[b].ds;

  uint64_t aNs = observed ? v[a].observedNs : v[a].modifiedNs;
  uint64_t bNs = observed ? v[b].observedNs : v[b].modifiedNs;

  if ((aNs == 0) != (bNs == 0))
    return (bNs == 0);
  if (aNs != bNs)
    return backward ? (aNs > bNs) : (aNs < bNs);
  return backward ? (a > b) : (a < b);
}

static void randomPages(void* argP)
{
  static const char* dsV[]   = { "urn:ds:a", "urn:ds:b" };
  uint64_t           startNs = (uint64_t) ldIsoToNanoseconds("2026-01-01T00:00:00Z");
  Model              v[INSTANCES];

  rndSeed(7);

  for (int ix = 0; ix < INSTANCES; ix++)
  {
    v[ix].value      = ix;
    v[ix].ds         = (int) rnd(3) - 1;
    v[ix].observedNs = (rnd(5) == 0) ? 0 : startNs + rnd(20) * 1000000000ULL;

    request();
    v[ix].modifiedNs = requestTime;

    char ds[40]   = "";
    char obs[60]  = "";

    if (v[ix].ds >= 0)
      snprintf(ds, sizeof(ds), ",'datasetId':'%s'", dsV[v[ix].ds]);
    if (v[ix].observedNs != 0)
      snprintf(obs, sizeof(obs), ",'observedAt':'%s'", iso(v[ix].observedNs));

    COR_CHECK(troe.entityTemporalCreate(&tenant0, json("{'id':'urn:e','type':'T','p':{'type':'Property','value':%d%s%s}}", ix, ds, obs)) >= 0);
  }

  for (int turn = 0; turn < 600; turn++)
  {
    request();

    TroeQueryFilter filter   = filterNew();
    bool            observed = (rnd(3) != 0);
    char*           dsFilterV[3];
    int             dsFilter = rnd(5);                   // 0..2: that one, 3: a and none, 4: no filter
    int             rel      = rnd(4);
    uint64_t        base     = observed ? startNs : v[0].modifiedNs;
    uint64_t        fromNs   = base + rnd(observed ? 20 : INSTANCES) * 1000000000ULL;
    uint64_t        toNs     = fromNs + rnd(20) * 1000000000ULL;

    filter.timeproperty = observed ? ((rnd(2) == 0) ? NULL : "observedAt") : "modifiedAt";

    if (rel != 0)
    {
      filter.timerel   = (rel == 1) ? "before" : (rel == 2) ? "after" : "between";
      filter.timeAtIso = iso(fromNs);
      if (rnd(2) == 0)
        filter.timeAtNs = fromNs;
      if (rel == 3)
      {
        filter.endTimeAtIso = iso(toNs);
        if (rnd(2) == 0)
          filter.endTimeAtNs = toNs;
      }
    }

    if (dsFilter < 4)
    {
      memset(dsFilterV, 0, sizeof(dsFilterV));
      dsFilterV[0] = (dsFilter == 0) ? "urn:ds:a" : (dsFilter == 1) ? "urn:ds:b" : "@none";
      if (dsFilter == 3)
        dsFilterV[1] = "urn:ds:a";
      filter.datasetIdV = dsFilterV;
    }

    int  page     = 1 + rnd(30);
    bool backward = false;

    switch (rnd(3))
    {
    case 0:  filter.lastN       = page;  backward = true;  break;
    case 1:  filter.firstN      = page;                    break;
    default: filter.instanceCap = page;                    break;
    }
    filter.offsetN = (rnd(2) == 0) ? 0 : rnd(25);

    // What it should say
    int  orderV[INSTANCES];
    int  n = 0;
    bool more = false;
    char expected[2000];
    int  len = 0;

    expected[0] = 0;
    for (int ix = 0; ix < INSTANCES; ix++)
    {
      uint64_t ns   = observed ? v[ix].observedNs : v[ix].modifiedNs;
      bool     dsOk = (dsFilter == 4) || (dsFilter == v[ix].ds) || ((dsFilter >= 2) && (v[ix].ds == -1)) || ((dsFilter == 3) && (v[ix].ds == 0));
      bool     inIt = (rel == 0) || ((ns != 0) && ((rel == 1) ? (ns < fromNs) : (rel == 2) ? (ns >= fromNs) : ((ns >= fromNs) && (ns < toNs))));

      if ((dsOk == false) || (inIt == false))
        continue;

      int at = n++;
      for (; (at > 0) && before(v, ix, orderV[at - 1], observed, backward); at--)
        orderV[at] = orderV[at - 1];
      orderV[at] = ix;
    }
    for (int at = 0, rank = 0; at < n; at++, rank++)
    {
      if ((at > 0) && (v[orderV[at]].ds != v[orderV[at - 1]].ds))
        rank = 0;
      if (rank >= filter.offsetN + page)
        more = true;
      else if (rank >= filter.offsetN)
        len += snprintf(&expected[len], sizeof(expected) - len, "%s%d", (len > 0) ? " " : "", orderV[at]);
    }

    if ((COR_CHECK_STR(values(retrieve("urn:e", &filter, TROE_OK), "p"), expected) == false) || (COR_CHECK_INT(range.hasMore, more) == false) || (COR_CHECK_INT(range.size, page) == false))
    {
      printf("  turn %d: %s, %s, page %d, offset %d\n", turn, observed ? "observedAt" : "modifiedAt", (rel == 0) ? "no window" : filter.timerel, page, filter.offsetN);
      return;
    }
  }
}

// The largest numbers a request can have: a page after the last instance, or the last entity, is empty
static void farPages(void* argP)
{
  static const int farV[] = { 5, 1000000000, 2147483646, 2147483647 };

  (void) argP;
  request();
  COR_CHECK(troe.entityTemporalCreate(&tenant0, json("{'id':'urn:e','type':'T','p':[{'type':'Property','value':1},{'type':'Property','value':2,'datasetId':'urn:ds:a'},{'type':'Property','value':3,'datasetId':'urn:ds:b'}]}")) >= 0);

  for (int ix = 0; ix < 4; ix++)
  {
    for (int budget = 0; budget < 2; budget++)
    {
      for (int last = 0; last < 2; last++)
      {
        request();
        TroeQueryFilter filter = filterNew();

        filter.offsetN  = farV[ix];
        filter.maxBytes = budget * 100000;
        if (last == 0)
          filter.firstN = 2147483647;
        else
          filter.lastN  = 2147483647;
        COR_CHECK_STR(values(retrieve("urn:e", &filter, TROE_OK), "p"), "");
        COR_CHECK(range.hasMore == false);
      }
    }

    for (int offset = 0; offset < 2; offset++)
    {
      CorNode* arrayP = NULL;

      request();
      TroeQueryFilter filter = filterNew();

      filter.offset = (offset == 0) ? 0 : farV[ix];
      filter.limit  = 2147483647;
      COR_CHECK_INT(troe.entityTemporalQuery(&tenant0, &filter, &arrayP, &range), TROE_OK);
      COR_CHECK_INT(corTreeChildCount(arrayP), (offset == 0) ? 1 : 0);
      COR_CHECK(range.moreEntities == false);
    }
  }
}

COR_TEST(theFarthestPages)
{
  troeNew();
  COR_CHECK_INT(dbRun(DbCrash, farPages, NULL), DbRanOk);
}

COR_TEST(pagesOfInstances)
{
  troeNew();
  COR_CHECK_INT(dbRun(DbCrash, randomPages, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// Queries: which entities, and what of them
//
static void theQueries(void* argP)
{
  for (int ix = 0; ix < 6; ix++)
  {
    COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:e:%d','type':'%s','urn:t':{'type':'Property','value':%d,'observedAt':'2026-01-01T00:00:0%dZ'},"
                                      "'location':{'type':'GeoProperty','value':{'type':'Point','coordinates':[%d,0]},'observedAt':'2026-01-01T00:00:0%dZ'}}",
                            5 - ix, ((ix % 2) == 0) ? "Room" : "Hall", ix, ix, ix, ix), DB_OK);
  }
  request();
  COR_CHECK_INT(troe.entityTemporalCreate(&tenant0, json("{'id':'urn:e:9','type':['Room','Hall'],'urn:t':[{'type':'Property','value':1,'observedAt':'2026-01-01T00:00:01Z'},"
                                                         "{'type':'Property','value':20,'observedAt':'2026-01-01T00:00:20Z'}]}")), TROE_OK);
  request();
  COR_CHECK_INT(db.entityDelete(&tenant0, "urn:e:0"), DB_OK);                 // t: 5

  TroeQueryFilter filter = filterNew();

  COR_CHECK_STR(ids(queryTree(&filter)), "urn:e:0 urn:e:1 urn:e:2 urn:e:3 urn:e:4 urn:e:5 urn:e:9");
  COR_CHECK_INT(range.entityCount, -1);
  COR_CHECK_INT(range.moreEntities, false);

  // Pages, and the count
  filter.count  = true;
  filter.limit  = 2;
  filter.offset = 3;
  COR_CHECK_STR(ids(queryTree(&filter)), "urn:e:3 urn:e:4");
  COR_CHECK_INT(range.entityCount, 7);
  COR_CHECK_INT(range.moreEntities, true);
  filter.offset = 5;
  COR_CHECK_STR(ids(queryTree(&filter)), "urn:e:5 urn:e:9");
  COR_CHECK_INT(range.moreEntities, false);
  filter.limit = 0;
  COR_CHECK_STR(ids(queryTree(&filter)), "");
  COR_CHECK_INT(range.entityCount, 7);

  // Which: ids, types, a pattern, selectors
  char* idV[]   = { "urn:e:1", "urn:e:7", "urn:e:9", NULL };
  char* typeV[] = { "Hall", "None", NULL };

  filter       = filterNew();
  filter.idV   = idV;
  COR_CHECK_STR(ids(queryTree(&filter)), "urn:e:1 urn:e:9");
  filter       = filterNew();
  filter.typeV = typeV;
  COR_CHECK_STR(ids(queryTree(&filter)), "urn:e:0 urn:e:2 urn:e:4 urn:e:9");
  filter.typeV     = NULL;
  filter.idPattern = "[29]$";
  COR_CHECK_STR(ids(queryTree(&filter)), "urn:e:2 urn:e:9");

  //
  // Selectors: one of them matches, on the id or its pattern, and on a type - the entity's types as they are
  //
  char*            sel0V[]     = { "urn:e:1", "urn:e:2", NULL };
  char*            bothV[]     = { "Room", "Hall", NULL };
  LdTypeGroup      groupV[]    = { { &bothV[1], 1 }, { (char*[]) { "Room", NULL }, 1 }, { bothV, 2 } };
  LdTypeExpr       exprV[]     = { { &groupV[0], 1, true }, { &groupV[1], 1, true }, { &groupV[2], 1, false } };
  LdEntitySelector selectorV[] =
  {
    { .idV       = sel0V,    .typeExpr = &exprV[0] },
    { .idPattern = "[39]$",  .typeExpr = &exprV[1] },
    { .idPattern = "[0-5]$", .typeExpr = &exprV[2] }                          // Room and Hall
  };

  COR_CHECK(ldEntitySelectorsCompile(selectorV, 3));
  filter               = filterNew();
  filter.selectorV     = selectorV;
  filter.selectorCount = 3;
  COR_CHECK_STR(ids(queryTree(&filter)), "urn:e:2 urn:e:3 urn:e:9");
  filter.selectorCount = 1;
  COR_CHECK_STR(ids(queryTree(&filter)), "urn:e:2");
  filter.selectorV     = &selectorV[2];
  COR_CHECK_STR(ids(queryTree(&filter)), "");
  ldEntitySelectorsRelease(selectorV, 3);

  CorNode* noneP   = NULL;
  filter           = filterNew();
  filter.idPattern = "[";
  COR_CHECK_INT(troe.entityTemporalQuery(&tenant0, &filter, &noneP, &range), TROE_ERR);
  filter.idPattern     = NULL;
  filter.qSqlPredicate = "x";
  COR_CHECK_INT(troe.entityTemporalQuery(&tenant0, &filter, &noneP, &range), TROE_ERR);

  // Attributes, and the window: the entities with nothing in it are not there
  char* attrV[] = { "location", NULL };

  filter              = filterNew();
  filter.attrV        = attrV;
  filter.timeproperty = "observedAt";
  CorNode* arrayP     = queryTree(&filter);
  COR_CHECK_STR(ids(arrayP), "urn:e:0 urn:e:1 urn:e:2 urn:e:3 urn:e:4 urn:e:5");
  COR_CHECK(corTreeLookup(arrayP->value.head, "urn:t") == NULL);
  filter.attrV     = NULL;
  filter.timerel   = "after";
  filter.timeAtIso = "2026-01-01T00:00:04Z";
  arrayP           = queryTree(&filter);
  COR_CHECK_STR(ids(arrayP), "urn:e:0 urn:e:1 urn:e:9");
  COR_CHECK_STR(values(arrayP->value.tail, "urn:t"), "20");
  COR_CHECK_STR(range.rangeStartIso, "2026-01-01T00:00:04Z");
  COR_CHECK_STR(range.rangeEndIso,   "2026-01-01T00:00:20Z");

  // The other axes: what was created, what was deleted
  filter              = filterNew();
  filter.timeproperty = "deletedAt";
  COR_CHECK_STR(ids(queryTree(&filter)), "urn:e:0");
  filter.timeproperty = "createdAt";
  COR_CHECK_STR(values(queryTree(&filter)->value.tail, "urn:t"), "1 20");

  // q: the entities with an instance that meets it, and of those the instances that do
  static const struct { const char* q; const char* ids; const char* last; } qV[] =
  {
    { "urn:t>3",              "urn:e:0 urn:e:1 urn:e:9",                                 "20"   },
    { "urn:t==1",             "urn:e:4 urn:e:9",                                         "1"    },
    { "urn:t>3;location",     "urn:e:0 urn:e:1",                                         "4"    },
    { "urn:t==0|urn:t==20",       "urn:e:5 urn:e:9",                                         "20"   },
    { "!location",        "urn:e:9",                                                 "1 20" },
    { "!urn:t",               "",                                                        ""     },
    { "nothing==1",       "",                                                        ""     },
    { "urn:t>3|location",     "urn:e:0 urn:e:1 urn:e:2 urn:e:3 urn:e:4 urn:e:5 urn:e:9", "1 20" }
  };

  for (unsigned ix = 0; ix < sizeof(qV) / sizeof(qV[0]); ix++)
  {
    request();
    filter       = filterNew();
    filter.qTree = ldQParseStored(qV[ix].q, corRest.kallocP);
    COR_CHECK(filter.qTree != NULL);
    arrayP       = queryTree(&filter);
    if ((COR_CHECK_STR(ids(arrayP), qV[ix].ids) == false) || (COR_CHECK_STR(values(arrayP->value.tail, "urn:t"), qV[ix].last) == false))
      printf("  q=%s\n", qV[ix].q);
  }

  // Where
  filter                = filterNew();
  filter.geoRelType     = LdGeoNear;
  filter.geoMaxDistance = 250000;                                             // 2.2 degrees
  filter.geoGeometry    = "Point";
  filter.geoCoordinates = "[0,0]";
  COR_CHECK_STR(ids(queryTree(&filter)), "urn:e:3 urn:e:4 urn:e:5");
  filter.geoProperty    = "elsewhere";
  COR_CHECK_STR(ids(queryTree(&filter)), "");
  filter.geoProperty    = NULL;
  filter.geoGeometry    = NULL;
  COR_CHECK_STR(ids(queryTree(&filter)), "");
}

COR_TEST(whichEntities)
{
  troeNew();
  COR_CHECK_INT(dbRun(DbCrash, theQueries, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// The byte budget: entities whole or not at all, the first one cut, the same number of instances of every attribute
//
static void theBudget(void* argP)
{
  char big[1001];

  memset(big, 'x', 1000);
  big[1000] = 0;

  for (int e = 0; e < 3; e++)
  {
    for (int ix = 0; ix < 10; ix++)
    {
      request();
      COR_CHECK(troe.entityTemporalCreate(&tenant0, json("{'id':'urn:e:%d','type':'T','a':{'type':'Property','value':'%s'},'b':{'type':'Property','value':%d}}", e, big, ix)) >= 0);
    }
  }

  request();

  TroeQueryFilter filter = filterNew();
  char*           attrV[] = { "b", NULL };

  filter.maxBytes = 100;                                                      // not one instance
  COR_CHECK(retrieve("urn:e:0", &filter, TROE_OK) == NULL);
  COR_CHECK_INT(filter.budgetHit, true);

  filter          = filterNew();
  filter.maxBytes = 5000;
  CorNode* entityP = retrieve("urn:e:0", &filter, TROE_OK);
  COR_CHECK_INT(filter.budgetHit, true);
  COR_CHECK_INT(range.hasMore, true);
  int per = range.size;
  COR_CHECK((per >= 2) && (per <= 4));
  COR_CHECK_STR(values(entityP, "b"), (per == 2) ? "0 1" : (per == 3) ? "0 1 2" : "0 1 2 3");
  filter.offsetN  = per;                                                      // the next page goes on there
  entityP         = retrieve("urn:e:0", &filter, TROE_OK);
  COR_CHECK_INT(corTreeLookup(corTreeLookup(entityP, "b")->value.head, "value")->value.i, per);

  filter          = filterNew();
  filter.maxBytes = 1000000;
  retrieve("urn:e:0", &filter, TROE_OK);
  COR_CHECK_INT(filter.budgetHit, false);
  COR_CHECK_INT(range.hasMore, false);

  filter.maxBytes = 30000;                                                    // two of the three, whole
  COR_CHECK_STR(ids(queryTree(&filter)), "urn:e:0 urn:e:1");
  COR_CHECK_INT(filter.budgetHit, true);
  COR_CHECK_INT(filter.budgetFetched, 2);
  COR_CHECK_INT(range.moreEntities, true);

  filter          = filterNew();
  filter.maxBytes = 5000;                                                     // the first, cut
  COR_CHECK_STR(ids(queryTree(&filter)), "urn:e:0");
  COR_CHECK_INT(filter.budgetFetched, 1);
  COR_CHECK_INT(range.moreEntities, true);
  COR_CHECK_INT(range.hasMore, true);

  filter          = filterNew();
  filter.maxBytes = 100;
  COR_CHECK_STR(ids(queryTree(&filter)), "");
  COR_CHECK_INT(filter.budgetHit, true);
  COR_CHECK_INT(filter.budgetFetched, 0);

  filter          = filterNew();
  filter.maxBytes = 100000;
  filter.attrV    = attrV;
  COR_CHECK_STR(ids(queryTree(&filter)), "urn:e:0 urn:e:1 urn:e:2");
  COR_CHECK_INT(filter.budgetHit, false);
}

COR_TEST(theByteBudget)
{
  troeNew();
  COR_CHECK_INT(dbRun(DbCrash, theBudget, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// An entity as it was: after each random write the store's entities are kept; later, the history gives each of them back
//
enum { WRITES = 250 };

static char*     thenV[WRITES];                          // the entities then, one line each
static uint64_t  thenNsV[WRITES];

//
// atText - an entity without its types: the history has the types it has now - and without its createdAt: a replaced entity
// keeps its own, which it is the broker that puts into the new one - and without its modifiedAt: a merge that changes no
// attribute sets it, and is no instance
//
static const char* atText(CorNode* entityP)
{
  if (entityP == NULL)
    return "none";

  static const char* nameV[] = { "type", "createdAt", "modifiedAt" };
  CorNode*           copyP   = membersSorted(entityP, 4);

  for (int ix = 0; ix < 3; ix++)
  {
    CorNode* nP = corTreeLookup(copyP, nameV[ix]);

    if (nP != NULL)
      corTreeChildRemove(copyP, nP);
  }

  return text(copyP);
}

static bool entityAtCheck(int ix, bool all)
{
  bool ok = true;

  request();
  for (int e = 0; ok && (e < randomIds); e++)
  {
    char        id[40];
    char        key[60];
    char        expected[8000] = "none";
    CorNode*    entityP = NULL;
    const char* lineP;

    snprintf(id,  sizeof(id),  "urn:E:%d", e);
    snprintf(key, sizeof(key), "\"id\":\"%s\"", id);
    for (lineP = thenV[ix]; *lineP != 0; lineP += strcspn(lineP, "\n") + 1)
    {
      char line[8000];

      snprintf(line, sizeof(line), "%.*s", (int) strcspn(lineP, "\n"), lineP);
      if (strstr(line, key) != NULL)
        memcpy(expected, line, sizeof(line));
    }

    int r = troe.entityAtRetrieve(&tenant0, id, thenNsV[ix], TROE_AT_MODIFIED, &entityP);

    ok = COR_CHECK_INT(r, (strcmp(expected, "none") == 0) ? TROE_NOT_FOUND : TROE_OK) && COR_CHECK_STR(atText(entityP), expected);
    if (ok == false)
      printf("  after write %d, %s\n", ix, id);
  }

  return ok;
}

static void entitiesOverTime(void* argP)
{
  rndSeed(31);

  for (int ix = 0; ix < WRITES; ix++)
  {
    DbQueryFilter filter;
    CorNode*      arrayP = NULL;
    size_t        len    = 0;

    randomWrite(&tenant0);

    memset(&filter, 0, sizeof(filter));
    filter.unpaged = true;
    COR_CHECK_INT(db.entityQuery(&tenant0, &filter, &arrayP), DB_OK);

    FILE* fP = open_memstream(&thenV[ix], &len);

    for (CorNode* eP = arrayP->value.head; eP != NULL; eP = eP->next)
      fprintf(fP, "%s\n", atText(eP));
    fclose(fP);
    thenNsV[ix] = corRest.requestStartTime;
  }

  for (int ix = 0; ix < WRITES; ix++)
  {
    if (entityAtCheck(ix, false) == false)
      break;
  }

  // The query: the store's own, over the entities as they were
  DbQueryFilter filter;
  CorNode*      arrayP = NULL;
  char*         idV[]  = { "urn:E:1", "urn:E:2", "urn:none", NULL };
  int           there  = 0;

  memset(&filter, 0, sizeof(filter));
  filter.unpaged = true;
  for (const char* p = thenV[WRITES / 2]; *p != 0; p += strcspn(p, "\n") + 1)
    ++there;
  COR_CHECK_INT(troe.entityAtQuery(&tenant0, &filter, thenNsV[WRITES / 2], TROE_AT_MODIFIED, &arrayP), TROE_OK);

  int got = 0;
  for (CorNode* eP = arrayP->value.head; eP != NULL; eP = eP->next)
    ++got;
  COR_CHECK_INT(got, there);
  COR_CHECK(there > 3);

  filter.idV = idV;
  COR_CHECK_INT(troe.entityAtQuery(&tenant0, &filter, thenNsV[WRITES - 1], TROE_AT_MODIFIED, &arrayP), TROE_OK);
  for (CorNode* eP = arrayP->value.head; eP != NULL; eP = eP->next)
    COR_CHECK((strcmp(corTreeLookup(eP, "id")->value.s, "urn:E:1") == 0) || (strcmp(corTreeLookup(eP, "id")->value.s, "urn:E:2") == 0));
  COR_CHECK_INT(troe.entityAtQuery(&tenant0, &filter, 1, TROE_AT_MODIFIED, &arrayP), TROE_OK);
  COR_CHECK(arrayP->value.head == NULL);
}

COR_TEST(entitiesAsTheyWere)
{
  troeNew();
  COR_CHECK_INT(dbRun(DbCrash, entitiesOverTime, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// The other axis: the last OBSERVATION at a time. And an entity that expires, and one with no event
//
static void observed(void* argP)
{
  CorNode* entityP = NULL;

  request();
  troe.entityTemporalCreate(&tenant0, json("{'id':'urn:e','type':['A','B'],'p':[{'type':'Property','value':3,'observedAt':'2026-01-03T00:00:00Z'},"
                                           "{'type':'Property','value':1,'observedAt':'2026-01-01T00:00:00Z'},"
                                           "{'type':'Property','value':2,'observedAt':'2026-01-02T00:00:00Z'},"
                                           "{'type':'Property','value':9,'datasetId':'urn:ds:1','observedAt':'2026-01-02T00:00:00Z'},"
                                           "{'type':'Property','value':8,'datasetId':'urn:ds:1','observedAt':'2026-01-02T00:00:00Z'}],"
                                           "'q':{'type':'Property','value':'q'}}"));

  static const char* atV[] = { "2026-01-01T12:00:00Z", "2026-01-02T12:00:00Z", "2026-01-04T00:00:00Z" };

  for (int ix = 0; ix < 3; ix++)
  {
    COR_CHECK_INT(troe.entityAtRetrieve(&tenant0, "urn:e", (uint64_t) ldIsoToNanoseconds(atV[ix]), TROE_AT_OBSERVED, &entityP), TROE_OK);

    CorNode* p = corTreeLookup(entityP, "p");

    COR_CHECK_INT(corTreeLookup(corTreeLookup(p, "@none"), "value")->value.i, ix + 1);
    if (ix == 0)
      COR_CHECK(corTreeLookup(p, "urn:ds:1") == NULL);
    else
      COR_CHECK_INT(corTreeLookup(corTreeLookup(p, "urn:ds:1"), "value")->value.i, 8);
    COR_CHECK(corTreeLookup(entityP, "q") != NULL);
    COR_CHECK_STR(text(corTreeLookup(entityP, "type")), "[\"A\",\"B\"]");
  }

  COR_CHECK_INT(troe.entityAtRetrieve(&tenant0, "urn:none", requestTime, TROE_AT_OBSERVED, &entityP), TROE_NOT_FOUND);
  COR_CHECK_INT(troe.entityAtRetrieve(&tenant0, "urn:e", 1, TROE_AT_OBSERVED, &entityP), TROE_NOT_FOUND);

  COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:x','type':'T','expiresAt':'2026-01-01T00:00:00Z','scope':'/a','p':{'type':'Property','value':1}}"), DB_OK);
  COR_CHECK_INT(troe.entityAtRetrieve(&tenant0, "urn:x", requestTime, TROE_AT_MODIFIED, &entityP), TROE_OK);
  COR_CHECK_STR(corTreeLookup(entityP, "scope")->value.s, "/a");
  COR_CHECK_INT(corTreeLookup(entityP, "expiresAt")->value.i, ldIsoToNanoseconds("2026-01-01T00:00:00Z"));
}

COR_TEST(theLastObservation)
{
  troeNew();
  COR_CHECK_INT(dbRun(DbCrash, observed, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// History from another store (historyImport): the instances with the ids and the times they had
//
static TroeEvent* imported(TroeEvent* nextP, TroeOp op, const char* attrName, const char* datasetId, const char* instanceId, uint64_t modifiedNs, uint64_t createdNs, CorNode* snapshotP)
{
  TroeEvent* evP = (TroeEvent*) corAlloc(corRest.kallocP, sizeof(TroeEvent));

  memset(evP, 0, sizeof(TroeEvent));
  evP->op           = op;
  evP->tenantP      = &tenant0;
  evP->entityId     = "urn:i:1";
  evP->entityType   = "Room";
  evP->attrName     = attrName;
  evP->datasetId    = datasetId;
  evP->instanceId   = instanceId;
  evP->modifiedAtNs = modifiedNs;
  evP->createdAtNs  = createdNs;
  evP->attrSnapshot = (attrName != NULL) ? snapshotP : NULL;
  evP->next         = nextP;
  if (attrName == NULL)
    evP->entitySnapshot = snapshotP;

  return evP;
}

static void imports(void* argP)
{
  const uint64_t s      = 1000000000ULL;
  TroeQueryFilter filter = filterNew();

  request();
  COR_CHECK_INT(troe.historyImport(NULL, 0), TROE_OK);

  TroeEvent* eventP = NULL;                              // from the last to the first

  eventP = imported(eventP, TroeOpEntityDeleted,  NULL,  NULL,       NULL,          900 * s, 0, NULL);
  eventP = imported(eventP, TroeOpAttrDeleted,    "lang", NULL,      "urn:in:7",    800 * s, 0, json("{'@none':{}}"));
  eventP = imported(eventP, TroeOpAttrDeleted,    "none", NULL,      "urn:in:6",    800 * s, 0, json("{'@none':{}}"));
  eventP = imported(eventP, TroeOpAttrDeleted,    "p",   "urn:ds:1", "urn:in:5",    800 * s, 0, json("{'urn:ds:1':{'type':'Property'}}"));
  eventP = imported(eventP, TroeOpEntityReplaced, NULL,  NULL,       NULL,          700 * s, 0, json("{'type':['Room','Hall']}"));
  eventP = imported(eventP, TroeOpAttrCreated,    "lang", "",        "",            650 * s, 0, json("{'@none':{'type':'LanguageProperty','value':{'en':'x'}}}"));
  eventP = imported(eventP, TroeOpAttrModified,   "p",   "urn:ds:1", "urn:in:3",    600 * s, 500 * s, json("{'@none':{'type':'Property','value':'no'},'urn:ds:1':{'type':'Property','value':3}}"));
  eventP = imported(eventP, TroeOpAttrModified,   "p",   "urn:ds:2", "urn:in:2",    600 * s, 500 * s, json("{'x':{'type':'Property','value':2}}"));
  eventP = imported(eventP, TroeOpAttrCreated,    "p",   NULL,       "urn:in:1",    500 * s, 0, json("{'@none':{'type':'Property','value':1,'instanceId':'urn:other'}}"));
  eventP = imported(eventP, TroeOpEntityCreated,  NULL,  NULL,       NULL,          500 * s, 0, json("{'type':'Room'}"));
  COR_CHECK_INT(troe.historyImport(eventP, 10), TROE_OK);

  CorNode* entityP = retrieve("urn:i:1", &filter, TROE_OK);

  COR_CHECK_STR(text(corTreeLookup(entityP, "type")), "[\"Room\",\"Hall\"]");
  COR_CHECK_STR(corTreeLookup(entityP, "createdAt")->value.s, "1970-01-01T00:08:20Z");
  COR_CHECK_STR(corTreeLookup(entityP, "deletedAt")->value.s, "1970-01-01T00:15:00Z");
  COR_CHECK_STR(values(entityP, "p"), "1 3 \"urn:ngsi-ld:null\" 2");
  COR_CHECK_STR(instanceIdOf(entityP, "p", 0), "urn:in:1");
  COR_CHECK_STR(instanceIdOf(entityP, "p", 1), "urn:in:3");
  COR_CHECK_STR(corTreeLookup(corTreeLookup(entityP, "p")->value.head->next, "createdAt")->value.s, "1970-01-01T00:08:20Z");
  COR_CHECK_STR(corTreeLookup(corTreeLookup(entityP, "lang")->value.tail, "type")->value.s, "LanguageProperty");     // the attribute's (§ 5.3.2.5)
  COR_CHECK_STR(corTreeLookup(corTreeLookup(entityP, "none")->value.tail, "type")->value.s, "Property");

  // Again: refused whole
  COR_CHECK_INT(troe.historyImport(eventP, 10), TROE_ERR);
  COR_CHECK(logHas("is there already"));
  COR_CHECK_STR(values(retrieve("urn:i:1", &filter, TROE_OK), "p"), "1 3 \"urn:ngsi-ld:null\" 2");

  // What is none
  COR_CHECK_INT(troe.historyImport(imported(NULL, TroeOpAttrCreated, "p", NULL, "urn:in:9", 5, 0, NULL), 1), TROE_ERR);
  COR_CHECK_INT(troe.historyImport(imported(NULL, TroeOpAttrCreated, "p", NULL, "urn:in:9", 5, 0, json("{'@none':7}")), 1), TROE_ERR);
  COR_CHECK_INT(troe.historyImport(imported(NULL, TroeOpAttrCreated, "p", NULL, "urn:in:9", 5, 0, json("{}")), 1), TROE_ERR);
  eventP = imported(NULL, TroeOpAttrCreated, NULL, NULL, "urn:in:9", 5, 0, NULL);
  COR_CHECK_INT(troe.historyImport(eventP, 1), TROE_ERR);
  eventP->entityId = NULL;
  COR_CHECK_INT(troe.historyImport(eventP, 1), TROE_ERR);

  histDumpTo((void*) dbPath("before"));
}

COR_TEST(historyFromAnotherStore)
{
  troeNew();
  COR_CHECK_INT(dbRun(DbCrash, imports, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, histDumpTo, (void*) dbPath("after")), DbRanOk);
  COR_CHECK(dumpsEqual(dbPath("after"), dbPath("before")));
}



// -----------------------------------------------------------------------------
//
// Entities that were there before their history was: their attributes' instances have no 'created' event. Types that came to
// one without an attribute are there when the history is written anew
//
static void withoutHistory(void* argP)
{
  COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:old','type':'T','p':{'type':'Property','value':1}}"), DB_OK);
}

static void withHistory(void* argP)
{
  request();
  LdMergeReport report;
  memset(&report, 0, sizeof(report));
  COR_CHECK_INT(db.entityAttrsSet(&tenant0, "urn:old", entity("{'p':{'type':'Property','value':2}}"), true, requestTime, &report), DB_OK);
  COR_CHECK_INT(troe.entityTemporalAttrsAdd(&tenant0, "urn:old", json("{'type':['T','Late']}")), TROE_OK);

  TroeQueryFilter filter = filterNew();
  CorNode*        entityP = retrieve("urn:old", &filter, TROE_OK);

  COR_CHECK_STR(text(corTreeLookup(entityP, "type")), "[\"T\",\"Late\"]");
  COR_CHECK_STR(values(entityP, "p"), "2");

  if (argP != NULL)
    ((void (*)(void*)) argP)(NULL);
  histDumpTo((void*) dbPath("before"));
}

COR_TEST(anEntityOlderThanItsHistory)
{
  troeNew();
  corDbHistoryOn = false;
  COR_CHECK_INT(dbRun(DbClose, withoutHistory, NULL), DbRanOk);
  corDbHistoryOn = true;
  COR_CHECK_INT(dbRun(DbCrash, withHistory, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, histDumpTo, (void*) dbPath("after")), DbRanOk);
  COR_CHECK(dumpsEqual(dbPath("after"), dbPath("before")));
}



#if defined(__linux__)    // mocks
#if defined(__linux__)
// -----------------------------------------------------------------------------
//
// A log that cannot take the history: the write that met it is told so, the ones after it are refused, and once the disk has
// room again all is on it
//
static bool full = false;

static int fallocateFull(int fd, off_t from, off_t len)
{
  return full ? ENOSPC : __real_posix_fallocate(fd, from, len);
}

static int bigWrite(bool temporal, int ix)
{
  static char big[60001];

  memset(big, 'x', sizeof(big) - 1);
  request();
  if (temporal == true)
    return troe.entityTemporalCreate(&tenant0, json("{'id':'urn:e:1','type':'T','p':{'type':'Property','value':'%d %s'}}", ix, big));

  return entityPut(&tenant0, "{'id':'urn:w:%d','type':'T','p':{'type':'Property','value':'%s'}}", ix, big);
}

static void noRoom(void* argP)
{
  bool temporal = (argP != NULL);
  int  ix       = 0;

  posix_fallocateMock = fallocateFull;
  bigWrite(temporal, ix++);
  full = true;

  for (; (ix < 300) && (corRest.out.lateStatus == 0); ix++)
  {
    int r = bigWrite(temporal, ix);

    if (corRest.out.lateStatus == 0)
      COR_CHECK(r >= 0);
  }

  COR_CHECK_INT(corRest.out.lateStatus, 503);
  COR_CHECK(logHas("No space left on device"));

  // Paused: refused, and nothing done
  request();
  TroeQueryFilter filter = filterNew();
  filter.count           = true;
  char*           held   = strdup(text(queryTree(&filter)));

  request();
  COR_CHECK_INT(troe.entityTemporalCreate(&tenant0, json("{'id':'urn:e:1','type':'T','p':{'type':'Property','value':1}}")), TROE_ERR);
  COR_CHECK_INT(corRest.out.lateStatus, 503);
  request();
  COR_CHECK(troe.entityTemporalDelete(&tenant0, "urn:e:1") != TROE_OK);
  COR_CHECK_INT(corRest.out.lateStatus, 503);
  request();
  COR_CHECK_STR(text(queryTree(&filter)), held);
  COR_CHECK_INT(corRest.out.lateStatus, 0);              // a read is not refused
  free(held);

  full = false;
  for (int ms = 0; ms < 8000; ms += 20)
  {
    if (entityPut(&tenant0, "{'id':'urn:last','type':'T','p':{'type':'Property','value':1}}") == DB_OK)
      break;
    msSleep(20);
  }
  COR_CHECK_INT(corRest.out.lateStatus, 0);
  COR_CHECK(ids(queryTree(&filter)) != NULL);
  histDumpTo((void*) dbPath("before"));
}

COR_TEST(noRoomForTheHistory)
{
  for (int turn = 0; turn < 2; turn++)
  {
    troeNew();
    COR_CHECK_INT(dbRun(DbCrash, noRoom, (turn == 0) ? NULL : (void*) "temporal"), DbRanOk);
    COR_CHECK_INT(dbRun(DbCrash, histDumpTo, (void*) dbPath("after")), DbRanOk);
    COR_CHECK(dumpsEqual(dbPath("after"), dbPath("before")));
  }
}



// -----------------------------------------------------------------------------
//
// --dbSync request: a temporal write is answered once its history is on the disk
//
static int  syncs     = 0;
static bool syncFails = false;

static int fdatasyncCounted(int fd)
{
  msSleep(5);
  if (syncFails == true)
  {
    errno = EIO;
    return -1;
  }

  int r = __real_fdatasync(fd);

  __atomic_add_fetch(&syncs, 1, __ATOMIC_SEQ_CST);
  return r;
}

static void syncedWrites(void* argP)
{
  char instId[100];

  fdatasyncMock = fdatasyncCounted;

  for (int ix = 0; ix < 6; ix++)
  {
    int was = __atomic_load_n(&syncs, __ATOMIC_SEQ_CST);

    request();
    switch (ix)
    {
    case 0: COR_CHECK_INT(troe.entityTemporalCreate(&tenant0, json("{'id':'urn:e','type':'T','p':[{'type':'Property','value':1},{'type':'Property','value':2}]}")), TROE_OK);  break;
    case 1: COR_CHECK_INT(troe.entityTemporalAttrsAdd(&tenant0, "urn:e", json("{'q':{'type':'Property','value':1}}")), TROE_OK);  break;
    case 2: COR_CHECK_INT(troe.entityTemporalAttrDelete(&tenant0, "urn:e", "q", NULL, true), TROE_OK);  break;
    case 3: COR_CHECK_INT(troe.entityTemporalInstanceModify(&tenant0, "urn:e", "p", instId, json("{'type':'Property','value':3}")), TROE_OK);  break;
    case 4: COR_CHECK_INT(troe.entityTemporalInstanceDelete(&tenant0, "urn:e", "p", instId), TROE_OK);  break;
    case 5: COR_CHECK_INT(troe.entityTemporalDelete(&tenant0, "urn:e"), TROE_OK);  break;
    }

    if (COR_CHECK(__atomic_load_n(&syncs, __ATOMIC_SEQ_CST) > was) == false)
      printf("  write %d\n", ix);

    if (ix < 3)
    {
      TroeQueryFilter filter = filterNew();
      snprintf(instId, sizeof(instId), "%s", instanceIdOf(retrieve("urn:e", &filter, TROE_OK), "p", 0));
    }
  }
}

COR_TEST(aTemporalWriteIsSynced)
{
  troeNew();
  corDbSync = "request";
  COR_CHECK_INT(dbRun(DbCrash, syncedWrites, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// No memory: every allocation of a write refused in turn. What is in the history is in its log - the next start has the same -
// and a write that said no has written nothing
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

enum { NoCreate, NoCreateNew, NoAttrsAdd, NoTypesAdd, NoDelete, NoAttrDelete, NoInstModify, NoInstDelete, NoImport, NoFunctions };

static int* noMemP;                                      // shared: [0] the allocations of the function, [1] what it returned
static int  noFunction;
static int  noAt;

static void noMemWrite(void* argP)
{
  static const char* fragmentV[NoFunctions] =
  {
    [NoCreate]     = "{'id':'urn:e:1','type':'New','q':[{'type':'Property','value':1},{'type':'Property','value':2}]}",
    [NoCreateNew]  = "{'id':'urn:e:9','type':['New','Other'],'q':[{'type':'Property','value':1},{'type':'Property','value':2}]}",
    [NoAttrsAdd]   = "{'q':[{'type':'Property','value':1},{'type':'Property','value':2,'datasetId':'urn:ds:1'}]}",
    [NoTypesAdd]   = "{'type':['New','Other','Third','Fourth']}",
    [NoInstModify] = "{'type':'Property','value':'changed'}"
  };
  char            instId[100];
  CorNode*        bodyP  = NULL;
  TroeQueryFilter filter = filterNew();
  int             r      = TROE_OK;

  request();
  troe.entityTemporalCreate(&tenant0, json("{'id':'urn:e:1','type':'T','p':[{'type':'Property','value':1},{'type':'Property','value':2}]}"));
  snprintf(instId, sizeof(instId), "%s", instanceIdOf(retrieve("urn:e:1", &filter, TROE_OK), "p", 0));

  if (noAt != 0)
    histDumpTo((void*) dbPath("was"));

  mallocMock  = mallocRefused;
  callocMock  = callocRefused;
  reallocMock = reallocRefused;

  request();
  if (fragmentV[noFunction] != NULL)
    bodyP = json("%s", fragmentV[noFunction]);

  TroeEvent event;

  memset(&event, 0, sizeof(event));
  event.op           = TroeOpAttrCreated;
  event.tenantP      = &tenant0;
  event.entityId     = "urn:e:8";
  event.entityType   = "T";
  event.modifiedAtNs = requestTime;
  event.attrName     = "p";
  event.attrSnapshot = json("{'@none':{'type':'Property','value':1}}");

  corAlloc(corRest.kallocP, 100000);                     // the request's own memory: the next piece has to be allocated

  allocations = 0;
  refuseAt    = (noAt != 0) ? noAt : 1000000;
  switch (noFunction)
  {
  case NoCreate:
  case NoCreateNew:   r = troe.entityTemporalCreate(&tenant0, bodyP);                                       break;
  case NoAttrsAdd:
  case NoTypesAdd:    r = troe.entityTemporalAttrsAdd(&tenant0, "urn:e:1", bodyP);                          break;
  case NoDelete:      r = troe.entityTemporalDelete(&tenant0, "urn:e:1");                                   break;
  case NoAttrDelete:  r = troe.entityTemporalAttrDelete(&tenant0, "urn:e:1", "p", NULL, true);              break;
  case NoInstModify:  r = troe.entityTemporalInstanceModify(&tenant0, "urn:e:1", "p", instId, bodyP);       break;
  case NoInstDelete:  r = troe.entityTemporalInstanceDelete(&tenant0, "urn:e:1", "p", instId);              break;
  case NoImport:      r = troe.historyImport(&event, 1);                                                    break;
  }
  noMemP[0] = allocations;
  noMemP[1] = r;
  refuseAt  = 0;

  histDumpTo((void*) dbPath("before"));
}

static void noMemRun(int ix)
{
  int count = 0;

  noFunction = ix;
  noMemP     = &noMemP[2 * ix];
  for (int mode = 0; mode < 2; mode++)
  {
    refuseOn = (mode == 1);

    for (noAt = 0; noAt <= count; noAt++)
    {
      dirEmpty(dbDir);
      if ((COR_CHECK_INT(dbRun(DbCrash, noMemWrite, NULL), DbRanOk) == false) ||
          (COR_CHECK_INT(dbRun(DbCrash, histDumpTo, (void*) dbPath("after")), DbRanOk) == false) ||
          (COR_CHECK(dumpsEqual(dbPath("after"), dbPath("before"))) == false) ||
          ((noAt != 0) && (noMemP[1] < 0) && (COR_CHECK(dumpsEqual(dbPath("before"), dbPath("was"))) == false)))
      {
        printf("  function %d, allocation %d%s of %d refused: it returned %d\n", ix, noAt, refuseOn ? " and on" : "", count, noMemP[1]);
        return;
      }

      if (noAt == 0)
      {
        count = noMemP[0];
        COR_CHECK(noMemP[1] >= 0);
        COR_CHECK(count > 0);
      }
    }
  }
}

COR_TEST(noMemoryForATemporalWrite)
{
  setenv("COR_TREE_HEAP", "malloc", 1);
  troeNew();
  corDbSyncInterval = 1000;
  noMemP = mmap(NULL, 4096, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
  dbParallel(NoFunctions, noMemRun);
}
#endif  // __linux__
#endif  // mocks
