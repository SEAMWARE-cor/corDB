//
// FILE            corDbIndexesTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The declared indexes: what --dbValueIndexes takes, the admin API's functions, and that a declaration outlives the broker
//
#include <stdio.h>                                       // snprintf
#include <stdlib.h>                                      // malloc, free
#include <string.h>                                      // strcmp, strstr, strdup

#include "corRest/CorRestState.h"                        // corRest
#include "corTree/corTreeLookup.h"                       // corTreeLookup
#include "corNgsild/ldQParse.h"                          // ldQParseStored
#include "db/DbQueryFilter.h"                            // DbQueryFilter
#include "db/Tenant.h"                                   // tenantGetOrCreate

#include "corDB/corDbGlobals.h"                          // corDbIndexesOption
#include "corDB/corDbIndexes.h"                          // corDbIndexesMax, corDbIndexesCovering
#include "corDB/test/testDb.h"                           // dbRun, entityPut



// -----------------------------------------------------------------------------
//
// listIs - the declarations: "attribute|type|tenant|declaredBy ..."
//
static void listIs(const char* expected)
{
  CorNode* arrayP = NULL;
  char     buf[8192];
  int      len = 0;

  buf[0] = 0;
  COR_CHECK_INT(db.indexList(&arrayP), DB_OK);

  for (CorNode* dP = arrayP->value.head; dP != NULL; dP = dP->next)
  {
    CorNode* typeP   = corTreeLookup(dP, "type");
    CorNode* tenantP = corTreeLookup(dP, "tenant");

    COR_CHECK_INT(strlen(corTreeLookup(dP, "id")->value.s), 8);
    len += snprintf(&buf[len], sizeof(buf) - len, "%s%s|%s|%s|%s", (len == 0) ? "" : " ", corTreeLookup(dP, "attribute")->value.s,
                    (typeP != NULL) ? typeP->value.s : "", (tenantP != NULL) ? tenantP->value.s : "", corTreeLookup(dP, "declaredBy")->value.s);
  }

  COR_CHECK_STR(buf, expected);
}

static void listTo(void* arg)
{
  listIs(arg);
}

static DbRan started(const char* option, const char* expected)
{
  corDbIndexesOption = (char*) option;
  return dbRun(DbCrash, listTo, (void*) ((expected != NULL) ? expected : ""));
}

COR_TEST(theOption)
{
  dbDirNew();

  // Lists of attributes
  COR_CHECK_INT(started("", ""), DbRanOk);
  COR_CHECK_INT(started("urn:x:a", "urn:x:a|||dbValueIndexes"), DbRanOk);
  COR_CHECK_INT(started(" \turn:x:a,urn:x:b", "urn:x:a|||dbValueIndexes urn:x:b|||dbValueIndexes"), DbRanOk);
  COR_CHECK_INT(started(",urn:x:a,,urn:x:b,", "urn:x:a|||dbValueIndexes urn:x:b|||dbValueIndexes"), DbRanOk);
  COR_CHECK_INT(started("urn:x:a,short", NULL), DbRefused);
  COR_CHECK_INT(started("urn:x:a,urn:x:b,urn:x:a", NULL), DbRefused);

  // JSON
  COR_CHECK_INT(started("[]", ""), DbRanOk);
  COR_CHECK_INT(started(" [ {\"attribute\":\"urn:x:a\"}, {\"attribute\":\"urn:x:a\",\"type\":\"urn:t:R\"}, {\"attribute\":\"urn:x:a\",\"tenant\":\"t1\"}, {\"attribute\":\"urn:x:a\",\"type\":\"urn:t:R\",\"tenant\":\"t1\"} ]",
                        "urn:x:a|||dbValueIndexes urn:x:a|urn:t:R||dbValueIndexes urn:x:a||t1|dbValueIndexes urn:x:a|urn:t:R|t1|dbValueIndexes"), DbRanOk);

  static const char* badV[] =
  {
    "[", "[}", "[1]", "[\"urn:x:a\"]", "[{}]", "[{\"attribute\":1}]", "[{\"attribute\":\"urn:x:a\",\"type\":1}]", "[{\"attribute\":\"urn:x:a\",\"tenant\":null}]",
    "[{\"attribute\":\"a\"}]", "[{\"attribute\":\"urn:x:a\",\"type\":\"Room\"}]", "[{\"attribute\":\"urn:x:a\"},{\"attribute\":\"urn:x:a\"}]"
  };

  for (int ix = 0; ix < (int) (sizeof(badV) / sizeof(badV[0])); ix++)
  {
    if (!COR_CHECK_INT(started(badV[ix], NULL), DbRefused))
      printf("  %s\n", badV[ix]);
  }

  //
  // As many as there can be, and one more: that one is not left out without a word
  //
  char* option = malloc(80 * 20);
  int   len    = 0;
  char* expected = malloc(80 * 40);
  int   eLen     = 0;

  COR_CHECK_INT(corDbIndexesMax(), 64);
  for (int ix = 0; ix < 65; ix++)
  {
    len += snprintf(&option[len], 20, "%surn:x:%d", (ix == 0) ? "" : ",", ix);

    if (ix < 64)
      eLen += snprintf(&expected[eLen], 40, "%surn:x:%d|||dbValueIndexes", (ix == 0) ? "" : " ", ix);
    if (ix == 63)
      COR_CHECK_INT(started(option, expected), DbRanOk);
  }
  COR_CHECK_INT(started(option, expected), DbRefused);
  COR_CHECK(logHas("64 declared indexes at most"));
  free(option);
  free(expected);
}



// -----------------------------------------------------------------------------
//
// The admin API
//
static const char* idOfAttr(const char* attr, const char* tenant)
{
  CorNode* arrayP = NULL;

  db.indexList(&arrayP);
  for (CorNode* dP = arrayP->value.head; dP != NULL; dP = dP->next)
  {
    CorNode* tenantP = corTreeLookup(dP, "tenant");

    if ((strcmp(corTreeLookup(dP, "attribute")->value.s, attr) == 0) && ((tenant == NULL) == (tenantP == NULL)))
      return corTreeLookup(dP, "id")->value.s;
  }

  return "none";
}

static int found(Tenant* tP, const char* q)
{
  DbQueryFilter filter = { 0 };
  CorNode*      arrayP = NULL;

  filter.qExpr   = ldQParseStored(q, corRest.kallocP);
  filter.unpaged = true;
  COR_CHECK_INT(db.entityQuery(tP, &filter, &arrayP), DB_OK);

  int n = 0;
  for (CorNode* eP = arrayP->value.head; eP != NULL; eP = eP->next)
    ++n;
  return n;
}

//
// statsOf - the index of an attribute in a tenant: "built/entries/accesses"; "": the declaration does not cover it
//
static const char* statsOf(const char* attr, const char* tenant)
{
  static char bufV[4][64];
  static int  ix     = 0;
  CorNode*    arrayP = NULL;
  char*       buf    = bufV[ix++ % 4];

  buf[0] = 0;
  db.indexList(&arrayP);
  for (CorNode* dP = arrayP->value.head; dP != NULL; dP = dP->next)
  {
    if (strcmp(corTreeLookup(dP, "attribute")->value.s, attr) != 0)
      continue;

    for (CorNode* tP = corTreeLookup(dP, "tenants")->value.head; tP != NULL; tP = tP->next)
    {
      if (strcmp(corTreeLookup(tP, "tenant")->value.s, tenant) == 0)
        snprintf(buf, sizeof(bufV[0]), "%s/%lld/%lld", corTreeLookup(tP, "built")->value.b ? "built" : "not built",
                 (long long) corTreeLookup(tP, "entries")->value.i, (long long) corTreeLookup(tP, "accesses")->value.i);
    }
  }

  return buf;
}

static void adminApi(void* arg)
{
  (void) arg;
  Tenant*  t1 = tenantGetOrCreate("t1");
  CorNode* declP = NULL;
  char     error[256];

  for (int ix = 0; ix < 20; ix++)
  {
    entityPut(&tenant0, "{'id':'urn:E:%d','type':'Room','urn:x:a':{'type':'Property','value':%d},'urn:x:c':{'type':'Property','value':[%d,'x']}}", ix, ix, ix);
    entityPut(t1,       "{'id':'urn:E:%d','type':'Room','urn:x:a':{'type':'Property','value':%d}}", ix, ix % 2);
  }

  request();
  listIs("urn:x:opt|||dbValueIndexes");
  COR_CHECK_INT(db.indexAdd("urn:x:a", NULL, NULL, &declP, error, sizeof(error)), DB_OK);
  COR_CHECK_STR(corTreeLookup(declP, "attribute")->value.s, "urn:x:a");
  COR_CHECK_STR(corTreeLookup(declP, "declaredBy")->value.s, "api");
  COR_CHECK(corTreeLookup(declP, "tenants") == NULL);
  COR_CHECK_INT(db.indexAdd("urn:x:c", "Room", "t1", &declP, error, sizeof(error)), DB_OK);
  COR_CHECK_STR(corTreeLookup(declP, "type")->value.s, "Room");
  COR_CHECK_STR(corTreeLookup(declP, "tenant")->value.s, "t1");

  // Twice: the option's too
  COR_CHECK_INT(db.indexAdd("urn:x:a", NULL, NULL, &declP, error, sizeof(error)), DB_ALREADY_EXISTS);
  COR_CHECK(strstr(error, "the admin API") != NULL);
  COR_CHECK_INT(db.indexAdd("urn:x:opt", NULL, NULL, &declP, error, sizeof(error)), DB_ALREADY_EXISTS);
  COR_CHECK(strstr(error, "--dbValueIndexes") != NULL);

  // Built at once in every store it covers, and used
  COR_CHECK_STR(statsOf("urn:x:a", tenant0.name), "built/20/0");
  COR_CHECK_STR(statsOf("urn:x:a", "t1"), "built/20/0");
  COR_CHECK_STR(statsOf("urn:x:c", tenant0.name), "");
  COR_CHECK_STR(statsOf("urn:x:c", "t1"), "built/0/0");
  COR_CHECK_INT(found(&tenant0, "urn:x:a==3"), 1);
  COR_CHECK_INT(found(t1, "urn:x:a==1"), 10);
  COR_CHECK_INT(found(&tenant0, "urn:x:c==4"), 1);
  COR_CHECK_STR(statsOf("urn:x:a", tenant0.name), "built/20/1");
  COR_CHECK_STR(statsOf("urn:x:a", "t1"), "built/20/1");

  // What cannot be taken away
  COR_CHECK_INT(db.indexDelete("12345678", error, sizeof(error)), DB_NOT_FOUND);
  COR_CHECK(strstr(error, "12345678") != NULL);
  COR_CHECK_INT(db.indexDelete(idOfAttr("urn:x:opt", NULL), error, sizeof(error)), DB_BAD_INPUT);
}

static void adminNext(void* arg)
{
  (void) arg;
  char error[256];

  listIs("urn:x:opt|||dbValueIndexes urn:x:a|||api urn:x:c|Room|t1|api");
  COR_CHECK_INT(found(&tenant0, "urn:x:a==3"), 1);
  COR_CHECK_STR(statsOf("urn:x:a", tenant0.name), "built/20/1");

  request();
  COR_CHECK_INT(db.indexDelete(idOfAttr("urn:x:a", NULL), error, sizeof(error)), DB_OK);
  listIs("urn:x:opt|||dbValueIndexes urn:x:c|Room|t1|api");
  COR_CHECK_INT(found(&tenant0, "urn:x:a==3"), 1);       // a walk now
  COR_CHECK_INT(db.indexDelete(idOfAttr("urn:x:a", NULL), error, sizeof(error)), DB_NOT_FOUND);
}

static void nothing(void* arg)
{
  (void) arg;
}

static void fillUp(void* arg)
{
  (void) arg;
  CorNode* declP = NULL;
  char     error[256];
  char     attr[20];
  int      n = 0;

  for (int ix = 0; ix < 70; ix++)
  {
    snprintf(attr, sizeof(attr), "urn:y:%d", ix);
    if (db.indexAdd(attr, NULL, NULL, &declP, error, sizeof(error)) != DB_OK)
      break;
    ++n;
  }
  COR_CHECK_INT(n, 64);
  COR_CHECK(strstr(error, "at most") != NULL);
}

COR_TEST(theAdminApi)
{
  dbDirNew();
  corDbIndexesOption = "urn:x:opt";
  COR_CHECK_INT(dbRun(DbCrash, adminApi, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbClose, adminNext, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, listTo, "urn:x:opt|||dbValueIndexes urn:x:c|Room|t1|api"), DbRanOk);

  // Declared by the API, and then by the option too: it is there once
  corDbIndexesOption = "[{\"attribute\":\"urn:x:c\"},{\"attribute\":\"urn:x:opt\"}]";
  COR_CHECK_INT(dbRun(DbCrash, listTo, "urn:x:c|||dbValueIndexes urn:x:opt|||dbValueIndexes urn:x:c|Room|t1|api"), DbRanOk);

  // More of the API's than there is room for beside the option's: the rest is left out, and the log says so
  dirEmpty(dbDir);
  corDbIndexesOption = NULL;
  COR_CHECK_INT(dbRun(DbCrash, fillUp, NULL), DbRanOk);
  corDbIndexesOption = "urn:x:a";
  COR_CHECK_INT(dbRun(DbCrash, nothing, NULL), DbRanOk);
  COR_CHECK(logHas("is left out: 64 declared indexes at most"));
}
