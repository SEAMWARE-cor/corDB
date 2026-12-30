//
// FILE            corDbGrowthTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The indexes while the store grows: a bigger table takes over from a full one and the entries move into it, a few with each
// write - what is there is found all the time, and what is not is not.
//
#include <stdio.h>                                       // snprintf, printf
#include <string.h>                                      // strcmp, memset

#include "corNgsild/ldQParse.h"                          // ldQParseStored
#include "corAlloc/corAllocStrdup.h"                     // corAllocStrdup
#include "corRest/CorRestState.h"                        // corRest
#include "corTree/corTreeLookup.h"                       // corTreeLookup
#include "db/DbQueryFilter.h"                            // DbQueryFilter

#include "corDB/corDbGlobals.h"                          // corDbIndexesOption
#include "corDB/test/testDb.h"                           // dbDirNew, dbInitHere



enum { Ids = 21000 };

static int    valueV[Ids];                               // of each id - 0: not there
static int    placeV[Ids];                               // when it was created
static char   idBuf[2][24];

static char* idOf(int ix)
{
  static int bx = 0;

  bx = 1 - bx;
  snprintf(idBuf[bx], sizeof(idBuf[0]), "urn:E:%d", ix);
  return idBuf[bx];
}

//
// foundAre - a query: the ids that the model says, in the order of their creation
//
static bool foundAre(const char* type, const char* q, int from, int to, int n)
{
  DbQueryFilter filter = { 0 };
  CorNode*      arrayP = NULL;
  char*         typeV[] = { (char*) type, NULL };
  int           place  = -1;
  int           got    = 0;

  request();
  filter.typeV   = (type != NULL) ? typeV : NULL;
  filter.unpaged = true;
  filter.count   = true;
  filter.idsOnly = true;
  if (q != NULL)
    filter.qExpr = ldQParseStored(corAllocStrdup(corRest.kallocP, q), corRest.kallocP);

  if (!COR_CHECK_INT(db.entityQuery(&tenant0, &filter, &arrayP), DB_OK) || !COR_CHECK_INT(filter.totalCount, n))
    return false;

  for (CorNode* eP = arrayP->value.head; eP != NULL; eP = eP->next, ++got)
  {
    int ix = 0;

    sscanf(corTreeLookup(eP, "id")->value.s, "urn:E:%d", &ix);
    if ((valueV[ix] < from) || (valueV[ix] > to) || (placeV[ix] <= place))
    {
      printf("  %s, value %d, created %d after %d\n", idOf(ix), valueV[ix], placeV[ix], place);
      return COR_CHECK(false);
    }
    place = placeV[ix];
  }

  return COR_CHECK_INT(got, n);
}

COR_TEST(manyEntities)
{
  CorNode* declP;
  char     error[256];
  int      ids   = 0;
  int      there = 0;
  int      perValueV[8] = { 0 };

  dbDirNew();
  if (!COR_CHECK(dbInitHere()))
    return;

  rndSeed(3);
  request();
  COR_CHECK_INT(db.indexAdd("urn:t", NULL, NULL, &declP, error, sizeof(error)), DB_OK);
  entityPut(&tenant0, "{'id':'urn:first','type':'Other'}");
  foundAre("Room", "urn:t==1", 0, 0, 0);                  // the indexes are there from the start

  for (int step = 0; ids < ((testStep() == 1) ? Ids : 9500); step++)
  {
    int           ix    = ids;
    int           value = 1 + rnd(7);
    LdMergeReport report = { NULL };

    request();
    if ((rnd(10) < 7) || (ids < 10))
    {
      if (!COR_CHECK_INT(db.entityCreate(&tenant0, idOf(ix), entity("{'id':'%s','type':'Room','urn:t':{'type':'Property','value':%d}}", idOf(ix), value)), DB_OK))
        return;
      ++ids;
      ++there;
      placeV[ix]         = step;
      valueV[ix]         = value;
      perValueV[value]  += 1;
    }
    else
    {
      ix = (rnd(2) == 0) ? rnd(ids) : ids - 1 - rnd(10);

      int       old  = valueV[ix];
      int       what = rnd(3);
      int       r;
      CorNode*  oldP = NULL;

      if (what == 0)
        r = db.entityDelete(&tenant0, idOf(ix));
      else if (what == 1)
        r = db.entityReplace(&tenant0, idOf(ix), entity("{'id':'%s','type':'Room','urn:t':{'type':'Property','value':%d}}", idOf(ix), value), &oldP);
      else
        r = db.entityAttrsSet(&tenant0, idOf(ix), entity("{'urn:t':{'type':'Property','value':%d}}", value), true, corRest.requestStartTime, &report);

      if (!COR_CHECK_INT(r, (old != 0) ? DB_OK : DB_NOT_FOUND))
        return;
      if (old != 0)
      {
        valueV[ix]      = (what == 0) ? 0 : value;
        perValueV[old] -= 1;
        if (what == 0)
          --there;
        else
          perValueV[value] += 1;
      }
    }

    for (int look = 0; look < 2; look++)
    {
      CorNode* entityP = NULL;
      int      at      = rnd(ids);

      if (!COR_CHECK_INT(db.entityRetrieve(&tenant0, idOf(at), &entityP), (valueV[at] != 0) ? DB_OK : DB_NOT_FOUND))
        return;
      if ((entityP != NULL) && !COR_CHECK_STR(corTreeLookup(entityP, "id")->value.s, idOf(at)))
        return;
    }

    if ((step % 1000) == 0)
    {
      int  v = 1 + rnd(7);
      char q[20];

      snprintf(q, sizeof(q), "urn:t==%d", v);
      if (!foundAre("Room", NULL, 1, 7, there) || !foundAre("Room", q, v, v, perValueV[v]) || !foundAre(NULL, q, v, v, perValueV[v]))
        return;
    }
  }

  // Built from a store that has them all
  request();
  COR_CHECK_INT(db.indexAdd("urn:t", "Room", NULL, &declP, error, sizeof(error)), DB_OK);
  foundAre("Room", "urn:t==5", 5, 5, perValueV[5]);
}



// -----------------------------------------------------------------------------
//
// A start with many: the tables are made as big as they need to be
//
static void allPut(void* arg)
{
  for (int ix = 0; ix < 9000; ix++)
    entityPut(&tenant0, "{'id':'%s','type':'Room','urn:t':{'type':'Property','value':3}}", idOf(ix));
  for (int ix = 0; ix < 1500; ix++)
  {
    request();
    db.docCreate(&tenant0, "goals", idOf(ix), json("{'id':'%s','n':%d}", idOf(ix), ix));
  }
}

static void allThere(void* arg)
{
  for (int ix = 0; ix < 9000; ix++)
  {
    CorNode* entityP = NULL;
    CorNode* docP    = NULL;

    request();
    valueV[ix] = 3;
    placeV[ix] = ix;
    COR_CHECK_INT(db.entityRetrieve(&tenant0, idOf(ix), &entityP), DB_OK);
    COR_CHECK_INT(db.docRetrieve(&tenant0, "goals", idOf(ix), &docP), (ix < 1500) ? DB_OK : DB_NOT_FOUND);
  }
  foundAre("Room", "urn:t==3", 3, 3, 9000);
}

COR_TEST(aStartWithMany)
{
  dbDirNew();
  corDbIndexesOption = "urn:t";
  COR_CHECK_INT(dbRun(DbCrash, allPut, NULL), DbRanOk);
  COR_CHECK_INT(dbRun(DbCrash, allThere, NULL), DbRanOk);
}



// -----------------------------------------------------------------------------
//
// The documents of a collection
//
static bool docsAre(int there)
{
  CorNode* arrayP = NULL;
  int      place  = -1;
  int      got    = 0;

  request();
  if (!COR_CHECK_INT(db.docQuery(&tenant0, "goals", &arrayP), DB_OK))
    return false;

  for (CorNode* dP = arrayP->value.head; dP != NULL; dP = dP->next, ++got)
  {
    int ix = 0;

    sscanf(corTreeLookup(dP, "id")->value.s, "urn:E:%d", &ix);
    if (!COR_CHECK_INT(corTreeLookup(dP, "n")->value.i, valueV[ix]) || !COR_CHECK(placeV[ix] > place))
      return false;
    place = placeV[ix];
  }

  return COR_CHECK_INT(got, there);
}

COR_TEST(manyDocuments)
{
  int ids   = 0;
  int there = 0;

  dbDirNew();
  if (!COR_CHECK(dbInitHere()))
    return;

  rndSeed(4);
  memset(valueV, 0, sizeof(valueV));

  for (int step = 1; ids < 12000; step++)
  {
    CorNode* docP = NULL;
    int      at   = ids;

    request();
    if ((rnd(10) < 7) || (ids < 10))
    {
      if (!COR_CHECK_INT(db.docCreate(&tenant0, "goals", idOf(at), json("{'id':'%s','n':%d}", idOf(at), step)), DB_OK))
        return;
      ++ids;
      ++there;
      placeV[at] = step;
      valueV[at] = step;
    }
    else
    {
      bool delete = rnd(2) == 0;

      at = (rnd(2) == 0) ? rnd(ids) : ids - 1 - rnd(10);

      int r = delete ? db.docDelete(&tenant0, "goals", idOf(at)) : db.docReplace(&tenant0, "goals", idOf(at), json("{'id':'%s','n':%d}", idOf(at), step));

      if (!COR_CHECK_INT(r, (valueV[at] != 0) ? DB_OK : DB_NOT_FOUND))
        return;
      if (valueV[at] != 0)
      {
        there     -= delete;
        valueV[at] = delete ? 0 : step;
      }
    }

    at = rnd(ids);
    if (!COR_CHECK_INT(db.docRetrieve(&tenant0, "goals", idOf(at), &docP), (valueV[at] != 0) ? DB_OK : DB_NOT_FOUND))
      return;
    if ((docP != NULL) && !COR_CHECK_INT(corTreeLookup(docP, "n")->value.i, valueV[at]))
      return;
    if (((step % 500) == 0) && (docsAre(there) == false))
      return;
  }
}



// -----------------------------------------------------------------------------
//
// Entities that gain a value of a declared attribute, each just before the one that did last: the numbers of the places
// between two entities come to an end, and all are numbered again
//
COR_TEST(aPlaceBetweenTwo)
{
  CorNode* declP;
  char     error[256];

  dbDirNew();
  if (!COR_CHECK(dbInitHere()))
    return;

  request();
  COR_CHECK_INT(db.indexAdd("urn:t", NULL, NULL, &declP, error, sizeof(error)), DB_OK);

  for (int ix = 0; ix < 60; ix++)
  {
    placeV[ix] = ix;
    valueV[ix] = ((ix == 0) || (ix == 59)) ? 2 : 0;
    entityPut(&tenant0, "{'id':'%s','type':'Room','%s':{'type':'Property','value':2}}", idOf(ix), (valueV[ix] != 0) ? "urn:t" : "other");
  }
  if (!foundAre("Room", "urn:t==2", 2, 2, 2))
    return;

  for (int n = 1; n < 59; n++)
  {
    LdMergeReport report = { NULL };
    int           ix     = (n < 29) ? 59 - n : n - 28;   // from the end backwards, and from the start on

    request();
    COR_CHECK_INT(db.entityAttrsSet(&tenant0, idOf(ix), entity("{'urn:t':[{'type':'Property','value':2},{'type':'Property','datasetId':'urn:d','value':3}]}"), true, corRest.requestStartTime, &report), DB_OK);
    valueV[ix] = 2;
    if (!foundAre("Room", "urn:t==2", 2, 2, n + 2) || !foundAre("Room", "urn:t>=2", 2, 2, n + 2) || !foundAre("Room", "urn:t==3", 2, 2, n))
      return;
  }
}
