//
// FILE            corDbQueryTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The indexes - of the ids, the types, the values of declared attributes - answer as a walk of the whole store does:
// random writes, and after them random queries, each compared with the entities of the store matched one by one here.
//
#include <regex.h>                                       // regcomp
#include <stdarg.h>                                      // va_list
#include <stdbool.h>                                     // bool
#include <stdint.h>                                      // int64_t
#include <stdio.h>                                       // snprintf, printf
#include <stdlib.h>                                      // qsort
#include <string.h>                                      // strcmp, memset

#include "corAlloc/corAlloc.h"                           // corAlloc
#include "corAlloc/corAllocStrdup.h"                     // corAllocStrdup
#include "corNgsild/ldQParse.h"                          // ldQParseStored
#include "corNgsild/LdGeoRel.h"                          // ldGeoRelParse
#include "corNgsild/LdScopeExpr.h"                       // ldScopeExprParseStored
#include "corNgsild/LdTypeExpr.h"                        // LdTypeExpr
#include "corRest/CorRestState.h"                        // corRest
#include "corTree/corTreeChildCount.h"                   // corTreeChildCount
#include "corTree/corTreeBuilder.h"                      // corTreeArray, corTreeChildAdd
#include "corTree/corTreeLookup.h"                       // corTreeLookup
#include "db/DbQueryFilter.h"                            // DbQueryFilter
#include "shared/dbEntityQuery.h"                        // dbEntityQueryMatch

#include "corDB/corDbGlobals.h"                          // corDbIndexesOption
#include "corDB/corDbIndex.h"                            // corDbIndexLookup
#include "corDB/corDbStore.h"                            // corDbStoreOf
#include "corDB/test/mocks.h"                            // mallocMock
#include "corDB/test/testDb.h"                           // dbDirNew, dbInitHere, randomWrite



static const char* idOf(CorNode* entityP)
{
  return corTreeLookup(entityP, "id")->value.s;
}

static char* fmtOf(const char* fmt, ...)
{
  char    buf[400];
  va_list ap;

  va_start(ap, fmt);
  vsnprintf(buf, sizeof(buf), fmt, ap);
  va_end(ap);

  return corAllocStrdup(corRest.kallocP, buf);
}

static char** strings(int n, ...)                        // NULL-terminated
{
  char**  v = (void*) corAlloc(corRest.kallocP, (n + 1) * sizeof(char*));
  va_list ap;

  va_start(ap, n);
  for (int ix = 0; ix < n; ix++)
    v[ix] = va_arg(ap, char*);
  va_end(ap);
  v[n] = NULL;

  return v;
}



// -----------------------------------------------------------------------------
//
// all - every entity of the store, in its order
//
static CorNode* all(Tenant* tP)
{
  DbQueryFilter filter  = { 0 };
  CorNode*      arrayP  = NULL;

  filter.unpaged = true;
  COR_CHECK_INT(db.entityQuery(tP, &filter, &arrayP), DB_OK);

  return arrayP;
}



// -----------------------------------------------------------------------------
//
// qRandom - a q: every operator and every kind of value, on declared attributes and others, in groups
//
static char* termRandom(void)
{
  static const char* attrV[] = { "urn:temp", "urn:temp", "urn:level", "urn:x:0", "urn:x:1", "urn:x:2", "nothing" };
  static const char* opV[]   = { "==", "==", "!=", "<", "<=", ">", ">=" };
  const char*        attr    = attrV[rnd(7)];
  const char*        op      = opV[rnd(7)];
  int                v       = (rnd(2) == 0) ? rnd(6) : rnd(1000);

  switch (rnd(20))
  {
  case 0: case 1: case 2:  return fmtOf("%s%s%d", attr, op, v);
  case 3:                  return fmtOf("%s%s-%d.5", attr, op, v);
  case 4: case 5:          return fmtOf("%s%s\"s%d\"", attr, op, v);
  case 6:                  return fmtOf("%s%s%s", attr, (rnd(2) == 0) ? "==" : "!=", (v % 2) ? "true" : "false");
  case 7:                  return fmtOf("%s==%d..%d", attr, v, v + rnd(300));
  case 8:                  return fmtOf("%s%s%d,\"s%d\",true,\"urn:E:%d\"", attr, (rnd(3) == 0) ? "!=" : "==", v, v, v);
  case 18:                 return fmtOf("%s==\"2026-01-01T00:00:%02dZ\",\"10:00:%02d\",2026-01-01T00:00:%02dZ", attr, v % 60, (v + 1) % 60, (v + 2) % 60);
  case 9:                  return fmtOf("%s%s\"urn:E:%d\"", attr, op, v);
  case 10:                 return fmtOf("%s", attr);
  case 11:                 return fmtOf("!%s", attr);
  case 12:                 return fmtOf("%s~=\"s.*%d\"", attr, v % 10);
  case 13:                 return fmtOf("urn:temp.urn:unit==\"u%d\"", v % 3);
  case 14:                 return fmtOf("urn:temp[b.c]>%d", v);
  case 15:                 return fmtOf("%s%s2026-01-01T00:00:%02dZ", attr, op, v % 60);
  case 16:                 return fmtOf("%s%s\"2026-01-01T00:00:%02dZ\"", (rnd(2) == 0) ? "modifiedAt" : "createdAt", op, v % 60);
  default:                 return fmtOf("%s%s\"10:00:%02d\"", attr, op, v % 60);
  }
}

static char* qRandom(int depth)
{
  switch ((depth == 0) ? 0 : rnd(6))
  {
  case 0: case 1:  return termRandom();
  case 2: case 3:  return fmtOf("%s;%s", termRandom(), termRandom());
  case 4:          return fmtOf("(%s|%s)", qRandom(depth - 1), termRandom());
  default:         return fmtOf("(%s);(%s)", qRandom(depth - 1), qRandom(depth - 1));
  }
}



// -----------------------------------------------------------------------------
//
// filterRandom - what to match on, in *fP; what it is, as text
//
static LdTypeExpr* typeExpr(int groups, char** groupV[])
{
  LdTypeExpr* exprP = (void*) corAlloc(corRest.kallocP, sizeof(LdTypeExpr));

  exprP->groupV     = (void*) corAlloc(corRest.kallocP, groups * sizeof(LdTypeGroup));
  exprP->groupCount = groups;
  exprP->isSimple   = false;

  for (int ix = 0; ix < groups; ix++)
  {
    exprP->groupV[ix].typeV = groupV[ix];
    exprP->groupV[ix].count = 0;
    while (groupV[ix][exprP->groupV[ix].count] != NULL)
      exprP->groupV[ix].count += 1;
  }

  return exprP;
}

static const char* filterRandom(DbQueryFilter* fP)
{
  const char* typeText = "";
  const char* moreText = "";

  memset(fP, 0, sizeof(*fP));

  switch (rnd(9))
  {
  case 0: case 1:  fP->typeV = strings(1, "Room");             typeText = "Room";         break;
  case 2:          fP->typeV = strings(1, "Office");           typeText = "Office";       break;
  case 3:          fP->typeV = strings(1, "Nothing");          typeText = "Nothing";      break;
  case 4:          fP->typeV = strings(2, "Floor", "Office");  typeText = "Floor,Office"; break;
  case 5:          fP->typeExpr = typeExpr(1, (char**[]) { strings(2, "Room", "Office") });                              typeText = "(Room;Office)";       break;
  case 6:          fP->typeExpr = typeExpr(2, (char**[]) { strings(1, "Floor"), strings(2, "Room", "Office") });         typeText = "Floor|(Room;Office)"; break;
  default:         break;
  }

  switch (rnd(12))
  {
  case 0:  fP->idV       = strings(2, fmtOf("urn:E:%u", rnd(randomIds)), fmtOf("urn:E:%u", rnd(randomIds)));  moreText = " ids";     break;
  case 1:  fP->idPattern = fmtOf("%u$", rnd(10));                                                             moreText = " pattern"; break;
  case 2:  fP->scopeExpr = ldScopeExprParseStored((rnd(2) == 0) ? "/a/#" : "/c", corRest.kallocP);            moreText = " scope";   break;
  case 3:
    fP->geoRel      = ldGeoRelParse((rnd(2) == 0) ? "near;maxDistance==3000000" : "near;minDistance==2000000", corRest.kallocP);
    fP->geometry    = "Point";
    fP->coordinates = "[20,20]";
    fP->geoproperty = (rnd(2) == 0) ? "urn:temp" : "urn:x:1";
    moreText        = " near";
    break;
  case 4:
    fP->geoRel      = ldGeoRelParse("within", corRest.kallocP);
    fP->geometry    = "Polygon";
    fP->coordinates = "[[[0,0],[60,0],[60,60],[0,60],[0,0]]]";
    fP->geoproperty = "urn:temp";
    moreText        = " within";
    break;
  case 5:
    fP->distGeoproperty = "urn:temp";
    fP->distFrom        = "[1,2]";
    fP->distDesc        = rnd(2) == 0;
    moreText            = " by distance";
    break;
  }

  char* q = (rnd(4) != 0) ? qRandom(2) : NULL;
  if (q != NULL)
  {
    fP->qExpr = ldQParseStored(corAllocStrdup(corRest.kallocP, q), corRest.kallocP);
    if (!COR_CHECK(fP->qExpr != NULL))
      printf("  q: %s\n", q);
  }

  return fmtOf("type=%s q=%s%s", typeText, (q != NULL) ? q : "", moreText);
}



// -----------------------------------------------------------------------------
//
// queryCheck - a random query, in every form a client can ask for its answer, against the store's entities one by one
//
typedef struct Match
{
  CorNode*  entityP;
  double    dist;
} Match;

static bool descending;

static int byDistance(const void* aP, const void* bP)
{
  double a = ((const Match*) aP)->dist;
  double b = ((const Match*) bP)->dist;

  if ((a < 0) || (b < 0))                                // no distance: last
    return (a < 0) - (b < 0);
  return ((a > b) - (a < b)) * (descending ? -1 : 1);
}

static bool distanceIs(CorNode* entityP, double dist)
{
  CorNode* distP = corTreeLookup(entityP, "geoDistance");

  return (dist < 0) ? (distP == NULL) : ((distP != NULL) && (distP->value.f == dist));
}

static bool answerIs(DbQueryFilter* fP, CorNode* arrayP, Match* matchV, int from, int step, int n, bool byDist)
{
  CorNode* eP = arrayP->value.head;

  for (int ix = 0; ix < n; ix++, eP = eP->next)
  {
    Match* mP = &matchV[from + ix * step];

    if (eP == NULL)
      return fP->budgetHit;                              // cut at the budget
    if ((byDist == false) && (strcmp(idOf(eP), idOf(mP->entityP)) != 0))
      return false;
    if (fP->idsOnly)
    {
      if (eP->value.head->next != NULL)
        return false;
    }
    else if (distanceIs(eP, mP->dist) == false)
      return false;
  }

  return (eP == NULL) && (fP->budgetHit == false);
}

static bool queryCheck(Tenant* tP)
{
  DbQueryFilter        filter;
  DbEntityQueryMatcher matcher;
  CorNode*             arrayP = NULL;
  CorNode*             allP   = all(tP);
  const char*          what   = filterRandom(&filter);
  bool                 near   = (filter.geoRel != NULL) && (filter.geoRel->rel == LdGeoNear);
  bool                 byDist = near || (filter.distGeoproperty != NULL);
  int                  allN   = 0;
  int                  matchN = 0;

  for (CorNode* eP = allP->value.head; eP != NULL; eP = eP->next)
    ++allN;

  Match* matchV = (void*) corAlloc(corRest.kallocP, (allN + 1) * sizeof(Match));
  int*   placeV = (void*) corAlloc(corRest.kallocP, (allN + 1) * sizeof(int));     // of each match, among all
  int    place  = 0;

  dbEntityQueryMatcherInit(&matcher, &filter, NULL);
  for (CorNode* eP = allP->value.head; eP != NULL; eP = eP->next, place++)
  {
    matchV[matchN].entityP = eP;
    placeV[matchN]         = place;
    if (dbEntityQueryMatch(&matcher, eP, &matchV[matchN].dist) == true)
      ++matchN;
  }
  dbEntityQueryMatcherRelease(&matcher);

  if (byDist)
  {
    descending = (filter.distGeoproperty != NULL) && filter.distDesc;
    qsort(matchV, matchN, sizeof(Match), byDistance);
  }

  int from = 0;
  int step = 1;
  int n;

  filter.idsOnly = (byDist == false) && (rnd(6) == 0);
  switch (rnd(byDist ? 4 : 8))
  {
  case 0:                                                // everything
    filter.unpaged = true;
    filter.count   = rnd(2) == 0;
    n              = matchN;
    what           = fmtOf("%s, unpaged", what);
    break;

  case 1:                                                // the count alone
    filter.count = true;
    n            = 0;
    what         = fmtOf("%s, count", what);
    break;

  case 2: case 3: case 4:                                // a page
    filter.limit    = 1 + rnd(5);
    filter.offset   = rnd(8);
    filter.count    = rnd(2) == 0;
    filter.maxBytes = (rnd(4) == 0) ? 1 + rnd(4000) : 0;
    from            = filter.offset;
    n               = (matchN - from < filter.limit) ? matchN - from : filter.limit;
    what            = fmtOf("%s, offset %d, limit %d, bytes %lld", what, filter.offset, filter.limit, (long long) filter.maxBytes);
    break;

  default:                                               // a page after, or before, an entity of the store - there or gone
  {
    int      at     = (allN > 0) ? rnd(allN) : 0;
    CorNode* posP   = allP->value.head;
    bool     gone   = (rnd(4) == 0) || (posP == NULL);
    int      middle = 0;

    for (int ix = 0; ix < at; ix++)
      posP = posP->next;

    filter.limit         = 1 + rnd(5);
    filter.seekBefore    = rnd(2) == 0;
    filter.seekId        = gone ? fmtOf("urn:E:%u.5", rnd(randomIds)) : (char*) idOf(posP);
    filter.seekCreatedAt = (posP != NULL) ? corTreeLookup(posP, "createdAt")->value.i : 5;

    if (gone)                                            // 'at': the first entity after it
    {
      at = 0;
      for (CorNode* eP = allP->value.head; eP != NULL; eP = eP->next, at++)
      {
        int64_t c = corTreeLookup(eP, "createdAt")->value.i;
        if ((c > filter.seekCreatedAt) || ((c == filter.seekCreatedAt) && (strcmp(idOf(eP), filter.seekId) > 0)))
          break;
      }
    }

    while ((middle < matchN) && (placeV[middle] < at))
      ++middle;                                          // the first match at 'at', or after

    if (filter.seekBefore)
    {
      from = middle - 1;
      step = -1;
      n    = middle;
    }
    else
    {
      from = middle + ((gone == false) && (middle < matchN) && (placeV[middle] == at));
      n    = matchN - from;
    }
    n    = (n < filter.limit) ? n : filter.limit;
    what = fmtOf("%s, %s %s%s, limit %d", what, filter.seekBefore ? "before" : "after", filter.seekId, gone ? " (gone)" : "", filter.limit);
    break;
  }
  }

  if (n < 0)
    n = 0;

  bool ok = COR_CHECK_INT(db.entityQuery(tP, &filter, &arrayP), DB_OK) && COR_CHECK(answerIs(&filter, arrayP, matchV, from, step, n, byDist));

  if (filter.count && ok)
    ok = COR_CHECK_INT(filter.totalCount, matchN);

  if (ok == false)
  {
    printf("  %s: %d of %d match\n  is:       ", what, matchN, allN);
    for (CorNode* eP = (arrayP != NULL) ? arrayP->value.head : NULL; eP != NULL; eP = eP->next)
      printf(" %s", idOf(eP));
    printf("\n  should be:");
    for (int ix = 0; ix < n; ix++)
      printf(" %s", idOf(matchV[from + ix * step].entityP));
    printf("\n");
  }

  return ok;
}



// -----------------------------------------------------------------------------
//
// orderCheck - after a write: who was there and is, is where it was - and who is new, comes after them; every one is found by
//              its id, and nobody else
//
static char  beforeV[2000][16];
static int   beforeN = 0;

static bool orderCheck(Tenant* tP)
{
  CorNode*    arrayP = all(tP);
  CorDbStore* storeP = corDbStoreOf(tP);
  int         b      = 0;
  int         n      = 0;
  bool        ok     = true;

  for (CorNode* eP = arrayP->value.head; eP != NULL; eP = eP->next, n++)
  {
    int ix = b;

    while ((ix < beforeN) && (strcmp(beforeV[ix], idOf(eP)) != 0))
      ++ix;
    if (ix < beforeN)
      b = ix + 1;
    else
    {
      for (ix = 0; ix < b; ix++)
        ok = ok && (strcmp(beforeV[ix], idOf(eP)) != 0);  // it was before one that comes before it now
      b = beforeN;
    }

    CorNode* foundP = corDbIndexLookup(storeP, idOf(eP));
    ok = ok && (foundP != NULL) && (strcmp(idOf(foundP), idOf(eP)) == 0);
  }
  COR_CHECK(ok);

  beforeN = 0;
  for (CorNode* eP = arrayP->value.head; eP != NULL; eP = eP->next)
    snprintf(beforeV[beforeN++], sizeof(beforeV[0]), "%s", idOf(eP));

  int found = 0;
  for (int id = 0; id < randomIds + 4; id++)
    found += corDbIndexLookup(storeP, fmtOf("urn:E:%d", id)) != NULL;
  return COR_CHECK_INT(found, n) && ok;
}



//
// timesOut - an entity without the createdAt and modifiedAt of its attributes, and of what is in them
//
static void timesOut(CorNode* nodeP, int level)
{
  CorNode* nextP;

  if ((nodeP->type != CorObject) && (nodeP->type != CorArray))
    return;

  for (CorNode* mP = nodeP->value.head; mP != NULL; mP = nextP)
  {
    nextP = mP->next;
    if ((level > 0) && (mP->name != NULL) && ((strcmp(mP->name, "createdAt") == 0) || (strcmp(mP->name, "modifiedAt") == 0)))
      corTreeChildRemove(nodeP, mP);
    else
      timesOut(mP, level + 1);
  }
}

COR_TEST(withoutTheTimesOfAttributes)
{
  dbDirNew();
  if (!COR_CHECK(dbInitHere()))
    return;

  rndSeed(11);
  for (int ix = 0; ix < 600; ix++)
  {
    DbQueryFilter filter = { 0 };
    CorNode*      isP    = NULL;
    CorNode*      beP    = NULL;

    randomWrite(&tenant0);
    filter.unpaged     = true;
    COR_CHECK_INT(db.entityQuery(&tenant0, &filter, &beP), DB_OK);
    filter.noAttrTimes = true;
    COR_CHECK_INT(db.entityQuery(&tenant0, &filter, &isP), DB_OK);
    for (CorNode* eP = beP->value.head; eP != NULL; eP = eP->next)
      timesOut(eP, 0);
    for (CorNode* eP = isP->value.head; eP != NULL; eP = eP->next)
      timesOut(eP, 0);                                   // an attribute written after its entity may have its own
    if (!COR_CHECK_STR(text(membersSorted(isP, 6)), text(membersSorted(beP, 6))))
      return;
  }
}

COR_TEST(asAWalkOfTheStore)
{
  const char* declaredV[] = { "", "urn:temp", "urn:temp urn:level", "urn:level urn:x:1 urn:temp:Room" };

  dbDirNew();
  if (!COR_CHECK(dbInitHere()))
    return;

  for (int seed = 1; seed <= 16; seed++)
  {
    Tenant* tP = tenantGetOrCreate(fmtOf("t%d", seed));
    CorNode* declP;
    char     error[256];
    char     list[60];
    char*    saveP = NULL;
    char     idV[4][12];
    int      idN   = 0;

    rndSeed(seed);
    beforeN   = 0;
    randomIds = (seed % 4 == 0) ? 200 : 10;

    snprintf(list, sizeof(list), "%s", declaredV[(seed / 2) % 4]);
    for (char* attr = strtok_r(list, " ", &saveP); attr != NULL; attr = strtok_r(NULL, " ", &saveP))
    {
      char* type = strstr(attr, ":Room");
      if (type != NULL)
        *type++ = 0;
      request();
      if (!COR_CHECK_INT(db.indexAdd(attr, type, (seed % 3 == 0) ? tP->name : NULL, &declP, error, sizeof(error)), DB_OK))
        return;
      snprintf(idV[idN++], sizeof(idV[0]), "%s", idOf(declP));
    }

    for (int ix = 0; ix < 400 / testStep() + 20; ix++)
    {
      randomWrite(tP);
      if (orderCheck(tP) == false)
        return;
      for (int qx = 0; qx < 5; qx++)
      {
        if (queryCheck(tP) == false)
        {
          printf("  seed %d, step %d, declared: %s\n", seed, ix, declaredV[(seed / 2) % 4]);
          return;
        }
      }
    }

    while (idN > 0)
    {
      request();
      COR_CHECK_INT(db.indexDelete(idV[--idN], error, sizeof(error)), DB_OK);
    }
    COR_CHECK(queryCheck(tP));
  }
}



#if defined(__linux__)    // mocks
#if defined(__linux__)
// -----------------------------------------------------------------------------
//
// No memory for an index: a write is done all the same, and the next query has the right answer - or a query says that it has
// none
//
static __thread int refuseIn = 0;                        // the so-manyeth allocation from here is refused; 0: none

static bool refusedNow(void)
{
  return (refuseIn > 0) && (--refuseIn == 0);
}

static void* mallocRefused(size_t size)            { return refusedNow() ? NULL : __real_malloc(size);     }
static void* callocRefused(size_t n, size_t size)  { return refusedNow() ? NULL : __real_calloc(n, size);  }
static void* reallocRefused(void* p, size_t size)  { return refusedNow() ? NULL : __real_realloc(p, size); }

static char* valueRandom(void)
{
  return (rnd(3) == 0) ? fmtOf("[%u,%u,'s%u',true]", rnd(6), rnd(1000), rnd(6)) : ((rnd(2) == 0) ? fmtOf("%u", rnd(6)) : fmtOf("'s%u'", rnd(6)));
}

static CorNode* entityFor(int id)
{
  static const char* typeV[] = { "'Room'", "'Office'", "['Room','Office']", "'T%u'" };
  char*              type    = fmtOf(typeV[rnd(4)], rnd(200));

  return entity("{'id':'urn:E:%d','type':%s,'%s':{'type':'Property','value':%s}}", id, type, (rnd(3) == 0) ? "urn:level" : "urn:temp", valueRandom());
}

static void writeWithNoMemory(Tenant* tP)
{
  int           id     = rnd(randomIds);
  LdMergeReport report = { NULL };
  CorNode*      oldP   = NULL;
  int           resultV[8];

  request();
  CorNode* eP  = entityFor(id);
  CorNode* fP  = entity("{'%s':{'type':'Property','value':%s}}", (rnd(3) == 0) ? "urn:level" : "urn:temp", valueRandom());
  CorNode* bP  = corTreeArray(corRest.kallocP, NULL);
  char*    idP = fmtOf("urn:E:%d", id);
  int      op  = rnd(6);
  for (int ix = 0; ix < 6; ix++)
    corTreeChildAdd(bP, entityFor((id + ix) % randomIds));
  corAlloc(corRest.kallocP, 60000);

  refuseIn = 1 + rnd(30);
  switch (op)
  {
  case 0:  db.entityCreate(tP, idP, eP);                                                 break;
  case 1:  db.entityReplace(tP, idP, eP, &oldP);                                         break;
  case 2:  db.entityAttrsSet(tP, idP, fP, true, corRest.requestStartTime, &report);      break;
  case 3:  db.entityDelete(tP, idP);                                                     break;
  case 4:  db.entityBulkUpdate(tP, bP, resultV);                                         break;
  default: db.entityBulkCreate(tP, bP, resultV);                                         break;
  }
  refuseIn = 0;
}

static bool queryWithNoMemory(Tenant* tP)
{
  DbQueryFilter filter;
  CorNode*      arrayP = NULL;

  request();
  filterRandom(&filter);
  filter.unpaged = true;
  filter.count   = true;

  refuseIn = 1 + rnd(12);
  int r = db.entityQuery(tP, &filter, &arrayP);
  refuseIn = 0;
  if (r != DB_OK)
    return true;

  int      n     = filter.totalCount;
  CorNode* againP = NULL;

  filter.budgetHit = false;
  return COR_CHECK_INT(db.entityQuery(tP, &filter, &againP), DB_OK) && COR_CHECK_INT(filter.totalCount, n) && COR_CHECK_STR(text(arrayP), text(againP));
}

COR_TEST(noMemoryForAnIndex)
{
  unsetenv("COR_TREE_HEAP");                             // ldEntityAttrsSet (corNgsild) takes a node for granted
  dbDirNew();
  if (!COR_CHECK(dbInitHere()))
    return;

  mallocMock  = mallocRefused;
  callocMock  = callocRefused;
  reallocMock = reallocRefused;

  for (int seed = 1; seed <= 4; seed++)
  {
    Tenant*  tP = tenantGetOrCreate(fmtOf("t%d", seed));
    CorNode* declP;
    char     error[256];
    char     id[2][20];

    rndSeed(seed);
    beforeN   = 0;
    randomIds = 40;
    request();
    COR_CHECK_INT(db.indexAdd("urn:temp", NULL, tP->name, &declP, error, sizeof(error)), DB_OK);
    snprintf(id[0], sizeof(id[0]), "%s", idOf(declP));
    COR_CHECK_INT(db.indexAdd("urn:level", "Room", tP->name, &declP, error, sizeof(error)), DB_OK);
    snprintf(id[1], sizeof(id[1]), "%s", idOf(declP));

    for (int ix = 0; ix < 3000 / testStep(); ix++)
    {
      writeWithNoMemory(tP);
      if ((orderCheck(tP) == false) || (queryWithNoMemory(tP) == false) || (queryCheck(tP) == false) || (queryCheck(tP) == false))
      {
        printf("  seed %d, step %d\n", seed, ix);
        return;
      }
    }
    for (int ix = 0; ix < 2; ix++)
      COR_CHECK_INT(db.indexDelete(id[ix], error, sizeof(error)), DB_OK);
  }
}
#endif  // __linux__



// -----------------------------------------------------------------------------
//
// aFarPage - a page far after the last entity: empty, and no memory for what is not there
//
static size_t largest = 0;

static void* mallocSeen(size_t size)
{
  if (size > largest)
    largest = size;
  return (size > 100 * 1024 * 1024) ? NULL : __real_malloc(size);
}

static void* callocSeen(size_t n, size_t size)
{
  if (n * size > largest)
    largest = n * size;
  return (n * size > 100 * 1024 * 1024) ? NULL : __real_calloc(n, size);
}

static void farPage(void* arg)
{
  static const int offsetV[] = { 0, 2, 3, 1000, 10000, 100000000, 2000000000, 2147483647 };

  (void) arg;
  for (int ix = 0; ix < 3; ix++)
    COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:E:%d','type':'T'}", ix), DB_OK);

  mallocMock = mallocSeen;
  callocMock = callocSeen;
  for (int typed = 0; typed < 3; typed++)              // 0: any type, 1: the type they have, 2: a type that none has
  {
    for (int ix = 0; ix < (int) (sizeof(offsetV) / sizeof(offsetV[0])); ix++)
    {
      for (int limit = 1; limit < 3; limit++)
      {
        DbQueryFilter filter = { 0 };
        CorNode*      arrayP = NULL;
        int           left   = ((typed < 2) && (offsetV[ix] < 3)) ? 3 - offsetV[ix] : 0;

        request();
        largest       = 0;
        filter.offset = offsetV[ix];
        filter.limit  = (limit == 1) ? 1 : 2147483647;
        if (typed > 0)
          filter.typeV = strings(1, (typed == 1) ? "T" : "None");
        COR_CHECK_INT(db.entityQuery(&tenant0, &filter, &arrayP), DB_OK);
        COR_CHECK_INT(corTreeChildCount(arrayP), (left < filter.limit) ? left : filter.limit);
        COR_CHECK(largest < 1024 * 1024);
      }
    }
  }
  mallocMock = __real_malloc;
  callocMock = __real_calloc;
}
#endif  // mocks


#if defined(__linux__)
COR_TEST(aFarPage)
{
  dbDirNew();
  COR_CHECK_INT(dbRun(DbClose, farPage, NULL), DbRanOk);
}
#endif  // __linux__

