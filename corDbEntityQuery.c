//
// FILE            corDbEntityQuery.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <stdlib.h>                                    // abort
#include <string.h>                                    // strcmp

#include "corAlloc/corAlloc.h"                        // corAlloc
#include "corAlloc/CorAllocStruct.h"                  // CorAlloc.bytesUsed
#include "corTree/CorNode.h"                          // CorNode
#include "corTree/corTreeBuilder.h"                   // corTreeArray, corTreeClone, corTreeFloat, corTreeChildAdd
#include "corTree/corTreeClone.h"                     // corTreeClone
#include "corTree/corTreeLookup.h"                    // corTreeLookup
#include "corLog/corLog.h"                            // COR_E
#include "corRest/CorRestState.h"                       // corRest

#include "db/DbDriver.h"                              // DB_OK, Tenant
#include "shared/dbEntityQuery.h"                     // DbEntityQueryMatcher, dbEntityQueryMatch, dbEntityQueryNeeded, dbEntityQueryOrder
#include "corDB/corDbSysTimes.h"                      // corDbTreeIn, corDbTreeOut
#include "corDB/corDbStore.h"          // corDbEntities, corDbStoreOf
#include "corDB/corDbIndex.h"          // corDbIndexLookup, corDbIndexPrev, corDbEntityId
#if COR_FEATURE_TYPE_INDEX
#include "corDB/corDbTypeIndex.h"                    // corDbTypeIndexOf, corDbTypeIndexHead, corDbTypeIndexRef
#endif
#if COR_FEATURE_DB_INDEXES
#include "corDB/corDbValueIndex.h"                   // corDbValueIndexOf, corDbValueIndexCandidates, corDbValueIndexSeq
#endif
#include "corDB/corDbEntityQuery.h"    // Own interface



// -----------------------------------------------------------------------------
//
// qView - the entity with every time in place (corDbSysTimes.h), for a q on the entity's modifiedAt or an
// attribute's own createdAt / modifiedAt - what the store may leave out. Rare: a copy each.
//
static CorNode* qView(CorNode* eP)
{
  return corDbTreeOut(corRest.kallocP, eP, 0);
}



// -----------------------------------------------------------------------------
//
// candTake - a candidate of the walk: matched, it is kept; true: everything the request can use is in hand
// (dbEntityQueryNeeded)
//
static inline bool candTake(DbEntityQueryMatcher* mP, CorNode* eP, DbEntityQueryCand* cands, int* nCandP, int needed)
{
  double dist = -1;

  if (dbEntityQueryMatch(mP, eP, &dist) == false)
    return false;

  cands[*nCandP].eP   = eP;
  cands[*nCandP].dist = dist;
  *nCandP += 1;

  return (needed != 0) && (*nCandP >= needed);
}



#if COR_FEATURE_TYPE_INDEX
// -----------------------------------------------------------------------------
//
// indexType - the type whose list the query walks (corDbTypeIndex.h), or NULL: the store's list
//
// A type every matching entity has: the one type of a query by one type, or - an AND group, `(A;B)` - the
// member with the shortest list. A query by several types in OR (`A,B`, `A|(B;C)`) walks the store. *countP:
// the list's length (0 for a type no entity has - nothing matches).
//
static const char* indexType(CorDbStore* storeP, DbQueryFilter* filterP, struct CorDbTypeIndex** ixPP, int* countP)
{
  char** typeV = NULL;

  if ((storeP == NULL) || (filterP == NULL))
    return NULL;

  if (filterP->typeExpr != NULL)
  {
    if (filterP->typeExpr->groupCount != 1)
      return NULL;
    typeV = filterP->typeExpr->groupV[0].typeV;
  }
  else if ((filterP->typeV != NULL) && (filterP->typeV[0] != NULL) && (filterP->typeV[1] == NULL))
    typeV = filterP->typeV;

  if ((typeV == NULL) || (typeV[0] == NULL))
    return NULL;

  struct CorDbTypeIndex* ixP = corDbTypeIndexOf(storeP);

  if (ixP == NULL)
    return NULL;

  const char* bestType  = NULL;
  int         bestCount = 0;

  for (int i = 0; typeV[i] != NULL; i++)
  {
    int count = 0;

    corDbTypeIndexHead(ixP, typeV[i], &count);

    if ((bestType == NULL) || (count < bestCount))
    {
      bestType  = typeV[i];
      bestCount = count;
    }
  }

  *ixPP   = ixP;
  *countP = bestCount;
  return bestType;
}
#endif



// -----------------------------------------------------------------------------
//
// entityQueryOver - the query over a list of entities: the store's (storeP, under its read lock - tenantP
// its tenant), or the caller's (storeP NULL - corDbEntityQueryList: no seek, there is no index). The page's
// entities copied as corTreeClone copies them, and for each, what corDbEntityCopyFinish needs and its
// geoDistance (-1: none) - both put in after the lock
//
static int entityQueryOver(CorDbStore* storeP, Tenant* tenantP, CorNode* entities, DbQueryFilter* filterP, CorNode** arrayPP, int64_t** createdAtVP, double** distVP)
{
  CorNode* arrayP  = corTreeArray(corRest.kallocP, NULL);
  int     limit    = (filterP != NULL) ? filterP->limit  : 0;
  bool    unpaged  = (filterP != NULL) ? filterP->unpaged : false;
  int     offset   = (filterP != NULL) ? filterP->offset : 0;

  //
  // needed - how many candidates the request can use, in the store's order (0: all). The store is in creation
  // order, the order of the pages, so a plain page needs the first offset+limit matches and nothing after them:
  // at 100 000 entities a `?type=X&limit=20` that walked the rest cost 1 008 req/s while MongoDB, which stops at
  // the page, held 28 500. An unpaged query (orderBy), a count, a near query or a distance order use them all.
  //
  // Not asked for a page that ends beyond what an int holds: that one is not bounded, as 0 says
  //
  int needed = ((int64_t) offset + limit <= 0x7FFFFFFF) ? dbEntityQueryNeeded(filterP) : 0;

  //
  // Size the candidate array. When the answer is bounded this is the bound, and
  // the walk that used to count the whole store to size it is not needed either
  // - that walk was itself O(store) on every single query.
  //
  int total = 0;

#if COR_FEATURE_TYPE_INDEX
  //
  // A query by type walks its type's list - every entity it can match is in it, in the store's order
  //
  struct CorDbTypeIndex* ixP     = NULL;
  int                    ixCount = 0;
  const char*            ixType  = indexType(storeP, filterP, &ixP, &ixCount);
#endif

#if COR_FEATURE_DB_INDEXES
  //
  // A q that a declared index serves: its candidates, in the store's order (corDbValueIndex.h) - unless the
  // type's list is shorter. vcN -1: not served.
  //
  struct CorDbValueIndex* vxP = ((storeP != NULL) && (filterP != NULL) && (filterP->qExpr != NULL)) ? corDbValueIndexOf(storeP, tenantP) : NULL;
  CorDbValueCand*         vcV = NULL;
  int                     vcN = (vxP != NULL) ? corDbValueIndexCandidates(vxP, filterP, needed, &vcV) : -1;
  int                     vcIx = 0;

#if COR_FEATURE_TYPE_INDEX
  if ((vcN >= 0) && (ixType != NULL) && (ixCount < vcN))
    vcN = -1;
  if (vcN >= 0)
    ixType = NULL;
#endif
#else
  (void) tenantP;
#endif

  if (needed == 0)
  {
#if COR_FEATURE_DB_INDEXES
    if (vcN >= 0)
      total = vcN;
    else
#endif
#if COR_FEATURE_TYPE_INDEX
    if (ixType != NULL)
      total = ixCount;
    else
#endif
    for (CorNode* eP = entities->value.head; eP != NULL; eP = eP->next) total++;
  }
  else if (needed <= 10000)
    total = needed;
#if COR_FEATURE_TYPE_INDEX
  else if (ixType != NULL)                             // a far page: no more of them than the type's list has
    total = (needed < ixCount) ? needed : ixCount;
#endif
  else                                                 // ... or, without a type, than there are entities
  {
    for (CorNode* eP = entities->value.head; (eP != NULL) && (total < needed); eP = eP->next)
      ++total;
  }

  DbEntityQueryCand* cands = (DbEntityQueryCand*) corAlloc(&corRest.kalloc, sizeof(DbEntityQueryCand) * (total > 0 ? total : 1));
  int                nCand = 0;

  //
  // The query's filters, made ready once (the idPattern compiled, a distance order's own near filter)
  //
  DbEntityQueryMatcher matcher;

  dbEntityQueryMatcherInit(&matcher, filterP, qView);

  bool        seek    = false;
  bool        back    = false;
  CorNode*    startP  = entities->value.head;
#if COR_FEATURE_TYPE_INDEX
  CorDbTypeRef* startRefP = (ixType != NULL) ? corDbTypeIndexHead(ixP, ixType, &ixCount) : NULL;
#endif

#ifdef DB_QUERY_FILTER_SEEK
  //
  // A page from a position (DbQueryFilter.seekId): the store's list is in creation order, the order of
  // the pages. The position's entity is found by its id (the index, O(1)) and the walk starts right
  // after it - or, a page before the position, right before it and backwards, one index lookup per
  // step (corDbIndexPrev). An entity that is gone since (deleted, or deleted and created again - its
  // createdAt differs): the walk from the start of the list to where its createdAt is, O(position) as
  // an offset is - entities of one batch share a createdAt, and among those the id decides.
  //
  // In a type's list, the walk starts at the position's ref there: after it, or before it and backwards.
  // A position that is gone, or no longer of the type: the store's list, as above.
  //
  seek = (storeP != NULL) && (filterP != NULL) && (filterP->seekId != NULL);
  back = seek && filterP->seekBefore;

  if (seek)
  {
    CorNode* posP = corDbIndexLookup(storeP, filterP->seekId);

    if ((posP != NULL) && (corDbCreatedAt(posP, 0) == filterP->seekCreatedAt))
    {
      startP = back ? corDbIndexPrev(storeP, posP) : posP->next;
#if COR_FEATURE_DB_INDEXES
      if (vcN >= 0)
      {
        //
        // The candidates after the position's place in the store - or the last before it, backwards. An entity without a
        // value of a declared attribute (it had one when the page before was made) has no place in the index: the walk
        //
        int64_t posSeq = corDbValueIndexSeq(vxP, posP);

        if (posSeq < 0)
          vcN = -1;

        while ((vcIx < vcN) && (vcV[vcIx].seq <= posSeq))
          ++vcIx;

        if (back && (vcN >= 0))
        {
          while ((vcIx > 0) && (vcV[vcIx - 1].seq >= posSeq))
            --vcIx;
          vcIx -= 1;                                 // -1: none before it
        }
      }
#endif
#if COR_FEATURE_TYPE_INDEX
      if (ixType != NULL)
      {
        CorDbTypeRef* posRefP = corDbTypeIndexRef(ixP, posP, ixType);

        if (posRefP != NULL)
          startRefP = back ? posRefP->prev : posRefP->next;
        else
          ixType = NULL;
      }
#endif
    }
    else
    {
      CorNode* lastBeforeP = NULL;

      for (startP = entities->value.head; startP != NULL; startP = startP->next)
      {
        int64_t     c  = corDbCreatedAt(startP, 0);
        const char* id = corDbEntityId(startP);

        if ((c > filterP->seekCreatedAt) || ((c == filterP->seekCreatedAt) && (id != NULL) && (strcmp(id, filterP->seekId) > 0)))
          break;
        lastBeforeP = startP;
      }

      if (back)
        startP = lastBeforeP;
#if COR_FEATURE_TYPE_INDEX
      ixType = NULL;
#endif
#if COR_FEATURE_DB_INDEXES
      vcN = -1;
#endif
    }
  }
#endif

  (void) seek;

#if COR_FEATURE_DB_INDEXES
  if (vcN >= 0)
  {
    for (int ix = vcIx; (ix >= 0) && (ix < vcN); ix += back ? -1 : 1)
    {
      if (candTake(&matcher, vcV[ix].entityP, cands, &nCand, needed) == true)
        break;
    }

#ifdef DEBUG
    //
    // DEBUG builds: the store's walk too - the same candidates, in the same order, or the index is wrong (an
    // entity's values changed at a write site that does not tell it). Every functional test with a declared
    // index checks it.
    //
    int  checkN   = 0;
    bool mismatch = false;

    for (CorNode* eP = startP; eP != NULL; eP = back ? corDbIndexPrev(storeP, eP) : eP->next)
    {
      double dist = -1;

      if (dbEntityQueryMatch(&matcher, eP, &dist) == false)
        continue;

      if ((checkN >= nCand) || (cands[checkN].eP != eP))
      {
        mismatch = true;
        break;
      }

      ++checkN;

      if ((needed != 0) && (checkN >= needed))
        break;
    }

    if ((mismatch == true) || (checkN != nCand))
    {
      COR_E("corDB value index: %d candidates from it, the store's walk differs (at %d)", nCand, checkN);
      abort();
    }
#endif
  }
  else
#endif

#if COR_FEATURE_TYPE_INDEX
  if (ixType != NULL)
  {
    for (CorDbTypeRef* refP = startRefP; refP != NULL; refP = back ? refP->prev : refP->next)
    {
      if (candTake(&matcher, refP->entityP, cands, &nCand, needed) == true)
        break;
    }

#ifdef DEBUG
    //
    // DEBUG builds: the store's walk too - the same candidates, in the same order, or the index is wrong
    // (an entity's types changed at a write site that does not tell it). Every functional test checks it.
    //
    int  checkN   = 0;
    bool mismatch = false;

    for (CorNode* eP = startP; eP != NULL; eP = back ? corDbIndexPrev(storeP, eP) : eP->next)
    {
      double dist = -1;

      if (dbEntityQueryMatch(&matcher, eP, &dist) == false)
        continue;

      if ((checkN >= nCand) || (cands[checkN].eP != eP))
      {
        mismatch = true;
        break;
      }

      ++checkN;

      if ((needed != 0) && (checkN >= needed))
        break;
    }

    if ((mismatch == true) || (checkN != nCand))
    {
      COR_E("corDB type index: type '%s' - %d candidates from its list, the store's walk differs (at %d)", ixType, nCand, checkN);
      abort();
    }
#endif
  }
  else
#endif
  for (CorNode* eP = startP; eP != NULL; eP = back ? corDbIndexPrev(storeP, eP) : eP->next)
  {
    if (candTake(&matcher, eP, cands, &nCand, needed) == true)
      break;
  }

  dbEntityQueryMatcherRelease(&matcher);

  if (filterP != NULL && filterP->count)
    filterP->totalCount = nCand;

  //
  // A near query's matches nearest first (as MongoDB's $geoNear), a distance order's by its distances (§ 7.6.2,
  // those without the GeoProperty last) - before the page, so offset and limit page over that order
  //
  dbEntityQueryOrder(filterP, cands, nCand);

  //
  // Paginate (offset/limit) and render. limit == 0 means count-only, and
  // unpaged means every match - the caller orders and paginates it itself.
  //
  if ((limit > 0) || unpaged)
  {
    int from = unpaged ? 0 : offset;
    int n    = (from < nCand) ? nCand - from : 0;

    if ((unpaged == false) && (n > limit))
      n = limit;

    *createdAtVP = (int64_t*) corAlloc(corRest.kallocP, (n + 1) * sizeof(int64_t));
    *distVP      = (double*)  corAlloc(corRest.kallocP, (n + 1) * sizeof(double));

#ifdef DB_QUERY_FILTER_MAX_BYTES
    //
    // The byte budget (DbQueryFilter.maxBytes): each entity counted as the bytes its copy takes in the
    // request's allocator (CorAlloc.bytesUsed before and after) - the memory the budget is there to bound,
    // counted while the copy is made, with no walk of its own. The page ends before the entity that does not
    // fit, so it stays a prefix of the result set: that entity's copy is left unused in the request's
    // allocator (one entity at most).
    //
    int64_t maxBytes = (filterP != NULL) ? filterP->maxBytes : 0;
    int64_t bytes    = 0;
#endif

    for (int i = from, j = 0; j < n; i++, j++)
    {
#ifdef DB_QUERY_FILTER_IDS_ONLY
      //
      // The ids of the matches and nothing else (DbQueryFilter.idsOnly - an EntityMap): no copy of the
      // entity, under the lock or after it.
      //
      if (filterP->idsOnly)
      {
        CorNode* idP = corTreeLookup(cands[i].eP, "id");

        if ((idP != NULL) && (idP->type == CorString))
        {
          CorNode* stubP = corTreeObject(corRest.kallocP, NULL);
          corTreeChildAdd(stubP, corTreeString(corRest.kallocP, "id", idP->value.s));
          corTreeChildAdd(arrayP, stubP);
        }
        continue;
      }
#endif

#ifdef DB_QUERY_FILTER_MAX_BYTES
      unsigned long long usedBefore = corRest.kallocP->bytesUsed;
#endif
      CorNode* copyP = corDbEntityCopy(corRest.kallocP, cands[i].eP, &(*createdAtVP)[j]);

#ifdef DB_QUERY_FILTER_MAX_BYTES
      if (maxBytes > 0)
      {
        int64_t size = (int64_t) (corRest.kallocP->bytesUsed - usedBefore);

        if (bytes + size > maxBytes)
        {
          filterP->budgetHit = true;
          break;
        }

        bytes += size;
      }
#endif

      corTreeChildAdd(arrayP, copyP);
      (*distVP)[j] = cands[i].dist;
    }
  }

  *arrayPP = arrayP;
  return DB_OK;
}



// -----------------------------------------------------------------------------
//
// entityQuery - the store's entities, under its read lock
//
static int entityQuery(Tenant* tenantP, DbQueryFilter* filterP, CorNode** arrayPP, int64_t** createdAtVP, double** distVP)
{
  COR_DB_READ(tenantP);

  if (corDbLockedStore == NULL)
    return DB_ERR;                                     // no store: no log for it, or no memory

  return entityQueryOver(corDbStoreOf(tenantP), tenantP, corDbEntities(tenantP), filterP, arrayPP, createdAtVP, distVP);
}



// -----------------------------------------------------------------------------
//
// finish - the copies' inherited times and geoDistance, put in after the lock
//
static int finish(int r, DbQueryFilter* filterP, CorNode** arrayPP, int64_t* createdAtV, double* distV)
{
  if ((r != DB_OK) || (createdAtV == NULL))
    return r;

#ifdef DB_QUERY_FILTER_IDS_ONLY
  if ((filterP != NULL) && filterP->idsOnly)          // ids only: nothing to finish
    return r;
#endif

#ifdef DB_QUERY_FILTER_NO_ATTR_TIMES
  bool noAttrTimes = (filterP != NULL) && filterP->noAttrTimes;
#else
  bool noAttrTimes = false;
#endif

  int j = 0;
  for (CorNode* eP = (*arrayPP)->value.head; eP != NULL; eP = eP->next, j++)
  {
    if (noAttrTimes == true)
      corDbEntityCopyFinishNoAttrTimes(corRest.kallocP, eP, createdAtV[j]);
    else
      corDbEntityCopyFinish(corRest.kallocP, eP, createdAtV[j]);

    if (distV[j] >= 0)
      corTreeChildAdd(eP, corTreeFloat(corRest.kallocP, "geoDistance", distV[j]));
  }

  return r;
}



// -----------------------------------------------------------------------------
//
// corDbEntityQueryList - the store's query over the caller's entities, in the store's model (the entities
// at a point in time - corDbTimepoint.c): the same matching, ordering, paging and count
//
int corDbEntityQueryList(CorNode* listP, DbQueryFilter* filterP, CorNode** arrayPP)
{
  int64_t* createdAtV = NULL;
  double*  distV      = NULL;
  int      r          = entityQueryOver(NULL, NULL, listP, filterP, arrayPP, &createdAtV, &distV);

  return finish(r, filterP, arrayPP, createdAtV, distV);
}



// -----------------------------------------------------------------------------
//
// corDbEntityQuery - the copies under the store's lock, their inherited times (and geoDistance, after them)
// put in after it
//
int corDbEntityQuery(Tenant* tenantP, DbQueryFilter* filterP, CorNode** arrayPP)
{
#ifdef DB_QUERY_FILTER_SEEK
  if (filterP != NULL)
    filterP->seekable = true;          // a page from a position (DbQueryFilter.seekId) - see entityQuery
#endif

  int64_t* createdAtV = NULL;
  double*  distV      = NULL;
  int      r          = entityQuery(tenantP, filterP, arrayPP, &createdAtV, &distV);

  return finish(r, filterP, arrayPP, createdAtV, distV);
}
