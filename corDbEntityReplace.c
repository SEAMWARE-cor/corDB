//
// FILE            corDbEntityReplace.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <stdbool.h>                                 // bool
#include <string.h>                                    // strcmp

#include "corLog/corLog.h"                             // COR_E
#include "corTree/CorNode.h"                           // CorNode
#include "corTree/corTreeClone.h"                      // corTreeClone
#include "corTree/corTreeLookup.h"                     // corTreeLookup
#include "corTree/corTreeFree.h"                       // corTreeFree
#include "corTree/corTreeChildReplace.h"               // corTreeChildReplace
#include "corRest/CorRestState.h"                        // corRest

#include "db/DbDriver.h"                               // DB_OK, DB_NOT_FOUND, DB_ERR, Tenant
#include "shared/geoMatch.h"                          // geoEntityValidate
#include "corDB/corDbSysTimes.h"                      // corDbTreeIn, corDbTreeOut, corDbFullView
#include "corDB/corDbIndex.h"        // corDbIndexLookup, corDbIndexReplace
#include "corDB/corDbPersist.h"                      // corDbPersistAppend
#include "corDB/corDbHistory.h"                      // corDbHistoryOn
#include "corDB/corDbHistoryWrite.h"                 // corDbHistoryCreated, ...Replaced, ...Merged, ...Deleted
#include "corDB/corDbStore.h"           // corDbEntities
#include "corDB/corDbEntityReplace.h"   // Own interface



// -----------------------------------------------------------------------------
//
// corDbEntityReplace -
//
int corDbEntityReplace(Tenant* tenantP, const char* entityId, CorNode* newEntityP, CorNode** oldEntityPP)
{
  if (corDbStoreWriteRefused(tenantP) == true)          // the broker is paused: nothing is touched
    return DB_ERR;

  //
  // Only the swap needs the write lock. The clone of the new entity reads nothing but the
  // request, so it is made BEFORE the lock; the old entity, once swapped out and dropped from
  // the index, is reachable by nobody else, so the caller's copy of it and its free come AFTER
  // (see corDbEntityBulkCreate for what doing them under the lock cost).
  //
  CorNode* cloneP = corDbTreeIn(newEntityP, 0);
  CorNode* oldP   = NULL;

  if (cloneP == NULL)
  {
    COR_E("corDB: corTreeClone failed for entity '%s'", entityId);
    return DB_ERR;
  }

  //
  // The record's body encoded now, before the lock (corDbPersist.h, CorDbPre) - only without --dbDir not at all
  //
  COR_DB_PRE(pre);
  int preIx = corDbPersistOn() ? corDbPersistPreAdd(&pre, cloneP) : -1;

  COR_DB_HIST_PRE(hist);                             // its history records too (--troe corDB)
  if (corDbHistoryOn)
    corDbHistoryPrepare(&hist, newEntityP, "replaced", corRest.kallocP);   // the request's: every time in place

  bool valid = geoEntityValidate(newEntityP);        // as a create: geometry a 2dsphere index would refuse is not stored

  {
    COR_DB_WRITE(tenantP);

    if (corDbLockedStore == NULL)
      return DB_ERR;                                     // no store: no log for it, or no memory

    oldP = corDbIndexLookup(corDbLockedStore, entityId);

    if ((oldP != NULL) && (valid == true))
    {
      // Replace in place so the entity keeps its store (creation-order)
      // position — a GET without orderBy stays stable and matches mongoc,
      // which preserves createdAt on Replace.
      //
      // Through the index, which swaps in O(1) and re-points the successor's entry, which
      // named the OLD node as its predecessor - see corDbIndex.c.
      //
      corDbIndexReplace(corDbLockedStore, oldP, cloneP);
      corDbPersistAppendPre(corDbLockedStore->persistP, CorDbLogEntityPut, &pre, preIx, cloneP);
      corDbHistoryReplacedPre(corDbLockedStore, &hist, corDbFullView(cloneP, corRest.kallocP), corDbFullView(oldP, corRest.kallocP), corRest.kallocP);
    }
  }

  if ((oldP == NULL) || (valid == false))
  {
    corTreeFree(cloneP);
    return (oldP == NULL) ? DB_NOT_FOUND : DB_INVALID_GEOMETRY;
  }

  // Hand the caller a request-arena copy of the pre-replace entity (freed at
  // request end, matching mongoc's oldEntityPP), then free the malloc store
  // node — returning the raw malloc node would leak (no caller frees it).
  if (oldEntityPP != NULL)
    *oldEntityPP = corDbTreeOut(corRest.kallocP, oldP, 0);
  corTreeFree(oldP);

  return DB_OK;
}
