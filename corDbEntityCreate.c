//
// FILE            corDbEntityCreate.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <stdbool.h>                                 // bool
#include <string.h>                                   // strcmp

#include "corLog/corLog.h"                            // COR_E
#include "corTree/CorNode.h"                          // CorNode
#include "corTree/corTreeClone.h"                     // corTreeClone
#include "corTree/corTreeFree.h"                      // corTreeFree
#include "corTree/corTreeBuilder.h"                   // corTreeChildAdd
#include "corTree/corTreeLookup.h"                    // corTreeLookup

#include "db/DbDriver.h"                              // DB_OK, DB_ALREADY_EXISTS, DB_ERR, DB_INVALID_GEOMETRY, Tenant
#include "corDB/corDbGeoMatch.h"                      // corDbGeoValid
#include "corDB/corDbSysTimes.h"                      // corDbTreeIn, corDbTreeOut, corDbFullView
#include "corDB/corDbIndex.h"        // corDbIndexLink, corDbIndexLookup
#include "corDB/corDbPersist.h"                      // corDbPersistAppend
#include "corDB/corDbHistory.h"                      // corDbHistoryOn
#include "corDB/corDbHistoryWrite.h"                 // corDbHistoryCreated, ...Replaced, ...Merged, ...Deleted
#include "corRest/CorRestState.h"                    // corRest (kallocP - the history's scratch)
#include "corDB/corDbStore.h"          // corDbEntities
#include "corDB/corDbEntityCreate.h"   // Own interface



// -----------------------------------------------------------------------------
//
// corDbEntityCreate -
//
int corDbEntityCreate(Tenant* tenantP, const char* entityId, CorNode* entityP)
{
  if (corDbStoreWriteRefused(tenantP) == true)          // the broker is paused: nothing is touched
    return DB_ERR;

  //
  // The deep clone reads nothing but the request's entity, so it is done BEFORE the write lock -
  // under it, it was most of the time the lock was held, and every other writer of the tenant
  // waited it out (see corDbEntityBulkCreate). Not needed after all (the id exists, the geometry
  // is refused): freed, outside the lock.
  //
  // The geometry check stays under the lock: the GEOS context (shared/geoMatch.c) is ONE for the
  // process, and GEOS wants one per thread for concurrent use.
  //
  CorNode* cloneP = corDbTreeIn(entityP, 0);       // malloc, not a buffer allocator: store lifetime
  int      rc     = DB_OK;

  //
  // The record's body encoded now, before the lock (corDbPersist.h, CorDbPre) - only without --dbDir not at all
  //
  COR_DB_PRE(pre);
  int preIx = ((cloneP != NULL) && corDbPersistOn()) ? corDbPersistPreAdd(&pre, cloneP) : -1;

  COR_DB_HIST_PRE(hist);                             // its history records too (--troe corDB)
  if ((cloneP != NULL) && corDbHistoryOn)
    corDbHistoryPrepare(&hist, entityP, "created", corRest.kallocP);   // the request's: every time in place

  //
  // Reject geometry a 2dsphere index would refuse (degenerate / self-
  // intersecting polygon). mongoc gets this from its geo index on insert;
  // the in-memory store validates via the shared GEOS engine so the broker
  // can map it to 400 BadRequestData instead of silently storing it.
  //
  bool valid = corDbGeoValid(entityP, NULL, -1);

  {
    COR_DB_WRITE(tenantP);

    if (corDbLockedStore == NULL)
      return DB_ERR;                                     // no store: no log for it, or no memory

    if (corDbIndexLookup(corDbLockedStore, entityId) != NULL)
      rc = DB_ALREADY_EXISTS;
    else
    {
      if (valid == false)
        rc = DB_INVALID_GEOMETRY;
      else if (cloneP == NULL)
      {
        COR_E("corDB: corTreeClone failed for entity '%s'", entityId);
        rc = DB_ERR;
      }
      else
      {
        corDbIndexLink(corDbLockedStore, cloneP);
        corDbPersistAppendPre(corDbLockedStore->persistP, CorDbLogEntityPut, &pre, preIx, cloneP);
        corDbHistoryCreatedPre(corDbLockedStore, &hist, corDbFullView(cloneP, corRest.kallocP), corRest.kallocP);
        return DB_OK;
      }
    }
  }

  if (cloneP != NULL)   // not stored - and freed outside the lock
    corTreeFree(cloneP);

  return rc;
}
