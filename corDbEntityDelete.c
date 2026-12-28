//
// FILE            corDbEntityDelete.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <stdbool.h>                                 // bool
#include <stdlib.h>                                  // free
#include <string.h>                                   // strcmp

#include "corTree/CorNode.h"                          // CorNode
#include "corTree/corTreeFree.h"                      // corTreeFree
#include "corTree/corTreeLookup.h"                    // corTreeLookup

#include "db/DbDriver.h"                              // DB_OK, DB_NOT_FOUND, Tenant
#include "corDB/corDbIndex.h"        // corDbIndexLookup, corDbIndexUnlink
#include "corDB/corDbPersist.h"                      // corDbPersistAppend
#include "corDB/corDbHistory.h"                      // corDbHistoryOn
#include "corDB/corDbHistoryWrite.h"                 // corDbHistoryCreated, ...Replaced, ...Merged, ...Deleted
#include "corRest/CorRestState.h"                    // corRest (kallocP - the history's scratch)
#include "corDB/corDbStore.h"          // corDbEntities
#include "corDB/corDbEntityDelete.h"   // Own interface



// -----------------------------------------------------------------------------
//
// corDbEntityDelete -
//
int corDbEntityDelete(Tenant* tenantP, const char* entityId)
{
  if (corDbStoreWriteRefused(tenantP) == true)          // the broker is paused: nothing is touched
    return DB_ERR;

  //
  // Unlinked under the write lock - O(1) through the index - and freed AFTER it: the free is a
  // whole entity's worth of free()s, and every other writer of the tenant waited them out.
  //
  CorNode* goneP = NULL;

  CorDbHistDel hist = { { NULL, 0, 0 }, 0 };       // its history record, encoded before the lock (--troe corDB)
  if (corDbHistoryOn)
    corDbHistoryDeletePrepare(&hist, entityId, corRest.kallocP);

  {
  COR_DB_WRITE(tenantP);

  if (corDbLockedStore == NULL)
    return DB_ERR;                                     // no store: no log for it, or no memory

  CorNode* entities = corDbEntities(tenantP);

  //
  // One hop via the id index instead of a walk of the whole store with a
  // corTreeLookup per entity. The loop shape is kept so the body below is unchanged:
  // indexed, it runs exactly once for the hit and not at all for a miss;
  // unindexed - a store that predates the index - it walks as it always did.
  //
  CorDbStore* idxStoreP = corDbStoreOf(tenantP);
  CorNode*    idxHitP   = corDbIndexLookup(idxStoreP, entityId);
  bool        indexed   = (idxStoreP != NULL) && (idxStoreP->idToPrevEntity != NULL);

  for (CorNode* eP = indexed ? idxHitP : entities->value.head;
       eP != NULL;
       eP = indexed ? NULL : eP->next)
  {
    CorNode* idP = corTreeLookup(eP, "id");

    if (idP != NULL && idP->type == CorString && strcmp(idP->value.s, entityId) == 0)
    {
      corDbIndexUnlink(idxStoreP, eP);
      corDbPersistAppendId(corDbLockedStore->persistP, CorDbLogEntityDelete, entityId);
      corDbHistoryDeletedPre(corDbLockedStore, &hist, entityId);
      goneP = eP;
      break;
    }
  }
  }

  free(hist.event.buf);

  if (goneP == NULL)
    return DB_NOT_FOUND;

  corTreeFree(goneP);                                // malloc store node - no caller takes ownership
  return DB_OK;
}
