//
// FILE            corDbSubscriptionReplace.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// Stores a full subscription document, replacing whatever is on record for
// `subId`. The NGSI-LD merge (JSON Merge Patch incl. the urn:ngsi-ld:null
// delete-marker) is resolved by the broker before this is called, so the DB
// plugin is a dumb store — it never interprets NGSI-LD null semantics.
//
#include <string.h>                                   // strcmp

#include "corLog/corLog.h"                            // COR_E
#include "corTree/CorNode.h"                          // CorNode
#include "corTree/corTreeClone.h"                     // corTreeClone
#include "corTree/corTreeBuilder.h"                   // corTreeChildAdd, corTreeChildRemove
#include "corTree/corTreeLookup.h"                    // corTreeLookup

#include "corTree/corTreeFree.h"                      // corTreeFree
#include "corTree/corTreeChildReplace.h"              // corTreeChildReplace
#include "db/DbDriver.h"                              // DB_OK, DB_NOT_FOUND, DB_ERR, Tenant
#include "corDB/corDbPersist.h"                      // corDbPersistAppend
#include "corDB/corDbStore.h"          // corDbSubscriptions
#include "corDB/corDbSubscriptionReplace.h"  // Own interface



// -----------------------------------------------------------------------------
//
// corDbSubscriptionReplace - replace the stored subscription with `subP`
//
int corDbSubscriptionReplace(Tenant* tenantP, const char* subId, CorNode* subP)
{
  if (corDbStoreWriteRefused(tenantP) == true)          // the broker is paused: nothing is touched
    return DB_ERR;

  COR_DB_WRITE(tenantP);

  if (corDbLockedStore == NULL)
    return DB_ERR;                                     // no store: no log for it, or no memory

  CorNode* subscriptions = corDbSubscriptions(tenantP);

  for (CorNode* sP = subscriptions->value.head; sP != NULL; sP = sP->next)
  {
    CorNode* idP = corTreeLookup(sP, "id");

    if (idP != NULL && idP->type == CorString && strcmp(idP->value.s, subId) == 0)
    {
      CorNode* cloneP = corTreeClone(NULL, subP);
      if (cloneP == NULL)
      {
        COR_E("corDB: corTreeClone failed for subscription '%s'", subId);
        return DB_ERR;
      }

      corTreeChildReplace(subscriptions, sP, cloneP);
      corTreeFree(sP);
      corDbPersistAppend(corDbLockedStore->persistP, CorDbLogSubPut, cloneP);
      return DB_OK;
    }
  }

  return DB_NOT_FOUND;
}
