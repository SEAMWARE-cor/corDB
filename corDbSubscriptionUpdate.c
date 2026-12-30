//
// FILE            corDbSubscriptionUpdate.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <string.h>                                   // strcmp

#include "corLog/corLog.h"                            // COR_E
#include "corTree/CorNode.h"                          // CorNode
#include "corTree/corTreeClone.h"                     // corTreeClone
#include "corTree/corTreeBuilder.h"                   // corTreeChildAdd, corTreeChildRemove
#include "corTree/corTreeLookup.h"                    // corTreeLookup

#include "corTree/corTreeChildReplace.h"              // corTreeChildReplace
#include "corTree/corTreeFree.h"                      // corTreeFree
#include "db/DbDriver.h"                              // DB_OK, DB_NOT_FOUND, Tenant
#include "corDB/corDbPersist.h"                      // corDbPersistAppend
#include "corDB/corDbStore.h"          // corDbSubscriptions
#include "corDB/corDbSubscriptionUpdate.h"  // Own interface



// -----------------------------------------------------------------------------
//
// corDbSubscriptionUpdate - JSON Merge Patch semantics
//
// For each field in the fragment:
//   - if null value:  remove the field from the stored subscription
//   - otherwise:      replace (or add) the field in the stored subscription
//
int corDbSubscriptionUpdate(Tenant* tenantP, const char* subId, CorNode* fragmentP)
{
  if (corDbStoreWriteRefused(tenantP) == true)          // the broker is paused: nothing is touched
    return DB_ERR;

  COR_DB_WRITE(tenantP);

  if (corDbLockedStore == NULL)
    return DB_ERR;                                     // no store: no log for it, or no memory

  CorNode* subscriptions = corDbSubscriptions(tenantP);

  //
  // Find the subscription
  //
  CorNode* subP = NULL;

  for (CorNode* sP = subscriptions->value.head; sP != NULL; sP = sP->next)
  {
    CorNode* idP = corTreeLookup(sP, "id");

    if (idP != NULL && idP->type == CorString && strcmp(idP->value.s, subId) == 0)
    {
      subP = sP;
      break;
    }
  }

  if (subP == NULL)
    return DB_NOT_FOUND;

  //
  // Apply merge-patch to a copy, which then takes the stored subscription's place: out of memory halfway changes nothing
  //
  CorNode* newP = corTreeClone(NULL, subP);

  for (CorNode* fieldP = fragmentP->value.head; (newP != NULL) && (fieldP != NULL); fieldP = fieldP->next)
  {
    CorNode* existingP = corTreeLookup(newP, fieldP->name);

    if (existingP != NULL)
    {
      corTreeChildRemove(newP, existingP);
      corTreeFree(existingP);
    }

    if (fieldP->type == CorNull)                          // null: removed
      continue;

    CorNode* cloneP = corTreeClone(NULL, fieldP);

    if (cloneP == NULL)
    {
      corTreeFree(newP);
      newP = NULL;
    }
    else
      corTreeChildAdd(newP, cloneP);
  }

  if (newP == NULL)
  {
    COR_E("corDB: out of memory for subscription '%s'", subId);
    return DB_ERR;
  }

  corTreeChildReplace(subscriptions, subP, newP);
  corTreeFree(subP);
  corDbPersistAppend(corDbLockedStore->persistP, CorDbLogSubPut, newP);

  return DB_OK;
}
