//
// FILE            corDbEntityAttrsSet.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//

#include <stdbool.h>                                 // bool
#include <string.h>                                   // strcmp

#include "corTree/corTreeFree.h"                      // corTreeFree
#include "corTree/corTreeChildReplace.h"              // corTreeChildReplace
#include "corTree/CorNode.h"                          // CorNode
#include "corTree/corTreeLookup.h"                    // corTreeLookup

#include "corNgsild/ldEntityAttrsSet.h"                // ldEntityAttrsSet
#include "corNgsild/LdVocab.h"                         // LD_VOCAB_MODIFIED_AT, LD_VOCAB_SCOPE

#include "db/DbDriver.h"                              // DB_OK, DB_NOT_FOUND
#include "shared/geoMatch.h"                          // geoEntityValidate
#include "corDB/corDbSysTimes.h"                      // corDbTreeIn, corDbTreeOut, corDbFullView, corDbAttrFold
#include "corDB/corDbIndex.h"        // corDbIndexLookup, corDbIndexChanged
#include "corDB/corDbPersist.h"                      // corDbPersistAppend
#include "corDB/corDbHistoryWrite.h"                 // corDbHistoryCreated, ...Replaced, ...Merged, ...Deleted
#include "corRest/CorRestState.h"                    // corRest (kallocP - the history's scratch)
#include "corDB/corDbStore.h"          // corDbEntities
#include "corDB/corDbEntityAttrsSet.h" // Own interface






// -----------------------------------------------------------------------------
//
// corDbEntityAttrsSet -
//
int corDbEntityAttrsSet(Tenant* tenantP, const char* entityId,
                        CorNode* fragmentDb, bool overwriteScope,
                        uint64_t ts, LdMergeReport* reportP)
{
  if (corDbStoreWriteRefused(tenantP) == true)          // the broker is paused: nothing is touched
    return DB_ERR;

  bool valid = geoEntityValidate(fragmentDb);         // as a create: geometry a 2dsphere index would refuse is not stored

  COR_DB_WRITE(tenantP);

  if (corDbLockedStore == NULL)
    return DB_ERR;                                     // no store: no log for it, or no memory

  CorNode* eP = corDbIndexLookup(corDbLockedStore, entityId);

  if (eP == NULL)
    return DB_NOT_FOUND;

  if (valid == false)
    return DB_INVALID_GEOMETRY;

  // NULL allocator → malloc heap (tenant store lifetime)
  ldEntityAttrsSet(eP, fragmentDb, overwriteScope, ts, reportP, NULL);   // keeps an inherited createdAt inherited (0x04)

  // The attributes it wrote: their types kept in the nodes, as corDbTreeIn keeps them
  for (CorNode* mP = (fragmentDb != NULL) ? fragmentDb->value.head : NULL; mP != NULL; mP = mP->next)
  {
    if ((mP->type == CorObject) && (mP->name != NULL))
      corDbAttrFold(corTreeLookup(eP, mP->name));
  }

  //
  // The log record: the members the fragment names, as the entity has them now, and what the
  // write refreshes beside them - not the entity (corDbPersistAppendAttrs)
  //
  const char* names[64];
  int         n    = 0;
  bool        many = false;

  for (CorNode* mP = (fragmentDb != NULL) ? fragmentDb->value.head : NULL; mP != NULL; mP = mP->next)
  {
    if (n == 61)
    {
      many = true;
      break;
    }
    names[n++] = mP->name;
  }

  if (many)                                      // that many attributes: the entity
    corDbPersistAppend(corDbLockedStore->persistP, CorDbLogEntityPut, eP);
  else
  {
    names[n++] = LD_VOCAB_MODIFIED_AT;
    names[n++] = "type";
    names[n++] = LD_VOCAB_SCOPE;
    corDbPersistAppendAttrs(corDbLockedStore->persistP, eP, names, n);
  }
  corDbIndexChanged(corDbLockedStore, eP, names, many ? -1 : n);   // what the type and value indexes hold of it
  corDbHistoryMerged(corDbLockedStore, eP, reportP, corRest.kallocP);
  return DB_OK;
}
