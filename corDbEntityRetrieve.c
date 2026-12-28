//
// FILE            corDbEntityRetrieve.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <string.h>                                   // strcmp

#include "corTree/CorNode.h"                          // CorNode
#include "corTree/corTreeClone.h"                     // corTreeClone
#include "corTree/corTreeLookup.h"                    // corTreeLookup
#include "corRest/CorRestState.h"                       // corRest

#include "db/DbDriver.h"                              // DB_OK, DB_NOT_FOUND, Tenant
#include "corDB/corDbSysTimes.h"                      // corDbTreeIn, corDbTreeOut
#include "corDB/corDbIndex.h"        // corDbIndexLookup
#include "corDB/corDbStore.h"          // corDbEntities
#include "corDB/corDbEntityRetrieve.h" // Own interface



// -----------------------------------------------------------------------------
//
// entityFind - the stored entity, NULL: not there. The caller holds the store's lock
//
static CorNode* entityFind(Tenant* tenantP, const char* entityId)
{
  CorNode* hitP = corDbIndexLookup(corDbStoreOf(tenantP), entityId);

  if ((hitP != NULL) || (corDbStoreOf(tenantP)->idToPrevEntity != NULL))
    return hitP;                                      // O(1) via the id index: there, or indexed and not there

  //
  // The walk is the fallback for a store built before the index existed - it cannot happen in a running broker,
  // but a NULL index must not mean "entity not found".
  //
  for (CorNode* eP = corDbEntities(tenantP)->value.head; eP != NULL; eP = eP->next)
  {
    CorNode* idP = corTreeLookup(eP, "id");

    if ((idP != NULL) && (idP->type == CorString) && (strcmp(idP->value.s, entityId) == 0))
      return eP;
  }

  return NULL;
}



// -----------------------------------------------------------------------------
//
// entityCopy - the entity, or with an attrName its own members and that attribute, copied under the store's read lock
//
// Into the request arena (freed at request end), matching mongoc's retrieve. A NULL (malloc) copy would leak - no
// caller frees the result; they all consume it within the request (render / merge / replace-copy).
//
static int entityCopy(Tenant* tenantP, const char* entityId, const char* attrName, CorNode** entityPP, int64_t* createdAtP)
{
  COR_DB_READ(tenantP);

  if (corDbLockedStore == NULL)
    return DB_ERR;                                     // no store: no log for it, or no memory

  CorNode* storeEntityP = entityFind(tenantP, entityId);

  if (storeEntityP == NULL)
    return DB_NOT_FOUND;

  if (attrName == NULL)
    *entityPP = corDbEntityCopy(corRest.kallocP, storeEntityP, createdAtP);
  else
    *entityPP = corDbEntityCopyOneAttr(corRest.kallocP, storeEntityP, attrName, createdAtP);

  return DB_OK;
}



// -----------------------------------------------------------------------------
//
// corDbEntityRetrieve - the copy under the store's lock, its inherited times put back after it
//
int corDbEntityRetrieve(Tenant* tenantP, const char* entityId, CorNode** entityPP)
{
  int64_t createdAt = 0;
  int     r         = entityCopy(tenantP, entityId, NULL, entityPP, &createdAt);

  if (r == DB_OK)
    corDbEntityCopyFinish(corRest.kallocP, *entityPP, createdAt);

  return r;
}



// -----------------------------------------------------------------------------
//
// corDbEntityAttrRetrieve - corDbEntityRetrieve with one attribute of the entity (DbDriver.entityAttrRetrieve)
//
int corDbEntityAttrRetrieve(Tenant* tenantP, const char* entityId, const char* attrName, CorNode** entityPP)
{
  int64_t createdAt = 0;
  int     r         = entityCopy(tenantP, entityId, attrName, entityPP, &createdAt);

  if (r == DB_OK)
    corDbEntityCopyFinish(corRest.kallocP, *entityPP, createdAt);

  return r;
}



// -----------------------------------------------------------------------------
//
// corDbEntityTypes - the entity's "type" alone (DbDriver.entityTypes), cloned under the store's read lock:
// no copy of its attributes. The entity's type is stored as it is given (only an attribute's lives in the
// node - corDbSysTimes.c), so the clone is what corDbEntityRetrieve's tree has
//
int corDbEntityTypes(Tenant* tenantP, const char* entityId, CorNode** typePP)
{
  COR_DB_READ(tenantP);

  if (corDbLockedStore == NULL)
    return DB_ERR;                                     // no store: no log for it, or no memory

  CorNode* storeEntityP = entityFind(tenantP, entityId);

  if (storeEntityP == NULL)
    return DB_NOT_FOUND;

  CorNode* typeP = corTreeLookup(storeEntityP, "type");

  *typePP = (typeP != NULL) ? corTreeClone(corRest.kallocP, typeP) : NULL;
  return DB_OK;
}
