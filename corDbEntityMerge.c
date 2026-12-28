//
// FILE            corDbEntityMerge.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// corDB change-set persistence for Merge Entity / Partial Attribute Update.
//
// The NGSI-LD merge itself is done by the broker against the request-arena tree
// returned by db.entityRetrieve; this file applies the resulting change report
// to the LIVE stored entity. Only the attributes the report names are touched —
// a PATCH on one attribute of a 2000-attribute entity does not re-clone the
// whole entity.
//
// The tenant store uses a malloc-backed allocator, so any node grafted into the
// live tree is cloned with the NULL (malloc) allocator; replaced/removed nodes
// are corTreeFree'd.
//

#include <stdbool.h>                                 // bool
#include <string.h>                                   // strcmp

#include "corLog/corLog.h"                            // COR_E
#include "corTree/CorNode.h"                          // CorNode
#include "corTree/corTreeLookup.h"                    // corTreeLookup
#include "corTree/corTreeClone.h"                     // corTreeClone
#include "corTree/corTreeFree.h"                      // corTreeFree
#include "corTree/corTreeBuilder.h"                   // corTreeChildRemove, corTreeChildAdd
#include "corTree/corTreeChildReplace.h"              // corTreeChildReplace

#include "corNgsild/LdVocab.h"                         // LD_VOCAB_MODIFIED_AT, LD_VOCAB_SCOPE
#include "corNgsild/ldEntityMerge.h"                   // LdMergeReport

#include "db/DbDriver.h"                              // DB_OK, DB_NOT_FOUND, DB_INVALID_GEOMETRY, DB_CHANGED, Tenant
#include "shared/geoMatch.h"                          // geoEntityValidateAttrs
#include "corDB/corDbSysTimes.h"                      // corDbTreeIn, corDbTreeOut, corDbFullView, corDbModifiedAt
#include "corDB/corDbIndex.h"        // corDbIndexLookup, corDbIndexChanged
#include "corDB/corDbPersist.h"                      // corDbPersistAppend
#include "corDB/corDbHistoryWrite.h"                 // corDbHistoryCreated, ...Replaced, ...Merged, ...Deleted
#include "corRest/CorRestState.h"                    // corRest (kallocP - the history's scratch)
#include "corDB/corDbStore.h"          // corDbEntities
#include "corDB/corDbEntityMerge.h"    // Own interface



// -----------------------------------------------------------------------------
//
// corDbMergedNames - the members a merge report says changed, and what a change refreshes beside them
// (corDbMergeApply: modifiedAt, type, scope); -1 when there are more than 'max'
//
int corDbMergedNames(LdMergeReport* reportP, const char** names, int max)
{
  int n = 0;

  if ((reportP != NULL) && (reportP->changes != NULL))
  {
    for (CorNode* change = reportP->changes->value.head; change != NULL; change = change->next)
    {
      CorNode* attrNameP = corTreeLookup(change, "attr");

      if ((attrNameP == NULL) || (attrNameP->type != CorString))
        continue;

      if (n == max - 3)
        return -1;

      names[n++] = attrNameP->value.s;
    }
  }

  names[n++] = LD_VOCAB_MODIFIED_AT;
  names[n++] = "type";
  names[n++] = LD_VOCAB_SCOPE;

  return n;
}



// -----------------------------------------------------------------------------
//
// corDbPersistMerged - the log record of a merge applied to 'live': the attributes the report
// names, and what a change refreshes beside them (corDbMergeApply) - not the entity
//
void corDbPersistMerged(CorDbPersist* persistP, CorNode* live, LdMergeReport* reportP)
{
  const char* names[64];

  if (persistP == NULL)
    return;

  int n = corDbMergedNames(reportP, names, 64);

  if (n < 0)
    corDbPersistAppend(persistP, CorDbLogEntityPut, live);   // that many attributes: the entity
  else
    corDbPersistAppendAttrs(persistP, live, names, n);
}



// -----------------------------------------------------------------------------
//
// prepAdd - a member cloned for the store, in the store's form (corDbSysTimes.h: the times its entity's createdAt gives left
// out), into what corDbMergePrepare makes; false: out of memory - and all that is in it freed
//
static bool prepAdd(CorNode* prepP, CorNode* srcP, int64_t entityCreatedAt)
{
  CorNode* cloneP = corDbTreeIn(srcP, entityCreatedAt);

  if (cloneP == NULL)
  {
    COR_E("corDB: out of memory for the member '%s' of an entity", srcP->name);
    corDbMergePrepFree(prepP);
    return false;
  }

  corTreeChildAdd(prepP, cloneP);
  return true;
}



// -----------------------------------------------------------------------------
//
// corDbMergePrepare - see corDbEntityMerge.h
//
CorNode* corDbMergePrepare(CorNode* merged, LdMergeReport* reportP)
{
  CorNode* prepP           = corTreeObject(corRest.kallocP, NULL);
  int64_t  entityCreatedAt = corDbCreatedAt(merged, 0);
  bool     anyChange       = false;

  if ((prepP == NULL) || (reportP == NULL) || (reportP->changes == NULL))
    return prepP;

  for (CorNode* change = reportP->changes->value.head; change != NULL; change = change->next)
  {
    CorNode* attrNameP = corTreeLookup(change, "attr");
    CorNode* reasonP   = corTreeLookup(change, "reason");

    if ((attrNameP == NULL) || (reasonP == NULL) || (attrNameP->type != CorString) || (reasonP->type != CorString))
      continue;

    anyChange = true;

    if (strcmp(reasonP->value.s, "attributeDeleted") == 0)
      continue;

    CorNode* srcP = corTreeLookup(merged, attrNameP->value.s);

    if ((srcP != NULL) && (corTreeLookup(prepP, attrNameP->value.s) == NULL) && (prepAdd(prepP, srcP, entityCreatedAt) == false))
      return NULL;
  }

  if (anyChange)
  {
    const char* refreshed[] = { LD_VOCAB_MODIFIED_AT, "type", LD_VOCAB_SCOPE };

    for (int ix = 0; ix < 3; ix++)
    {
      CorNode* srcP = corTreeLookup(merged, refreshed[ix]);

      if ((srcP != NULL) && (corTreeLookup(prepP, refreshed[ix]) == NULL) && (prepAdd(prepP, srcP, entityCreatedAt) == false))
        return NULL;
    }
  }

  return prepP;
}



// -----------------------------------------------------------------------------
//
// corDbMergePrepFree - what corDbMergePrepare cloned and nobody took
//
void corDbMergePrepFree(CorNode* prepP)
{
  CorNode* mP = (prepP != NULL) ? prepP->value.head : NULL;

  while (mP != NULL)
  {
    CorNode* nextP = mP->next;

    corTreeFree(mP);
    mP = nextP;
  }

  if (prepP != NULL)
  {
    prepP->value.head = NULL;
    prepP->value.tail = NULL;
  }
}



// -----------------------------------------------------------------------------
//
// takeOrAdd - a member corDbMergePrepare made (already the store's) moved into the live entity, replacing (and
// freeing) a same-named one
//
static void takeOrAdd(CorNode* live, CorNode* prepP, const char* name)
{
  CorNode* nodeP = corTreeLookup(prepP, name);

  if (nodeP == NULL)
    return;

  corTreeChildRemove(prepP, nodeP);

  CorNode* oldP = corTreeLookup(live, name);

  if (oldP != NULL)
  {
    corTreeChildReplace(live, oldP, nodeP);
    corTreeFree(oldP);
  }
  else
    corTreeChildAdd(live, nodeP);
}



// -----------------------------------------------------------------------------
//
// corDbMergeApply - see corDbEntityMerge.h
//
void corDbMergeApply(CorNode* live, CorNode* prepP, LdMergeReport* reportP)
{
  bool anyChange = false;

  if ((reportP != NULL) && (reportP->changes != NULL))
  {
    for (CorNode* change = reportP->changes->value.head; change != NULL; change = change->next)
    {
      CorNode* attrNameP = corTreeLookup(change, "attr");
      CorNode* reasonP   = corTreeLookup(change, "reason");

      if ((attrNameP == NULL) || (reasonP == NULL) || (attrNameP->type != CorString) || (reasonP->type != CorString))
        continue;

      if (strcmp(reasonP->value.s, "attributeDeleted") == 0)
      {
        CorNode* oldP = corTreeLookup(live, attrNameP->value.s);

        if (oldP != NULL)
        {
          corTreeChildRemove(live, oldP);
          corTreeFree(oldP);
        }
      }
      else
        takeOrAdd(live, prepP, attrNameP->value.s);

      anyChange = true;
    }
  }

  if (anyChange)
  {
    takeOrAdd(live, prepP, LD_VOCAB_MODIFIED_AT);
    takeOrAdd(live, prepP, "type");
    takeOrAdd(live, prepP, LD_VOCAB_SCOPE);
  }
}



// -----------------------------------------------------------------------------
//
// changesApply - under the write lock: what corDbMergePrepare made moved into the live entity
//
static int changesApply(Tenant* tenantP, const char* entityId, CorNode* mergedEntity, LdMergeReport* reportP, CorNode* prepP, int64_t ifModifiedAt)
{
  if (corDbStoreWriteRefused(tenantP) == true)          // the broker is paused: nothing is touched
    return DB_ERR;

  //
  // Re-validate the GeoProperty values the write changed, before it touches the store and outside the write
  // lock (mergedEntity is the caller's copy). A PATCH/merge fragment that omits the attribute type is
  // validated as a plain Property (geo check skipped), so a wholesale-replaced GeoProperty value such as
  // {"type":"Polygon"} (no coordinates) would slip through and persist as broken geometry. Same
  // DB_INVALID_GEOMETRY -> 400 contract as create. Only the attributes in the report: the others are as
  // valid as when they were written, and parsing every GeoProperty of the entity on every write of it cost
  // 40 % of a one-attribute PATCH of an entity with a location (2026-12-13).
  //
  const char* names[64];
  int         nameN = corDbMergedNames(reportP, names, 64);   // -1: too many to list - every attribute

  if (!geoEntityValidateAttrs(mergedEntity, names, nameN))
    return DB_INVALID_GEOMETRY;

  COR_DB_WRITE(tenantP);

  if (corDbLockedStore == NULL)
    return DB_ERR;                                     // no store: no log for it, or no memory

  CorNode* eP = corDbIndexLookup(corDbLockedStore, entityId);

  if (eP == NULL)
    return DB_NOT_FOUND;

  if ((ifModifiedAt != 0) && (corDbModifiedAt(eP, 0) != ifModifiedAt))   // written since the caller read it
    return DB_CHANGED;

  corDbMergeApply(eP, prepP, reportP);
  corDbPersistMerged(corDbLockedStore->persistP, eP, reportP);
  corDbIndexChanged(corDbLockedStore, eP, names, nameN);   // what the type and value indexes hold of it
  corDbHistoryMerged(corDbLockedStore, eP, reportP, corRest.kallocP);
  return DB_OK;
}



// -----------------------------------------------------------------------------
//
// corDbEntityChangesApply - persist a merged single entity (DB driver entry): what goes into the store is
// cloned before the write lock, and only moved in under it
//
int corDbEntityChangesApplyIf(Tenant* tenantP, const char* entityId, CorNode* mergedEntity, LdMergeReport* reportP, int64_t ifModifiedAt)
{
  CorNode* prepP = corDbMergePrepare(mergedEntity, reportP);

  if (prepP == NULL)                                  // out of memory: nothing is changed
    return DB_ERR;

  int r = changesApply(tenantP, entityId, mergedEntity, reportP, prepP, ifModifiedAt);

  corDbMergePrepFree(prepP);                                    // what was not taken (not found, changed, invalid geometry)
  return r;
}

int corDbEntityChangesApply(Tenant* tenantP, const char* entityId, CorNode* mergedEntity, LdMergeReport* reportP)
{
  return corDbEntityChangesApplyIf(tenantP, entityId, mergedEntity, reportP, 0);   // the driver's unconditional entry
}
