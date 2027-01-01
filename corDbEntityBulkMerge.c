//
// FILE            corDbEntityBulkMerge.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// corDB Batch Merge persistence — the store is in-memory, so the two phases
// the broker brackets the merge with are plain loops:
//
//   corDbEntityBulkRetrieve     clone each current stored entity into the
//                               request arena (same-id fragments share one
//                               clone so the broker's sequential merges
//                               accumulate). The broker then runs ldEntityMerge.
//   corDbEntityBulkChangesApply apply each fragment's change report to the live
//                               stored entity.
//

#include <stddef.h>                                       // NULL
#include <stdint.h>                                       // int64_t
#include <string.h>                                       // strcmp, memset

#include "corBase/corMemory.h"                        // corCalloc
#include "corDB/corDbGeoMatch.h"                      // corDbGeoValid
#include "corDB/corDbSysTimes.h"                      // corDbTreeIn, corDbEntityCopy, corDbEntityCopyFinish, corDbFullView
#include "corDB/corDbIndex.h"                         // corDbIndexLookup, corDbIndexChanged
#include <stdlib.h>                                       // calloc, free
#include "corAlloc/corAlloc.h"                            // corAlloc
#include "corTree/corTreeFree.h"                          // corTreeFree
#include "corTree/corTreeChildReplace.h"                  // corTreeChildReplace
#include "corTree/corTreeBuilder.h"                       // corTreeChildAdd, corTreeChildRemove
#include "corLog/corLog.h"                            // COR_E
#include "corTree/CorNode.h"                              // CorNode
#include "corTree/corTreeClone.h"                         // corTreeClone
#include "corTree/corTreeLookup.h"                        // corTreeLookup

#include "corRest/CorRestState.h"                           // corRest (kallocP for arena clones)

#include "corNgsild/ldEntityMerge.h"                       // LdMergeReport

#include "db/DbDriver.h"                                  // DB_OK, DB_ERR, Tenant
#include "corDB/corDbPersist.h"                      // corDbPersistAppend
#include "corDB/corDbHistoryWrite.h"                 // corDbHistoryCreated, ...Replaced, ...Merged, ...Deleted
#include "corDB/corDbStore.h"              // corDbEntities
#include "corDB/corDbEntityMerge.h"        // corDbMergePrepare, corDbMergeApply, corDbMergedNames
#include "corDB/corDbEntityBulkMerge.h"    // Own interface



// -----------------------------------------------------------------------------
//
// firstSlots - firstV[k]: the first slot with the id of slot k, -1: it is the first (or has no id)
//
// An open-addressed table of the slots that came first, at most half full, in the request's memory. The hashes are compared before
// the ids: a string compare is for ids that are equal, or as good as never. false: out of memory
//
static bool firstSlots(const char** idV, int* firstV, int n)
{
  unsigned int size = 4;

  while (size < 2 * (unsigned int) n)
    size *= 2;

  int*          tableV = (int*)          corAlloc(&corRest.kalloc, sizeof(int)          * size);
  unsigned int* hashV  = (unsigned int*) corAlloc(&corRest.kalloc, sizeof(unsigned int) * n);

  if ((tableV == NULL) || (hashV == NULL))
    return false;

  memset(tableV, 0xFF, sizeof(int) * size);              // -1: free

  for (int k = 0; k < n; k++)
  {
    firstV[k] = -1;

    if (idV[k] == NULL)
      continue;

    unsigned int hash = 5381;                            // djb2

    for (const char* cP = idV[k]; *cP != 0; cP++)
      hash = hash * 33 + (unsigned char) *cP;

    unsigned int ix = (hash ^ (hash >> 16)) & (size - 1);

    while ((tableV[ix] != -1) && ((hashV[tableV[ix]] != hash) || (strcmp(idV[tableV[ix]], idV[k]) != 0)))
      ix = (ix + 1) & (size - 1);

    hashV[k] = hash;
    if (tableV[ix] == -1)
      tableV[ix] = k;
    else
      firstV[k] = tableV[ix];
  }

  return true;
}



// -----------------------------------------------------------------------------
//
// corDbEntityBulkRetrieve - Batch Merge Phase 1: clone current stored entities.
//
// `targetsV` is a caller-allocated, zeroed array parallel to the fragments.
// Each slot gets a request-arena clone of the live entity, or stays NULL when
// no such entity exists. Same-id fragments share one clone.
//
// Copied under the read lock, their inherited times put back after it - corDbEntityRetrieve's two steps
// (corDbEntityCopy, corDbEntityCopyFinish): the lock is held for the copies only. A batch update reads
// its entities here, all under one read lock where it took the lock once per entity (coraine
// dbEntitiesRetrieve).
//
int corDbEntityBulkRetrieve(Tenant* tenantP, CorNode* fragmentsArr, CorNode** targetsV)
{
  if (fragmentsArr == NULL || fragmentsArr->type != CorArray)
    return DB_ERR;

  int n = 0;
  for (CorNode* fragP = fragmentsArr->value.head; fragP != NULL; fragP = fragP->next)
    n++;

  if (n == 0)
    return DB_OK;

  //
  // Before the lock: each slot's id, and the first slot of the same id (-1: it is the first) - the
  // slots of one id share that slot's copy
  //
  const char** idV        = (const char**) corAlloc(&corRest.kalloc, sizeof(char*)   * n);
  int*         firstV     = (int*)         corAlloc(&corRest.kalloc, sizeof(int)     * n);
  int64_t*     createdAtV = (int64_t*)     corAlloc(&corRest.kalloc, sizeof(int64_t) * n);

  if ((idV == NULL) || (firstV == NULL) || (createdAtV == NULL))
    return DB_ERR;

  int k = 0;
  for (CorNode* fragP = fragmentsArr->value.head; fragP != NULL; fragP = fragP->next, k++)
  {
    CorNode* idP = corTreeLookup(fragP, "id");

    idV[k]        = ((targetsV[k] == NULL) && (idP != NULL) && (idP->type == CorString)) ? idP->value.s : NULL;
    createdAtV[k] = 0;
  }

  if (firstSlots(idV, firstV, n) == false)
    return DB_ERR;

  //
  // Under the read lock: an id-index hop and a copy per id
  //
  {
    COR_DB_READ(tenantP);

    if (corDbLockedStore == NULL)
      return DB_ERR;                                     // no store: no log for it, or no memory

    for (k = 0; k < n; k++)
    {
      if ((idV[k] == NULL) || (firstV[k] != -1))
        continue;

      CorNode* live = corDbIndexLookup(corDbLockedStore, idV[k]);

      if (live == NULL)                              // the slot stays NULL -> DB_NOT_FOUND in the broker
        continue;

      targetsV[k] = corDbEntityCopy(corRest.kallocP, live, &createdAtV[k]);
      if (targetsV[k] == NULL)                       // out of memory - it is there
        return DB_ERR;
    }
  }

  //
  // After it: every time in place, as the merge reads them; the slots of an id already copied share it
  //
  for (k = 0; k < n; k++)
  {
    if (firstV[k] != -1)
      targetsV[k] = targetsV[firstV[k]];
    else if (idV[k] != NULL)
      corDbEntityCopyFinish(corRest.kallocP, targetsV[k], createdAtV[k]);
  }

  return DB_OK;
}



// -----------------------------------------------------------------------------
//
// corDbEntityBulkChangesApply - Batch Merge Phase 2: apply each fragment's
// change report to its live stored entity.
//
//
// What each entity's write sets is prepared BEFORE the lock, from the merged entity the broker made -
// its state after the write, the state the whole-entity path (corDbEntityBulkUpdate) writes too: the
// changed members cloned for the store, the log record encoded. Under the lock: an index lookup, the
// members swapped in, the record appended, the history recorded. After it: the members swapped out
// are freed. Done under the lock (clones, encoding, a walk of the store for each entity), a batch
// update of 20 ran 13 % below the whole-entity path.
//
typedef struct EntityChange
{
  const char*  id;
  CorNode*     setV[64];                             // clones of the members the write sets (malloc - the store's)
  int          nSet;
  const char*  delV[64];                             // the members it removes
  int          nDel;
  int          preIx;                                // its log record, encoded (CorDbPre), -1: none
  CorNode*     prepP;                                // more than 61 members named: what corDbMergePrepare made of them - else NULL
} EntityChange;



// -----------------------------------------------------------------------------
//
// notPrepared - no memory for an entity's change: it is not written, and its result says so
//
static void notPrepared(EntityChange* chP, int* resultP)
{
  COR_E("corDB: out of memory for the changes of entity '%s'", chP->id);
  chP->id  = NULL;
  *resultP = DB_ERR;
}

int corDbEntityBulkChangesApply(Tenant* tenantP, CorNode* fragmentsArr,
                                CorNode** mergedTargetsV, LdMergeReport* reportsV,
                                int* resultsV)
{
  if (corDbStoreWriteRefused(tenantP) == true)          // the broker is paused: nothing is touched
    return DB_ERR;

  if (fragmentsArr == NULL || fragmentsArr->type != CorArray)
    return DB_ERR;

  int n = 0;
  for (CorNode* c = fragmentsArr->value.head; c != NULL; c = c->next) n++;

  EntityChange* chV = (EntityChange*) corCalloc((n > 0) ? n : 1, sizeof(EntityChange));

  if (chV == NULL)
  {
    for (int i = 0; i < n; i++)
      resultsV[i] = DB_ERR;                          // the broker reads these, not what is returned
    return DB_ERR;
  }

  COR_DB_PRE(pre);
  bool persist = corDbPersistOn();

  //
  // Before the lock
  //
  int i = 0;
  for (CorNode* fragP = fragmentsArr->value.head; fragP != NULL; fragP = fragP->next, i++)
  {
    CorNode* idP = corTreeLookup(fragP, "id");

    chV[i].preIx = -1;

    if ((resultsV[i] != DB_OK) || (mergedTargetsV[i] == NULL) || (idP == NULL) || (idP->type != CorString))
      continue;

    const char* names[64];
    int         nn = corDbMergedNames(&reportsV[i], names, 64);

    if (corDbGeoValid(mergedTargetsV[i], names, nn) == false)   // as a merge of one: not stored
    {
      resultsV[i] = DB_INVALID_GEOMETRY;
      continue;
    }

    chV[i].id = idP->value.s;

    if (nn < 0)                                      // that many attributes: as a merge of one entity
    {
      chV[i].prepP = corDbMergePrepare(mergedTargetsV[i], &reportsV[i]);
      if (chV[i].prepP == NULL)
        notPrepared(&chV[i], &resultsV[i]);
      continue;
    }

    for (int k = 0; k < nn; k++)
    {
      CorNode* mP = corTreeLookup(mergedTargetsV[i], names[k]);

      if (mP != NULL)
      {
        CorNode* cloneP = corDbTreeIn(mP, corDbCreatedAt(mergedTargetsV[i], 0));   // malloc, the store's lifetime - in its form

        if (cloneP == NULL)
        {
          notPrepared(&chV[i], &resultsV[i]);
          break;
        }
        chV[i].setV[chV[i].nSet++] = cloneP;
      }
      else
        chV[i].delV[chV[i].nDel++] = names[k];
    }

    if (persist && (chV[i].id != NULL))
      chV[i].preIx = corDbPersistPreAddAttrs(&pre, mergedTargetsV[i], names, nn);
  }

  //
  // Under the lock
  //
  bool anyOk = false;
  {
    COR_DB_WRITE(tenantP);

    if (corDbLockedStore == NULL)
      return DB_ERR;                                     // no store: no log for it, or no memory

    for (i = 0; i < n; i++)
    {
      EntityChange* chP = &chV[i];

      if (chP->id == NULL)
        continue;

      CorNode* live = corDbIndexLookup(corDbLockedStore, chP->id);

      if (live == NULL)
      {
        resultsV[i] = DB_NOT_FOUND;                  // gone between the broker's read and this write
        continue;
      }

      if (chP->prepP != NULL)
      {
        corDbMergeApply(live, chP->prepP, &reportsV[i]);
        corDbPersistMerged(corDbLockedStore->persistP, live, &reportsV[i]);
        corDbIndexChanged(corDbLockedStore, live, NULL, -1);   // what the type and value indexes hold of it - that many members
        corDbHistoryMerged(corDbLockedStore, live, &reportsV[i], corRest.kallocP);
        anyOk = true;
        continue;
      }

      //
      // A member swapped out goes into the slot of the clone that replaced it - freed after the lock
      //
      for (int k = 0; k < chP->nSet; k++)
      {
        CorNode* newP = chP->setV[k];
        CorNode* oldP = corTreeLookup(live, newP->name);

        if (oldP != NULL)
          corTreeChildReplace(live, oldP, newP);
        else
          corTreeChildAdd(live, newP);

        chP->setV[k] = oldP;
      }

      for (int k = 0; k < chP->nDel; k++)
      {
        CorNode* oldP = corTreeLookup(live, chP->delV[k]);

        if (oldP != NULL)
          corTreeChildRemove(live, oldP);

        chP->delV[k] = (const char*) oldP;           // freed after the lock, as a node
      }

      if ((chP->preIx >= 0) && (pre.lenV[chP->preIx] >= 0))
        corDbPersistAppendPre(corDbLockedStore->persistP, CorDbLogAttrsPut, &pre, chP->preIx, NULL);
      else
        corDbPersistMerged(corDbLockedStore->persistP, live, &reportsV[i]);

      const char* names[64];
      int         nn = corDbMergedNames(&reportsV[i], names, 64);

      corDbIndexChanged(corDbLockedStore, live, names, nn);   // what the type and value indexes hold of it
      corDbHistoryMerged(corDbLockedStore, live, &reportsV[i], corRest.kallocP);
      anyOk = true;
    }
  }

  //
  // After the lock: what was swapped out, and the clones of the entities not written
  //
  for (i = 0; i < n; i++)
  {
    for (int k = 0; k < chV[i].nSet; k++)
      if (chV[i].setV[k] != NULL)
        corTreeFree(chV[i].setV[k]);

    for (int k = 0; (chV[i].id != NULL) && (resultsV[i] == DB_OK) && (k < chV[i].nDel); k++)
      if (chV[i].delV[k] != NULL)
        corTreeFree((CorNode*) chV[i].delV[k]);
    corDbMergePrepFree(chV[i].prepP);
  }

  free(chV);

  return anyOk ? DB_OK : DB_ERR;
}
