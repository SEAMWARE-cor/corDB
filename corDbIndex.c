//
// FILE            corDbIndex.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <stdbool.h>                                 // bool
#include <stddef.h>                                  // NULL
#include <stdlib.h>                                  // abort
#include <string.h>                                  // strcmp

#include "corHash/corHash.h"                         // corHashTableCreate, corHashItemAdd, ...
#include "corTree/CorNode.h"                         // CorNode
#include "corLog/corLog.h"                           // COR_E
#include "corTree/corTreeBuilder.h"                  // corTreeChildAdd, corTreeChildRemove
#include "corTree/corTreeChildReplace.h"             // corTreeChildReplace
#include "corTree/corTreeLookup.h"                   // corTreeLookup

#include "corNgsild/ldTermId.h"                      // ldTermId, CorTerm*
#if COR_FEATURE_TYPE_INDEX
#include "corDB/corDbTypeIndex.h"                    // corDbTypeIndexLink, corDbTypeIndexUnlink, corDbTypeIndexReplace, corDbTypeIndexRetype
#endif
#if COR_FEATURE_DB_INDEXES
#include "corDB/corDbValueIndex.h"                   // corDbValueIndexLink, corDbValueIndexUnlink, corDbValueIndexReplace, corDbValueIndexChanged
#endif
#include "corDB/corDbIndex.h"           // Own interface



// -----------------------------------------------------------------------------
//
// COR_DB_INDEX_SLOTS - starting size, and the growth factor
//
// corHash never rehashes, so a table sized for a thousand entities becomes a
// thousand linked lists at a million. corDbIndexLink grows it instead: when the
// entity count passes COR_DB_INDEX_LOAD per slot, a table eight times larger
// takes over, and the old one's slots move into it COR_DB_INDEX_MOVE at a time,
// at every link, unlink and replace (indexMigrate). Moving them all at once held
// the write lock for 313 ms at 2 million entities - every request of the tenant
// waited that long, a batch-create p99 of 259 ms.
//
#define COR_DB_INDEX_SLOTS  1024
#define COR_DB_INDEX_LOAD      4
#define COR_DB_INDEX_GROWTH    8
#define COR_DB_INDEX_MOVE     32



// -----------------------------------------------------------------------------
//
// corDbEntityId -
//
const char* corDbEntityId(CorNode* entityP)
{
  if (entityP == NULL)
    return NULL;

  CorNode* idP = entityP->value.head;

  //
  // The invariant says this IS "id". The check is cheap and the alternative -
  // indexing an entity under whatever its first member happened to be - is a
  // store that silently cannot find its own entities.
  //
  if ((idP == NULL) || (idP->name == NULL) || (ldTermId(idP) != CorTermId))
    idP = corTreeLookup(entityP, "id");

  return ((idP != NULL) && (idP->type == CorString)) ? idP->value.s : NULL;
}



// -----------------------------------------------------------------------------
//
// idHash - djb2 over the entity id
//
static unsigned int idHash(const char* name)
{
  unsigned int hash = 5381;

  while (*name != '\0')
  {
    hash = ((hash << 5) + hash) + (unsigned char) *name;
    name++;
  }

  return hash;
}



// -----------------------------------------------------------------------------
//
// ⭐⭐ THE INDEX MAPS AN ENTITY ID TO THE ENTITY'S PREDECESSOR - NOT TO THE ENTITY ⭐⭐
//
// The store's entities are a singly linked list (a CorNode array: head, tail, 'next'), and unlinking
// one needs the node BEFORE it. The index used to hand back the entity itself, so a delete found
// it in O(1) and then walked the list from the head to find its predecessor (corTreeChildRemove),
// holding the tenant's write lock: 83k deletes/s with 5 000 entities in the store, 35k with 40 000
// (2026-09-30). Replace and bulk update did the same through corTreeChildReplace.
//
// So the value stored for an id is `prevEntityP`, the node before the entity:
//
//   - the FIRST entity's predecessor is the "entities" array node itself (storeP->entities) - a
//     sentinel that is never freed, so no entry is ever NULL, and entityAfter() tells the two
//     apart by type: the array's successor is its head, an entity's is its 'next';
//   - lookup is one hop further than before: entityAfter(prevEntityP);
//   - unlink is O(1): prevEntityP->next = entity->next - and the SUCCESSOR's entry, which named the
//     unlinked entity as its predecessor, now names prevEntityP;
//   - a node swap (replace, bulk update) changes nothing in the swapped entity's own entry - its
//     predecessor is the same - but the successor's entry named the OLD node, and must name the new.
//
// ⚠️ So nothing outside this file may link, unlink or swap a store entity: corDbIndexLink,
// corDbIndexUnlink and corDbIndexReplace are the only ways, and nobody outside sees a predecessor -
// corDbIndexLookup returns the entity. An entry left naming a freed node is a use-after-free on
// the next lookup of the neighbour's id; a debug build checks the neighbour after every change
// (indexCheck).
//
// 0 extra bytes: the entry held a pointer before and holds a pointer now. A 'prev' in CorNode would
// have cost 8 bytes on EVERY node of every tree, stored or in a request - ~200 bytes per stored
// entity of the perf fixture's size.
//
static inline CorNode* entityAfter(CorNode* prevEntityP)
{
  return (prevEntityP->type == CorArray) ? prevEntityP->value.head : prevEntityP->next;
}



// -----------------------------------------------------------------------------
//
// idCompare - is the entity after this predecessor the one with this id?
//
// corHash does not keep the key: it hands the lookup name and the stored DATA to this function,
// and the data is the entity's predecessor, whose successor carries the id. So there is nothing to
// copy and nothing whose lifetime has to be managed alongside the entity's - but the LIST must be
// consistent with the table whenever this runs: every change below orders its steps for that.
//
static int idCompare(const char* name, void* itemP)
{
  CorNode*    entityP = entityAfter((CorNode*) itemP);
  const char* id      = corDbEntityId(entityP);

  return (id != NULL) ? strcmp(name, id) : 1;
}



// -----------------------------------------------------------------------------
//
// idFirst - make "id" the first child, so corDbEntityId is a pointer hop
//
// Done ONCE, on the way in. Attribute writes append and attribute deletes never
// touch "id", so nothing afterwards can break it.
//
static void idFirst(CorNode* entityP)
{
  CorNode* first = entityP->value.head;

  if ((first != NULL) && (first->name != NULL) && (ldTermId(first) == CorTermId))
    return;

  CorNode* prev = NULL;

  for (CorNode* p = first; p != NULL; prev = p, p = p->next)
  {
    if ((p->name == NULL) || (ldTermId(p) != CorTermId))
      continue;

    if (prev != NULL)
      prev->next = p->next;

    if (entityP->value.tail == p)
      entityP->value.tail = prev;

    p->next = entityP->value.head;
    entityP->value.head = p;
    return;
  }
}



// -----------------------------------------------------------------------------
//
// indexMigrate - move up to 'slots' of the old table's slots into the current one (all: -1)
//
// An item is relinked, not copied: its hash code is cached and both sizes are powers of two, so its
// slot in the new table is one mask away - no allocation, no hashing, no compare. The old table is
// released once its last slot is empty.
//
static void indexMigrate(CorDbStore* storeP, int slots)
{
  CorHashTable* oldP = storeP->idxOld;

  if (oldP == NULL)
    return;

  CorHashTable* newP = storeP->idToPrevEntity;

  while ((slots != 0) && (storeP->idxOldMoved < oldP->arraySize))
  {
    CorHashListItem* itemP = oldP->array[storeP->idxOldMoved];

    oldP->array[storeP->idxOldMoved] = NULL;

    while (itemP != NULL)
    {
      CorHashListItem* nextP = itemP->next;
      unsigned int     slot  = itemP->hashCode & newP->mask;

      itemP->next       = newP->array[slot];
      newP->array[slot] = itemP;
      itemP             = nextP;
    }

    storeP->idxOldMoved += 1;
    slots               -= 1;
  }

  if (storeP->idxOldMoved >= oldP->arraySize)
  {
    corHashRelease(oldP);                            // every slot empty: the arrays only
    storeP->idxOld      = NULL;
    storeP->idxOldMoved = 0;
  }
}



// -----------------------------------------------------------------------------
//
// indexGrow - a table 'slots' big takes over; the current one's entries move into it bit by bit
//
static void indexGrow(CorDbStore* storeP, int slots)
{
  indexMigrate(storeP, -1);                          // a growth before the last one's move finished

  CorHashTable* newP = corHashTableCreate(NULL, idHash, idCompare, slots);

  if (newP == NULL)
    return;                                          // keep the current one; slower, not wrong

  storeP->idxOld         = storeP->idToPrevEntity;
  storeP->idxOldMoved    = 0;
  storeP->idToPrevEntity = newP;
  storeP->idxSlots       = slots;
}



// -----------------------------------------------------------------------------
//
// tableDrop - no table: lookups walk the list, until a write that links an entity builds one again (indexReady)
//
static void tableDrop(CorDbStore* storeP)
{
  if (storeP->idToPrevEntity != NULL)
    corHashRelease(storeP->idToPrevEntity);
  if (storeP->idxOld != NULL)
    corHashRelease(storeP->idxOld);

  storeP->idToPrevEntity = NULL;
  storeP->idxOld         = NULL;
  storeP->idxOldMoved    = 0;
  storeP->idxSlots       = 0;
  storeP->idxCount       = 0;
}



// -----------------------------------------------------------------------------
//
// indexRebuild - a table built from the list, at least 'slots' big and big enough for the list
//
// For the first table (the store's entities loaded, or the first entity) and for the fallback
// paths below that find the table disagreeing with the list. Sized to the list, so a store loaded
// with a million entities does not start in a table for a thousand.
//
static void indexRebuild(CorDbStore* storeP, int slots)
{
  int n = 0;

  for (CorNode* eP = storeP->entities->value.head; eP != NULL; eP = eP->next)
    ++n;

  while (n > slots * COR_DB_INDEX_LOAD)
    slots *= COR_DB_INDEX_GROWTH;

  CorHashTable* newP = corHashTableCreate(NULL, idHash, idCompare, slots);

  bool          whole = (newP != NULL);

  CorNode* prevEntityP = storeP->entities;          // the first entity's predecessor: the array
  int      count       = 0;

  for (CorNode* eP = storeP->entities->value.head; whole && (eP != NULL); prevEntityP = eP, eP = eP->next)
  {
    const char* id = corDbEntityId(eP);

    if (id != NULL)
    {
      whole = (corHashItemAdd(newP, id, prevEntityP) == 0);
      ++count;
    }
  }

  tableDrop(storeP);

  if (whole == false)                                // out of memory: no table - every caller then walks the list
  {
    if (newP != NULL)
      corHashRelease(newP);
    return;
  }

  storeP->idToPrevEntity = newP;
  storeP->idxSlots       = slots;
  storeP->idxCount       = count;
}



// -----------------------------------------------------------------------------
//
// tableLookup - the current table, then - during a growth - the old one
//
static CorNode* tableLookup(CorDbStore* storeP, const char* id)
{
  CorNode* prevEntityP = (CorNode*) corHashItemLookup(storeP->idToPrevEntity, id);

  if ((prevEntityP == NULL) && (storeP->idxOld != NULL))
    prevEntityP = (CorNode*) corHashItemLookup(storeP->idxOld, id);

  return prevEntityP;
}



// -----------------------------------------------------------------------------
//
// entryAdd / entryDel - one id's entry, set or dropped. Remove-then-add: corHash does not check
// for duplicates, and a second entry for an id survives the first's removal (see corDbIndexLink).
// An entry not yet moved is still in the old table; a new one always goes into the current.
//
static void entryDel(CorDbStore* storeP, const char* id)
{
  if ((corHashItemRemove(storeP->idToPrevEntity, id) == 0) ||
      ((storeP->idxOld != NULL) && (corHashItemRemove(storeP->idxOld, id) == 0)))
    storeP->idxCount -= 1;
}

static bool entryAdd(CorDbStore* storeP, const char* id, CorNode* prevEntityP)
{
  entryDel(storeP, id);
  if (corHashItemAdd(storeP->idToPrevEntity, id, prevEntityP) != 0)
    return false;

  storeP->idxCount += 1;
  return true;
}



// -----------------------------------------------------------------------------
//
// entryOf - an id's entry itself, for the predecessor in it to be changed in place: a removal and an addition would
// allocate, under the write lock - and an addition can fail. NULL: none.
//
static CorHashListItem* entryOf(CorDbStore* storeP, const char* id)
{
  CorHashTable* tableV[] = { storeP->idToPrevEntity, storeP->idxOld };
  unsigned int  hash     = idHash(id);

  for (int ix = 0; ix < 2; ix++)
  {
    if (tableV[ix] == NULL)
      continue;

    for (CorHashListItem* itemP = tableV[ix]->array[hash & tableV[ix]->mask]; itemP != NULL; itemP = itemP->next)
    {
      if ((itemP->hashCode == hash) && (idCompare(id, itemP->data) == 0))
        return itemP;
    }
  }

  return NULL;
}



// -----------------------------------------------------------------------------
//
// indexCheck - DEBUG builds: does the entity after this one still look itself up correctly?
//
// The one thing a slip in the predecessor bookkeeping produces is a neighbour whose entry names a
// node that is no longer before it. This looks the neighbour up and aborts, loudly, if the answer
// is not the neighbour - at the change that broke it, not at some later request that reads freed
// memory. Release builds: nothing.
//
static void indexCheck(CorDbStore* storeP, CorNode* entityP, const char* what)
{
#ifdef DEBUG
  if (entityP == NULL)
    return;

  const char* id  = corDbEntityId(entityP);
  CorNode*    hit = (id != NULL) ? corDbIndexLookup(storeP, id) : entityP;

  if (hit != entityP)
  {
    COR_E("corDB index: after %s, '%s' looks up as %p, not %p - the predecessor index is corrupt", what, id ? id : "(no id)", (void*) hit, (void*) entityP);
    abort();
  }
#else
  (void) storeP;
  (void) entityP;
  (void) what;
#endif
}



// -----------------------------------------------------------------------------
//
// indexReady - the table exists, or it cannot (out of memory: the callers' fallback walks then work)
//
static bool indexReady(CorDbStore* storeP)
{
  if (storeP->idToPrevEntity == NULL)
    indexRebuild(storeP, COR_DB_INDEX_SLOTS);

  return storeP->idToPrevEntity != NULL;
}



// -----------------------------------------------------------------------------
//
// corDbIndexLink -
//
void corDbIndexLink(CorDbStore* storeP, CorNode* entityP)
{
  if ((storeP == NULL) || (entityP == NULL))
    return;

  idFirst(entityP);

  CorNode* entities    = storeP->entities;
  CorNode* prevEntityP = (entities->value.tail != NULL) ? entities->value.tail : entities;

  corTreeChildAdd(entities, entityP);
#if COR_FEATURE_TYPE_INDEX
  corDbTypeIndexLink(storeP, entityP);               // at the end of its types' lists, as in the store
#endif
#if COR_FEATURE_DB_INDEXES
  corDbValueIndexLink(storeP, entityP);              // the last place in the store
#endif

  //
  // The entity is in the list BEFORE it is in the table - the table is built from the list when it
  // is first needed (indexRebuild), and an entry added on top of that would be the duplicate
  // entryAdd removes. corHash does not check: a second entry for an id survives the first's
  // removal, and every later lookup returns a pointer into freed memory (it happened - the first
  // entity ever created, and one more at every growth rebuild).
  //
  if (indexReady(storeP) == false)
    return;

  const char* id = corDbEntityId(entityP);

  if (id == NULL)
    return;

  indexMigrate(storeP, COR_DB_INDEX_MOVE);
  if (entryAdd(storeP, id, prevEntityP) == false)    // out of memory: a table without it would say it is not there
  {
    tableDrop(storeP);
    return;
  }

  if (storeP->idxCount > (storeP->idxSlots * COR_DB_INDEX_LOAD))
    indexGrow(storeP, storeP->idxSlots * COR_DB_INDEX_GROWTH);

  indexCheck(storeP, entityP, "link");
}



// -----------------------------------------------------------------------------
//
// corDbIndexUnlink -
//
// The order matters: idCompare reads the LIST, so each entry is touched while the list still
// agrees with it - the unlinked entity's own entry dropped while it is still linked, the
// successor's re-pointed, and only then the list changed.
//
void corDbIndexUnlink(CorDbStore* storeP, CorNode* entityP)
{
  if ((storeP == NULL) || (entityP == NULL))
    return;

  if (storeP->snapCursor == entityP)                 // a snapshot's next entity goes: it goes on with the one after
    storeP->snapCursor = entityP->next;

#if COR_FEATURE_TYPE_INDEX
  corDbTypeIndexUnlink(storeP, entityP);
#endif
#if COR_FEATURE_DB_INDEXES
  corDbValueIndexUnlink(storeP, entityP);
#endif

  CorNode*    entities = storeP->entities;
  const char* id       = corDbEntityId(entityP);
  CorNode*    prevEntityP = NULL;

  indexMigrate(storeP, COR_DB_INDEX_MOVE);

  if ((storeP->idToPrevEntity != NULL) && (id != NULL))
    prevEntityP = tableLookup(storeP, id);

  if ((prevEntityP == NULL) || (entityAfter(prevEntityP) != entityP))
  {
    //
    // Not in the table (it failed to build, or the entity has no id): the walk, as before. Still
    // correct - the successor's entry, if there is one, is re-derived by a rebuild on next growth.
    //
    corTreeChildRemove(entities, entityP);
    if (storeP->idToPrevEntity != NULL)
      indexRebuild(storeP, storeP->idxSlots);
    return;
  }

  CorNode* nextP = entityP->next;

  entryDel(storeP, id);

  if (nextP != NULL)
  {
    const char* nextId = corDbEntityId(nextP);

    if (nextId != NULL)
    {
      CorHashListItem* nextItemP = entryOf(storeP, nextId);   // names entityP: found while that still holds

      if (nextItemP != NULL)
        nextItemP->data = prevEntityP;
    }
  }

  if (prevEntityP == entities)
    entities->value.head = nextP;
  else
    prevEntityP->next = nextP;

  if (entities->value.tail == entityP)
    entities->value.tail = (prevEntityP == entities) ? NULL : prevEntityP;

  entityP->next = NULL;

  indexCheck(storeP, nextP, "unlink");
}



// -----------------------------------------------------------------------------
//
// corDbIndexReplace -
//
void corDbIndexReplace(CorDbStore* storeP, CorNode* oldP, CorNode* newP)
{
  if ((storeP == NULL) || (oldP == NULL) || (newP == NULL))
    return;

  if (storeP->snapCursor == oldP)                    // a snapshot's next entity is swapped: it encodes the new one
    storeP->snapCursor = newP;

  idFirst(newP);

  CorNode*    entities    = storeP->entities;
  const char* id          = corDbEntityId(oldP);
  CorNode*    prevEntityP = NULL;

  indexMigrate(storeP, COR_DB_INDEX_MOVE);

  if ((storeP->idToPrevEntity != NULL) && (id != NULL))
    prevEntityP = tableLookup(storeP, id);

  if ((prevEntityP == NULL) || (entityAfter(prevEntityP) != oldP))
  {
    corTreeChildReplace(entities, oldP, newP);       // not in the table: the walk, as before
    if (storeP->idToPrevEntity != NULL)
      indexRebuild(storeP, storeP->idxSlots);
#if COR_FEATURE_TYPE_INDEX
    corDbTypeIndexReplace(storeP, oldP, newP);
#endif
#if COR_FEATURE_DB_INDEXES
    corDbValueIndexReplace(storeP, oldP, newP);
#endif
    return;
  }

  CorNode* nextP = oldP->next;

  //
  // The swapped entity's own entry names its predecessor, which does not change. The successor's
  // entry names oldP - found while oldP is still linked (idCompare reads through it), and names newP
  // once newP is in its place.
  //
  const char*      nextId    = (nextP != NULL)  ? corDbEntityId(nextP)     : NULL;
  CorHashListItem* nextItemP = (nextId != NULL) ? entryOf(storeP, nextId) : NULL;

  newP->next = nextP;
  oldP->next = NULL;

  if (prevEntityP == entities)
    entities->value.head = newP;
  else
    prevEntityP->next = newP;

  if (entities->value.tail == oldP)
    entities->value.tail = newP;

  if (nextItemP != NULL)
    nextItemP->data = newP;

#if COR_FEATURE_TYPE_INDEX
  corDbTypeIndexReplace(storeP, oldP, newP);         // newP in place: its types' lists see it where oldP was
#endif
#if COR_FEATURE_DB_INDEXES
  corDbValueIndexReplace(storeP, oldP, newP);        // newP has oldP's place
#endif

  indexCheck(storeP, newP,  "replace");
  indexCheck(storeP, nextP, "replace");
}



// -----------------------------------------------------------------------------
//
// corDbIndexLookup -
//
CorNode* corDbIndexLookup(CorDbStore* storeP, const char* entityId)
{
  if ((storeP == NULL) || (entityId == NULL))
    return NULL;

  if (storeP->idToPrevEntity == NULL)                // no table: no entity yet, or there was no memory for one
  {
    for (CorNode* eP = storeP->entities->value.head; eP != NULL; eP = eP->next)
    {
      const char* id = corDbEntityId(eP);

      if ((id != NULL) && (strcmp(id, entityId) == 0))
        return eP;
    }

    return NULL;
  }

  CorNode* prevEntityP = tableLookup(storeP, entityId);

  return (prevEntityP != NULL) ? entityAfter(prevEntityP) : NULL;
}



// -----------------------------------------------------------------------------
//
// corDbIndexPrev - the entity before this one in the store's list, or NULL (it is the first)
//
// The index holds exactly that - an entity's predecessor - so it is one hash lookup. For walking the
// store backwards (a page before a position - DbQueryFilter.seekBefore).
//
CorNode* corDbIndexPrev(CorDbStore* storeP, CorNode* entityP)
{
  const char* id = (entityP != NULL) ? corDbEntityId(entityP) : NULL;

  if ((storeP == NULL) || (id == NULL))
    return NULL;

  if (storeP->idToPrevEntity == NULL)
  {
    CorNode* prevP = NULL;

    for (CorNode* eP = storeP->entities->value.head; (eP != NULL) && (eP != entityP); eP = eP->next)
      prevP = eP;

    return prevP;
  }

  CorNode* prevEntityP = tableLookup(storeP, id);

  return ((prevEntityP == NULL) || (prevEntityP->type == CorArray)) ? NULL : prevEntityP;
}



// -----------------------------------------------------------------------------
//
// corDbIndexChanged -
//
void corDbIndexChanged(CorDbStore* storeP, CorNode* entityP, const char** namesV, int namesN)
{
  if ((storeP == NULL) || (entityP == NULL))
    return;

  bool retyped = true;                               // without the type index: not known

#if COR_FEATURE_TYPE_INDEX
  retyped = corDbTypeIndexRetype(storeP, entityP);
#endif
#if COR_FEATURE_DB_INDEXES
  corDbValueIndexChanged(storeP, entityP, namesV, namesN, retyped);
#else
  (void) namesV;
  (void) namesN;
  (void) retyped;
#endif
}
