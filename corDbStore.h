#ifndef CORDB_CORDBSTORE_H_
#define CORDB_CORDBSTORE_H_

//
// FILE            corDbStore.h
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <pthread.h>                                 // pthread_rwlock_t
#include <stdbool.h>                                 // bool

#include "corTree/CorNode.h"                         // CorNode

#include "db/Tenant.h"                               // Tenant



// -----------------------------------------------------------------------------
//
// CorDbStore - one tenant's data, and the lock that guards it
//
// The tree is an object with three array children:
//   { "entities": [...], "subscriptions": [...], "registrations": [...] }
//
// Stored in tenant->pluginData. Created lazily on first access.
//
// THE LOCK IS NOT OPTIONAL. CorNode is built on linked lists and every write
// relinks pointers - in the entity array, and in the child list of the entity
// being changed. Two threads doing that at once do not produce "one of the two
// values", they produce a corrupted list. Measured, before this existed: twenty
// concurrent PATCHes killed the broker with `malloc(): unaligned tcache chunk
// detected`, reproducibly, while ONE connection served 30 433 req/s happily.
//
// A READ-WRITE lock rather than a mutex, because the common case is reads and
// they can all run at once: a query walks the store and clones what it returns,
// which needs the tree to hold still but not to be private. Writers take it
// exclusively, and a write is microseconds - the store is RAM.
//
// Per tenant, because a request is always on exactly one tenant. No request
// needs two of these, so there is no lock-ordering question to get wrong.
//
typedef struct CorDbStore
{
  CorNode*            tree;
  pthread_rwlock_t    lock;

  CorNode*            entities;                     // the "entities" array in 'tree' - and the first entity's predecessor

  //
  // ⭐ entity id -> the entity's PREDECESSOR in 'entities' (the array itself for the first), NOT the
  // entity: unlinking needs the node before, and this makes it O(1) at no extra byte. Only
  // corDbIndex.c touches it, and nobody outside sees a predecessor - see corDbIndex.c and .h.
  // Guarded by the same lock as the tree, because it changes exactly when the tree does.
  //
  struct CorHashTable*  idToPrevEntity;
  int                 idxSlots;
  int                 idxCount;

  //
  // A growth in progress: the table before it, and how many of its slots have been moved into
  // idToPrevEntity. Moved a few slots per write (corDbIndex.c, indexMigrate), never all at once.
  //
  struct CorHashTable*  idxOld;
  int                 idxOldMoved;

  //
  // The document store's id indexes, one per collection (corDbDocIndex.c) - same lock, same reason
  //
  struct CorDbDocIndex* docIndexes;

  //
  // The tenant's log (corDbPersist.h) - NULL without --dbDir. A write appends its effect to it before
  // the lock goes: lock order is log order.
  //
  struct CorDbPersist*  persistP;

#if COR_FEATURE_TYPE_INDEX
  //
  // The type index (corDbTypeIndex.h): every type's entities, in the store's order. NULL until the first
  // query that can use it builds it - under the READ lock, so the build is serialised by typeIndexMutex and
  // the pointer published once the index is whole. Changed by writers, under the write lock.
  //
  struct CorDbTypeIndex*  typeIndexP;
  pthread_mutex_t         typeIndexMutex;
#endif

#if COR_FEATURE_DB_INDEXES
  //
  // The value indexes of the declared indexes that cover the tenant (corDbValueIndex.h). NULL until the
  // first query that can use them builds them - under the READ lock, so the build is serialised by
  // valueIndexMutex and the pointer published once the index is whole. Changed by writers, under the write
  // lock; dropped when the declarations change.
  //
  struct CorDbValueIndex*  valueIndexP;
  pthread_mutex_t          valueIndexMutex;
#endif

  //
  // A snapshot in progress (corDbPersist.c): the next entity it encodes. A snapshot reads the store
  // in slices, under the READ lock, and writers run between them - so a writer that takes this entity
  // out of the list or swaps it moves the cursor on (corDbIndexUnlink, corDbIndexReplace), under the
  // write lock. NULL: no snapshot.
  //
  CorNode*            snapCursor;

  //
  // The writers waiting for 'lock' (corDbStoreWrite): between two slices, a snapshot lets them in
  // before it takes the read lock again (corDbPersist.c, snapshot)
  //
  int                 writersWaiting;

  //
  // The tenant's temporal history (corDbHistory.h) - NULL without `--troe corDB`. Written by the
  // same write sites, under the same lock: current state overwrites, history appends.
  //
  struct CorDbHistory*  historyP;

  //
  // History is applied AFTER the write lock: a write enqueues its items under the lock (lock order is
  // history order), and whoever releases the lock drains the queue under histMutex - index inserts and
  // log appends no longer held the tenant's writers up (the write lock was the limit, measured).
  // histQMutex guards the queue only (held for a link); histMutex the history index and the draining.
  //
  pthread_mutex_t       histQMutex;
  pthread_mutex_t       histMutex;
  struct CorDbHistItem* histQHead;
  struct CorDbHistItem* histQTail;
  bool                  histDraining;                // a drain has taken the queue and is not through with it (corDbHistoryPending)

  //
  // A DROPPED store (corDbTenantDrop): emptied, its log dropped, and forgotten by its tenant - but not
  // freed. A request that took it before the drop may still hold its lock or wait for it, and the drop
  // cannot know. So it goes on the retired list (corDbStoreRetire), with its log's node (droppedPersistP,
  // the flusher's list still links it), and is freed when the broker RELEASES the tenant
  // (corDbTenantRelease) - which the broker does only once nothing can reach the tenant any more: for a
  // Snapshot's tenant, at the snapshot's last unpin. Under retiredMutex (corDbStore.c).
  //
  Tenant*               retiredOwnerP;
  struct CorDbStore*    retiredNext;
  struct CorDbPersist*  droppedPersistP;
} CorDbStore;



// -----------------------------------------------------------------------------
//
// corDbStoreOf - the tenant's store, created on first use
//
extern CorDbStore* corDbStoreOf(Tenant* tenantP);



// -----------------------------------------------------------------------------
//
// corDbStoreRead / corDbStoreWrite / corDbStoreUnlock
//
// Take the lock and hand back the store. The macros below are what callers use;
// these exist because __attribute__((cleanup)) needs a function to call.
//
// corDbStoreUnlock is also where a write with --dbSync request waits for its records to be on the
// disk - after the lock is released, so no other writer waits for the disk with it - and where a write
// that could not be kept (its record not logged, or with --dbSync request not synced) has the request
// answered 503 (corRestProblemLate).
//
extern CorDbStore* corDbStoreRead(Tenant* tenantP);
extern CorDbStore* corDbStoreWrite(Tenant* tenantP);
extern void        corDbStoreUnlock(CorDbStore** storePP);



// -----------------------------------------------------------------------------
//
// corDbStoreKeep - the wait and the 503 of corDbStoreUnlock, for a write under another lock than the store's: the temporal
// API's (corDbTroeWrite.c), its lock released
//
extern void        corDbStoreKeep(void);



// -----------------------------------------------------------------------------
//
// corDbStoreWriteRefused - is a write to the tenant's store refused: the broker is paused (corDbPersistPaused)
//
// The first thing every write does - before it allocates or locks anything:
//
//   if (corDbStoreWriteRefused(tenantP) == true)
//     return DB_ERR;
//
// True: refused, and the request answered 503 PersistenceUnavailable (corRestProblemLate). A store
// with no log (a Snapshot's) is never refused. Not paused: one atomic load.
//
extern bool        corDbStoreWriteRefused(Tenant* tenantP);



// -----------------------------------------------------------------------------
//
// COR_DB_READ / COR_DB_WRITE - lock for the rest of this scope
//
// One line at the top of a function, and the unlock happens on EVERY exit path,
// including the early returns. That matters more than it looks: these functions
// have two to five returns each and there are two dozen of them, so unlocking
// by hand is some seventy chances to leak a lock - and a leaked write lock is a
// broker that hangs on its next request, which a SEQUENTIAL test suite would
// never notice. The same blind spot that let the corruption in.
//
// GCC/clang cleanup attribute. The whole stack builds with gcc and -Werror.
//
// NOT recursive. A function holding one of these must not call another that
// takes one - corDbEntityMerge calling corDbEntityChangesApply would deadlock,
// which is why the entry points that are ALSO called internally are split into
// a locking shell and an unlocked `...Locked` body.
//
#define COR_DB_READ(tenantP)                                                 \
  CorDbStore* corDbLockedStore __attribute__((cleanup(corDbStoreUnlock))) =  \
    corDbStoreRead(tenantP);                                                 \
  (void) corDbLockedStore

#define COR_DB_WRITE(tenantP)                                                \
  CorDbStore* corDbLockedStore __attribute__((cleanup(corDbStoreUnlock))) =  \
    corDbStoreWrite(tenantP);                                                \
  (void) corDbLockedStore



// -----------------------------------------------------------------------------
//
// corDbTenantStore - the per-tenant CorNode tree
//
extern CorNode* corDbTenantStore(Tenant* tenantP);



// -----------------------------------------------------------------------------
//
// corDbEntities / corDbSubscriptions / corDbRegistrations - the three arrays
//
extern CorNode* corDbEntities(Tenant* tenantP);
extern CorNode* corDbSubscriptions(Tenant* tenantP);
extern CorNode* corDbRegistrations(Tenant* tenantP);



// -----------------------------------------------------------------------------
//
// corDbStoreDocs - a collection of the document store (DbDriver doc*), made on its first use if 'create'
//
// The caller holds the store's lock - a write lock to create. NULL: no such collection yet.
//
extern CorNode* corDbStoreDocs(CorDbStore* storeP, const char* collection, bool create);



// -----------------------------------------------------------------------------
//
// corDbStoreFree - a store's memory: its tree, its index, its history, its locks, the struct
//
// Nobody may hold it, wait for its lock or reach it any more - not its log either: the caller has closed
// or dropped that (corDbPersistRelease / corDbPersistDrop) and released its node.
//
extern void corDbStoreFree(CorDbStore* storeP);



// -----------------------------------------------------------------------------
//
// corDbStoreRetire - a dropped store put aside until its tenant is released (see retiredOwnerP above)
//
extern void corDbStoreRetire(Tenant* tenantP, CorDbStore* storeP);



// -----------------------------------------------------------------------------
//
// corDbStoreRetiredRelease - the tenant's retired stores freed, their log nodes with them
//
extern void corDbStoreRetiredRelease(Tenant* tenantP);



// -----------------------------------------------------------------------------
//
// corDbStoreRetiredFreeAll - at a stop, after corDbPersistClose (which freed every log node): what is
// still retired - a tenant dropped and never released - freed
//
extern void corDbStoreRetiredFreeAll(void);

#endif  // CORDB_CORDBSTORE_H_
