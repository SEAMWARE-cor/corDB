//
// FILE            corDbHistoryWrite.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <stdbool.h>                                   // bool
#include <stdint.h>                                    // uint64_t
#include <stdlib.h>                                    // free, realloc
#include <string.h>                                    // strcmp, strlen, memcpy
#include <time.h>                                      // clock_gettime
#include <pthread.h>                                   // pthread_mutex_*

#include "corLog/corLog.h"                             // COR_E
#include "corBase/corMemory.h"                          // corMalloc, corCalloc, corRealloc
#include "corBase/corTimeIso.h"                         // corTimeIso
#include "corAlloc/CorAlloc.h"                         // CorAlloc
#include "corTree/CorNode.h"                           // CorNode
#include "corTree/corTreeNodeCopy.h"                   // corTreeNodeCopy
#include "corTree/corTreeBuilder.h"                    // corTreeObject, corTreeString, corTreeInteger, corTreeChildAdd
#include "corTree/corTreeArraySort.h"                  // corTreeNodeCompare
#include "corTree/corTreeLookup.h"                     // corTreeLookup

#include "corAlloc/corAlloc.h"                        // corAlloc
#include "corRest/CorRestState.h"                     // corRest
#include "corNgsild/ldTypes.h"                         // ldAttrTypeToString, LdAttrType
#include "corNgsild/CorNgsild.h"                      // corNgsild, ldTimestampHighPrecision
#include "corNgsild/LdVocab.h"                        // LD_VOCAB_SCOPE, LD_VOCAB_EXPIRES_AT
#include "corNgsild/ldEntityMerge.h"                   // LdMergeReport
#include "corNgsild/ldInstanceWritten.h"               // ldInstanceWritten
#include "corNgsild/ldTermId.h"                        // ldTermId
#include "corNgsild/CorTerm.h"                         // CorTerm*

#include "corDB/corDbSysTimes.h"                       // corDbTreeOut, corDbCreatedAt, corDbModifiedAt
#include "corDB/corDbHistory.h"                        // CorDbHistory, corDbHistoryEntity, corDbHistoryInstanceAdd, corDbHistoryEntityEvent
#include "corDB/corDbPersist.h"                        // corDbPersistHistAppend
#include "corDB/corDbStore.h"                          // CorDbStore
#include "corDB/corDbHistoryWrite.h"                   // Own interface



// -----------------------------------------------------------------------------
//
// isAttribute - an entity member that is an Attribute (not id, type, scope, a system timestamp, @...)
//
static bool isAttribute(CorNode* memberP)
{
  if ((memberP->name == NULL) || (memberP->name[0] == '@') || (memberP->type != CorObject))
    return false;

  if (strcmp(memberP->name, "_id") == 0)
    return false;

  switch (ldTermId(memberP))
  {
  case CorTermId:
  case CorTermType:
  case CorTermScope:
  case CorTermCreatedAt:
  case CorTermModifiedAt:
    return false;
  default:
    return true;
  }
}



// -----------------------------------------------------------------------------
//
// corDbHistoryTypeOf - see corDbHistoryWrite.h
//
const char* corDbHistoryTypeOf(CorNode* entityP)
{
  CorNode* typeP = (entityP != NULL) ? corTreeLookup(entityP, "type") : NULL;

  if (typeP == NULL)
    return NULL;
  if (typeP->type == CorString)
    return typeP->value.s;
  if ((typeP->type != CorArray) || (typeP->value.head == NULL))
    return NULL;
  if (typeP->value.head->next == NULL)
    return (typeP->value.head->type == CorString) ? typeP->value.head->value.s : NULL;

  //
  // Several: one string, the names joined by '\n' (corDbHistory.h)
  //
  int len = 0;

  for (CorNode* tP = typeP->value.head; tP != NULL; tP = tP->next)
  {
    if (tP->type == CorString)
      len += (int) strlen(tP->value.s) + 1;
  }

  char* joined = (len > 0) ? (char*) corAlloc(corRest.kallocP, len) : NULL;
  int   at     = 0;

  if (joined == NULL)
    return NULL;

  for (CorNode* tP = typeP->value.head; tP != NULL; tP = tP->next)
  {
    if (tP->type != CorString)
      continue;

    int n = (int) strlen(tP->value.s);

    memcpy(&joined[at], tP->value.s, n);
    joined[at + n] = '\n';
    at            += n + 1;
  }
  joined[at - 1] = 0;                                // the last one's '\n'

  return joined;
}



// -----------------------------------------------------------------------------
//
// timeOf - when the write happened: the entity's modifiedAt (the store's ns); without one (a delete), the request's
// time - the one its notification and the other TRoE drivers carry - and the clock only outside a request
//
static uint64_t timeOf(CorNode* entityP)
{
  int64_t t = (entityP != NULL) ? corDbModifiedAt(entityP, 0) : 0;   // a store entity: left out while it is its createdAt

  if (t > 0)
    return (uint64_t) t;

  if (corRest.requestStartTime != 0)
    return corRest.requestStartTime;

  struct timespec ts;
  clock_gettime(CLOCK_REALTIME, &ts);
  return (uint64_t) ts.tv_sec * 1000000000ULL + (uint64_t) ts.tv_nsec;
}



// -----------------------------------------------------------------------------
//
// HistCtx - the entity a write records history for: what an enqueued item names
//
typedef struct HistCtx
{
  CorDbStore*  storeP;
  const char*  id;
  const char*  type;
} HistCtx;



// -----------------------------------------------------------------------------
//
// CorDbHistItem - one queued piece of history: a record (an instance) or an entity event, owning its
// body and its strings - one malloc, the strings after the struct. Drained by whoever releases the
// write lock next, maybe another request's thread: nothing in it may point into a request's arena.
//
typedef struct CorDbHistItem
{
  struct CorDbHistItem*  next;
  bool                   isEvent;
  char*                  body;                       // a record's: in the item (strings[]); an event's: malloc
  int                    bodyLen;
  uint64_t               observedAtNs;
  uint64_t               createdAtNs;
  uint64_t               modifiedAtNs;
  uint64_t               deletedAtNs;
  uint64_t               atNs;                       // an event's
  const char*            entityId;
  const char*            entityType;                 // NULL: unknown here (a delete)
  const char*            attrName;
  const char*            datasetId;
  const char*            entityOp;
  char                   strings[];
} CorDbHistItem;



// -----------------------------------------------------------------------------
//
// itemNew - an item with copies of its strings and of a record's body (an event's body is its malloc)
//
static CorDbHistItem* itemNew(const char* id, const char* type, const char* attrName, const char* datasetId, const char* entityOp,
                              const char* body, int bodyLen)
{
  const char* sV[5] = { id, type, attrName, datasetId, entityOp };
  int         lenV[5];
  int         total = 0;

  for (int i = 0; i < 5; i++)
  {
    lenV[i] = (sV[i] != NULL) ? (int) strlen(sV[i]) + 1 : 0;
    total  += lenV[i];
  }

  CorDbHistItem* itemP = (CorDbHistItem*) corMalloc(sizeof(CorDbHistItem) + total + ((body != NULL) ? bodyLen : 0));

  if (itemP == NULL)
    return NULL;

  memset(itemP, 0, sizeof(CorDbHistItem));

  const char** dstV[5] = { &itemP->entityId, &itemP->entityType, &itemP->attrName, &itemP->datasetId, &itemP->entityOp };
  char*        p       = itemP->strings;

  for (int i = 0; i < 5; i++)
  {
    if (sV[i] == NULL)
      continue;

    memcpy(p, sV[i], lenV[i]);
    *dstV[i] = p;
    p       += lenV[i];
  }

  if (body != NULL)
  {
    memcpy(p, body, bodyLen);
    itemP->body    = p;
    itemP->bodyLen = bodyLen;
  }

  return itemP;
}



// -----------------------------------------------------------------------------
//
// enqueue - under the tenant's write lock: lock order is history order
//
static __thread CorDbStore* queuedIn = NULL;            // by this thread, since corDbHistoryQueued

static void enqueue(CorDbStore* storeP, CorDbHistItem* itemP)
{
  queuedIn = storeP;
  pthread_mutex_lock(&storeP->histQMutex);

  if (storeP->histQTail != NULL)
    storeP->histQTail->next = itemP;
  else
    __atomic_store_n(&storeP->histQHead, itemP, __ATOMIC_RELEASE);
  storeP->histQTail = itemP;

  pthread_mutex_unlock(&storeP->histQMutex);
}



// -----------------------------------------------------------------------------
//
// corDbHistoryQueued -
//
bool corDbHistoryQueued(CorDbStore* storeP)
{
  if (queuedIn != storeP)
    return false;

  queuedIn = NULL;
  return true;
}



// -----------------------------------------------------------------------------
//
// corDbHistoryDrain - every queued item into the index and the history log, in order
//
// Under histMutex, which also guards the index: the list is taken whole, and a later drainer waits for
// this one - so the items are applied in the order they were queued, whoever drains them.
//
void corDbHistoryDrain(CorDbStore* storeP)
{
  if ((storeP == NULL) || (storeP->historyP == NULL))
    return;

  pthread_mutex_lock(&storeP->histMutex);

  if (storeP->historyP == NULL)                      // the tenant was dropped meanwhile (corDbHistoryDrop)
  {
    pthread_mutex_unlock(&storeP->histMutex);
    return;
  }

  pthread_mutex_lock(&storeP->histQMutex);
  CorDbHistItem* itemP = storeP->histQHead;
  __atomic_store_n(&storeP->histQHead, NULL, __ATOMIC_RELEASE);
  storeP->histQTail = NULL;
  pthread_mutex_unlock(&storeP->histQMutex);

  CorDbHistItem* nextP;

  for (; itemP != NULL; itemP = nextP)
  {
    nextP = itemP->next;

    CorDbHistEntity* eP = corDbHistoryEntity(storeP->historyP, itemP->entityId, itemP->entityType, true);

    if (eP == NULL)
      COR_E("corDB: out of memory for the history of '%s'", itemP->entityId);
    else if (itemP->isEvent)
    {
      if ((itemP->entityType != NULL) && (strcmp(itemP->entityOp, "deleted") != 0))
        corDbHistoryEntityTypes(storeP->historyP, eP, itemP->entityType, true);   // created / replaced: exactly these
      corDbHistoryEntityEventApply(eP, itemP->entityOp, itemP->atNs);
      corDbPersistHistAppend(storeP->persistP, itemP->body, itemP->bodyLen);
    }
    else
    {
      CorDbHistRecord rec;

      memset(&rec, 0, sizeof(rec));
      rec.body         = itemP->body;
      rec.bodyLen      = itemP->bodyLen;
      rec.attrName     = itemP->attrName;
      rec.datasetId    = itemP->datasetId;
      rec.observedAtNs = itemP->observedAtNs;
      rec.createdAtNs  = itemP->createdAtNs;
      rec.modifiedAtNs = itemP->modifiedAtNs;
      rec.deletedAtNs  = itemP->deletedAtNs;

      CorDbInstance* iP = corDbHistoryRecordAdd(storeP->historyP, eP, &rec);

      if (iP == NULL)
        COR_E("corDB: out of memory recording an instance of '%s' of '%s'", itemP->attrName, itemP->entityId);
      else
        corDbPersistHistAppend(storeP->persistP, iP->body, iP->bodyLen);
    }

    if (itemP->isEvent)
      free(itemP->body);
    free(itemP);
  }

  pthread_mutex_unlock(&storeP->histMutex);
}



// -----------------------------------------------------------------------------
//
// corDbHistoryLock -
//
CorDbStore* corDbHistoryLock(Tenant* tenantP)
{
  CorDbStore* storeP = corDbStoreOf(tenantP);

  if ((storeP == NULL) || (storeP->historyP == NULL))
    return NULL;

  corDbHistoryDrain(storeP);
  pthread_mutex_lock(&storeP->histMutex);

  if (storeP->historyP == NULL)                      // the tenant was dropped meanwhile (corDbHistoryDrop)
  {
    pthread_mutex_unlock(&storeP->histMutex);
    return NULL;
  }

  return storeP;
}



// -----------------------------------------------------------------------------
//
// enqueueRecord / enqueueEvent - an encoded record or event, queued (its body handed over)
//
static void enqueueRecord(HistCtx* cP, CorDbHistRecord* recP)
{
  CorDbHistItem* itemP = itemNew(cP->id, cP->type, recP->attrName, recP->datasetId, NULL, recP->body, recP->bodyLen);

  if (itemP == NULL)
  {
    COR_E("corDB: out of memory queueing history of '%s'", cP->id);
    return;
  }

  itemP->observedAtNs = recP->observedAtNs;
  itemP->createdAtNs  = recP->createdAtNs;
  itemP->modifiedAtNs = recP->modifiedAtNs;
  itemP->deletedAtNs  = recP->deletedAtNs;

  enqueue(cP->storeP, itemP);
}

static void enqueueEvent(CorDbStore* storeP, const char* id, const char* type, const char* entityOp, uint64_t atNs, char* body, int bodyLen)
{
  CorDbHistItem* itemP = itemNew(id, type, NULL, NULL, entityOp, NULL, 0);

  if (itemP == NULL)
  {
    COR_E("corDB: out of memory queueing history of '%s'", id);
    free(body);
    return;
  }

  itemP->isEvent = true;
  itemP->body    = body;
  itemP->bodyLen = bodyLen;
  itemP->atNs    = atNs;

  enqueue(storeP, itemP);
}



// -----------------------------------------------------------------------------
//
// entityOf - the context of a write: its store, the entity's id and type
//
static HistCtx* entityOf(CorDbStore* storeP, HistCtx* cP, CorNode* entityP)
{
  CorNode* idP = corTreeLookup(entityP, "id");

  if ((idP == NULL) || (idP->type != CorString))
    return NULL;

  cP->storeP = storeP;
  cP->id     = idP->value.s;
  cP->type   = corDbHistoryTypeOf(entityP);

  return cP;
}



// -----------------------------------------------------------------------------
//
// entityEvent - an entity-level record: the index and the history log
//
static void entityEvent(CorDbStore* storeP, HistCtx* eP, const char* entityOp, uint64_t atNs, CorAlloc* kaP)
{
  CorBinBuffer body;

  if (corDbHistoryEntityEventEncode(eP->id, eP->type, entityOp, atNs, kaP, &body) == false)
  {
    COR_E("corDB: out of memory recording '%s' %s", eP->id, entityOp);
    free(body.buf);
    return;
  }

  enqueueEvent(storeP, eP->id, eP->type, entityOp, atNs, body.buf, body.len);
}



// -----------------------------------------------------------------------------
//
// instanceAppend - one instance: the index and the history log
//
static void instanceAppend(CorDbStore* storeP, HistCtx* eP, const char* attrName, const char* datasetId,
                           CorNode* instanceP, uint64_t deletedAtNs, CorAlloc* kaP)
{
  CorDbHistRecord rec;

  (void) storeP;

  if (corDbHistoryRecordEncode(eP->id, eP->type, attrName, datasetId, instanceP, deletedAtNs, kaP, &rec) == false)
  {
    COR_E("corDB: out of memory recording an instance of '%s' of '%s'", attrName, eP->id);
    return;
  }

  enqueueRecord(eP, &rec);
}



// -----------------------------------------------------------------------------
//
// tombstone - the instance that records a deletion: the deleted instance's kind, the NGSI-LD Null as
// its value, and deletedAt (TS 104-175 clause 5.3.2.5 - "an instance of the Property is recorded with its
// value set to urn:ngsi-ld:null and the deletedAt Temporal Property set")
//
static CorNode* tombstone(CorNode* deletedInstanceP, uint64_t atNs, CorAlloc* kaP)
{
  CorNode* tP    = corTreeObject(kaP, NULL);
  CorNode* typeP = (deletedInstanceP != NULL) ? corTreeLookup(deletedInstanceP, "type") : NULL;

  if (tP == NULL)
    return NULL;

  // The store keeps an attribute's type in the node (CorNode.kind): a stored instance has no "type" member
  if ((deletedInstanceP != NULL) && (deletedInstanceP->kind >= LdAttrProperty) && (deletedInstanceP->kind <= LdAttrTemporalProperty))
    corTreeChildAdd(tP, corTreeString(kaP, "type", ldAttrTypeToString((LdAttrType) deletedInstanceP->kind)));
  else if ((typeP != NULL) && (typeP->type == CorString))
    corTreeChildAdd(tP, corTreeString(kaP, "type", typeP->value.s));

  corTreeChildAdd(tP, corTreeString(kaP, "value", "urn:ngsi-ld:null"));
  corTreeChildAdd(tP, corTreeInteger(kaP, "deletedAt", (long long) atNs));
  corTreeChildAdd(tP, corTreeInteger(kaP, "modifiedAt", (long long) atNs));

  return tP;
}



// -----------------------------------------------------------------------------
//
// scopeInstance - the Scope as its temporal evolution records it: a Property (§ 5.3.2.5) - in current
// state it is a plain member, a string or an array, no instance. Its value member a shallow copy of
// the Scope's node: only read, by the encoder, before the write lock is released.
//
static CorNode* scopeInstance(CorNode* scopeP, uint64_t atNs, bool created, CorAlloc* kaP)
{
  CorNode* iP = corTreeObject(kaP, NULL);
  CorNode* vP = (CorNode*) corAlloc(kaP, sizeof(CorNode));

  if ((iP == NULL) || (vP == NULL))
    return NULL;

  corTreeNodeCopy(vP, scopeP);         // the store's node: a scalar is 32 bytes (CorNode.h)
  vP->name = (char*) "value";
  vP->next = NULL;

  corTreeChildAdd(iP, corTreeString(kaP, "type", "Property"));
  corTreeChildAdd(iP, vP);
  if (created)
    corTreeChildAdd(iP, corTreeInteger(kaP, "createdAt", (long long) atNs));
  corTreeChildAdd(iP, corTreeInteger(kaP, "modifiedAt", (long long) atNs));

  return iP;
}



// -----------------------------------------------------------------------------
//
// scopeEqual - the same Scope: the same string, or arrays of the same strings in the same order
//
static bool scopeEqual(CorNode* aP, CorNode* bP)
{
  if (aP->type != bP->type)
    return false;

  if (aP->type == CorString)
    return strcmp(aP->value.s, bP->value.s) == 0;

  if (aP->type != CorArray)
    return false;

  CorNode* xP = aP->value.head;
  CorNode* yP = bP->value.head;

  for (; (xP != NULL) && (yP != NULL); xP = xP->next, yP = yP->next)
  {
    if ((xP->type != CorString) || (yP->type != CorString) || (strcmp(xP->value.s, yP->value.s) != 0))
      return false;
  }

  return (xP == NULL) && (yP == NULL);
}



// -----------------------------------------------------------------------------
//
// scopeRecord - the Scope's history for a write that took it from oldP to newP (either NULL: absent)
//
static void scopeRecord(CorDbStore* storeP, HistCtx* eP, CorNode* oldP, CorNode* newP, uint64_t atNs, CorAlloc* kaP)
{
  if ((newP != NULL) && ((oldP == NULL) || (scopeEqual(oldP, newP) == false)))
  {
    CorNode* iP = scopeInstance(newP, atNs, (oldP == NULL), kaP);

    if (iP != NULL)
      instanceAppend(storeP, eP, LD_VOCAB_SCOPE, NULL, iP, 0, kaP);
  }
  else if ((newP == NULL) && (oldP != NULL))
  {
    CorNode* iP = scopeInstance(oldP, atNs, false, kaP);
    CorNode* tP = (iP != NULL) ? tombstone(iP, atNs, kaP) : NULL;

    if (tP != NULL)
      instanceAppend(storeP, eP, LD_VOCAB_SCOPE, NULL, tP, atNs, kaP);
  }
}



// -----------------------------------------------------------------------------
//
// expiresAtInstance - the entity's expiresAt as its history records it: an instance of expiresAtHistory, a member
// of its own (in a temporal entity expiresAt stays the spec's DateTime, TS 104-175 § 5.2.4). A Property whose value
// is the DateTime as the entity renders it, observedAt a copy of the write's time - as the Scope's - and createdAt,
// modifiedAt the write's time too: each instance is a value of its own. expiresAtP: the store's epoch nanoseconds;
// NULL: a deletion (value urn:ngsi-ld:null, deletedAt, no observedAt - as every deleted instance).
//
static CorNode* expiresAtInstance(CorNode* expiresAtP, uint64_t atNs, CorAlloc* kaP)
{
  CorNode* iP = corTreeObject(kaP, NULL);

  if (iP == NULL)
    return NULL;

  corTreeChildAdd(iP, corTreeString(kaP, "type", "Property"));

  if (expiresAtP == NULL)
  {
    corTreeChildAdd(iP, corTreeString(kaP, "value", "urn:ngsi-ld:null"));
    corTreeChildAdd(iP, corTreeInteger(kaP, "deletedAt", (long long) atNs));
  }
  else
  {
    char* iso = (char*) corAlloc(kaP, 32);

    if ((iso == NULL) || (expiresAtP->type != CorInt))
      return NULL;

    corTimeIso(expiresAtP->value.i, ldTimestampHighPrecision ? 9 : 6, true, iso);   // as the entity renders it (§ 5.2.2.4)
    corTreeChildAdd(iP, corTreeString(kaP, "value", iso));
    corTreeChildAdd(iP, corTreeInteger(kaP, "observedAt", (long long) atNs));
  }

  corTreeChildAdd(iP, corTreeInteger(kaP, "createdAt",  (long long) atNs));
  corTreeChildAdd(iP, corTreeInteger(kaP, "modifiedAt", (long long) atNs));

  return iP;
}



// -----------------------------------------------------------------------------
//
// expiresAtRecord - the history of the entity's expiresAt for a write that took it from oldP to newP (either NULL:
// absent) - an unchanged one: nothing
//
static void expiresAtRecord(CorDbStore* storeP, HistCtx* eP, CorNode* oldP, CorNode* newP, uint64_t atNs, CorAlloc* kaP)
{
  if ((newP != NULL) && ((oldP == NULL) || (oldP->type != newP->type) || (oldP->value.i != newP->value.i)))
  {
    CorNode* iP = expiresAtInstance(newP, atNs, kaP);

    if (iP != NULL)
      instanceAppend(storeP, eP, "expiresAtHistory", NULL, iP, 0, kaP);
  }
  else if ((newP == NULL) && (oldP != NULL))
  {
    CorNode* iP = expiresAtInstance(NULL, atNs, kaP);

    if (iP != NULL)
      instanceAppend(storeP, eP, "expiresAtHistory", NULL, iP, atNs, kaP);
  }
}



// -----------------------------------------------------------------------------
//
// datasetOf - an instance's datasetId as the store keys it (the member name), NULL for the default
//
static const char* datasetOf(CorNode* instanceP)
{
  if ((instanceP->name == NULL) || (strcmp(instanceP->name, "@none") == 0))
    return NULL;

  return instanceP->name;
}



// -----------------------------------------------------------------------------
//
// allInstances - every instance of an Attribute (the store keys them by datasetId)
//
static void allInstances(CorDbStore* storeP, HistCtx* eP, CorNode* attrP, CorAlloc* kaP)
{
  for (CorNode* instP = attrP->value.head; instP != NULL; instP = instP->next)
  {
    if (instP->type == CorObject)
      instanceAppend(storeP, eP, attrP->name, datasetOf(instP), instP, 0, kaP);
  }
}



// -----------------------------------------------------------------------------
//
// removedInstances - a deletion for each instance of preP that postP lacks (postP NULL: all of them)
//
static void removedInstances(CorDbStore* storeP, HistCtx* eP, const char* attrName, CorNode* preP, CorNode* postP,
                             uint64_t atNs, CorAlloc* kaP)
{
  if ((preP == NULL) || (preP->type != CorObject))
    return;

  for (CorNode* instP = preP->value.head; instP != NULL; instP = instP->next)
  {
    if ((instP->name == NULL) || (instP->type != CorObject))
      continue;

    if ((postP == NULL) || (corTreeLookup(postP, instP->name) == NULL))
    {
      CorNode* tP = tombstone(instP, atNs, kaP);

      if (tP != NULL)
        instanceAppend(storeP, eP, attrName, datasetOf(instP), tP, atNs, kaP);
    }
  }
}



// -----------------------------------------------------------------------------
//
// lookupFrom - a member by name, searched from *cursorPP on and then from the start; *cursorPP left
// after it. Two entities walked with their attributes in the same order (a replace's new and old
// entity, a clone and its original) cost a compare or two per attribute instead of a walk each.
//
static CorNode* lookupFrom(CorNode* containerP, CorNode** cursorPP, const char* name)
{
  if ((containerP == NULL) || (containerP->type != CorObject))
    return NULL;

  CorNode* startP = (*cursorPP != NULL) ? *cursorPP : containerP->value.head;

  for (CorNode* mP = startP; mP != NULL; mP = mP->next)
  {
    if ((mP->name != NULL) && (strcmp(mP->name, name) == 0))
    {
      *cursorPP = mP->next;
      return mP;
    }
  }

  for (CorNode* mP = containerP->value.head; mP != startP; mP = mP->next)
  {
    if ((mP->name != NULL) && (strcmp(mP->name, name) == 0))
    {
      *cursorPP = mP->next;
      return mP;
    }
  }

  return NULL;
}



// -----------------------------------------------------------------------------
//
// modifiedAtOf - an instance's modifiedAt (0: none)
//
static uint64_t modifiedAtOf(CorNode* instanceP)
{
  CorNode* tP = corTreeLookup(instanceP, "modifiedAt");

  return ((tP != NULL) && (tP->type == CorInt) && (tP->value.i > 0)) ? (uint64_t) tP->value.i : 0;
}



// -----------------------------------------------------------------------------
//
// sameModifiedAt - do two instances carry the same modifiedAt
//
static bool sameModifiedAt(CorNode* aP, CorNode* bP)
{
  CorNode* aTP = corTreeLookup(aP, "modifiedAt");
  CorNode* bTP = corTreeLookup(bP, "modifiedAt");

  return (aTP != NULL) && (bTP != NULL) && (aTP->type == CorInt) && (bTP->type == CorInt) && (aTP->value.i == bTP->value.i);
}



// -----------------------------------------------------------------------------
//
// carriedOver - an instance the replace kept, not wrote: the stored one's modifiedAt - unless that is
// this write's own time (atNs). A request stamps all its writes alike, and a batch naming the entity more
// than once writes it once per state (§ 10.3.3.3: each fragment its own): then what the instance holds
// tells. Any other replace pays the time comparison alone
//
static bool carriedOver(CorNode* instP, CorNode* oldInstP, uint64_t atNs)
{
  if ((oldInstP == NULL) || (sameModifiedAt(instP, oldInstP) == false))
    return false;

  if (modifiedAtOf(oldInstP) != atNs)
    return true;

  return (corTreeNodeCompare(instP, oldInstP) == 0);
}



// -----------------------------------------------------------------------------
//
// corDbHistoryPrepare - every instance of every attribute of the entity, encoded (no lock)
//
void corDbHistoryPrepare(CorDbHistPre* preP, CorNode* entityP, const char* entityOp, CorAlloc* kaP)
{
  CorNode* idP = (entityP != NULL) ? corTreeLookup(entityP, "id") : NULL;

  if ((idP == NULL) || (idP->type != CorString))
    return;

  const char* type = corDbHistoryTypeOf(entityP);

  //
  // A replace stores the whole entity, but the instances it did not write are carried over with their
  // modifiedAt and recorded by nobody: encoding them here was 4/5 of a batch update's history cost.
  // Only the instances stamped with the write's own time are prepared; corDbHistoryReplacedPre encodes
  // any other instance that differs from the stored one under the lock.
  //
  bool onlyWritten = (strcmp(entityOp, "replaced") == 0);

  preP->entityOp = entityOp;
  preP->atNs     = timeOf(entityP);
  if (corDbHistoryEntityEventEncode(idP->value.s, type, entityOp, preP->atNs, kaP, &preP->event) == false)
  {
    free(preP->event.buf);
    preP->event.buf = NULL;                          // encoded under the lock instead
    preP->event.len = 0;
  }

  if (corNgsild.troeEntityOnly == true)             // the entity's event only (CorNgsild.h)
    return;

  for (CorNode* attrP = entityP->value.head; attrP != NULL; attrP = attrP->next)
  {
    if (isAttribute(attrP) == false)
      continue;

    for (CorNode* instP = attrP->value.head; instP != NULL; instP = instP->next)
    {
      if (instP->type != CorObject)
        continue;

      if ((onlyWritten == true) && (modifiedAtOf(instP) != preP->atNs))
        continue;

      if (preP->recs == preP->size)
      {
        int              size = (preP->size == 0) ? 8 : preP->size * 2;
        CorDbHistRecord* v    = (CorDbHistRecord*) corRealloc(preP->recV, size * sizeof(CorDbHistRecord));

        if (v == NULL)
        {
          preP->failed = true;                       // what is not prepared is encoded under the lock: see ...Pre
          return;
        }

        preP->recV = v;
        preP->size = size;
      }

      if (corDbHistoryRecordEncode(idP->value.s, type, attrP->name, datasetOf(instP), instP, 0, kaP, &preP->recV[preP->recs]) == true)
        ++preP->recs;
      else
        preP->failed = true;
    }
  }
}



// -----------------------------------------------------------------------------
//
// corDbHistoryPrepareV / corDbHistoryPreVFree - a batch's
//
void corDbHistoryPrepareV(CorDbHistPreV* preVP, CorNode** entityV, int n, const char* entityOp, CorAlloc* kaP)
{
  preVP->v = (CorDbHistPre*) corCalloc((n > 0) ? n : 1, sizeof(CorDbHistPre));
  preVP->n = (preVP->v != NULL) ? n : 0;

  for (int i = 0; i < preVP->n; i++)
  {
    if (entityV[i] != NULL)
      corDbHistoryPrepare(&preVP->v[i], entityV[i], entityOp, kaP);
  }
}

void corDbHistoryPreVFree(CorDbHistPreV* preVP)
{
  for (int i = 0; i < preVP->n; i++)
    corDbHistoryPreFree(&preVP->v[i]);

  free(preVP->v);
  preVP->v = NULL;
  preVP->n = 0;
}



// -----------------------------------------------------------------------------
//
// corDbHistoryPreFree - the bodies no index took over
//
void corDbHistoryPreFree(CorDbHistPre* preP)
{
  free(preP->recV);                                  // the bodies are in the request's arena
  free(preP->event.buf);
  memset(preP, 0, sizeof(*preP));
}



// -----------------------------------------------------------------------------
//
// recordAppend - a prepared record: into the index, then its bytes to the history log
//
static void recordAppend(CorDbStore* storeP, HistCtx* eP, CorDbHistRecord* recP)
{
  (void) storeP;
  enqueueRecord(eP, recP);
}



// -----------------------------------------------------------------------------
//
// preparedEvent - the entity-level record a Pre carries: applied to the index, its bytes logged (encoded
// under the lock when the Pre has none)
//
static void preparedEvent(CorDbStore* storeP, HistCtx* eP, CorDbHistPre* preP, CorAlloc* kaP)
{
  if (preP->event.buf == NULL)
  {
    entityEvent(storeP, eP, (preP->entityOp != NULL) ? preP->entityOp : "created", preP->atNs, kaP);
    return;
  }

  enqueueEvent(storeP, eP->id, eP->type, preP->entityOp, preP->atNs, preP->event.buf, preP->event.len);
  preP->event.buf = NULL;                            // the queue's now
  preP->event.len = 0;
}



// -----------------------------------------------------------------------------
//
// corDbHistoryDeletePrepare / corDbHistoryDeletedPre -
//
void corDbHistoryDeletePrepare(CorDbHistDel* delP, const char* entityId, CorAlloc* kaP)
{
  delP->atNs = timeOf(NULL);

  if (corDbHistoryEntityEventEncode(entityId, NULL, "deleted", delP->atNs, kaP, &delP->event) == false)
  {
    free(delP->event.buf);
    delP->event.buf = NULL;
    delP->event.len = 0;
  }
}

void corDbHistoryDeletedPre(CorDbStore* storeP, CorDbHistDel* delP, const char* entityId)
{
  if ((storeP == NULL) || (storeP->historyP == NULL) || (corNgsild.troeSkip == true))
    return;

  if (delP->event.buf == NULL)                       // not prepared (out of memory): now
  {
    HistCtx ctx = { storeP, entityId, NULL };

    entityEvent(storeP, &ctx, "deleted", (delP->atNs != 0) ? delP->atNs : timeOf(NULL), corRest.kallocP);
    return;
  }

  enqueueEvent(storeP, entityId, NULL, "deleted", delP->atNs, delP->event.buf, delP->event.len);
  delP->event.buf = NULL;                            // the queue's now
  delP->event.len = 0;
}



// -----------------------------------------------------------------------------
//
// corDbHistoryCreatedPre -
//
void corDbHistoryCreatedPre(CorDbStore* storeP, CorDbHistPre* preP, CorNode* entityP, CorAlloc* kaP)
{
  if ((storeP == NULL) || (storeP->historyP == NULL) || (corNgsild.troeSkip == true) || (entityP == NULL))
    return;

  HistCtx ctx; HistCtx* eP = entityOf(storeP, &ctx, entityP);

  if (eP == NULL)
    return;

  preparedEvent(storeP, eP, preP, kaP);

  if (preP->failed == false)
  {
    for (int i = 0; i < preP->recs; i++)
      recordAppend(storeP, eP, &preP->recV[i]);
  }

  if (corNgsild.troeEntityOnly == false)
  {
    for (CorNode* attrP = entityP->value.head; (preP->failed == true) && (attrP != NULL); attrP = attrP->next)
    {
      if (isAttribute(attrP))
        allInstances(storeP, eP, attrP, kaP);
    }

    scopeRecord(storeP, eP, NULL, corTreeLookup(entityP, LD_VOCAB_SCOPE), preP->atNs, kaP);
    expiresAtRecord(storeP, eP, NULL, corTreeLookup(entityP, LD_VOCAB_EXPIRES_AT), preP->atNs, kaP);
  }
}



// -----------------------------------------------------------------------------
//
// preparedOf - is the prepared record this instance's? By its name: the record is of the request's tree, the instance of
// the store's
//
static bool preparedOf(CorDbHistRecord* recP, const char* attrName, CorNode* instanceP)
{
  const char* datasetId = datasetOf(instanceP);

  if ((recP->datasetId == NULL) != (datasetId == NULL))
    return false;

  return (strcmp(recP->attrName, attrName) == 0) && ((datasetId == NULL) || (strcmp(recP->datasetId, datasetId) == 0));
}



// -----------------------------------------------------------------------------
//
// corDbHistoryReplacedPre - as corDbHistoryReplaced, from the prepared records
//
void corDbHistoryReplacedPre(CorDbStore* storeP, CorDbHistPre* preP, CorNode* newEntityP, CorNode* oldEntityP, CorAlloc* kaP)
{
  if ((storeP == NULL) || (storeP->historyP == NULL) || (corNgsild.troeSkip == true) || (newEntityP == NULL))
    return;

  HistCtx ctx; HistCtx* eP = entityOf(storeP, &ctx, newEntityP);

  if (eP == NULL)
    return;

  uint64_t atNs = (preP->atNs != 0) ? preP->atNs : timeOf(newEntityP);

  preparedEvent(storeP, eP, preP, kaP);

  //
  // The entity walked in the order corDbHistoryPrepare walked it: an instance it prepared is the next
  // record. One stamped with this write's time was written by it - recorded, no comparison needed.
  // Any other (carried over, or not prepared: out of memory) is recorded if it differs from the stored
  // one, encoded here.
  //
  int      k       = 0;
  CorNode* oldCurP = NULL;

  for (CorNode* attrP = newEntityP->value.head; attrP != NULL; attrP = attrP->next)
  {
    if (isAttribute(attrP) == false)
      continue;

    CorNode* oldAttrP = (oldEntityP != NULL) ? lookupFrom(oldEntityP, &oldCurP, attrP->name) : NULL;

    for (CorNode* instP = attrP->value.head; instP != NULL; instP = instP->next)
    {
      if (instP->type != CorObject)
        continue;

      CorDbHistRecord* recP = ((k < preP->recs) && preparedOf(&preP->recV[k], attrP->name, instP)) ? &preP->recV[k++] : NULL;

      if ((recP != NULL) && (recP->modifiedAtNs == atNs))
      {
        recordAppend(storeP, eP, recP);
        continue;
      }

      CorNode* oldInstP = ((oldAttrP != NULL) && (instP->name != NULL)) ? corTreeLookup(oldAttrP, instP->name) : NULL;

      if (carriedOver(instP, oldInstP, atNs) == true)
        continue;                                    // carried over, not written

      if (recP != NULL)
        recordAppend(storeP, eP, recP);
      else
        instanceAppend(storeP, eP, attrP->name, datasetOf(instP), instP, 0, kaP);
    }
  }

  scopeRecord(storeP, eP, (oldEntityP != NULL) ? corTreeLookup(oldEntityP, LD_VOCAB_SCOPE) : NULL, corTreeLookup(newEntityP, LD_VOCAB_SCOPE), atNs, kaP);
  expiresAtRecord(storeP, eP, (oldEntityP != NULL) ? corTreeLookup(oldEntityP, LD_VOCAB_EXPIRES_AT) : NULL, corTreeLookup(newEntityP, LD_VOCAB_EXPIRES_AT), atNs, kaP);

  if (oldEntityP == NULL)
    return;

  CorNode* newCurP = NULL;

  for (CorNode* oldAttrP = oldEntityP->value.head; oldAttrP != NULL; oldAttrP = oldAttrP->next)
  {
    if (isAttribute(oldAttrP))
      removedInstances(storeP, eP, oldAttrP->name, oldAttrP, lookupFrom(newEntityP, &newCurP, oldAttrP->name), atNs, kaP);
  }
}



// -----------------------------------------------------------------------------
//
// corDbHistoryCreated -
//
void corDbHistoryCreated(CorDbStore* storeP, CorNode* entityP, CorAlloc* kaP)
{
  if ((storeP == NULL) || (storeP->historyP == NULL) || (corNgsild.troeSkip == true) || (entityP == NULL))
    return;

  HistCtx ctx; HistCtx* eP = entityOf(storeP, &ctx, entityP);

  if (eP == NULL)
    return;

  entityEvent(storeP, eP, "created", timeOf(entityP), kaP);

  if (corNgsild.troeEntityOnly == true)             // the entity's event only (CorNgsild.h)
    return;

  for (CorNode* attrP = entityP->value.head; attrP != NULL; attrP = attrP->next)
  {
    if (isAttribute(attrP))
      allInstances(storeP, eP, attrP, kaP);
  }

  scopeRecord(storeP, eP, NULL, corTreeLookup(entityP, LD_VOCAB_SCOPE), timeOf(entityP), kaP);
  expiresAtRecord(storeP, eP, NULL, corTreeLookup(entityP, LD_VOCAB_EXPIRES_AT), timeOf(entityP), kaP);
}



// -----------------------------------------------------------------------------
//
// corDbHistoryReplaced -
//
void corDbHistoryReplaced(CorDbStore* storeP, CorNode* newEntityP, CorNode* oldEntityP, CorAlloc* kaP)
{
  if ((storeP == NULL) || (storeP->historyP == NULL) || (corNgsild.troeSkip == true) || (newEntityP == NULL))
    return;

  HistCtx ctx; HistCtx* eP = entityOf(storeP, &ctx, newEntityP);

  if (eP == NULL)
    return;

  uint64_t atNs = timeOf(newEntityP);

  entityEvent(storeP, eP, "replaced", atNs, kaP);

  //
  // Every instance the replace WROTE - and a write gives what it writes a new modifiedAt. An instance
  // that kept its modifiedAt was carried over, not written: the store implements an Attribute delete as
  // a replace of the entity without it, and recording the others then doubled their history.
  //
  for (CorNode* attrP = newEntityP->value.head; attrP != NULL; attrP = attrP->next)
  {
    if (isAttribute(attrP) == false)
      continue;

    CorNode* oldAttrP = (oldEntityP != NULL) ? corTreeLookup(oldEntityP, attrP->name) : NULL;

    for (CorNode* instP = attrP->value.head; instP != NULL; instP = instP->next)
    {
      if (instP->type != CorObject)
        continue;

      CorNode* oldInstP = ((oldAttrP != NULL) && (instP->name != NULL)) ? corTreeLookup(oldAttrP, instP->name) : NULL;

      if (carriedOver(instP, oldInstP, atNs) == true)
        continue;

      instanceAppend(storeP, eP, attrP->name, datasetOf(instP), instP, 0, kaP);
    }
  }

  scopeRecord(storeP, eP, (oldEntityP != NULL) ? corTreeLookup(oldEntityP, LD_VOCAB_SCOPE) : NULL, corTreeLookup(newEntityP, LD_VOCAB_SCOPE), atNs, kaP);
  expiresAtRecord(storeP, eP, (oldEntityP != NULL) ? corTreeLookup(oldEntityP, LD_VOCAB_EXPIRES_AT) : NULL, corTreeLookup(newEntityP, LD_VOCAB_EXPIRES_AT), atNs, kaP);

  if (oldEntityP == NULL)
    return;

  for (CorNode* oldAttrP = oldEntityP->value.head; oldAttrP != NULL; oldAttrP = oldAttrP->next)
  {
    if (isAttribute(oldAttrP))
      removedInstances(storeP, eP, oldAttrP->name, oldAttrP, corTreeLookup(newEntityP, oldAttrP->name), atNs, kaP);
  }
}



// -----------------------------------------------------------------------------
//
// corDbHistoryMerged -
//
void corDbHistoryMerged(CorDbStore* storeP, CorNode* liveEntityP, LdMergeReport* reportP, CorAlloc* kaP)
{
  if ((storeP == NULL) || (storeP->historyP == NULL) || (corNgsild.troeSkip == true) || (liveEntityP == NULL) || (reportP == NULL) || (reportP->changes == NULL))
    return;

  if (corNgsild.troeEntityOnly == true)             // no instances; a merge has no entity event (CorNgsild.h)
    return;

  HistCtx ctx; HistCtx* eP = entityOf(storeP, &ctx, liveEntityP);

  if (eP == NULL)
    return;

  uint64_t atNs            = timeOf(liveEntityP);
  int64_t  entityCreatedAt = corDbCreatedAt(liveEntityP, 0);

  for (CorNode* changeP = reportP->changes->value.head; changeP != NULL; changeP = changeP->next)
  {
    CorNode* attrNameP = corTreeLookup(changeP, "attr");

    if ((attrNameP == NULL) || (attrNameP->type != CorString))
      continue;

    const char* attrName = attrNameP->value.s;

    if (strcmp(attrName, LD_VOCAB_SCOPE) == 0)       // a Scope's change: its new value, or its tombstone
    {
      //
      // The report says the Scope changed, not what it was: a stand-in for the old one - never equal to
      // the new one, and all a tombstone needs is that there was one
      //
      CorNode* newScopeP = corTreeLookup(liveEntityP, LD_VOCAB_SCOPE);
      CorNode* wasP      = corTreeString(kaP, NULL, "");

      scopeRecord(storeP, eP, wasP, newScopeP, atNs, kaP);
      continue;
    }

    if (strcmp(attrName, LD_VOCAB_EXPIRES_AT) == 0)  // expiresAt's change: its new value, or its tombstone
    {
      //
      // The report says it changed, not what it was: a stand-in for the old one - never equal to the new one
      //
      CorNode* wasP = corTreeString(kaP, NULL, "");

      expiresAtRecord(storeP, eP, wasP, corTreeLookup(liveEntityP, LD_VOCAB_EXPIRES_AT), atNs, kaP);
      continue;
    }

    CorNode*    preP     = corTreeLookup(changeP, "preValue");
    CorNode*    postP    = corTreeLookup(liveEntityP, attrName);

    //
    // The STORE entity (corDbSysTimes.h): only the changed Attribute is copied out with every time in
    // place - not the whole entity, under the write lock
    //
    if ((postP != NULL) && (postP->type == CorObject))
      postP = corDbTreeOut(kaP, postP, entityCreatedAt);

    //
    // The instances the write reached - ldInstanceWritten, the broker's one answer to "touched" (the one
    // its TRoE events and a subscription watching attr@datasetId get too)
    //
    if ((postP != NULL) && (postP->type == CorObject))
    {
      for (CorNode* instP = postP->value.head; instP != NULL; instP = instP->next)
      {
        if ((instP->name == NULL) || (instP->type != CorObject) || (ldInstanceWritten(preP, postP, instP->name) == false))
          continue;

        instanceAppend(storeP, eP, attrName, datasetOf(instP), instP, 0, kaP);
      }
    }

    removedInstances(storeP, eP, attrName, preP, postP, atNs, kaP);
  }
}



// -----------------------------------------------------------------------------
//
// corDbHistoryDrop - a dropped tenant's history: what is queued thrown away, the history freed
//
void corDbHistoryDrop(CorDbStore* storeP)
{
  if (storeP == NULL)
    return;

  pthread_mutex_lock(&storeP->histMutex);

  pthread_mutex_lock(&storeP->histQMutex);
  CorDbHistItem* itemP = storeP->histQHead;
  __atomic_store_n(&storeP->histQHead, NULL, __ATOMIC_RELEASE);
  storeP->histQTail = NULL;
  pthread_mutex_unlock(&storeP->histQMutex);

  CorDbHistItem* nextP;

  for (; itemP != NULL; itemP = nextP)
  {
    nextP = itemP->next;

    if (itemP->isEvent)
      free(itemP->body);
    free(itemP);
  }

  if (storeP->historyP != NULL)
  {
    corDbHistoryFree(storeP->historyP);
    free(storeP->historyP);
    storeP->historyP = NULL;
  }

  pthread_mutex_unlock(&storeP->histMutex);
}
