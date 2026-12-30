//
// FILE            ramDbRegister.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// "ramDB" troe plugin (--troe ramDB) — an in-memory ring of the broker's TRoE events: the most recent
// N, nothing on disk. Today for dev/test (the functests assert the broker's TRoE event contract through
// it); the seed of a short-term history (STH) - RAM only, "the last X".
//
// Captures the most recent N events. The ring is global to the broker
// process (shared across worker threads); access is mutex-guarded so a
// concurrent dump-and-write doesn't tear.
//
// The admin route /admin/troe/dump invokes troe.dumpInfo to render the
// current ring contents as a JSON array. Functests use it to assert
// that a write produced the expected TRoE events.
//
#define PLUGIN_VERSION "0.1.0"

#define RING_SIZE 256

#include <stddef.h>                                       // NULL
#include <string.h>                                       // memset, memcpy, strlen
#include <pthread.h>                                      // pthread_mutex_*
#include <stdlib.h>                                       // malloc, free

#include "corLog/corLog.h"                                // COR_E
#include "corAlloc/CorAlloc.h"                            // CorAlloc
#include "corTree/corTreeBuilder.h"                       // corTreeArray, corTreeObject, corTreeString, corTreeInteger, corTreeChildAdd
#include "corTree/CorNode.h"                              // CorNode

#include "troe/TroeDriver.h"                              // TroeDriver
#include "shared/dbPluginAbi.h"                          // dbPluginAbiBrokerCheck



// -----------------------------------------------------------------------------
//
// Captured event - simplified copy-out of TroeEvent.
//
// We don't keep the original TroeEvent because its allocator is
// per-request and gets reset. The strings are copied into one malloc, freed when
// the slot is written again.
//
typedef struct
{
  bool         used;
  TroeOp       op;
  uint64_t     modifiedAtNs;
  char*        strings;         // malloc: the four below point into it
  const char*  entityId;
  const char*  entityType;
  const char*  attrName;        // NULL for entity-level
  const char*  datasetId;       // may be NULL
  // Snapshots aren't kept here in the first cut — the plugin captures the
  // metadata that's cheap and observable. Adding cloned snapshots is a
  // follow-up if functests need them.
} CapturedEvent;



// -----------------------------------------------------------------------------
//
// Ring state — protected by corDbTroeMutex.
//
static CapturedEvent     ring[RING_SIZE];
static int               ringHead  = 0;     // next slot to write
static int               ringCount = 0;     // number of valid entries (0..RING_SIZE)
static pthread_mutex_t   corDbTroeMutex = PTHREAD_MUTEX_INITIALIZER;



// -----------------------------------------------------------------------------
//
// corDbTroeInit / corDbTroeClose -
//
static int corDbTroeInit(void)
{
  return TROE_OK;
}

static void corDbTroeClose(void)
{
  pthread_mutex_lock(&corDbTroeMutex);

  for (int ix = 0; ix < RING_SIZE; ix++)
  {
    if (ring[ix].strings != NULL)
      free(ring[ix].strings);
  }

  memset(ring, 0, sizeof(ring));
  ringHead  = 0;
  ringCount = 0;

  pthread_mutex_unlock(&corDbTroeMutex);
}



// -----------------------------------------------------------------------------
//
// captureEvent - copy the event into the ring under mutex.
//
static void captureEvent(const TroeEvent* evP)
{
  const char* sV[4]   = { evP->entityId, evP->entityType, evP->attrName, evP->datasetId };
  size_t      lenV[4] = { 0, 0, 0, 0 };
  size_t      total   = 0;
  const char* outV[4] = { NULL, NULL, NULL, NULL };

  for (int i = 0; i < 4; i++)
  {
    lenV[i]  = (sV[i] != NULL) ? strlen(sV[i]) + 1 : 0;
    total   += lenV[i];
  }

  char* strings = (total > 0) ? (char*) malloc(total) : NULL;
  char* p       = strings;

  if ((strings == NULL) && (total > 0))
    COR_E("ramDB: out of memory for the names of an event");

  for (int i = 0; (i < 4) && (strings != NULL); i++)
  {
    if (sV[i] == NULL)
      continue;

    memcpy(p, sV[i], lenV[i]);
    outV[i] = p;
    p      += lenV[i];
  }

  pthread_mutex_lock(&corDbTroeMutex);

  CapturedEvent* slot = &ring[ringHead];
  char*          oldP = slot->strings;

  memset(slot, 0, sizeof(*slot));

  slot->used         = true;
  slot->op           = evP->op;
  slot->modifiedAtNs = evP->modifiedAtNs;
  slot->strings      = strings;
  slot->entityId     = outV[0];
  slot->entityType   = outV[1];
  slot->attrName     = outV[2];
  slot->datasetId    = outV[3];

  ringHead = (ringHead + 1) % RING_SIZE;
  if (ringCount < RING_SIZE) ringCount++;

  pthread_mutex_unlock(&corDbTroeMutex);

  if (oldP != NULL)
    free(oldP);
}



static int corDbTroeEntityEvent(const TroeEvent* evP) { captureEvent(evP); return TROE_OK; }
static int corDbTroeAttrEvent  (const TroeEvent* evP) { captureEvent(evP); return TROE_OK; }



// -----------------------------------------------------------------------------
//
// opName -
//
static const char* opName(TroeOp op)
{
  switch (op)
  {
    case TroeOpEntityCreated:  return "entityCreated";
    case TroeOpEntityReplaced: return "entityReplaced";
    case TroeOpEntityDeleted:  return "entityDeleted";
    case TroeOpAttrCreated:    return "attrCreated";
    case TroeOpAttrModified:   return "attrModified";
    case TroeOpAttrReplaced:   return "attrReplaced";
    case TroeOpAttrDeleted:    return "attrDeleted";
  }
  return "unknown";
}



// -----------------------------------------------------------------------------
//
// corDbTroeDumpInfo - render the ring contents as a JSON array under root["events"].
//
// Walks the ring oldest→newest. Allocates onto allocP (the caller's
// request arena), so nothing in the produced tree references the
// plugin's own buffer.
//
static void corDbTroeDumpInfo(CorAlloc* allocP, CorNode* root)
{
  CorNode* arr = corTreeArray(allocP, "events");

  pthread_mutex_lock(&corDbTroeMutex);

  // Oldest entry is at (ringHead - ringCount), wrapping. ringCount==RING_SIZE
  // when full → start at ringHead. Otherwise start at 0.
  int start = (ringCount == RING_SIZE) ? ringHead : 0;

  for (int i = 0; i < ringCount; i++)
  {
    int ix = (start + i) % RING_SIZE;
    CapturedEvent* e = &ring[ix];
    if (!e->used) continue;

    CorNode* obj = corTreeObject(allocP, NULL);
    corTreeChildAdd(obj, corTreeString(allocP, "op", opName(e->op)));
    corTreeChildAdd(obj, corTreeInteger(allocP, "modifiedAtNs", (long long) e->modifiedAtNs));
    if (e->entityId   != NULL) corTreeChildAdd(obj, corTreeString(allocP, "entityId", e->entityId));
    if (e->entityType != NULL) corTreeChildAdd(obj, corTreeString(allocP, "entityType", e->entityType));
    if (e->attrName   != NULL) corTreeChildAdd(obj, corTreeString(allocP, "attrName", e->attrName));
    if (e->datasetId  != NULL) corTreeChildAdd(obj, corTreeString(allocP, "datasetId", e->datasetId));

    corTreeChildAdd(arr, obj);
  }

  pthread_mutex_unlock(&corDbTroeMutex);

  corTreeChildAdd(root, arr);
}



// -----------------------------------------------------------------------------
//
// troeRegister -
//
void troeRegister(TroeDriver* driverP)
{
  dbPluginAbiBrokerCheck("TRoE");                     // exits on a broker built against another interface

  driverP->alias        = "ramDB";
  driverP->version      = PLUGIN_VERSION;
  driverP->args         = NULL;
  driverP->init         = corDbTroeInit;
  driverP->close        = corDbTroeClose;
  driverP->tenantSetup  = NULL;
  driverP->migrate      = NULL;
  driverP->entityEvent  = corDbTroeEntityEvent;
  driverP->attrEvent    = corDbTroeAttrEvent;
  driverP->eventList    = NULL;
  driverP->entityTemporalQuery    = NULL;
  driverP->entityTemporalRetrieve = NULL;
  driverP->versionInfo  = NULL;
  driverP->dumpInfo     = corDbTroeDumpInfo;
}
