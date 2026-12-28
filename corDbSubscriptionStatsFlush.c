//
// FILE            corDbSubscriptionStatsFlush.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <stdbool.h>                                  // bool
#include <string.h>                                   // strcmp

#include "corTree/CorNode.h"                          // CorNode
#include "corTree/corTreeBuilder.h"                   // corTreeObject, corTreeInteger, corTreeChildAdd
#include "corTree/corTreeFree.h"                      // corTreeFree
#include "corTree/corTreeLookup.h"                    // corTreeLookup
#include "db/DbDriver.h"                              // DB_OK, DB_NOT_FOUND, DB_ERR
#include "corDB/corDbLog.h"                           // CorDbLogSubPut
#include "corDB/corDbPersist.h"                       // corDbPersistAppend
#include "corDB/corDbStore.h"                         // COR_DB_WRITE, corDbSubscriptions, corDbRegistrations
#include "corDB/corDbSubscriptionStatsFlush.h"        // Own interface



// -----------------------------------------------------------------------------
//
// Stat - one integer member of a subscription's or a registration's statistics: 'value' is added to it, or it is set to it;
// with value 0 the member is left alone
//
typedef struct Stat
{
  const char*  name;
  long long    value;
  bool         add;
} Stat;



// -----------------------------------------------------------------------------
//
// statsSet - all of 'statV' into 'objectP', the members not there made; false: out of memory, and nothing is changed
//
static bool statsSet(CorNode* objectP, const Stat* statV, int stats)
{
  CorNode* newV[5];
  int      ix;

  for (ix = 0; ix < stats; ix++)
  {
    newV[ix] = NULL;

    if ((statV[ix].value == 0) || (corTreeLookup(objectP, statV[ix].name) != NULL))
      continue;

    newV[ix] = corTreeInteger(NULL, statV[ix].name, 0);
    if (newV[ix] == NULL)
    {
      while (--ix >= 0)
      {
        if (newV[ix] != NULL)
          corTreeFree(newV[ix]);
      }
      return false;
    }
  }

  for (ix = 0; ix < stats; ix++)
  {
    if (statV[ix].value == 0)
      continue;

    if (newV[ix] != NULL)
      corTreeChildAdd(objectP, newV[ix]);

    CorNode* nP = corTreeLookup(objectP, statV[ix].name);

    if (nP->type != CorInt)                           // not an integer - taken over
    {
      nP->type    = CorInt;
      nP->value.i = 0;
    }

    nP->value.i = (statV[ix].add ? nP->value.i : 0) + statV[ix].value;
  }

  return true;
}



// -----------------------------------------------------------------------------
//
// corDbSubscriptionStatsFlush -
//
int corDbSubscriptionStatsFlush(Tenant* tenantP, const char* subId, int deltaSent, int deltaFailed, uint64_t lastNotification, uint64_t lastSuccess, uint64_t lastFailure)
{
  if (corDbStoreWriteRefused(tenantP) == true)          // the broker is paused: nothing is touched
    return DB_ERR;

  if ((deltaSent == 0) && (deltaFailed == 0) && (lastNotification == 0) && (lastSuccess == 0) && (lastFailure == 0))
    return DB_OK;

  COR_DB_WRITE(tenantP);

  if (corDbLockedStore == NULL)
    return DB_ERR;                                     // no store: no log for it, or no memory

  CorNode* subscriptions = corDbSubscriptions(tenantP);
  CorNode* subP          = NULL;

  for (CorNode* sP = (subscriptions != NULL) ? subscriptions->value.head : NULL; sP != NULL; sP = sP->next)
  {
    CorNode* idP = corTreeLookup(sP, "id");

    if ((idP != NULL) && (idP->type == CorString) && (strcmp(idP->value.s, subId) == 0))
    {
      subP = sP;
      break;
    }
  }

  if (subP == NULL)
    return DB_NOT_FOUND;

  const Stat statV[5] =
  {
    { "timesSent",        deltaSent,                    true  },
    { "timesFailed",      deltaFailed,                  true  },
    { "lastNotification", (long long) lastNotification, false },
    { "lastSuccess",      (long long) lastSuccess,      false },
    { "lastFailure",      (long long) lastFailure,      false }
  };
  CorNode* notifP = corTreeLookup(subP, "notification");
  bool     found  = (notifP != NULL) && (notifP->type == CorObject);

  if (found == false)
    notifP = corTreeObject(NULL, "notification");

  if ((notifP == NULL) || (statsSet(notifP, statV, 5) == false))
  {
    if ((notifP != NULL) && (found == false))
      corTreeFree(notifP);
    return DB_ERR;
  }

  if (found == false)
    corTreeChildAdd(subP, notifP);

  corDbPersistAppend(corDbLockedStore->persistP, CorDbLogSubPut, subP);

  return DB_OK;
}



// -----------------------------------------------------------------------------
//
// corDbRegistrationStatsFlush -
//
int corDbRegistrationStatsFlush(Tenant* tenantP, const char* regId, int deltaSent, int deltaFailed, uint64_t lastNotification, uint64_t lastSuccess, uint64_t lastFailure)
{
  (void) lastNotification;                            // a registration has none

  if (corDbStoreWriteRefused(tenantP) == true)          // the broker is paused: nothing is touched
    return DB_ERR;

  if ((deltaSent == 0) && (deltaFailed == 0) && (lastSuccess == 0) && (lastFailure == 0))
    return DB_OK;

  COR_DB_WRITE(tenantP);

  if (corDbLockedStore == NULL)
    return DB_ERR;                                     // no store: no log for it, or no memory

  CorNode* registrations = corDbRegistrations(tenantP);
  CorNode* regP          = NULL;

  for (CorNode* rP = (registrations != NULL) ? registrations->value.head : NULL; rP != NULL; rP = rP->next)
  {
    CorNode* idP = corTreeLookup(rP, "id");

    if ((idP != NULL) && (idP->type == CorString) && (strcmp(idP->value.s, regId) == 0))
    {
      regP = rP;
      break;
    }
  }

  if (regP == NULL)
    return DB_NOT_FOUND;

  const Stat statV[4] =
  {
    { "timesSent",   deltaSent,               true  },
    { "timesFailed", deltaFailed,             true  },
    { "lastSuccess", (long long) lastSuccess, false },
    { "lastFailure", (long long) lastFailure, false }
  };

  if (statsSet(regP, statV, 4) == false)
    return DB_ERR;

  corDbPersistAppend(corDbLockedStore->persistP, CorDbLogRegPut, regP);

  return DB_OK;
}
