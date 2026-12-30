//
// FILE            testBroker.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The broker's part of what corDB.so uses, for tests that run it without a broker: its tenants (coraine's
// src/lib/db/tenant.c) and the stamp of the plugin interface it was built with (shared/dbPluginAbi.c).
//
#include <ctype.h>                                       // tolower
#include <pthread.h>                                     // pthread_mutex_t
#include <stdio.h>                                       // snprintf
#include <stdlib.h>                                      // calloc
#include <string.h>                                      // strlen
#include <strings.h>                                     // strcasecmp

#include "db/DbDriver.h"                                 // DbDriver
#include "db/Tenant.h"                                   // Tenant

#include "dbAbiStamp.h"                                  // DB_ABI_STAMP



const char  coraineDbAbi[] = DB_ABI_STAMP;
DbDriver    db;
Tenant      tenant0        = { .initialized = true };
Tenant*     tenantList     = NULL;

static pthread_mutex_t  tenantMutex = PTHREAD_MUTEX_INITIALIZER;
static char             reservedV[TENANT_RESERVED_MAX][64];
static int              reservedN = 0;



// -----------------------------------------------------------------------------
//
// tenantApiName -
//
const char* tenantApiName(Tenant* tP)
{
  return (tP->liveTenantP != NULL) ? tP->liveTenantP->name : tP->name;
}



// -----------------------------------------------------------------------------
//
// tenantIsReserved -
//
bool tenantIsReserved(const char* name)
{
  for (int ix = 0; (name != NULL) && (ix < reservedN); ix++)
  {
    if (strcasecmp(reservedV[ix], name) == 0)
      return true;
  }

  return false;
}



// -----------------------------------------------------------------------------
//
// tenantReserve - as the broker's: false for the name of an ordinary tenant that is there already
//
bool tenantReserve(const char* name)
{
  if ((name == NULL) || (name[0] == 0) || (strlen(name) >= sizeof(reservedV[0])))
    return false;

  if (tenantIsReserved(name) == true)
    return true;

  for (Tenant* tP = tenantList; tP != NULL; tP = tP->next)
  {
    if (strcasecmp(tP->name, name) == 0)
      return false;
  }

  if (reservedN >= TENANT_RESERVED_MAX)
    return false;

  snprintf(reservedV[reservedN++], sizeof(reservedV[0]), "%s", name);
  return true;
}



// -----------------------------------------------------------------------------
//
// tenantUnreserve -
//
void tenantUnreserve(const char* name)
{
  int kept = 0;

  for (int ix = 0; ix < reservedN; ix++)
  {
    if (strcasecmp(reservedV[ix], name) == 0)
      continue;

    if (kept != ix)
      memcpy(reservedV[kept], reservedV[ix], sizeof(reservedV[0]));
    ++kept;
  }

  reservedN = kept;
}



// -----------------------------------------------------------------------------
//
// tenantGetOrCreate - names are lower case, as the broker makes them
//
Tenant* tenantGetOrCreate(const char* name)
{
  if ((name == NULL) || (name[0] == 0))
    return &tenant0;

  pthread_mutex_lock(&tenantMutex);

  Tenant* tP = tenantList;

  while ((tP != NULL) && (strcasecmp(tP->name, name) != 0))
    tP = tP->next;

  if (tP == NULL)
  {
    tP = calloc(1, sizeof(*tP));

    if (tP != NULL)
    {
      for (int ix = 0; (name[ix] != 0) && (ix < (int) sizeof(tP->name) - 1); ix++)
        tP->name[ix] = tolower((unsigned char) name[ix]);

      snprintf(tP->dbName, sizeof(tP->dbName), "cor-%s", tP->name);
      tP->reserved = tenantIsReserved(name);
      tP->next     = tenantList;

      if ((db.tenantSetup != NULL) && (db.tenantSetup(tP) != 0))
      {
        free(tP);
        tP = NULL;
      }
      else
      {
        tP->initialized = true;
        __atomic_store_n(&tenantList, tP, __ATOMIC_RELEASE);
      }
    }
  }

  pthread_mutex_unlock(&tenantMutex);

  return tP;
}
