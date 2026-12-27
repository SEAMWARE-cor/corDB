#ifndef CORDB_CORDBENTITYRETRIEVE_H_
#define CORDB_CORDBENTITYRETRIEVE_H_

//
// FILE            corDbEntityRetrieve.h
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include "corTree/CorNode.h"                         // CorNode

#include "db/Tenant.h"                                 // Tenant



// -----------------------------------------------------------------------------
//
// corDbEntityRetrieve -
//
extern int corDbEntityRetrieve(Tenant* tenantP, const char* entityId, CorNode** entityPP);



// -----------------------------------------------------------------------------
//
// corDbEntityAttrRetrieve - the entity with one of its attributes
//
extern int corDbEntityAttrRetrieve(Tenant* tenantP, const char* entityId, const char* attrName, CorNode** entityPP);



// -----------------------------------------------------------------------------
//
// corDbEntityTypes - the entity's "type" alone (DbDriver.entityTypes)
//
extern int corDbEntityTypes(Tenant* tenantP, const char* entityId, CorNode** typePP);

#endif  // CORDB_CORDBENTITYRETRIEVE_H_