#ifndef CORDB_CORDBENTITYMERGE_H_
#define CORDB_CORDBENTITYMERGE_H_

//
// FILE            corDbEntityMerge.h
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <stdint.h>                                    // int64_t

#include "corTree/CorNode.h"                          // CorNode
#include "corNgsild/ldEntityMerge.h"                   // LdMergeReport

#include "db/Tenant.h"                                 // Tenant

struct CorDbPersist;



// -----------------------------------------------------------------------------
//
// corDbMergePrepare - BEFORE the write lock: what a merge report puts into the store - the members it says changed and, with
// any change, modifiedAt, type and scope - each a malloc clone in the store's form (corDbSysTimes.h), the children of one
// request-arena object. `merged` is the already-merged request-arena tree the report was produced against. NULL: out of
// memory, nothing kept.
//
// corDbMergeApply    - under it: those moved into the live entity (what they replace freed), the deleted ones removed
// corDbMergePrepFree - after it: what was not taken freed
//
// Shared by the single-entity and batch paths.
//
extern CorNode* corDbMergePrepare(CorNode* merged, LdMergeReport* reportP);
extern void     corDbMergeApply(CorNode* live, CorNode* prepP, LdMergeReport* reportP);
extern void     corDbMergePrepFree(CorNode* prepP);



// -----------------------------------------------------------------------------
//
// corDbEntityChangesApply - persist a merged single entity (DB driver entry).
//
// The broker has already merged `mergedEntity` (a request-arena clone) and
// produced `reportP`; this applies the change report to the live stored tree.
//
extern int corDbEntityChangesApply(Tenant* tenantP, const char* entityId,
                                   CorNode* mergedEntity, LdMergeReport* reportP);

// -----------------------------------------------------------------------------
//
// corDbEntityChangesApplyIf - the same, applied only while the stored entity's modifiedAt (its createdAt with none
// stored) is still ifModifiedAt (0: always); DB_CHANGED, nothing applied, when it is not
//
extern int corDbEntityChangesApplyIf(Tenant* tenantP, const char* entityId, CorNode* mergedEntity, LdMergeReport* reportP, int64_t ifModifiedAt);

// -----------------------------------------------------------------------------
//
// corDbPersistMerged - the log record of a merge applied to 'live' (CorDbLogAttrsPut: the attributes
// the report names, not the entity); under the write lock, after corDbMergeApply
//
extern void corDbPersistMerged(struct CorDbPersist* persistP, CorNode* live, LdMergeReport* reportP);



// -----------------------------------------------------------------------------
//
// corDbMergedNames - the members a merge report says changed, plus modifiedAt, type and scope; -1 if
// more than 'max'
//
extern int corDbMergedNames(LdMergeReport* reportP, const char** names, int max);

#endif  // CORDB_CORDBENTITYMERGE_H_