#ifndef CORDB_CORDBGEOMATCH_H_
#define CORDB_CORDBGEOMATCH_H_

//
// FILE            corDbGeoMatch.h
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <stdbool.h>

#include "corTree/CorNode.h"
#include "db/DbQueryFilter.h"



// -----------------------------------------------------------------------------
//
// corDbGeoInit - initialize GEOS (call once at plugin init)
//
extern void corDbGeoInit(void);



// -----------------------------------------------------------------------------
//
// corDbGeoClose - release GEOS resources
//
extern void corDbGeoClose(void);



// -----------------------------------------------------------------------------
//
// corDbGeoMatch - check if an entity matches a geo-query filter
//
// Returns true if the entity matches (or no geo filter is set).
// For "near" queries, *distanceP is set to the haversine distance in meters.
//
extern bool corDbGeoMatch(CorNode* entityP, DbQueryFilter* filterP, double* distanceP);



// -----------------------------------------------------------------------------
//
// corDbGeoValid - true if every GeoProperty value of the attributes named in nameV (nameN of them; -1: of every attribute) is a
//                 geometry that a 2dsphere index would take
//
extern bool corDbGeoValid(CorNode* entityP, const char** nameV, int nameN);

#endif  // CORDB_CORDBGEOMATCH_H_