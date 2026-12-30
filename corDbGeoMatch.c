//
// FILE            corDbGeoMatch.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The shared geoMatch implementation, as corDB uses it.
//
#include <math.h>                                         // isfinite
#include <stdbool.h>                                      // bool
#include <string.h>                                       // strcmp

#include "corTree/CorNode.h"                              // CorNode
#include "corTree/corTreeLookup.h"                        // corTreeLookup

#include "corNgsild/ldAttrTypeDetect.h"                   // ldAttrTypeDetect

#include "shared/geoMatch.h"                              // geoMatch, geoEntityValidateAttrs
#include "corDB/corDbGeoMatch.h"                          // Own interface

void corDbGeoInit(void)                                              { geoMatchInit(); }
void corDbGeoClose(void)                                             { geoMatchClose(); }
bool corDbGeoMatch(CorNode* entityP, DbQueryFilter* filterP, double* distanceP) { return geoMatch(entityP, filterP, distanceP); }



// -----------------------------------------------------------------------------
//
// isPoint - a Point of two or three numbers: there is no invalid one
//
static bool isPoint(CorNode* geojsonP)
{
  CorNode* typeP   = corTreeLookup(geojsonP, "type");
  CorNode* coordsP = corTreeLookup(geojsonP, "coordinates");
  int      n       = 0;

  if ((typeP == NULL) || (typeP->type != CorString) || (strcmp(typeP->value.s, "Point") != 0) || (coordsP == NULL) || (coordsP->type != CorArray))
    return false;

  for (CorNode* nP = coordsP->value.head; nP != NULL; nP = nP->next, n++)
  {
    if ((nP->type != CorInt) && ((nP->type != CorFloat) || (isfinite(nP->value.f) == 0)))
      return false;
  }

  return (n == 2) || (n == 3);
}



// -----------------------------------------------------------------------------
//
// corDbGeoValid - see corDbGeoMatch.h
//
// Every write comes here, and GEOS costs as much as the rest of one: it is asked only if there is a geometry that is not a Point.
//
bool corDbGeoValid(CorNode* entityP, const char** nameV, int nameN)
{
  if ((entityP == NULL) || (entityP->type != CorObject))
    return true;

  for (CorNode* attrP = entityP->value.head; attrP != NULL; attrP = attrP->next)
  {
    if (attrP->type != CorObject)
      continue;

    for (CorNode* instP = attrP->value.head; instP != NULL; instP = instP->next)
    {
      if (instP->type != CorObject)
        continue;

      for (CorNode* memberP = instP->value.head; memberP != NULL; memberP = memberP->next)
      {
        if ((memberP->type != CorObject) || (memberP->name == NULL) || (strcmp(memberP->name, "value") != 0))
          continue;

        if ((ldAttrTypeDetect(instP) == LdAttrGeoProperty) && (isPoint(memberP) == false))
          return geoEntityValidateAttrs(entityP, nameV, nameN);
      }
    }
  }

  return true;
}
