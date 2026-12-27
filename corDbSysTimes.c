//
// FILE            corDbSysTimes.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <string.h>                                   // strcmp

#include "corTree/CorNode.h"                          // CorNode
#include "corTree/corTreeBuilder.h"                   // corTreeObject, corTreeArray, corTreeInteger, corTreeChildAdd
#include "corTree/corTreeClone.h"                     // corTreeClone, corTreeCloneMarked
#include "corTree/corTreeFree.h"                      // corTreeFree
#include "corTree/corTreeLookup.h"                    // corTreeLookup
#include "corTree/corTreeChildPrepend.h"              // corTreeChildPrepend
#include "corNgsild/CorTerm.h"                        // CorTermCreatedAt, CorTermModifiedAt, CorTermType

#include "corNgsild/ldTypes.h"                         // ldAttrTypeFromString, ldAttrTypeToString, LdAttrNone
#include "corNgsild/ldTermId.h"                        // ldTreeStampCanonical
#include "corDB/corDbSysTimes.h"                      // Own interface



// -----------------------------------------------------------------------------
//
// memberTime - a member's integer value (0: none)
//
static int64_t memberTime(CorNode* nodeP, const char* name)
{
  CorNode* tP = ((nodeP != NULL) && (nodeP->type == CorObject)) ? corTreeLookup(nodeP, name) : NULL;

  return ((tP != NULL) && (tP->type == CorInt)) ? (int64_t) tP->value.i : 0;
}



// -----------------------------------------------------------------------------
//
// isCreatedAt / isModifiedAt - the system timestamp members (integers)
//
static inline bool isCreatedAt(CorNode* mP)
{
  return (mP->type == CorInt) && (mP->name != NULL) && (mP->name[0] == 'c') && (strcmp(mP->name, "createdAt") == 0);
}

static inline bool isModifiedAt(CorNode* mP)
{
  return (mP->type == CorInt) && (mP->name != NULL) && (mP->name[0] == 'm') && (strcmp(mP->name, "modifiedAt") == 0);
}



// -----------------------------------------------------------------------------
//
// frontCreatedAt - a store entity's createdAt member where the store keeps it: first, or second after the
// "id" the id index puts first (corDbIndex.c, idFirst) - NULL when it is not there; *prevPP its predecessor
//
static inline CorNode* frontCreatedAt(CorNode* nodeP, CorNode** prevPP)
{
  CorNode* hP = nodeP->value.head;

  *prevPP = NULL;

  if (hP == NULL)
    return NULL;

  if (isCreatedAt(hP))
    return hP;

  if ((hP->next != NULL) && isCreatedAt(hP->next))
  {
    *prevPP = hP;
    return hP->next;
  }

  return NULL;
}



// -----------------------------------------------------------------------------
//
// headCreatedAt - a store entity's createdAt: at its front (corDbTreeIn puts it there - a hop or two),
// else looked up (an entity stored whole)
//
static inline int64_t headCreatedAt(CorNode* nodeP)
{
  if ((nodeP == NULL) || (nodeP->type != CorObject))
    return 0;

  CorNode* prevP;
  CorNode* cP = frontCreatedAt(nodeP, &prevP);

  return (cP != NULL) ? (int64_t) cP->value.i : memberTime(nodeP, "createdAt");
}



// -----------------------------------------------------------------------------
//
// corDbCreatedAt / corDbModifiedAt -
//
int64_t corDbCreatedAt(CorNode* nodeP, int64_t parentCreatedAt)
{
  int64_t t = headCreatedAt(nodeP);

  return (t == 0) ? parentCreatedAt : t;
}

int64_t corDbModifiedAt(CorNode* nodeP, int64_t parentCreatedAt)
{
  int64_t t = memberTime(nodeP, "modifiedAt");

  return (t == 0) ? corDbCreatedAt(nodeP, parentCreatedAt) : t;
}



// -----------------------------------------------------------------------------
//
// opaque - a member whose content is the user's: a value is never looked into
//
static bool opaque(const char* name)
{
  if (name == NULL)
    return false;

  switch (name[0])
  {
  case 'v': return (strcmp(name, "value") == 0) || (strcmp(name, "vocab") == 0) || (strcmp(name, "valueList") == 0);
  case 'o': return (strcmp(name, "object") == 0) || (strcmp(name, "objectList") == 0);
  case 'j': return (strcmp(name, "json") == 0);
  case 'l': return (strcmp(name, "languageMap") == 0);
  }

  return false;
}






// -----------------------------------------------------------------------------
//
// attrObject - an object below the dataset wrapper that is an attribute instance or a sub-attribute: one
// of the attribute types, or no type
//
static bool attrObject(CorNode* objP)
{
  for (CorNode* mP = objP->value.head; mP != NULL; mP = mP->next)
  {
    if ((mP->name != NULL) && (mP->name[0] == 't') && (strcmp(mP->name, "type") == 0))
      return (mP->type == CorString) && (ldAttrTypeFromString(mP->value.s) != LdAttrNone);
  }

  return true;
}



// -----------------------------------------------------------------------------
//
// INHERIT_C / INHERIT_M - a store object below the entity whose createdAt / modifiedAt is not there: the
// entity's createdAt. CorNode flag bits 0x04 and 0x08 (0x01, 0x02 and 0xF0 are corJsonld's). Store-only:
// an out-copy never carries them, and the log does not keep them - corDbTreeIn sets them again on replay.
// corNgsild's ldEntityAttrsSet knows them: an instance it replaces keeps an inherited createdAt inherited,
// and its report's preValue has every time in place.
//
#define INHERIT_C   0x04
#define INHERIT_M   0x08
#define INHERITS    (INHERIT_C | INHERIT_M)



// -----------------------------------------------------------------------------
//
// timeNode - a createdAt / modifiedAt member (in an out-copy)
//
static CorNode* timeNode(CorAlloc* kaP, bool created, int64_t t)
{
  CorNode* tP = corTreeInteger(kaP, created ? "createdAt" : "modifiedAt", t);

  if (tP != NULL)
    tP->termId = created ? CorTermCreatedAt : CorTermModifiedAt;

  return tP;
}



// -----------------------------------------------------------------------------
//
// treeIn - a tree into the store, one pass, the clone's own: every createdAt / modifiedAt below the entity
// equal to the entity's createdAt left out (the entity is created whole, with one time - an object written
// since keeps its own), and the entity's modifiedAt while it is its createdAt. An object below the entity
// (one with a "type") whose time is not there - left out now, or absent already (a log record) - is
// marked INHERIT_C / INHERIT_M: the out-copy then does not have to look.
//
static CorNode* treeIn(CorNode* srcP, int64_t entityCreatedAt, bool inValue, int level)
{
  CorNode* nodeP = (srcP->type == CorObject) ? corTreeObject(NULL, srcP->name) : corTreeArray(NULL, srcP->name);

  if (nodeP == NULL)
    return NULL;

  nodeP->flags  = srcP->flags & ~INHERITS;
  nodeP->termId = srcP->termId;

  //
  // Below the dataset wrapper, an object whose "type" is not an attribute type (a ServiceDescription, the
  // JSON Schemas in it - "type": "object", "integer") is no attribute: itself and all it holds stored as
  // they are. A "has a type" test alone marked the schemas, and their out-copies came back with times.
  //
  if ((srcP->type == CorObject) && (inValue == false) && (level >= 2) && (attrObject(srcP) == false))
    inValue = true;

  bool timed   = (srcP->type == CorObject) && (inValue == false) && ((level == 0) || (level >= 2));
  bool hasType = false;
  bool keptC   = false;
  bool keptM   = false;

  if (level == 0)                                     // the entity's createdAt FIRST: found in one hop
  {
    CorNode* tP = timeNode(NULL, true, entityCreatedAt);

    if (tP == NULL)
    {
      corTreeFree(nodeP);
      return NULL;
    }

    corTreeChildAdd(nodeP, tP);
  }

  for (CorNode* mP = srcP->value.head; mP != NULL; mP = mP->next)
  {
    CorNode* cP;

    if ((mP->type != CorObject) && (mP->type != CorArray))
    {
      if (timed && (mP->type == CorInt))
      {
        if (isCreatedAt(mP))
        {
          if ((level == 0) || (mP->value.i == entityCreatedAt))
            continue;
          keptC = true;
        }
        else if (isModifiedAt(mP))
        {
          if (mP->value.i == entityCreatedAt)
            continue;
          keptM = true;
        }
      }
      else if (timed && (mP->type == CorString) && (mP->name != NULL) && (mP->name[0] == 't') && (strcmp(mP->name, "type") == 0))
      {
        hasType = true;

        //
        // An attribute's type is kept in the node (CorNode.kind - cor-protocol-details § 4.2), not as a
        // member: one node of 64 bytes less per attribute instance and sub-attribute. Out, the copy gets
        // its "type" back, first (typeBack)
        //
        LdAttrType attrType = ldAttrTypeFromString(mP->value.s);

        if ((level >= 2) && (attrType != LdAttrNone))
        {
          nodeP->kind = (unsigned char) attrType;
          continue;
        }
      }

      cP = corTreeClone(NULL, mP);
    }
    else
      cP = treeIn(mP, entityCreatedAt, inValue || ((srcP->type == CorObject) && opaque(mP->name)), (srcP->type == CorObject) ? level + 1 : level);

    if (cP == NULL)
    {
      corTreeFree(nodeP);
      return NULL;
    }

    corTreeChildAdd(nodeP, cP);
  }

  if (timed && (level >= 2) && hasType)
  {
    if (keptC == false) nodeP->flags |= INHERIT_C;
    if (keptM == false) nodeP->flags |= INHERIT_M;
  }
  else if (level == 0)
    nodeP->flags |= INHERIT_C;                        // the entity: its createdAt is FIRST - out, it goes back in its place

  return nodeP;
}



// -----------------------------------------------------------------------------
//
// timesBack - corTreeCloneMarked's callback for a marked object (INHERIT_C / INHERIT_M): its missing times
// put back in the clone - a createdAt right before its modifiedAt, both last when neither is there (where
// corNgsild puts them)
//
static void timesBackTimes(CorAlloc* kaP, CorNode* copyP, CorNode* origP, void* ctx)
{
  int64_t  entityCreatedAt = *((int64_t*) ctx);
  CorNode* headP           = copyP->value.head;
  CorNode* frontPrevP      = NULL;
  CorNode* frontP          = ((origP->flags & INHERIT_C) != 0) ? frontCreatedAt(copyP, &frontPrevP) : NULL;

  if (frontP != NULL)
  {
    //
    // The entity: its createdAt (at the front in the store) right before its modifiedAt - or last, with
    // the modifiedAt it leaves out while it is the createdAt. (A marked instance has no createdAt.)
    //
    if (frontPrevP == NULL)
      copyP->value.head = frontP->next;
    else
      frontPrevP->next = frontP->next;

    if (copyP->value.tail == frontP)
      copyP->value.tail = frontPrevP;

    headP = frontP;                                   // the node to put back

    CorNode* prevP = NULL;
    CorNode* mP    = copyP->value.head;

    while ((mP != NULL) && (isModifiedAt(mP) == false))
    {
      prevP = mP;
      mP    = mP->next;
    }

    if (mP == NULL)
    {
      corTreeChildAdd(copyP, headP);
      corTreeChildAdd(copyP, timeNode(kaP, false, entityCreatedAt));
    }
    else
    {
      headP->next = mP;

      if (prevP == NULL)
        copyP->value.head = headP;
      else
        prevP->next = headP;
    }

    return;
  }

  if ((origP->flags & INHERIT_C) != 0)
  {
    CorNode* tP    = timeNode(kaP, true, entityCreatedAt);
    CorNode* tailP = copyP->value.tail;

    if ((tailP != NULL) && (isModifiedAt(tailP) == true))
    {
      //
      // Right before the modifiedAt, which is last (corNgsild puts it there): the two nodes swap what
      // they hold, and the one holding the modifiedAt goes last - no walk
      //
      CorNode tmp = *tailP;

      tailP->name   = tP->name;   tailP->value  = tP->value;   tailP->termId = tP->termId;   tailP->flags = tP->flags;
      tP->name      = tmp.name;   tP->value     = tmp.value;   tP->termId    = tmp.termId;   tP->flags    = tmp.flags;

      corTreeChildAdd(copyP, tP);
    }
    else
    {
      CorNode* prevP = NULL;
      CorNode* mP    = headP;

      while ((mP != NULL) && (isModifiedAt(mP) == false))
      {
        prevP = mP;
        mP    = mP->next;
      }

      if (mP == NULL)
        corTreeChildAdd(copyP, tP);
      else
      {
        tP->next = mP;

        if (prevP == NULL)
          copyP->value.head = tP;
        else
          prevP->next = tP;
      }
    }
  }

  if ((origP->flags & INHERIT_M) != 0)
    corTreeChildAdd(copyP, timeNode(kaP, false, entityCreatedAt));
}



// -----------------------------------------------------------------------------
//
// typeBack - an attribute object whose type the store keeps in the node (kind): its "type" member back,
// first, where corNgsild puts it - and the copy's kind cleared: everything outside corDB sees the member
//
static void typeBack(CorAlloc* kaP, CorNode* copyP, unsigned char kind)
{
  CorNode* typeP = corTreeString(kaP, "type", ldAttrTypeToString((LdAttrType) kind));

  if (typeP == NULL)
    return;

  typeP->termId = CorTermType;
  corTreeChildPrepend(copyP, typeP);
  copyP->kind = 0;
}



// -----------------------------------------------------------------------------
//
// timesBack - corTreeCloneMarked's callback for a marked object (INHERIT_C / INHERIT_M) or one with a kind:
// what the store left out put back in the clone - the times (timesBackTimes), then the type (typeBack)
//
static void timesBack(CorAlloc* kaP, CorNode* copyP, CorNode* origP, void* ctx)
{
  unsigned char kind = origP->kind;                   // the original's: a clone (corTreeCloneMarked) has none

  if ((origP->flags & INHERITS) != 0)
    timesBackTimes(kaP, copyP, origP, ctx);

  if (kind != 0)
    typeBack(kaP, copyP, kind);
}



// -----------------------------------------------------------------------------
//
// treeOut - a store tree out: corTree's own clone (one call - not a call per node across the library),
// timesBack on each marked object
//
static CorNode* treeOut(CorAlloc* kaP, CorNode* storeP, int64_t entityCreatedAt)
{
  return corTreeCloneMarked(kaP, storeP, INHERITS, timesBack, &entityCreatedAt);
}



// -----------------------------------------------------------------------------
//
// entityOut - a store ENTITY out: its createdAt (first in the store) back in its place - right before its
// modifiedAt, or last with the entity's modifiedAt (left out while it is the createdAt) after it
//
static CorNode* entityOut(CorAlloc* kaP, CorNode* storeP, int64_t createdAt)
{
  CorNode* nodeP = corTreeObject(kaP, storeP->name);

  if (nodeP == NULL)
    return NULL;

  nodeP->flags  = storeP->flags & ~INHERITS;
  nodeP->termId = storeP->termId;

  bool doneC = false;
  bool seenM = false;

  for (CorNode* mP = storeP->value.head; mP != NULL; mP = mP->next)
  {
    if (mP->type == CorInt)
    {
      if (isCreatedAt(mP))
        continue;                                     // the store keeps it first

      if (isModifiedAt(mP))
      {
        corTreeChildAdd(nodeP, timeNode(kaP, true, createdAt));
        doneC = true;
        seenM = true;
      }
    }

    CorNode* cP = ((mP->type != CorObject) && (mP->type != CorArray)) ? corTreeClone(kaP, mP) : treeOut(kaP, mP, createdAt);

    if (cP == NULL)
      return NULL;

    corTreeChildAdd(nodeP, cP);
  }

  if (doneC == false) corTreeChildAdd(nodeP, timeNode(kaP, true,  createdAt));
  if (seenM == false) corTreeChildAdd(nodeP, timeNode(kaP, false, createdAt));

  return nodeP;
}



// -----------------------------------------------------------------------------
//
// timesPut - a copy made with corTreeClone (the marks copied too): every marked object's times put back,
// the marks cleared
//
static void timesPut(CorAlloc* kaP, CorNode* nodeP, int64_t entityCreatedAt, bool attrTimes)
{
  for (CorNode* mP = nodeP->value.head; mP != NULL; mP = mP->next)
  {
    //
    // Not into a value: nothing in a value is marked. corJsonld marks a value node (its value-kind
    // bits, 0xF0); one without them (a store rebuilt from its files) is walked, and finds nothing
    //
    if (((mP->type == CorObject) || (mP->type == CorArray)) && ((mP->flags & 0xF0) == 0))
      timesPut(kaP, mP, entityCreatedAt, attrTimes);
  }

  if (((nodeP->flags & INHERITS) != 0) || (nodeP->kind != 0))
  {
    if (attrTimes == true)
      timesBack(kaP, nodeP, nodeP, &entityCreatedAt);
    else if (nodeP->kind != 0)
      typeBack(kaP, nodeP, nodeP->kind);             // the type, always: it is the user's

    nodeP->flags &= ~INHERITS;
  }
}



// -----------------------------------------------------------------------------
//
// corDbEntityCopy / corDbEntityCopyFinish - corDbTreeOut of a store ENTITY in two steps: the copy under the
// store's lock - corTreeClone, as without inherited times - and the times put back after it, on the
// request's own copy
//
CorNode* corDbEntityCopy(CorAlloc* kaP, CorNode* storeP, int64_t* createdAtP)
{
  *createdAtP = (((storeP->flags & INHERIT_C) != 0) && (storeP->type == CorObject)) ? headCreatedAt(storeP) : 0;

  if (*createdAtP == 0)
    return corDbTreeOut(kaP, storeP, 0);              // not in the store's form: whole already - or the old way

  return corTreeClone(kaP, storeP);
}

//
// corDbEntityCopyOneAttr - corDbEntityCopy for a reader of one attribute: the entity's own members (none of them an
// object, all attributes are) and that attribute; the others are passed over, not copied
//
CorNode* corDbEntityCopyOneAttr(CorAlloc* kaP, CorNode* storeP, const char* attrName, int64_t* createdAtP)
{
  *createdAtP = (((storeP->flags & INHERIT_C) != 0) && (storeP->type == CorObject)) ? headCreatedAt(storeP) : 0;

  if (*createdAtP == 0)
    return corDbTreeOut(kaP, storeP, 0);              // not in the store's form: whole, as corDbEntityCopy

  CorNode* copyP = corTreeObject(kaP, NULL);

  copyP->flags = storeP->flags;
  copyP->kind  = storeP->kind;

  for (CorNode* mP = storeP->value.head; mP != NULL; mP = mP->next)
  {
    if ((mP->type != CorObject) || ((mP->name != NULL) && (strcmp(mP->name, attrName) == 0)))
      corTreeChildAdd(copyP, corTreeClone(kaP, mP));
  }

  return copyP;
}

void corDbEntityCopyFinish(CorAlloc* kaP, CorNode* copyP, int64_t createdAt)
{
  if ((copyP != NULL) && (createdAt != 0))
    timesPut(kaP, copyP, createdAt, true);
}

//
// corDbEntityCopyFinishNoAttrTimes - corDbEntityCopyFinish for a reader that shows no system times below the entity
// (DbQueryFilter.noAttrTimes): the types put back, and the entity's own times, but no attribute's or sub-attribute's
// createdAt / modifiedAt - the render stripped every one of them again (ldStripSysAttrs), 12 % of a query's page.
// An object that has its own times in the store (written after its entity was created) keeps them: what it carries
// is copied as it is.
//
void corDbEntityCopyFinishNoAttrTimes(CorAlloc* kaP, CorNode* copyP, int64_t createdAt)
{
  if ((copyP == NULL) || (createdAt == 0))
    return;

  for (CorNode* mP = copyP->value.head; mP != NULL; mP = mP->next)
  {
    if (((mP->type == CorObject) || (mP->type == CorArray)) && ((mP->flags & 0xF0) == 0))
      timesPut(kaP, mP, createdAt, false);
  }

  if (((copyP->flags & INHERITS) != 0) || (copyP->kind != 0))
  {
    timesBack(kaP, copyP, copyP, &createdAt);
    copyP->flags &= ~INHERITS;
  }
}



// -----------------------------------------------------------------------------
//
// corDbTreeIn / corDbTreeOut -
//
// An entity (entityCreatedAt 0) is level 0 - its createdAt the one its objects inherit. An attribute
// (its dataset wrapper) is level 1, 'entityCreatedAt' its entity's.
//
static CorNode* treeInAny(CorNode* srcP, int64_t entityCreatedAt)
{
  if (entityCreatedAt == 0)
  {
    int64_t createdAt = memberTime(srcP, "createdAt");

    if (createdAt == 0)                               // no createdAt (none to inherit): stored as it is
      return corTreeClone(NULL, srcP);

    return treeIn(srcP, createdAt, false, 0);
  }

  return treeIn(srcP, entityCreatedAt, false, 1);
}

//
// The store's tree is stamped (ldTreeStampCanonical) as it goes in, before anyone else sees it: every read copies
// the term ids with the tree (corTreeClone keeps them) and stamps only what has none - each read stamped them all
// again, a core-context lookup by name for every member, 3 % of a query's page.
//
CorNode* corDbTreeIn(CorNode* srcP, int64_t entityCreatedAt)
{
  if ((srcP->type != CorObject) && (srcP->type != CorArray))
    return corTreeClone(NULL, srcP);

  CorNode* storeP = treeInAny(srcP, entityCreatedAt);

  if (storeP != NULL)
    ldTreeStampCanonical(storeP);

  return storeP;
}

CorNode* corDbTreeOut(CorAlloc* kaP, CorNode* storeP, int64_t entityCreatedAt)
{
  if ((storeP->type != CorObject) && (storeP->type != CorArray))
    return corTreeClone(kaP, storeP);

  if (entityCreatedAt == 0)
  {
    int64_t createdAt = headCreatedAt(storeP);

    if (createdAt == 0)
      return corTreeClone(kaP, storeP);

    if ((storeP->flags & INHERIT_C) != 0)             // the store's form: one clone, timesBack on what is marked
      return treeOut(kaP, storeP, createdAt);

    return entityOut(kaP, storeP, createdAt);
  }

  return treeOut(kaP, storeP, entityCreatedAt);
}



// -----------------------------------------------------------------------------
//
// corDbAttrFold - an attribute of a store entity, written into it in place (ldEntityAttrsSet): the types
// its new instances and sub-attributes brought as members kept in the nodes instead (kind), as corDbTreeIn
// keeps them
//
static void attrFold(CorNode* nodeP, int level)
{
  if (nodeP->type != CorObject)
    return;

  if ((level >= 2) && (attrObject(nodeP) == false))  // a ServiceDescription, its JSON Schemas: as they are
    return;

  CorNode* prevP = NULL;

  for (CorNode* mP = nodeP->value.head; mP != NULL; )
  {
    CorNode* nextP = mP->next;

    if ((level >= 2) && (nodeP->kind == 0) && (mP->type == CorString) && (mP->name != NULL) &&
        (mP->name[0] == 't') && (strcmp(mP->name, "type") == 0) && (ldAttrTypeFromString(mP->value.s) != LdAttrNone))
    {
      nodeP->kind = (unsigned char) ldAttrTypeFromString(mP->value.s);

      if (prevP == NULL) nodeP->value.head = nextP; else prevP->next = nextP;
      if (nodeP->value.tail == mP) nodeP->value.tail = prevP;
      mP->next = NULL;
      corTreeFree(mP);
      mP = nextP;
      continue;
    }

    if ((mP->type == CorObject) && (opaque(mP->name) == false))
      attrFold(mP, level + 1);

    prevP = mP;
    mP    = nextP;
  }
}

void corDbAttrFold(CorNode* attrP)
{
  if (attrP != NULL)
    attrFold(attrP, 1);                               // the dataset wrapper - its instances are level 2
}

