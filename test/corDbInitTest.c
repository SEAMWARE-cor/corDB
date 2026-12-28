//
// FILE            corDbInitTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <stdlib.h>                                      // free
#include <string.h>                                      // strcmp

#include "testDb.h"                                      // dbRun



static void createOne(void* arg)
{
  COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:E:1','type':'Room','temp':{'type':'Property','value':21,'unit':{'type':'Property','value':'C'}}}"), DB_OK);
  COR_CHECK_INT(entityPut(&tenant0, "{'id':'urn:E:1','type':'Room'}"), DB_ALREADY_EXISTS);
  dbDumpTo(arg);
}

COR_TEST(startWriteCloseStart)
{
  dbDirNew();
  COR_CHECK_INT(dbRun(DbClose, createOne, (void*) dbPath("before")), DbRanOk);
  COR_CHECK_INT(dbRun(DbClose, dbDumpTo,  (void*) dbPath("after")),  DbRanOk);

  char* before = fileRead(dbPath("before"), NULL);
  char* after  = fileRead(dbPath("after"), NULL);

  COR_CHECK_STR(after, before);
  COR_CHECK((before != NULL) && (strstr(before, "\"urn:E:1\"") != NULL));
  free(before);
  free(after);
}
