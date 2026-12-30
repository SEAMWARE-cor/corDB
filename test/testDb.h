#ifndef CORDB_TEST_TESTDB_H_
#define CORDB_TEST_TESTDB_H_

//
// FILE            testDb.h
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// What the tests of the store share. A broker's life is a process of its own (dbRun): corDB is initialised in it, its
// function called, and it ends - closed, or without a word, as a crash does. A check that fails in it fails the test.
//
#include <stdbool.h>                                     // bool
#include <stdint.h>                                      // uint64_t

#include "corBase/corUnitTest.h"                         // COR_TEST, COR_CHECK
#include "corTree/CorNode.h"                             // CorNode
#include "db/DbDriver.h"                                 // db
#include "db/Tenant.h"                                   // tenant0

#undef  COR_CHECK
#undef  COR_CHECK_INT
#undef  COR_CHECK_STR
#define COR_CHECK(condition)            dbCheck((condition), #condition, __FILE__, __LINE__)
#define COR_CHECK_INT(value, expected)  dbCheckInt((long long) (value), (long long) (expected), #value, __FILE__, __LINE__)
#define COR_CHECK_STR(value, expected)  dbCheckStr((value), (expected), #value, __FILE__, __LINE__)

extern bool dbCheck(bool ok, const char* text, const char* file, int line);        // from any thread
extern bool dbCheckInt(long long value, long long expected, const char* text, const char* file, int line);
extern bool dbCheckStr(const char* value, const char* expected, const char* text, const char* file, int line);
extern bool dbChecked(bool ok);



// -----------------------------------------------------------------------------
//
// dbRun - a broker's life
//
typedef enum DbEnd
{
  DbCrash,                                               // the process ends at once: nothing closed, nothing flushed
  DbClose                                                // db.close() first
} DbEnd;

typedef enum DbRan
{
  DbRanOk,                                               // it started, its function returned, and it ended as asked
  DbRefused,                                             // it did not start: db.init() said no, or it exited in there
  DbFailed                                               // a check failed in it, or it was killed
} DbRan;

extern DbRan dbRun(DbEnd end, void (*func)(void* arg), void* arg);
extern void  dbParallel(int n, void (*func)(int ix));     // n processes, three at a time, each with a dbDir of its own; it must end well
extern bool  dbInitHere(void);                           // in this process, without a dbRun around it



// -----------------------------------------------------------------------------
//
// The files - testDir: a new directory of this test's, removed at its end; the store's is in it: dbDir
//
extern char testDir[64];
extern char dbDir[128];

extern void        dbDirNew(void);
extern const char* dbPath(const char* fmt, ...) __attribute__((format(printf, 1, 2)));    // below testDir - kept for 16 calls
extern void        dirCopy(const char* from, const char* to);                              // 'to': new, or its files replaced
extern void        dirEmpty(const char* path);
extern int         dirCount(const char* path, const char* prefix);                         // the entries that begin so
extern char*       fileRead(const char* path, long long* lenP);                            // zero-terminated; NULL: none
extern void        fileWrite(const char* path, const char* buf, long long len);
extern bool        fileIs(const char* path);
extern void        logNew(void);                                                          // for a process of dbParallel: a log of its own
extern bool        logHas(const char* text);                                               // the broker's log, all lives of the test
extern int         testStep(void);                                                         // COR_DB_TEST_STEP, 1
extern int         testMul(void);                                                          // how many times slower this flavour is: 1/2/4/6
extern int         testPauseMs(void);                                                      // disk-failure pause-wait budget, by flavour
extern void        msSleep(int ms);



// -----------------------------------------------------------------------------
//
// Requests - each has a time of its own, one second after the last: the same run writes the same bytes
//
extern uint64_t    requestTime;                          // the time of the current one, ns

extern void        request(void);                        // begins one; what the one before allocated is gone
extern void        requestEnd(void);                                                      // a thread's last
extern CorNode*    json(const char* fmt, ...) __attribute__((format(printf, 1, 2)));       // parsed, with '\'' for '"'
extern CorNode*    entity(const char* fmt, ...) __attribute__((format(printf, 1, 2)));     // ... an entity in the store's form
extern const char* text(CorNode* nodeP);                 // JSON - of the request's memory
extern CorNode*    membersSorted(CorNode* nodeP, int levels);   // a copy with the members by name, so many levels deep
extern int         entityPut(Tenant* tP, const char* fmt, ...) __attribute__((format(printf, 2, 3)));  // a request that creates it



// -----------------------------------------------------------------------------
//
// dbDump - everything a tenant's store holds, as the broker reads it, one line each, in its order (malloc'ed)
//
extern char* dbDump(Tenant* tP);
extern char* dbDumpAll(void);                            // every tenant
extern void  dbDumpTo(void* path);                       // into the file - a dbRun function
extern bool  dumpsEqual(const char* path, const char* expectedPath);   // two such files - the first line that differs is printed



// -----------------------------------------------------------------------------
//
// rnd - a random number below n; rndSeed: the same ones again
//
extern void     rndSeed(uint64_t seed);
extern unsigned rnd(unsigned n);



// -----------------------------------------------------------------------------
//
// randomWrite - one request of any kind that writes, on a few ids, so that they meet: entities, attributes, subscriptions,
//               registrations and documents, one at a time and in batches
//
extern void randomWrite(Tenant* tP);
extern int  randomIds;                                   // on how many entities: 10

#endif  // CORDB_TEST_TESTDB_H_
