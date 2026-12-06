//
// FILE            corDbGlobals.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include "corArgs/CorArg.h"                          // CorArg

#include "corDB/corDbGlobals.h"           // Own interface



// -----------------------------------------------------------------------------
//
// --dbDir, --dbSync, --dbSyncInterval, --dbSnapshotEvery, --dbCompress, --dbLockPrefer
//
char* corDbLockPrefer    = "reads";
bool  corDbLockWriters   = false;   // --dbLockPrefer writes - set by corDbInit
#if COR_DB_RAM_ONLY
char* corDbDir          = NULL;                     // ramDB: no disk
#else
char* corDbDir          = "/var/lib/coraine/db";    // corDB: always on disk - ramDB is the store in RAM only
#endif
char* corDbSync         = "interval";
int   corDbSyncInterval = 100;
int   corDbSnapshotEvery = 64;
bool  corDbCompress      = false;
#if COR_FEATURE_DB_INDEXES
char* corDbIndexesOption = NULL;
#endif



// -----------------------------------------------------------------------------
//
// corDbArgV - the plugin's options: persistence (doc/persistence.md § 8)
//
#if COR_DB_RAM_ONLY
//
// ramDB: corDB in RAM only - no disk, so no options for one: --dbDir is refused as the unknown option
// it is, not ignored. The lock's preference is not a disk option.
//
CorArg corDbArgV[] =
{
  { "--dbLockPrefer",    "-dbLockPrefer",    CorArgString, _vp &corDbLockPrefer, CorArgOpt, _vp "reads",    NULL,  NULL,       "reads|writes - whom a tenant's store lock lets in first when both wait (doc/performance.md in coraine)" },
#if COR_FEATURE_DB_INDEXES
  { "--dbValueIndexes",       "-dbValueIndexes",       CorArgString, _vp &corDbIndexesOption, CorArgOpt, NULL,         NULL,  NULL,       "declared indexes - the attributes whose q an index serves, expanded (IRIs): comma-separated, or a JSON array of {attribute, type, tenant}" },
#endif
  CORARGS_END
};
#else
CorArg corDbArgV[] =
{
  { "--dbDir",          "-dbDir",          CorArgString, _vp &corDbDir,          CorArgOpt, _vp "/var/lib/coraine/db", NULL,  NULL, "the store's directory (RAM only: --database ramDB)" },
  { "--dbSync",         "-dbSync",         CorArgString, _vp &corDbSync,         CorArgOpt, _vp "interval", NULL,  NULL,       "interval|request|none - when a write reaches the disk" },
  { "--dbSyncInterval", "-dbSyncInterval", CorArgInt,    _vp &corDbSyncInterval, CorArgOpt, _vp 100,        _vp 1, _vp 60000,  "ms between two syncs of the log" },
  { "--dbSnapshotEvery", "-dbSnapshotEvery", CorArgInt,  _vp &corDbSnapshotEvery, CorArgOpt, _vp 64,         _vp 1, _vp 65536,  "MiB of log after which a tenant is snapshotted" },
  { "--dbCompress",     "-dbCompress",     CorArgBool,   _vp &corDbCompress,     CorArgOpt, _vp false,      _vp false, _vp true, "compress the snapshots and the finished log segments (zstd, on the snapshot thread - the open segment never)" },
  { "--dbLockPrefer",    "-dbLockPrefer",    CorArgString, _vp &corDbLockPrefer, CorArgOpt, _vp "reads",    NULL,  NULL,       "reads|writes - whom a tenant's store lock lets in first when both wait (doc/performance.md in coraine)" },
#if COR_FEATURE_DB_INDEXES
  { "--dbValueIndexes",       "-dbValueIndexes",       CorArgString, _vp &corDbIndexesOption, CorArgOpt, NULL,         NULL,  NULL,       "declared indexes - the attributes whose q an index serves, expanded (IRIs): comma-separated, or a JSON array of {attribute, type, tenant}" },
#endif
  CORARGS_END
};
#endif
