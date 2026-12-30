#ifndef CORDB_TEST_MOCKS_H_
#define CORDB_TEST_MOCKS_H_

//
// FILE            mocks.h
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The functions that a test can replace - see COR_MOCK in corBase/corUnitTest.h. One line each: the makefile reads them.
//
#include <dirent.h>                     // DIR
#include <pthread.h>                    // pthread_t
#include <stddef.h>                     // size_t
#include <sys/mman.h>                   // mmap
#include <sys/stat.h>                   // stat
#include <sys/statvfs.h>                // statvfs
#include <sys/types.h>                  // ssize_t, off_t
#include <sys/uio.h>                    // writev

#include "corBase/corUnitTest.h"        // COR_MOCK

COR_MOCK(void*, malloc, (size_t size), (size))
COR_MOCK(void*, calloc, (size_t n, size_t size), (n, size))
COR_MOCK(void*, realloc, (void* p, size_t size), (p, size))
COR_MOCK(ssize_t, write, (int fd, const void* buf, size_t n), (fd, buf, n))
COR_MOCK(ssize_t, writev, (int fd, const struct iovec* v, int n), (fd, v, n))
COR_MOCK(ssize_t, read, (int fd, void* buf, size_t n), (fd, buf, n))
COR_MOCK(int, open, (const char* path, int flags, int mode), (path, flags, mode))
COR_MOCK(int, fsync, (int fd), (fd))
COR_MOCK(int, fdatasync, (int fd), (fd))
COR_MOCK(int, rename, (const char* from, const char* to), (from, to))
COR_MOCK(int, unlink, (const char* path), (path))
COR_MOCK(int, mkdir, (const char* path, mode_t mode), (path, mode))
COR_MOCK(int, stat, (const char* path, struct stat* sP), (path, sP))
COR_MOCK(int, fstat, (int fd, struct stat* sP), (fd, sP))
COR_MOCK(int, truncate, (const char* path, off_t len), (path, len))
COR_MOCK(int, ftruncate, (int fd, off_t len), (fd, len))
COR_MOCK(int, posix_fallocate, (int fd, off_t from, off_t len), (fd, from, len))
COR_MOCK(int, fstatvfs, (int fd, struct statvfs* sP), (fd, sP))
COR_MOCK(int, flock, (int fd, int op), (fd, op))
COR_MOCK(void*, mmap, (void* p, size_t len, int prot, int flags, int fd, off_t off), (p, len, prot, flags, fd, off))
COR_MOCK(DIR*, opendir, (const char* path), (path))
COR_MOCK(struct dirent*, readdir, (DIR* dirP), (dirP))
COR_MOCK(void*, dlopen, (const char* file, int mode), (file, mode))
COR_MOCK(void*, dlsym, (void* handle, const char* name), (handle, name))
COR_MOCK(int, pthread_create, (pthread_t* tP, const pthread_attr_t* aP, void* (*f)(void*), void* arg), (tP, aP, f, arg))

#endif  // CORDB_TEST_MOCKS_H_
