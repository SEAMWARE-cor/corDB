//
// FILE            corDbLogTest.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <limits.h>                                      // INT_MAX
#include <stdlib.h>                                      // malloc
#include <string.h>                                      // memcmp

#include "corBase/corCrc32c.h"                           // corCrc32c
#include "corRest/CorRestState.h"                        // corRest

#include "corDB/corDbLog.h"                              // corDbLogEncode

#include "mocks.h"                                       // reallocMock
#include "testDb.h"                                      // json



static const char* BODY = "{'id':'urn:E:1','type':'Room','n':-1,'f':2.5,'t':true,'z':null,'a':[1,'two',{'three':3}],'o':{}}";



// -----------------------------------------------------------------------------
//
// next - corDbLogNext on a copy of exactly the bytes there are: a read past them is seen by the checkers
//
static CorDbLogStatus next(const char* buf, int len, CorDbLogRecord* recP, int* offP)
{
  char* copy = malloc((len > 0) ? len : 1);

  *offP = 0;
  memcpy(copy, buf, len);
  CorDbLogStatus s = corDbLogNext(copy, len, offP, corRest.kallocP, recP);

  if ((s == CorDbLogOk) && (recP->bodyP != NULL))
    text(recP->bodyP);                                   // every node of it read

  free(copy);
  return s;
}



COR_TEST(roundTrip)
{
  dbDirNew();
  request();

  CorBinBuffer   out  = { NULL, 0, 0 };
  CorNode*       body = json("%s", BODY);
  CorDbLogRecord rec;
  int            off  = 0;

  COR_CHECK(corDbLogEncode(&out, CorDbLogEntityPut, 7, 1700000000123456789ULL, body));
  COR_CHECK(corDbLogEncode(&out, CorDbLogBatchEnd, 0xFFFFFFFFFFFFFFFFULL, 0, NULL));       // no body

  COR_CHECK_INT(corDbLogNext(out.buf, out.len, &off, corRest.kallocP, &rec), CorDbLogOk);
  COR_CHECK_INT(rec.op, CorDbLogEntityPut);
  COR_CHECK_INT(rec.seq, 7);
  COR_CHECK_INT(rec.sysTimeNs, 1700000000123456789ULL);
  COR_CHECK_STR(text(rec.bodyP), text(body));

  COR_CHECK_INT(corDbLogNext(out.buf, out.len, &off, corRest.kallocP, &rec), CorDbLogOk);
  COR_CHECK_INT(rec.op, CorDbLogBatchEnd);
  COR_CHECK(rec.seq == 0xFFFFFFFFFFFFFFFFULL);
  COR_CHECK(rec.bodyP == NULL);
  COR_CHECK_INT(off, out.len);
  COR_CHECK_INT(corDbLogNext(out.buf, out.len, &off, corRest.kallocP, &rec), CorDbLogEnd);

  free(out.buf);
}



COR_TEST(inTwoHalves)
{
  dbDirNew();
  request();

  CorBinBuffer one  = { NULL, 0, 0 };
  CorBinBuffer two  = { NULL, 0, 0 };
  CorBinBuffer body = { NULL, 0, 0 };
  CorNode*     nP   = json("%s", BODY);
  int          len  = 0;
  uint32_t     crc  = 0;

  COR_CHECK(corDbLogEncode(&one, CorDbLogSubPut, 3, 4, nP));
  COR_CHECK(corDbLogBodyEncode(&body, nP, &len, &crc));
  COR_CHECK_INT(len, one.len - COR_DB_LOG_HEADER_LEN);
  COR_CHECK(corDbLogAppendEncoded(&two, CorDbLogSubPut, 3, 4, body.buf, len, crc));
  COR_CHECK_INT(two.len, one.len);
  COR_CHECK(memcmp(one.buf, two.buf, one.len) == 0);

  free(one.buf);
  free(two.buf);
  free(body.buf);
}



COR_TEST(everyTruncation)
{
  dbDirNew();
  request();

  CorBinBuffer   out = { NULL, 0, 0 };
  CorDbLogRecord rec;
  int            off;

  corDbLogEncode(&out, CorDbLogEntityPut, 1, 2, json("%s", BODY));
  COR_CHECK_INT(next(out.buf, 0, &rec, &off), CorDbLogEnd);

  for (int len = 1; len < out.len; len++)
  {
    if (!COR_CHECK_INT(next(out.buf, len, &rec, &off), CorDbLogTorn) || !COR_CHECK_INT(off, 0))
      break;
  }

  COR_CHECK_INT(next(out.buf, out.len, &rec, &off), CorDbLogOk);
  COR_CHECK_INT(off, out.len);
  free(out.buf);
}



COR_TEST(everyByteChanged)
{
  dbDirNew();
  request();

  CorBinBuffer   out = { NULL, 0, 0 };
  CorDbLogRecord rec;
  int            off;
  int            read = 0;

  corDbLogEncode(&out, CorDbLogEntityPut, 1, 2, json("%s", BODY));

  for (int ix = 0; ix < out.len; ix++)
  {
    char is = out.buf[ix];

    for (int v = 0; v < 256; v++)
    {
      if ((char) v == is)
        continue;

      out.buf[ix] = (char) v;
      if (next(out.buf, out.len, &rec, &off) != CorDbLogTorn)
        ++read;
    }
    out.buf[ix] = is;
  }

  COR_CHECK_INT(read, 0);                              // a CRC-32C sees every change of one byte
  free(out.buf);
}



COR_TEST(crcIsRightBodyIsNot)
{
  dbDirNew();

  //
  // The decoder, behind a CRC that says yes: every body of up to two bytes, and every byte of a good one changed
  //
  CorBinBuffer   out  = { NULL, 0, 0 };
  CorBinBuffer   good = { NULL, 0, 0 };
  CorDbLogRecord rec;
  int            off;
  int            len;
  uint32_t       crc;
  int            wrong = 0;

  request();
  corDbLogBodyEncode(&good, json("%s", BODY), &len, &crc);

  for (int ix = 0; ix < len; ix++)
  {
    char is = good.buf[ix];

    for (int v = 0; v < 256; v += testStep())
    {
      request();
      good.buf[ix] = (char) v;
      out.len      = 0;
      corDbLogAppendEncoded(&out, CorDbLogEntityPut, 1, 2, good.buf, len, corCrc32c(0, good.buf, len));

      CorDbLogStatus s = next(out.buf, out.len, &rec, &off);

      if (((s == CorDbLogOk) && (off != out.len)) || ((s == CorDbLogTorn) && (off != 0)) || (s == CorDbLogEnd))
        ++wrong;
    }
    good.buf[ix] = is;
  }

  for (int v = 0; v < 0x10000; v += testStep())
  {
    char two[2] = { (char) v, (char) (v >> 8) };

    if ((v & 0xFF) == 0)
      request();
    out.len = 0;
    corDbLogAppendEncoded(&out, CorDbLogEntityPut, 1, 2, two, 2, corCrc32c(0, two, 2));
    if (next(out.buf, out.len, &rec, &off) == CorDbLogEnd)
      ++wrong;
  }

  COR_CHECK_INT(wrong, 0);
  free(out.buf);
  free(good.buf);
}



COR_TEST(aBodyLongerThanTheFile)
{
  dbDirNew();
  request();

  CorBinBuffer   out = { NULL, 0, 0 };
  CorDbLogRecord rec;
  int            off;
  uint32_t       lenV[] = { 1, 0x7FFFFFFF, 0x80000000, 0xFFFFFFE4, 0xFFFFFFFF };

  corDbLogEncode(&out, CorDbLogBatchBegin, 1, 2, NULL);
  for (int ix = 0; ix < 5; ix++)
  {
    memcpy(&out.buf[4], &lenV[ix], 4);
    COR_CHECK_INT(next(out.buf, out.len, &rec, &off), CorDbLogTorn);
  }
  free(out.buf);
}



COR_TEST(pastTheLengthABufferCanHave)
{
  //
  // 'len' is an int: a record that would take it past INT_MAX is refused, and the buffer left as it is
  //
  char         byte = 0;
  CorBinBuffer out  = { &byte, INT_MAX - 10, INT_MAX - 5 };

  dbDirNew();
  request();

  COR_CHECK(corDbLogAppendEncoded(&out, CorDbLogEntityPut, 1, 2, "", 0, 0) == false);
  COR_CHECK(corDbLogEncode(&out, CorDbLogEntityPut, 1, 2, NULL) == false);
  COR_CHECK_INT(out.len, INT_MAX - 10);

  out.len  = 0;
  out.size = 1;
  COR_CHECK(corDbLogAppendEncoded(&out, CorDbLogEntityPut, 1, 2, "", INT_MAX - 5, 0) == false);
  COR_CHECK_INT(out.len, 0);
}



#if defined(__linux__)    // mocks
static size_t reallocLast;

static void* reallocNone(void* p, size_t size)
{
  reallocLast = size;
  return NULL;
}

COR_TEST(outOfMemory)
{
  dbDirNew();
  request();

  CorBinBuffer out  = { NULL, 0, 0 };
  CorNode*     body = json("%s", BODY);
  int          len;
  uint32_t     crc;

  reallocMock = reallocNone;
  COR_CHECK(corDbLogEncode(&out, CorDbLogEntityPut, 1, 2, body) == false);
  COR_CHECK(corDbLogBodyEncode(&out, body, &len, &crc) == false);
  COR_CHECK(corDbLogAppendEncoded(&out, CorDbLogEntityPut, 1, 2, "x", 1, 0) == false);
  COR_CHECK_INT(out.len, 0);

  //
  // Room for the header, none for the body: no half record is left
  //
  reallocMock = NULL;
  out.buf     = malloc(40);
  out.size    = 40;
  reallocMock = reallocNone;
  COR_CHECK(corDbLogEncode(&out, CorDbLogEntityPut, 1, 2, body) == false);
  COR_CHECK_INT(out.len, 0);

  //
  // A buffer grows to INT_MAX, not past it
  //
  out.len  = 0x50000000;
  out.size = 0x50000000;
  COR_CHECK(corDbLogAppendEncoded(&out, CorDbLogEntityPut, 1, 2, "x", 1, 0) == false);
  COR_CHECK_INT(reallocLast, INT_MAX);

  reallocMock = NULL;
  free(out.buf);
}
#endif  // mocks
