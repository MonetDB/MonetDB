/*
 * SPDX-License-Identifier: MPL-2.0
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0.  If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * For copyright information, see the file debian/copyright.
 */

#include "monetdb_config.h"
#include "gdk.h"
#include "str.h"
#include "mal.h"
#include "mal_interpreter.h"
#include "mutf8.h"
#include <string.h>
#include <limits.h>

#define MIN3(X,Y,Z)   (MIN(MIN((X),(Y)),(Z)))
#define MAX3(X,Y,Z)   (MAX(MAX((X),(Y)),(Z)))
#define MIN4(W,X,Y,Z) (MIN(MIN(MIN(W,X),Y),Z))

static void
reclaim_bats(int nargs, ...)
{
	va_list valist;

	va_start(valist, nargs);
	for (int i = 0; i < nargs; i++) {
		BAT *b = va_arg(valist, BAT *);
		BBPreclaim(b);
	}
	va_end(valist);
}

static inline lng *
damerau_get_cellpointer(lng *pOrigin, int col, int row, int nCols)
{
	return pOrigin + col + (row * (nCols + 1));
}

static inline lng
damerau_getat(lng *pOrigin, int col, int row, int nCols)
{
	lng *pCell;
	pCell = damerau_get_cellpointer(pOrigin, col, row, nCols);
	return *pCell;
}

static inline void
damerau_putat(lng *pOrigin, int col, int row, int nCols, lng x)
{
	lng *pCell;
	pCell = damerau_get_cellpointer(pOrigin, col, row, nCols);
	*pCell = x;
}

static str
dameraulevenshtein(int *res, const char *s, const char *t, int insdel_cost,
		   int replace_cost, int transpose_cost)
{
	lng *d;					/* pointer to matrix */
	uint32_t *sc;				/* code points of s */
	uint32_t *tc;				/* code points of t */
	int n;					/* number of characters in s */
	int m;					/* number of characters in t */
	int i;					/* iterates through s */
	int j;					/* iterates through t */
	uint32_t s_i;				/* ith character of s */
	uint32_t t_j;				/* jth character of t */
	int cost;				/* cost */
	lng cell;				/* contents of target cell */
	lng above;				/* contents of cell immediately above */
	lng left;					/* contents of cell immediately to left */
	lng diag;				/* contents of cell immediately above and to left */
	lng sz;					/* number of bytes allocated */
	lng diag2 = 0, cost2 = 0;
	const char *p;
	uint32_t c;

	if (strNil(s) || strNil(t)) {
		*res = int_nil;
		return MAL_SUCCEED;
	}

	/* Step 1 */
	n = (int) UTF8_strlen(s);	/* 64bit: assume strings are less than 2 GB */
	m = (int) UTF8_strlen(t);
	if (n == 0) {
		*res = m;
		return MAL_SUCCEED;
	}
	if (m == 0) {
		*res = n;
		return MAL_SUCCEED;
	}

	/* Use lng cells so candidate costs cannot wrap before the minimum is
	 * known; an intermediate cell may exceed INT_MAX while the final
	 * distance is still representable via a cheaper path.  The two
	 * code-point arrays are allocated together with the matrix. */
	sz = ((lng)n + (lng)m) * sizeof(uint32_t) +
	     (((lng)n) + 1) * (((lng)m) + 1) * sizeof(lng);
	if (sz > (LL_CONSTANT(1)<<28))
		throw(MAL, "dameraulevenshtein", SQLSTATE(HY013) MAL_MALLOC_FAIL);

	allocator *ma = MT_thread_getallocator();
	allocator_state ma_state = ma_open(ma);

	uint32_t *buf = ma_alloc(ma, (size_t)sz);
	if (buf == NULL) {
		ma_close(&ma_state);
		throw(MAL, "dameraulevenshtein", SQLSTATE(HY013) MAL_MALLOC_FAIL);
	}
	sc = buf;
	tc = buf + n;
	d = (lng *)(tc + m);

	/* decode the UTF-8 strings into code points, like levenshtein2 does */
	p = s;
	for (i = 0; i < n; i++) {
		p = nextchar(p, &c);
		if (p == NULL) {
			ma_close(&ma_state);
			throw(MAL, "dameraulevenshtein",
			      "Illegal unicode code point");
		}
		sc[i] = c;
	}
	p = t;
	for (j = 0; j < m; j++) {
		p = nextchar(p, &c);
		if (p == NULL) {
			ma_close(&ma_state);
			throw(MAL, "dameraulevenshtein",
			      "Illegal unicode code point");
		}
		tc[j] = c;
	}

	/* Step 2 */
	for (i = 0; i <= n; i++) {
		damerau_putat(d, i, 0, n, i);
	}
	for (j = 0; j <= m; j++) {
		damerau_putat(d, 0, j, n, j);
	}
	/* Step 3 */
	for (i = 1; i <= n; i++) {
		s_i = sc[i - 1];
		/* Step 4 */
		for (j = 1; j <= m; j++) {
			t_j = tc[j - 1];
			/* Step 5 */
			if (s_i == t_j) {
				cost = 0;
			} else {
				cost = replace_cost;
			}
			/* Step 6 */
			above = damerau_getat(d, i - 1, j, n);
			left = damerau_getat(d, i, j - 1, n);
			diag = damerau_getat(d, i - 1, j - 1, n);
			if (j >= 2 && i >= 2) {
				/* NEW: detect transpositions */
				diag2 = damerau_getat(d, i - 2, j - 2, n);
				if (sc[i - 2] == tc[j - 1] && sc[i - 1] == tc[j - 2]) {
					cost2 = transpose_cost;
				} else {
					cost2 = 2;
				}
				cell = MIN4(above + insdel_cost, left + insdel_cost,
							diag + cost, diag2 + cost2);
			} else {
				cell = MIN3(above + insdel_cost, left + insdel_cost,
							diag + cost);
			}
			damerau_putat(d, i, j, n, cell);
		}
	}
	/* Step 7 */
	lng distance = damerau_getat(d, n, m, n);
	ma_close(&ma_state);
	if (distance > INT_MAX || distance < INT_MIN)
		throw(MAL, "dameraulevenshtein", SQLSTATE(22003) "overflow in calculation");
	*res = (int) distance;
	return MAL_SUCCEED;
}

static str
TXTSIMdameraulevenshtein1(Client ctx, int *result, const char *const *s, const char *const *t)
{
	(void) ctx;
	return dameraulevenshtein(result, *s, *t, 1, 1, 2);
}

static str
TXTSIMdameraulevenshtein2(Client ctx, int *result, const char *const *s, const char *const *t)
{
	(void) ctx;
	return dameraulevenshtein(result, *s, *t, 1, 1, 1);
}

static str
TXTSIMdameraulevenshtein(Client ctx, MalBlkPtr mb, MalStkPtr stk,
						 InstrPtr pci)
{
	(void) ctx;
	(void) mb;
	int *res = getArgReference_int(stk, pci, 0);
	const char *x = *getArgReference_str(stk, pci, 1),
		*y = *getArgReference_str(stk, pci, 2);
	int insdel_cost, replace_cost, transpose_cost;

	assert(pci->argc == 3 || pci->argc == 6);

	if (pci->argc == 3) {
		insdel_cost = 1;
		replace_cost = 1;
		transpose_cost = 2;
	} else {
		insdel_cost = *getArgReference_int(stk, pci, 3);
		replace_cost = *getArgReference_int(stk, pci, 4);
		transpose_cost = *getArgReference_int(stk, pci, 5);
	}

	return dameraulevenshtein(res, x, y, insdel_cost, replace_cost,
							  transpose_cost);
}

/* Levenshtein OP but with column externally allocated.  The result is
 * INT_MAX when the cutoff max was exceeded and LLONG_MAX for illegal UTF-8.
 * lng cells prevent large costs from wrapping before the minimum is known. */
static lng
levenshtein2(const char *x, const char *y, const size_t xlen, const size_t ylen,
	     lng *column, const int insdel_cost,
	     const int replace_cost, const int max)
{
	size_t i = 0, j = 0;
	lng min;
	lng last_diagonal, old_diagonal;
	uint32_t cx, cy;

	if (strNil(x) || strNil(y))
		return int_nil;

	if (xlen == ylen && (strcmp(x, y) == 0))
		return 0;

	for (i = 1; i <= xlen; i++)
		column[i] = (lng) i;

	for (j = 1; j <= ylen; j++) {
		column[0] = (lng) j;
		min = LLONG_MAX;
		const char *x_iter = x;
		y = nextchar(y, &cy);
		if (y == NULL)
			return LLONG_MAX;
		for (i = 1, last_diagonal = (lng) j - 1; i <= xlen; i++) {
			x_iter = nextchar(x_iter, &cx);
			if (x_iter == NULL)
				return LLONG_MAX;
			old_diagonal = column[i];
			column[i] = MIN3(column[i] + insdel_cost,
					 column[i - 1] + insdel_cost,
					 last_diagonal + (cx == cy ? 0 : replace_cost));
			last_diagonal = old_diagonal;
			if (last_diagonal < min)
				min = last_diagonal;
		}
		if (max != -1 && min > (lng) max)
			return INT_MAX;
	}
	return column[xlen];
}

static str
levenshtein(int *res, const char *x, const char *y, int insdel_cost,
	    int replace_cost, int max)
{
	size_t xlen, ylen;
	lng *column, distance;

	if (strNil(x) || strNil(y)) {
		*res = int_nil;
		return MAL_SUCCEED;
	}

	xlen = UTF8_strlen(x);
	ylen = UTF8_strlen(y);

	if (xlen == ylen && (strcmp(x, y) == 0)) {
		*res = 0;
		return MAL_SUCCEED;
	}

	allocator *ma = MT_thread_getallocator();
	allocator_state ma_state = ma_open(ma);

	column = ma_alloc(ma, (xlen + 1) * sizeof(lng));
	if (column == NULL) {
		ma_close(&ma_state);
		throw(MAL, "levenshtein", MAL_MALLOC_FAIL);
	}

	distance = levenshtein2(x, y, xlen, ylen, column, insdel_cost,
				replace_cost, max);
	ma_close(&ma_state);

	if (distance == LLONG_MAX)
		throw(MAL, "txtsim.levenshtein", "Illegal unicode code point");
	if (distance > INT_MAX || distance < INT_MIN)
		throw(MAL, "levenshtein", SQLSTATE(22003) "overflow in calculation");
	*res = (int) distance;
	return MAL_SUCCEED;
}

static str
TXTSIMlevenshtein(Client ctx, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	(void) ctx;
	(void) mb;
	int *res = getArgReference_int(stk, pci, 0);
	const char *x = *getArgReference_str(stk, pci, 1),
		*y = *getArgReference_str(stk, pci, 2);
	int insdel_cost, replace_cost;

	if (pci->argc == 3) {
		insdel_cost = 1;
		replace_cost = 1;
	} else if (pci->argc == 5 || pci->argc == 6) {
		insdel_cost = *getArgReference_int(stk, pci, 3);
		replace_cost = *getArgReference_int(stk, pci, 4);
		/* Backwards compatibility purposes */
		if (pci->argc == 6) {
			int transposition_cost = *getArgReference_int(stk, pci, 5);
			return dameraulevenshtein(res, x, y, insdel_cost, replace_cost,
						  transposition_cost);
		}
	} else {
		throw(MAL, "txtsim.levenshtein", RUNTIME_SIGNATURE_MISSING);
	}

	return levenshtein(res, x, y, insdel_cost, replace_cost, -1);;
}

static str
TXTSIMmaxlevenshtein(Client ctx, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	(void) ctx;
	(void) mb;
	int *res = getArgReference_int(stk, pci, 0);
	const char *x = *getArgReference_str(stk, pci, 1),
		*y = *getArgReference_str(stk, pci, 2);
	const int *k = getArgReference_int(stk, pci, 3);
	int insdel_cost, replace_cost;

	if (pci->argc == 4) {
		insdel_cost = 1;
		replace_cost = 1;
	} else if (pci->argc == 6) {
		insdel_cost = *getArgReference_int(stk, pci, 4);
		replace_cost = *getArgReference_int(stk, pci, 5);
	} else {
		throw(MAL, "txtsim.maxlevenshtein", RUNTIME_SIGNATURE_MISSING);
	}

	return levenshtein(res, x, y, insdel_cost, replace_cost, *k);
}

static str
BATTXTSIMmaxlevenshtein(Client ctx, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	(void) ctx;
	(void) mb;
	bat *res = getArgReference_bat(stk, pci, 0);
	bat *lid = getArgReference_bat(stk, pci, 1);
	bat *rid = getArgReference_bat(stk, pci, 2);
	int *k = getArgReference_int(stk, pci, 3);
	int insdel_cost = pci->argc == 6 ? *getArgReference_int(stk, pci, 4) : 1,
		replace_cost = pci->argc == 6 ? *getArgReference_int(stk, pci, 5) : 1;
	BAT *left = NULL, *right = NULL, *bn = NULL;
	BUN p, q;
	BATiter li, ri;
	lng *buffer = NULL;
	const char *lv, *rv;
	str msg = MAL_SUCCEED;
	size_t llen = 0, rlen = 0, maxlen = 0;
	lng d;
	bit v;
	allocator *ma = NULL;

	if ((left = BATdescriptor(*lid)) == NULL) {
		msg = createException(MAL, "battxtsim.maxlevenshtein",
				      SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto exit;
	}
	if ((right = BATdescriptor(*rid)) == NULL) {
		msg = createException(MAL, "battxtsim.maxlevenshtein",
				      SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto exit;
	}
	if (BATcount(left) != BATcount(right)) {
		msg = createException(MAL, "battxtsim.maxlevenshtein",
				      "Columns must be aligned");
		goto exit;
	}
	if ((bn = COLnew(0, TYPE_bit, BATcount(left), TRANSIENT)) == NULL) {
		msg = createException(MAL, "battxtsim.maxlevenshtein",
				      SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto exit;
	}

	li = bat_iterator(left);
	ri = bat_iterator(right);

	ma = MT_thread_getallocator();
	allocator_state ma_state = ma_open(ma);

	BATloop(&li, p, q) {
		lv = BUNtail(&li, p);
		rv = BUNtail(&ri, p);
		if (strNil(lv) || strNil(rv)) {
			v = bit_nil;
		} else {
			llen = UTF8_strlen(lv);
			rlen = UTF8_strlen(rv);
			if (abs((int) llen - (int) rlen) > (int) *k) {
				v = false;
			} else {
				if (llen > maxlen) {
					size_t osz = maxlen * sizeof(lng);
					maxlen = llen;
					if (buffer == NULL)
						buffer = ma_alloc(ma, (maxlen + 1) * sizeof(lng));
					else
						buffer = ma_realloc(ma, buffer, (maxlen + 1) * sizeof(lng), osz);
					if (buffer == NULL) {
						bat_iterator_end(&li);
						bat_iterator_end(&ri);
						msg = createException(MAL, "battxtsim.maxlevenshtein",
								      SQLSTATE(HY013) MAL_MALLOC_FAIL);
						goto exit;
					}
					d = levenshtein2(lv, rv, llen, rlen, buffer, insdel_cost,
							 replace_cost, (int) *k);
					v = (bit) (d <= (int) *k);
				}
				d = levenshtein2(lv, rv, llen, rlen, buffer, insdel_cost,
						 replace_cost, (int) *k);
				v = (bit) (d <= (lng) *k);
			}
		}
		if (BUNappend(bn, (const void *) &v, false) != GDK_SUCCEED) {
			bat_iterator_end(&li);
			bat_iterator_end(&ri);
			msg = createException(MAL, "battxtsim.maxlevenshtein",
					      "BUNappend failed");
			goto exit;
		}
	}
	bat_iterator_end(&li);
	bat_iterator_end(&ri);

	*res = bn->batCacheid;
	BBPkeepref(bn);
  exit:
	if (ma)
		ma_close(&ma_state);
	BBPreclaim(left);
	BBPreclaim(right);
	if (msg != MAL_SUCCEED)
		BBPreclaim(bn);
	return msg;
}

#define JARO_WINKLER_SCALING_FACTOR 0.1
#define JARO_WINKLER_PREFIX_LEN 4

typedef struct {
	size_t matches;				/* accumulator for number of matches for this item */
	BUN o;						/* position in the BAT */
	const char *val;			/* string value */
	int *cp_sequence;			/* string as array of Unicode codepoints */
	int len;					/* string length in characters (multi-byte characters count as 1) */
	int cp_seq_len;				/* string length in bytes */
	uint64_t abm;				/* 64bit alphabet bitmap */
	int abm_popcount;			/* hamming weight of abm */
} str_item;

static inline int
popcount64(uint64_t x)
{
#ifdef __has_builtin
#if __has_builtin(__builtin_popcountll)
	return (int) __builtin_popcountll(x);
#define BUILTIN_USED
#endif
#endif
#ifndef BUILTIN_USED
#if defined(_MSC_VER)
#if SIZEOF_OID == 4
	/* no __popcnt64 on 32 bit Windows */
	return (int) (__popcnt((uint32_t) x) + __popcnt((uint32_t) (x >> 32)));
#else
	return (int) __popcnt64(x);
#endif
#else
	x = (x & UINT64_C(0x5555555555555555)) + ((x >> 1) & UINT64_C(0x5555555555555555));
	x = (x & UINT64_C(0x3333333333333333)) + ((x >> 2) & UINT64_C(0x3333333333333333));
	x = (x & UINT64_C(0x0F0F0F0F0F0F0F0F)) + ((x >> 4) & UINT64_C(0x0F0F0F0F0F0F0F0F));
	return (int) ((x * UINT64_C(0x0101010101010101)) >> 56);
#endif
#endif
#undef BUILTIN_USED
}

static int
str_item_lenrev_cmp(const void *a, const void *b)
{
	return ((int) ((str_item *) b)->len - (int) ((str_item *) a)->len);
}

static str
str_2_codepointseq(allocator *ma, str_item *s)
{
	const uint8_t *p = (const uint8_t *) s->val;

	if (s->len == 0) {
		s->cp_sequence = NULL;
		return MAL_SUCCEED;
	}
	s->cp_sequence = ma_alloc(ma, s->len * sizeof(int));
	if (s->cp_sequence == NULL)
		throw(MAL, "str_2_byteseq", SQLSTATE(HY013) MAL_MALLOC_FAIL);

	uint32_t state = 0;
	uint32_t codepoint;
	uint32_t *buf = (uint32_t *) s->cp_sequence;
	while (*p) {
		switch (decode(&state, &codepoint, *p++)) {
		case UTF8_ACCEPT:
			*buf++ = codepoint;
			break;
		case UTF8_REJECT:
			throw(MAL, "str_2_byteseq", SQLSTATE(42000) "Illegal unicode code point");
		default:
			break;
		}
	}
	return MAL_SUCCEED;
}

static void
str_alphabet_bitmap(str_item *s)
{
	int i;

	s->abm = UINT64_C(0);

	for (i = 0; i < s->len; i++)
		s->abm |= UINT64_C(1) << (s->cp_sequence[i] % 64);

	s->abm_popcount = popcount64(s->abm);
}

static inline double
jarowinkler_lp(const str_item *a, const str_item *b)
{
	unsigned int l;

	/* calculate common string prefix up to prefixlen chars */
	l = 0;
	for (int i = 0; i < MIN3(a->len, b->len, JARO_WINKLER_PREFIX_LEN); i++)
		l += (a->cp_sequence[i] == b->cp_sequence[i]);

	return (double) l *JARO_WINKLER_SCALING_FACTOR;
}

static inline double
jarowinkler(const str_item *x, const str_item *y, double lp, int *x_flags,
	    int *y_flags)
{
	int xlen = x->len, ylen = y->len;
	int range = MAX(0, MAX(xlen, ylen) / 2 - 1);
	int *x1 = x->cp_sequence, *x2 = y->cp_sequence;
	int m = 0, t = 0;
	int i, j, l;
	double dw;

	if (!xlen || !ylen)
		return 0.0;
	for (i = 0; i < xlen; i++)
		x_flags[i] = 0;
	for (i = 0; i < ylen; i++)
		y_flags[i] = 0;
	/* matching chars */
	for (i = 0; i < ylen; i++) {
		for (j = MAX(i - range, 0), l = MIN(i + range + 1, xlen); j < l; j++) {
			if (x2[i] == x1[j] && !x_flags[j]) {
				x_flags[j] = 1;
				y_flags[i] = 1;
				m++;
				break;
			}
		}
	}
	if (!m)
		return 0.0;
	/* char transpositions */
	l = 0;
	for (i = 0; i < ylen; i++) {
		if (y_flags[i] == 1) {
			for (j = l; j < xlen; j++) {
				if (x_flags[j] == 1) {
					l = j + 1;
					break;
				}
			}
			if (x2[i] != x1[j])
				t++;
		}
	}
	t /= 2;

	/* jaro similarity */
	dw = (((double) m / xlen) + ((double) m / ylen) +
	      ((double) (m - t) / m)) / 3.0;
	/* calculate common string prefix up to prefixlen chars */
	if (lp == -1)
		lp = jarowinkler_lp(x, y);
	/* jaro-winkler similarity */
	dw = dw + (lp * (1 - dw));
	return dw;
}

static str
TXTSIMjarowinkler(Client ctx, dbl *res, const char *const *x, const char *const *y)
{
	int *x_flags = NULL, *y_flags = NULL;
	str_item xi, yi;
	str msg = MAL_SUCCEED;

	(void) ctx;
	if (strNil(*x) || strNil(*y)) {
		*res = dbl_nil;
		return MAL_SUCCEED;
	}
	xi = (str_item) {
		.val = *x,
		.len = UTF8_strlen(*x),
	};
	yi = (str_item) {
		.val = *y,
		.len = UTF8_strlen(*y),
	};
	if (xi.len == 0 || yi.len == 0) {
		*res = 0;
		return MAL_SUCCEED;
	}

	allocator *ma = MT_thread_getallocator();
	allocator_state ma_state = ma_open(ma);

	if ((msg = str_2_codepointseq(ma, &xi)) != MAL_SUCCEED)
		goto bailout;

	if ((msg = str_2_codepointseq(ma, &yi)) != MAL_SUCCEED)
		goto bailout;

	x_flags = ma_alloc(ma, xi.len * sizeof(int));
	y_flags = ma_alloc(ma, yi.len * sizeof(int));

	if (x_flags == NULL || y_flags == NULL)
		goto bailout;

	*res = jarowinkler(&xi, &yi, -1, x_flags, y_flags);

  bailout:
	ma_close(&ma_state);
	return msg;
}

static str
TXTSIMminjarowinkler(Client ctx, bit *res, const char *const *x, const char *const *y, const dbl *threshold)
{
	(void) ctx;
	str msg = MAL_SUCCEED;
	double s = 1;

	msg = TXTSIMjarowinkler(ctx, &s, x, y);
	if (msg != MAL_SUCCEED)
		throw(MAL, "txt.minjarowinkler", OPERATION_FAILED);

	*res = (s >= *threshold);
	return MAL_SUCCEED;
}

#undef VALUE
#undef APPEND
#define VALUE(s, x) ((off = VarHeapVal(s##vals, (x), s##width)) == 0 ? str_nil : s##vars + off)
#define APPEND(b, o) (((oid *) b->theap->base)[b->batCount++] = (o))

#define PREP_BAT_STRITEM(B, CI, SI)					\
	do {								\
		for (n = 0; n < CI.ncand; n++) {			\
			SI[n].matches = 0;				\
			SI[n].o = canditer_next(&CI);			\
			SI[n].val = VALUE(B, SI[n].o - B->hseqbase);	\
			SI[n].cp_sequence = NULL;			\
			SI[n].len = UTF8_strlen(SI[n].val);		\
			SI[n].cp_seq_len = str_strlen(SI[n].val);	\
			if ((msg = str_2_codepointseq(ma, &SI[n])) != MAL_SUCCEED) \
				goto exit;				\
			str_alphabet_bitmap(&SI[n]);			\
		}							\
	} while (false)

#define FINALIZE_BATS(L, R, LCI, RCI, LSI, RSI)		\
	do {						\
		assert(BATcount(L) == BATcount(R));	\
		BATsetcount(L, BATcount(L));		\
		BATsetcount(R, BATcount(R));		\
		for (n = 0; n < LCI.ncand; n++) {	\
			if (LSI[n].matches > 1) {	\
				L->tkey = false;	\
				break;			\
			}				\
		}					\
		if (n == LCI.ncand) {			\
			L->tkey = true;			\
		}					\
		for (n = 0; n < RCI.ncand; n++) {	\
			if (RSI[n].matches > 1) {	\
				R->tkey = false;	\
				break;			\
			}				\
		}					\
		if (n == RCI.ncand) {			\
			R->tkey = true;			\
		}					\
		BATordered(L);				\
		BATordered(R);				\
		L->theap->dirty |= BATcount(L) > 0;	\
		R->theap->dirty |= BATcount(R) > 0;	\
	} while (false)

static inline int
maxlevenshtein_extcol_stritem(const str_item *si1, const str_item *si2,
			      unsigned int *column, const int k)
{
	unsigned int lastdiag, olddiag;
	int c1, c2, x, y;
	unsigned int min;
	int s1len = si1->len, s2len = si2->len;
	int *s1 = si1->cp_sequence, *s2 = si2->cp_sequence;
	/* first test if the strings are equal */
	if (s1len == s2len) {
		for (x = 0; x < s1len; x++)
			if (s1[x] != s2[x])
				break;
		if (x == s1len)
			return 0;
	}
	for (y = 1; y <= s1len; y++)
		column[y] = y;
	for (x = 1; x <= s2len; x++) {
		c2 = s2[x - 1];
		column[0] = x;
		min = INT_MAX;
		for (y = 1, lastdiag = x - 1; y <= s1len; y++) {
			olddiag = column[y];
			c1 = s1[y - 1];
			column[y] = MIN3(column[y] + 1, column[y - 1] + 1, lastdiag + (c1 == c2 ? 0 : 1));
			lastdiag = olddiag;
			if (lastdiag < min)
				min = lastdiag;
		}
		if (min > (unsigned int) k)
			return INT_MAX;
	}
	return column[s1len];
}

static str
maxlevenshteinjoin(BAT **r1, BAT **r2, BAT *l, BAT *r, BAT *sl, BAT *sr, int k)
{
	BAT *r1t = NULL, *r2t = NULL;
	BUN n;
	struct canditer lci, rci;
	const char *lvals, *rvals, *lvars, *rvars;;
	var_t off;
	uint32_t lwidth, rwidth;
	int d;
	str_item *lsi = NULL, *rsi = NULL;
	str msg = MAL_SUCCEED;
	unsigned int *buffer = NULL;

	assert(ATOMtype(l->ttype) == ATOMtype(r->ttype));
	assert(ATOMtype(l->ttype) == TYPE_str);

	canditer_init(&lci, l, sl);
	canditer_init(&rci, r, sr);

	allocator *ma = MT_thread_getallocator();
	allocator_state ma_state = ma_open(ma);

	lvals = (const char *) Tloc(l, 0);
	rvals = (const char *) Tloc(r, 0);
	lvars = l->tvheap->base;
	rvars = r->tvheap->base;
	lwidth = l->twidth;
	rwidth = r->twidth;

	if ((r1t = COLnew(0, TYPE_oid, lci.ncand, TRANSIENT)) == NULL ||
	    (r2t = COLnew(0, TYPE_oid, rci.ncand, TRANSIENT)) == NULL) {
		reclaim_bats(2, r1t, r2t);
		msg = createException(MAL, "txtsim.maxlevenshteinjoin",
				      SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto exit;
	}

	if (lci.ncand == 0 || rci.ncand == 0)
		goto exit1;

	r1t->tsorted = r1t->trevsorted = false;
	r2t->tsorted = r2t->trevsorted = false;

	if ((lsi = ma_alloc(ma, lci.ncand * sizeof(str_item))) == NULL ||
	    (rsi = ma_alloc(ma, rci.ncand * sizeof(str_item))) == NULL) {
		reclaim_bats(2, r1t, r2t);
		msg = createException(MAL, "txtsim.maxlevenshteinjoin",
				      SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto exit;
	}

	PREP_BAT_STRITEM(l, lci, lsi);
	PREP_BAT_STRITEM(r, rci, rsi);
	qsort(lsi, lci.ncand, sizeof(str_item), str_item_lenrev_cmp);
	qsort(rsi, rci.ncand, sizeof(str_item), str_item_lenrev_cmp);

	if ((buffer = ma_alloc(ma, (lsi[0].len + 1) * sizeof(int))) == NULL) {
		msg = createException(MAL, "txtsim.maxlevenshteinjoin",
				      SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto exit;
	}

	/* join loop */
	for (BUN lstart = 0, rstart = 0; rstart < rci.ncand; rstart++) {
		for (n = lstart; n < lci.ncand; n++) {
			/* first and cheapest filter */
			if ((lsi[n].len) > k + rsi[rstart].len) {
				lstart++;
				continue;		/* no possible matches yet for this r */
			} else if (rsi[rstart].len > k + lsi[n].len) {
				break;			/* no more possible matches from this r */
			}
			/* filter by comparing alphabet bitmaps (imprecise but fast filter) */
			d = MAX(lsi[n].abm_popcount,
				rsi[rstart].abm_popcount) -
				popcount64(lsi[n].abm & rsi[rstart].abm);
			if (d > k)
				continue;
			/* final and most expensive test: Levenshtein distance */
			d = maxlevenshtein_extcol_stritem(&lsi[n], &rsi[rstart], buffer,
							  (const unsigned int) k);
			if (d > k)
				continue;
			/* The match test succeeded */
			lsi[n].matches++;
			rsi[rstart].matches++;
			if (bunfastappOID(r1t, lsi[n].o) != GDK_SUCCEED) {
				reclaim_bats(2, r1t, r2t);
				msg = createException(MAL, "txtsim.maxlevenshteinjoin",
						      OPERATION_FAILED "Failed bun append");
				goto exit;
			}
			if (bunfastappOID(r2t, rsi[rstart].o) != GDK_SUCCEED) {
				reclaim_bats(2, r1t, r2t);
				msg = createException(MAL, "txtsim.maxlevenshteinjoin",
						      OPERATION_FAILED "Failed bun append");
				goto exit;
			}
		}
	}

	FINALIZE_BATS(r1t, r2t, lci, rci, lsi, rsi);
  exit1:
	*r1 = r1t;
	*r2 = r2t;

  exit:
	ma_close(&ma_state);
	return msg;
}

static str
TXTSIMmaxlevenshteinjoin(Client ctx, bat *r1, bat *r2, const bat *lid, const bat *rid,
			 const bat *kid, const bat *slid, const bat *srid,
			 const bit *nil_matches, const lng *estimate,
			 const bit *anti)
{
	(void) nil_matches;
	(void) estimate;
	(void) anti;
	(void) ctx;

	BAT *bleft = NULL, *bright = NULL, *bk = NULL,
		*bcandleft = NULL, *bcandright = NULL, *r1t = NULL, *r2t = NULL;
	int k = 0;
	str msg = MAL_SUCCEED;

	if ((bleft = BATdescriptor(*lid)) == NULL ||
	    (bright = BATdescriptor(*rid)) == NULL ||
	    (bk = BATdescriptor(*kid)) == NULL) {
		msg = createException(MAL, "txtsim.maxlevenshteinjoin",
				      SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto exit;
	}

	if ((*slid != bat_nil && (bcandleft = BATdescriptor(*slid)) == NULL) ||
	    (*srid != bat_nil && (bcandright = BATdescriptor(*srid)) == NULL)) {
		msg = createException(MAL, "txtsim.maxlevenshteinjoin",
				      SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto exit;
	}

	if (BATcount(bk) > 0) {
		BATiter ki = bat_iterator(bk);
		k = *(int *) BUNtloc(&ki, 0);
		bat_iterator_end(&ki);
	}

	if ((msg = maxlevenshteinjoin(&r1t, &r2t, bleft, bright, bcandleft, bcandright, k)) != MAL_SUCCEED)
		goto exit;

	*r1 = r1t->batCacheid;
	*r2 = r2t->batCacheid;
	BBPkeepref(r1t);
	BBPkeepref(r2t);

  exit:
	reclaim_bats(5, bleft, bright, bcandleft, bcandright, bk);
	if (msg != MAL_SUCCEED)
		reclaim_bats(2, r1t, r2t);
	return msg;
}

static inline void
jarowinkler_rangebounds(int *lb, int *ub, const str_item *a, const double lp,
			const double threshold)
{
	*lb = (int) floor(3.0 * a->len * (threshold - lp) / (1.0 - lp) -
			  (2.0 * a->len));
	*ub = (int) ceil(a->len / ((3.0 * (threshold - lp) / (1.0 - lp)) - 2.0));
}

/* version with given lp and m, and t = 0*/
static inline double
jarowinkler_lp_m_t0(const str_item *lsi, const str_item *rsi, double lp, int m)
{
	double dw;
	/* Jaro similarity */
	dw = (((double) m / lsi->len) + ((double) m / rsi->len) + 1.0) / 3.0;
	/* Jaro-Winkler similarity */
	dw = dw + (lp * (1 - dw));
	return dw;
}

static str
minjarowinklerjoin(BAT **r1, BAT **r2, BAT *l, BAT *r, BAT *sl, BAT *sr,
		   const dbl threshold)
{
	BAT *r1t = NULL, *r2t = NULL;
	BUN n;
	struct canditer lci, rci;
	const char *lvals, *rvals, *lvars, *rvars;
	var_t off;
	uint32_t lwidth, rwidth;
	int lb = 0, ub = 0, m = -1, *x_flags = NULL, *y_flags = NULL;
	str_item *ssl = NULL, *ssr = NULL, shortest;
	str msg = MAL_SUCCEED;
	const bool sliding_window_allowed = threshold > (2.01 + JARO_WINKLER_PREFIX_LEN * JARO_WINKLER_SCALING_FACTOR) / 3.0;
	double s, lp = 0;

	allocator *ma = MT_thread_getallocator();
	allocator_state ma_state = ma_open(ma);

	assert(ATOMtype(l->ttype) == ATOMtype(r->ttype));
	assert(ATOMtype(l->ttype) == TYPE_str);

	canditer_init(&lci, l, sl);
	canditer_init(&rci, r, sr);

	lvals = (const char *) Tloc(l, 0);
	rvals = (const char *) Tloc(r, 0);
	assert(r->ttype);
	lvars = l->tvheap->base;
	rvars = r->tvheap->base;
	lwidth = l->twidth;
	rwidth = r->twidth;

	if ((r1t = COLnew(0, TYPE_oid, lci.ncand, TRANSIENT)) == NULL ||
	    (r2t = COLnew(0, TYPE_oid, rci.ncand, TRANSIENT)) == NULL) {
		reclaim_bats(2, r1t, r2t);
		msg = createException(MAL, "txtsim.minjarowinklerjoin",
				      SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto exit;
	}

	if (lci.ncand == 0 || rci.ncand == 0 || threshold > 1.0)
		goto exit1;

	r1t->tsorted = r1t->trevsorted = false;
	r2t->tsorted = r2t->trevsorted = false;

	if ((ssl = ma_alloc(ma, lci.ncand * sizeof(str_item))) == NULL ||
	    (ssr = ma_alloc(ma, rci.ncand * sizeof(str_item))) == NULL) {
		reclaim_bats(2, r1t, r2t);
		msg = createException(MAL, "txtsim.maxlevenshteinjoin",
				      SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto exit;
	}

	PREP_BAT_STRITEM(l, lci, ssl);
	PREP_BAT_STRITEM(r, rci, ssr);
	qsort(ssl, lci.ncand, sizeof(str_item), str_item_lenrev_cmp);
	qsort(ssr, rci.ncand, sizeof(str_item), str_item_lenrev_cmp);

	if ((x_flags = ma_alloc(ma, ssl[0].len * sizeof(int))) == NULL ||
	    (y_flags = ma_alloc(ma, ssr[0].len * sizeof(int))) == NULL) {
		msg = createException(MAL, "txtsim.minjarowinklerjoin",
				      SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto exit;
	}
	// lp used for filters. Use -1 for actual JW (forces to compute actual lp)
	lp = JARO_WINKLER_PREFIX_LEN * JARO_WINKLER_SCALING_FACTOR;

	/* join loop */
	for (BUN lstart = 0, rstart = 0; rstart < rci.ncand; rstart++) {
		if (sliding_window_allowed)
			jarowinkler_rangebounds(&lb, &ub, &ssr[rstart], lp, threshold);
		for (n = lstart; n < lci.ncand; n++) {
			/* Update sliding window */
			/* This is the first and cheapest filter */
			if (sliding_window_allowed) {
				if (ssl[n].len > ub) {	/* no possible matches yet for this r */
					lstart++;
					continue;
				}
				if (ssl[n].len < lb) {	/* no more possible matches from this r */
					break;
				}
			}
			/* filter by comparing alphabet bitmaps */
			/* find the best possible m: the length of the shorter string
			 * minus the number of characters that surely cannot match */
			shortest = ssl[n].len < ssr[rstart].len ? ssl[n] : ssr[rstart];
			m = shortest.len - popcount64(shortest.abm -
						      (ssl[n].abm & ssr[rstart].abm));
			/* equivalent to:
			   m = shortest.len - popcount64(shortest.abm & (~(ssl[n].abm & ssr[rstart].abm))); */
			s = jarowinkler_lp_m_t0(&ssl[n], &ssr[rstart], lp, m);
			if (s < threshold) {
				continue;
			}
			/* final and most expensive test: Jaro-Winkler similarity */
			s = jarowinkler(&ssl[n], &ssr[rstart], -1, x_flags, y_flags);
			if (s < threshold) {
				continue;
			}
			/* The match test succeeded */
			ssl[n].matches++;
			ssr[rstart].matches++;
			if (bunfastappOID(r1t, ssl[n].o) != GDK_SUCCEED) {
				reclaim_bats(2, r1t, r2t);
				msg = createException(MAL, "txtsim.maxlevenshteinjoin",
						      OPERATION_FAILED "Failed bun append");
				goto exit;
			}
			if (bunfastappOID(r2t, ssr[rstart].o) != GDK_SUCCEED) {
				reclaim_bats(2, r1t, r2t);
				msg = createException(MAL, "txtsim.maxlevenshteinjoin",
						      OPERATION_FAILED "Failed bun append");
				goto exit;
			}
		}
	}

	FINALIZE_BATS(r1t, r2t, lci, rci, ssl, ssr);
  exit1:
	*r1 = r1t;
	*r2 = r2t;

  exit:
	ma_close(&ma_state);
	return msg;
}

static str
TXTSIMminjarowinklerjoin(Client ctx, bat *r1, bat *r2, const bat *lid, const bat *rid,
			 const bat *thresholdid, const bat *slid,
			 const bat *srid, const bit *nil_matches,
			 const lng *estimate, const bit *anti)
{
	(void) nil_matches;
	(void) estimate;
	(void) anti;
	(void) ctx;

	BAT *bleft = NULL, *bright = NULL,
		*bcandleft = NULL, *bcandright = NULL, *bthreshold = NULL,
		*r1t = NULL, *r2t = NULL;
	dbl threshold = 1;
	str msg = MAL_SUCCEED;

	if ((bleft = BATdescriptor(*lid)) == NULL ||
	    (bright = BATdescriptor(*rid)) == NULL ||
	    (bthreshold = BATdescriptor(*thresholdid)) == NULL) {
		msg = createException(MAL, "txtsim.minjarowinklerjoin",
				      SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto exit;
	}

	if ((*slid != bat_nil && (bcandleft = BATdescriptor(*slid)) == NULL) ||
	    (*srid != bat_nil && (bcandright = BATdescriptor(*srid)) == NULL)) {
		msg = createException(MAL, "txtsim.minjarowinklerjoin",
				      SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto exit;
	}

	if (BATcount(bthreshold) > 0) {
		BATiter thresholdi = bat_iterator(bthreshold);
		threshold = *(dbl *) BUNtail(&thresholdi, 0);
		bat_iterator_end(&thresholdi);
	}

	if ((msg = minjarowinklerjoin(&r1t, &r2t, bleft, bright, bcandleft, bcandright, threshold)) != MAL_SUCCEED)
		goto exit;

	*r1 = r1t->batCacheid;
	*r2 = r2t->batCacheid;
	BBPkeepref(r1t);
	BBPkeepref(r2t);

  exit:
	reclaim_bats(5, bleft, bright, bcandleft, bcandright, bthreshold);
	if (msg != MAL_SUCCEED)
		reclaim_bats(2, r1t, r2t);
	return msg;
}

#define SoundexLen 4			/* length of a soundex code */
#define SoundexKey "Z000"		/* default key for soundex code */

/* set letter values */
static const int Code[] = { 0, 1, 2, 3, 0, 1,
	2, 0, 0, 2, 2, 4,
	5, 5, 0, 1, 2, 6,
	2, 3, 0, 1, 0, 2, 0, 2
};

static inline char
SCode(unsigned char c)
{
	if (c == 95)
		return (2);				/* german sz */
	return (Code[toupper(c) - 'A']);
}

static str
soundex_code(const char *Name, char *Key)
{
	char LastLetter;
	int Index;

	for (const char *p = Name; *p; p++)
		if ((*p & 0x80) != 0)
			throw(MAL, "soundex",
			      SQLSTATE(42000)
			      "Soundex function not available for non ASCII strings");

	/* set default key */
	strcpy(Key, SoundexKey);

	/* keep first letter */
	Key[0] = *Name;
	if (!isupper((unsigned char) (Key[0])))
		Key[0] = toupper(Key[0]);

	LastLetter = *Name;
	if (!*Name)
		return MAL_SUCCEED;
	Name++;

	/* scan rest of string */
	for (Index = 1; (Index <SoundexLen) &&*Name; Name++) {
		/* use only letters */
		if (isalpha((unsigned char) (*Name))) {
			/* ignore duplicate successive chars */
			if (LastLetter != *Name) {
				/* new LastLetter */
				LastLetter = *Name;

				/* ignore letters with code 0 */
				if (SCode(*Name) != 0) {
					Key[Index] = '0' + SCode(*Name);
					Index ++;
				}
			}
		}
	}
	return MAL_SUCCEED;
}

static str
soundex(Client ctx, str *res, const char *const *Name)
{
	(void) ctx;
	allocator *ma = ctx->curprg->def->ma;
	str msg = MAL_SUCCEED;

	if (strNil(*Name)) {
		*res = (char *) str_nil;
		if (*res == NULL)
			throw(MAL, "soundex", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		return MAL_SUCCEED;
	}

	*res = (str) ma_alloc(ma, sizeof(char) * (SoundexLen + 1));
	if (*res == NULL)
		throw(MAL, "soundex", SQLSTATE(HY013) MAL_MALLOC_FAIL);

	/* calculate Key for Name */
	if ((msg = soundex_code(*Name, *res))) {
		*res = NULL;
		return msg;
	}
	return msg;
}

static str
stringdiff(Client ctx, int *res, const char *const *s1, const char *const *s2)
{
	(void) ctx;
	str r = MAL_SUCCEED;
	char *S1 = NULL, *S2 = NULL;

	r = soundex(ctx, &S1, s1);
	if (r != MAL_SUCCEED)
		return r;
	r = soundex(ctx, &S2, s2);
	if (r != MAL_SUCCEED) {
		return r;
	}
	r = TXTSIMdameraulevenshtein1(ctx, res, &(const char *){S1}, &(const char *){S2});
	return r;
}

/******************************
 * QGRAMNORMALIZE
 *
 * This function 'normalizes' a string so valid q-grams can  be made of it:
 * All characters are transformed to uppercase, and all characters
 * which are not letters or digits are stripped to a single space.
 *
 * qgramnormalize("Hallo, allemaal!").print(); --> "HALLO ALLEMAAL"
 * qgramnormalize(" '' t ' est").print(); --> [ "T EST" ]
 *
 *****************************/
static str
qgram_normalize(Client ctx, str *res, const char *const *Input)
{
	allocator *ma = ctx->curprg->def->ma;
	const char *input = *Input;
	int i, j = 0;
	char c, last = ' ';

	if (strNil(*Input)) {
		*res = (char *) str_nil;
		return MAL_SUCCEED;
	}
	*res = (str) ma_alloc(ma, sizeof(char) * (strlen(input) + 1));	/* normalized strings are never longer than original */
	if (*res == NULL)
		throw(MAL, "txtsim.qgramnormalize", SQLSTATE(HY013) MAL_MALLOC_FAIL);

	for (i = 0; input[i]; i++) {
		c = toupper(input[i]);
		if (!(('A' <= c && c <= 'Z') || isdigit((unsigned char) c)))
			c = ' ';
		if (c != ' ' || last != ' ') {
			(*res)[j++] = c;
		}
		last = c;
	}
	(*res)[j] = 0;
	/* strip final whitespace */
	while (j > 0 && (*res)[--j] == ' ')
		(*res)[j] = 0;

	return MAL_SUCCEED;
}

static str
qgram_selfjoin(Client ctx, bat *res1, bat *res2, bat *qid, bat *bid, bat *pid, bat *lid,
	       flt *c, int *k)
{
	(void) ctx;
	BAT *qgram, *id, *pos, *len;
	BUN n;
	BUN i, j;
	BAT *bn, *bn2;
	oid *qbuf;
	int *ibuf;
	int *pbuf;
	int *lbuf;
	str msg = MAL_SUCCEED;

	qgram = BATdescriptor(*qid);
	id = BATdescriptor(*bid);
	pos = BATdescriptor(*pid);
	len = BATdescriptor(*lid);
	if (qgram == NULL || id == NULL || pos == NULL || len == NULL) {
		BBPreclaim(qgram);
		BBPreclaim(id);
		BBPreclaim(pos);
		BBPreclaim(len);
		throw(MAL, "txtsim.qgramselfjoin",
		      SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}

	BATiter qgrami = bat_iterator(qgram);
	BATiter idi = bat_iterator(id);
	BATiter posi = bat_iterator(pos);
	BATiter leni = bat_iterator(len);
	if (qgrami.type != TYPE_oid)
		msg = createException(MAL, "txtsim.qgramselfjoin",
				      SEMANTIC_TYPE_MISMATCH
				      ": tail of BAT qgram must be oid");
	else if (idi.type != TYPE_int)
		msg = createException(MAL, "txtsim.qgramselfjoin",
				      SEMANTIC_TYPE_MISMATCH
				      ": tail of BAT id must be int");
	else if (posi.type != TYPE_int)
		msg = createException(MAL, "txtsim.qgramselfjoin",
				      SEMANTIC_TYPE_MISMATCH
				      ": tail of BAT pos must be int");
	else if (leni.type != TYPE_int)
		msg = createException(MAL, "txtsim.qgramselfjoin",
				      SEMANTIC_TYPE_MISMATCH
				      ": tail of BAT len must be int");
	if (msg) {
		bat_iterator_end(&qgrami);
		bat_iterator_end(&idi);
		bat_iterator_end(&posi);
		bat_iterator_end(&leni);
		BBPunfix(qgram->batCacheid);
		BBPunfix(id->batCacheid);
		BBPunfix(pos->batCacheid);
		BBPunfix(len->batCacheid);
		return msg;
	}

	n = BATcount(qgram);

	/* if (BATcount(qgram)>1 && !qgrami.sorted) throw(MAL, "txtsim.qgramselfjoin", SEMANTIC_TYPE_MISMATCH); */

	if (!ALIGNsynced(qgram, id))
		msg = createException(MAL, "txtsim.qgramselfjoin",
				      SEMANTIC_TYPE_MISMATCH
				      ": qgram and id are not synced");

	else if (!ALIGNsynced(qgram, pos))
		msg = createException(MAL, "txtsim.qgramselfjoin",
				      SEMANTIC_TYPE_MISMATCH
				      ": qgram and pos are not synced");
	else if (!ALIGNsynced(qgram, len))
		msg = createException(MAL, "txtsim.qgramselfjoin",
				      SEMANTIC_TYPE_MISMATCH
				      ": qgram and len are not synced");

	else if (qgrami.width != ATOMsize(qgrami.type))
		msg = createException(MAL, "txtsim.qgramselfjoin",
				      SEMANTIC_TYPE_MISMATCH
				      ": qgram is not a true void bat");
	else if (idi.width != ATOMsize(idi.type))
		msg = createException(MAL, "txtsim.qgramselfjoin",
				      SEMANTIC_TYPE_MISMATCH
				      ": id is not a true void bat");

	else if (posi.width != ATOMsize(posi.type))
		msg = createException(MAL, "txtsim.qgramselfjoin",
				      SEMANTIC_TYPE_MISMATCH
				      ": pos is not a true void bat");
	else if (leni.width != ATOMsize(leni.type))
		msg = createException(MAL, "txtsim.qgramselfjoin",
				      SEMANTIC_TYPE_MISMATCH
				      ": len is not a true void bat");
	if (msg) {
		bat_iterator_end(&qgrami);
		bat_iterator_end(&idi);
		bat_iterator_end(&posi);
		bat_iterator_end(&leni);
		BBPunfix(qgram->batCacheid);
		BBPunfix(id->batCacheid);
		BBPunfix(pos->batCacheid);
		BBPunfix(len->batCacheid);
		return msg;
	}

	bn = COLnew(0, TYPE_int, n, TRANSIENT);
	bn2 = COLnew(0, TYPE_int, n, TRANSIENT);
	if (bn == NULL || bn2 == NULL) {
		bat_iterator_end(&qgrami);
		bat_iterator_end(&idi);
		bat_iterator_end(&posi);
		bat_iterator_end(&leni);
		BBPreclaim(bn);
		BBPreclaim(bn2);
		BBPunfix(qgram->batCacheid);
		BBPunfix(id->batCacheid);
		BBPunfix(pos->batCacheid);
		BBPunfix(len->batCacheid);
		throw(MAL, "txtsim.qgramselfjoin", SQLSTATE(HY013) MAL_MALLOC_FAIL);
	}

	qbuf = (oid *) qgrami.base;
	ibuf = (int *) idi.base;
	pbuf = (int *) posi.base;
	lbuf = (int *) leni.base;
	for (i = 0; i < n - 1; i++) {
		for (j = i + 1;
		     (j < n && qbuf[j] == qbuf[i]
		      && pbuf[j] <= (pbuf[i] + (*k + *c * MIN(lbuf[i], lbuf[j]))));
		     j++) {
			if (ibuf[i] != ibuf[j]
			    && abs(lbuf[i] - lbuf[j]) <= (*k + *c * MIN(lbuf[i], lbuf[j]))) {
				if (BUNappend(bn, ibuf + i, false) != GDK_SUCCEED
				    || BUNappend(bn2, ibuf + j, false) != GDK_SUCCEED) {
					bat_iterator_end(&qgrami);
					bat_iterator_end(&idi);
					bat_iterator_end(&posi);
					bat_iterator_end(&leni);
					BBPunfix(qgram->batCacheid);
					BBPunfix(id->batCacheid);
					BBPunfix(pos->batCacheid);
					BBPunfix(len->batCacheid);
					BBPreclaim(bn);
					BBPreclaim(bn2);
					throw(MAL, "txtsim.qgramselfjoin",
					      SQLSTATE(HY013) MAL_MALLOC_FAIL);
				}
			}
		}
	}
	bat_iterator_end(&qgrami);
	bat_iterator_end(&idi);
	bat_iterator_end(&posi);
	bat_iterator_end(&leni);

	BBPunfix(qgram->batCacheid);
	BBPunfix(id->batCacheid);
	BBPunfix(pos->batCacheid);
	BBPunfix(len->batCacheid);

	*res1 = bn->batCacheid;
	BBPkeepref(bn);
	*res2 = bn2->batCacheid;
	BBPkeepref(bn2);

	return MAL_SUCCEED;
}

/* copy up to utf8len UTF-8 encoded characters from src to buf
 * stop early if buf (size given by bufsize) is too small, or if src runs out
 * return number of UTF-8 characters copied (excluding NUL)
 * close with NUL if enough space */
static size_t
utf8strncpy(char *buf, size_t bufsize, const char *src, size_t utf8len)
{
	size_t cnt = 0;

	while (utf8len != 0 && *src != 0 && bufsize != 0) {
		bufsize--;
		utf8len--;
		cnt++;
		if (((*buf++ = *src++) & 0x80) != 0) {
			while ((*src & 0xC0) == 0x80 && bufsize != 0) {
				*buf++ = *src++;
				bufsize--;
			}
		}
	}
	if (bufsize != 0)
		*buf = 0;
	return cnt;
}

static str
str_2_qgrams(Client ctx, bat *ret, const char *const *val)
{
	allocator *ma = MT_thread_getallocator();
	allocator_state ma_state = ma_open(ma);
	BAT *bn;
	size_t i, len = strlen(*val) + 5;
	str s = ma_alloc(ma, len);
	char qgram[4 * 6 + 1];		/* 4 UTF-8 code points plus NULL byte */

	(void) ctx;
	if (s == NULL)
		throw(MAL, "txtsim.str2qgram", SQLSTATE(HY013) MAL_MALLOC_FAIL);
	strcpy(s, "##");
	strcpy(s + 2, *val);
	strcpy(s + len - 3, "$$");
	bn = COLnew(0, TYPE_str, (BUN) strlen(*val), TRANSIENT);
	if (bn == NULL) {
		ma_close(&ma_state);
		throw(MAL, "txtsim.str2qgram", SQLSTATE(HY013) MAL_MALLOC_FAIL);
	}

	i = 0;
	while (s[i]) {
		if (utf8strncpy(qgram, sizeof(qgram), s + i, 4) < 4)
			break;
		if (BUNappend(bn, qgram, false) != GDK_SUCCEED) {
			BBPreclaim(bn);
			ma_close(&ma_state);
			throw(MAL, "txtsim.str2qgram", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		}
		if ((s[i++] & 0xC0) == 0xC0) {
			while ((s[i] & 0xC0) == 0x80)
				i++;
		}
	}
	*ret = bn->batCacheid;
	BBPkeepref(bn);
	ma_close(&ma_state);
	return MAL_SUCCEED;
}

/*
 * Select variants of the txtsim filter functions. When a filter function
 * is applied to a column and a constant, the SQL binner emits a call to
 * <mod>.<fn>select(bat, cand, consts..., anti) (stmt_genselect); the
 * like/not_like and str string filters register such variants, but the
 * txtsim filters did not, so the MAL compiler could not resolve the call
 * (TypeException: txtsim.minjarowinklerselect undefined, issue #8139).
 */

typedef struct {
	int kind; /* 0: minjarowinkler, 1: maxlevenshtein */
	dbl threshold;
	int k, insdel_cost, replace_cost;
} txtsim_sel_aux;

static str
txtsim_sel_match(const char *x, const char *y, txtsim_sel_aux *aux, bool *match)
{
	if (aux->kind == 0) {
		dbl s = 1;
		str msg = TXTSIMjarowinkler(NULL, &s, &x, &y);

		if (msg)
			return msg;
		*match = s >= aux->threshold;
		return MAL_SUCCEED;
	} else {
		int d;
		str msg = levenshtein(&d, x, y, aux->insdel_cost, aux->replace_cost, aux->k);

		if (msg)
			return msg;
		*match = d <= aux->k;
		return MAL_SUCCEED;
	}
}

static str
txtsim_select(bat *RL, const bat *L, const bat *CL, const char *const *y,
	      txtsim_sel_aux *aux, bool anti, const char *fname)
{
	str msg = MAL_SUCCEED;
	QryCtx *qry_ctx = MT_thread_get_qry_ctx();
	BAT *l = NULL, *cl = NULL, *rl = NULL;
	BATiter l_i;
	struct canditer lci;
	oid l_base;
	const char *lvals, *lvars;
	int lwidth;
	var_t off;
	const char *yv = y ? *y : NULL;

	if (!(l = BATdescriptor(*L)))
		throw(MAL, fname, RUNTIME_OBJECT_MISSING);
	if (CL && !is_bat_nil(*CL) && !(cl = BATdescriptor(*CL))) {
		BBPunfix(l->batCacheid);
		throw(MAL, fname, RUNTIME_OBJECT_MISSING);
	}

	l_i = bat_iterator(l);
	canditer_init_bi(&lci, &l_i, cl);
	l_base = l->hseqbase;
	lvals = (const char *) Tloc(l, 0);
	lvars = l->tvheap->base;
	lwidth = l->twidth;

	rl = COLnew(0, TYPE_oid, lci.ncand, TRANSIENT);
	if (rl == NULL) {
		bat_iterator_end(&l_i);
		BBPunfix(l->batCacheid);
		if (cl)
			BBPunfix(cl->batCacheid);
		throw(MAL, fname, MAL_MALLOC_FAIL);
	}

	if (yv && !strNil(yv)) {
		TIMEOUT_LOOP(lci.ncand, qry_ctx) {
			oid lo = canditer_next(&lci);
			const char *ls = VALUE(l, lo - l_base);
			bool m = false;

			if (strNil(ls))
				continue;	/* nil never matches */
			msg = txtsim_sel_match(ls, yv, aux, &m);
			if (msg)
				goto exit;
			if (m != anti)
				APPEND(rl, lo);
		}
	}

	BATsetcount(rl, BATcount(rl));
	if (BATcount(rl) > 0) {
		BATclearprops(rl);
		rl->tsorted = true;
		rl->tkey = true;
		rl->tnonil = true;
		rl->tnil = false;
	}
	*RL = rl->batCacheid;
	BBPkeepref(rl);

  exit:
	bat_iterator_end(&l_i);
	BBPunfix(l->batCacheid);
	if (cl)
		BBPunfix(cl->batCacheid);
	if (msg)
		BBPunfix(rl->batCacheid);
	return msg;
}

static str
TXTSIMminjarowinklerselect(Client ctx, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	txtsim_sel_aux aux = { .kind = 0, .threshold = 1.0 };
	bat *ret = getArgReference_bat(stk, pci, 0);
	const bat *bid = getArgReference_bat(stk, pci, 1);
	const bat *sid = getArgReference_bat(stk, pci, 2);
	const char *const *r = (const char *const *) getArgReference_str(stk, pci, 3);
	const dbl *threshold = getArgReference_dbl(stk, pci, 4);
	const bit *anti = getArgReference_bit(stk, pci, 5);

	(void) ctx;
	(void) mb;
	if (threshold)
		aux.threshold = *threshold;
	return txtsim_select(ret, bid, sid, r, &aux, anti ? *anti : false,
			     "txtsim.minjarowinklerselect");
}

static str
TXTSIMmaxlevenshteinselect(Client ctx, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	txtsim_sel_aux aux = { .kind = 1, .k = 0, .insdel_cost = 1, .replace_cost = 1 };
	bat *ret = getArgReference_bat(stk, pci, 0);
	const bat *bid = getArgReference_bat(stk, pci, 1);
	const bat *sid = getArgReference_bat(stk, pci, 2);
	const char *const *y = (const char *const *) getArgReference_str(stk, pci, 3);
	const int *k = getArgReference_int(stk, pci, 4);
	const bit *anti;

	(void) ctx;
	(void) mb;
	if (k)
		aux.k = *k;
	if (pci->argc >= 8) { /* with explicit costs */
		const int *insdel = getArgReference_int(stk, pci, 5);
		const int *replace = getArgReference_int(stk, pci, 6);

		if (insdel)
			aux.insdel_cost = *insdel;
		if (replace)
			aux.replace_cost = *replace;
		anti = getArgReference_bit(stk, pci, 7);
	} else {
		anti = getArgReference_bit(stk, pci, 5);
	}
	return txtsim_select(ret, bid, sid, y, &aux, anti ? *anti : false,
			     "txtsim.maxlevenshteinselect");
}

static mel_func txtsim_init_funcs[] = {
	pattern("txtsim", "dameraulevenshtein", TXTSIMdameraulevenshtein, false, "Calculates Damerau-Levenshtein distance between two strings, operation costs (ins/del = 1, replacement = 1, transposition = 2)", args(1,3,arg("",int),arg("x",str),arg("y",str))),
	pattern("txtsim", "dameraulevenshtein", TXTSIMdameraulevenshtein, false, "Calculates Damerau-Levenshtein distance between two strings, variable operation costs (ins/del, replacement, transposition)", args(1,6,arg("",int),arg("x",str),arg("y",str),arg("insdel_cost",int),arg("replace_cost",int),arg("transpose_cost",int))),
	command("txtsim", "editdistance", TXTSIMdameraulevenshtein1, false, "Alias for Damerau-Levenshtein(str,str), insdel cost = 1, replace cost = 1 and transpose = 2", args(1,3, arg("",int),arg("s",str),arg("t",str))),
	command("txtsim", "editdistance2", TXTSIMdameraulevenshtein2, false, "Alias for Damerau-Levenshtein(str,str), insdel cost = 1, replace cost = 1 and transpose = 1", args(1,3, arg("",int),arg("s",str),arg("t",str))),
	pattern("txtsim", "levenshtein", TXTSIMlevenshtein, false, "Calculates Levenshtein distance between two strings, operation costs (ins/del = 1, replacement = 1)", args(1,3,arg("",int),arg("s",str),arg("t",str))),
	pattern("txtsim", "levenshtein", TXTSIMlevenshtein, false, "Calculates Levenshtein distance between two strings, variable operation costs (ins/del, replacement)", args(1,5,arg("",int),arg("x",str),arg("y",str),arg("insdel_cost",int),arg("replace_cost",int))),
	pattern("txtsim", "levenshtein", TXTSIMlevenshtein, false, "(Backwards compatibility purposes) Calculates Damerau-Levenshtein distance between two strings, variable operation costs (ins/del, replacement, transposition)", args(1,6,arg("",int),arg("x",str),arg("y",str),arg("insdel_cost",int),arg("replace_cost",int),arg("transpose_cost",int))),
	pattern("txtsim", "maxlevenshtein", TXTSIMmaxlevenshtein, false, "Levenshtein distance with basic costs but up to a MAX", args(1, 4, arg("",int), arg("l",str),arg("r",str),arg("k",int))),
	pattern("txtsim", "maxlevenshtein", TXTSIMmaxlevenshtein, false, "Levenshtein distance with variable costs but up to a MAX", args(1, 6, arg("",int), arg("l",str),arg("r",str),arg("k",int),arg("insdel_cost",int),arg("replace_cost",int))),
	pattern("battxtsim", "maxlevenshtein", BATTXTSIMmaxlevenshtein, false, "Same as maxlevenshtein but for BATS", args(1, 4, batarg("",bit), batarg("l",str),batarg("r",str),arg("k",int))),
	pattern("battxtsim", "maxlevenshtein", BATTXTSIMmaxlevenshtein, false, "Same as maxlevenshtein but for BATS", args(1, 6, batarg("",bit), batarg("l",str),batarg("r",str),arg("k",int),arg("insdel_cost",int),arg("replace_cost",int))),
	command("txtsim", "maxlevenshteinjoin", TXTSIMmaxlevenshteinjoin, false, "", args(2,10, batarg("",oid),batarg("",oid),batarg("l",str),batarg("r",str),batarg("k",int),batarg("sl",oid),batarg("sr",oid),arg("nil_matches",bit),arg("estimate",lng),arg("anti",bit))),
	command("txtsim", "soundex", soundex, false, "Soundex function for phonetic matching", args(1,2, arg("",str),arg("name",str))),
	command("txtsim", "stringdiff", stringdiff, false, "Calculate the soundexed editdistance", args(1,3, arg("",int),arg("s1",str),arg("s2",str))),
	command("txtsim", "qgramnormalize", qgram_normalize, false, "'Normalizes' strings (eg. toUpper and replaces non-alphanumerics with one space", args(1,2, arg("",str),arg("input",str))),
	command("txtsim", "qgramselfjoin", qgram_selfjoin, false, "QGram self-join on ordered(!) qgram tables and sub-ordered q-gram positions", args(2,8, batarg("",int),batarg("",int),batarg("qgram",oid),batarg("id",oid),batarg("pos",int),batarg("len",int),arg("c",flt),arg("k",int))),
	command("txtsim", "str2qgrams", str_2_qgrams, false, "Break the string into 4-grams", args(1,2, batarg("",str),arg("s",str))),
	command("txtsim", "jarowinkler", TXTSIMjarowinkler, false, "Calculate Jaro Winkler similarity", args(1,3, arg("",dbl),arg("x",str),arg("y",str))),
	command("txtsim", "minjarowinkler", TXTSIMminjarowinkler, false, "", args(1, 4, arg("",bit), arg("l",str),arg("r",str),arg("threshold",dbl))),
	command("txtsim", "minjarowinklerjoin", TXTSIMminjarowinklerjoin, false, "", args(2, 10, batarg("",oid),batarg("",oid), batarg("l",str),batarg("r",str),batarg("threshold",dbl),batarg("sl",oid),batarg("sr",oid),arg("nil_matches",bit),arg("estimate",lng),arg("anti",bit))),
	pattern("txtsim", "minjarowinklerselect", TXTSIMminjarowinklerselect, false, "Select all head values of the first input BAT for which the Jaro-Winkler similarity with the given string is at least the threshold and for which the head value occurs in the tail of the second input BAT. Input is a dense-headed BAT, output is a dense-headed BAT with in the tail the head value of the input BAT for which the relationship holds. The output BAT is sorted on the tail value.", args(1, 6, batarg("",oid),batarg("b",str),batarg("s",oid),arg("r",str),arg("threshold",dbl),arg("anti",bit))),
	pattern("txtsim", "maxlevenshteinselect", TXTSIMmaxlevenshteinselect, false, "Select all head values of the first input BAT for which the Levenshtein distance with the given string is at most k and for which the head value occurs in the tail of the second input BAT. Input is a dense-headed BAT, output is a dense-headed BAT with in the tail the head value of the input BAT for which the relationship holds. The output BAT is sorted on the tail value.", args(1, 6, batarg("",oid),batarg("b",str),batarg("s",oid),arg("y",str),arg("k",int),arg("anti",bit))),
	pattern("txtsim", "maxlevenshteinselect", TXTSIMmaxlevenshteinselect, false, "Select all head values of the first input BAT for which the Levenshtein distance with the given string and operation costs is at most k and for which the head value occurs in the tail of the second input BAT. Input is a dense-headed BAT, output is a dense-headed BAT with in the tail the head value of the input BAT for which the relationship holds. The output BAT is sorted on the tail value.", args(1, 8, batarg("",oid),batarg("b",str),batarg("s",oid),arg("y",str),arg("k",int),arg("insdel_cost",int),arg("replace_cost",int),arg("anti",bit))),
	{ .imp=NULL }
};
#ifdef _MSC_VER
#undef read
#pragma section(".CRT$XCU",read)
#endif
LIB_STARTUP_FUNC(init_txtsim_mal)
{ mal_module("txtsim", NULL, txtsim_init_funcs); }
