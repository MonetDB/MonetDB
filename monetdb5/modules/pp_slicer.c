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
#include "mal_exception.h"
#include "mal_interpreter.h"
#include "mal_pipelines.h"
#include "pipeline.h"

typedef struct topn_t {
	struct pipeline_io pl_io;
	oid start;
	oid end;
} topn_t;

static void
topn_destroy(topn_t *t)
{
	GDKfree(t);
}

static topn_t *
topn_create(void)
{
	topn_t *t = (topn_t*)GDKzalloc(sizeof(topn_t));
	if (!t)
		return NULL;

	t->pl_io.destroy = (pipeline_io_destroy)&topn_destroy;
	t->pl_io.type = PIPELINE_IO_TOPN;
	t->start = 0;
	t->end = 0;
	return t;
}

static str
LALGsubslice(Client ctx, bat *gid, bat *rid, bat *tid, bat *bid, /*bat *sid,*/ lng *limit, lng *offset)
{
	(void)ctx;
	str msg = MAL_SUCCEED;
	Pipeline *p = pipeline_get_thread_private_pipeline();
	BAT *g = NULL, *r = NULL, *t = NULL, *b = NULL;
 	BUN l = *(BUN*)limit, o = *(BUN*)offset;
	int fb = 1, locked = 0;
	bool private = (!tid || is_bat_nil(*tid));
	topn_t *n = NULL;

	if (*offset < 0 || (*limit < 0 && !is_lng_nil(*limit)))
		throw(MAL, "algebra.subslice", ILLEGAL_ARGUMENT);
	if ((b = BATdescriptor(*bid)) == NULL)
		return createException(SQL, "algebra.subslice",	SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);

	if (private && *tid && is_bat_nil(*tid)) {
		t = COLnew(b->hseqbase, /*b->ttype?b->ttype:*/TYPE_oid, 0, TRANSIENT);
		n = topn_create();
		if (!t || !n) {
			msg = createException(SQL, "algebra.subslice", SQLSTATE(HY013) MAL_MALLOC_FAIL);
			goto error;
		}
		t->pl_io = (struct pipeline_io*)n;
		t->tprivate_bat = 1;
	} else {
		if ((t = BATdescriptor(*tid)) == NULL) {
			msg = createException(SQL, "algebra.subslice", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
			goto error;
		}
	}

	if (!private) {
		pipeline_lock1(t);
		locked = 1;
	}
	n = (topn_t*)t->pl_io;
	if (!n) {
		if ((n = topn_create()) == NULL) {
			msg = createException(SQL, "algebra.subslice", SQLSTATE(HY013) MAL_MALLOC_FAIL);
			goto error;
		}
		t->pl_io = (struct pipeline_io*)n;
	}
	assert(n && n->pl_io.type == PIPELINE_IO_TOPN);

	(void)p;
	BUN cnt = BATcount(b);

	BUN s = o, e = s;
	e += l;
	BUN rs = 0, re = 0;
	rs = n->start;
	re = n->end;
	BUN off = b->hseqbase;
	//e += 1; /* make range exclusive */
	if (re < e) {
		BUN ls = 0, lnr = cnt;
		if (rs < s) {
			ls = s-rs;
			if (ls > cnt)
				ls = cnt;

			rs += ls;
			lnr -= ls;
		}
		e -= s;
		if (re < e && lnr) {
			BUN rest = e - re;
			if (rest > lnr)
				rest = lnr;
			g = BATdense(0, re, rest);
			r = BATdense(0, ls+off, rest);
			if (!g || !r) {
				msg = createException(SQL, "algebra.subslice", SQLSTATE(HY013) MAL_MALLOC_FAIL);
				goto error;
			}
			re += rest;
			g->tmaxval = re;
			fb = 0;
		}
		n->start = rs;
		n->end = re;
	}
	if (fb) {
		assert(!g && !r);
		g = COLnew(b->hseqbase, TYPE_oid, 0, TRANSIENT);
		r = COLnew(b->hseqbase, TYPE_oid, 0, TRANSIENT);
		if (!g || !r) {
			msg = createException(SQL, "algebra.subslice", SQLSTATE(HY013) MAL_MALLOC_FAIL);
			goto error;
		}
		g->tmaxval = re;
	}
	BBPunfix(b->batCacheid);
	if (!private) {
		pipeline_unlock1(t);
		locked = 0;
	}
	*gid = g->batCacheid;
	*rid = r->batCacheid;
	*tid = t->batCacheid;
	BBPkeepref(g);
	BBPkeepref(r);
	BBPkeepref(t);
	return msg;
  error:
	if (locked)
		pipeline_unlock1(t);
	BBPreclaim(t);
	BBPreclaim(g);
	BBPreclaim(r);
	BBPreclaim(b);
	return msg;
}

static str
SLICERnth_slice(Client cntxt, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	/* return the nth slice of SLICE_SIZE rows from the input bat */
	(void)cntxt;
	(void)mb;
	bat *res = getArgReference_bat(stk, pci, 0);
	bat *bid = getArgReference_bat(stk, pci, 1);
	int nr  = *getArgReference_int(stk, pci, 2);

	BUN s = SLICE_SIZE*nr;
	BAT *b = BATdescriptor(*bid);
	if (!b)
		return createException(SQL, "slicer.nth_slice",	SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	if (b->ttype == TYPE_str)
		b = BATsetaccess(b, BAT_READ);

	BAT *r = NULL;
	if (BATcount(b) < s) {
		r = COLnew(b->hseqbase, b->ttype, 0, TRANSIENT);
	} else {
		r = BATslice(b, s, s+SLICE_SIZE);
	}
	if (!r) {
		BBPunfix(b->batCacheid);
		return createException(SQL, "slicer.nth_slice",	SQLSTATE(HY013) MAL_MALLOC_FAIL);
	}

	*bid = b->batCacheid;
	*res = r->batCacheid;
	BBPunfix(b->batCacheid);
	BBPkeepref(r);
	return MAL_SUCCEED;
}

static str
SLICERno_slices(Client cntxt, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	/* return nr of slices */
	(void)cntxt;
	(void)mb;
	int *res = getArgReference_int(stk, pci, 0);
	bat *bid = getArgReference_bat(stk, pci, 1);
	BAT *b = BATdescriptor(*bid);
	if (!b)
		return createException(SQL, "algebra.no_slices",	SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	BUN cnt = BATcount(b);

	if (cnt < SLICE_SIZE)
		*res = 1;
	else
		*res = (int)((cnt+SLICE_SIZE-1)/SLICE_SIZE);
	FORCEMITODEBUG
		if (*res < GDKnr_pipeline_threads)
			*res = MIN(GDKnr_pipeline_threads, (int) cnt);
	BBPunfix(b->batCacheid);
	return MAL_SUCCEED;
}

#include "mel.h"
static mel_func pp_slicer_init_funcs[] = {
 command("algebra", "subslice", LALGsubslice, false, "Returns the slice of a pipelined result", args(3,6, batarg("gid", oid), batarg("rid", oid), batarg("tid", oid), batargany("b", 1), arg("limit", lng), arg("offset", lng))),
 pattern("slicer", "nth_slice", SLICERnth_slice, false, "Return the n-th slice, of SLICE_SIZE rrows, from the input BAT", args(1,3, batargany("slice",1), batargany("b",1), arg("nr",int))),
 pattern("slicer", "no_slices", SLICERno_slices, false, "Returns the number of slices into which the input BAT is to be sliced", args(1,2, arg("slices", int), batargany("b",1))),
 { .imp=NULL }
};
#include "mal_import.h"
#ifdef _MSC_VER
#undef read
#pragma section(".CRT$XCU",read)
#endif
LIB_STARTUP_FUNC(init_pp_slicer_mal)
{ mal_module("pp_slicer", NULL, pp_slicer_init_funcs); }
