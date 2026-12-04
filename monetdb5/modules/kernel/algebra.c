/*
 * SPDX-License-Identifier: MPL-2.0
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0.  If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * For copyright information, see the file debian/copyright.
 */

/*
 * (c) Peter Boncz, Martin Kersten, Niels Nes, Sjoerd Mullender
 * BAT Algebra
 * This modules contains the most common algebraic BAT manipulation
 * commands. We call them algebra, because all operations take
 * values as parameters, and produce new result values, but
 * do not modify their parameters.
 *
 * Unlike the previous Monet versions, we reduce the number
 * of functions returning a BAT reference. This was previously needed
 * to simplify recursive bat-expression and manage reference counts.
 * In the current version we return only a BAT identifier when a new
 * bat is being created.
 *
 * All parameters to the modules are passed by reference.
 * In particular, this means that
 * string values are passed to the module layer as (str *)
 * and we have to de-reference them before entering the gdk library.
 * This calls for knowledge on the underlying BAT typs`s
 */
#define derefStr(b, v)							\
	do {										\
		int _tpe= ATOMstorage((b)->ttype);		\
		if (_tpe >= TYPE_str) {					\
			if ((v) == 0 || *(str*) (v) == 0)	\
				(v) = (str) str_nil;			\
			else								\
				(v) = *(str *) (v);				\
		}										\
	} while (0)

#include "monetdb_config.h"
#include "algebra.h"

/*
 * Command Implementations in C
 * This module contains just a wrapper implementations; since all described
 * operations are part of the GDK kernel.
 *
 * BAT sum operation
 * The sum aggregate only works for int and float fields.
 * The routines below assumes that the caller knows what type
 * is large enough to prevent overflow.
 */

static gdk_return
CMDgen_group(BAT **result, BAT *gids, BAT *cnts)
{
	BUN j;
	BUN n = 0;
	BATiter gi = bat_iterator(gids);
	BAT *r = COLnew(0, TYPE_oid, gi.count * 2, TRANSIENT);

	if (r == NULL) {
		bat_iterator_end(&gi);
		return GDK_FAIL;
	}
	BATiter ci = bat_iterator(cnts);
	oid *rp = (oid *) Tloc(r, 0);
	if (gi.type == TYPE_void) {
		oid id = gi.tseq;
		lng *cnt = (lng *) ci.base;
		for (j = 0; j < gi.count; j++) {
			for (lng sz = cnt[j], i = 0; i < sz; i++) {
				if (n >= BATcapacity(r)) {
					r->theap->free = n * sizeof(oid);
					BUN sz = BATgrows(r);
					if (BATextend(r, sz) != GDK_SUCCEED) {
						BBPreclaim(r);
						return GDK_FAIL;
					}
					rp = (oid *) Tloc(r, 0);
				}
				rp[n++] = id;
			}
			id++;
		}
	} else {
		oid *idp = (oid *) gi.base;
		lng *cnt = (lng *) ci.base;
		for (j = 0; j < gi.count; j++) {
			for (lng sz = cnt[j], i = 0; i < sz; i++) {
				if (n >= BATcapacity(r)) {
					r->theap->free = n * sizeof(oid);
					BUN sz = BATgrows(r);
					if (BATextend(r, sz) != GDK_SUCCEED) {
						BBPreclaim(r);
						return GDK_FAIL;
					}
					rp = (oid *) Tloc(r, 0);
				}
				rp[n++] = idp[j];
			}
		}
	}
	bat_iterator_end(&ci);
	BATsetcount(r, n);
	r->tkey = false;
	r->tseqbase = oid_nil;
	r->tsorted = gi.sorted;
	r->trevsorted = gi.revsorted;
	r->tnonil = gi.nonil;
	bat_iterator_end(&gi);
	*result = r;
	return GDK_SUCCEED;
}


static gdk_return
slice(BAT **retval, BAT *b, lng start, lng end)
{
	/* the internal BATslice requires exclusive end */
	if (start < 0) {
		GDKerror("start position of slice should >= 0\n");
		return GDK_FAIL;
	}
	if (is_lng_nil(end))
		end = BATcount(b);

	return (*retval = BATslice(b, (BUN) start, (BUN) end + 1)) ? GDK_SUCCEED : GDK_FAIL;
}

/*
 *
 * The remainder of this file contains the wrapper around the V4 code base
 * The BAT identifiers passed through this module may indicate
 * that the 'reverse' view applies. This should be taken into
 * account while resolving them.
 *
 * The sum aggregate only works for int and float fields.
 * The routines below assumes that the caller knows what type
 * is large enough to prevent overflow.
 */

static str
ALGminany_skipnil(Client ctx, ptr result, const bat *bid, const bit *skipnil)
{
	(void) ctx;
	allocator *ma = ctx->curprg->def->ma;
	BAT *b;
	ptr p;
	str msg = MAL_SUCCEED;

	if (result == NULL || (b = BATdescriptor(*bid)) == NULL)
		throw(MAL, "algebra.min", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);

	if (!ATOMlinear(b->ttype)) {
		msg = createException(MAL, "algebra.min",
							  "atom '%s' cannot be ordered linearly",
							  ATOMname(b->ttype));
	} else {
		if (ATOMextern(b->ttype)) {
			*(ptr *) result = p = BATmin_skipnil(ma, b, NULL, *skipnil, false);
		} else {
			p = BATmin_skipnil(ma, b, result, *skipnil, false);
			if (p != result)
				msg = createException(MAL, "algebra.min",
									  SQLSTATE(HY002) "INTERNAL ERROR");
		}
		if (msg == MAL_SUCCEED && p == NULL)
			msg = createException(MAL, "algebra.min", GDK_EXCEPTION);
	}
	BBPunfix(b->batCacheid);
	return msg;
}

static str
ALGminany(Client ctx, ptr result, const bat *bid)
{
	(void) ctx;
	bit skipnil = TRUE;
	return ALGminany_skipnil(ctx, result, bid, &skipnil);
}

static str
ALGmaxany_skipnil(Client ctx, ptr result, const bat *bid, const bit *skipnil)
{
	allocator *ma = ctx->curprg->def->ma;
	BAT *b;
	ptr p;
	str msg = MAL_SUCCEED;

	if (result == NULL || (b = BATdescriptor(*bid)) == NULL)
		throw(MAL, "algebra.max", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);

	if (!ATOMlinear(b->ttype)) {
		msg = createException(MAL, "algebra.max",
							  "atom '%s' cannot be ordered linearly",
							  ATOMname(b->ttype));
	} else {
		if (ATOMextern(b->ttype)) {
			*(ptr *) result = p = BATmax_skipnil(ma, b, NULL, *skipnil, false);
		} else {
			p = BATmax_skipnil(ma, b, result, *skipnil, false);
			if (p != result)
				msg = createException(MAL, "algebra.max",
									  SQLSTATE(HY002) "INTERNAL ERROR");
		}
		if (msg == MAL_SUCCEED && p == NULL)
			msg = createException(MAL, "algebra.max", GDK_EXCEPTION);
	}
	BBPunfix(b->batCacheid);
	return msg;
}

static str
ALGmaxany(Client ctx, ptr result, const bat *bid)
{
	(void) ctx;
	bit skipnil = TRUE;
	return ALGmaxany_skipnil(ctx, result, bid, &skipnil);
}

static str
ALGgroupby(Client ctx, bat *res, const bat *gids, const bat *cnts)
{
	(void) ctx;
	BAT *bn, *g, *c;

	g = BATdescriptor(*gids);
	if (g == NULL) {
		throw(MAL, "algebra.groupby", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	c = BATdescriptor(*cnts);
	if (c == NULL) {
		BBPunfix(g->batCacheid);
		throw(MAL, "algebra.groupby", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	if (CMDgen_group(&bn, g, c) != GDK_SUCCEED) {
		BBPunfix(g->batCacheid);
		BBPunfix(c->batCacheid);
		throw(MAL, "algebra.groupby", GDK_EXCEPTION);
	}
	*res = bn->batCacheid;
	BBPkeepref(bn);
	BBPunfix(g->batCacheid);
	BBPunfix(c->batCacheid);
	return MAL_SUCCEED;
}

static str
ALGcard(Client ctx, lng *result, const bat *bid)
{
	(void) ctx;
	BAT *b, *en;

	if ((b = BATdescriptor(*bid)) == NULL) {
		throw(MAL, "algebra.card", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	en = BATunique(b, NULL);
	BBPunfix(b->batCacheid);
	if (en == NULL) {
		throw(MAL, "algebra.card", GDK_EXCEPTION);
	}
	struct canditer ci;
	canditer_init(&ci, NULL, en);
	*result = (lng) ci.ncand;
	BBPunfix(en->batCacheid);
	return MAL_SUCCEED;
}

static str
ALGselect2nil(Client ctx, bat *result, const bat *bid, const bat *sid, const void *low,
			  const void *high, const bit *li, const bit *hi, const bit *anti,
			  const bit *unknown)
{
	(void) ctx;
	BAT *b, *s = NULL, *bn;

	if ((*li != 0 && *li != 1) ||
		(*hi != 0 && *hi != 1) || (*anti != 0 && *anti != 1)) {
		throw(MAL, "algebra.select", ILLEGAL_ARGUMENT);
	}

	if ((b = BATdescriptor(*bid)) == NULL) {
		throw(MAL, "algebra.select", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	if (sid && !is_bat_nil(*sid) && (s = BATdescriptor(*sid)) == NULL) {
		BBPunfix(b->batCacheid);
		throw(MAL, "algebra.select", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	derefStr(b, low);
	derefStr(b, high);

	bool nanti = *anti, nli = *li, nhi = *hi;

	/* here we don't need open ended parts with nil */
	if (!nanti && *unknown) {
		const void *nilptr = ATOMnilptr(b->ttype);
		if (nilptr) {
			if (nli && ATOMeq(b->ttype, low, nilptr)) {
				low = high;
				nli = false;
			}
			if (nhi && ATOMeq(b->ttype, high, nilptr)) {
				high = low;
				nhi = false;
			}
			if (ATOMeq(b->ttype, low, high) && ATOMeq(b->ttype, high, nilptr))	/* ugh sql nil != nil */
				nanti = true;
		}
	} else if (!*unknown) {
		const void *nilptr = ATOMnilptr(b->ttype);
		if (nli && nhi && nilptr != NULL &&
			ATOMeq(b->ttype, low, nilptr) &&
			ATOMeq(b->ttype, high, nilptr)) {
			/* special case: equi-select for NIL */
			high = NULL;
		}
	}

	bn = BATselect(b, s, low, high, nli, nhi, nanti, false);
	BBPunfix(b->batCacheid);
	BBPreclaim(s);
	if (bn == NULL)
		throw(MAL, "algebra.select", GDK_EXCEPTION);
	*result = bn->batCacheid;
	BBPkeepref(bn);
	return MAL_SUCCEED;
}

static str
ALGselect2(Client ctx, bat *result, const bat *bid, const bat *sid, const void *low,
		   const void *high, const bit *li, const bit *hi, const bit *anti)
{
	(void) ctx;
	return ALGselect2nil(ctx, result, bid, sid, low, high, li, hi, anti, &(bit){0});
}

static str
ALGselect1(Client ctx, bat *result, const bat *bid, const void *low, const void *high,
		   const bit *li, const bit *hi, const bit *anti)
{
	(void) ctx;
	return ALGselect2nil(ctx, result, bid, NULL, low, high, li, hi, anti, &(bit){0});
}

static str
ALGselect1nil(Client ctx, bat *result, const bat *bid, const void *low, const void *high,
			  const bit *li, const bit *hi, const bit *anti, const bit *unknown)
{
	(void) ctx;
	return ALGselect2nil(ctx, result, bid, NULL, low, high, li, hi, anti, unknown);
}

static str
ALGthetaselect2(Client ctx, bat *result, const bat *bid, const bat *sid, const void *val,
				const char **op)
{
	(void) ctx;
	BAT *b, *s = NULL, *bn;

	if ((b = BATdescriptor(*bid)) == NULL) {
		throw(MAL, "algebra.thetaselect",
			  SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	if (sid && !is_bat_nil(*sid) && (s = BATdescriptor(*sid)) == NULL) {
		BBPunfix(b->batCacheid);
		throw(MAL, "algebra.thetaselect",
			  SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	derefStr(b, val);
	bn = BATthetaselect(b, s, val, *op);
	BBPunfix(b->batCacheid);
	BBPreclaim(s);
	if (bn == NULL)
		throw(MAL, "algebra.select", GDK_EXCEPTION);
	*result = bn->batCacheid;
	BBPkeepref(bn);
	return MAL_SUCCEED;
}

static str
ALGmarkselect(Client ctx, bat *r1, bat *r2, const bat *gid, const bat *mid, const bat *pid, const bit *Any)
{
	(void) ctx;
	BAT *g = BATdescriptor(*gid); /* oid */
	BAT *m = BATdescriptor(*mid); /* bit, true: match, false: empty set, nil: nil on left */
	BAT *p = BATdescriptor(*pid); /* bit */
	BAT *res1 = NULL, *res2 = NULL;
	bit any = *Any; /* any or normal comparison semantics */

	if (!g || !m || !p) {
		if (g) BBPreclaim(g);
		if (m) BBPreclaim(m);
		if (p) BBPreclaim(p);
		throw(MAL, "algebra.markselect", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	BUN nr = BATcount(g), q = 0;
	assert (nr == BATcount(m) && nr == BATcount(p));

	if ((res1 = COLnew(0, TYPE_oid, nr, TRANSIENT)) == NULL || (res2 = COLnew(0, TYPE_bit, nr, TRANSIENT)) == NULL) {
		BBPreclaim(g);
		BBPreclaim(m);
		BBPreclaim(p);
		if (res1) BBPreclaim(res1);
		throw(MAL, "algebra.markselect", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	assert(g->tsorted);
	oid *ri1 = Tloc(res1, 0);
	bit *ri2 = Tloc(res2, 0);
	bit *mi = Tloc(m, 0);
	bit *pi = Tloc(p, 0);
	oid cur = oid_nil;

	if (g->ttype == TYPE_void) { /* void case ? */
		oid c = g->hseqbase;
		for (BUN n = 0; n < nr; n++, c++) {
			ri1[q] = c;
			ri2[q] = FALSE;
			if (pi[n] == TRUE && mi[n] == TRUE)
				ri2[q] = TRUE;
			else if ((mi[n] == bit_nil && pi[n] != bit_nil && !any) || (mi[n] != FALSE && pi[n] == bit_nil && any))
				ri2[q] = bit_nil;
			q++;
		}
	} else {
		oid *gi = Tloc(g, 0);
		oid c = g->hseqbase;
		if (nr)
			cur = gi[0];
		bit m = FALSE;
		bool has_nil = false;
		for (BUN n = 0; n < nr; n++, c++) {
			if (c && cur != gi[n]) {
				ri1[q] = c-1;
				ri2[q] = (m == TRUE)?TRUE:(has_nil)?bit_nil:FALSE;
				q++;
				cur = gi[n];
				m = FALSE;
				has_nil = false;
			}
			if (m == TRUE)
				continue;

			if (pi[n] == TRUE && mi[n] == TRUE)
				m = TRUE;
			else if ((mi[n] == bit_nil && pi[n] != bit_nil && !any) || (mi[n] != FALSE && pi[n] == bit_nil && any))
				has_nil = true;
		}
		if (nr) {
			ri1[q] = c-1;
			ri2[q] = (m == TRUE)?TRUE:(has_nil)?bit_nil:FALSE;
			q++;
		}
	}
	BATsetcount(res1, q);
	BATsetcount(res2, q);
	res1->tsorted = true;
	res1->tkey = true;
	res1->trevsorted = false;
	res2->tsorted = false;
	res2->trevsorted = false;
	res1->tnil = false;
	res1->tnonil = true;
	res2->tnonil = false;
	res2->tkey = false;

	BBPreclaim(g);
	BBPreclaim(m);
	BBPreclaim(p);

	BBPkeepref(res1);
	BBPkeepref(res2);
	*r1 = res1->batCacheid;
	*r2 = res2->batCacheid;
	return MAL_SUCCEED;
}

static str
ALGmarkselect2(Client ctx, bat *r1, bat *r2, const bat *gid, const bat *mark, const bat *pred, const bit *Aggr, const bit *Outer)
{
	(void) ctx;
	BAT *g = BATdescriptor(*gid); /* oid */
	BAT *m = BATdescriptor(*mark); /* bit */
	BAT *p = BATdescriptor(*pred); /* bit */
	BAT *res1 = NULL, *res2 = NULL;
	bit aggr = *Aggr;
	bit outer = *Outer;

	if (!g || !m || !p)
		goto error;
	BUN nr = BATcount(g), q = 0;
	assert (nr == BATcount(m) && nr == BATcount(p));

	if ((res1 = COLnew(0, TYPE_oid, nr, TRANSIENT)) == NULL || (res2 = COLnew(0, TYPE_bit, nr, TRANSIENT)) == NULL)
		goto error;
	assert(g->tsorted);
	oid *ri1 = Tloc(res1, 0);
	bit *ri2 = Tloc(res2, 0);
	bit *mi = Tloc(m, 0);
	bit *pi = Tloc(p, 0);
	oid c = g->hseqbase;

	if (nr) {
		if (!aggr || g->ttype == TYPE_void) { /* void case ? */
			for (BUN n = 0; n < nr; n++, c++) {
				ri1[q] = c;
				ri2[q] = (mi[n] == FALSE || pi[n] == FALSE)?FALSE:(mi[n] == bit_nil || pi[n] == bit_nil)?bit_nil:TRUE;
				q += ((ri2[q] != FALSE) /* filter out the rows that are surely FALSE for !outer */ || outer);
			}
		} else { /* the aggregated variant */
			oid *gi = Tloc(g, 0);
			oid cur = gi[0];
			bit m = (mi[0] == FALSE || pi[0] == FALSE)?FALSE:(mi[0] == bit_nil || pi[0] == bit_nil)?bit_nil:TRUE;
			bool all_unequal = (m == FALSE)?TRUE:FALSE;
			for (BUN n = 1; n < nr; n++, c++) {
				if (cur != gi[n] && (!all_unequal || outer)) {
					ri1[q] = c;
					ri2[q] = m;
					q++;
					cur = gi[n];
					m = (mi[n] == FALSE || pi[n] == FALSE)?FALSE:(mi[n] == bit_nil || pi[n] == bit_nil)?bit_nil:TRUE;
					all_unequal = (m == FALSE)?TRUE:FALSE;
				}
				m = (m == FALSE && (mi[n] == FALSE || pi[n] == FALSE))?FALSE:(m == bit_nil || mi[n] == bit_nil || pi[n] == bit_nil)?bit_nil:TRUE;
				all_unequal = all_unequal & (m == FALSE);
			}
			if (!all_unequal || outer) {
				ri1[q] = c;
				ri2[q] = m;
				q++;
			}
		}
	}
	BATsetcount(res1, q);
	BATsetcount(res2, q);
	res1->tsorted = true;
	res1->tkey = true;
	res1->trevsorted = false;
	res2->tsorted = false;
	res2->trevsorted = false;
	res1->tnil = false;
	res1->tnonil = true;
	res2->tnonil = false;
	res2->tkey = false;

	BBPreclaim(g);
	BBPreclaim(m);
	BBPreclaim(p);

	BBPkeepref(res1);
	BBPkeepref(res2);
	*r1 = res1->batCacheid;
	*r2 = res2->batCacheid;
	return MAL_SUCCEED;
error:
	BBPreclaim(g);
	BBPreclaim(m);
	BBPreclaim(p);
	BBPreclaim(res1);
	BBPreclaim(res2);
	throw(MAL, "algebra.selectNotFalse", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
}

static str
ALGsingle(Client ctx, bat *r, bat *cands, bat *ids)
{
	(void)ctx;
	BAT *i = BATdescriptor(*ids); /* bit */

	if (!i)
		throw(MAL, "algebra.single", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	BUN nr = BATcount(i);
	if (i->ttype == TYPE_oid && nr > 0) {
		oid *ii = Tloc(i, 0);
		oid cur = ii[0];

		for (BUN n = 1; n < nr; n++) {
			if (cur == ii[n]) {
				BBPreclaim(i);
				throw(MAL, "algebra.single", SQLSTATE(HY002) "more than one match");
			}
			cur = ii[n];
		}
	}
	BBPreclaim(i);
	*r = *cands;
	BBPretain(*r);
	return MAL_SUCCEED;
}

static str
ALGouterselect(Client ctx, bat *r1, bat *r2, const bat *gid, const bat *mid, const bat *pid, const bit *Any, const bit *Single)
{
	(void) ctx;
	BAT *g = BATdescriptor(*gid); /* oid */
	BAT *m = BATdescriptor(*mid); /* bit, true: match, false: empty set, nil: nil on left */
	BAT *p = BATdescriptor(*pid); /* bit */
	BAT *res1 = NULL, *res2 = NULL;
	bit any = *Any, single = *Single; /* any or normal comparison semantics */

	if (!g || !m || !p) {
		BBPreclaim(g);
		BBPreclaim(m);
		BBPreclaim(p);
		throw(MAL, "algebra.outerselect", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	BUN nr = BATcount(g), q = 0;

	if ((res1 = COLnew(0, TYPE_oid, nr, TRANSIENT)) == NULL || (res2 = COLnew(0, TYPE_bit, nr, TRANSIENT)) == NULL) {
		BBPreclaim(g);
		BBPreclaim(m);
		BBPreclaim(p);
		BBPreclaim(res1);
		throw(MAL, "algebra.outerselect", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	assert(g->tsorted);
	oid *ri1 = Tloc(res1, 0);
	bit *ri2 = Tloc(res2, 0);
	bit *mi = Tloc(m, 0);
	bit *pi = Tloc(p, 0);
	oid c = g->hseqbase;

	if (g->ttype == TYPE_void) { /* void case ? */
		for (BUN n = 0; n < nr; n++, c++) {
			ri1[q] = c;
			ri2[q] = (any && (mi[n] == bit_nil || pi[n] == bit_nil))?bit_nil:(mi[n] == TRUE && pi[n] == TRUE)?TRUE:FALSE;
			q++;
		}
	} else {
		oid *gi = Tloc(g, 0);
		oid cur = oid_nil;
		if (nr)
			cur = gi[0];
		bool used = false;
		for (BUN n = 0; n < nr; n++, c++) {
			if (c && cur != gi[n]) {
				if (!used) {
					ri1[q] = c-1;
					ri2[q] = false;
					q++;
				}
				used = false;
				cur = gi[n];
			}
			if (mi[n] == TRUE && pi[n] == TRUE) {
				ri1[q] = c;
				ri2[q] = TRUE;
				if (used && single)
					goto error;
				used = true;
				q++;
			} else if (mi[n] == FALSE) { /* empty */
				ri1[q] = c;
				ri2[q] = FALSE;
				if (used && single)
					goto error;
				used = true;
				q++;
			} else if (any && (mi[n] == bit_nil /* ie has nil */ || pi[n] == bit_nil)) {
				ri1[q] = c;
				ri2[q] = bit_nil;
				if (used && single)
					goto error;
				used = true;
				q++;
			}
		}
		if (nr && !used) {
			ri1[q] = c-1;
			ri2[q] = FALSE;
			q++;
		}
	}
	BATsetcount(res1, q);
	BATsetcount(res2, q);
	res1->tsorted = true;
	res1->tkey = true;
	res1->trevsorted = false;
	res2->tsorted = false;
	res2->trevsorted = false;
	res1->tnil = false;
	res1->tnonil = true;
	res2->tnonil = false;
	res2->tkey = false;

	BBPreclaim(g);
	BBPreclaim(m);
	BBPreclaim(p);

	BBPkeepref(res1);
	BBPkeepref(res2);
	*r1 = res1->batCacheid;
	*r2 = res2->batCacheid;
	return MAL_SUCCEED;
error:
	BBPreclaim(g);
	BBPreclaim(m);
	BBPreclaim(p);
	BBPreclaim(res1);
	BBPreclaim(res2);
	throw(MAL, "algebra.outerselect", SQLSTATE(HY002) "more than one match");
}

static str
ALGselectNotNil(Client ctx, bat *result, const bat *bid)
{
	(void) ctx;
	BAT *b;

	if ((b = BATdescriptor(*bid)) == NULL)
		throw(MAL, "algebra.selectNotNil",
			  SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);

	MT_lock_set(&b->theaplock);
	bool bnonil = b->tnonil || b->ttype == TYPE_msk;
	MT_lock_unset(&b->theaplock);
	if (!bnonil) {
		BAT *s;
		s = BATselect(b, NULL, ATOMnilptr(b->ttype), NULL, true, true, true, false);
		if (s) {
			BAT *bn = BATproject(s, b);
			BBPunfix(s->batCacheid);
			if (bn) {
				BBPunfix(b->batCacheid);
				*result = bn->batCacheid;
				BBPkeepref(bn);
				return MAL_SUCCEED;
			}
		}
		BBPunfix(b->batCacheid);
		throw(MAL, "algebra.selectNotNil", GDK_EXCEPTION);
	}
	/* just pass on the result */
	*result = b->batCacheid;
	BBPkeepref(b);
	return MAL_SUCCEED;
}

static str
do_join(bat *r1, bat *r2, bat *r3, const bat *lid, const bat *rid, const bat *r2id, const bat *slid, const bat *srid, int op, const void *c1, const void *c2, bool li, bool hi, bool anti, bool symmetric,	/* these two only for rangejoin */
		const bit *nil_matches, const bit *not_in, const bit *max_one,
		const bit *outer, const lng *estimate,
		gdk_return (*joinfunc)(BAT **, BAT **, BAT *, BAT *, BAT *, BAT *,
							   bool, BUN),
		gdk_return (*semifunc)(BAT **, BAT **, BAT *, BAT *, BAT *, BAT *,
							  bool, bool, BUN),
		gdk_return (*markfunc)(BAT **, BAT **, BAT **,
							   BAT *, BAT *, BAT *, BAT *, bool, BUN),
		gdk_return (*thetafunc)(BAT **, BAT **, BAT *, BAT *, BAT *, BAT *,
							   int, bool, BUN),
		gdk_return (*bandfunc)(BAT **, BAT **, BAT *, BAT *, BAT *, BAT *,
							  const void *, const void *, bool, bool, BUN),
		gdk_return (*rangefunc)(BAT **, BAT **, BAT *, BAT *, BAT *,
							   BAT *, BAT *, bool, bool, bool, bool, BUN),
		BAT *(*difffunc)(BAT *, BAT *, BAT *, BAT *, bool, bool, BUN),
		BAT *(*interfunc)(BAT *, BAT *, BAT *, BAT *, bool, bool, BUN),
		const char *funcname)
{
	BAT *left = NULL, *right = NULL, *right2 = NULL;
	BAT *candleft = NULL, *candright = NULL;
	BAT *result1 = NULL, *result2 = NULL, *result3 = NULL;
	BUN est;
	const char *err = SQLSTATE(HY002) RUNTIME_OBJECT_MISSING;

	assert(r2id == NULL || rangefunc != NULL);

	if ((left = BATdescriptor(*lid)) == NULL)
		goto fail;
	if ((right = BATdescriptor(*rid)) == NULL)
		goto fail;
	if (slid && !is_bat_nil(*slid) && (candleft = BATdescriptor(*slid)) == NULL)
		goto fail;
	if (srid && !is_bat_nil(*srid)
		&& (candright = BATdescriptor(*srid)) == NULL)
		goto fail;
	if (estimate == NULL || *estimate < 0 || is_lng_nil(*estimate)
		|| *estimate > (lng) BUN_MAX)
		est = BUN_NONE;
	else
		est = (BUN) *estimate;

	err = NULL;					/* most likely error now is GDK_EXCEPTION */

	assert((joinfunc != NULL) + (semifunc != NULL) + (markfunc != NULL) +
		   (thetafunc != NULL) + (bandfunc != NULL) + (rangefunc != NULL) +
		   (difffunc != NULL) + (interfunc != NULL) == 1);
	if (thetafunc) {
		if ((*thetafunc)(&result1, r2 ? &result2 : NULL, left, right, candleft,
						 candright, op, *nil_matches, est) != GDK_SUCCEED)
			goto fail;
	} else if (joinfunc) {
		if ((*joinfunc)(&result1, r2 ? &result2 : NULL, left, right, candleft,
						candright, *nil_matches, est) != GDK_SUCCEED)
			goto fail;
	} else if (semifunc) {
		if ((*semifunc)(&result1, r2 ? &result2 : NULL, left, right, candleft,
						candright, *nil_matches, *max_one, est) != GDK_SUCCEED)
			goto fail;
	} else if (markfunc) {
		/* either markjoin (nil_matches is a valid pointer and outer is
		 * NULL) or grpmrkjoin (outer is a valid pointer and nil_matches
		 * is NULL) */
		if ((*markfunc)(&result1, r2 ? &result2 : NULL, &result3, left, right,
						candleft, candright,
						nil_matches ? *nil_matches : *outer,
						est) != GDK_SUCCEED)
			goto fail;
	} else if (bandfunc) {
		if ((*bandfunc)(&result1, r2 ? &result2 : NULL, left, right, candleft,
						candright, c1, c2, li, hi, est) != GDK_SUCCEED)
			goto fail;
	} else if (rangefunc) {
		if ((right2 = BATdescriptor(*r2id)) == NULL) {
			err = SQLSTATE(HY002) RUNTIME_OBJECT_MISSING;
			goto fail;
		}
		if ((*rangefunc)(&result1, r2 ? &result2 : NULL, left, right, right2,
						 candleft, candright, li, hi, anti, symmetric,
						 est) != GDK_SUCCEED)
			goto fail;
		BBPunfix(right2->batCacheid);
	} else if (difffunc) {
		assert(r2 == NULL);
		if ((result1 = (*difffunc)(left, right, candleft, candright,
								   *nil_matches, *not_in, est)) == NULL)
			goto fail;
	} else {
		assert(r2 == NULL);
		if ((result1 = (*interfunc)(left, right, candleft, candright,
									*nil_matches, *max_one, est)) == NULL)
			goto fail;
	}
	*r1 = result1->batCacheid;
	BBPkeepref(result1);
	if (r2) {
		*r2 = result2->batCacheid;
		BBPkeepref(result2);
	}
	if (r3) {
		*r3 = result3->batCacheid;
		BBPkeepref(result3);
	}
	BBPunfix(left->batCacheid);
	BBPunfix(right->batCacheid);
	BBPreclaim(candleft);
	BBPreclaim(candright);
	return MAL_SUCCEED;

  fail:
	BBPreclaim(left);
	BBPreclaim(right);
	BBPreclaim(right2);
	BBPreclaim(candleft);
	BBPreclaim(candright);
	if (err == NULL)
		throw(MAL, funcname, GDK_EXCEPTION);
	throw(MAL, funcname, "%s", err);
}

static str
ALGjoin(Client ctx, bat *r1, bat *r2, const bat *lid, const bat *rid, const bat *slid,
		const bat *srid, const bit *nil_matches, const lng *estimate)
{
	(void) ctx;
	return do_join(r1, r2, NULL, lid, rid, NULL, slid, srid, 0, NULL, NULL,
				   false, false, false, false, nil_matches, NULL, NULL, NULL,
				   estimate, BATjoin, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
				   "algebra.join");
}

static str
ALGjoin1(Client ctx, bat *r1, const bat *lid, const bat *rid, const bat *slid,
		 const bat *srid, const bit *nil_matches, const lng *estimate)
{
	(void) ctx;
	return do_join(r1, NULL, NULL, lid, rid, NULL, slid, srid, 0, NULL, NULL,
				   false, false, false, false, nil_matches, NULL, NULL, NULL,
				   estimate, BATjoin, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
				   "algebra.join");
}

static str
ALGleftjoin(Client ctx, bat *r1, bat *r2, const bat *lid, const bat *rid, const bat *slid,
			const bat *srid, const bit *nil_matches, const lng *estimate)
{
	(void) ctx;
	return do_join(r1, r2, NULL, lid, rid, NULL, slid, srid, 0, NULL, NULL,
				   false, false, false, false, nil_matches, NULL, NULL, NULL,
				   estimate, BATleftjoin, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
				   "algebra.leftjoin");
}

static str
ALGleftjoin1(Client ctx, bat *r1, const bat *lid, const bat *rid, const bat *slid,
			 const bat *srid, const bit *nil_matches, const lng *estimate)
{
	(void) ctx;
	return do_join(r1, NULL, NULL, lid, rid, NULL, slid, srid, 0, NULL, NULL,
				   false, false, false, false, nil_matches, NULL, NULL, NULL,
				   estimate, BATleftjoin, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
				   "algebra.leftjoin");
}

static str
ALGouterjoin(Client ctx, bat *r1, bat *r2, const bat *lid, const bat *rid, const bat *slid,
			 const bat *srid, const bit *nil_matches, const bit *match_one,
			 const lng *estimate)
{
	(void) ctx;
	return do_join(r1, r2, NULL, lid, rid, NULL, slid, srid, 0, NULL, NULL,
				   false, false, false, false, nil_matches, NULL, match_one, NULL,
				   estimate, NULL, BATouterjoin, NULL, NULL, NULL, NULL, NULL, NULL,
				   "algebra.outerjoin");
}

static str
ALGouterjoin1(Client ctx, bat *r1, const bat *lid, const bat *rid, const bat *slid,
			  const bat *srid, const bit *nil_matches, const bit *match_one,
			  const lng *estimate)
{
	(void) ctx;
	return do_join(r1, NULL, NULL, lid, rid, NULL, slid, srid, 0, NULL, NULL,
				   false, false, false, false, nil_matches, NULL, match_one, NULL,
				   estimate, NULL, BATouterjoin, NULL, NULL, NULL, NULL, NULL, NULL,
				   "algebra.outerjoin");
}

static str
ALGsemijoin(Client ctx, bat *r1, bat *r2, const bat *lid, const bat *rid, const bat *slid,
			const bat *srid, const bit *nil_matches, const bit *max_one,
			const lng *estimate)
{
	(void) ctx;
	return do_join(r1, r2, NULL, lid, rid, NULL, slid, srid, 0, NULL, NULL,
				   false, false, false, false, nil_matches, NULL, max_one, NULL,
				   estimate, NULL, BATsemijoin, NULL, NULL, NULL, NULL, NULL, NULL,
				   "algebra.semijoin");
}

static str
ALGmark2join(Client ctx, bat *r1, bat *r3, const bat *lid, const bat *rid,
			 const bat *slid, const bat *srid, const bit *nil_matches, const lng *estimate)
{
	(void) ctx;
	return do_join(r1, NULL, r3, lid, rid, NULL, slid, srid, 0, NULL, NULL,
				   false, false, false, false, nil_matches, NULL, NULL, NULL,
				   estimate, NULL, NULL, BATmarkjoin, NULL, NULL, NULL, NULL, NULL,
				   "algebra.markjoin");
}

static str
ALGmark3join(Client ctx, bat *r1, bat *r2, bat *r3, const bat *lid, const bat *rid,
			 const bat *slid, const bat *srid, const bit *nil_matches, const lng *estimate)
{
	(void) ctx;
	return do_join(r1, r2, r3, lid, rid, NULL, slid, srid, 0, NULL, NULL,
				   false, false, false, false, nil_matches, NULL, NULL, NULL,
				   estimate, NULL, NULL, BATmarkjoin, NULL, NULL, NULL, NULL, NULL,
				   "algebra.markjoin");
}

static str
ALGgrpmrkjoin(Client ctx, bat *r1, bat *r2, bat *r3,
			  const bat *lid, const bat *rid,
			  const bat *slid, const bat *srid,
			  const bit *outer, const lng *estimate)
{
	(void) ctx;
	return do_join(r1, r2, r3, lid, rid, NULL, slid, srid, 0, NULL, NULL,
				   false, false, false, false, NULL, NULL, NULL, outer,
				   estimate, NULL, NULL, BATgrpmrkjoin, NULL, NULL, NULL, NULL, NULL,
				   "algebra.grpmrkjoin");
}

static str
ALGthetajoin(Client ctx, bat *r1, bat *r2, const bat *lid, const bat *rid, const bat *slid,
			 const bat *srid, const int *op, const bit *nil_matches,
			 const lng *estimate)
{
	(void) ctx;
	return do_join(r1, r2, NULL, lid, rid, NULL, slid, srid, *op, NULL, NULL,
				   false, false, false, false, nil_matches, NULL, NULL, NULL,
				   estimate, NULL, NULL, NULL, BATthetajoin, NULL, NULL, NULL, NULL,
				   "algebra.thetajoin");
}

static str
ALGthetajoin1(Client ctx, bat *r1, const bat *lid, const bat *rid, const bat *slid,
			  const bat *srid, const int *op, const bit *nil_matches,
			  const lng *estimate)
{
	(void) ctx;
	return do_join(r1, NULL, NULL, lid, rid, NULL, slid, srid, *op, NULL, NULL,
				   false, false, false, false, nil_matches, NULL, NULL, NULL,
				   estimate, NULL, NULL, NULL, BATthetajoin, NULL, NULL, NULL, NULL,
				   "algebra.thetajoin");
}

static str
ALGbandjoin(Client ctx, bat *r1, bat *r2, const bat *lid, const bat *rid, const bat *slid,
			const bat *srid, const void *c1, const void *c2, const bit *li,
			const bit *hi, const lng *estimate)
{
	(void) ctx;
	return do_join(r1, r2, NULL, lid, rid, NULL, slid, srid, 0, c1, c2,
				   *li, *hi, false, false, NULL, NULL, NULL, NULL, estimate,
				   NULL, NULL, NULL, NULL, BATbandjoin, NULL, NULL, NULL,
				   "algebra.bandjoin");
}

static str
ALGbandjoin1(Client ctx, bat *r1, const bat *lid, const bat *rid, const bat *slid,
			 const bat *srid, const void *c1, const void *c2, const bit *li,
			 const bit *hi, const lng *estimate)
{
	(void) ctx;
	return do_join(r1, NULL, NULL, lid, rid, NULL, slid, srid, 0, c1, c2,
				   *li, *hi, false, false, NULL, NULL, NULL, NULL, estimate,
				   NULL, NULL, NULL, NULL, BATbandjoin, NULL, NULL, NULL,
				   "algebra.bandjoin");
}

static str
ALGrangejoin(Client ctx, bat *r1, bat *r2, const bat *lid, const bat *rlid, const bat *rhid,
			 const bat *slid, const bat *srid, const bit *li, const bit *hi,
			 const bit *anti, const bit *symmetric, const lng *estimate)
{
	(void) ctx;
	return do_join(r1, r2, NULL, lid, rlid, rhid, slid, srid, 0, NULL, NULL,
				   *li, *hi, *anti, *symmetric, NULL, NULL, NULL, NULL, estimate,
				   NULL, NULL, NULL, NULL, NULL, BATrangejoin, NULL, NULL,
				   "algebra.rangejoin");
}

static str
ALGrangejoin1(Client ctx, bat *r1, const bat *lid, const bat *rlid, const bat *rhid,
			  const bat *slid, const bat *srid, const bit *li, const bit *hi,
			  const bit *anti, const bit *symmetric, const lng *estimate)
{
	(void) ctx;
	return do_join(r1, NULL, NULL, lid, rlid, rhid, slid, srid, 0, NULL, NULL,
				   *li, *hi, *anti, *symmetric, NULL, NULL, NULL, NULL, estimate,
				   NULL, NULL, NULL, NULL, NULL, BATrangejoin, NULL, NULL,
				   "algebra.rangejoin");
}

static str
ALGdifference(Client ctx, bat *r1, const bat *lid, const bat *rid, const bat *slid,
			  const bat *srid, const bit *nil_matches, const bit *not_in,
			  const lng *estimate)
{
	(void) ctx;
	return do_join(r1, NULL, NULL, lid, rid, NULL, slid, srid, 0, NULL, NULL,
				   false, false, false, false, nil_matches, not_in, NULL, NULL,
				   estimate, NULL, NULL, NULL, NULL, NULL, NULL, BATdiff, NULL,
				   "algebra.difference");
}

static str
ALGintersect(Client ctx, bat *r1, const bat *lid, const bat *rid, const bat *slid,
			 const bat *srid, const bit *nil_matches, const bit *max_one,
			 const lng *estimate)
{
	(void) ctx;
	return do_join(r1, NULL, NULL, lid, rid, NULL, slid, srid, 0, NULL, NULL,
				   false, false, false, false, nil_matches, NULL, max_one, NULL,
				   estimate, NULL, NULL, NULL, NULL, NULL, NULL, NULL, BATintersect,
				   "algebra.intersect");
}

/* algebra.firstn(b:bat[:any],
 *                s:bat[:oid],
 *                g:bat[:oid],
 *                n:lng,
 *                [ o:lng, return_skipped:bit, ] -- if specified, no second return
 *                asc:bit,
 *                nilslast:bit,
 *                distinct:bit)
 * returns :bat[:oid] [ , :bat[:oid] ]
 *
 * if asc is nil, there is no sorting and a second return value is not
 * allowed; the result is a dense sequence starting at offset (default
 * 0) + hseqbase of length n.
 */
static str
ALGfirstn(Client cntxt, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	bat *ret1, *ret2 = NULL;
	bat bid, sid, gid;
	BAT *b, *s = NULL, *g = NULL;
	BAT *bn = NULL, *gn = NULL;
	lng n;
	lng o = 0;
	bit asc, nilslast, distinct;
	gdk_return rc = GDK_SUCCEED;

	(void) cntxt;
	(void) mb;

	assert(pci->retc == 1 || pci->retc == 2);
	assert(pci->argc - pci->retc >= 5 && pci->argc - pci->retc <= 9);

	ret1 = getArgReference_bat(stk, pci, 0);
	if (pci->retc == 2)
		ret2 = getArgReference_bat(stk, pci, 1);

	bid = *getArgReference_bat(stk, pci, pci->retc);
	sid = *getArgReference_bat(stk, pci, pci->retc + 1);
	gid = *getArgReference_bat(stk, pci, pci->retc + 2);
	if ((b = BATdescriptor(bid)) == NULL)
		rc = GDK_FAIL;
	if (rc == GDK_SUCCEED && !is_bat_nil(sid) && (s = BATdescriptor(sid)) == NULL)
		rc = GDK_FAIL;
	if (rc == GDK_SUCCEED && !is_bat_nil(gid) && (g = BATdescriptor(gid)) == NULL)
		rc = GDK_FAIL;
	if (rc != GDK_SUCCEED) {
		BBPreclaim(b);
		BBPreclaim(s);
		BBPreclaim(g);
		throw(MAL, "algebra.firstn",
			  SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	n = *getArgReference_lng(stk, pci, pci->retc + 3);
	if (is_lng_nil(n)) {
		n = BUN_MAX;
	} else if (n < 0) {
		BBPreclaim(b);
		BBPreclaim(s);
		BBPreclaim(g);
		throw(MAL, "algebra.firstn", ILLEGAL_ARGUMENT);
	}
	if (n > (lng) BUN_MAX)
		n = BUN_MAX;
	if (getArgType(mb, pci, pci->retc + 4) == TYPE_lng) {
		o = *getArgReference_lng(stk, pci, pci->retc + 4);
		if (o < 0 || o > (lng) BUN_MAX) {
			BBPreclaim(b);
			BBPreclaim(s);
			BBPreclaim(g);
			throw(MAL, "algebra.firstn", ILLEGAL_ARGUMENT);
		}
		if (*getArgReference_bit(stk, pci, pci->retc + 5)) {
			n += o;
			o = 0;
		}
		if (ret2 && o != 0) {
			BBPreclaim(b);
			BBPreclaim(s);
			BBPreclaim(g);
			throw(MAL, "algebra.firstn", ILLEGAL_ARGUMENT);
		}
	}
	asc = *getArgReference_bit(stk, pci, pci->argc - 3);
	nilslast = *getArgReference_bit(stk, pci, pci->argc - 2);
	distinct = *getArgReference_bit(stk, pci, pci->argc - 1);

	if (is_bit_nil(asc)) {
		if (ret2) {
			BBPreclaim(b);
			BBPreclaim(s);
			BBPreclaim(g);
			throw(MAL, "algebra.firstn", ILLEGAL_ARGUMENT);
		}
		if (o > (lng) BATcount(b))
			o = (lng) BATcount(b);
		if ((BUN) o + (BUN) n > BATcount(b))
			n = (lng) BATcount(b) - o;
		bn = BATdense(0, b->hseqbase + (oid) o, (BUN) n);
		if (bn == NULL)
			rc = GDK_FAIL;
	} else if (o > 0) {
		bn = BATfirstn_offset(b, s, g, (BUN) n, (BUN) o, asc, nilslast,
							  distinct);
		if (bn == NULL)
			rc = GDK_FAIL;
	} else
		rc = BATfirstn(&bn, ret2 ? &gn : NULL, b, s, g, (BUN) n,
					   asc, nilslast, distinct);
	BBPunfix(b->batCacheid);
	BBPreclaim(s);
	BBPreclaim(g);
	if (rc != GDK_SUCCEED)
		throw(MAL, "algebra.firstn", GDK_EXCEPTION);
	*ret1 = bn->batCacheid;
	BBPkeepref(bn);
	if (ret2) {
		*ret2 = gn->batCacheid;
		BBPkeepref(gn);
	}
	return MAL_SUCCEED;
}

static str
ALGgroupedfirstn(Client cntxt, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	bat *ret;
	bat sid, gid;
	BAT *s = NULL, *g = NULL;
	BAT *bn = NULL;
	lng n;
	lng o = 0;
	int hasoff = 0;

	(void) cntxt;
	(void) mb;

	n = *getArgReference_lng(stk, pci, 1);
	if (n < 0)
		throw(MAL, "algebra.groupedfirstn", ILLEGAL_ARGUMENT);
	ret = getArgReference_bat(stk, pci, 0);
	if (getArgType(mb, pci, 2) == TYPE_lng) {
		o = *getArgReference_lng(stk, pci, 2);
		if (o < 0)
			throw(MAL, "algebra.groupedfirstn", ILLEGAL_ARGUMENT);
		if (*getArgReference_bit(stk, pci, 3)) {
			n += o;
			o = 0;
		}
		hasoff = 2;
	}
	sid = *getArgReference_bat(stk, pci, 2 + hasoff);
	gid = *getArgReference_bat(stk, pci, 3 + hasoff);
	int nbats = pci->argc - 4 - hasoff;
	if (nbats % 3 != 0)
		throw(MAL, "algebra.groupedfirstn", ILLEGAL_ARGUMENT);
	nbats /= 3;
	BAT **bats = ma_alloc(mb->ma, nbats * sizeof(BAT *));
	bool *ascs = ma_alloc(mb->ma, nbats * sizeof(bool));
	bool *nlss = ma_alloc(mb->ma, nbats * sizeof(bool));
	if (bats == NULL || ascs == NULL || nlss == NULL) {
		throw(MAL, "algebra.groupedfirstn", MAL_MALLOC_FAIL);
	}
	if (!is_bat_nil(sid) && (s = BATdescriptor(sid)) == NULL) {
		throw(MAL, "algebra.groupedfirstn", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	if (!is_bat_nil(gid) && (g = BATdescriptor(gid)) == NULL) {
		BBPreclaim(s);
		throw(MAL, "algebra.groupedfirstn", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	for (int i = 0; i < nbats; i++) {
		bats[i] = BATdescriptor(*getArgReference_bat(stk, pci, i * 3 + 4 + hasoff));
		if (bats[i] == NULL) {
			while (i > 0)
				BBPreclaim(bats[--i]);
			BBPreclaim(g);
			BBPreclaim(s);
			throw(MAL, "algebra.groupedfirstn", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		}
		ascs[i] = *getArgReference_bit(stk, pci, i * 3 + 5 + hasoff);
		nlss[i] = *getArgReference_bit(stk, pci, i * 3 + 6 + hasoff);
	}
	if (o > 0)
		bn = BATgroupedfirstn_offset((BUN) n, (BUN) o, s, g, nbats, bats, ascs, nlss);
	else
		bn = BATgroupedfirstn((BUN) n, s, g, nbats, bats, ascs, nlss);
	BBPreclaim(s);
	BBPreclaim(g);
	for (int i = 0; i < nbats; i++)
		BBPreclaim(bats[i]);
	if (bn == NULL)
		throw(MAL, "algebra.groupedfirstn", GDK_EXCEPTION);
	*ret = bn->batCacheid;
	BBPkeepref(bn);
	return MAL_SUCCEED;
}

static str
ALGunary(bat *result, const bat *bid, BAT *(*func)(BAT *), const char *name)
{
	BAT *b, *bn;

	if ((b = BATdescriptor(*bid)) == NULL) {
		throw(MAL, name, SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	bn = (*func) (b);
	BBPunfix(b->batCacheid);
	if (bn == NULL)
		throw(MAL, name, GDK_EXCEPTION);
	*result = bn->batCacheid;
	BBPkeepref(bn);
	return MAL_SUCCEED;
}

static inline BAT *
BATwcopy(BAT *b)
{
	return COLcopy(b, b->ttype, true, TRANSIENT);
}

static str
ALGcopy(Client ctx, bat *result, const bat *bid)
{
	(void) ctx;
	return ALGunary(result, bid, BATwcopy, "algebra.copy");
}

static str
ALGunique(Client ctx, bat *result, const bat *bid, const bat *sid)
{
	(void) ctx;
	BAT *b, *s = NULL, *bn = NULL;

	if ((b = BATdescriptor(*bid)) == NULL) {
		throw(MAL, "algebra.unique", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	if (sid && !is_bat_nil(*sid) && (s = BATdescriptor(*sid)) == NULL) {
		BBPunfix(b->batCacheid);
		throw(MAL, "algebra.unique", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	bn = BATunique(b, s);
	BBPunfix(b->batCacheid);
	BBPreclaim(s);
	if (bn == NULL)
		throw(MAL, "algebra.unique", GDK_EXCEPTION);
	*result = bn->batCacheid;
	BBPkeepref(bn);
	return MAL_SUCCEED;
}

static str
ALGcrossproduct(bat *l, bat *r, const bat *left, const bat *right,
				const bat *slid, const bat *srid, const bit *max_one)
{
	BAT *L, *R, *bn1, *bn2 = NULL;
	BAT *sl = NULL, *sr = NULL;
	gdk_return ret;

	L = BATdescriptor(*left);
	R = BATdescriptor(*right);
	if (L == NULL || R == NULL) {
		BBPreclaim(L);
		BBPreclaim(R);
		throw(MAL, "algebra.crossproduct",
			  SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	if ((slid && !is_bat_nil(*slid) && (sl = BATdescriptor(*slid)) == NULL) ||
		(srid && !is_bat_nil(*srid) && (sr = BATdescriptor(*srid)) == NULL)) {
		BBPunfix(L->batCacheid);
		BBPunfix(R->batCacheid);
		BBPreclaim(sl);
		/* sr == NULL, so no need to unfix */
		throw(MAL, "algebra.crossproduct",
			  SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	ret = BATsubcross(&bn1, r ? &bn2 : NULL, L, R, sl, sr,
					  max_one && !is_bit_nil(*max_one) && *max_one);
	BBPunfix(L->batCacheid);
	BBPunfix(R->batCacheid);
	BBPreclaim(sl);
	BBPreclaim(sr);
	if (ret != GDK_SUCCEED)
		throw(MAL, "algebra.crossproduct", GDK_EXCEPTION);
	*l = bn1->batCacheid;
	BBPkeepref(bn1);
	if (r) {
		*r = bn2->batCacheid;
		BBPkeepref(bn2);
	}
	return MAL_SUCCEED;
}

static str
ALGcrossproduct1(Client ctx, bat *l, const bat *left, const bat *right, const bit *max_one)
{
	(void) ctx;
	return ALGcrossproduct(l, NULL, left, right, NULL, NULL, max_one);
}

static str
ALGcrossproduct2(Client ctx, bat *l, bat *r, const bat *left, const bat *right,
				 const bit *max_one)
{
	(void) ctx;
	return ALGcrossproduct(l, r, left, right, NULL, NULL, max_one);
}

static str
ALGcrossproduct3(Client ctx, bat *l, bat *r, const bat *left, const bat *right,
				 const bat *sl, const bat *sr, const bit *max_one)
{
	(void) ctx;
	return ALGcrossproduct(l, r, left, right, sl, sr, max_one);
}

static str
ALGcrossproduct4(Client ctx, bat *l, const bat *left, const bat *right, const bat *sl,
				 const bat *sr, const bit *max_one)
{
	(void) ctx;
	return ALGcrossproduct(l, NULL, left, right, sl, sr, max_one);
}

static str
ALGoutercrossproduct3(Client ctx, bat *l, bat *r, const bat *left, const bat *right, const bat *slid, const bat *srid, const bit *max_one)
{
	(void) ctx;
	BAT *L, *R, *bn1, *bn2 = NULL;
	BAT *sl = NULL, *sr = NULL;
	gdk_return ret;

	L = BATdescriptor(*left);
	R = BATdescriptor(*right);
	if (L == NULL || R == NULL) {
		BBPreclaim(L);
		BBPreclaim(R);
		throw(MAL, "algebra.crossproduct", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	if ((slid && !is_bat_nil(*slid) && (sl = BATdescriptor(*slid)) == NULL) ||
		(srid && !is_bat_nil(*srid) && (sr = BATdescriptor(*srid)) == NULL)) {
		BBPunfix(L->batCacheid);
		BBPunfix(R->batCacheid);
		BBPreclaim(sl);
		/* sr == NULL, so no need to unfix */
		throw(MAL, "algebra.crossproduct", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	ret = BAToutercross(&bn1, r ? &bn2 : NULL, L, R, sl, sr,
					  max_one && !is_bit_nil(*max_one) && *max_one);
	BBPunfix(L->batCacheid);
	BBPunfix(R->batCacheid);
	BBPreclaim(sl);
	BBPreclaim(sr);
	if (ret != GDK_SUCCEED)
		throw(MAL, "algebra.crossproduct", GDK_EXCEPTION);
	*l = bn1->batCacheid;
	BBPkeepref(bn1);
	if (r) {
		*r = bn2->batCacheid;
		BBPkeepref(bn2);
	}
	return MAL_SUCCEED;
}

static str
ALGprojection2(Client ctx, bat *result, const bat *lid, const bat *r1id, const bat *r2id)
{
	(void) ctx;
	BAT *l, *r1, *r2 = NULL, *bn;

	if ((l = BATdescriptor(*lid)) == NULL) {
		throw(MAL, "algebra.projection",
			  SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	if ((r1 = BATdescriptor(*r1id)) == NULL) {
		BBPunfix(l->batCacheid);
		throw(MAL, "algebra.projection",
			  SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	if (r2id && !is_bat_nil(*r2id) && (r2 = BATdescriptor(*r2id)) == NULL) {
		BBPunfix(l->batCacheid);
		BBPunfix(r1->batCacheid);
		throw(MAL, "algebra.projection",
			  SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	bn = BATproject2(l, r1, r2);
	BBPunfix(l->batCacheid);
	BBPunfix(r1->batCacheid);
	BBPreclaim(r2);
	if (bn == NULL)
		throw(MAL, "algebra.projection", GDK_EXCEPTION);
	*result = bn->batCacheid;
	BBPkeepref(bn);
	return MAL_SUCCEED;
}

str
ALGprojection(Client ctx, bat *result, const bat *lid, const bat *rid)
{
	(void) ctx;
	return ALGprojection2(ctx, result, lid, rid, NULL);
}

static str
ALGsort33(Client ctx, bat *result, bat *norder, bat *ngroup, const bat *bid,
		  const bat *order, const bat *group, const bit *reverse,
		  const bit *nilslast, const bit *stable)
{
	(void) ctx;
	BAT *bn = NULL, *on = NULL, *gn = NULL;
	BAT *b = NULL, *o = NULL, *g = NULL;

	if ((b = BATdescriptor(*bid)) == NULL)
		throw(MAL, "algebra.sort", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	if (order && !is_bat_nil(*order) && (o = BATdescriptor(*order)) == NULL) {
		BBPunfix(b->batCacheid);
		throw(MAL, "algebra.sort", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	if (group &&!is_bat_nil(*group) && (g = BATdescriptor(*group)) == NULL) {
		BBPreclaim(o);
		BBPunfix(b->batCacheid);
		throw(MAL, "algebra.sort", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	if (BATsort(result ? &bn : NULL,
				norder ? &on : NULL,
				ngroup ? &gn : NULL,
				b, o, g, *reverse, *nilslast, *stable) != GDK_SUCCEED) {
		BBPreclaim(o);
		BBPreclaim(g);
		BBPunfix(b->batCacheid);
		throw(MAL, "algebra.sort", GDK_EXCEPTION);
	}
	BBPunfix(b->batCacheid);
	BBPreclaim(o);
	BBPreclaim(g);
	if (result) {
		*result = bn->batCacheid;
		BBPkeepref(bn);
	}
	if (norder) {
		*norder = on->batCacheid;
		BBPkeepref(on);
	}
	if (ngroup) {
		*ngroup = gn->batCacheid;
		BBPkeepref(gn);
	}
	return MAL_SUCCEED;
}

static str
ALGsort32(Client ctx, bat *result, bat *norder, const bat *bid, const bat *order,
		  const bat *group, const bit *reverse, const bit *nilslast,
		  const bit *stable)
{
	(void) ctx;
	return ALGsort33(ctx, result, norder, NULL, bid, order, group, reverse, nilslast,
					 stable);
}

static str
ALGsort31(Client ctx, bat *result, const bat *bid, const bat *order, const bat *group,
		  const bit *reverse, const bit *nilslast, const bit *stable)
{
	(void) ctx;
	return ALGsort33(ctx, result, NULL, NULL, bid, order, group, reverse, nilslast,
					 stable);
}

static str
ALGsort23(Client ctx, bat *result, bat *norder, bat *ngroup, const bat *bid,
		  const bat *order, const bit *reverse, const bit *nilslast,
		  const bit *stable)
{
	(void) ctx;
	return ALGsort33(ctx, result, norder, ngroup, bid, order, NULL, reverse,
					 nilslast, stable);
}

static str
ALGsort22(Client ctx, bat *result, bat *norder, const bat *bid, const bat *order,
		  const bit *reverse, const bit *nilslast, const bit *stable)
{
	(void) ctx;
	return ALGsort33(ctx, result, norder, NULL, bid, order, NULL, reverse, nilslast,
					 stable);
}

static str
ALGsort21(Client ctx, bat *result, const bat *bid, const bat *order, const bit *reverse,
		  const bit *nilslast, const bit *stable)
{
	(void) ctx;
	return ALGsort33(ctx, result, NULL, NULL, bid, order, NULL, reverse, nilslast,
					 stable);
}

static str
ALGsort13(Client ctx, bat *result, bat *norder, bat *ngroup, const bat *bid,
		  const bit *reverse, const bit *nilslast, const bit *stable)
{
	(void) ctx;
	return ALGsort33(ctx, result, norder, ngroup, bid, NULL, NULL, reverse, nilslast,
					 stable);
}

static str
ALGsort12(Client ctx, bat *result, bat *norder, const bat *bid, const bit *reverse,
		  const bit *nilslast, const bit *stable)
{
	(void) ctx;
	return ALGsort33(ctx, result, norder, NULL, bid, NULL, NULL, reverse, nilslast,
					 stable);
}

static str
ALGsort11(Client ctx, bat *result, const bat *bid, const bit *reverse, const bit *nilslast,
		  const bit *stable)
{
	(void) ctx;
	return ALGsort33(ctx, result, NULL, NULL, bid, NULL, NULL, reverse, nilslast,
					 stable);
}

static str
ALGcountCND_nil(Client ctx, lng *result, const bat *bid, const bat *cnd,
				const bit *ignore_nils)
{
	(void) ctx;
	BAT *b, *s = NULL;

	if ((b = BATdescriptor(*bid)) == NULL) {
		throw(MAL, "aggr.count", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	if (cnd && !is_bat_nil(*cnd) && (s = BATdescriptor(*cnd)) == NULL) {
		BBPunfix(b->batCacheid);
		throw(MAL, "aggr.count", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	if (b->ttype == TYPE_msk || mask_cand(b)) {
		BATsum(result, TYPE_lng, b, s, *ignore_nils, false, false);
	} else if (*ignore_nils) {
		*result = (lng) BATcount_no_nil(b, s);
	} else {
		struct canditer ci;
		canditer_init(&ci, b, s);
		*result = (lng) ci.ncand;
	}
	BBPreclaim(s);
	BBPunfix(b->batCacheid);
	return MAL_SUCCEED;
}

static str
ALGcount_nil(Client ctx, lng *result, const bat *bid, const bit *ignore_nils)
{
	(void) ctx;
	return ALGcountCND_nil(ctx, result, bid, NULL, ignore_nils);
}

static str
ALGcountCND_bat(Client ctx, lng *result, const bat *bid, const bat *cnd)
{
	(void) ctx;
	return ALGcountCND_nil(ctx, result, bid, cnd, &(bit) { 0 });
}

static str
ALGcount_bat(Client ctx, lng *result, const bat *bid)
{
	(void) ctx;
	return ALGcountCND_nil(ctx, result, bid, NULL, &(bit) { 0 });
}

static str
ALGcountCND_no_nil(Client ctx, lng *result, const bat *bid, const bat *cnd)
{
	(void) ctx;
	return ALGcountCND_nil(ctx, result, bid, cnd, &(bit) { 1 });
}

static str
ALGcount_no_nil(Client ctx, lng *result, const bat *bid)
{
	(void) ctx;
	return ALGcountCND_nil(ctx, result, bid, NULL, &(bit) { 1 });
}

static str
ALGslice(bat *ret, const bat *bid, const lng *start, const lng *end)
{
	BAT *b, *bn = NULL;

	if ((b = BATdescriptor(*bid)) == NULL) {
		throw(MAL, "algebra.slice", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	if (slice(&bn, b, *start, *end) == GDK_SUCCEED) {
		*ret = bn->batCacheid;
		BBPkeepref(bn);
		BBPunfix(b->batCacheid);
		return MAL_SUCCEED;
	}
	BBPunfix(b->batCacheid);
	throw(MAL, "algebra.slice", GDK_EXCEPTION);
}

static str
ALGslice_int(Client ctx, bat *ret, const bat *bid, const int *start, const int *end)
{
	(void) ctx;
	lng s = *start;
	lng e = (is_int_nil(*end) ? lng_nil : *end);

	return ALGslice(ret, bid, &s, &e);
}

static str
ALGslice_lng(Client ctx, bat *ret, const bat *bid, const lng *start, const lng *end)
{
	(void) ctx;
	lng s = *start;
	lng e = *end;

	return ALGslice(ret, bid, &s, &e);
}

/* carve out a slice based on the OIDs */
/* beware that BATs may have different OID bases */
static str
ALGslice_oid(Client ctx, bat *ret, const bat *bid, const oid *start, const oid *end)
{
	(void) ctx;
	lng s = (lng) (is_oid_nil(*start) ? 0 : (lng) *start);
	lng e = (is_oid_nil(*end) ? lng_nil : (lng) *end);

	return ALGslice(ret, bid, &s, &e);
}

static str
ALGsubslice_lng(Client ctx, bat *ret, const bat *bid, const lng *start, const lng *end)
{
	(void) ctx;
	BAT *b, *bn;
	BUN s, e;

	if (*start < 0 || (*end < 0 && !is_lng_nil(*end)))
		throw(MAL, "algebra.subslice", ILLEGAL_ARGUMENT);
	if ((b = BBPquickdesc(*bid)) == NULL)
		throw(MAL, "algebra.subslice", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	s = (BUN) *start;
	if (s > BATcount(b))
		s = BATcount(b);
	e = is_lng_nil(*end) ? BATcount(b) : (BUN) *end + 1;
	if (e > BATcount(b))
		e = BATcount(b);
	if (e < s)
		e = s;
	bn = BATdense(0, b->hseqbase + s, e - s);
	if (bn == NULL)
		throw(MAL, "algebra.subslice", SQLSTATE(HY013) MAL_MALLOC_FAIL);
	*ret = bn->batCacheid;
	BBPkeepref(bn);
	return MAL_SUCCEED;
}

/*
 * BUN Get/Fetch
 */

static str
doALGfetch(allocator *ma, ptr ret, BAT *b, BUN pos)
{
	assert(pos <= BUN_MAX);
	BATiter bi = bat_iterator(b);
	if (ATOMextern(b->ttype)) {
		const void *_src = BUNtail(&bi, pos);
		size_t _len = ATOMlen(b->ttype, _src);
		ptr _dst = ma_alloc(ma, _len);
		if (_dst == NULL) {
			bat_iterator_end(&bi);
			throw(MAL, "doAlgFetch", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		}
		memcpy(_dst, _src, _len);
		*(ptr *) ret = _dst;
	} else {
		size_t _s = ATOMsize(ATOMtype(b->ttype));
		if (b->ttype == TYPE_void) {
			*(oid *) ret = b->tseqbase;
			if (!is_oid_nil(b->tseqbase))
				*(oid *) ret += pos;
		} else if (_s == 4) {
			*(int *) ret = ((int *) bi.base)[pos];
		} else if (_s == 1) {
			*(bte *) ret = ((bte *) bi.base)[pos];
		} else if (_s == 2) {
			*(sht *) ret = ((sht *) bi.base)[pos];
		} else if (_s == 8) {
			*(lng *) ret = ((lng *) bi.base)[pos];
#ifdef HAVE_HGE
		} else if (_s == 16) {
			*(hge *) ret = ((hge *) bi.base)[pos];
#endif
		} else {
			memcpy(ret, (const char *) bi.base + (pos << bi.shift), _s);
		}
	}
	bat_iterator_end(&bi);
	return MAL_SUCCEED;
}

static str
ALGfetch(allocator *ma, ptr ret, const bat *bid, const lng *pos)
{
	BAT *b;
	str msg;

	if ((b = BATdescriptor(*bid)) == NULL) {
		throw(MAL, "algebra.fetch", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	if (*pos < (lng) 0) {
		BBPunfix(b->batCacheid);
		throw(MAL, "algebra.fetch",
			  ILLEGAL_ARGUMENT ": row index to fetch must be non negative\n");
	}
	if (BATcount(b) == 0) {
		BBPunfix(b->batCacheid);
		throw(MAL, "algebra.fetch",
			  ILLEGAL_ARGUMENT
			  ": cannot fetch a single row from an empty input\n");
	}
	if (*pos >= (lng) BATcount(b)) {
		BBPunfix(b->batCacheid);
		throw(MAL, "algebra.fetch",
			  ILLEGAL_ARGUMENT ": row index to fetch is out of range\n");
	}
	msg = doALGfetch(ma, ret, b, (BUN) *pos);
	BBPunfix(b->batCacheid);
	return msg;
}

str
ALGfetchoid(Client ctx, ptr ret, const bat *bid, const oid *pos)
{
	allocator *ma = ctx->curprg->def->ma;
	lng o = *pos;

	return ALGfetch(ma, ret, bid, &o);
}

static str
ALGexist(Client ctx, bit *ret, const bat *bid, const void *val)
{
	(void) ctx;
	BAT *b;
	BUN q;

	if ((b = BATdescriptor(*bid)) == NULL) {
		throw(MAL, "algebra.exist", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	derefStr(b, val);
	q = BUNfnd(b, val);
	*ret = (q != BUN_NONE);
	BBPunfix(b->batCacheid);
	return MAL_SUCCEED;
}

static str
ALGfind(Client ctx, oid *ret, const bat *bid, ptr val)
{
	(void) ctx;
	BAT *b;
	BUN q;
	str msg = MAL_SUCCEED;

	if ((b = BATdescriptor(*bid)) == NULL) {
		throw(MAL, "algebra.find", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	derefStr(b, val);
	q = BUNfnd(b, val);

	if (q == BUN_NONE) {
		*ret = oid_nil;
	} else
		*ret = (oid) q;
	BBPunfix(b->batCacheid);
	return msg;
}


static str
ALGprojecttail(Client cntxt, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	bat *ret = getArgReference_bat(stk, pci, 0);
	bat bid = *getArgReference_bat(stk, pci, 1);
	const ValRecord *v = &stk->stk[getArg(pci, 2)];
	BAT *b, *bn;

	(void) cntxt;
	(void) mb;
	if (isaBatType(getArgType(mb, pci, 2)))
		throw(MAL, "algebra.project", "Scalar value expected");
	if ((b = BBPquickdesc(bid)) == NULL)
		throw(MAL, "algebra.project", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	bn = BATconstant(b->hseqbase, v->vtype, VALptr(v), BATcount(b), TRANSIENT);
	if (bn == NULL) {
		*ret = bat_nil;
		throw(MAL, "algebra.project", SQLSTATE(HY013) MAL_MALLOC_FAIL);
	}
	*ret = bn->batCacheid;
	BBPkeepref(bn);
	return MAL_SUCCEED;
}


static str
ALGreuse(Client ctx, bat *ret, const bat *bid)
{
	(void) ctx;
	BAT *b, *bn;
	if ((b = BATdescriptor(*bid)) == NULL)
		throw(MAL, "algebra.reuse", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);

	if (!b->batTransient || b->batRestricted != BAT_WRITE) {
		if (ATOMvarsized(b->ttype)) {
			bn = BATwcopy(b);
			if (bn == NULL) {
				BBPunfix(b->batCacheid);
				throw(MAL, "algebra.reuse", SQLSTATE(HY013) MAL_MALLOC_FAIL);
			}
		} else {
			bn = COLnew(b->hseqbase, b->ttype, BATcount(b), TRANSIENT);
			if (bn == NULL) {
				BBPunfix(b->batCacheid);
				throw(MAL, "algebra.reuse", SQLSTATE(HY013) MAL_MALLOC_FAIL);
			}
			BATsetcount(bn, BATcount(b));
			bn->tsorted = false;
			bn->trevsorted = false;
			BATkey(bn, false);
		}
		*ret = bn->batCacheid;
		BBPkeepref(bn);
		BBPunfix(b->batCacheid);
	} else
		BBPkeepref(b);
	return MAL_SUCCEED;
}

/*
 * BAT standard deviation
 */
static str
ALGstdev(Client ctx, dbl *res, const bat *bid)
{
	(void) ctx;
	BAT *b;
	dbl stdev;

	if ((b = BATdescriptor(*bid)) == NULL)
		throw(MAL, "aggr.stdev", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	stdev = BATcalcstdev_sample(NULL, b);
	BBPunfix(b->batCacheid);
	if (is_dbl_nil(stdev) && GDKerrbuf && GDKerrbuf[0])
		throw(MAL, "aggr.stdev", GDK_EXCEPTION);
	*res = stdev;
	return MAL_SUCCEED;
}

static str
ALGstdevp(Client ctx, dbl *res, const bat *bid)
{
	(void) ctx;
	BAT *b;
	dbl stdev;

	if ((b = BATdescriptor(*bid)) == NULL)
		throw(MAL, "aggr.stdevp", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	stdev = BATcalcstdev_population(NULL, b);
	BBPunfix(b->batCacheid);
	if (is_dbl_nil(stdev) && GDKerrbuf && GDKerrbuf[0])
		throw(MAL, "aggr.stdevp", GDK_EXCEPTION);
	*res = stdev;
	return MAL_SUCCEED;
}

/*
 * BAT variance
 */
static str
ALGvariance(Client ctx, dbl *res, const bat *bid)
{
	(void) ctx;
	BAT *b;
	dbl variance;

	if ((b = BATdescriptor(*bid)) == NULL)
		throw(MAL, "aggr.variance", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	variance = BATcalcvariance_sample(NULL, b);
	BBPunfix(b->batCacheid);
	if (is_dbl_nil(variance) && GDKerrbuf && GDKerrbuf[0])
		throw(MAL, "aggr.variance", GDK_EXCEPTION);
	*res = variance;
	return MAL_SUCCEED;
}

static str
ALGvariancep(Client ctx, dbl *res, const bat *bid)
{
	(void) ctx;
	BAT *b;
	dbl variance;

	if ((b = BATdescriptor(*bid)) == NULL)
		throw(MAL, "aggr.variancep", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	variance = BATcalcvariance_population(NULL, b);
	BBPunfix(b->batCacheid);
	if (is_dbl_nil(variance) && GDKerrbuf && GDKerrbuf[0])
		throw(MAL, "aggr.variancep", GDK_EXCEPTION);
	*res = variance;
	return MAL_SUCCEED;
}

/*
 * BAT covariance
 */
static str
ALGcovariance(Client ctx, dbl *res, const bat *bid1, const bat *bid2)
{
	(void) ctx;
	BAT *b1, *b2;
	dbl covariance;

	if ((b1 = BATdescriptor(*bid1)) == NULL)
		throw(MAL, "aggr.covariance", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	if ((b2 = BATdescriptor(*bid2)) == NULL) {
		BBPunfix(b1->batCacheid);
		throw(MAL, "aggr.covariance", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}

	covariance = BATcalccovariance_sample(b1, b2);
	BBPunfix(b1->batCacheid);
	BBPunfix(b2->batCacheid);
	if (is_dbl_nil(covariance) && GDKerrbuf && GDKerrbuf[0])
		throw(MAL, "aggr.covariance", GDK_EXCEPTION);
	*res = covariance;
	return MAL_SUCCEED;
}

static str
ALGcovariancep(Client ctx, dbl *res, const bat *bid1, const bat *bid2)
{
	(void) ctx;
	BAT *b1, *b2;
	dbl covariance;

	if ((b1 = BATdescriptor(*bid1)) == NULL)
		throw(MAL, "aggr.covariancep", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	if ((b2 = BATdescriptor(*bid2)) == NULL) {
		BBPunfix(b1->batCacheid);
		throw(MAL, "aggr.covariancep", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}

	covariance = BATcalccovariance_population(b1, b2);
	BBPunfix(b1->batCacheid);
	BBPunfix(b2->batCacheid);
	if (is_dbl_nil(covariance) && GDKerrbuf && GDKerrbuf[0])
		throw(MAL, "aggr.covariancep", GDK_EXCEPTION);
	*res = covariance;
	return MAL_SUCCEED;
}

/*
 * BAT correlation
 */
static str
ALGcorr(Client ctx, dbl *res, const bat *bid1, const bat *bid2)
{
	(void) ctx;
	BAT *b1, *b2;
	dbl covariance;

	if ((b1 = BATdescriptor(*bid1)) == NULL)
		throw(MAL, "aggr.corr", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	if ((b2 = BATdescriptor(*bid2)) == NULL) {
		BBPunfix(b1->batCacheid);
		throw(MAL, "aggr.corr", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}

	covariance = BATcalccorrelation(b1, b2);
	BBPunfix(b1->batCacheid);
	BBPunfix(b2->batCacheid);
	if (is_dbl_nil(covariance) && GDKerrbuf && GDKerrbuf[0])
		throw(MAL, "aggr.corr", GDK_EXCEPTION);
	*res = covariance;
	return MAL_SUCCEED;
}

#include "mel.h"
static mel_func algebra_init_funcs[] = {
 command("algebra", "groupby", ALGgroupby, false, "Produces a new BAT with groups identified by the head column. The result contains tail times the head value, ie the tail contains the result group sizes.", args(1,3, batarg("",oid),batarg("gids",oid),batarg("cnts",lng))),
 command("algebra", "find", ALGfind, false, "Returns the index position of a value.  If no such BUN exists return OID-nil.", args(1,3, arg("",oid),batargany("b",1),argany("t",1))),
 command("algebra", "fetch", ALGfetchoid, false, "Returns the value of the BUN at x-th position with 0 <= x < b.count", args(1,3, argany("",1),batargany("b",1),arg("x",oid))),
 pattern("algebra", "project", ALGprojecttail, false, "Fill the tail with a constant", args(1,3, batargany("",2),batargany("b",1),argany("v",2))),
 command("algebra", "projection", ALGprojection, false, "Project left input onto right input.", args(1,3, batargany("",1),batarg("left",oid),batargany("right",1))),
 command("algebra", "projection", ALGprojection2, false, "Project left input onto right inputs which should be consecutive.", args(1,4, batargany("",1),batarg("left",oid),batargany("right1",1),batargany("right2",1))),
 command("algebra", "copy", ALGcopy, false, "Returns physical copy of a BAT.", args(1,2, batargany("",1),batargany("b",1))),
 command("algebra", "exist", ALGexist, false, "Returns whether 'val' occurs in b.", args(1,3, arg("",bit),batargany("b",1),argany("val",1))),
 command("algebra", "select", ALGselect1, false, "Select all head values for which the tail value is in range. Input is a dense-headed BAT, output is a dense-headed BAT with in the tail the head value of the input BAT for which the tail value is between the values low and high (inclusive if li respectively hi is set).  The output BAT is sorted on the tail value.  If low or high is nil, the boundary is not considered (effectively - and + infinity).  If anti is set, the result is the complement.  Nil values in the tail are never matched, unless low=nil, high=nil, li=1, hi=1, anti=0.  All non-nil values are returned if low=nil, high=nil, and li, hi are not both 1, or anti=1. Note that the output is suitable as second input for the other version of this function.", args(1,7, batarg("",oid),batargany("b",1),argany("low",1),argany("high",1),arg("li",bit),arg("hi",bit),arg("anti",bit))),
 command("algebra", "select", ALGselect2, false, "Select all head values of the first input BAT for which the tail value is in range and for which the head value occurs in the tail of the second input BAT. The first input is a dense-headed BAT, the second input is a dense-headed BAT with sorted tail, output is a dense-headed BAT with in the tail the head value of the input BAT for which the tail value is between the values low and high (inclusive if li respectively hi is set).  The output BAT is sorted on the tail value.  If low or high is nil, the boundary is not considered (effectively - and + infinity).  If anti is set, the result is the complement.  Nil values in the tail are never matched, unless low=nil, high=nil, li=1, hi=1, anti=0.  All non-nil values are returned if low=nil, high=nil, and li, hi are not both 1, or anti=1. Note that the output is suitable as second input for this function.", args(1,8, batarg("",oid),batargany("b",1),batarg("s",oid),argany("low",1),argany("high",1),arg("li",bit),arg("hi",bit),arg("anti",bit))),
 command("algebra", "select", ALGselect1nil, false, "With unknown set, each nil != nil", args(1,8, batarg("",oid),batargany("b",1),argany("low",1),argany("high",1),arg("li",bit),arg("hi",bit),arg("anti",bit),arg("unknown",bit))),
 command("algebra", "select", ALGselect2nil, false, "With unknown set, each nil != nil", args(1,9, batarg("",oid),batargany("b",1),batarg("s",oid),argany("low",1),argany("high",1),arg("li",bit),arg("hi",bit),arg("anti",bit),arg("unknown",bit))),
 command("algebra", "thetaselect", ALGthetaselect2, false, "Select all head values of the first input BAT for which the tail value obeys the relation value OP VAL and for which the head value occurs in the tail of the second input BAT. Input is a dense-headed BAT, output is a dense-headed BAT with in the tail the head value of the input BAT for which the relationship holds.  The output BAT is sorted on the tail value.", args(1,5, batarg("",oid),batargany("b",1),batarg("s",oid),argany("val",1),arg("op",str))),
 command("algebra", "markselect", ALGmarkselect, false, "Group on group-ids, return aggregated anyequal or allnotequal", args(2,6, batarg("",oid), batarg("", bit), batarg("gid",oid), batarg("m", bit), batarg("p", bit), arg("any", bit))),
 command("algebra", "markselect", ALGmarkselect2, false, "Return (gid, mark&&pred). If 'aggr', group on gid, return aggregated (gid, mark&&pred). If 'outer', return a row for each (grouped) gid; otherwise, return only the rows where mark&&pred != FALSE.", args(2,7, batarg("",oid), batarg("", bit), batarg("gid", oid), batarg("mark", bit), batarg("pred", bit), arg('aggr',bit), arg('outer',bit))),
 command("algebra", "single", ALGsingle, false, "Check for single result ids.", args(1,3, batarg("r",oid), batarg("cands", oid), batarg("i", oid))),
 command("algebra", "outerselect", ALGouterselect, false, "Per input lid return at least one row, if none of the predicates (p) hold, return a nil, else 'all' true cases.", args(2,7, batarg("",oid), batarg("", bit), batarg("lid", oid), batarg("rid", bit), batarg("predicate", bit), arg("any", bit), arg("single", bit))),
 command("algebra", "selectNotNil", ALGselectNotNil, false, "Select all not-nil values", args(1,2, batargany("",1),batargany("b",1))),
 command("algebra", "sort", ALGsort11, false, "Returns a copy of the BAT sorted on tail values. The order is descending if the reverse bit is set. This is a stable sort if the stable bit is set.", args(1,5, batargany("",1),batargany("b",1),arg("reverse",bit),arg("nilslast",bit),arg("stable",bit))),
 command("algebra", "sort", ALGsort12, false, "Returns a copy of the BAT sorted on tail values and a BAT that specifies how the input was reordered. The order is descending if the reverse bit is set. This is a stable sort if the stable bit is set.", args(2,6, batargany("",1),batarg("",oid),batargany("b",1),arg("reverse",bit),arg("nilslast",bit),arg("stable",bit))),
 command("algebra", "sort", ALGsort13, false, "Returns a copy of the BAT sorted on tail values, a BAT that specifies how the input was reordered, and a BAT with group information. The order is descending if the reverse bit is set. This is a stable sort if the stable bit is set.", args(3,7, batargany("",1),batarg("",oid),batarg("",oid),batargany("b",1),arg("reverse",bit),arg("nilslast",bit),arg("stable",bit))),
 command("algebra", "sort", ALGsort21, false, "Returns a copy of the BAT sorted on tail values. The order is descending if the reverse bit is set. This is a stable sort if the stable bit is set.", args(1,6, batargany("",1),batargany("b",1),batarg("o",oid),arg("reverse",bit),arg("nilslast",bit),arg("stable",bit))),
 command("algebra", "sort", ALGsort22, false, "Returns a copy of the BAT sorted on tail values and a BAT that specifies how the input was reordered. The order is descending if the reverse bit is set. This is a stable sort if the stable bit is set.", args(2,7, batargany("",1),batarg("",oid),batargany("b",1),batarg("o",oid),arg("reverse",bit),arg("nilslast",bit),arg("stable",bit))),
 command("algebra", "sort", ALGsort23, false, "Returns a copy of the BAT sorted on tail values, a BAT that specifies how the input was reordered, and a BAT with group information. The order is descending if the reverse bit is set. This is a stable sort if the stable bit is set.", args(3,8, batargany("",1),batarg("",oid),batarg("",oid),batargany("b",1),batarg("o",oid),arg("reverse",bit),arg("nilslast",bit),arg("stable",bit))),
 command("algebra", "sort", ALGsort31, false, "Returns a copy of the BAT sorted on tail values. The order is descending if the reverse bit is set. This is a stable sort if the stable bit is set.", args(1,7, batargany("",1),batargany("b",1),batarg("o",oid),batarg("g",oid),arg("reverse",bit),arg("nilslast",bit),arg("stable",bit))),
 command("algebra", "sort", ALGsort32, false, "Returns a copy of the BAT sorted on tail values and a BAT that specifies how the input was reordered. The order is descending if the reverse bit is set. This is a stable sort if the stable bit is set.", args(2,8, batargany("",1),batarg("",oid),batargany("b",1),batarg("o",oid),batarg("g",oid),arg("reverse",bit),arg("nilslast",bit),arg("stable",bit))),
 command("algebra", "sort", ALGsort33, false, "Returns a copy of the BAT sorted on tail values, a BAT that specifies how the input was reordered, and a BAT with group information. The order is descending if the reverse bit is set. This is a stable sort if the stable bit is set.", args(3,9, batargany("",1),batarg("",oid),batarg("",oid),batargany("b",1),batarg("o",oid),batarg("g",oid),arg("reverse",bit),arg("nilslast",bit),arg("stable",bit))),
 command("algebra", "unique", ALGunique, false, "Select all unique values from the tail of the first input. Input is a dense-headed BAT, the second input is a dense-headed BAT with sorted tail, output is a dense-headed BAT with in the tail the head value of the input BAT that was selected.  The output BAT is sorted on the tail value.  The second input BAT is a list of candidates.", args(1,3, batarg("",oid),batargany("b",1),batarg("s",oid))),
 command("algebra", "crossproduct", ALGcrossproduct2, false, "Returns 2 columns with all BUNs, consisting of the head-oids from 'left' and 'right' for which there are BUNs in 'left' and 'right' with equal tails", args(2,5, batarg("l",oid),batarg("r",oid),batargany("left",1),batargany("right",2),arg("max_one",bit))),
 command("algebra", "crossproduct", ALGcrossproduct1, false, "Compute the cross product of both input bats; but only produce left output", args(1,4, batarg("",oid),batargany("left",1),batargany("right",2),arg("max_one",bit))),
 command("algebra", "crossproduct", ALGcrossproduct3, false, "Compute the cross product of both input bats", args(2,7, batarg("l",oid),batarg("r",oid),batargany("left",1),batargany("right",2),batarg("sl",oid),batarg("sr",oid),arg("max_one",bit))),
 command("algebra", "crossproduct", ALGcrossproduct4, false, "Compute the cross product of both input bats; but only produce left output", args(1,6, batarg("",oid),batargany("left",1),batargany("right",2),batarg("sl",oid),batarg("sr",oid),arg("max_one",bit))),
 command("algebra", "outercrossproduct", ALGoutercrossproduct3, false, "Compute the outer cross product of both input bats", args(2,7, batarg("l",oid),batarg("r",oid),batargany("left",1),batargany("right",2),batarg("sl",oid),batarg("sr",oid),arg("max_one",bit))),
 command("algebra", "join", ALGjoin, false, "Join", args(2,8, batarg("",oid),batarg("",oid),batargany("l",1),batargany("r",1),batarg("sl",oid),batarg("sr",oid),arg("nil_matches",bit),arg("estimate",lng))),
 command("algebra", "join", ALGjoin1, false, "Join; only produce left output", args(1,7, batarg("",oid),batargany("l",1),batargany("r",1),batarg("sl",oid),batarg("sr",oid),arg("nil_matches",bit),arg("estimate",lng))),
 command("algebra", "leftjoin", ALGleftjoin, false, "Left join with candidate lists", args(2,8, batarg("",oid),batarg("",oid),batargany("l",1),batargany("r",1),batarg("sl",oid),batarg("sr",oid),arg("nil_matches",bit),arg("estimate",lng))),
 command("algebra", "leftjoin", ALGleftjoin1, false, "Left join with candidate lists; only produce left output", args(1,7, batarg("",oid),batargany("l",1),batargany("r",1),batarg("sl",oid),batarg("sr",oid),arg("nil_matches",bit),arg("estimate",lng))),
 command("algebra", "outerjoin", ALGouterjoin, false, "Left outer join with candidate lists", args(2,9, batarg("",oid),batarg("",oid),batargany("l",1),batargany("r",1),batarg("sl",oid),batarg("sr",oid),arg("nil_matches",bit),arg("match_one",bit),arg("estimate",lng))),
 command("algebra", "outerjoin", ALGouterjoin1, false, "Left outer join with candidate lists; only produce left output", args(1,8,batarg("",oid),batargany("l",1),batargany("r",1),batarg("sl",oid),batarg("sr",oid),arg("nil_matches",bit),arg("match_one",bit),arg("estimate",lng))),
 command("algebra", "semijoin", ALGsemijoin, false, "Semi join with candidate lists", args(2,9, batarg("",oid),batarg("",oid),batargany("l",1),batargany("r",1),batarg("sl",oid),batarg("sr",oid),arg("nil_matches",bit),arg("max_one",bit),arg("estimate",lng))),
 command("algebra", "markjoin", ALGmark2join, false, "Mark join with candidate lists", args(2,8, batarg("",oid),batarg("",bit),batargany("l",1),batargany("r",1),batarg("sl",oid),batarg("sr",oid),arg("nil_matches", bit), arg("estimate",lng))),
 command("algebra", "markjoin", ALGmark3join, false, "Mark join with candidate lists", args(3,9, batarg("",oid),batarg("",oid),batarg("",bit),batargany("l",1),batargany("r",1),batarg("sl",oid),batarg("sr",oid),arg("nil_matches", bit), arg("estimate",lng))),
 command("algebra", "grpmrkjoin", ALGgrpmrkjoin, false, "Special mark join for muti-column anti join with candidate lists", args(3,9, batarg("",oid),batarg("",oid),batarg("",bit),batargany("l",1),batargany("r",1),batarg("sl",oid),batarg("sr",oid),arg("outer", bit), arg("estimate",lng))),
 command("algebra", "thetajoin", ALGthetajoin, false, "Theta join with candidate lists", args(2,9, batarg("",oid),batarg("",oid),batargany("l",1),batargany("r",1),batarg("sl",oid),batarg("sr",oid),arg("op",int),arg("nil_matches",bit),arg("estimate",lng))),
 command("algebra", "thetajoin", ALGthetajoin1, false, "Theta join with candidate lists; only produce left output", args(1,8, batarg("",oid),batargany("l",1),batargany("r",1),batarg("sl",oid),batarg("sr",oid),arg("op",int),arg("nil_matches",bit),arg("estimate",lng))),
 command("algebra", "bandjoin", ALGbandjoin, false, "Band join: values in l and r match if r - c1 <[=] l <[=] r + c2", args(2,11, batarg("",oid),batarg("",oid),batargany("l",1),batargany("r",1),batarg("sl",oid),batarg("sr",oid),argany("c1",1),argany("c2",1),arg("li",bit),arg("hi",bit),arg("estimate",lng))),
 command("algebra", "bandjoin", ALGbandjoin1, false, "Band join: values in l and r match if r - c1 <[=] l <[=] r + c2; only produce left output", args(1,10, batarg("",oid),batargany("l",1),batargany("r",1),batarg("sl",oid),batarg("sr",oid),argany("c1",1),argany("c2",1),arg("li",bit),arg("hi",bit),arg("estimate",lng))),
 command("algebra", "rangejoin", ALGrangejoin, false, "Range join: values in l and r1/r2 match if r1 <[=] l <[=] r2", args(2,12, batarg("",oid),batarg("",oid),batargany("l",1),batargany("r1",1),batargany("r2",1),batarg("sl",oid),batarg("sr",oid),arg("li",bit),arg("hi",bit),arg("anti",bit),arg("symmetric",bit),arg("estimate",lng))),
 command("algebra", "rangejoin", ALGrangejoin1, false, "Range join: values in l and r1/r2 match if r1 <[=] l <[=] r2; only produce left output", args(1,11,batarg("",oid),batargany("l",1),batargany("r1",1),batargany("r2",1),batarg("sl",oid),batarg("sr",oid),arg("li",bit),arg("hi",bit),arg("anti",bit),arg("symmetric",bit),arg("estimate",lng))),
 command("algebra", "difference", ALGdifference, false, "Difference of l and r with candidate lists", args(1,8, batarg("",oid),batargany("l",1),batargany("r",1),batarg("sl",oid),batarg("sr",oid),arg("nil_matches",bit),arg("nil_clears",bit),arg("estimate",lng))),
 command("algebra", "intersect", ALGintersect, false, "Intersection of l and r with candidate lists (i.e. half of semi-join)", args(1,8, batarg("",oid),batargany("l",1),batargany("r",1),batarg("sl",oid),batarg("sr",oid),arg("nil_matches",bit),arg("max_one",bit),arg("estimate",lng))),
 pattern("algebra", "firstn", ALGfirstn, false, "Calculate first N values of B with candidate list S", args(1,8, batarg("",oid),batargany("b",0),batarg("s",oid),batarg("g",oid),arg("n",lng),arg("asc",bit),arg("nilslast",bit),arg("distinct",bit))),
 pattern("algebra", "firstn", ALGfirstn, false, "Calculate first N values of B with candidate list S", args(2,9, batarg("",oid),batarg("",oid),batargany("b",0),batarg("s",oid),batarg("g",oid),arg("n",lng),arg("asc",bit),arg("nilslast",bit),arg("distinct",bit))),
 pattern("algebra", "firstn", ALGfirstn, false, "Calculate first N values of B with candidate list S", args(1,10, batarg("",oid),batargany("b",0),batarg("s",oid),batarg("g",oid),arg("n",lng),arg("o",lng),arg("return_skipped",bit),arg("asc",bit),arg("nilslast",bit),arg("distinct",bit))),
 pattern("algebra", "firstn", ALGfirstn, false, "Calculate first N values of B with candidate list S", args(2,11, batarg("",oid),batarg("",oid),batargany("b",0),batarg("s",oid),batarg("g",oid),arg("n",lng),arg("o",lng),arg("return_skipped",bit),arg("asc",bit),arg("nilslast",bit),arg("distinct",bit))),
 pattern("algebra", "groupedfirstn", ALGgroupedfirstn, false, "Grouped firstn", args(1,5, batarg("",oid),arg("n",lng),batarg("s",oid),batarg("g",oid),varargany("arg",0))),
 pattern("algebra", "groupedfirstn", ALGgroupedfirstn, false, "Grouped firstn", args(1,7, batarg("",oid),arg("n",lng),arg("o",lng),arg("return_skipped",bit),batarg("s",oid),batarg("g",oid),varargany("arg",0))),
 command("algebra", "reuse", ALGreuse, false, "Reuse a temporary BAT if you can. Otherwise, allocate enough storage to accept result of an operation (not involving the heap)", args(1,2, batargany("",1),batargany("b",1))),
 command("algebra", "slice", ALGslice_oid, false, "Return the slice based on head oid x till y (exclusive).", args(1,4, batargany("",1),batargany("b",1),arg("x",oid),arg("y",oid))),
 command("algebra", "slice", ALGslice_int, false, "Return the slice with the BUNs at position x till y.", args(1,4, batargany("",1),batargany("b",1),arg("x",int),arg("y",int))),
 command("algebra", "slice", ALGslice_lng, false, "Return the slice with the BUNs at position x till y.", args(1,4, batargany("",1),batargany("b",1),arg("x",lng),arg("y",lng))),
 command("algebra", "subslice", ALGsubslice_lng, false, "Return the oids of the slice with the BUNs at position x till y.", args(1,4, batarg("",oid),batargany("b",1),arg("x",lng),arg("y",lng))),
 command("aggr", "count", ALGcount_bat, false, "Return the current size (in number of elements) in a BAT.", args(1,2, arg("",lng),batargany("b",0))),
 command("aggr", "count", ALGcount_nil, false, "Return the number of elements currently in a BAT ignores BUNs with nil-tail iff ignore_nils==TRUE.", args(1,3, arg("",lng),batargany("b",0),arg("ignore_nils",bit))),
 command("aggr", "count_no_nil", ALGcount_no_nil, false, "Return the number of elements currently in a BAT ignoring BUNs with nil-tail", args(1,2, arg("",lng),batargany("b",2))),
 command("aggr", "count", ALGcountCND_bat, false, "Return the current size (in number of elements) in a BAT.", args(1,3, arg("",lng),batargany("b",0),batarg("cnd",oid))),
 command("aggr", "count", ALGcountCND_nil, false, "Return the number of elements currently in a BAT ignores BUNs with nil-tail iff ignore_nils==TRUE.", args(1,4, arg("",lng),batargany("b",0),batarg("cnd",oid),arg("ignore_nils",bit))),
 command("aggr", "count_no_nil", ALGcountCND_no_nil, false, "Return the number of elements currently in a BAT ignoring BUNs with nil-tail", args(1,3, arg("",lng),batargany("b",2),batarg("cnd",oid))),
 command("aggr", "cardinality", ALGcard, false, "Return the cardinality of the BAT tail values.", args(1,2, arg("",lng),batargany("b",2))),
 command("aggr", "min", ALGminany, false, "Return the lowest tail value or nil.", args(1,2, argany("",2),batargany("b",2))),
 command("aggr", "min", ALGminany_skipnil, false, "Return the lowest tail value or nil.", args(1,3, argany("",2),batargany("b",2),arg("skipnil",bit))),
 command("aggr", "max", ALGmaxany, false, "Return the highest tail value or nil.", args(1,2, argany("",2),batargany("b",2))),
 command("aggr", "max", ALGmaxany_skipnil, false, "Return the highest tail value or nil.", args(1,3, argany("",2),batargany("b",2),arg("skipnil",bit))),
 command("aggr", "stdev", ALGstdev, false, "Gives the standard deviation of all tail values", args(1,2, arg("",dbl),batargany("b",2))),
 command("aggr", "stdevp", ALGstdevp, false, "Gives the standard deviation of all tail values", args(1,2, arg("",dbl),batargany("b",2))),
 command("aggr", "variance", ALGvariance, false, "Gives the variance of all tail values", args(1,2, arg("",dbl),batargany("b",2))),
 command("aggr", "variancep", ALGvariancep, false, "Gives the variance of all tail values", args(1,2, arg("",dbl),batargany("b",2))),
 command("aggr", "covariance", ALGcovariance, false, "Gives the covariance of all tail values", args(1,3, arg("",dbl),batargany("b1",2),batargany("b2",2))),
 command("aggr", "covariancep", ALGcovariancep, false, "Gives the covariance of all tail values", args(1,3, arg("",dbl),batargany("b1",2),batargany("b2",2))),
 command("aggr", "corr", ALGcorr, false, "Gives the correlation of all tail values", args(1,3, arg("",dbl),batargany("b1",2),batargany("b2",2))),
 // sql
 command("aggr", "exist", ALGexist, false, "", args(1,3, arg("",bit),batargany("b",2),argany("h",1))),
 { .imp=NULL }
};
#include "mal_import.h"
#ifdef _MSC_VER
#undef read
#pragma section(".CRT$XCU",read)
#endif
LIB_STARTUP_FUNC(init_algebra_mal)
{ mal_module("algebra", NULL, algebra_init_funcs); }
