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
#include "gdk_private.h"
#include "gdk_calc_private.h"

/*
 * All join variants produce some sort of join on two input BATs,
 * optionally subject to up to two candidate lists.  Only values in the
 * input BATs that are mentioned in the associated candidate list (if
 * provided) are eligible.  They all return two output BATs in the first
 * two arguments.  The join operations differ in the way in which tuples
 * from the two inputs are matched.  (But also see BATintersect and
 * BATdiff.)
 *
 * The outputs consist of two aligned BATs (i.e. same length and same
 * hseqbase (0@0)) that contain the OIDs of the input BATs that match.
 * The candidate lists, if given, contain the OIDs of the associated
 * input BAT which must be considered for matching.  The input BATs must
 * have the same type.
 *
 * All functions also have a parameter nil_matches which indicates
 * whether NIL must be considered an ordinary value that can match, or
 * whether NIL must be considered to never match.
 *
 * The join functions that are provided here are:
 * BATjoin
 *	normal equi-join, no guarantees about ordering of the output
 * BATleftjoin
 *	normal equi-join, but the left output is sorted
 * BATouterjoin
 *	equi-join, but the left output is sorted, and if there is no
 *	match for a value in the left input, there is still an output
 *	with NIL in the right output
 * BATsemijoin
 *	equi-join, but the left output is sorted, and if there are
 *	multiple matches, only one is returned (i.e., the left output
 *	is also key, making it a candidate list)
 * BATmarkjoin
 *	equi-join, but the left output is sorted, if there is no match
 *	for a value in the left input, there is still an output with NIL
 *	in the right output, and there is a third output column
 *	containing a flag that indicates the "certainty" of the match:
 *	TRUE: there is a match, FALSE: there is no match and there are no
 *	NIL values, NIL: there is no match but there are NIL values
 * BATthetajoin
 *	theta-join: an extra operator must be provided encoded as an
 *	integer (macros JOIN_EQ, JOIN_NE, JOIN_LT, JOIN_LE, JOIN_GT,
 *	JOIN_GE); values match if the left input has the given
 *	relationship with the right input; order of the outputs is not
 *	guaranteed
 * BATbandjoin
 *	band-join: two extra input values (c1, c2) must be provided as
 *	well as Booleans (li, hi) that indicate whether the value
 *	ranges are inclusive or not; values in the left and right
 *	inputs match if right - c1 <[=] left <[=] right + c2; if c1 or
 *	c2 is NIL, there are no matches
 * BATrangejoin
 *	range-join: the right input consists of two aligned BATs,
 *	values match if the left value is between two corresponding
 *	right values; two extra Boolean parameters, li and hi,
 *	indicate whether equal values match
 *
 * In addition to these functions, there are two more functions that
 * are closely related:
 * BATintersect
 *	intersection: return a candidate list with OIDs of tuples in the
 *	left input whose value occurs in the right input (left output of
 *	BATsemijoin)
 * BATdiff
 *	difference: return a candidate list with OIDs of tuples in the
 *	left input whose value does not occur in the right input
 */

/* Perform a bunch of sanity checks on the inputs to a join. */
static gdk_return
joinparamcheck(BATiter *li, BATiter *ri1, BATiter *ri2, BAT *sl, BAT *sr, const char *func)
{
	if (ATOMtype(li->type) != ATOMtype(ri1->type) ||
	    (ri2 && ATOMtype(li->type) != ATOMtype(ri2->type))) {
		GDKerror("%s: inputs not compatible.\n", func);
		return GDK_FAIL;
	}
	if (ri2 &&
	    (ri1->count != ri2->count || ri1->hseq != ri2->hseq)) {
		GDKerror("%s: right inputs not aligned.\n", func);
		return GDK_FAIL;
	}
	if ((sl && !BATiscand(sl)) || (sr && !BATiscand(sr))) {
		GDKerror("%s: argument not a candidate list.\n", func);
		return GDK_FAIL;
	}
	return GDK_SUCCEED;
}

#define INCRSIZELOG	(8 + (SIZEOF_OID / 2))
#define INCRSIZE	(1 << INCRSIZELOG)

/* Create the result bats for a join, returns the absolute maximum
 * number of outputs that could possibly be generated. */
static BUN
joininitresults(BAT **r1p, BAT **r2p, BAT **r3p, BUN lcnt, BUN rcnt,
		bool lkey, bool rkey, bool semi, bool nil_on_miss,
		bool only_misses, bool min_one, uint8_t manti, BUN estimate)
{
	BAT *r1 = NULL, *r2 = NULL, *r3 = NULL;
	BUN maxsize, size;

	/* if nil_on_miss is set, we really need a right output */
	assert(!nil_on_miss || r2p != NULL || r3p != NULL);

	lkey |= lcnt <= 1;
	rkey |= rcnt <= 1;

	*r1p = NULL;
	if (r2p)
		*r2p = NULL;
	if (r3p)
		*r3p = NULL;
	if (lcnt == 0) {
		/* there is nothing to match */
		maxsize = 0;
	} else if (manti) {
		/* worst case: left is all NIL, since NIL matches
		 * everything */
		if (BUN_MAX / lcnt >= rcnt) {
			maxsize = lcnt * rcnt;
		} else {
			/* a BAT cannot grow larger than BUN_MAX */
			maxsize = BUN_MAX;
		}
	} else if (!only_misses && !nil_on_miss && rcnt == 0) {
		/* if right is empty, we have no hits, so if we don't
		 * want misses, the result is empty */
		maxsize = 0;
	} else if (rkey | semi | only_misses) {
		/* each entry left matches at most one on right, in
		 * case nil_on_miss is also set, each entry matches
		 * exactly one (see below) */
		maxsize = lcnt;
	} else if (lkey) {
		/* each entry on right is matched at most once */
		if (nil_on_miss) {
			/* one entry left could match all right, and
			 * all other entries left match nil */
			maxsize = lcnt + rcnt - 1;
		} else {
			maxsize = rcnt;
		}
	} else if (rcnt == 0) {
		/* nil_on_miss must be true due to previous checks, so
		 * all values on left miss */
		maxsize = lcnt;
	} else if (BUN_MAX / lcnt >= rcnt) {
		/* in the worst case we have a full cross product */
		maxsize = lcnt * rcnt;
	} else {
		/* a BAT cannot grow larger than BUN_MAX */
		maxsize = BUN_MAX;
	}
	size = estimate == BUN_NONE ? lcnt < rcnt ? lcnt : rcnt : estimate;
	if (size < INCRSIZE)
		size = INCRSIZE;
	if (size > maxsize)
		size = maxsize;
	if ((rkey | semi | only_misses) & nil_on_miss) {
		/* see comment above: each entry left matches exactly
		 * once */
		size = maxsize;
	}
	if (min_one && size < lcnt)
		size = lcnt;

	if (maxsize == 0) {
		r1 = BATdense(0, 0, 0);
		if (r1 == NULL) {
			return BUN_NONE;
		}
		if (r2p) {
			r2 = BATdense(0, 0, 0);
			if (r2 == NULL) {
				BBPreclaim(r1);
				return BUN_NONE;
			}
			*r2p = r2;
		}
		if (r3p) {
			r3 = COLnew(0, TYPE_bit, 0, TRANSIENT);
			if (r3 == NULL) {
				BBPreclaim(r1);
				BBPreclaim(r2);
				if (r2p)
					*r2p = NULL;
				return BUN_NONE;
			}
			*r3p = r3;
		}
		*r1p = r1;
		return 0;
	}

	r1 = COLnew(0, TYPE_oid, size, TRANSIENT);
	if (r1 == NULL) {
		return BUN_NONE;
	}
	r1->tnil = false;
	r1->tnonil = true;
	r1->tkey = true;
	r1->tsorted = true;
	r1->trevsorted = true;
	r1->tseqbase = 0;
	r1->theap->dirty = true;
	*r1p = r1;
	if (r2p) {
		r2 = COLnew(0, TYPE_oid, size, TRANSIENT);
		if (r2 == NULL) {
			BBPreclaim(r1);
			return BUN_NONE;
		}
		r2->tnil = false;
		r2->tnonil = true;
		r2->tkey = true;
		r2->tsorted = true;
		r2->trevsorted = true;
		r2->tseqbase = 0;
		r2->theap->dirty = true;
		*r2p = r2;
	}
	if (r3p) {
		BAT *r3 = COLnew(0, TYPE_bit, size, TRANSIENT);
		if (r3 == NULL) {
			BBPreclaim(r1);
			BBPreclaim(r2);
			return BUN_NONE;
		}
		r3->tnil = false;
		r3->tnonil = true;
		r3->tkey = false;
		r3->tsorted = false;
		r3->trevsorted = false;
		r3->tseqbase = oid_nil;
		r3->theap->dirty = true;
		*r3p = r3;
	}
	return maxsize;
}

/* set BAT properties after BATIordered or BATIordered_rev set
 * properties in the BAT iterator; returns true so that it can be used
 * in a conjunction */
static bool
BATIprops(BATiter *bi)
{
	MT_lock_set(&bi->b->theaplock);
	if (bi->b->batCount == bi->count &&
	    bi->b->theap == bi->h &&
	    bi->b->tvheap == bi->vh) {
		bi->b->tsorted |= bi->sorted;
		bi->b->trevsorted |= bi->revsorted;
		bi->b->tkey |= bi->key;
		if (bi->nosorted)
			bi->b->tnosorted = bi->nosorted;
		if (bi->norevsorted)
			bi->b->tnorevsorted = bi->norevsorted;
		if (bi->nokey[1]) {
			bi->b->tnokey[0] = bi->nokey[0];
			bi->b->tnokey[1] = bi->nokey[1];
		}
	}
	MT_lock_unset(&bi->b->theaplock);
	return true;
}

#define VALUE(s, x)	(s##vars ?					\
			 (off = VarHeapVal(s##vals, (x), s##i->width)) == 0 ? \
			 nil :						\
			 s##vars + off :				\
			 s##vals ? (const char *) s##vals + ((x) * s##i->width) : \
			 (s##val = BUNtoid(s##i, (x)), (const char *) &s##val))
#define FVALUE(s, x)	((const char *) s##vals + ((x) * s##i->width))

#define APPEND(b, o)		(((oid *) b->theap->base)[b->batCount++] = (o))

static inline gdk_return
maybeextend(BAT *restrict r1, BAT *restrict r2, BAT *restrict r3,
	    BUN cnt, BUN lcur, BUN lcnt, BUN maxsize)
{
	if (BATcount(r1) + cnt > BATcapacity(r1)) {
		/* make some extra space by extrapolating how much more
		 * we need (fraction of l we've seen so far is used to
		 * estimate a new size but with a shallow slope so that
		 * a skewed join doesn't overwhelm, whilst making sure
		 * there is somewhat significant progress) */
		BUN newcap = (BUN) (lcnt / (lcnt / 4.0 + lcur * .75) * (BATcount(r1) + cnt));
		newcap = (newcap + INCRSIZE - 1) & ~(((BUN) 1 << INCRSIZELOG) - 1);
		if (newcap < cnt + BATcount(r1))
			newcap = cnt + BATcount(r1) + INCRSIZE;
		/* if close to maxsize, then just use maxsize */
		if (newcap + INCRSIZE > maxsize)
			newcap = maxsize;
		/* make sure heap.free is set properly before
		 * extending */
		BATsetcount(r1, BATcount(r1));
		if (BATextend(r1, newcap) != GDK_SUCCEED)
			return GDK_FAIL;
		if (r2) {
			BATsetcount(r2, BATcount(r2));
			if (BATextend(r2, newcap) != GDK_SUCCEED)
				return GDK_FAIL;
			assert(BATcapacity(r1) == BATcapacity(r2));
		}
		if (r3) {
			BATsetcount(r3, BATcount(r3));
			if (BATextend(r3, newcap) != GDK_SUCCEED)
				return GDK_FAIL;
			assert(BATcapacity(r1) == BATcapacity(r3));
		}
	}
	return GDK_SUCCEED;
}

/* Return BATs through r1p, r2p, and r3p for the case that there is no
 * match between l and r, taking all flags into consideration.
 *
 * This means, if nil_on_miss is set or only_misses is set, *r1p is a
 * copy of the left candidate list or a dense list of all "head"
 * values of l, and *r2p (if r2p is not NULL) is all nil.  If neither
 * of those flags is set, the result is two empty BATs. */
static gdk_return
nomatch(BAT **r1p, BAT **r2p, BAT **r3p, BATiter *li, BATiter *ri,
	struct canditer *restrict lci, bit defmark,
	bool nil_on_miss, bool only_misses, uint8_t manti,
	const char *func, lng t0)
{
	BAT *r1, *r2 = NULL, *r3 = NULL;

	MT_thread_setalgorithm(__func__, func);
	if (lci->ncand == 0 || (!nil_on_miss && !only_misses && manti <= 1)) {
		/* return empty BATs */
		if ((r1 = BATdense(0, 0, 0)) == NULL)
			return GDK_FAIL;
		if (r2p) {
			if ((r2 = BATdense(0, 0, 0)) == NULL) {
				BBPreclaim(r1);
				return GDK_FAIL;
			}
			*r2p = r2;
		}
		if (r3p) {
			if ((r3 = COLnew(0, TYPE_bit, 0, TRANSIENT)) == NULL) {
				BBPreclaim(r1);
				BBPreclaim(r2);
				return GDK_FAIL;
			}
			*r3p = r3;
		}
	} else {
		r1 = canditer_slice(lci, 0, lci->ncand);
		if (r2p) {
			if ((r2 = BATconstant(0, TYPE_void, &oid_nil, lci->ncand, TRANSIENT)) == NULL) {
				BBPreclaim(r1);
				return GDK_FAIL;
			}
			*r2p = r2;
		}
		if (r3p) {
			if ((r3 = BATconstant(0, TYPE_bit, &defmark, lci->ncand, TRANSIENT)) == NULL) {
				BBPreclaim(r1);
				BBPreclaim(r2);
				return GDK_FAIL;
			}
			*r3p = r3;
		}
	}
	*r1p = r1;
	TRC_DEBUG(ALGO, "l=" ALGOBATFMT ",r=" ALGOBATFMT ",sl=" ALGOOPTBATFMT
		  ",nil_on_miss=%s,only_misses=%s"
		  " - > " ALGOBATFMT "," ALGOOPTBATFMT "," ALGOOPTBATFMT
		  " (%s -- " LLFMT "usec)\n",
		  ALGOBATIPAR(li), ALGOBATIPAR(ri), ALGOOPTBATPAR(lci->s),
		  nil_on_miss ? "true" : "false",
		  only_misses ? "true" : "false",
		  ALGOBATPAR(r1), ALGOOPTBATPAR(r2), ALGOOPTBATPAR(r3),
		  func, GDKusec() - t0);
	return GDK_SUCCEED;
}

/* Implementation of join where there is a single value (possibly
 * repeated multiple times) on the left.  This means we can use a point
 * select to find matches in the right column.
 *
 * Note, this function can only be called with manti != 0 if the value
 * to be selected is NIL. */
static gdk_return
selectjoin(BAT **r1p, BAT **r2p, BAT **r3p, BATiter *li, BATiter *ri,
	   struct canditer *lci, struct canditer *rci,
	   bool nil_matches, bool nil_on_miss, bool semi, bool max_one, bool min_one, uint8_t manti,
	   lng t0, bool swapped, const char *reason)
{
	const void *v;
	BAT *bn = NULL;
	BAT *r1 = NULL;
	BAT *r2 = NULL;
	BUN bncount;

	assert(lci->ncand > 0);
	assert(lci->ncand == 1 || (li->sorted && li->revsorted));

	size_t counter = 0;
	QryCtx *qry_ctx = MT_thread_get_qry_ctx();

	MT_thread_setalgorithm(__func__, NULL);
	oid o = canditer_next(lci);
	v = BUNtail(li, o - li->hseq);

	if (!nil_matches &&
	    ATOMeq(li->type, v, ATOMnilptr(li->type))) {
		/* NIL doesn't match anything, but manti changes everything */
		if (manti == 0) {
			gdk_return rc = nomatch(r1p, r2p, r3p, li, ri, lci, bit_nil,
						nil_on_miss, false, manti,
						reason, t0);
			return rc;
		}
		bn = canditer_slice(rci, 0, rci->ncand);
	} else {
		assert(manti == 0);
		bn = BATselect(ri->b, rci->s, v, NULL, true, true, false, false);
	}
	if (bn == NULL) {
		return GDK_FAIL;
	}
	bncount = BATcount(bn);
	if (bncount == 0) {
		BBPreclaim(bn);
		if (min_one) {
			GDKerror("not enough matches");
			return GDK_FAIL;
		}
		if (!nil_on_miss) {
			assert(r3p == NULL);
			return nomatch(r1p, r2p, r3p, li, ri, lci, 0,
				       nil_on_miss, false, manti, reason, t0);
		}
		/* special case: return nil on RHS */
		bncount = 1;
		bn = NULL;
	}
	if (bncount > 1) {
		if (semi)
			bncount = 1;
		if (max_one) {
			GDKerror("more than one match");
			goto bailout;
		}
	}
	r1 = COLnew(0, TYPE_oid, lci->ncand * bncount, TRANSIENT);
	if (r1 == NULL)
		goto bailout;
	r1->tsorted = true;
	r1->trevsorted = lci->ncand == 1;
	r1->tseqbase = bncount == 1 && lci->tpe == cand_dense ? o : oid_nil;
	r1->tkey = bncount == 1;
	r1->tnil = false;
	r1->tnonil = true;
	if (bn == NULL) {
		/* left outer join, no match, we're returning nil in r2 */
		oid *o1p = (oid *) Tloc(r1, 0);
		BUN p, q = bncount;

		if (r2p) {
			r2 = BATconstant(0, TYPE_void, &oid_nil, lci->ncand * bncount, TRANSIENT);
			if (r2 == NULL)
				goto bailout;
			*r2p = r2;
		}
		do {
			GDK_CHECK_TIMEOUT(qry_ctx, counter,
					  GOTO_LABEL_TIMEOUT_HANDLER(bailout, qry_ctx));
			for (p = 0; p < q; p++) {
				*o1p++ = o;
			}
			o = canditer_next(lci);
		} while (!is_oid_nil(o));
	} else {
		oid *o1p = (oid *) Tloc(r1, 0);
		oid *o2p;
		BUN p, q = bncount;

		if (r2p) {
			r2 = COLnew(0, TYPE_oid, lci->ncand * bncount, TRANSIENT);
			if (r2 == NULL)
				goto bailout;
			r2->tsorted = lci->ncand == 1 || bncount == 1;
			r2->trevsorted = bncount == 1;
			r2->tseqbase = lci->ncand == 1 && BATtdense(bn) ? bn->tseqbase : oid_nil;
			r2->tkey = lci->ncand == 1;
			r2->tnil = false;
			r2->tnonil = true;
			*r2p = r2;
			o2p = (oid *) Tloc(r2, 0);
		} else {
			o2p = NULL;
		}

		if (BATtdense(bn)) {
			oid bno = bn->tseqbase;

			do {
				GDK_CHECK_TIMEOUT(qry_ctx, counter,
						  GOTO_LABEL_TIMEOUT_HANDLER(bailout, qry_ctx));
				for (p = 0; p < q; p++) {
					*o1p++ = o;
				}
				if (o2p) {
					for (p = 0; p < q; p++) {
						*o2p++ = bno + p;
					}
				}
				o = canditer_next(lci);
			} while (!is_oid_nil(o));
		} else {
			const oid *bnp = (const oid *) Tloc(bn, 0);

			do {
				GDK_CHECK_TIMEOUT(qry_ctx, counter,
						  GOTO_LABEL_TIMEOUT_HANDLER(bailout, qry_ctx));
				for (p = 0; p < q; p++) {
					*o1p++ = o;
				}
				if (o2p) {
					for (p = 0; p < q; p++) {
						*o2p++ = bnp[p];
					}
				}
				o = canditer_next(lci);
			} while (!is_oid_nil(o));
		}
		if (r2)
			BATsetcount(r2, lci->ncand * bncount);
	}
	BATsetcount(r1, lci->ncand * bncount);
	*r1p = r1;
	BAT *r3 = NULL;
	if (r3p) {
		bit mark;
		if (manti) {
			mark = bit_nil;
		} else if (bn) {
			/* there is a match */
			mark = 1;
		} else if (ri->nonil) {
			/* no match, no NIL in r */
			mark = 0;
		} else {
			/* no match, search for NIL in r */
			BAT *n = BATselect(ri->b, rci->s, ATOMnilptr(ri->type),
					   NULL, true, true, false, false);
			if (n == NULL)
				goto bailout;
			mark = BATcount(n) == 0 ? 0 : bit_nil;
			BBPreclaim(n);
		}
		r3 = BATconstant(0, TYPE_bit, &mark, lci->ncand, TRANSIENT);
		if (r3 == NULL)
			goto bailout;
		*r3p = r3;
	}
	BBPreclaim(bn);
	TRC_DEBUG(ALGO, "l=" ALGOBATFMT ","
		  "r=" ALGOBATFMT ",sl=" ALGOOPTBATFMT ","
		  "sr=" ALGOOPTBATFMT ",nil_matches=%s;%s %s "
		  "-> " ALGOBATFMT "," ALGOOPTBATFMT "," ALGOOPTBATFMT
		  " (" LLFMT "usec)\n",
		  ALGOBATIPAR(li), ALGOBATIPAR(ri),
		  ALGOOPTBATPAR(lci->s), ALGOOPTBATPAR(rci->s),
		  nil_matches ? "true" : "false",
		  swapped ? " swapped" : "", reason,
		  ALGOBATPAR(r1), ALGOOPTBATPAR(r2), ALGOOPTBATPAR(r3),
		  GDKusec() - t0);

	return GDK_SUCCEED;

  bailout:
	BBPreclaim(bn);
	BBPreclaim(r1);
	BBPreclaim(r2);
	if (r2p)
		*r2p = NULL;
	return GDK_FAIL;
}

#if SIZEOF_OID == SIZEOF_INT
#define binsearch_oid(indir, vals, lo, hi, v, ordering, last) binsearch_int(indir, (const int *) vals, lo, hi, (int) (v), ordering, last)
#endif
#if SIZEOF_OID == SIZEOF_LNG
#define binsearch_oid(indir, vals, lo, hi, v, ordering, last) binsearch_lng(indir, (const lng *) vals, lo, hi, (lng) (v), ordering, last)
#endif

/* Implementation of join where the right-hand side is dense, and if
 * there is a right candidate list, it too is dense.  This means there
 * are no NIL values in r.  In case nil_on_miss is not set, we use a
 * range select (BATselect) to find the matching values in the left
 * column and then calculate the corresponding matches from the right.
 * If nil_on_miss is set, we need to do some more work. The latter is
 * also the only case in which r3p can be set. */
static gdk_return
mergejoin_void(BAT **r1p, BAT **r2p, BAT **r3p, BATiter *li, BATiter *ri,
	       struct canditer *restrict lci, struct canditer *restrict rci,
	       bool nil_on_miss, bool only_misses, uint8_t manti,
	       lng t0, bool swapped, const char *reason)
{
	oid lo, hi;
	BUN i;
	oid o, *o1p = NULL, *o2p = NULL;
	bit *m3p = NULL;
	BAT *r1 = NULL, *r2 = NULL, *r3 = NULL;
	bool ltsorted = false, ltrevsorted = false, ltkey = false;

	/* r is dense, and if there is a candidate list, it too is
	 * dense.  This means we don't have to do any searches, we
	 * only need to compare ranges to know whether a value from l
	 * has a match in r */
	assert(ATOMtype(li->type) == ATOMtype(ri->type));
	assert(ri->sorted || ri->revsorted);
	assert(li->count > 0);
	assert(rci->tpe == cand_dense);
	assert(ri->count > 0);

	QryCtx *qry_ctx = MT_thread_get_qry_ctx();

	MT_thread_setalgorithm(__func__, NULL);
	/* figure out range [lo..hi) of values in r that we need to match */
	lo = ri->tseq;
	hi = lo + ri->count;
	/* restrict [lo..hi) range further using candidate list */
	if (rci->seq > ri->hseq)
		lo += rci->seq - ri->hseq;
	if (rci->seq + rci->ncand < ri->hseq + ri->count)
		hi -= ri->hseq + ri->count - rci->seq - rci->ncand;

	/* at this point, the matchable values in r are [lo..hi) */
	if (!nil_on_miss && manti == 0) {
		assert(r3p == NULL);
		r1 = BATselect(li->b, lci->s, &lo, &hi, true, false, only_misses, false);
		if (r1 == NULL)
			return GDK_FAIL;
		if (only_misses && !li->nonil) {
			/* also look for NILs */
			r2 = BATselect(li->b, lci->s, &oid_nil, NULL, true, false, false, false);
			if (r2 == NULL) {
				BBPreclaim(r1);
				return GDK_FAIL;
			}
			if (BATcount(r2) > 0) {
				BAT *mg = BATmergecand(r1, r2);
				BBPunfix(r1->batCacheid);
				BBPunfix(r2->batCacheid);
				r1 = mg;
				if (r1 == NULL)
					return GDK_FAIL;
			} else {
				BBPunfix(r2->batCacheid);
			}
			r2 = NULL;
		}
		*r1p = r1;
		if (r2p == NULL)
			goto doreturn2;
		if (BATcount(r1) == 0) {
			r2 = BATdense(0, 0, 0);
			if (r2 == NULL) {
				BBPreclaim(r1);
				return GDK_FAIL;
			}
		} else if (BATtdense(r1) && BATtdensebi(li)) {
			r2 = BATdense(0, li->tseq + r1->tseqbase - li->hseq + ri->hseq - ri->tseq, BATcount(r1));
			if (r2 == NULL) {
				BBPreclaim(r1);
				return GDK_FAIL;
			}
		} else {
			r2 = COLnew(0, TYPE_oid, BATcount(r1), TRANSIENT);
			if (r2 == NULL) {
				BBPreclaim(r1);
				return GDK_FAIL;
			}
			const oid *lp = (const oid *) li->base;
			const oid *o1p = (const oid *) Tloc(r1, 0);
			oid *o2p = (oid *) Tloc(r2, 0);
			hi = BATcount(r1);
			if (complex_cand(li->b)) {
				/* this is actually generic code */
				for (o = 0; o < hi; o++)
					o2p[o] = BUNtoid(li, fetchtoid(r1, o) - li->hseq) - ri->tseq + ri->hseq;
			} else if (BATtdense(r1)) {
				lo = r1->tseqbase - li->hseq;
				if (ri->tseq == ri->hseq) {
					memcpy(o2p, lp + lo, hi * SIZEOF_OID);
				} else {
					hi += lo;
					for (o = 0; lo < hi; o++, lo++) {
						o2p[o] = lp[lo] - ri->tseq + ri->hseq;
					}
				}
			} else if (BATtdensebi(li)) {
				for (o = 0; o < hi; o++) {
					o2p[o] = o1p[o] - li->hseq + li->tseq - ri->tseq + ri->hseq;
				}
			} else {
				for (o = 0; o < hi; o++) {
					o2p[o] = lp[o1p[o] - li->hseq] - ri->tseq + ri->hseq;
				}
			}
			r2->tkey = li->key;
			r2->tsorted = li->sorted;
			r2->trevsorted = li->revsorted;
			r2->tnil = false;
			r2->tnonil = true;
			BATsetcount(r2, BATcount(r1));
		}
		*r2p = r2;
		goto doreturn2;
	}
	/* nil_on_miss is set or manti == 2, this means we must have a
	 * second and/or third output */
	assert(r2p || r3p);
	if (BATtdensebi(li)) {
		/* if l is dense, we can further restrict the [lo..hi)
		 * range to values in l that match with values in r;
		 * note also that there are no nil values at all */
		o = lo;
		i = lci->seq - li->hseq;
		if (li->tseq + i > lo)
			lo = li->tseq + i;
		i = canditer_last(lci) + 1 - li->hseq;
		if (li->tseq + i < hi)
			hi = li->tseq + i;
		if (lci->tpe == cand_dense) {
			/* l is dense, and so is the left candidate
			 * list (if it exists); this means we don't
			 * have to actually look at any values in l:
			 * we can just do some arithmetic; it also
			 * means that r1 will be dense, and if
			 * nil_on_miss is not set, or if all values in
			 * l match, r2 will too */
			if (hi <= lo) {
				return nomatch(r1p, r2p, r3p, li, ri, lci, 0,
					       nil_on_miss, only_misses, manti,
					       __func__, t0);
			}

			/* at this point, the matched values in l and
			 * r (taking candidate lists into account) are
			 * [lo..hi) which we can translate back to the
			 * respective OID values that we can store in
			 * r1 and r2; note that r1 will be dense since
			 * all values in l will match something (even
			 * if nil since nil_on_miss or manti is set) */
			*r1p = r1 = BATdense(0, lci->seq, lci->ncand);
			if (r1 == NULL)
				return GDK_FAIL;
			if (r2p) {
				if (hi - lo < lci->ncand) {
					/* we need to fill in nils in r2 for
					 * missing values */
					*r2p = r2 = COLnew(0, TYPE_oid, lci->ncand, TRANSIENT);
					if (r2 == NULL) {
						BBPreclaim(*r1p);
						return GDK_FAIL;
					}
					o2p = (oid *) Tloc(r2, 0);
					i = li->tseq + lci->seq - li->hseq;
					lo -= i;
					hi -= i;
					i += ri->hseq - ri->tseq;
					for (o = 0; o < lo; o++)
						*o2p++ = oid_nil;
					for (o = lo; o < hi; o++)
						*o2p++ = o + i;
					for (o = hi; o < lci->ncand; o++)
						*o2p++ = oid_nil;
					r2->tnonil = false;
					r2->tnil = true;
					/* sorted of no nils at end */
					r2->tsorted = hi == lci->ncand;
					/* reverse sorted if single non-nil at start */
					r2->trevsorted = lo == 0 && hi == 1;
					r2->tseqbase = oid_nil;
					/* (hi - lo) different OIDs in r2,
					 * plus one for nil */
					r2->tkey = hi - lo + 1 == lci->ncand;
					BATsetcount(r2, lci->ncand);
				} else {
					/* no missing values */
					*r2p = r2 = BATdense(0, ri->hseq + lo - ri->tseq, lci->ncand);
					if (r2 == NULL) {
						BBPreclaim(*r1p);
						return GDK_FAIL;
					}
				}
			}
			if (r3p) {
				if (hi - lo < lci->ncand) {
					*r3p = r3 = COLnew(0, TYPE_bit, lci->ncand, TRANSIENT);
					if (r3 == NULL) {
						BBPreclaim(*r1p);
						BBPreclaim(r2);
						return GDK_FAIL;
					}
					m3p = (bit *) Tloc(r3, 0);
					for (o = 0; o < lo; o++)
						*m3p++ = 0;
					for (o = lo; o < hi; o++)
						*m3p++ = 1;
					for (o = hi; o < lci->ncand; o++)
						*m3p++ = 0;
					r3->tnonil = true;
					r3->tnil = false;
					r3->tsorted = hi == lci->ncand;
					r3->trevsorted = lo == 0;
					r3->tkey = false;
					BATsetcount(r3, lci->ncand);
				}
			}
			goto doreturn;
		}
		/* l is dense, but the candidate list exists and is
		 * not dense; we can, by manipulating the range
		 * [lo..hi), just look at the candidate list values */

		/* translate lo and hi to l's OID values that now need
		 * to match */
		lo = lo - li->tseq + li->hseq;
		hi = hi - li->tseq + li->hseq;

		*r1p = r1 = COLnew(0, TYPE_oid, lci->ncand, TRANSIENT);
		if (r2p)
			*r2p = r2 = COLnew(0, TYPE_oid, lci->ncand, TRANSIENT);
		if (r3p)
			*r3p = r3 = COLnew(0, TYPE_bit, lci->ncand, TRANSIENT);
		if (r1 == NULL || (r2p != NULL && r2 == NULL) || (r3p != NULL && r3 == NULL)) {
			BBPreclaim(r1);
			BBPreclaim(r2);
			BBPreclaim(r3);
			return GDK_FAIL;
		}
		o1p = (oid *) Tloc(r1, 0);
		if (r2) {
			o2p = (oid *) Tloc(r2, 0);
			r2->tnil = false;
			r2->tnonil = true;
			r2->tkey = true;
			r2->tsorted = true;
		}
		if (r3) {
			m3p = (bit *) Tloc(r3, 0);
			r3->tnil = false;
			r3->tnonil = true;
			r3->tkey = false;
			r3->tsorted = false;
		}
		o = canditer_next(lci);
		for (i = 0; i < lci->ncand && o < lo; i++) {
			*o1p++ = o;
			if (r2)
				*o2p++ = oid_nil;
			if (r3)
				*m3p++ = 0;
			o = canditer_next(lci);
		}
		if (i > 0 && r2) {
			r2->tnil = true;
			r2->tnonil = false;
			r2->tkey = i == 1;
		}
		for (; i < lci->ncand && o < hi; i++) {
			*o1p++ = o;
			if (r2)
				*o2p++ = o - li->hseq + li->tseq - ri->tseq + ri->hseq;
			if (r3)
				*m3p++ = 1;
			o = canditer_next(lci);
		}
		if (i < lci->ncand) {
			if (r2) {
				r2->tkey = !r2->tnil && lci->ncand - i == 1;
				r2->tnil = true;
				r2->tnonil = false;
				r2->tsorted = false;
			}
			for (; i < lci->ncand; i++) {
				*o1p++ = o;
				if (r2)
					*o2p++ = oid_nil;
				if (r1)
					*m3p++ = 0;
				o = canditer_next(lci);
			}
		}
		BATsetcount(r1, lci->ncand);
		r1->tseqbase = BATcount(r1) == 1 ? *(oid*)Tloc(r1, 0) : oid_nil;
		r1->tsorted = true;
		r1->trevsorted = BATcount(r1) <= 1;
		r1->tnil = false;
		r1->tnonil = true;
		r1->tkey = true;
		if (r2) {
			BATsetcount(r2, BATcount(r1));
			r2->tseqbase = r2->tnil || BATcount(r2) > 1 ? oid_nil : BATcount(r2) == 1 ? *(oid*)Tloc(r2, 0) : 0;
			r2->trevsorted = BATcount(r2) <= 1;
		}
		if (r3) {
			BATsetcount(r3, BATcount(r1));
		}
		goto doreturn;
	}
	/* l is not dense, so we need to look at the values and check
	 * whether they are in the range [lo..hi) */

	/* do indirection through the candidate list to look at the
	 * value */

	*r1p = r1 = COLnew(0, TYPE_oid, lci->ncand, TRANSIENT);
	if (r2p)
		*r2p = r2 = COLnew(0, TYPE_oid, lci->ncand, TRANSIENT);
	if (r3p)
		*r3p = r3 = COLnew(0, TYPE_bit, lci->ncand, TRANSIENT);
	if (r1 == NULL || (r2p != NULL && r2 == NULL) || (r3p != NULL && r3 == NULL)) {
		BBPreclaim(r1);
		BBPreclaim(r2);
		BBPreclaim(r3);
		return GDK_FAIL;
	}
	o1p = (oid *) Tloc(r1, 0);
	if (r2) {
		o2p = (oid *) Tloc(r2, 0);
		r2->tnil = false;
		r2->tnonil = true;
	}
	if (r3) {
		m3p = (bit *) Tloc(r3, 0);
		r3->tnil = false;
		r3->tnonil = true;
	}
	BUN maxsize = lci->ncand * rci->ncand;
	if (complex_cand(li->b)) {
		ltsorted = li->sorted;
		ltrevsorted = li->revsorted;
		ltkey = li->key;
		TIMEOUT_LOOP(lci->ncand, qry_ctx) {
			oid c = canditer_next(lci);

			o = BUNtoid(li, c - li->hseq);
			if (manti) {
				if (is_oid_nil(o)) {
					r1->batCount = r2->batCount = r3->batCount = o1p - (oid *) Tloc(r1, 0);
					if (maybeextend(r1, r2, r3, lci->ncand - lci->next + 1 + rci->ncand, c - li->hseq, li->count, maxsize) != GDK_SUCCEED) {
						goto bailout;
					}
					o1p = (oid *) Tloc(r1, r1->batCount);
					o2p = (oid *) Tloc(r2, r2->batCount);
					m3p = (bit *) Tloc(r3, r3->batCount);
					canditer_reset(rci);
					for (oid r = lo; r < hi; r++) {
						*o1p++ = c;
						*o2p++ = r;
						*m3p++ = bit_nil;
					}
					continue;
				}
				maxsize -= rci->ncand - 1;
				if (manti == 1 && !(o >= lo && o < hi)) {
					maxsize--;
					continue;
				}
			}
			*o1p++ = c;
			if (r2) {
				if (o >= lo && o < hi) {
					*o2p++ = o - ri->tseq + ri->hseq;
				} else {
					*o2p++ = oid_nil;
					r2->tnil = true;
					r2->tnonil = false;
				}
			}
			if (r3) {
				if (is_oid_nil(o)) {
					*m3p++ = bit_nil;
					r3->tnil = true;
					r3->tnonil = false;
				} else {
					*m3p++ = (o >= lo && o < hi);
				}
			}
		}
		TIMEOUT_CHECK(qry_ctx,
			      GOTO_LABEL_TIMEOUT_HANDLER(bailout, qry_ctx));
	} else {
		const oid *lvals = (const oid *) li->base;
		ltsorted = li->sorted;
		ltrevsorted = li->revsorted;
		ltkey = li->key;
		TIMEOUT_LOOP(lci->ncand, qry_ctx) {
			oid c = canditer_next(lci);

			o = lvals[c - li->hseq];
			if (manti) {
				if (is_oid_nil(o)) {
					r1->batCount = r2->batCount = r3->batCount = o1p - (oid *) Tloc(r1, 0);
					if (maybeextend(r1, r2, r3, lci->ncand - lci->next + 1 + rci->ncand, c - li->hseq, li->count, maxsize) != GDK_SUCCEED) {
						goto bailout;
					}
					o1p = (oid *) Tloc(r1, r1->batCount);
					o2p = (oid *) Tloc(r2, r2->batCount);
					m3p = (bit *) Tloc(r3, r3->batCount);
					canditer_reset(rci);
					for (oid r = lo; r < hi; r++) {
						*o1p++ = c;
						*o2p++ = r;
						*m3p++ = bit_nil;
					}
					continue;
				}
				maxsize -= rci->ncand - 1;
				if (manti == 1 && !(o >= lo && o < hi)) {
					maxsize--;
					continue;
				}
			}
			*o1p++ = c;
			if (r2) {
				if (o >= lo && o < hi) {
					*o2p++ = o - ri->tseq + ri->hseq;
				} else {
					*o2p++ = oid_nil;
					r2->tnil = true;
					r2->tnonil = false;
				}
			}
			if (r3) {
				if (is_oid_nil(o)) {
					*m3p++ = bit_nil;
					r3->tnil = true;
					r3->tnonil = false;
				} else {
					*m3p++ = (o >= lo && o < hi);
				}
			}
		}
		TIMEOUT_CHECK(qry_ctx,
			      GOTO_LABEL_TIMEOUT_HANDLER(bailout, qry_ctx));
	}
	r1->tsorted = true;
	r1->trevsorted = BATcount(r1) <= 1;
	r1->tkey = true;
	r1->tseqbase = oid_nil;
	r1->tnil = false;
	r1->tnonil = true;
	BATsetcount(r1, lci->ncand);
	if (r2) {
		BATsetcount(r2, lci->ncand);
		r2->tsorted = ltsorted || BATcount(r2) <= 1;
		r2->trevsorted = ltrevsorted || BATcount(r2) <= 1;
		r2->tkey = ltkey || BATcount(r2) <= 1;
		r2->tseqbase = oid_nil;
	}
	if (r3) {
		BATsetcount(r3, lci->ncand);
	}

  doreturn:
	if (r1->tkey)
		virtualize(r1);
	if (r2 && r2->tkey && r2->tsorted)
		virtualize(r2);
  doreturn2:
	TRC_DEBUG(ALGO, "l=" ALGOBATFMT ","
		  "r=" ALGOBATFMT ",sl=" ALGOOPTBATFMT ","
		  "sr=" ALGOOPTBATFMT ","
		  "nil_on_miss=%s,only_misses=%s;%s %s "
		  "-> " ALGOBATFMT "," ALGOOPTBATFMT "," ALGOOPTBATFMT
		  " (" LLFMT "usec)\n",
		  ALGOBATIPAR(li), ALGOBATIPAR(ri),
		  ALGOOPTBATPAR(lci->s), ALGOOPTBATPAR(rci->s),
		  nil_on_miss ? "true" : "false",
		  only_misses ? "true" : "false",
		  swapped ? " swapped" : "", reason,
		  ALGOBATPAR(r1), ALGOOPTBATPAR(r2), ALGOOPTBATPAR(r3),
		  GDKusec() - t0);

	return GDK_SUCCEED;

  bailout:
	BBPreclaim(r1);
	BBPreclaim(r2);
	return GDK_FAIL;
}

/* Implementation of mergejoin (see below) for the special case that
 * the values are of type int, and some more conditions are met. */
static gdk_return
mergejoin_int(BAT **r1p, BAT **r2p, BATiter *li, BATiter *ri,
	      bool nil_matches, BUN estimate, lng t0, bool swapped,
	      const char *reason)
{
	BAT *r1, *r2;
	BUN lstart, lend, lcnt;
	BUN rstart, rend;
	BUN lscan, rscan;	/* opportunistic scan window */
	BUN maxsize;
	const int *lvals, *rvals;
	int v;
	BUN nl, nr;
	oid lv;
	BUN i;

	assert(ATOMtype(li->type) == ATOMtype(ri->type));
	assert(ri->sorted || ri->revsorted);

	MT_thread_setalgorithm(__func__, NULL);
	lstart = rstart = 0;
	lend = li->count;
	lcnt = lend - lstart;
	rend = ri->count;
	lvals = (const int *) li->base;
	rvals = (const int *) ri->base;
	size_t counter = 0;
	QryCtx *qry_ctx = MT_thread_get_qry_ctx();

	/* basic properties will be adjusted if necessary later on,
	 * they were initially set by joininitresults() */

	if (lend == 0 || rend == 0) {
		/* there are no matches */
		return nomatch(r1p, r2p, NULL, li, ri,
			       &(struct canditer) {.tpe = cand_dense, .ncand = lcnt,},
			       0, false, false, 0, __func__, t0);
	}

	if ((maxsize = joininitresults(r1p, r2p, NULL, li->count, ri->count,
				       li->key, ri->key, false, false,
				       false, false, 0, estimate)) == BUN_NONE) {
		return GDK_FAIL;
	}
	r1 = *r1p;
	r2 = r2p ? *r2p : NULL;

	/* determine opportunistic scan window for l and r */
	for (nl = lend - lstart, lscan = 4; nl > 0; lscan++)
		nl >>= 1;
	for (nr = rend - rstart, rscan = 4; nr > 0; rscan++)
		nr >>= 1;

	if (!nil_matches) {
		/* skip over nils at the start of the columns */
		if (lscan < lend - lstart && is_int_nil(lvals[lstart + lscan])) {
			lstart = binsearch_int(NULL, lvals, lstart + lscan,
					       lend - 1, int_nil, 1, 1);
		} else {
			while (is_int_nil(lvals[lstart]))
				lstart++;
		}
		if (rscan < rend - rstart && is_int_nil(rvals[rstart + rscan])) {
			rstart = binsearch_int(NULL, rvals, rstart + rscan,
					       rend - 1, int_nil, 1, 1);
		} else {
			while (is_int_nil(rvals[rstart]))
				rstart++;
		}
	}
	/* from here on we don't have to worry about nil values */

	while (lstart < lend && rstart < rend) {
		GDK_CHECK_TIMEOUT(qry_ctx, counter,
				GOTO_LABEL_TIMEOUT_HANDLER(bailout, qry_ctx));

		v = rvals[rstart];

		if (lscan < lend - lstart && lvals[lstart + lscan] < v) {
			lstart = binsearch_int(NULL, lvals, lstart + lscan,
					       lend - 1, v, 1, 0);
		} else {
			/* scan l for v */
			while (lstart < lend && lvals[lstart] < v)
				lstart++;
		}
		if (lstart >= lend) {
			/* nothing found */
			break;
		}

		/* Here we determine the next value in l that we are
		 * going to try to match in r.  We will also count the
		 * number of occurrences in l of that value.
		 * Afterwards, v points to the value and nl is the
		 * number of times it occurs.  Also, lstart will
		 * point to the next value to be considered (ready for
		 * the next iteration).
		 * If there are many equal values in l (more than
		 * lscan), we will use binary search to find the end
		 * of the sequence.  Obviously, we can do this only if
		 * l is actually sorted (lscan > 0). */
		nl = 1;		/* we'll match (at least) one in l */
		nr = 0;		/* maybe we won't match anything in r */
		v = lvals[lstart];
		if (li->key) {
			/* if l is key, there is a single value */
			lstart++;
		} else if (lscan < lend - lstart &&
			   v == lvals[lstart + lscan]) {
			/* lots of equal values: use binary search to
			 * find end */
			nl = binsearch_int(NULL, lvals, lstart + lscan,
					   lend - 1, v, 1, 1);
			nl -= lstart;
			lstart += nl;
		} else {
			/* just scan */
			while (++lstart < lend && v == lvals[lstart])
				nl++;
		}
		/* lstart points one beyond the value we're
		 * going to match: ready for the next iteration. */

		/* First we find the first value in r that is at
		 * least as large as v, then we find the first
		 * value in r that is larger than v.  The difference
		 * is the number of values equal to v and is stored in
		 * nr.
		 * We will use binary search on r to find both ends of
		 * the sequence of values that are equal to v in case
		 * the position is "too far" (more than rscan
		 * away). */

		/* first find the location of the first value in r
		 * that is >= v, then find the location of the first
		 * value in r that is > v; the difference is the
		 * number of values equal to v */

		/* look ahead a little (rscan) in r to see whether
		 * we're better off doing a binary search */
		if (rscan < rend - rstart && rvals[rstart + rscan] < v) {
			/* value too far away in r: use binary
			 * search */
			rstart = binsearch_int(NULL, rvals, rstart + rscan,
					       rend - 1, v, 1, 0);
		} else {
			/* scan r for v */
			while (rstart < rend && rvals[rstart] < v)
				rstart++;
		}
		if (rstart == rend) {
			/* nothing found */
			break;
		}

		/* now find the end of the sequence of equal values v */

		/* if r is key, there is zero or one match, otherwise
		 * look ahead a little (rscan) in r to see whether
		 * we're better off doing a binary search */
		if (ri->key) {
			if (rstart < rend && v == rvals[rstart]) {
				nr = 1;
				rstart++;
			}
		} else if (rscan < rend - rstart &&
			   v == rvals[rstart + rscan]) {
			/* range too large: use binary search */
			nr = binsearch_int(NULL, rvals, rstart + rscan,
					   rend - 1, v, 1, 1);
			nr -= rstart;
			rstart += nr;
		} else {
			/* scan r for end of range */
			while (rstart < rend && v == rvals[rstart]) {
				nr++;
				rstart++;
			}
		}
		/* rstart points to first value > v or end of
		 * r, and nr is the number of values in r that
		 * are equal to v */
		if (nr == 0) {
			/* no entries in r found */
			continue;
		}
		/* make space: nl values in l match nr values in r, so
		 * we need to add nl * nr values in the results */
		if (maybeextend(r1, r2, NULL, nl * nr, lstart, lend, maxsize) != GDK_SUCCEED)
			goto bailout;

		/* maintain properties */
		if (nl > 1) {
			/* value occurs multiple times in l, so entry
			 * in r will be repeated multiple times: hence
			 * r2 is not key and not dense */
			if (r2) {
				r2->tkey = false;
				r2->tseqbase = oid_nil;
			}
			/* multiple different values will be inserted
			 * in r1 (always in order), so not reverse
			 * ordered anymore */
			r1->trevsorted = false;
		}
		if (nr > 1) {
			/* value occurs multiple times in r, so entry
			 * in l will be repeated multiple times: hence
			 * r1 is not key and not dense */
			r1->tkey = false;
			r1->tseqbase = oid_nil;
			/* multiple different values will be inserted
			 * in r2 (in order), so not reverse ordered
			 * anymore */
			if (r2) {
				r2->trevsorted = false;
				if (nl > 1) {
					/* multiple values in l match
					 * multiple values in r, so an
					 * ordered sequence will be
					 * inserted multiple times in
					 * r2, so r2 is not ordered
					 * anymore */
					r2->tsorted = false;
				}
			}
		}
		if (BATcount(r1) > 0) {
			/* a new, higher value will be inserted into
			 * r1, so r1 is not reverse ordered anymore */
			r1->trevsorted = false;
			/* a new higher value will be added to r2 */
			if (r2) {
				r2->trevsorted = false;
			}
			if (BATtdense(r1) &&
			    ((oid *) r1->theap->base)[r1->batCount - 1] + 1 != li->hseq + lstart - nl) {
				r1->tseqbase = oid_nil;
			}
		}

		if (r2 &&
		    BATcount(r2) > 0 &&
		    BATtdense(r2) &&
		    ((oid *) r2->theap->base)[r2->batCount - 1] + 1 != ri->hseq + rstart - nr) {
			r2->tseqbase = oid_nil;
		}

		/* insert values */
		lv = li->hseq + lstart - nl;
		for (i = 0; i < nl; i++) {
			BUN j;

			for (j = 0; j < nr; j++) {
				APPEND(r1, lv);
			}
			if (r2) {
				oid rv = ri->hseq + rstart - nr;

				for (j = 0; j < nr; j++) {
					APPEND(r2, rv);
					rv++;
				}
			}
			lv++;
		}
	}
	/* also set other bits of heap to correct value to indicate size */
	BATsetcount(r1, BATcount(r1));
	if (r2) {
		BATsetcount(r2, BATcount(r2));
		assert(BATcount(r1) == BATcount(r2));
	}
	if (BATcount(r1) > 0) {
		if (BATtdense(r1))
			r1->tseqbase = ((oid *) r1->theap->base)[0];
		if (r2 && BATtdense(r2))
			r2->tseqbase = ((oid *) r2->theap->base)[0];
	} else {
		r1->tseqbase = 0;
		if (r2) {
			r2->tseqbase = 0;
		}
	}
	TRC_DEBUG(ALGO, "l=" ALGOBATFMT "," "r=" ALGOBATFMT ","
		  "nil_matches=%s;%s %s "
		  "-> " ALGOBATFMT "," ALGOOPTBATFMT " (" LLFMT "usec)\n",
		  ALGOBATIPAR(li), ALGOBATIPAR(ri),
		  nil_matches ? "true" : "false",
		  swapped ? " swapped" : "", reason,
		  ALGOBATPAR(r1), ALGOOPTBATPAR(r2),
		  GDKusec() - t0);

	return GDK_SUCCEED;

  bailout:
	BBPreclaim(r1);
	BBPreclaim(r2);
	return GDK_FAIL;
}

/* Implementation of mergejoin (see below) for the special case that
 * the values are of type lng, and some more conditions are met. */
static gdk_return
mergejoin_lng(BAT **r1p, BAT **r2p, BATiter *li, BATiter *ri,
	      bool nil_matches, BUN estimate, lng t0, bool swapped,
	      const char *reason)
{
	BAT *r1, *r2;
	BUN lstart, lend, lcnt;
	BUN rstart, rend;
	BUN lscan, rscan;	/* opportunistic scan window */
	BUN maxsize;
	const lng *lvals, *rvals;
	lng v;
	BUN nl, nr;
	oid lv;
	BUN i;

	assert(ATOMtype(li->type) == ATOMtype(ri->type));
	assert(ri->sorted || ri->revsorted);

	MT_thread_setalgorithm(__func__, NULL);
	lstart = rstart = 0;
	lend = li->count;
	lcnt = lend - lstart;
	rend = ri->count;
	lvals = (const lng *) li->base;
	rvals = (const lng *) ri->base;
	size_t counter = 0;
	QryCtx *qry_ctx = MT_thread_get_qry_ctx();

	/* basic properties will be adjusted if necessary later on,
	 * they were initially set by joininitresults() */

	if (lend == 0 || rend == 0) {
		/* there are no matches */
		return nomatch(r1p, r2p, NULL, li, ri,
			       &(struct canditer) {.tpe = cand_dense, .ncand = lcnt,},
			       0, false, false, 0, __func__, t0);
	}

	if ((maxsize = joininitresults(r1p, r2p, NULL, li->count, ri->count,
				       li->key, ri->key, false, false,
				       false, false, 0, estimate)) == BUN_NONE) {
		return GDK_FAIL;
	}
	r1 = *r1p;
	r2 = r2p ? *r2p : NULL;

	/* determine opportunistic scan window for l and r */
	for (nl = lend - lstart, lscan = 4; nl > 0; lscan++)
		nl >>= 1;
	for (nr = rend - rstart, rscan = 4; nr > 0; rscan++)
		nr >>= 1;

	if (!nil_matches) {
		/* skip over nils at the start of the columns */
		if (lscan < lend - lstart && is_lng_nil(lvals[lstart + lscan])) {
			lstart = binsearch_lng(NULL, lvals, lstart + lscan,
					       lend - 1, lng_nil, 1, 1);
		} else {
			while (is_lng_nil(lvals[lstart]))
				lstart++;
		}
		if (rscan < rend - rstart && is_lng_nil(rvals[rstart + rscan])) {
			rstart = binsearch_lng(NULL, rvals, rstart + rscan,
					       rend - 1, lng_nil, 1, 1);
		} else {
			while (is_lng_nil(rvals[rstart]))
				rstart++;
		}
	}
	/* from here on we don't have to worry about nil values */

	while (lstart < lend && rstart < rend) {
		GDK_CHECK_TIMEOUT(qry_ctx, counter,
				GOTO_LABEL_TIMEOUT_HANDLER(bailout, qry_ctx));
		v = rvals[rstart];

		if (lscan < lend - lstart && lvals[lstart + lscan] < v) {
			lstart = binsearch_lng(NULL, lvals, lstart + lscan,
					       lend - 1, v, 1, 0);
		} else {
			/* scan l for v */
			while (lstart < lend && lvals[lstart] < v)
				lstart++;
		}
		if (lstart >= lend) {
			/* nothing found */
			break;
		}

		/* Here we determine the next value in l that we are
		 * going to try to match in r.  We will also count the
		 * number of occurrences in l of that value.
		 * Afterwards, v points to the value and nl is the
		 * number of times it occurs.  Also, lstart will
		 * point to the next value to be considered (ready for
		 * the next iteration).
		 * If there are many equal values in l (more than
		 * lscan), we will use binary search to find the end
		 * of the sequence.  Obviously, we can do this only if
		 * l is actually sorted (lscan > 0). */
		nl = 1;		/* we'll match (at least) one in l */
		nr = 0;		/* maybe we won't match anything in r */
		v = lvals[lstart];
		if (li->key) {
			/* if l is key, there is a single value */
			lstart++;
		} else if (lscan < lend - lstart &&
			   v == lvals[lstart + lscan]) {
			/* lots of equal values: use binary search to
			 * find end */
			nl = binsearch_lng(NULL, lvals, lstart + lscan,
					   lend - 1, v, 1, 1);
			nl -= lstart;
			lstart += nl;
		} else {
			/* just scan */
			while (++lstart < lend && v == lvals[lstart])
				nl++;
		}
		/* lstart points one beyond the value we're
		 * going to match: ready for the next iteration. */

		/* First we find the first value in r that is at
		 * least as large as v, then we find the first
		 * value in r that is larger than v.  The difference
		 * is the number of values equal to v and is stored in
		 * nr.
		 * We will use binary search on r to find both ends of
		 * the sequence of values that are equal to v in case
		 * the position is "too far" (more than rscan
		 * away). */

		/* first find the location of the first value in r
		 * that is >= v, then find the location of the first
		 * value in r that is > v; the difference is the
		 * number of values equal to v */

		/* look ahead a little (rscan) in r to see whether
		 * we're better off doing a binary search */
		if (rscan < rend - rstart && rvals[rstart + rscan] < v) {
			/* value too far away in r: use binary
			 * search */
			rstart = binsearch_lng(NULL, rvals, rstart + rscan,
					       rend - 1, v, 1, 0);
		} else {
			/* scan r for v */
			while (rstart < rend && rvals[rstart] < v)
				rstart++;
		}
		if (rstart == rend) {
			/* nothing found */
			break;
		}

		/* now find the end of the sequence of equal values v */

		/* if r is key, there is zero or one match, otherwise
		 * look ahead a little (rscan) in r to see whether
		 * we're better off doing a binary search */
		if (ri->key) {
			if (rstart < rend && v == rvals[rstart]) {
				nr = 1;
				rstart++;
			}
		} else if (rscan < rend - rstart &&
			   v == rvals[rstart + rscan]) {
			/* range too large: use binary search */
			nr = binsearch_lng(NULL, rvals, rstart + rscan,
					   rend - 1, v, 1, 1);
			nr -= rstart;
			rstart += nr;
		} else {
			/* scan r for end of range */
			while (rstart < rend && v == rvals[rstart]) {
				nr++;
				rstart++;
			}
		}
		/* rstart points to first value > v or end of
		 * r, and nr is the number of values in r that
		 * are equal to v */
		if (nr == 0) {
			/* no entries in r found */
			continue;
		}
		/* make space: nl values in l match nr values in r, so
		 * we need to add nl * nr values in the results */
		if (maybeextend(r1, r2, NULL, nl * nr, lstart, lend, maxsize) != GDK_SUCCEED)
			goto bailout;

		/* maintain properties */
		if (nl > 1) {
			/* value occurs multiple times in l, so entry
			 * in r will be repeated multiple times: hence
			 * r2 is not key and not dense */
			if (r2) {
				r2->tkey = false;
				r2->tseqbase = oid_nil;
			}
			/* multiple different values will be inserted
			 * in r1 (always in order), so not reverse
			 * ordered anymore */
			r1->trevsorted = false;
		}
		if (nr > 1) {
			/* value occurs multiple times in r, so entry
			 * in l will be repeated multiple times: hence
			 * r1 is not key and not dense */
			r1->tkey = false;
			r1->tseqbase = oid_nil;
			/* multiple different values will be inserted
			 * in r2 (in order), so not reverse ordered
			 * anymore */
			if (r2) {
				r2->trevsorted = false;
				if (nl > 1) {
					/* multiple values in l match
					 * multiple values in r, so an
					 * ordered sequence will be
					 * inserted multiple times in
					 * r2, so r2 is not ordered
					 * anymore */
					r2->tsorted = false;
				}
			}
		}
		if (BATcount(r1) > 0) {
			/* a new, higher value will be inserted into
			 * r1, so r1 is not reverse ordered anymore */
			r1->trevsorted = false;
			/* a new higher value will be added to r2 */
			if (r2) {
				r2->trevsorted = false;
			}
			if (BATtdense(r1) &&
			    ((oid *) r1->theap->base)[r1->batCount - 1] + 1 != li->hseq + lstart - nl) {
				r1->tseqbase = oid_nil;
			}
		}

		if (r2 &&
		    BATcount(r2) > 0 &&
		    BATtdense(r2) &&
		    ((oid *) r2->theap->base)[r2->batCount - 1] + 1 != ri->hseq + rstart - nr) {
			r2->tseqbase = oid_nil;
		}

		/* insert values */
		lv = li->hseq + lstart - nl;
		for (i = 0; i < nl; i++) {
			BUN j;

			for (j = 0; j < nr; j++) {
				APPEND(r1, lv);
			}
			if (r2) {
				oid rv = ri->hseq + rstart - nr;

				for (j = 0; j < nr; j++) {
					APPEND(r2, rv);
					rv++;
				}
			}
			lv++;
		}
	}
	/* also set other bits of heap to correct value to indicate size */
	BATsetcount(r1, BATcount(r1));
	if (r2) {
		BATsetcount(r2, BATcount(r2));
		assert(BATcount(r1) == BATcount(r2));
	}
	if (BATcount(r1) > 0) {
		if (BATtdense(r1))
			r1->tseqbase = ((oid *) r1->theap->base)[0];
		if (r2 && BATtdense(r2))
			r2->tseqbase = ((oid *) r2->theap->base)[0];
	} else {
		r1->tseqbase = 0;
		if (r2) {
			r2->tseqbase = 0;
		}
	}
	TRC_DEBUG(ALGO, "l=" ALGOBATFMT "," "r=" ALGOBATFMT ","
		  "nil_matches=%s;%s %s "
		  "-> " ALGOBATFMT "," ALGOOPTBATFMT " (" LLFMT "usec)\n",
		  ALGOBATIPAR(li), ALGOBATIPAR(ri),
		  nil_matches ? "true" : "false",
		  swapped ? " swapped" : "", reason,
		  ALGOBATPAR(r1), ALGOOPTBATPAR(r2),
		  GDKusec() - t0);

	return GDK_SUCCEED;

  bailout:
	BBPreclaim(r1);
	BBPreclaim(r2);
	return GDK_FAIL;
}

/* Implementation of mergejoin (see below) for the special case that
 * the values are of type oid, and the right-hand side is a candidate
 * list with exception, and some more conditions are met. */
static gdk_return
mergejoin_cand(BAT **r1p, BAT **r2p, BATiter *li, BATiter *ri,
	       bool nil_matches, BUN estimate, lng t0, bool swapped,
	       const char *reason)
{
/* the comments in this function have not been checked after making a
 * copy of mergejoin below and adapting it to a mask right-hand side */
	BAT *r1, *r2;
	BUN lstart, lend, lcnt;
	struct canditer lci, rci;
	BUN lscan;		/* opportunistic scan window */
	BUN maxsize;
	const oid *lvals;
	oid v;
	BUN nl, nr;
	oid lv;
	BUN i;

	assert(ATOMtype(li->type) == ATOMtype(ri->type));

	MT_thread_setalgorithm(__func__, NULL);
	lstart = 0;
	lend = li->count;
	lcnt = lend - lstart;
	if (li->type == TYPE_void) {
		assert(!is_oid_nil(li->tseq));
		canditer_init(&lci, NULL, li->b);
		lcnt = lci.ncand;
		lvals = NULL;
	} else {
		lci = (struct canditer) {.tpe = cand_dense}; /* not used */
		lvals = (const oid *) li->base;
		assert(lvals != NULL);
	}

	assert(complex_cand(ri->b));
	canditer_init(&rci, NULL, ri->b);
	size_t counter = 0;
	QryCtx *qry_ctx = MT_thread_get_qry_ctx();

	/* basic properties will be adjusted if necessary later on,
	 * they were initially set by joininitresults() */

	if (lend == 0 || rci.ncand == 0) {
		/* there are no matches */
		return nomatch(r1p, r2p, NULL, li, ri,
			       &(struct canditer) {.tpe = cand_dense, .ncand = lcnt,},
			       0, false, false, 0, __func__, t0);
	}

	if ((maxsize = joininitresults(r1p, r2p, NULL, li->count, ri->count,
				       li->key, ri->key, false, false,
				       false, false, 0, estimate)) == BUN_NONE) {
		return GDK_FAIL;
	}
	r1 = *r1p;
	r2 = r2p ? *r2p : NULL;

	/* determine opportunistic scan window for l and r */
	for (nl = lend - lstart, lscan = 4; nl > 0; lscan++)
		nl >>= 1;

	if (!nil_matches) {
		/* skip over nils at the start of the columns */
		if (lscan < lend - lstart && lvals && is_oid_nil(lvals[lstart + lscan])) {
			lstart = binsearch_oid(NULL, lvals, lstart + lscan,
					       lend - 1, oid_nil, 1, 1);
		} else if (lvals) {
			while (is_oid_nil(lvals[lstart]))
				lstart++;
		} /* else l is candidate list: no nils */
	}
	/* from here on we don't have to worry about nil values */

	while (lstart < lend && rci.next < rci.ncand) {
		GDK_CHECK_TIMEOUT(qry_ctx, counter,
				GOTO_LABEL_TIMEOUT_HANDLER(bailout, qry_ctx));
		v = canditer_peek(&rci);

		if (lvals) {
			if (lscan < lend - lstart &&
			    lvals[lstart + lscan] < v) {
				lstart = binsearch_oid(NULL, lvals,
						       lstart + lscan,
						       lend - 1, v, 1, 0);
			} else {
				/* scan l for v */
				while (lstart < lend && lvals[lstart] < v)
					lstart++;
			}
		} else {
			lstart = canditer_search(&lci, v, true);
			canditer_setidx(&lci, lstart);
		}
		if (lstart >= lend) {
			/* nothing found */
			break;
		}

		/* Here we determine the next value in l that we are
		 * going to try to match in r.  We will also count the
		 * number of occurrences in l of that value.
		 * Afterwards, v points to the value and nl is the
		 * number of times it occurs.  Also, lstart will
		 * point to the next value to be considered (ready for
		 * the next iteration).
		 * If there are many equal values in l (more than
		 * lscan), we will use binary search to find the end
		 * of the sequence.  Obviously, we can do this only if
		 * l is actually sorted (lscan > 0). */
		nl = 1;		/* we'll match (at least) one in l */
		nr = 0;		/* maybe we won't match anything in r */
		v = lvals ? lvals[lstart] : canditer_next(&lci);
		if (li->key || lvals == NULL) {
			/* if l is key, there is a single value */
			lstart++;
		} else if (lscan < lend - lstart &&
			   v == lvals[lstart + lscan]) {
			/* lots of equal values: use binary search to
			 * find end */
			nl = binsearch_oid(NULL, lvals, lstart + lscan,
					   lend - 1, v, 1, 1);
			nl -= lstart;
			lstart += nl;
		} else {
			/* just scan */
			while (++lstart < lend && v == lvals[lstart])
				nl++;
		}
		/* lstart points one beyond the value we're
		 * going to match: ready for the next iteration. */

		/* First we find the first value in r that is at
		 * least as large as v, then we find the first
		 * value in r that is larger than v.  The difference
		 * is the number of values equal to v and is stored in
		 * nr.
		 * We will use binary search on r to find both ends of
		 * the sequence of values that are equal to v in case
		 * the position is "too far" (more than rscan
		 * away). */

		/* first find the location of the first value in r
		 * that is >= v, then find the location of the first
		 * value in r that is > v; the difference is the
		 * number of values equal to v */
		nr = canditer_search(&rci, v, true);
		canditer_setidx(&rci, nr);
		if (nr == rci.ncand) {
			/* nothing found */
			break;
		}

		/* now find the end of the sequence of equal values v */

		/* if r is key, there is zero or one match, otherwise
		 * look ahead a little (rscan) in r to see whether
		 * we're better off doing a binary search */
		if (canditer_peek(&rci) == v) {
			nr = 1;
			canditer_next(&rci);
		} else {
			/* rci points to first value > v or end of
			 * r, and nr is the number of values in r that
			 * are equal to v */
			/* no entries in r found */
			continue;
		}
		/* make space: nl values in l match nr values in r, so
		 * we need to add nl * nr values in the results */
		if (maybeextend(r1, r2, NULL, nl * nr, lstart, lend, maxsize) != GDK_SUCCEED)
			goto bailout;

		/* maintain properties */
		if (nl > 1) {
			/* value occurs multiple times in l, so entry
			 * in r will be repeated multiple times: hence
			 * r2 is not key and not dense */
			if (r2) {
				r2->tkey = false;
				r2->tseqbase = oid_nil;
			}
			/* multiple different values will be inserted
			 * in r1 (always in order), so not reverse
			 * ordered anymore */
			r1->trevsorted = false;
		}
		if (BATcount(r1) > 0) {
			/* a new, higher value will be inserted into
			 * r1, so r1 is not reverse ordered anymore */
			r1->trevsorted = false;
			/* a new higher value will be added to r2 */
			if (r2) {
				r2->trevsorted = false;
			}
			if (BATtdense(r1) &&
			    ((oid *) r1->theap->base)[r1->batCount - 1] + 1 != li->hseq + lstart - nl) {
				r1->tseqbase = oid_nil;
			}
		}

		if (r2 &&
		    BATcount(r2) > 0 &&
		    BATtdense(r2) &&
		    ((oid *) r2->theap->base)[r2->batCount - 1] + 1 != ri->hseq + rci.next - nr) {
			r2->tseqbase = oid_nil;
		}

		/* insert values */
		lv = li->hseq + lstart - nl;
		for (i = 0; i < nl; i++) {
			BUN j;

			for (j = 0; j < nr; j++) {
				APPEND(r1, lv);
			}
			if (r2) {
				oid rv = ri->hseq + rci.next - nr;

				for (j = 0; j < nr; j++) {
					APPEND(r2, rv);
					rv++;
				}
			}
			lv++;
		}
	}
	/* also set other bits of heap to correct value to indicate size */
	BATsetcount(r1, BATcount(r1));
	if (r2) {
		BATsetcount(r2, BATcount(r2));
		assert(BATcount(r1) == BATcount(r2));
	}
	if (BATcount(r1) > 0) {
		if (BATtdense(r1))
			r1->tseqbase = ((oid *) r1->theap->base)[0];
		if (r2 && BATtdense(r2))
			r2->tseqbase = ((oid *) r2->theap->base)[0];
	} else {
		r1->tseqbase = 0;
		if (r2) {
			r2->tseqbase = 0;
		}
	}
	TRC_DEBUG(ALGO, "l=" ALGOBATFMT "," "r=" ALGOBATFMT ","
		  "nil_matches=%s;%s %s "
		  "-> " ALGOBATFMT "," ALGOOPTBATFMT " (" LLFMT "usec)\n",
		  ALGOBATIPAR(li), ALGOBATIPAR(ri),
		  nil_matches ? "true" : "false",
		  swapped ? " swapped" : "", reason,
		  ALGOBATPAR(r1), ALGOOPTBATPAR(r2),
		  GDKusec() - t0);

	return GDK_SUCCEED;

  bailout:
	BBPreclaim(r1);
	BBPreclaim(r2);
	return GDK_FAIL;
}

/* Perform a "merge" join on l and r (if both are sorted) with
 * optional candidate lists, or join using binary search on r if l is
 * not sorted.
 *
 * If nil_matches is set, nil values are treated as ordinary values
 * that can match; otherwise nil values never match.
 *
 * If nil_on_miss is set, a nil value is returned in r2 if there is no
 * match in r for a particular value in l (left outer join).
 *
 * If semi is set, only a single set of values in r1/r2 is returned if
 * there is a match of l in r, no matter how many matches there are in
 * r; otherwise all matches are returned.
 *
 * If max_one is set, only a single match is allowed.  This is like
 * semi, but enforces the single match.
 *
 * t0, swapped, and reason are only for debugging (ALGOMASK set in
 * GDKdebug).
 */
static gdk_return
mergejoin(BAT **r1p, BAT **r2p, BAT **r3p, BATiter *li, BATiter *ri,
	  struct canditer *restrict lci, struct canditer *restrict rci,
	  bool nil_matches, bool nil_on_miss, bool semi, bool only_misses,
	  bool not_in, bool max_one, bool min_one, uint8_t manti, BUN estimate,
	  lng t0, bool swapped, const char *reason)
{
	/* [lr]scan determine how far we look ahead in l/r in order to
	 * decide whether we want to do a binary search or a scan */
	BUN lscan, rscan;
	const void *lvals, *rvals; /* the values of l/r (NULL if dense) */
	const char *lvars, *rvars; /* the indirect values (NULL if fixed size) */
	var_t off;
	const void *nil = ATOMnilptr(li->type);
	int (*cmp)(const void *, const void *) = ATOMcompare(li->type);
	bool (*eq)(const void *, const void *) = ATOMequal(li->type);
	const void *v;		/* points to value under consideration */
	const void *prev = NULL;
	BUN nl, nr;
	/* BUN lnils = 0; */
	BUN rnils = 0;
	bool insert_nil;
	/* equal_order is set if we can scan both BATs in the same
	 * order, so when both are sorted or both are reverse sorted
	 * -- important to know in order to skip over values; if l is
	 * not sorted, this must be set to true and we will always do a
	 * binary search on all of r */
	bool equal_order;
	/* [lr]ordering is either 1 or -1 depending on the order of
	 * l/r: it determines the comparison function used */
	int lordering, rordering;
	oid lv;
	BUN i, j;		/* counters */
	oid lval = oid_nil, rval = oid_nil; /* temporary space to point v to */
	struct canditer llci, rrci;
	struct canditer *mlci, xlci;
	struct canditer *mrci, xrci;

	if (lci->tpe == cand_dense && lci->ncand == li->count &&
	    rci->tpe == cand_dense && rci->ncand == ri->count &&
	    !nil_on_miss && !semi && !max_one && !min_one && !only_misses &&
	    !not_in && manti == 0 &&
	    li->sorted && ri->sorted) {
		/* special cases with far fewer options */
		if (complex_cand(ri->b))
			return mergejoin_cand(r1p, r2p, li, ri, nil_matches,
					      estimate, t0, swapped, __func__);
		switch (ATOMbasetype(li->type)) {
		case TYPE_int:
			return mergejoin_int(r1p, r2p, li, ri, nil_matches,
					     estimate, t0, swapped, __func__);
		case TYPE_lng:
			return mergejoin_lng(r1p, r2p, li, ri, nil_matches,
					     estimate, t0, swapped, __func__);
		}
	}

	assert(ATOMtype(li->type) == ATOMtype(ri->type));
	assert(ri->sorted || ri->revsorted);

	if (manti > 0 &&
	    ((li->type == TYPE_void && is_oid_nil(li->tseq)) ||
	     (ri->type == TYPE_void && is_oid_nil(ri->tseq)))) {
		/* one side is completely NIL, so we need to return a
		 * cross product */
		if (BATcrossci(r1p, r2p, lci, rci) != GDK_SUCCEED)
			return GDK_FAIL;
		if ((*r3p = BATconstant(0, TYPE_bit, &bit_nil, BATcount(*r1p),
					TRANSIENT)) == NULL) {
			BBPreclaim(*r1p);
			BBPreclaim(*r2p);
			*r1p = *r2p = NULL;
			return GDK_FAIL;
		}
		return GDK_SUCCEED;
	}

	size_t counter = 0;
	QryCtx *qry_ctx = MT_thread_get_qry_ctx();

	MT_thread_setalgorithm(__func__, NULL);
	if (BATtvoidbi(li)) {
		/* l->ttype == TYPE_void && is_oid_nil(li->tseq) is
		 * handled by selectjoin */
		if (!is_oid_nil(li->tseq))
			canditer_init(&llci, NULL, li->b);
		lvals = NULL;
	} else {
		lvals = li->base;			      /* non NULL */
		llci = (struct canditer) {.tpe = cand_dense}; /* not used */
	}
	rrci = (struct canditer) {.tpe = cand_dense};
	if (BATtvoidbi(ri)) {
		if (!is_oid_nil(ri->tseq))
			canditer_init(&rrci, NULL, ri->b);
		rvals = NULL;
	} else {
		rvals = ri->base;
	}
	if (li->vh && li->type) {
		assert(ri->vh && ri->type);
		lvars = li->vh->base;
		rvars = ri->vh->base;
	} else {
		assert(ri->vh == NULL || ri->type == TYPE_void);
		lvars = rvars = NULL;
	}
	/* if the var pointer is not NULL, then so is the val pointer */
	assert(lvars == NULL || lvals != NULL);
	assert(rvars == NULL || rvals != NULL);

	const bool rhasnil = !ri->nonil &&
		((BATtvoidbi(ri) && ri->tseq == oid_nil) ||
		 (rvals && eq(nil, VALUE(r, (ri->sorted ? rci->seq : canditer_last(rci)) - ri->hseq))));
	const bit defmark = rhasnil ? bit_nil : 0;

	if (not_in && (rhasnil || (BATtvoidbi(li) && li->tseq == oid_nil))) {
		return nomatch(r1p, r2p, r3p, li, ri, lci, defmark, false,
			       false, manti, __func__, t0);
	}

	if ((!nil_matches &&
	     ((li->type == TYPE_void && is_oid_nil(li->tseq)) ||
	      (ri->type == TYPE_void && is_oid_nil(ri->tseq)))) ||
	    (li->type == TYPE_void && is_oid_nil(li->tseq) &&
	     (ri->nonil ||
	      (ri->type == TYPE_void && !is_oid_nil(ri->tseq)))) ||
	    (ri->type == TYPE_void && is_oid_nil(ri->tseq) &&
	     (li->nonil ||
	      (li->type == TYPE_void && !is_oid_nil(li->tseq))))) {
		/* there are no matches */
		assert(manti == 0);
		return nomatch(r1p, r2p, r3p, li, ri, lci, defmark,
			       nil_on_miss, only_misses, manti, __func__, t0);
	}

	BUN maxsize = joininitresults(r1p, r2p, r3p, lci->ncand, rci->ncand,
				      li->key, ri->key, semi | max_one,
				      nil_on_miss, only_misses, min_one, 0,
				      estimate);
	if (maxsize == BUN_NONE) {
		return GDK_FAIL;
	}
	BAT *r1 = *r1p;
	BAT *r2 = r2p ? *r2p : NULL;
	BAT *r3 = r3p ? *r3p : NULL;

	if (lci->tpe == cand_mask) {
		mlci = lci;
		canditer_init_bi(&xlci, li, NULL);
		lci = &xlci;
	} else {
		mlci = NULL;
		xlci = (struct canditer) {.tpe = cand_dense}; /* not used */
	}
	if (rci->tpe == cand_mask) {
		mrci = rci;
		canditer_init_bi(&xrci, ri, NULL);
		rci = &xrci;
	} else {
		mrci = NULL;
		xrci = (struct canditer) {.tpe = cand_dense}; /* not used */
	}

	if (manti) {
		/* if (li->type != TYPE_void && !li->nonil) { */
		/* 	lnils = binsearch(NULL, li->type, lvals, lvars, */
		/* 			  li->width, 0, li->count, nil, */
		/* 			  li->sorted ? 1 : -1, */
		/* 			  li->sorted ? 1 : 0); */
		/* 	lnils = canditer_search(lci, lnils + li->hseq, true); */
		/* } */
		if (ri->type != TYPE_void && !ri->nonil) {
			rnils = binsearch(NULL, ri->type, rvals, rvars,
					  ri->width, 0, ri->count, nil,
					  ri->sorted ? 1 : -1,
					  ri->sorted ? 1 : 0);
			rnils = canditer_search(rci, rnils + ri->hseq, true);
		}
	}

	if (li->sorted || li->revsorted) {
		equal_order = (li->sorted && ri->sorted) ||
			(li->revsorted && ri->revsorted &&
			 !BATtvoidbi(li) && !BATtvoidbi(ri));
		lordering = li->sorted && (ri->sorted || !equal_order) ? 1 : -1;
		rordering = equal_order ? lordering : -lordering;
		if (!li->nonil && !nil_matches && !nil_on_miss && not_in &&
		    !manti && lvals != NULL) {
			/* find first non-nil */
			nl = binsearch(NULL, li->type, lvals, lvars,
				       li->width, 0, li->count, nil,
				       li->sorted ? 1 : -1,
				       li->sorted ? 1 : 0);
			nl = canditer_search(lci, nl + li->hseq, true);
			if (li->sorted) {
				canditer_setidx(lci, nl);
			} else if (li->revsorted) {
				lci->ncand = nl;
			}
		}
		/* determine opportunistic scan window for l */
		lscan = 4 + ilog2(lci->ncand);
	} else {
		/* if l not sorted, we will always use binary search
		 * on r */
		assert(!BATtvoidbi(li)); /* void is always sorted */
		lscan = 0;
		equal_order = true;
		lordering = 1;
		rordering = ri->sorted ? 1 : -1;
	}
	/* determine opportunistic scan window for r; if l is not
	 * sorted this is only used to find range of equal values */
	rscan = 4 + ilog2(rci->ncand);

	if (!equal_order) {
		/* we go through r backwards */
		canditer_setidx(rci, rci->ncand);
	}
	/* At this point the various variables that help us through
	 * the algorithm have been set.  The table explains them.  The
	 * first two columns are the inputs, the next three columns
	 * are the variables, the final two columns indicate how the
	 * variables can be used.
	 *
	 * l/r    sl/sr | vals  cand  off | result   value being matched
	 * -------------+-----------------+----------------------------------
	 * dense  NULL  | NULL  NULL  set | i        off==nil?nil:i+off
	 * dense  dense | NULL  NULL  set | i        off==nil?nil:i+off
	 * dense  set   | NULL  set   set | cand[i]  off==nil?nil:cand[i]+off
	 * set    NULL  | set   NULL  0   | i        vals[i]
	 * set    dense | set   NULL  0   | i        vals[i]
	 * set    set   | set   set   0   | cand[i]  vals[cand[i]]
	 *
	 * If {l,r}off is lng_nil, all values in the corresponding bat
	 * are oid_nil because the bat has type VOID and the tseqbase
	 * is nil.
	 */


	/* Before we start adding values to r1 and r2, the properties
	 * are as follows:
	 * tseqbase - 0
	 * tkey - true
	 * tsorted - true
	 * trevsorted - true
	 * tnil - false
	 * tnonil - true
	 * We will modify these as we go along.
	 */
	while (lci->next < lci->ncand) {
		GDK_CHECK_TIMEOUT(qry_ctx, counter,
				GOTO_LABEL_TIMEOUT_HANDLER(bailout, qry_ctx));
		bit mark = defmark;
		if (lscan == 0) {
			/* always search r completely since l is not
			 * ordered */
			assert(equal_order);
			canditer_reset(rci);
		} else {
			/* If l is sorted (lscan > 0), we look at the
			 * next value in r to see whether we can jump
			 * over a large section of l using binary
			 * search.  We do this by looking ahead in l
			 * (lscan far, to be precise) and seeing if
			 * the value there is still too "small"
			 * (definition depends on sort order of l).
			 * If it is, we use binary search on l,
			 * otherwise we scan l for the next position
			 * with a value greater than or equal to the
			 * value in r.
			 * The next value to match in r is the first
			 * if equal_order is set, the last
			 * otherwise.
			 * When skipping over values in l, we count
			 * how many we skip in nlx.  We need this in
			 * case only_misses or nil_on_miss is set, and
			 * to properly set the dense property in the
			 * first output BAT. */
			BUN nlx = 0; /* number of non-matching values in l */

			if (equal_order) {
				if (rci->next == rci->ncand)
					v = NULL; /* no more values */
				else if (mrci) {
					oid rv = canditer_mask_next(mrci, canditer_peek(rci), true);
					v = rv == oid_nil ? NULL : VALUE(r, rv - ri->hseq);
				} else
					v = VALUE(r, canditer_peek(rci) - ri->hseq);
			} else {
				if (rci->next == 0)
					v = NULL; /* no more values */
				else if (mrci) {
					oid rv = canditer_mask_next(mrci, canditer_peekprev(rci), false);
					v = rv == oid_nil ? NULL : VALUE(r, rv - ri->hseq);
				} else
					v = VALUE(r, canditer_peekprev(rci) - ri->hseq);
			}
			/* here, v points to next value in r, or if
			 * we're at the end of r, v is NULL */
			if (v == NULL) {
				nlx = lci->ncand - lci->next;
			} else {
				if (lscan < lci->ncand - lci->next) {
					lv = canditer_idx(lci, lci->next + lscan);
					lv -= li->hseq;
					if (lvals) {
						if (lordering * cmp(VALUE(l, lv), v) < 0) {
							nlx = binsearch(NULL, li->type, lvals, lvars, li->width, lv, li->count, v, lordering, 0);
							nlx = canditer_search(lci, nlx + li->hseq, true);
							nlx -= lci->next;
						}
					} else {
						assert(lordering == 1);
						if (canditer_idx(&llci, lv) < *(const oid *)v) {
							nlx = canditer_search(&llci, *(const oid *)v, true);
							nlx = canditer_search(lci, nlx + li->hseq, true);
							nlx -= lci->next;
						}
					}
					if (mlci) {
						lv = canditer_mask_next(mlci, lci->seq + lci->next + nlx, true);
						if (lv == oid_nil)
							nlx = lci->ncand - lci->next;
						else
							nlx = lv - lci->seq - lci->next;
					}
					if (lci->next + nlx == lci->ncand)
						v = NULL;
				}
			}
			if (nlx > 0) {
				if (only_misses) {
					if (maybeextend(r1, r2, r3, nlx, lci->next, lci->ncand, maxsize) != GDK_SUCCEED)
						goto bailout;
					while (nlx > 0) {
						lv = canditer_next(lci);
						if (mlci == NULL || canditer_contains(mlci, lv))
							APPEND(r1, lv);
						nlx--;
					}
					if (r1->trevsorted && BATcount(r1) > 1)
						r1->trevsorted = false;
				} else if (nil_on_miss) {
					if (r2 && r2->tnonil) {
						r2->tnil = true;
						r2->tnonil = false;
						r2->tseqbase = oid_nil;
						r2->tsorted = false;
						r2->trevsorted = false;
						r2->tkey = false;
					}
					if (maybeextend(r1, r2, r3, nlx, lci->next, lci->ncand, maxsize) != GDK_SUCCEED)
						goto bailout;
					if (r3)
						r3->tnil = false;
					while (nlx > 0) {
						lv = canditer_next(lci);
						if (mlci == NULL || canditer_contains(mlci, lv)) {
							APPEND(r1, lv);
							if (r2)
								APPEND(r2, oid_nil);
							if (r3) {
								if (rhasnil || eq(VALUE(l, lv - li->hseq), nil)) {
									((bit *) r3->theap->base)[r3->batCount++] = bit_nil;
									r3->tnil = true;
								} else {
									((bit *) r3->theap->base)[r3->batCount++] = 0;
								}
							}
						}
						nlx--;
					}
					if (r1->trevsorted && BATcount(r1) > 1)
						r1->trevsorted = false;
				} else {
					canditer_setidx(lci, lci->next + nlx);
				}
			}
			if (v == NULL) {
				/* we have exhausted the inputs */
				break;
			}
		}

		/* Here we determine the next value in l that we are
		 * going to try to match in r.  We will also count the
		 * number of occurrences in l of that value.
		 * Afterwards, v points to the value and nl is the
		 * number of times it occurs.  Also, lci will point to
		 * the next value to be considered (ready for the next
		 * iteration).
		 * If there are many equal values in l (more than
		 * lscan), we will use binary search to find the end
		 * of the sequence.  Obviously, we can do this only if
		 * l is actually sorted (lscan > 0). */
		nl = 1;		/* we'll match (at least) one in l */
		nr = 0;		/* maybe we won't match anything in r */
		lv = canditer_peek(lci);
		if (mlci) {
			lv = canditer_mask_next(mlci, lv, true);
			if (lv == oid_nil)
				break;
			canditer_setidx(lci, canditer_search(lci, lv, true));
		}
		v = VALUE(l, lv - li->hseq);
		if (li->key) {
			/* if l is key, there is a single value */
		} else if (lscan > 0 &&
			   lscan < lci->ncand - lci->next &&
			   eq(v, VALUE(l, canditer_idx(lci, lci->next + lscan) - li->hseq))) {
			/* lots of equal values: use binary search to
			 * find end */
			assert(lvals != NULL);
			nl = binsearch(NULL,
				       li->type, lvals, lvars,
				       li->width, lci->next + lscan,
				       li->count,
				       v, lordering, 1);
			nl = canditer_search(lci, nl + li->hseq, true);
			nl -= lci->next;
		} else {
			struct canditer ci = *lci; /* work on copy */
			nl = 0; /* it will be incremented again */
			do {
				canditer_next(&ci);
				nl++;
			} while (ci.next < ci.ncand &&
				 eq(v, VALUE(l, canditer_peek(&ci) - li->hseq)));
		}
		/* lci->next + nl is the position for the next iteration */

		if ((!nil_matches || not_in || manti) && !li->nonil && eq(v, nil)) {
			if (not_in) {
				/* just skip the whole thing: nils
				 * don't cause any output */
				canditer_setidx(lci, lci->next + nl);
				continue;
			}
			/* v is nil and nils don't match anything, set
			 * to NULL to indicate nil */
			v = NULL;
			mark = bit_nil;
			if (r3)
				r3->tnil = true;
		}

		/* First we find the "first" value in r that is "at
		 * least as large" as v, then we find the "first"
		 * value in r that is "larger" than v.  The difference
		 * is the number of values equal to v and is stored in
		 * nr.  The definitions of "larger" and "first" depend
		 * on the orderings of l and r.  If equal_order is
		 * set, we go through r from low to high (this
		 * includes the case that l is not sorted); otherwise
		 * we go through r from high to low.
		 * In either case, we will use binary search on r to
		 * find both ends of the sequence of values that are
		 * equal to v in case the position is "too far" (more
		 * than rscan away). */
		if (v == NULL) {
			nr = 0;	/* nils don't match anything */
		} else if (ri->type == TYPE_void && is_oid_nil(ri->tseq)) {
			if (is_oid_nil(*(const oid *) v)) {
				/* all values in r match */
				nr = rci->ncand;
			} else {
				/* no value in r matches */
				nr = 0;
			}
			/* in either case, we're done after this */
			canditer_setidx(rci, equal_order ? rci->ncand : 0);
		} else if (equal_order) {
			/* first find the location of the first value
			 * in r that is >= v, then find the location
			 * of the first value in r that is > v; the
			 * difference is the number of values equal
			 * v; we change rci */

			/* look ahead a little (rscan) in r to
			 * see whether we're better off doing
			 * a binary search */
			if (rvals) {
				if (rscan < rci->ncand - rci->next &&
				    rordering * cmp(v, VALUE(r, canditer_idx(rci, rci->next + rscan) - ri->hseq)) > 0) {
					/* value too far away in r:
					 * use binary search */
					lv = binsearch(NULL, ri->type, rvals, rvars, ri->width, rci->next + rscan, ri->count, v, rordering, 0);
					lv = canditer_search(rci, lv + ri->hseq, true);
					canditer_setidx(rci, lv);
				} else {
					/* scan r for v */
					while (rci->next < rci->ncand) {
						if (rordering * cmp(v, VALUE(r, canditer_peek(rci) - ri->hseq)) <= 0)
							break;
						canditer_next(rci);
					}
				}
				if (rci->next < rci->ncand &&
				    eq(v, VALUE(r, canditer_peek(rci) - ri->hseq))) {
					/* if we found an equal value,
					 * look for the last equal
					 * value */
					if (ri->key) {
						/* r is key, there can
						 * only be a single
						 * equal value */
						nr = 1;
						canditer_next(rci);
					} else if (rscan < rci->ncand - rci->next &&
						   eq(v, VALUE(r, canditer_idx(rci, rci->next + rscan) - ri->hseq))) {
						/* many equal values:
						 * use binary search
						 * to find the end */
						nr = binsearch(NULL, ri->type, rvals, rvars, ri->width, rci->next + rscan, ri->count, v, rordering, 1);
						nr = canditer_search(rci, nr + ri->hseq, true);
						nr -= rci->next;
						canditer_setidx(rci, rci->next + nr);
					} else {
						/* scan r for end of
						 * range */
						do {
							nr++;
							canditer_next(rci);
						} while (rci->next < rci->ncand &&
							 eq(v, VALUE(r, canditer_peek(rci) - ri->hseq)));
					}
				}
			} else {
				assert(rordering == 1);
				rval = canditer_search(&rrci, *(const oid*)v, true) + ri->hseq;
				lv = canditer_search(rci, rval, true);
				canditer_setidx(rci, lv);
				nr = (canditer_idx(&rrci, canditer_peek(rci) - ri->hseq) == *(oid*)v);
				if (nr == 1)
					canditer_next(rci);
			}
			/* rci points to first value > v or end of r,
			 * and nr is the number of values in r that
			 * are equal to v */
		} else {
			/* first find the location of the first value
			 * in r that is > v, then find the location
			 * of the first value in r that is >= v; the
			 * difference is the number of values equal
			 * v; we change rci */

			/* look back from the end a little
			 * (rscan) in r to see whether we're
			 * better off doing a binary search */
			if (rvals) {
				if (rci->next > rscan &&
				    rordering * cmp(v, VALUE(r, canditer_idx(rci, rci->next - rscan) - ri->hseq)) < 0) {
					/* value too far away
					 * in r: use binary
					 * search */
					lv = binsearch(NULL, ri->type, rvals, rvars, ri->width, 0, rci->next - rscan, v, rordering, 1);
					lv = canditer_search(rci, lv + ri->hseq, true);
					canditer_setidx(rci, lv);
				} else {
					/* scan r for v */
					while (rci->next > 0 &&
					       rordering * cmp(v, VALUE(r, canditer_peekprev(rci) - ri->hseq)) < 0)
						canditer_prev(rci);
				}
				if (rci->next > 0 &&
				    eq(v, VALUE(r, canditer_peekprev(rci) - ri->hseq))) {
					/* if we found an equal value,
					 * look for the last equal
					 * value */
					if (ri->key) {
						/* r is key, there can only be a single equal value */
						nr = 1;
						canditer_prev(rci);
					} else if (rci->next > rscan &&
						   eq(v, VALUE(r, canditer_idx(rci, rci->next - rscan) - ri->hseq))) {
						/* use binary search to find the start */
						nr = binsearch(NULL, ri->type, rvals, rvars, ri->width, 0, rci->next - rscan, v, rordering, 0);
						nr = canditer_search(rci, nr + ri->hseq, true);
						nr = rci->next - nr;
						canditer_setidx(rci, rci->next - nr);
					} else {
						/* scan r for start of range */
						do {
							canditer_prev(rci);
							nr++;
						} while (rci->next > 0 &&
							 eq(v, VALUE(r, canditer_peekprev(rci) - ri->hseq)));
					}
				}
			} else {
				lv = canditer_search(&rrci, *(const oid *)v, true);
				lv = canditer_search(rci, lv + ri->hseq, true);
				nr = (canditer_idx(rci, lv) == *(const oid*)v);
				canditer_setidx(rci, lv);
			}
			/* rci points to first value > v
			 * or end of r, and nr is the number of values
			 * in r that are equal to v */
		}

		if (nr == 0) {
			/* no entries in r found */
			if (!(nil_on_miss | only_misses) && manti == 0) {
				if (min_one) {
					GDKerror("not enough matches");
					goto bailout;
				}
				if (lscan > 0 &&
				    (equal_order ? rci->next == rci->ncand : rci->next == 0)) {
					/* nothing more left to match
					 * in r */
					break;
				}
				canditer_setidx(lci, lci->next + nl);
				continue;
			}
			/* insert a nil to indicate a non-match */
			if (manti && v == NULL) {
				nr = rci->ncand;
				mark = bit_nil;
			} else if (manti == 1) {
				canditer_setidx(lci, lci->next + nl);
				continue;
			} else {
				mark = 0;
				insert_nil = true;
				nr = 1;
				if (r2) {
					r2->tnil = true;
					r2->tnonil = false;
					r2->tsorted = false;
					r2->trevsorted = false;
					r2->tseqbase = oid_nil;
					r2->tkey = false;
				}
			}
		} else if (nr > 1 && max_one) {
			GDKerror("more than one match");
			goto bailout;
		} else if (only_misses) {
			/* we had a match, so we're not interested */
			canditer_setidx(lci, lci->next + nl);
			continue;
		} else {
			insert_nil = false;
			if (semi) {
				/* for semi-join, only insert single
				 * value */
				nr = 1;
			}
			if (manti)
				mark = 1;
		}
		/* make space: nl values in l match nr values in r, so
		 * we need to add nl * nr values in the results */
		if (maybeextend(r1, r2, r3, nl * nr, lci->next, lci->ncand, maxsize) != GDK_SUCCEED)
			goto bailout;

		/* maintain properties */
		if (nl > 1) {
			if (r2) {
				/* value occurs multiple times in l,
				 * so entry in r will be repeated
				 * multiple times: hence r2 is not key
				 * and not dense */
				r2->tkey = false;
				r2->tseqbase = oid_nil;
			}
			/* multiple different values will be inserted
			 * in r1 (always in order), so not reverse
			 * ordered anymore */
			r1->trevsorted = false;
		}
		if (nr > 1) {
			/* value occurs multiple times in r, so entry
			 * in l will be repeated multiple times: hence
			 * r1 is not key and not dense */
			r1->tkey = false;
			if (r2) {
				/* multiple different values will be
				 * inserted in r2 (in order), so not
				 * reverse ordered anymore */
				r2->trevsorted = false;
				if (nl > 1) {
					/* multiple values in l match
					 * multiple values in r, so an
					 * ordered sequence will be
					 * inserted multiple times in
					 * r2, so r2 is not ordered
					 * anymore */
					r2->tsorted = false;
				}
			}
		}
		if (lscan == 0) {
			/* deduce relative positions of r matches for
			 * this and previous value in v */
			if (prev && r2) {
				/* keyness of r2 can only be assured
				 * as long as matched values are
				 * ordered */
				int ord = rordering * cmp(prev, v ? v : nil);
				if (ord < 0) {
					/* previous value in l was
					 * less than current */
					r2->trevsorted = false;
					r2->tkey &= r2->tsorted;
				} else if (ord > 0) {
					/* previous value was
					 * greater */
					r2->tsorted = false;
					r2->tkey &= r2->trevsorted;
				} else {
					/* value can be equal if
					 * intervening values in l
					 * didn't match anything; if
					 * multiple values match in r,
					 * r2 won't be sorted */
					r2->tkey = false;
					if (nr > 1) {
						r2->tsorted = false;
						r2->trevsorted = false;
					}
				}
			}
			prev = v ? v : nil;
		}
		if (BATcount(r1) > 0) {
			/* a new, higher value will be inserted into
			 * r1, so r1 is not reverse ordered anymore */
			r1->trevsorted = false;
			if (r2) {
				/* depending on whether l and r are
				 * ordered the same or not, a new
				 * higher or lower value will be added
				 * to r2 */
				if (equal_order)
					r2->trevsorted = false;
				else {
					r2->tsorted = false;
					r2->tseqbase = oid_nil;
				}
			}
		}

		/* insert values: first the left output */
		BUN nladded = 0;
		for (i = 0; i < nl; i++) {
			lv = canditer_next(lci);
			if (mlci == NULL || canditer_contains(mlci, lv)) {
				nladded++;
				for (j = 0; j < nr; j++)
					APPEND(r1, lv);
			}
		}
		nl = nladded;
		/* then the right output, various different ways of
		 * doing it */
		if (r2) {
			if (insert_nil) {
				for (i = 0; i < nl; i++) {
					for (j = 0; j < nr; j++) {
						APPEND(r2, oid_nil);
					}
				}
			} else if (v == NULL && manti) {
				struct canditer ci = *rci; /* work on copy */
				for (i = 0; i < nl; i++) {
					canditer_reset(&ci);
					for (j = 0; j < nr; j++) {
						APPEND(r2, canditer_next(&ci));
					}
				}
			} else if (equal_order) {
				struct canditer ci = *rci; /* work on copy */
				if (r2->batCount > 0 &&
				    BATtdense(r2) &&
				    ((oid *) r2->theap->base)[r2->batCount - 1] + 1 != canditer_idx(&ci, ci.next - nr))
					r2->tseqbase = oid_nil;
				for (i = 0; i < nl; i++) {
					canditer_setidx(&ci, ci.next - nr);
					for (j = 0; j < nr; j++) {
						APPEND(r2, canditer_next(&ci));
					}
				}
			} else {
				if (r2->batCount > 0 &&
				    BATtdense(r2) &&
				    ((oid *) r2->theap->base)[r2->batCount - 1] + 1 != canditer_peek(rci))
					r2->tseqbase = oid_nil;
				for (i = 0; i < nl; i++) {
					struct canditer ci = *rci; /* work on copy */
					for (j = 0; j < nr; j++) {
						APPEND(r2, canditer_next(&ci));
					}
				}
			}
		}
		/* finally the mark output */
		if (r3) {
			if (insert_nil || manti) {
				r3->tnil |= mark == bit_nil;
				for (i = 0; i < nl; i++) {
					for (j = 0; j < nr; j++) {
						((bit *) r3->theap->base)[r3->batCount++] = mark;
					}
				}
			} else {
				for (i = 0; i < nl; i++) {
					for (j = 0; j < nr; j++) {
						((bit *) r3->theap->base)[r3->batCount++] = 1;
					}
				}
			}
		}
	}
	/* also set other bits of heap to correct value to indicate size */
	BATsetcount(r1, BATcount(r1));
	r1->tseqbase = oid_nil;
	if (r1->tkey)
		r1 = virtualize(r1);
	if (r2) {
		BATsetcount(r2, BATcount(r2));
		assert(BATcount(r1) == BATcount(r2));
		r2->tseqbase = oid_nil;
		if (BATcount(r2) <= 1) {
			r2->tkey = true;
			r2 = virtualize(r2);
		}
	}
	if (r3) {
		BATsetcount(r3, BATcount(r3));
		assert(BATcount(r1) == BATcount(r3));
		r3->tseqbase = oid_nil;
		r3->tnonil = !r3->tnil;
		if (BATcount(r3) <= 1) {
			r3->tkey = true;
			r3->tsorted = true;
			r3->trevsorted = true;
		}
	}
	TRC_DEBUG(ALGO, "l=" ALGOBATFMT ","
		  "r=" ALGOBATFMT ",sl=" ALGOOPTBATFMT ","
		  "sr=" ALGOOPTBATFMT ","
		  "nil_on_miss=%s,semi=%s,only_misses=%s,not_in=%s;%s %s "
		  "-> " ALGOBATFMT "," ALGOOPTBATFMT " (" LLFMT "usec)\n",
		  ALGOBATIPAR(li), ALGOBATIPAR(ri),
		  ALGOOPTBATPAR(lci->s), ALGOOPTBATPAR(rci->s),
		  nil_on_miss ? "true" : "false",
		  semi ? "true" : "false",
		  only_misses ? "true" : "false",
		  not_in ? "true" : "false",
		  swapped ? " swapped" : "", reason,
		  ALGOBATPAR(r1), ALGOOPTBATPAR(r2),
		  GDKusec() - t0);

	return GDK_SUCCEED;

  bailout:
	BBPreclaim(r1);
	BBPreclaim(r2);
	BBPreclaim(r3);
	return GDK_FAIL;
}

#define HASHLOOPBODY(mark)						\
	do {								\
		if (nr >= 1 && max_one) {				\
			GDKerror("more than one match");		\
			goto bailout;					\
		}							\
		if (maybeextend(r1, r2, r3, 1, lci->next, lci->ncand, maxsize) != GDK_SUCCEED) \
			goto bailout;					\
		APPEND(r1, lo);						\
		if (r2)							\
			APPEND(r2, ro);					\
		if (r3)							\
			((bit *) r3->theap->base)[r3->batCount++] = (mark); \
		nr++;							\
		seen_match |= (mark) == 1;				\
	} while (false)

static gdk_return
vkeyjoin(BAT **r1p, BAT **r2p, BAT **r3p, BATiter *li, BATiter *ri,
	 struct canditer *restrict lci, struct canditer *restrict rci,
	 bool nil_matches, bool nil_on_miss, bool semi, bool only_misses,
	 bool not_in, bool max_one, bool min_one,
	 BUN estimate, lng t0, bool swapped, bool hash_cand, uint8_t manti,
	 const char *reason)
{
	BAT *r1 = NULL;
	BAT *r2 = NULL;
	BAT *r3 = NULL;
	bool locked = false;

	assert(li->vh);
	assert(ri->vh);
	assert(li->vh->parentid == ri->vh->parentid);

	size_t counter = 0;
	QryCtx *qry_ctx = MT_thread_get_qry_ctx();

	Hash *hsh;
	bool hashash;
	if (!hash_cand && ri->ustr &&
	    ((hashash = BATcheckhash(ri->b)) ||
	     (ri->b->batRole == PERSISTENT && BAThash(ri->b) == GDK_SUCCEED))) {
		MT_thread_setalgorithm(swapped ? hashash ? "vkeyjoin using existing hash (swapped)" : "vkeyjoin using new hash (swapped)" : hashash ? "vkeyjoin using existing hash" : "vkeyjoin using new hash", __func__);
		TRC_DEBUG(ALGO, ALGOBATFMT ": %s hash%s",
			  ALGOBATIPAR(ri),
			  hashash ? "using existing" : "creating new",
			  swapped ? " (swapped)" : "");
		MT_rwlock_rdlock(&ri->b->thashlock);
		hsh = ri->b->thash;
		locked = true;
	} else {
		char ext[32];
		MT_thread_setalgorithm(swapped ? "vkeyjoin using candidate hash (swapped)" : "vkeyjoin using candidate hash", __func__);
		TRC_DEBUG(ALGO, ALGOBATFMT ": creating "
			  "hash for candidate list " ALGOOPTBATFMT "%s%s\n",
			  ALGOBATIPAR(ri), ALGOOPTBATPAR(rci->s),
			  ri->b->thash ? " ignoring existing hash" : "",
			  swapped ? " (swapped)" : "");
		if (snprintf(ext, sizeof(ext), "thshjn%x",
			     (unsigned) MT_getpid()) >= (int) sizeof(ext))
			return GDK_FAIL;
		hsh = BAThash_impl(ri, rci, true, ext, 0);
		if (hsh == NULL)
			return GDK_FAIL;
	}

	bit defmark = 0;
	if ((not_in || r3p) && !ri->nonil) {
		BUN rb;
		HASHloop_var_t(ri, hsh, rb, &(var_t){0}) {
			if (r3p) {
				defmark = bit_nil;
				break;
			}
			if (locked) {
				MT_rwlock_rdunlock(&ri->b->thashlock);
			} else {
				HEAPfree(&hsh->heaplink, true);
				HEAPfree(&hsh->heapbckt, true);
				GDKfree(hsh);
			}
			return nomatch(r1p, r2p, r3p, li, ri, lci,
				       bit_nil, false, false, manti,
				       __func__, t0);
		}
	}

	BUN maxsize = joininitresults(r1p, r2p, r3p, lci->ncand, rci->ncand,
				      li->key, ri->key, semi | max_one,
				      nil_on_miss, only_misses, min_one, manti,
				      estimate);
	if (maxsize == BUN_NONE) {
		goto bailout;
	}

	/* from here on, semi is used to bail out early from the
	 * collision lists; if right is key, it's effectively a
	 * semi-join, and max_one is automatically satisfied; otherwise,
	 * we need to continue looking if max_one is specified to make
	 * sure there is only one match */
	if (ri->key)
		semi = true;
	else if (max_one)
		semi = false;

	r1 = *r1p;
	r2 = r2p ? *r2p : NULL;
	r3 = r3p ? *r3p : NULL;

	/* basic properties will be adjusted if necessary later on,
	 * they were initially set by joininitresults() */

	if (r2) {
		r2->tkey = li->key;
		/* r2 is not likely to be sorted (although it is
		 * certainly possible) */
		r2->tsorted = false;
		r2->trevsorted = false;
		r2->tseqbase = oid_nil;
	}

	if (lci->tpe != cand_dense)
		r1->tseqbase = oid_nil;

	bool lskipped = false;
	oid rseq = ri->hseq;
	while (lci->next < lci->ncand) {
		GDK_CHECK_TIMEOUT(qry_ctx, counter, GOTO_LABEL_TIMEOUT_HANDLER(bailout, qry_ctx));
		oid lo = canditer_next(lci);
		var_t v = VarHeapVal(li->base, lo - li->hseq, li->width);
		BUN nr = 0;
		bit mark = defmark;
		bool seen_match = false;
		if ((!nil_matches || not_in) && v == 0) {
			/* no match */
			if (not_in) {
				lskipped = BATcount(r1) > 0;
				continue;
			}
			mark = bit_nil;
		} else if (manti && v == 0) {
			canditer_reset(rci);
			if (maybeextend(r1, r2, r3, rci->ncand,
					lci->next, lci->ncand,
					maxsize) != GDK_SUCCEED)
				goto bailout;
			oid ro;
			while ((ro = canditer_next(rci)) != oid_nil) {
				APPEND(r1, lo);
				APPEND(r2, ro);
				((bit *) r3->theap->base)[r3->batCount++] = bit_nil;
			}
			continue;
		} else {
			for (BUN rb = HASHget(hsh, HASHprobe(hsh, &v));
			     rb != BUN_NONE;
			     rb = HASHgetlink(hsh, rb)) {
				oid ro;
				if (v == VarHeapVal(ri->base, rb, ri->width) &&
				    canditer_contains(rci, ro = (oid) (rb + rseq))) {
					if (only_misses) {
						nr++;
						break;
					}
					HASHLOOPBODY(1);
					if (semi)
						break;
				}
			}
			if (manti) {
				for (BUN rb = HASHget(hsh, HASHprobe(hsh, &(var_t){0}));
				     rb != BUN_NONE;
				     rb = HASHgetlink(hsh, rb)) {
					oid ro;
					if (VarHeapVal(ri->base, rb, ri->width) == 0 &&
					    canditer_contains(rci, ro = (oid) (rb + rseq))) {
						HASHLOOPBODY(bit_nil);
					}
				}
			}
		}
		if (!seen_match) {
			if (manti == 2) {
				if (maybeextend(r1, r2, r3, 1, lci->next, lci->ncand, maxsize) != GDK_SUCCEED)
					goto bailout;
				APPEND(r1, lo);
				r2->tnil = true;
				r2->tnonil = false;
				r2->tkey = false;
				APPEND(r2, oid_nil);
				((bit *) r3->theap->base)[r3->batCount++] = 0;
			} else if (only_misses) {
				nr = 1;
				if (maybeextend(r1, r2, r3, 1, lci->next, lci->ncand, maxsize) != GDK_SUCCEED)
					goto bailout;
				APPEND(r1, lo);
				if (lskipped)
					r1->tseqbase = oid_nil;
			} else if (nil_on_miss) {
				nr = 1;
				if (maybeextend(r1, r2, r3, 1, lci->next, lci->ncand, maxsize) != GDK_SUCCEED)
					goto bailout;
				APPEND(r1, lo);
				if (r2) {
					r2->tnil = true;
					r2->tnonil = false;
					r2->tkey = false;
					APPEND(r2, oid_nil);
				}
				if (r3) {
					r3->tnil |= mark == bit_nil;
					((bit *) r3->theap->base)[r3->batCount++] = mark;
				}
			} else if (min_one) {
				GDKerror("not enough matches");
				goto bailout;
			} else {
				lskipped = BATcount(r1) > 0;
			}
		} else if (only_misses) {
			lskipped = BATcount(r1) > 0;
		} else {
			if (lskipped) {
				/* note, we only get here in an
				 * iteration *after* lskipped was
				 * first set to true, i.e. we did
				 * indeed skip values in l */
				r1->tseqbase = oid_nil;
			}
			if (nr > 1) {
				r1->tkey = false;
				r1->tseqbase = oid_nil;
			}
		}
		if (nr > 0 && BATcount(r1) > nr)
			r1->trevsorted = false;
	}

	if (locked) {
		MT_rwlock_rdunlock(&ri->b->thashlock);
	} else {
		HEAPfree(&hsh->heaplink, true);
		HEAPfree(&hsh->heapbckt, true);
		GDKfree(hsh);
	}

	/* also set other bits of heap to correct value to indicate size */
	BATsetcount(r1, BATcount(r1));
	if (BATcount(r1) <= 1) {
		r1->tsorted = true;
		r1->trevsorted = true;
		r1->tkey = true;
		r1->tseqbase = 0;
	}
	if (r2) {
		BATsetcount(r2, BATcount(r2));
		assert(BATcount(r1) == BATcount(r2));
		if (BATcount(r2) <= 1) {
			r2->tsorted = true;
			r2->trevsorted = true;
			r2->tkey = true;
			r2->tseqbase = 0;
		}
	}
	if (r3) {
		r3->tnonil = !r3->tnil;
		BATsetcount(r3, BATcount(r3));
		assert(BATcount(r1) == BATcount(r3));
	}
	if (BATcount(r1) > 0) {
		if (BATtdense(r1))
			r1->tseqbase = ((oid *) r1->theap->base)[0];
		if (r2 && BATtdense(r2))
			r2->tseqbase = ((oid *) r2->theap->base)[0];
	} else {
		r1->tseqbase = 0;
		if (r2) {
			r2->tseqbase = 0;
		}
	}

	TRC_DEBUG(ALGO, "l=" ALGOBATFMT "," "r=" ALGOBATFMT
		  ",sl=" ALGOOPTBATFMT "," "sr=" ALGOOPTBATFMT ","
		  "nil_matches=%s,nil_on_miss=%s,semi=%s,only_misses=%s,"
		  "not_in=%s,max_one=%s,min_one=%s;%s %s -> " ALGOBATFMT "," ALGOOPTBATFMT
		  " (" LLFMT "usec)\n",
		  ALGOBATIPAR(li), ALGOBATIPAR(ri),
		  ALGOOPTBATPAR(lci->s), ALGOOPTBATPAR(rci->s),
		  nil_matches ? "true" : "false",
		  nil_on_miss ? "true" : "false",
		  semi ? "true" : "false",
		  only_misses ? "true" : "false",
		  not_in ? "true" : "false",
		  max_one ? "true" : "false",
		  min_one ? "true" : "false",
		  swapped ? " swapped" : "", reason,
		  ALGOBATPAR(r1), ALGOOPTBATPAR(r2),
		  GDKusec() - t0);

	return GDK_SUCCEED;

  bailout:
	if (locked) {
		MT_rwlock_rdunlock(&ri->b->thashlock);
	} else {
		HEAPfree(&hsh->heaplink, true);
		HEAPfree(&hsh->heapbckt, true);
		GDKfree(hsh);
	}
	BBPreclaim(r1);
	BBPreclaim(r2);
	BBPreclaim(r3);
	return GDK_FAIL;
}

#define HASHJOIN(TYPE)							\
	do {								\
		TYPE *rvals = ri->base;					\
		TYPE *lvals = li->base;					\
		TYPE v;							\
		while (lci->next < lci->ncand) {			\
			GDK_CHECK_TIMEOUT(qry_ctx, counter, GOTO_LABEL_TIMEOUT_HANDLER(bailout, qry_ctx)); \
			lo = canditer_next(lci);			\
			v = lvals[lo - li->hseq];			\
			nr = 0;						\
			bit mark = defmark;				\
			bool seen_match = false;			\
			if (manti && is_##TYPE##_nil(v)) {		\
				canditer_reset(rci);			\
				if (maybeextend(r1, r2, r3, rci->ncand, \
						lci->next, lci->ncand,	\
						maxsize) != GDK_SUCCEED) \
					goto bailout;			\
				while ((ro = canditer_next(rci)) != oid_nil) { \
					APPEND(r1, lo);			\
					APPEND(r2, ro);			\
					((bit *) r3->theap->base)[r3->batCount++] = bit_nil; \
				}					\
				continue;				\
			} else if ((!nil_matches || not_in) && is_##TYPE##_nil(v)) { \
				/* no match */				\
				if (not_in) {				\
					lskipped = BATcount(r1) > 0;	\
					continue;			\
				}					\
				mark = bit_nil;				\
			} else if (hash_cand) {				\
				/* private hash: no locks */		\
				for (rb = HASHget(hsh, hash_##TYPE(hsh, &v)); \
				     rb != BUN_NONE;			\
				     rb = HASHgetlink(hsh, rb)) {	\
					ro = canditer_idx(rci, rb);	\
					if (!is_##TYPE##_eq(v, rvals[ro - ri->hseq])) \
						continue;		\
					if (only_misses) {		\
						nr++;			\
						break;			\
					}				\
					HASHLOOPBODY(1);		\
					if (semi)			\
						break;			\
				}					\
				if (manti) {				\
					for (rb = HASHget(hsh, hash_##TYPE(hsh, nil)); \
					     rb != BUN_NONE;		\
					     rb = HASHgetlink(hsh, rb)) { \
						ro = canditer_idx(rci, rb); \
						if (is_##TYPE##_nil(rvals[ro - ri->hseq])) \
							HASHLOOPBODY(bit_nil); \
					}				\
				}					\
			} else if (rci->tpe != cand_dense) {		\
				for (rb = HASHget(hsh, hash_##TYPE(hsh, &v)); \
				     rb != BUN_NONE;			\
				     rb = HASHgetlink(hsh, rb)) {	\
					if (rb >= rl && rb < rh &&	\
					    is_##TYPE##_eq(v, rvals[rb]) && \
					    canditer_contains(rci, ro = (oid) (rb - roff + rseq))) { \
						if (only_misses) {	\
							nr++;		\
							break;		\
						}			\
						HASHLOOPBODY(1);	\
						if (semi)		\
							break;		\
					}				\
				}					\
				if (manti) {				\
					for (rb = HASHget(hsh, hash_##TYPE(hsh, nil)); \
					     rb != BUN_NONE;		\
					     rb = HASHgetlink(hsh, rb)) { \
						if (rb >= rl && rb < rh && \
						    is_##TYPE##_nil(rvals[rb]) && \
						    canditer_contains(rci, ro = (oid) (rb - roff + rseq))) { \
							HASHLOOPBODY(bit_nil); \
						}			\
					}				\
				}					\
			} else {					\
				for (rb = HASHget(hsh, hash_##TYPE(hsh, &v)); \
				     rb != BUN_NONE;			\
				     rb = HASHgetlink(hsh, rb)) {	\
					if (rb >= rl && rb < rh &&	\
					    is_##TYPE##_eq(v, rvals[rb])) { \
						if (only_misses) {	\
							nr++;		\
							break;		\
						}			\
						ro = (oid) (rb - roff + rseq); \
						HASHLOOPBODY(1);	\
						if (semi)		\
							break;		\
					}				\
				}					\
				if (manti) {				\
					for (rb = HASHget(hsh, hash_##TYPE(hsh, nil)); \
					     rb != BUN_NONE;		\
					     rb = HASHgetlink(hsh, rb)) { \
						if (rb >= rl && rb < rh && \
						    is_##TYPE##_nil(rvals[rb])) { \
							ro = (oid) (rb - roff + rseq); \
							HASHLOOPBODY(bit_nil); \
						}			\
					}				\
				}					\
			}						\
			if (!seen_match) {				\
				if (manti == 2) {			\
					if (maybeextend(r1, r2, r3, 1, lci->next, lci->ncand, maxsize) != GDK_SUCCEED) \
						goto bailout;		\
					APPEND(r1, lo);			\
					r2->tnil = true;		\
					r2->tnonil = false;		\
					r2->tkey = false;		\
					APPEND(r2, oid_nil);		\
					((bit *) r3->theap->base)[r3->batCount++] = 0; \
				} else if (only_misses) {		\
					nr = 1;				\
					if (maybeextend(r1, r2, r3, 1, lci->next, lci->ncand, maxsize) != GDK_SUCCEED) \
						goto bailout;		\
					APPEND(r1, lo);			\
					if (lskipped)			\
						r1->tseqbase = oid_nil;	\
				} else if (nil_on_miss) {		\
					nr = 1;				\
					if (maybeextend(r1, r2, r3, 1, lci->next, lci->ncand, maxsize) != GDK_SUCCEED) \
						goto bailout;		\
					APPEND(r1, lo);			\
					if (r2) {			\
						r2->tnil = true;	\
						r2->tnonil = false;	\
						r2->tkey = false;	\
						APPEND(r2, oid_nil);	\
					}				\
					if (r3) {			\
						r3->tnil |= mark == bit_nil; \
						((bit *) r3->theap->base)[r3->batCount++] = mark; \
					}				\
				} else if (min_one) {			\
					GDKerror("not enough matches");	\
					goto bailout;			\
				} else {				\
					lskipped = BATcount(r1) > 0;	\
				}					\
			} else if (only_misses) {			\
				lskipped = BATcount(r1) > 0;		\
			} else {					\
				if (lskipped) {				\
					/* note, we only get here in an	\
					 * iteration *after* lskipped was \
					 * first set to true, i.e. we did \
					 * indeed skip values in l */	\
					r1->tseqbase = oid_nil;		\
				}					\
				if (nr > 1) {				\
					r1->tkey = false;		\
					r1->tseqbase = oid_nil;		\
				}					\
			}						\
			if (nr > 0 && BATcount(r1) > nr)		\
				r1->trevsorted = false;			\
		}							\
	} while (0)

/* Implementation of join using a hash lookup of values in the right
 * column. */
static gdk_return
hashjoin(BAT **r1p, BAT **r2p, BAT **r3p, BATiter *li, BATiter *ri,
	 struct canditer *restrict lci, struct canditer *restrict rci,
	 bool nil_matches, bool nil_on_miss, bool semi, bool only_misses,
	 bool not_in, bool max_one, bool min_one,
	 BUN estimate, lng t0, bool swapped,
	 bool hash, bool phash, bool hash_cand, uint8_t manti,
	 const char *reason)
{
	oid lo, ro;
	BUN rb, roff = 0;
	/* rl, rh: lower and higher bounds for BUN values in hash table */
	BUN rl, rh;
	oid rseq;
	BUN nr;
	const char *lvals;
	const char *lvars;
	var_t off;
	int (*cmp)(const void *, const void *) = ATOMcompare(li->type);
	bool (*eq)(const void *, const void *) = ATOMequal(li->type);
	oid lval = oid_nil;	/* hold value if l is dense */
	const void *v = &lval;
	bool lskipped = false;	/* whether we skipped values in l */
	Hash *restrict hsh = NULL;
	bool locked = false;
	bool ulocked = false;
	BUN maxsize;
	BAT *ustr = NULL;
	BATiter ustri = {0};
	BAT *r1 = NULL;
	BAT *r2 = NULL;
	BAT *r3 = NULL;
	BAT *b = NULL;

	assert(ATOMtype(li->type) == ATOMtype(ri->type));

	size_t counter = 0;
	QryCtx *qry_ctx = MT_thread_get_qry_ctx();

	int t = ATOMbasetype(ri->type);
	if (BATtvoidbi(ri) || BATtvoidbi(li))
		t = TYPE_void;

	lvals = (const char *) li->base;
	if (li->vh && li->type) {
		assert(ri->vh && ri->type);
		lvars = li->vh->base;
	} else {
		assert(ri->vh == NULL);
		lvars = NULL;
	}
	/* offset to convert BUN to OID for value in right column */
	rseq = ri->hseq;

	rl = rci->seq - ri->hseq;
	rh = canditer_last(rci) + 1 - ri->hseq;
	if (hash_cand) {
		/* we need to create a hash on r specific for the
		 * candidate list */
		char ext[32];
		MT_thread_setalgorithm(swapped ? "hashjoin using candidate hash (swapped)" : "hashjoin using candidate hash", __func__);
		TRC_DEBUG(ALGO, ALGOBATFMT ": creating "
			  "hash for candidate list " ALGOOPTBATFMT "%s%s\n",
			  ALGOBATIPAR(ri), ALGOOPTBATPAR(rci->s),
			  ri->b->thash ? " ignoring existing hash" : "",
			  swapped ? " (swapped)" : "");
		if (snprintf(ext, sizeof(ext), "thshjn%x",
			     (unsigned) MT_getpid()) >= (int) sizeof(ext))
			goto bailout;
		hsh = BAThash_impl(ri, rci, false, ext, 0);
		if (hsh == NULL)
			goto bailout;
	} else if (ri->ustr) {
		/* we use a hash on r */
		MT_thread_setalgorithm(swapped ? "hashjoin using ustr hash (swapped)" : "hashjoin using ustr hash", __func__);
		TRC_DEBUG(ALGO, ALGOBATFMT ": ustr hash%s\n",
			  ALGOBATIPAR(ri),
			  swapped ? " (swapped)" : "");
		if (BAThash(ri->b) != GDK_SUCCEED)
			goto bailout;
		MT_rwlock_rdlock(&ri->b->thashlock);
		hsh = ri->b->thash;
		locked = true;
		ustr = BBP_desc(ri->ustr);
		ustri = bat_iterator(ustr);
		if (BAThash(ustr) != GDK_SUCCEED)
			goto bailout;
		eq = ATOMequal(TYPE_oid);
	} else if (phash) {
		/* there is a hash on the parent which we should use */
		MT_thread_setalgorithm(swapped ? "hashjoin using parent hash (swapped)" : "hashjoin using parent hash", __func__);
		b = BATdescriptor(VIEWtparentbi(ri));
		if (b == NULL)
			goto bailout;
		TRC_DEBUG(ALGO, "%s: using "
			  "parent(" ALGOBATFMT ") for hash%s\n",
			  BATgetId(ri->b), ALGOBATPAR(b),
			  swapped ? " (swapped)" : "");
		roff = ri->baseoff - b->tbaseoff;
		rl += roff;
		rh += roff;
		bat_iterator_end(ri);
		*ri = bat_iterator(b);
		MT_rwlock_rdlock(&b->thashlock);
		hsh = b->thash;
		locked = true;
	} else if (hash) {
		/* there is a hash on r which we should use */
		MT_thread_setalgorithm(swapped ? "hashjoin using existing hash (swapped)" : "hashjoin using existing hash", __func__);
		MT_rwlock_rdlock(&ri->b->thashlock);
		hsh = ri->b->thash;
		locked = true;
		TRC_DEBUG(ALGO, ALGOBATFMT ": using "
			  "existing hash%s\n",
			  ALGOBATIPAR(ri),
			  swapped ? " (swapped)" : "");
	} else if (BATtdensebi(ri)) {
		/* no hash, just dense lookup */
		MT_thread_setalgorithm(swapped ? "hashjoin on dense (swapped)" : "hashjoin on dense", __func__);
	} else {
		/* we need to create a hash on r */
		MT_thread_setalgorithm(swapped ? "hashjoin using new hash (swapped)" : "hashjoin using new hash", __func__);
		TRC_DEBUG(ALGO, ALGOBATFMT ": creating hash%s\n",
			  ALGOBATIPAR(ri),
			  swapped ? " (swapped)" : "");
		if (BAThash(ri->b) != GDK_SUCCEED)
			goto bailout;
		MT_rwlock_rdlock(&ri->b->thashlock);
		hsh = ri->b->thash;
		locked = true;
	}
	const void *nil = ustr ? &(var_t){0} : ATOMnilptr(li->type);

	if (locked && hsh == NULL) {
		GDKerror("Hash disappeared for "ALGOBATFMT"\n",
			 ALGOBATIPAR(ri));
		goto bailout;
	}
	assert(hsh != NULL || BATtdensebi(ri));
	if (hsh) {
		TRC_DEBUG(ALGO, "hash for " ALGOBATFMT ": nbucket " BUNFMT ", nunique " BUNFMT ", nheads " BUNFMT "\n", ALGOBATIPAR(ri), hsh->nbucket, hsh->nunique, hsh->nheads);
	}

	bit defmark = 0;
	if ((not_in || r3p) && !ri->nonil) {
		/* check whether there is a nil on the right, since if
		 * so, we should return an empty result if not_in is
		 * set, or use a NIL mark for non-matches if r3p is
		 * set */
		if (hash_cand) {
			assert(ustr == NULL);
			for (rb = HASHget(hsh, HASHprobe(hsh, nil));
			     rb != BUN_NONE;
			     rb = HASHgetlink(hsh, rb)) {
				ro = canditer_idx(rci, rb);
				if ((*eq)(nil, BUNtail(ri, ro - ri->hseq))) {
					assert(!locked);
					if (r3p) {
						defmark = bit_nil;
						break;
					}
					HEAPfree(&hsh->heaplink, true);
					HEAPfree(&hsh->heapbckt, true);
					GDKfree(hsh);
					BBPreclaim(b);
					return nomatch(r1p, r2p, r3p, li, ri,
						       lci, bit_nil, false,
						       false, manti,
						       __func__, t0);
				}
			}
		} else if (ustr) {
			assert(locked);
			for (rb = HASHget(hsh, HASHprobe(hsh, &(var_t){0}));
			     rb != BUN_NONE;
			     rb = HASHgetlink(hsh, rb)) {
				if (rb >= rl && rb < rh &&
				    VarHeapVal(ri->base, rb, ri->width) == 0) {
					if (r3p) {
						defmark = bit_nil;
						break;
					}
					MT_rwlock_rdunlock(&ri->b->thashlock);
					BBPreclaim(b);
					if (ustr) {
						bat_iterator_end(&ustri);
					}
					return nomatch(r1p, r2p, r3p, li, ri,
						       lci, bit_nil, false,
						       false, manti,
						       __func__, t0);
				}
			}
		} else if (!BATtdensebi(ri)) {
			for (rb = HASHget(hsh, HASHprobe(hsh, nil));
			     rb != BUN_NONE;
			     rb = HASHgetlink(hsh, rb)) {
				if (rb >= rl && rb < rh &&
				    (cmp == NULL ||
				     (*eq)(nil, BUNtail(ri, rb)))) {
					if (r3p) {
						defmark = bit_nil;
						break;
					}
					if (locked)
						MT_rwlock_rdunlock(&ri->b->thashlock);
					BBPreclaim(b);
					if (ustr) {
						bat_iterator_end(&ustri);
					}
					return nomatch(r1p, r2p, r3p, li, ri,
						       lci, bit_nil, false,
						       false, manti,
						       __func__, t0);
				}
			}
		}
	}

	maxsize = joininitresults(r1p, r2p, r3p, lci->ncand, rci->ncand,
				  li->key, ri->key, semi | max_one,
				  nil_on_miss, only_misses, min_one, manti,
				  estimate);
	if (maxsize == BUN_NONE) {
		goto bailout;
	}

	/* from here on, semi is used to bail out early from the
	 * collision lists; if right is key, it's effectively a
	 * semi-join, and max_one is automatically satisfied; otherwise,
	 * we need to continue looking if max_one is specified to make
	 * sure there is only one match */
	if (ri->key)
		semi = true;
	else if (max_one)
		semi = false;

	r1 = *r1p;
	r2 = r2p ? *r2p : NULL;
	r3 = r3p ? *r3p : NULL;

	/* basic properties will be adjusted if necessary later on,
	 * they were initially set by joininitresults() */

	if (r2) {
		r2->tkey = li->key;
		/* r2 is not likely to be sorted (although it is
		 * certainly possible) */
		r2->tsorted = false;
		r2->trevsorted = false;
		r2->tseqbase = oid_nil;
	}

	if (lci->tpe != cand_dense)
		r1->tseqbase = oid_nil;


	switch (t) {
	case TYPE_int:
		HASHJOIN(int);
		break;
	case TYPE_lng:
		HASHJOIN(lng);
		break;
	case TYPE_uuid:
		HASHJOIN(uuid);
		break;
	default:
		if (ustr) {
			MT_rwlock_rdlock(&ustr->thashlock);
			ulocked = true;
		}
		while (lci->next < lci->ncand) {
			GDK_CHECK_TIMEOUT(qry_ctx, counter,
					GOTO_LABEL_TIMEOUT_HANDLER(bailout, qry_ctx));
			bool seen_match = false;
			lo = canditer_next(lci);
			if (BATtdensebi(li))
				lval = lo - li->hseq + li->tseq;
			else if (li->type != TYPE_void)
				v = VALUE(l, lo - li->hseq);
			if (ustr) {
				rb = BUN_NONE;
				HASHloop_str(&ustri, ustr->thash, rb, v)
					break;
				if (rb == BUN_NONE)
					v = NULL;
				else {
					off = VarHeapVal(ustri.base, rb, ustri.width);
					v = &off;
				}
			}
			nr = 0;
			bit mark = defmark;
			if (v == NULL) {
				/* value did not occur in ustr bat
				 * (value is also not nil since nil has
				 * offset 0 and does occur) */
				;
			} else if (manti && eq(v, nil)) {
				canditer_reset(rci);
				if (maybeextend(r1, r2, r3, rci->ncand,
						lci->next, lci->ncand,
						maxsize) != GDK_SUCCEED)
					goto bailout;
				while ((ro = canditer_next(rci)) != oid_nil) {
					APPEND(r1, lo);
					APPEND(r2, ro);
					((bit *) r3->theap->base)[r3->batCount++] = bit_nil;
				}
				continue;
			} else if ((!nil_matches || not_in) && eq(v, nil)) {
				/* no match */
				if (not_in) {
					lskipped = BATcount(r1) > 0;
					continue;
				}
				mark = bit_nil;
			} else if (hash_cand) {
				assert(ustr == NULL);
				for (rb = HASHget(hsh, HASHprobe(hsh, v));
				     rb != BUN_NONE;
				     rb = HASHgetlink(hsh, rb)) {
					ro = canditer_idx(rci, rb);
					if (!(*eq)(v, BUNtail(ri, ro - ri->hseq)))
						continue;
					if (only_misses) {
						nr++;
						break;
					}
					HASHLOOPBODY(1);
					if (semi)
						break;
				}
				if (manti) {
					for (rb = HASHget(hsh, HASHprobe(hsh, nil));
					     rb != BUN_NONE;
					     rb = HASHgetlink(hsh, rb)) {
						ro = canditer_idx(rci, rb);
						if ((*eq)(nil, BUNtail(ri, ro - ri->hseq)))
							HASHLOOPBODY(bit_nil);
					}
				}
			} else if (hsh == NULL) {
				assert(BATtdensebi(ri));
				ro = *(const oid *) v;
				if (ro >= ri->tseq &&
				    ro < ri->tseq + ri->count) {
					ro -= ri->tseq;
					ro += rseq;
					if (canditer_contains(rci, ro)) {
						if (only_misses) {
							nr++;
							break;
						}
						HASHLOOPBODY(1);
					}
				}
				/* r is dense, so there are no nils to
				 * match for manti */
			} else if (rci->tpe != cand_dense) {
				for (rb = HASHget(hsh, HASHprobe(hsh, v));
				     rb != BUN_NONE;
				     rb = HASHgetlink(hsh, rb)) {
					if (rb >= rl && rb < rh &&
					    (ustr ?
					     off == VarHeapVal(ri->base, rb, ri->width)
					     : (*eq)(v, BUNtail(ri, rb))) &&
					    canditer_contains(rci, ro = (oid) (rb - roff + rseq))) {
						if (only_misses) {
							nr++;
							break;
						}
						HASHLOOPBODY(1);
						if (semi)
							break;
					}
				}
				if (manti) {
					for (rb = HASHget(hsh, HASHprobe(hsh, nil));
					     rb != BUN_NONE;
					     rb = HASHgetlink(hsh, rb)) {
						if (rb >= rl && rb < rh &&
						    (ustr ?
						     VarHeapVal(ri->base, rb, ri->width) == 0
						     : (*eq)(nil, BUNtail(ri, rb))) &&
						    canditer_contains(rci, ro = (oid) (rb - roff + rseq))) {
							HASHLOOPBODY(bit_nil);
						}
					}
				}
			} else {
				for (rb = HASHget(hsh, HASHprobe(hsh, v));
				     rb != BUN_NONE;
				     rb = HASHgetlink(hsh, rb)) {
					if (rb >= rl && rb < rh &&
					    (ustr ?
					     off == VarHeapVal(ri->base, rb, ri->width)
					     : (*eq)(v, BUNtail(ri, rb)))) {
						if (only_misses) {
							nr++;
							break;
						}
						ro = (oid) (rb - roff + rseq);
						HASHLOOPBODY(1);
						if (semi)
							break;
					}
				}
				if (manti) {
					for (rb = HASHget(hsh, HASHprobe(hsh, nil));
					     rb != BUN_NONE;
					     rb = HASHgetlink(hsh, rb)) {
						if (rb >= rl && rb < rh &&
						    (ustr ?
						     VarHeapVal(ri->base, rb, ri->width) == 0
						     : (*eq)(nil, BUNtail(ri, rb)))) {
							ro = (oid) (rb - roff + rseq);
							HASHLOOPBODY(bit_nil);
						}
					}
				}
			}
			if (!seen_match) {
				if (manti == 2) {
					if (maybeextend(r1, r2, r3, 1, lci->next, lci->ncand, maxsize) != GDK_SUCCEED)
						goto bailout;
					APPEND(r1, lo);
					r2->tnil = true;
					r2->tnonil = false;
					r2->tkey = false;
					APPEND(r2, oid_nil);
					((bit *) r3->theap->base)[r3->batCount++] = 0;
				} else if (only_misses) {
					nr = 1;
					if (maybeextend(r1, r2, r3, 1, lci->next, lci->ncand, maxsize) != GDK_SUCCEED)
						goto bailout;
					APPEND(r1, lo);
					if (lskipped)
						r1->tseqbase = oid_nil;
				} else if (nil_on_miss) {
					nr = 1;
					if (maybeextend(r1, r2, r3, 1, lci->next, lci->ncand, maxsize) != GDK_SUCCEED)
						goto bailout;
					APPEND(r1, lo);
					if (r2) {
						r2->tnil = true;
						r2->tnonil = false;
						r2->tkey = false;
						APPEND(r2, oid_nil);
					}
					if (r3) {
						r3->tnil |= mark == bit_nil;
						((bit *) r3->theap->base)[r3->batCount++] = mark;
					}
				} else if (min_one) {
					GDKerror("not enough matches");
					goto bailout;
				} else {
					lskipped = BATcount(r1) > 0;
				}
			} else if (only_misses) {
				lskipped = BATcount(r1) > 0;
			} else {
				if (lskipped) {
					/* note, we only get here in an
					 * iteration *after* lskipped was
					 * first set to true, i.e. we did
					 * indeed skip values in l */
					r1->tseqbase = oid_nil;
				}
				if (nr > 1) {
					r1->tkey = false;
					r1->tseqbase = oid_nil;
				}
			}
			if (nr > 0 && BATcount(r1) > nr)
				r1->trevsorted = false;
		}
		if (ustr) {
			MT_rwlock_rdunlock(&ustr->thashlock);
			ulocked = false;
		}
		break;
	}
	if (locked) {
		locked = false;
		MT_rwlock_rdunlock(&ri->b->thashlock);
	}

	if (hash_cand) {
		HEAPfree(&hsh->heaplink, true);
		HEAPfree(&hsh->heapbckt, true);
		GDKfree(hsh);
	}
	/* also set other bits of heap to correct value to indicate size */
	BATsetcount(r1, BATcount(r1));
	if (BATcount(r1) <= 1) {
		r1->tsorted = true;
		r1->trevsorted = true;
		r1->tkey = true;
		r1->tseqbase = 0;
	}
	if (r2) {
		BATsetcount(r2, BATcount(r2));
		assert(BATcount(r1) == BATcount(r2));
		if (BATcount(r2) <= 1) {
			r2->tsorted = true;
			r2->trevsorted = true;
			r2->tkey = true;
			r2->tseqbase = 0;
		}
	}
	if (r3) {
		r3->tnonil = !r3->tnil;
		BATsetcount(r3, BATcount(r3));
		assert(BATcount(r1) == BATcount(r3));
	}
	if (ustr) {
		bat_iterator_end(&ustri);
	}
	if (BATcount(r1) > 0) {
		if (BATtdense(r1))
			r1->tseqbase = ((oid *) r1->theap->base)[0];
		if (r2 && BATtdense(r2))
			r2->tseqbase = ((oid *) r2->theap->base)[0];
	} else {
		r1->tseqbase = 0;
		if (r2) {
			r2->tseqbase = 0;
		}
	}
	TRC_DEBUG(ALGO, "l=" ALGOBATFMT "," "r=" ALGOBATFMT
		  ",sl=" ALGOOPTBATFMT "," "sr=" ALGOOPTBATFMT ","
		  "nil_matches=%s,nil_on_miss=%s,semi=%s,only_misses=%s,"
		  "not_in=%s,max_one=%s,min_one=%s;%s %s -> " ALGOBATFMT "," ALGOOPTBATFMT
		  " (" LLFMT "usec)\n",
		  ALGOBATIPAR(li), ALGOBATIPAR(ri),
		  ALGOOPTBATPAR(lci->s), ALGOOPTBATPAR(rci->s),
		  nil_matches ? "true" : "false",
		  nil_on_miss ? "true" : "false",
		  semi ? "true" : "false",
		  only_misses ? "true" : "false",
		  not_in ? "true" : "false",
		  max_one ? "true" : "false",
		  min_one ? "true" : "false",
		  swapped ? " swapped" : "", reason,
		  ALGOBATPAR(r1), ALGOOPTBATPAR(r2),
		  GDKusec() - t0);

	BBPreclaim(b);
	return GDK_SUCCEED;

  bailout:
	if (ulocked)
		MT_rwlock_rdunlock(&ustr->thashlock);
	if (locked)
		MT_rwlock_rdunlock(&ri->b->thashlock);
	if (hash_cand && hsh) {
		HEAPfree(&hsh->heaplink, true);
		HEAPfree(&hsh->heapbckt, true);
		GDKfree(hsh);
	}
	if (ustr) {
		bat_iterator_end(&ustri);
	}
	BBPreclaim(r1);
	BBPreclaim(r2);
	BBPreclaim(r3);
	BBPreclaim(b);
	return GDK_FAIL;
}

/* Count the number of unique values for the first half and the complete
 * set (the sample s of b) and return the two values in *cnt1 and
 * *cnt2. In case of error, both values are 0. */
static gdk_return
count_unique(BATiter *bi, BAT *s, BUN *cnt1, BUN *cnt2)
{
	struct canditer ci;
	BUN half;
	BUN cnt = 0;
	const void *v;
	const char *bvals;
	const char *bvars;
	var_t off;
	const void *nil = ATOMnilptr(bi->type);
	oid bval;
	oid i, o;
	const char *nme;
	BUN hb;
	bool (*eq)(const void *, const void *);
	const char *algomsg = "";
	lng t0 = 0;

	TRC_DEBUG_IF(ALGO) t0 = GDKusec();
	canditer_init_bi(&ci, bi, s);
	half = ci.ncand / 2;

	if (bi->key || ci.ncand <= 1 || BATtdensebi(bi)) {
		/* trivial: already unique */
		*cnt1 = half;
		*cnt2 = ci.ncand;
		return GDK_SUCCEED;
	}

	(void) BATIordered(bi);
	(void) BATIordered_rev(bi);
	(void) BATIprops(bi);
	if ((bi->sorted && bi->revsorted) ||
	    (bi->type == TYPE_void && is_oid_nil(bi->tseq))) {
		/* trivial: all values are the same */
		*cnt1 = *cnt2 = 1;
		return GDK_SUCCEED;
	}
	if (bi->key) {
		/* trivial: all values are distinct */
		*cnt1 = half;
		*cnt2 = ci.ncand;
		return GDK_SUCCEED;
	}

	assert(bi->type != TYPE_void);

	bvals = bi->base;
	if (bi->vh && bi->type)
		bvars = bi->vh->base;
	else
		bvars = NULL;
	eq = ATOMequal(bi->type);

	*cnt1 = *cnt2 = 0;

	BAT *pb = BATdescriptor(bi->h->parentid);
	MT_rwlock_rdlock(&pb->thashlock);
	if (bi->sorted || bi->revsorted) {
		const void *prev = NULL;
		algomsg = "sorted";
		for (i = 0; i < ci.ncand; i++) {
			if (i == half)
				*cnt1 = cnt;
			o = canditer_next(&ci);
			v = VALUE(b, o - bi->hseq);
			if (prev == NULL || !(*eq)(v, prev)) {
				cnt++;
			}
			prev = v;
		}
		*cnt2 = cnt;
	} else if (ATOMbasetype(bi->type) == TYPE_bte) {
		unsigned char val;
		uint32_t seen[256 / 32];

		algomsg = "byte-sized atoms";
		assert(bvars == NULL);
		memset(seen, 0, sizeof(seen));
		for (i = 0; i < ci.ncand; i++) {
			if (i == ci.ncand/ 2) {
				cnt = 0;
				for (int j = 0; j < 256 / 32; j++)
					cnt += candmask_pop(seen[j]);
				*cnt1 = cnt;
			}
			o = canditer_next(&ci);
			val = ((const unsigned char *) bvals)[o - bi->hseq];
			if (!(seen[val >> 5] & (1U << (val & 0x1F)))) {
				seen[val >> 5] |= 1U << (val & 0x1F);
			}
		}
		cnt = 0;
		for (int j = 0; j < 256 / 32; j++)
			cnt += candmask_pop(seen[j]);
		*cnt2 = cnt;
	} else if (ATOMbasetype(bi->type) == TYPE_sht) {
		uint16_t val;
		uint32_t *seen = NULL;
		allocator *ta = MT_thread_getallocator();
		allocator_state ta_state = ma_open(ta);

		algomsg = "short-sized atoms";
		assert(bvars == NULL);
		seen = ma_zalloc(ta, (65536 / 32) * sizeof(seen[0]));
		if (seen == NULL) {
			MT_rwlock_rdunlock(&pb->thashlock);
			BBPreclaim(pb);
			ma_close(&ta_state);
			return GDK_FAIL;
		}
		for (i = 0; i < ci.ncand; i++) {
			if (i == half) {
				cnt = 0;
				for (int j = 0; j < 65536 / 32; j++)
					cnt += candmask_pop(seen[j]);
				*cnt1 = cnt;
			}
			o = canditer_next(&ci);
			val = ((const uint16_t *) bvals)[o - bi->hseq];
			if (!(seen[val >> 5] & (1U << (val & 0x1F)))) {
				seen[val >> 5] |= 1U << (val & 0x1F);
			}
		}
		cnt = 0;
		for (int j = 0; j < 65536 / 32; j++)
			cnt += candmask_pop(seen[j]);
		*cnt2 = cnt;
		ma_close(&ta_state);
		seen = NULL;
	} else {
		BUN prb;
		BUN mask;
		Hash hs = {
			.heapbckt.parentid = bi->id,
			.heaplink.parentid = bi->id,
			.heapbckt.role = TEMPFARM,
			.heaplink.role = TEMPFARM,
		};

		GDKclrerr();	/* not interested in BAThash errors */
		algomsg = "new partial hash";
		nme = BBP_physical(bi->id);
		mask = HASHmask(ci.ncand);
		if (mask < ((BUN) 1 << 16))
			mask = (BUN) 1 << 16;
		if ((hs.heaplink.farmid = BBPselectfarm(TRANSIENT, bi->type, hashheap)) < 0 ||
		    (hs.heapbckt.farmid = BBPselectfarm(TRANSIENT, bi->type, hashheap)) < 0 ||
		    snprintf(hs.heaplink.filename, sizeof(hs.heaplink.filename), "%s.thshjnl%x", nme, (unsigned) MT_getpid()) >= (int) sizeof(hs.heaplink.filename) ||
		    snprintf(hs.heapbckt.filename, sizeof(hs.heapbckt.filename), "%s.thshjnb%x", nme, (unsigned) MT_getpid()) >= (int) sizeof(hs.heapbckt.filename) ||
		    HASHnew(&hs, bi->type, ci.ncand, mask, BUN_NONE, false) != GDK_SUCCEED) {
			MT_rwlock_rdunlock(&pb->thashlock);
			BBPreclaim(pb);
			GDKerror("cannot allocate hash table\n");
			HEAPfree(&hs.heaplink, true);
			HEAPfree(&hs.heapbckt, true);
			return GDK_FAIL;
		}
		for (i = 0; i < ci.ncand; i++) {
			if (i == half)
				*cnt1 = cnt;
			o = canditer_next(&ci);
			v = VALUE(b, o - bi->hseq);
			prb = HASHprobe(&hs, v);
			for (hb = HASHget(&hs, prb);
			     hb != BUN_NONE;
			     hb = HASHgetlink(&hs, hb)) {
				BUN p = canditer_idx(&ci, hb) - bi->hseq;
				if (eq(v, BUNtail(bi, p)))
					break;
			}
			if (hb == BUN_NONE) {
				cnt++;
				/* enter into hash table */
				HASHputlink(&hs, i, HASHget(&hs, prb));
				HASHput(&hs, prb, i);
			}
		}
		*cnt2 = cnt;
		HEAPfree(&hs.heaplink, true);
		HEAPfree(&hs.heapbckt, true);
	}
	MT_rwlock_rdunlock(&pb->thashlock);
	BBPreclaim(pb);

	TRC_DEBUG(ALGO, "b=" ALGOBATFMT ",s=" ALGOOPTBATFMT
		  " -> " BUNFMT " " BUNFMT " (%s -- " LLFMT "usec)\n",
		  ALGOBATIPAR(bi), ALGOOPTBATPAR(s),
		  *cnt1, *cnt2, algomsg, GDKusec() - t0);

	return GDK_SUCCEED;
}

static double
guess_uniques(BATiter *bi, struct canditer *ci)
{
	BUN cnt1 = 0, cnt2;
	BUN max = bi->width < SIZEOF_BUN ? (BUN) 1 << (8*bi->width) : BUN_MAX;
	BAT *s1;

	bool key = bi->key;
	double unique_est = bi->unique_est;
	BUN batcount = bi->count;
	if (bi->type == TYPE_str && GDK_ELIMDOUBLES(bi->vh)) {
		cnt1 = countStrings(bi->vh);
		if (ci->s == NULL ||
		    (ci->tpe == cand_dense && ci->ncand == batcount)) {
			if (bi->unique_est == 0)
				bi->b->tunique_est = bi->unique_est = (double) cnt1;
		}
	}
	if (key || ci->ncand <= 1) {
		assert(ci->ncand <= max);
		return (double) ci->ncand;
	}

	if (cnt1 > 0) {
		if (cnt1 >= batcount) {
			/* we may be able to set some properties */
			(void) BATordered(bi->b);
		}
		return (double) (cnt1 < ci->ncand ? cnt1 : ci->ncand);
	}

	if (unique_est > (double) max)
		unique_est = (double) max;
	if (unique_est > (double) batcount)
		unique_est = (double) batcount;

	if (ci->s == NULL ||
	    (ci->tpe == cand_dense && ci->ncand == batcount)) {
		if (unique_est != 0) {
			TRC_DEBUG(ALGO, "b=" ALGOBATFMT " use cached value\n",
				  ALGOBATIPAR(bi));
			return unique_est;
		}
		s1 = BATsample(bi->b, 1000);
	} else {
		BAT *s2 = BATsample(ci->s, 1000);
		if (s2 == NULL) {
			return -1;
		}
		s1 = BATproject(s2, ci->s);
		BBPreclaim(s2);
	}
	if (s1 == NULL) {
		return -1;
	}
	BUN n2 = BATcount(s1);
	BUN n1 = n2 / 2;
	if (count_unique(bi, s1, &cnt1, &cnt2) != GDK_SUCCEED) {
		BBPreclaim(s1);
		return -1;
	}
	BBPreclaim(s1);

	double A = (double) (cnt2 - cnt1) / (n2 - n1);
	double B = cnt1 - n1 * A;

	B += A * ci->ncand;
	if (B > (double) max)
		B = (double) max;
	MT_lock_set(&bi->b->theaplock);
	if (ci->s == NULL ||
	    (ci->tpe == cand_dense && ci->ncand == BATcount(bi->b) && ci->ncand == batcount)) {
		if (bi->unique_est == 0)
			bi->b->tunique_est = B;
	}
	MT_lock_unset(&bi->b->theaplock);
	return B;
}

BUN
BATguess_uniques(BAT *b, struct canditer *ci)
{
	BUN n = BUN_NONE;

	MT_lock_set(&b->theaplock);
	if (b->batCount == 0 || (ci && ci->ncand == 0))
		n = 0;
	else if (b->batCount == 1 || (ci && ci->ncand == 1))
		n = 1;
	else if (b->tsorted && b->trevsorted)
		n = 1;
	else if (b->tkey)
		n = ci ? ci->ncand : b->batCount;
	MT_lock_unset(&b->theaplock);
	if (n != BUN_NONE)
		return n;
	BATiter bi = bat_iterator(b);
	struct canditer lci;
	if (ci == NULL) {
		canditer_init_bi(&lci, &bi, NULL);
		ci = &lci;
	}
	double uniques = guess_uniques(&bi, ci);
	bat_iterator_end(&bi);
	return uniques < 0 ? 0 : (BUN) uniques;
}

/* estimate the cost of doing a hashjoin with a hash on r; return value
 * is the estimated cost, the last three arguments receive some extra
 * information */
double
joincost(BATiter *ri, bat lustr, BUN lcount, struct canditer *rci,
	 bool *hash, bool *phash, bool *cand)
{
	bool rhash;
	bool prhash = false;
	bool rcand = false;
	double rcost = 1;
	bat parent;
	BAT *b;
	BUN nheads;
	BUN cnt;

	(void) BATcheckhash(ri->b);
	MT_rwlock_rdlock(&ri->b->thashlock);
	rhash = ri->b->thash != NULL && (!ri->ustr || ri->ustr == lustr);
	nheads = rhash ? ri->b->thash->nheads : 0;
	cnt = ri->count;
	MT_rwlock_rdunlock(&ri->b->thashlock);

	if ((rci->tpe == cand_materialized || rci->tpe == cand_except) &&
	    rci->nvals > 0) {
		/* if we need to do binary search on candidate list,
		 * take that into account; note checking the other
		 * candidate types is essentially free */
		rcost += log2((double) rci->nvals);
	}
	rcost *= lcount;
 	if (BATtdensebi(ri)) {
		/* no need for a hash, and lookup is free */
		rhash = false;	/* don't use it, even if it's there */
	} else {
		if (rhash) {
			/* average chain length */
			rcost *= (double) cnt / nheads;
			/* If the hash exists, but the working set
			 * exceeds physical RAM, random-access probes
			 * will cause massive page fault thrashing.
			 * Multiply the probe cost by an I/O latency
			 * factor to encourage swapping to a sequential
			 * scan instead. */
			if (!GDKinmemory(ri->h->farmid) &&
			    (size_t)cnt * ATOMsize(ri->type) + ri->vhfree > GDK_mem_maxsize / 4) {
				/* Disk random access is ~100x to 1000x
				 * slower than RAM.  A 100x penalty
				 * forces the optimizer to treat these
				 * probes as highly toxic. */
				rcost *= 100.0;
			}
		} else if ((parent = VIEWtparentbi(ri)) != 0 &&
			   (b = BATdescriptor(parent)) != NULL) {
			if (BATcheckhash(b) && (!b->ustr || b->ustr == lustr)) {
				MT_rwlock_rdlock(&b->thashlock);
				rhash = prhash = b->thash != NULL;
				if (rhash) {
					/* average chain length */
					rcost *= (double) BATcount(b) / b->thash->nheads;
				}
				MT_rwlock_rdunlock(&b->thashlock);
			}
			BBPunfix(b->batCacheid);
		}
		if (!rhash) {
			double unique_est = ri->unique_est;
			if (unique_est == 0) {
				unique_est = guess_uniques(ri, &(struct canditer){.tpe=cand_dense, .ncand=ri->count});
				if (unique_est <= 0) {
					return -1;
				}
			}
			/* we have an estimate of the number of unique
			 * values, assume some collisions */
			rcost *= 1.1 * ((double) cnt / unique_est);
			/* only count the cost of creating the hash for
			 * non-persistent bats */
			/* If the BAT is persistent but so large that
			 * building a hash might thrash memory, consider
			 * it very expensive, so encourage choosing a
			 * linear scan of this side instead. */
			if (ri->b->batRole != PERSISTENT /* || ri->h->dirty */ || GDKinmemory(ri->h->farmid) ||
			    (size_t)cnt * ATOMsize(ri->type) + ri->vhfree > GDK_mem_maxsize / 4)
				rcost += cnt * 2.0;
		}
	}
	if (cand) {
		if (rci->ncand != ri->count && rci->tpe != cand_mask) {
			/* instead of using the hash on r (cost in
			 * rcost), we can build a new hash on r taking
			 * the candidate list into account; don't do
			 * this for masked candidate since the searching
			 * of the candidate list (canditer_idx) will
			 * kill us */
			double rccost;
			if (rhash && !prhash) {
				rccost = (double) cnt / nheads;
			} else {
				double unique_est = ri->unique_est;
				if (unique_est == 0) {
					unique_est = guess_uniques(ri, rci);
					if (unique_est <= 0) {
						return -1;
					}
				}
				/* we have an estimate of the number of unique
				 * values, assume some chains */
				rccost = 1.1 * ((double) cnt / unique_est);
			}
			rccost *= lcount;
			rccost += rci->ncand * 2.0; /* cost of building the hash */
			if (rccost < rcost) {
				rcost = rccost;
				rcand = true;
			}
		}
		*cand = rcand;
	}
	*hash = rhash;
	*phash = prhash;
	return rcost;
}

#define MASK_EQ		1
#define MASK_LT		2
#define MASK_GT		4
#define MASK_LE		(MASK_EQ | MASK_LT)
#define MASK_GE		(MASK_EQ | MASK_GT)
#define MASK_NE		(MASK_LT | MASK_GT)

static gdk_return
thetajoin(BAT **r1p, BAT **r2p, BATiter *li, BATiter *ri, BAT *sl, BAT *sr,
	  int opcode, BUN estimate, bool nil_matches, const char *reason,
	  lng t0)
{
	struct canditer lci, rci;
	const char *lvals, *rvals;
	const char *lvars, *rvars;
	var_t off;
	const void *nil = ATOMnilptr(li->type);
	int (*cmp)(const void *, const void *) = ATOMcompare(li->type);
	bool (*eq)(const void *, const void *) = ATOMequal(li->type);
	const void *vl, *vr;
	oid lastr = 0;		/* last value inserted into r2 */
	BUN nr;
	oid lo, ro;
	int c;
	bool lskipped = false;	/* whether we skipped values in l */
	lng loff = 0, roff = 0;
	oid lval = oid_nil, rval = oid_nil;

	QryCtx *qry_ctx = MT_thread_get_qry_ctx();

	assert(ATOMtype(li->type) == ATOMtype(ri->type));
	assert((opcode & (MASK_EQ | MASK_LT | MASK_GT)) != 0);

	canditer_init_bi(&lci, li, sl);
	canditer_init_bi(&rci, ri, sr);

	lvals = BATtvoidbi(li) ? NULL : (const char *) li->base;
	rvals = BATtvoidbi(ri) ? NULL : (const char *) ri->base;
	if (li->vh && li->type) {
		assert(ri->vh && ri->type);
		lvars = li->vh->base;
		rvars = ri->vh->base;
	} else {
		assert(ri->vh == NULL);
		lvars = rvars = NULL;
	}

	if (BATtvoidbi(li)) {
		if (!BATtdensebi(li)) {
			if (!nil_matches) {
				/* trivial: nils don't match anything */
				return nomatch(r1p, r2p, NULL, li, ri, &lci,
					       0, false, false, 0,
					       __func__, t0);
			}
		} else {
			loff = (lng) li->tseq - (lng) li->hseq;
		}
	}
	if (BATtvoidbi(ri)) {
		if (!BATtdensebi(ri)) {
			if (!nil_matches) {
				/* trivial: nils don't match anything */
				return nomatch(r1p, r2p, NULL, li, ri, &lci,
					       0, false, false, 0,
					       __func__, t0);
			}
		} else {
			roff = (lng) ri->tseq - (lng) ri->hseq;
		}
	}

	BUN maxsize = joininitresults(r1p, r2p, NULL, lci.ncand, rci.ncand,
				      false, false, false, false, false, false, 0,
				      estimate);
	if (maxsize == BUN_NONE) {
		return GDK_FAIL;
	}
	BAT *r1 = *r1p;
	BAT *r2 = r2p ? *r2p : NULL;

	r1->tkey = true;
	r1->tsorted = true;
	r1->trevsorted = true;
	if (r2) {
		r2->tkey = true;
		r2->tsorted = true;
		r2->trevsorted = true;
	}

	/* nested loop implementation for theta join */
	vl = &lval;
	vr = &rval;
	for (BUN lidx = 0; lidx < lci.ncand; lidx++) {
		lo = canditer_next(&lci);
		if (lvals)
			vl = VALUE(l, lo - li->hseq);
		else if (BATtdensebi(li))
			lval = (oid) ((lng) lo + loff);
		nr = 0;
		if (nil_matches || !eq(vl, nil)) {
			canditer_reset(&rci);
			TIMEOUT_LOOP(rci.ncand, qry_ctx) {
				ro = canditer_next(&rci);
				if (rvals)
					vr = VALUE(r, ro - ri->hseq);
				else if (BATtdensebi(ri))
					rval = (oid) ((lng) ro + roff);
				if (!nil_matches && eq(vr, nil))
					continue;
				c = cmp(vl, vr);
				if (!((opcode & MASK_LT && c < 0) ||
				      (opcode & MASK_GT && c > 0) ||
				      (opcode & MASK_EQ && c == 0)))
					continue;
				if (maybeextend(r1, r2, NULL, 1, lci.next, lci.ncand, maxsize) != GDK_SUCCEED)
					goto bailout;
				if (BATcount(r1) > 0) {
					if (r2 && lastr + 1 != ro)
						r2->tseqbase = oid_nil;
					if (nr == 0) {
						r1->trevsorted = false;
						if (r2 == NULL) {
							/* nothing */
						} else if (lastr > ro) {
							r2->tsorted = false;
							r2->tkey = false;
						} else if (lastr < ro) {
							r2->trevsorted = false;
						} else {
							r2->tkey = false;
						}
					}
				}
				APPEND(r1, lo);
				if (r2) {
					APPEND(r2, ro);
				}
				lastr = ro;
				nr++;
			}
			TIMEOUT_CHECK(qry_ctx,
				      GOTO_LABEL_TIMEOUT_HANDLER(bailout, qry_ctx));
		}
		if (nr > 1) {
			r1->tkey = false;
			r1->tseqbase = oid_nil;
			if (r2) {
				r2->trevsorted = false;
			}
		} else if (nr == 0) {
			lskipped = BATcount(r1) > 0;
		} else if (lskipped) {
			r1->tseqbase = oid_nil;
		}
	}
	/* also set other bits of heap to correct value to indicate size */
	BATsetcount(r1, BATcount(r1));
	if (r2) {
		BATsetcount(r2, BATcount(r2));
		assert(BATcount(r1) == BATcount(r2));
	}
	if (BATcount(r1) > 0) {
		if (BATtdense(r1))
			r1->tseqbase = ((oid *) r1->theap->base)[0];
		if (r2 && BATtdense(r2))
			r2->tseqbase = ((oid *) r2->theap->base)[0];
	} else {
		r1->tseqbase = 0;
		if (r2) {
			r2->tseqbase = 0;
		}
	}
	TRC_DEBUG(ALGO, "l=" ALGOBATFMT "," "r=" ALGOBATFMT
		  ",sl=" ALGOOPTBATFMT "," "sr=" ALGOOPTBATFMT ","
		  "opcode=%s%s%s; %s -> " ALGOBATFMT "," ALGOOPTBATFMT
		  " (" LLFMT "usec)\n",
		  ALGOBATIPAR(li), ALGOBATIPAR(ri),
		  ALGOOPTBATPAR(sl), ALGOOPTBATPAR(sr),
		  opcode & MASK_LT ? "<" : "",
		  opcode & MASK_GT ? ">" : "",
		  opcode & MASK_EQ ? "=" : "",
		  reason,
		  ALGOBATPAR(r1), ALGOOPTBATPAR(r2),
		  GDKusec() - t0);
	return GDK_SUCCEED;

  bailout:
	BBPreclaim(r1);
	BBPreclaim(r2);
	return GDK_FAIL;
}

/* small ordered right, dense left, oid's only, do fetches */
static gdk_return
fetchjoin(BAT **r1p, BAT **r2p, BATiter *li, BATiter *ri, BAT *sl, BAT *sr,
	  struct canditer *restrict lci, struct canditer *restrict rci,
	  const char *reason, lng t0)
{
	oid lo = lci->seq - li->hseq + li->tseq, hi = lo + lci->ncand;
	BUN b, e, p;
	BAT *r1, *r2 = NULL;

	MT_thread_setalgorithm(__func__, NULL);
	if (ri->sorted) {
		b = SORTfndfirst(ri->b, &lo);
		e = SORTfndfirst(ri->b, &hi);
	} else {
		assert(ri->revsorted);
		b = SORTfndlast(ri->b, &hi);
		e = SORTfndlast(ri->b, &lo);
	}
	if (b < rci->seq - ri->hseq)
		b = rci->seq - ri->hseq;
	if (e > rci->seq + rci->ncand - ri->hseq)
		e = rci->seq + rci->ncand - ri->hseq;
	if (e == b) {
		return nomatch(r1p, r2p, NULL, li, ri, lci,
			       0, false, false, 0, __func__, t0);
	}
	r1 = COLnew(0, TYPE_oid, e - b, TRANSIENT);
	if (r1 == NULL)
		return GDK_FAIL;
	if (r2p) {
		if ((r2 = BATdense(0, ri->hseq + b, e - b)) == NULL) {
			BBPreclaim(r1);
			return GDK_FAIL;
		}
		*r2p = r2;
	}
	*r1p = r1;
	oid *op = (oid *) Tloc(r1, 0);
	const oid *rp = (const oid *) ri->base;
	for (p = b; p < e; p++) {
		*op++ = rp[p] + li->hseq - li->tseq;
	}
	BATsetcount(r1, e - b);
	r1->tkey = ri->key;
	r1->tsorted = ri->sorted || e - b <= 1;
	r1->trevsorted = ri->revsorted || e - b <= 1;
	r1->tseqbase = e == b ? 0 : e - b == 1 ? *(const oid *)Tloc(r1, 0) : oid_nil;
	TRC_DEBUG(ALGO, "l=" ALGOBATFMT ","
		  "r=" ALGOBATFMT ",sl=" ALGOOPTBATFMT ","
		  "sr=" ALGOOPTBATFMT " %s "
		  "-> " ALGOBATFMT "," ALGOOPTBATFMT " (" LLFMT " usec)\n",
		  ALGOBATIPAR(li), ALGOBATIPAR(ri),
		  ALGOOPTBATPAR(sl), ALGOOPTBATPAR(sr),
		  reason,
		  ALGOBATPAR(r1), ALGOOPTBATPAR(r2),
		  GDKusec() - t0);

	return GDK_SUCCEED;
}

static BAT *
bitmaskjoin(BATiter *li, BATiter *ri,
	    struct canditer *restrict lci, struct canditer *restrict rci,
	    bool only_misses,
	    const char *reason, lng t0)
{
	BAT *r1;
	size_t nmsk = (lci->ncand + 31) / 32;
	BUN cnt = 0;
	allocator *ta = MT_thread_getallocator();
	allocator_state ta_state = ma_open(ta);
	uint32_t *mask = ma_zalloc(ta, nmsk * sizeof(uint32_t));

	MT_thread_setalgorithm(__func__, NULL);
	if (mask == NULL) {
		ma_close(&ta_state);
		return NULL;
	}

	for (BUN n = 0; n < rci->ncand; n++) {
		oid o = canditer_next(rci) - ri->hseq;
		o = BUNtoid(ri, o);
		if (is_oid_nil(o))
			continue;
		o += li->hseq;
		if (o < lci->seq + li->tseq)
			continue;
		o -= lci->seq + li->tseq;
		if (o >= lci->ncand)
			continue;
		if ((mask[o >> 5] & (1U << (o & 0x1F))) == 0) {
			cnt++;
			mask[o >> 5] |= 1U << (o & 0x1F);
		}
	}
	if (only_misses)
		cnt = lci->ncand - cnt;
	if (cnt == 0 || cnt == lci->ncand) {
		ma_close(&ta_state);
		if (cnt == 0)
			return BATdense(0, 0, 0);
		return BATdense(0, lci->seq, lci->ncand);
	}
	r1 = COLnew(0, TYPE_oid, cnt, TRANSIENT);
	if (r1 != NULL) {
		oid *r1p = Tloc(r1, 0);

		r1->tkey = true;
		r1->tnil = false;
		r1->tnonil = true;
		r1->tsorted = true;
		r1->trevsorted = cnt <= 1;
		if (only_misses) {
			/* set the bits for unused values at the
			 * end so that we don't need special
			 * code in the loop */
			if (lci->ncand & 0x1F)
				mask[nmsk - 1] |= ~0U << (lci->ncand & 0x1F);
			for (size_t i = 0; i < nmsk; i++)
				if (mask[i] != ~0U)
					for (uint32_t j = 0; j < 32; j++)
						if ((mask[i] & (1U << j)) == 0)
							*r1p++ = i * 32 + j + lci->seq;
		} else {
			for (size_t i = 0; i < nmsk; i++)
				if (mask[i] != 0U)
					for (uint32_t j = 0; j < 32; j++)
						if ((mask[i] & (1U << j)) != 0)
							*r1p++ = i * 32 + j + lci->seq;
		}
		BATsetcount(r1, cnt);
		assert((BUN) (r1p - (oid*) Tloc(r1, 0)) == BATcount(r1));

		TRC_DEBUG(ALGO, "l=" ALGOBATFMT ","
			  "r=" ALGOBATFMT ",sl=" ALGOOPTBATFMT ","
			  "sr=" ALGOOPTBATFMT ",only_misses=%s; %s "
			  "-> " ALGOBATFMT " (" LLFMT "usec)\n",
			  ALGOBATIPAR(li), ALGOBATIPAR(ri),
			  ALGOOPTBATPAR(lci->s), ALGOOPTBATPAR(rci->s),
			  only_misses ? "true" : "false",
			  reason,
			  ALGOBATPAR(r1),
			  GDKusec() - t0);
	}
	ma_close(&ta_state);
	return r1;
}

/* Make the implementation choices for various left joins.
 * If r3p is set, this is a "mark join" and *r3p will be a third return
 * value containing a bat with type bit that returns the "certainty" of
 * the match (see BATmarkjoin).
 * nil_matches: nil is an ordinary value that can match;
 * nil_on_miss: outer join: fill in a nil value in case of no match;
 * semi: semi join: return one of potentially more than one matches;
 * only_misses: difference: list rows without match on the right;
 * not_in: for implementing NOT IN: if nil on right then there are no matches;
 * max_one: error if there is more than one match;
 * min_one: error if there are no matches. */
ATTR_ACCESS(write_only, 1)
ATTR_ACCESS(write_only, 2)
ATTR_ACCESS(write_only, 3)
ATTR_WARN_UNUSED_RESULT
static gdk_return
leftjoin(BAT **r1p, BAT **r2p, BAT **r3p, BATiter *li, BATiter *ri,
	 BAT *sl, BAT *sr,
	 bool nil_matches, bool nil_on_miss, bool semi, bool only_misses,
	 bool not_in, bool max_one, bool min_one, uint8_t manti, BUN estimate,
	 const char *func, lng t0)
{
	struct canditer lci, rci;
	bool rhash, prhash, rcand;
	bat parent;
	double rcost = 0;
	gdk_return rc;
	BAT *lp = NULL;
	BAT *rp = NULL;

	MT_thread_setalgorithm(__func__, NULL);
	/* only_misses implies left output only */
	assert(!only_misses || r2p == NULL);
	/* if nil_on_miss is set, we really need a right output */
	assert(!nil_on_miss || r2p != NULL || r3p != NULL);
	/* if not_in is set, then so is only_misses */
	assert(!not_in || only_misses);
	/* if r3p is set, then so is nil_on_miss or manti */
	assert(r3p == NULL || nil_on_miss || manti != 0);
	/* if manti is set, then nil_matches, nil_on_miss, semi,
	 * only_misses, not_in, max_one, min_one are all unset, and r2p
	 * and r3p are non-NULL */
	assert(manti == 0 || !nil_matches);
	assert(manti == 0 || !nil_on_miss);
	assert(manti == 0 || !semi);
	assert(manti == 0 || !only_misses);
	assert(manti == 0 || !not_in);
	assert(manti == 0 || !max_one);
	assert(manti == 0 || !min_one);
	assert(manti == 0 || r2p != NULL);
	assert(manti == 0 || r3p != NULL);
	*r1p = NULL;
	if (r2p)
		*r2p = NULL;
	if (r3p)
		*r3p = NULL;

	canditer_init_bi(&lci, li, sl);
	canditer_init_bi(&rci, ri, sr);

	if ((parent = VIEWtparentbi(li)) != 0) {
		lp = BATdescriptor(parent);
		if (lp == NULL)
			return GDK_FAIL;
		if (li->hseq == lp->hseqbase &&
		    li->count == BATcount(lp) &&
		    ATOMtype(li->type) == ATOMtype(lp->ttype)) {
			bat_iterator_end(li);
			*li = bat_iterator(lp);
		} else {
			BBPunfix(lp->batCacheid);
			lp = NULL;
		}
	}
	if ((parent = VIEWtparentbi(ri)) != 0) {
		rp = BATdescriptor(parent);
		if (rp == NULL) {
			BBPreclaim(lp);
			return GDK_FAIL;
		}
		if (ri->hseq == rp->hseqbase &&
		    ri->count == BATcount(rp) &&
		    ATOMtype(ri->type) == ATOMtype(rp->ttype)) {
			bat_iterator_end(ri);
			*ri = bat_iterator(rp);
		} else {
			BBPunfix(rp->batCacheid);
			rp = NULL;
		}
	}

	if (li->type == TYPE_msk || mask_cand(li->b)) {
		BAT *b = BATunmask(li->b);
		BBPreclaim(lp);
		if (b == NULL) {
			BBPreclaim(rp);
			return GDK_FAIL;
		}
		bat_iterator_end(li);
		*li = bat_iterator(b);
		lp = b;
	}
	if (ri->type == TYPE_msk || mask_cand(ri->b)) {
		BAT *b = BATunmask(ri->b);
		BBPreclaim(rp);
		if (b == NULL) {
			BBPreclaim(lp);
			return GDK_FAIL;
		}
		bat_iterator_end(ri);
		*ri = bat_iterator(b);
		rp = b;
	}

	if (joinparamcheck(li, ri, NULL, sl, sr, func) != GDK_SUCCEED) {
		rc = GDK_FAIL;
		goto doreturn;
	}

	if (lci.ncand == 0 || rci.ncand == 0) {
		TRC_DEBUG(ALGO, "%s(l=" ALGOBATFMT ","
			  "r=" ALGOBATFMT ",sl=" ALGOOPTBATFMT ","
			  "sr=" ALGOOPTBATFMT ",nil_matches=%d,"
			  "nil_on_miss=%d,semi=%d,only_misses=%d,"
			  "not_in=%d,max_one=%d,min_one=%d)\n",
			  func,
			  ALGOBATIPAR(li), ALGOBATIPAR(ri),
			  ALGOOPTBATPAR(sl), ALGOOPTBATPAR(sr),
			  nil_matches, nil_on_miss, semi, only_misses,
			  not_in, max_one, min_one);
		rc = nomatch(r1p, r2p, r3p, li, ri, &lci,
			     0, nil_on_miss, only_misses, manti, func, t0);
		goto doreturn;
	}

	if (!only_misses && !not_in &&
	    (manti == 0 || (li->type == TYPE_void && is_oid_nil(li->tseq))) &&
	    (lci.ncand == 1 ||
	     (BATIordered(li) && BATIordered_rev(li) && BATIprops(li)) ||
	     (li->type == TYPE_void && is_oid_nil(li->tseq)))) {
		/* single value to join, use select */
		rc = selectjoin(r1p, r2p, r3p, li, ri, &lci, &rci,
				nil_matches, nil_on_miss, semi, max_one, min_one, manti,
				t0, false, func);
		goto doreturn;
	} else if (BATtdensebi(ri) && rci.tpe == cand_dense) {
		/* use special implementation for dense right-hand side */
		rc = mergejoin_void(r1p, r2p, r3p, li, ri, &lci, &rci,
				    nil_on_miss, only_misses, manti, t0, false,
				    func);
		goto doreturn;
	} else if (BATtdensebi(li)
		   && lci.tpe == cand_dense
		   && rci.tpe == cand_dense
		   && !semi
		   && !max_one
		   && !min_one
		   && !nil_matches
		   && !only_misses
		   && !not_in
		   && manti == 0
		   /* && (rci.ncand * 1024) < lci.ncand */
		   && (BATIordered(ri) || BATIordered_rev(ri))) {
		(void) BATIprops(ri);
		assert(ATOMtype(li->type) == TYPE_oid); /* tdense */
		rc = fetchjoin(r1p, r2p, li, ri, sl, sr, &lci, &rci, func, t0);
		goto doreturn;
	} else if (BATtdensebi(li)
		   && lci.tpe == cand_dense
		   && r2p == NULL
		   && (semi || only_misses)
		   && !nil_on_miss
		   && !not_in
		   && !max_one
		   && !min_one
		   && manti == 0) {
		*r1p = bitmaskjoin(li, ri, &lci, &rci, only_misses, func, t0);
		rc = *r1p == NULL ? GDK_FAIL : GDK_SUCCEED;
		goto doreturn;
	} else {
		/* looking at r->tvheap, so we need a lock */
		MT_lock_set(&ri->b->theaplock);
		BUN hsz = ri->vh ? ri->vh->size : 0;
		MT_lock_unset(&ri->b->theaplock);
		if ((BATIordered(ri) || BATIordered_rev(ri))
		    && (BATIordered(li)
			|| BATIordered_rev(li)
			|| BATtdensebi(ri)
			|| lci.ncand < 1024
			|| ri->count * (ri->width + hsz + 2 * sizeof(BUN)) > GDK_mem_maxsize / (GDKnr_threads ? GDKnr_threads : 1))) {
			(void) BATIprops(li);
			(void) BATIprops(ri);
			rc = mergejoin(r1p, r2p, r3p, li, ri, &lci, &rci,
				       nil_matches, nil_on_miss, semi, only_misses,
				       not_in, max_one, min_one, manti, estimate, t0, false, func);
			goto doreturn;
		}
	}
	rcost = joincost(ri, li->ustr, lci.ncand, &rci, &rhash, &prhash, &rcand);
	if (rcost < 0) {
		rc = GDK_FAIL;
		goto doreturn;
	}

	if (!nil_on_miss && !only_misses && !not_in && !max_one && !min_one) {
		/* maybe do a hash join on the swapped operands; if we
		 * do, we need to sort the output, so we take that into
		 * account as well */
		bool lhash, plhash, lcand, rkey = ri->key;
		double lcost;

		lcost = joincost(li, ri->ustr, rci.ncand, &lci, &lhash, &plhash, &lcand);
		if (lcost < 0) {
			rc = GDK_FAIL;
			goto doreturn;
		}
		if (semi && !rkey)
			lcost += rci.ncand; /* cost of BATunique(r) */
		/* add cost of sorting; obviously we don't know the
		 * size, so we guess that the size of the output is
		 * the same as the right input */
		lcost += rci.ncand * log((double) rci.ncand); /* sort */
		if (lcost < rcost) {
			BAT *tmp = sr;
			BAT *r1, *r2;
			if (semi && !rkey) {
				sr = BATunique(ri->b, sr);
				if (sr == NULL) {
					rc = GDK_FAIL;
					goto doreturn;
				}
				canditer_init_bi(&rci, ri, sr);
			}
			if (li->vh &&
			    ri->vh &&
			    li->vh->parentid == ri->vh->parentid &&
			    BBP_desc(li->vh->parentid)->tvkey)
				rc = vkeyjoin(&r2, &r1, NULL, ri, li, &rci, &lci, nil_matches,
					      false, false, false, false, false, false, estimate,
					      t0, true, lcand, manti, func);
			else
				rc = hashjoin(&r2, &r1, NULL, ri, li, &rci, &lci, nil_matches,
					      false, false, false, false, false, false, estimate,
					      t0, true, lhash, plhash, lcand, manti, func);
			if (semi && !rkey)
				BBPunfix(sr->batCacheid);
			if (rc != GDK_SUCCEED)
				goto doreturn;
			if (r2p == NULL) {
				BBPunfix(r2->batCacheid);
				r2 = NULL;
			}
			if (semi)
				r1->tkey = true;
			if (!VIEWtparent(r1) &&
			    r1->ttype == TYPE_oid &&
			    BBP_refs(r1->batCacheid) == 1 &&
			    (r2 == NULL ||
			     (!VIEWtparent(r2) &&
			      BBP_refs(r2->batCacheid) == 1 &&
			      r2->ttype == TYPE_oid))) {
				/* in-place sort if we can */
				if (r2) {
					GDKqsort(r1->theap->base, r2->theap->base,
						 NULL, r1->batCount, r1->twidth,
						 r2->twidth, TYPE_oid, false,
						 false);
					r2->tsorted = false;
					r2->trevsorted = false;
					r2->tseqbase = oid_nil;
					*r2p = r2;
				} else {
					GDKqsort(r1->theap->base, NULL, NULL,
						 r1->batCount, r1->twidth, 0,
						 TYPE_oid, false, false);
				}
				r1->tsorted = true;
				r1->trevsorted = false;
				*r1p = r1;
			} else {
				BAT *ob;
				rc = BATsort(&tmp, r2p ? &ob : NULL, NULL,
					     r1, NULL, NULL, false, false, false);
				BBPunfix(r1->batCacheid);
				if (rc != GDK_SUCCEED) {
					BBPreclaim(r2);
					goto doreturn;
				}
				*r1p = r1 = tmp;
				if (r2p) {
					tmp = BATproject(ob, r2);
					BBPunfix(r2->batCacheid);
					BBPunfix(ob->batCacheid);
					if (tmp == NULL) {
						BBPunfix(r1->batCacheid);
						rc = GDK_FAIL;
						goto doreturn;
					}
					*r2p = tmp;
				}
			}
			rc = GDK_SUCCEED;
			goto doreturn;
		}
	}
	if (li->vh &&
	    ri->vh &&
	    li->vh->parentid == ri->vh->parentid &&
	    BBP_desc(li->vh->parentid)->tvkey)
		rc = vkeyjoin(r1p, r2p, r3p, li, ri, &lci, &rci,
			      nil_matches, nil_on_miss, semi, only_misses,
			      not_in, max_one, min_one, estimate, t0, false,
			      rcand, manti, func);
	else
		rc = hashjoin(r1p, r2p, r3p, li, ri, &lci, &rci,
			      nil_matches, nil_on_miss, semi, only_misses,
			      not_in, max_one, min_one, estimate, t0, false, rhash, prhash,
			      rcand, manti, func);
  doreturn:
	BBPreclaim(lp);
	BBPreclaim(rp);
	if (rc == GDK_SUCCEED && (semi | only_misses))
		*r1p = virtualize(*r1p);
	return rc;
}

/* Perform an equi-join over l and r.  Returns two new, aligned, bats
 * with the oids of matching tuples.  The result is in the same order
 * as l (i.e. r1 is sorted). */
gdk_return
BATleftjoin(BAT **r1p, BAT **r2p, BAT *l, BAT *r, BAT *sl, BAT *sr, bool nil_matches, BUN estimate)
{
	BATiter li = bat_iterator(l);
	BATiter ri = bat_iterator(r);
	gdk_return rc = leftjoin(r1p, r2p, NULL, &li, &ri, sl, sr, nil_matches,
				 false, false, false, false, false, false, 0,
				 estimate, __func__,
				 GDK_TRACER_TEST(M_DEBUG, ALGO) ? GDKusec() : 0);
	bat_iterator_end(&li);
	bat_iterator_end(&ri);
	return rc;
}

/* Performs a left outer join over l and r.  Returns two new, aligned,
 * bats with the oids of matching tuples, or the oid in the first
 * output bat and nil in the second output bat if the value in l does
 * not occur in r.  The result is in the same order as l (i.e. r1 is
 * sorted). */
gdk_return
BATouterjoin(BAT **r1p, BAT **r2p, BAT *l, BAT *r, BAT *sl, BAT *sr, bool nil_matches, bool match_one, BUN estimate)
{
	BATiter li = bat_iterator(l);
	BATiter ri = bat_iterator(r);
	gdk_return rc = leftjoin(r1p, r2p, NULL, &li, &ri, sl, sr, nil_matches,
				 true, false, false, false, match_one, match_one,
				 0, estimate, __func__,
				 GDK_TRACER_TEST(M_DEBUG, ALGO) ? GDKusec() : 0);
	bat_iterator_end(&li);
	bat_iterator_end(&ri);
	return rc;
}

/* Perform a semi-join over l and r.  Returns one or two new bats
 * with the oids of matching tuples.  The result is in the same order
 * as l (i.e. r1 is sorted).  If a single bat is returned, it is a
 * candidate list. */
gdk_return
BATsemijoin(BAT **r1p, BAT **r2p, BAT *l, BAT *r, BAT *sl, BAT *sr,
	    bool nil_matches, bool max_one, BUN estimate)
{
	BATiter li = bat_iterator(l);
	BATiter ri = bat_iterator(r);
	gdk_return rc = leftjoin(r1p, r2p, NULL, &li, &ri, sl, sr, nil_matches,
				 false, true, false, false, max_one, false, 0,
				 estimate, __func__,
				 GDK_TRACER_TEST(M_DEBUG, ALGO) ? GDKusec() : 0);
	bat_iterator_end(&li);
	bat_iterator_end(&ri);
	return rc;
}

/* Perform a mark-join over l and r.  Returns one or two new bats with
 * the oids of matching tuples.  In addition, returns a bat with "marks"
 * that indicate the type of match.  This is an outer join, so returns
 * at least one value for each row on the left.  If the second output
 * pointer (r2p) is NULL, this is also a semi-join, so returns exactly
 * one row for each row on the left.  If there is a match, the mark
 * column will be TRUE; if there is no match, the second output is NIL,
 * and the mark output is FALSE if there are no NILs in the right input,
 * and the left input is also not NIL; otherwise the mark output is
 * NIL. */
gdk_return
BATmarkjoin(BAT **r1p, BAT **r2p, BAT **r3p, BAT *l, BAT *r, BAT *sl, BAT *sr, bool nil_matches,
	    BUN estimate)
{
	BATiter li = bat_iterator(l);
	BATiter ri = bat_iterator(r);
	gdk_return rc = leftjoin(r1p, r2p, r3p, &li, &ri, sl, sr, nil_matches, true, r2p == NULL,
				 false, false, false, false, 0, estimate, __func__,
				 GDK_TRACER_TEST(M_DEBUG, ALGO) ? GDKusec() : 0);
	bat_iterator_end(&li);
	bat_iterator_end(&ri);
	return rc;
}

gdk_return
BATgrpmrkjoin(BAT **r1p, BAT **r2p, BAT **r3p, BAT *l, BAT *r, BAT *sl, BAT *sr,
	      bool outer, BUN estimate)
{
	BATiter li = bat_iterator(l);
	BATiter ri = bat_iterator(r);
	gdk_return rc = leftjoin(r1p, r2p, r3p, &li, &ri, sl, sr, false,
				 false, false, false, false, false, false,
				 outer ? 2 : 1, estimate, __func__,
				 GDK_TRACER_TEST(M_DEBUG, ALGO) ? GDKusec() : 0);
	bat_iterator_end(&li);
	bat_iterator_end(&ri);
	return rc;
}

/* Return a candidate list with the list of rows in l whose value also
 * occurs in r.  This is just the left output of a semi-join. */
BAT *
BATintersect(BAT *l, BAT *r, BAT *sl, BAT *sr, bool nil_matches, bool max_one,
	     BUN estimate)
{
	BAT *bn;
	BATiter li = bat_iterator(l);
	BATiter ri = bat_iterator(r);
	gdk_return rc = leftjoin(&bn, NULL, NULL, &li, &ri, sl, sr, nil_matches,
				 false, true, false, false, max_one, false, 0,
				 estimate, __func__,
				 GDK_TRACER_TEST(M_DEBUG, ALGO) ? GDKusec() : 0);
	bat_iterator_end(&li);
	bat_iterator_end(&ri);
	return rc == GDK_SUCCEED ? bn : NULL;
}

/* Return the difference of l and r.  The result is a BAT with the
 * oids of those values in l that do not occur in r.  This is what you
 * might call an anti-semi-join.  The result is a candidate list. */
BAT *
BATdiff(BAT *l, BAT *r, BAT *sl, BAT *sr, bool nil_matches, bool not_in,
	BUN estimate)
{
	BAT *bn;
	BATiter li = bat_iterator(l);
	BATiter ri = bat_iterator(r);
	gdk_return rc = leftjoin(&bn, NULL, NULL, &li, &ri, sl, sr, nil_matches,
				 false, false, true, not_in, false, false, 0,
				 estimate, __func__,
				 GDK_TRACER_TEST(M_DEBUG, ALGO) ? GDKusec() : 0);
	bat_iterator_end(&li);
	bat_iterator_end(&ri);
	return rc == GDK_SUCCEED ? bn : NULL;
}

gdk_return
BATthetajoin(BAT **r1p, BAT **r2p, BAT *l, BAT *r, BAT *sl, BAT *sr, int op, bool nil_matches, BUN estimate)
{
	int opcode = 0;
	lng t0 = 0;

	/* encode operator as a bit mask into opcode */
	switch (op) {
	case JOIN_EQ:
		return BATjoin(r1p, r2p, l, r, sl, sr, nil_matches, estimate);
	case JOIN_NE:
		opcode = MASK_NE;
		break;
	case JOIN_LT:
		opcode = MASK_LT;
		break;
	case JOIN_LE:
		opcode = MASK_LE;
		break;
	case JOIN_GT:
		opcode = MASK_GT;
		break;
	case JOIN_GE:
		opcode = MASK_GE;
		break;
	default:
		GDKerror("unknown operator %d.\n", op);
		return GDK_FAIL;
	}

	BATiter li = bat_iterator(l);
	BATiter ri = bat_iterator(r);
	gdk_return rc;
	TRC_DEBUG_IF(ALGO) t0 = GDKusec();
	*r1p = NULL;
	if (r2p) {
		*r2p = NULL;
	}
	rc = joinparamcheck(&li, &ri, NULL, sl, sr, __func__);
	if (rc == GDK_SUCCEED)
		rc = thetajoin(r1p, r2p, &li, &ri, sl, sr, opcode, estimate,
			       nil_matches, __func__, t0);
	bat_iterator_end(&li);
	bat_iterator_end(&ri);
	return rc;
}

gdk_return
BATjoin(BAT **r1p, BAT **r2p, BAT *l, BAT *r, BAT *sl, BAT *sr, bool nil_matches, BUN estimate)
{
	struct canditer lci, rci;
	bool lhash = false, rhash = false, lcand = false;
	bool plhash = false, prhash = false, rcand = false;
	bool swap;
	bat parent;
	double rcost = 0;
	double lcost = 0;
	gdk_return rc = GDK_FAIL;
	lng t0 = 0;
	BAT *r2 = NULL;
	BAT *lp = NULL;
	BAT *rp = NULL;

	TRC_DEBUG_IF(ALGO) t0 = GDKusec();

	BATiter li = bat_iterator(l);
	BATiter ri = bat_iterator(r);

	canditer_init_bi(&lci, &li, sl);
	canditer_init_bi(&rci, &ri, sr);

	if ((parent = VIEWtparentbi(&li)) != 0) {
		lp = BATdescriptor(parent);
		if (lp == NULL) {
			goto doreturn;
		}
		BATiter lpi = bat_iterator(lp);
		if (li.hseq == lpi.hseq &&
		    li.count == lpi.count &&
		    ATOMtype(li.type) == ATOMtype(lpi.type)) {
			l = lp;
			bat_iterator_end(&li);
			li = bat_iterator(l);
		} else {
			BBPunfix(lp->batCacheid);
			lp = NULL;
		}
		bat_iterator_end(&lpi);
	}
	if ((parent = VIEWtparentbi(&ri)) != 0) {
		rp = BATdescriptor(parent);
		if (rp == NULL) {
			goto doreturn;
		}
		BATiter rpi = bat_iterator(rp);
		if (ri.hseq == rpi.hseq &&
		    ri.count == rpi.count &&
		    ATOMtype(ri.type) == ATOMtype(rpi.type)) {
			r = rp;
			bat_iterator_end(&ri);
			ri = bat_iterator(r);
		} else {
			BBPunfix(rp->batCacheid);
			rp = NULL;
		}
		bat_iterator_end(&rpi);
	}

	if (li.type == TYPE_msk || mask_cand(l)) {
		l = BATunmask(l);
		if (l == NULL) {
			goto doreturn;
		}
		BBPreclaim(lp);
		lp = l;
		bat_iterator_end(&li);
		li = bat_iterator(l);
	}
	if (ri.type == TYPE_msk || mask_cand(r)) {
		r = BATunmask(r);
		if (r == NULL) {
			goto doreturn;
		}
		BBPreclaim(rp);
		rp = r;
		bat_iterator_end(&ri);
		ri = bat_iterator(r);
	}

	*r1p = NULL;
	if (r2p)
		*r2p = NULL;

	if ((rc = joinparamcheck(&li, &ri, NULL, sl, sr,
				 __func__)) != GDK_SUCCEED) {
		goto doreturn;
	}

	if (lci.ncand == 0 || rci.ncand == 0) {
		TRC_DEBUG(ALGO, "l=" ALGOBATFMT ","
			  "r=" ALGOBATFMT ",sl=" ALGOOPTBATFMT ","
			  "sr=" ALGOOPTBATFMT ",nil_matches=%d\n",
			  ALGOBATIPAR(&li), ALGOBATIPAR(&ri),
			  ALGOOPTBATPAR(sl), ALGOOPTBATPAR(sr),
			  nil_matches);
		rc = nomatch(r1p, r2p, NULL, &li, &ri, &lci,
			     0, false, false, 0, __func__, t0);
		goto doreturn;
	}

	swap = false;

	if (lci.ncand == 1 ||
	    (BATIordered(&li) && BATIordered_rev(&li) && BATIprops(&li)) ||
	    (li.type == TYPE_void && is_oid_nil(li.tseq))) {
		/* single value to join, use select */
		rc = selectjoin(r1p, r2p, NULL, &li, &ri, &lci, &rci,
				nil_matches, false, false, false, false, 0,
				t0, false, __func__);
		goto doreturn;
	} else if (rci.ncand == 1 ||
		   (BATIordered(&ri) && BATIordered_rev(&ri) &&
		    BATIprops(&ri)) ||
		   (ri.type == TYPE_void && is_oid_nil(ri.tseq))) {
		/* single value to join, use select */
		rc = selectjoin(r2p ? r2p : &r2, r1p, NULL, &ri, &li, &rci, &lci,
				nil_matches, false, false, false, false, 0,
				t0, true, __func__);
		if (rc == GDK_SUCCEED && r2p == NULL)
			BBPunfix(r2->batCacheid);
		goto doreturn;
	} else if (BATtdensebi(&ri) && rci.tpe == cand_dense) {
		/* use special implementation for dense right-hand side */
		rc = mergejoin_void(r1p, r2p, NULL, &li, &ri, &lci, &rci,
				    false, false, 0, t0, false, __func__);
		goto doreturn;
	} else if (BATtdensebi(&li) && lci.tpe == cand_dense) {
		/* use special implementation for dense right-hand side */
		rc = mergejoin_void(r2p ? r2p : &r2, r1p, NULL, &ri, &li, &rci, &lci,
				    false, false, 0, t0, true, __func__);
		if (rc == GDK_SUCCEED && r2p == NULL)
			BBPunfix(r2->batCacheid);
		goto doreturn;
	} else if ((BATIordered(&li) || BATIordered_rev(&li)) &&
		   (BATIordered(&ri) || BATIordered_rev(&ri))) {
		/* both sorted */
		(void) BATIprops(&li);
		(void) BATIprops(&ri);
		rc = mergejoin(r1p, r2p, NULL, &li, &ri, &lci, &rci,
			       nil_matches, false, false, false, false, false, false,
			       0, estimate, t0, false, __func__);
		goto doreturn;
	}

	lcost = joincost(&li, ri.ustr, rci.ncand, &lci, &lhash, &plhash, &lcand);
	rcost = joincost(&ri, li.ustr, lci.ncand, &rci, &rhash, &prhash, &rcand);
	if (lcost < 0 || rcost < 0) {
		rc = GDK_FAIL;
		goto doreturn;
	}

	/* if the cost of doing searches on l is lower than the cost
	 * of doing searches on r, we swap */
	swap = (lcost < rcost);

	if ((ri.type == TYPE_void && ri.vh != NULL) ||
	    ((BATIordered(&ri) || BATIordered_rev(&ri)) && BATIprops(&ri) &&
	     (lci.ncand * (log2((double) rci.ncand) + 1) < (swap ? lcost : rcost)))) {
		/* r is sorted and it is cheaper to do multiple binary
		 * searches than it is to use a hash */
		rc = mergejoin(r1p, r2p, NULL, &li, &ri, &lci, &rci,
			       nil_matches, false, false, false, false, false, false,
			       0, estimate, t0, false, __func__);
	} else if ((li.type == TYPE_void && li.vh != NULL) ||
		   ((BATIordered(&li) || BATIordered_rev(&li)) &&
		    BATIprops(&li) &&
		    (rci.ncand * (log2((double) lci.ncand) + 1) < (swap ? lcost : rcost)))) {
		/* l is sorted and it is cheaper to do multiple binary
		 * searches than it is to use a hash */
		rc = mergejoin(r2p ? r2p : &r2, r1p, NULL, &ri, &li, &rci, &lci,
			       nil_matches, false, false, false, false, false, false,
			       0, estimate, t0, true, __func__);
		if (rc == GDK_SUCCEED && r2p == NULL)
			BBPunfix(r2->batCacheid);
	} else if (swap) {
		if (li.vh &&
		    ri.vh &&
		    li.vh->parentid == ri.vh->parentid &&
		    BBP_desc(li.vh->parentid)->tvkey)
			rc = vkeyjoin(r2p ? r2p : &r2, r1p, NULL, &ri, &li, &rci, &lci,
				      nil_matches, false, false, false, false, false, false,
				      estimate, t0, true, lcand, 0,
				      __func__);
		else
			rc = hashjoin(r2p ? r2p : &r2, r1p, NULL, &ri, &li, &rci, &lci,
				      nil_matches, false, false, false, false, false, false,
				      estimate, t0, true, lhash, plhash, lcand, 0,
				      __func__);
		if (rc == GDK_SUCCEED && r2p == NULL)
			BBPunfix(r2->batCacheid);
	} else {
		if (li.vh &&
		    ri.vh &&
		    li.vh->parentid == ri.vh->parentid &&
		    BBP_desc(li.vh->parentid)->tvkey)
			rc = vkeyjoin(r1p, r2p, NULL, &li, &ri, &lci, &rci,
				      nil_matches, false, false, false, false, false, false,
				      estimate, t0, false, rcand, 0,
				      __func__);
		else
			rc = hashjoin(r1p, r2p, NULL, &li, &ri, &lci, &rci,
				      nil_matches, false, false, false, false, false, false,
				      estimate, t0, false, rhash, prhash, rcand, 0,
				      __func__);
	}
  doreturn:
	bat_iterator_end(&li);
	bat_iterator_end(&ri);
	BBPreclaim(lp);
	BBPreclaim(rp);
	return rc;
}

static gdk_return
bandjoin(BAT **r1p, BAT **r2p, BATiter *li, BATiter *ri, BAT *sl, BAT *sr,
	 const void *c1, const void *c2, bool linc, bool hinc, BUN estimate)
{
	lng t0 = 0;
	struct canditer lci, rci;
	const char *lvals, *rvals;
	int t;
	const char *vl, *vr;
	oid lastr = 0;		/* last value inserted into r2 */
	BUN nr;
	oid lo, ro;
	bool lskipped = false;	/* whether we skipped values in l */
	const void *nil = ATOMnilptr(li->type);
	bool (*eq)(const void *, const void *) = ATOMequal(li->type);
	gdk_return rc;

	TRC_DEBUG_IF(ALGO) t0 = GDKusec();

	size_t counter = 0;
	QryCtx *qry_ctx = MT_thread_get_qry_ctx();


	MT_thread_setalgorithm(__func__, NULL);
	*r1p = NULL;
	if (r2p) {
		*r2p = NULL;
	}
	if (joinparamcheck(li, ri, NULL, sl, sr, __func__) != GDK_SUCCEED) {
		return GDK_FAIL;
	}

	assert(ATOMtype(li->type) == ATOMtype(ri->type));

	t = ATOMtype(li->type);
	t = ATOMbasetype(t);

	canditer_init_bi(&lci, li, sl);
	canditer_init_bi(&rci, ri, sr);

	if (lci.ncand == 0 || rci.ncand == 0) {
		rc = nomatch(r1p, r2p, NULL, li, ri, &lci,
			     0, false, false, 0, __func__, t0);
		return rc;
	}

	switch (t) {
	case TYPE_bte:
		if (is_bte_nil(*(const bte *)c1) ||
		    is_bte_nil(*(const bte *)c2) ||
		    -*(const bte *)c1 > *(const bte *)c2 ||
		    ((!hinc || !linc) && -*(const bte *)c1 == *(const bte *)c2)) {
			rc = nomatch(r1p, r2p, NULL, li, ri, &lci,
				     0, false, false, 0, __func__, t0);
			return rc;
		}
		break;
	case TYPE_sht:
		if (is_sht_nil(*(const sht *)c1) ||
		    is_sht_nil(*(const sht *)c2) ||
		    -*(const sht *)c1 > *(const sht *)c2 ||
		    ((!hinc || !linc) && -*(const sht *)c1 == *(const sht *)c2)) {
			rc = nomatch(r1p, r2p, NULL, li, ri, &lci,
				     0, false, false, 0, __func__, t0);
			return rc;
		}
		break;
	case TYPE_int:
		if (is_int_nil(*(const int *)c1) ||
		    is_int_nil(*(const int *)c2) ||
		    -*(const int *)c1 > *(const int *)c2 ||
		    ((!hinc || !linc) && -*(const int *)c1 == *(const int *)c2)) {
			rc = nomatch(r1p, r2p, NULL, li, ri, &lci,
				     0, false, false, 0, __func__, t0);
			return rc;
		}
		break;
	case TYPE_lng:
		if (is_lng_nil(*(const lng *)c1) ||
		    is_lng_nil(*(const lng *)c2) ||
		    -*(const lng *)c1 > *(const lng *)c2 ||
		    ((!hinc || !linc) && -*(const lng *)c1 == *(const lng *)c2)) {
			rc = nomatch(r1p, r2p, NULL, li, ri, &lci,
				     0, false, false, 0, __func__, t0);
			return rc;
		}
		break;
#ifdef HAVE_HGE
	case TYPE_hge:
		if (is_hge_nil(*(const hge *)c1) ||
		    is_hge_nil(*(const hge *)c2) ||
		    -*(const hge *)c1 > *(const hge *)c2 ||
		    ((!hinc || !linc) && -*(const hge *)c1 == *(const hge *)c2)) {
			rc = nomatch(r1p, r2p, NULL, li, ri, &lci,
				     0, false, false, 0, __func__, t0);
			return rc;
		}
		break;
#endif
	case TYPE_flt:
		if (is_flt_nil(*(const flt *)c1) ||
		    is_flt_nil(*(const flt *)c2) ||
		    -*(const flt *)c1 > *(const flt *)c2 ||
		    ((!hinc || !linc) && -*(const flt *)c1 == *(const flt *)c2)) {
			rc = nomatch(r1p, r2p, NULL, li, ri, &lci,
				     0, false, false, 0, __func__, t0);
			return rc;
		}
		break;
	case TYPE_dbl:
		if (is_dbl_nil(*(const dbl *)c1) ||
		    is_dbl_nil(*(const dbl *)c2) ||
		    -*(const dbl *)c1 > *(const dbl *)c2 ||
		    ((!hinc || !linc) && -*(const dbl *)c1 == *(const dbl *)c2)) {
			rc = nomatch(r1p, r2p, NULL, li, ri, &lci,
				     0, false, false, 0, __func__, t0);
			return rc;
		}
		break;
	default:
		GDKerror("unsupported type\n");
		return GDK_FAIL;
	}

	BUN maxsize = joininitresults(r1p, r2p, NULL, lci.ncand, rci.ncand, false, false,
				      false, false, false, false, 0, estimate);
	if (maxsize == BUN_NONE)
		return GDK_FAIL;
	BAT *r1 = *r1p;
	BAT *r2 = r2p ? *r2p : NULL;

	lvals = (const char *) li->base;
	rvals = (const char *) ri->base;
	assert(ri->vh == NULL);

	assert(lvals != NULL);
	assert(rvals != NULL);

	r1->tkey = true;
	r1->tsorted = true;
	r1->trevsorted = true;
	if (r2) {
		r2->tkey = true;
		r2->tsorted = true;
		r2->trevsorted = true;
	}

	/* nested loop implementation for band join */
	for (BUN lidx = 0; lidx < lci.ncand; lidx++) {
		GDK_CHECK_TIMEOUT(qry_ctx, counter,
				GOTO_LABEL_TIMEOUT_HANDLER(bailout, qry_ctx));
		lo = canditer_next(&lci);
		vl = FVALUE(l, lo - li->hseq);
		if (eq(vl, nil))
			continue;
		nr = 0;
		canditer_reset(&rci);
		for (BUN ridx = 0; ridx < rci.ncand; ridx++) {
			ro = canditer_next(&rci);
			vr = FVALUE(r, ro - ri->hseq);
			switch (ATOMtype(li->type)) {
			case TYPE_bte: {
				if (is_bte_nil(*(const bte *) vr))
					continue;
				sht v1 = (sht) *(const bte *) vr, v2;
				v2 = v1;
				v1 -= *(const bte *)c1;
				if (*(const bte *)vl <= v1 &&
				    (!linc || *(const bte *)vl != v1))
					continue;
				v2 += *(const bte *)c2;
				if (*(const bte *)vl >= v2 &&
				    (!hinc || *(const bte *)vl != v2))
					continue;
				break;
			}
			case TYPE_sht: {
				if (is_sht_nil(*(const sht *) vr))
					continue;
				int v1 = (int) *(const sht *) vr, v2;
				v2 = v1;
				v1 -= *(const sht *)c1;
				if (*(const sht *)vl <= v1 &&
				    (!linc || *(const sht *)vl != v1))
					continue;
				v2 += *(const sht *)c2;
				if (*(const sht *)vl >= v2 &&
				    (!hinc || *(const sht *)vl != v2))
					continue;
				break;
			}
			case TYPE_int: {
				if (is_int_nil(*(const int *) vr))
					continue;
				lng v1 = (lng) *(const int *) vr, v2;
				v2 = v1;
				v1 -= *(const int *)c1;
				if (*(const int *)vl <= v1 &&
				    (!linc || *(const int *)vl != v1))
					continue;
				v2 += *(const int *)c2;
				if (*(const int *)vl >= v2 &&
				    (!hinc || *(const int *)vl != v2))
					continue;
				break;
			}
#ifdef HAVE_HGE
			case TYPE_lng: {
				if (is_lng_nil(*(const lng *) vr))
					continue;
				hge v1 = (hge) *(const lng *) vr, v2;
				v2 = v1;
				v1 -= *(const lng *)c1;
				if (*(const lng *)vl <= v1 &&
				    (!linc || *(const lng *)vl != v1))
					continue;
				v2 += *(const lng *)c2;
				if (*(const lng *)vl >= v2 &&
				    (!hinc || *(const lng *)vl != v2))
					continue;
				break;
			}
#else
#ifdef HAVE_INT128_T
			case TYPE_lng: {
				if (is_lng_nil(*(const lng *) vr))
					continue;
				int128_t v1 = (int128_t) *(const lng *) vr, v2;
				v2 = v1;
				v1 -= *(const lng *)c1;
				if (*(const lng *)vl <= v1 &&
				    (!linc || *(const lng *)vl != v1))
					continue;
				v2 += *(const lng *)c2;
				if (*(const lng *)vl >= v2 &&
				    (!hinc || *(const lng *)vl != v2))
					continue;
				break;
			}
#else
			case TYPE_lng: {
				if (is_lng_nil(*(const lng *) vr))
					continue;
				lng v1 = 0, v2 = 0;
				SUBI_WITH_CHECK(*(const lng *)vr,
					       *(const lng *)c1,
					       lng, v1,
					       GDK_lng_max,
					       do{if(*(const lng*)c1<0)goto nolmatch;else goto lmatch1;}while(false));
				if (*(const lng *)vl <= v1 &&
				    (!linc || *(const lng *)vl != v1))
					continue;
				  lmatch1:
				ADDI_WITH_CHECK(*(const lng *)vr,
					       *(const lng *)c2,
					       lng, v2,
					       GDK_lng_max,
					       do{if(*(const lng*)c2>0)goto nolmatch;else goto lmatch2;}while(false));
				if (*(const lng *)vl >= v2 &&
				    (!hinc || *(const lng *)vl != v2))
					continue;
				  lmatch2:
				break;
				  nolmatch:
				continue;
			}
#endif
#endif
#ifdef HAVE_HGE
			case TYPE_hge: {
				if (is_hge_nil(*(const hge *) vr))
					continue;
				hge v1 = 0, v2 = 0;
				SUBI_WITH_CHECK(*(const hge *)vr,
					       *(const hge *)c1,
					       hge, v1,
					       GDK_hge_max,
					       do{if(*(const hge*)c1<0)goto nohmatch;else goto hmatch1;}while(false));
				if (*(const hge *)vl <= v1 &&
				    (!linc || *(const hge *)vl != v1))
					continue;
				  hmatch1:
				ADDI_WITH_CHECK(*(const hge *)vr,
					       *(const hge *)c2,
					       hge, v2,
					       GDK_hge_max,
					       do{if(*(const hge*)c2>0)goto nohmatch;else goto hmatch2;}while(false));
				if (*(const hge *)vl >= v2 &&
				    (!hinc || *(const hge *)vl != v2))
					continue;
				  hmatch2:
				break;
				  nohmatch:
				continue;
			}
#endif
			case TYPE_flt: {
				if (is_flt_nil(*(const flt *) vr))
					continue;
				dbl v1 = (dbl) *(const flt *) vr, v2;
				v2 = v1;
				v1 -= *(const flt *)c1;
				if (*(const flt *)vl <= v1 &&
				    (!linc || *(const flt *)vl != v1))
					continue;
				v2 += *(const flt *)c2;
				if (*(const flt *)vl >= v2 &&
				    (!hinc || *(const flt *)vl != v2))
					continue;
				break;
			}
			case TYPE_dbl: {
				if (is_dbl_nil(*(const dbl *) vr))
					continue;
				dbl v1 = 0, v2 = 0;
				SUBF_WITH_CHECK(*(const dbl *)vr,
					       *(const dbl *)c1,
					       dbl, v1,
					       GDK_dbl_max,
					       do{if(*(const dbl*)c1<0)goto nodmatch;else goto dmatch1;}while(false));
				if (*(const dbl *)vl <= v1 &&
				    (!linc || *(const dbl *)vl != v1))
					continue;
				  dmatch1:
				ADDF_WITH_CHECK(*(const dbl *)vr,
					       *(const dbl *)c2,
					       dbl, v2,
					       GDK_dbl_max,
					       do{if(*(const dbl*)c2>0)goto nodmatch;else goto dmatch2;}while(false));
				if (*(const dbl *)vl >= v2 &&
				    (!hinc || *(const dbl *)vl != v2))
					continue;
				  dmatch2:
				break;
				  nodmatch:
				continue;
			}
			}
			if (maybeextend(r1, r2, NULL, 1, lci.next, lci.ncand, maxsize) != GDK_SUCCEED)
				goto bailout;
			if (BATcount(r1) > 0) {
				if (r2 && lastr + 1 != ro)
					r2->tseqbase = oid_nil;
				if (nr == 0) {
					r1->trevsorted = false;
					if (r2 == NULL) {
						/* nothing */
					} else if (lastr > ro) {
						r2->tsorted = false;
						r2->tkey = false;
					} else if (lastr < ro) {
						r2->trevsorted = false;
					} else {
						r2->tkey = false;
					}
				}
			}
			APPEND(r1, lo);
			if (r2) {
				APPEND(r2, ro);
			}
			lastr = ro;
			nr++;
		}
		if (nr > 1) {
			r1->tkey = false;
			r1->tseqbase = oid_nil;
			if (r2) {
				r2->trevsorted = false;
			}
		} else if (nr == 0) {
			lskipped = BATcount(r1) > 0;
		} else if (lskipped) {
			r1->tseqbase = oid_nil;
		}
	}
	/* also set other bits of heap to correct value to indicate size */
	BATsetcount(r1, BATcount(r1));
	if (r2) {
		BATsetcount(r2, BATcount(r2));
		assert(BATcount(r1) == BATcount(r2));
	}
	if (BATcount(r1) > 0) {
		if (BATtdense(r1))
			r1->tseqbase = ((oid *) r1->theap->base)[0];
		if (r2 && BATtdense(r2))
			r2->tseqbase = ((oid *) r2->theap->base)[0];
	} else {
		r1->tseqbase = 0;
		if (r2) {
			r2->tseqbase = 0;
		}
	}
	TRC_DEBUG(ALGO, "l=" ALGOBATFMT "," "r=" ALGOBATFMT
		  ",sl=" ALGOOPTBATFMT "," "sr=" ALGOOPTBATFMT ","
		  " -> " ALGOBATFMT "," ALGOOPTBATFMT
		  " (" LLFMT "usec)\n",
		  ALGOBATIPAR(li), ALGOBATIPAR(ri),
		  ALGOOPTBATPAR(sl), ALGOOPTBATPAR(sr),
		  ALGOBATPAR(r1), ALGOOPTBATPAR(r2),
		  GDKusec() - t0);
	return GDK_SUCCEED;

  bailout:
	BBPreclaim(r1);
	BBPreclaim(r2);
	return GDK_FAIL;
}

gdk_return
BATbandjoin(BAT **r1p, BAT **r2p, BAT *l, BAT *r, BAT *sl, BAT *sr,
	    const void *c1, const void *c2, bool linc, bool hinc, BUN estimate)
{
	BATiter li = bat_iterator(l);
	BATiter ri = bat_iterator(r);
	gdk_return rc = bandjoin(r1p, r2p, &li, &ri, sl, sr, c1, c2,
				 linc, hinc, estimate);
	bat_iterator_end(&li);
	bat_iterator_end(&ri);
	return rc;
}

#define LTany(a,b)	((*cmp)(a, b) < 0)
#define EQany(a,b)	((*eq)(a, b))
#define is_any_nil(v)	((v) == NULL || (*eq)((v), nil))

#define less3(a,b,i,t)	(is_##t##_nil(a) || is_##t##_nil(b) ? bit_nil : LT##t(a, b) || (i && EQ##t(a, b)))
#define grtr3(a,b,i,t)	(is_##t##_nil(a) || is_##t##_nil(b) ? bit_nil : LT##t(b, a) || (i && EQ##t(a, b)))
#define or3(a,b)	((a) == 1 || (b) == 1 ? 1 : is_bit_nil(a) || is_bit_nil(b) ? bit_nil : 0)
#define and3(a,b)	((a) == 0 || (b) == 0 ? 0 : is_bit_nil(a) || is_bit_nil(b) ? bit_nil : 1)
#define not3(a)		(is_bit_nil(a) ? bit_nil : !(a))

#define between3(v, lo, linc, hi, hinc, TYPE)				\
	and3(grtr3(v, lo, linc, TYPE), less3(v, hi, hinc, TYPE))

#define BETWEEN(v, lo, linc, hi, hinc, TYPE)				\
	(is_##TYPE##_nil(v)						\
	 ? bit_nil							\
	 : (bit) (anti							\
		  ? (symmetric						\
		     ? not3(or3(between3(v, lo, linc, hi, hinc, TYPE),	\
				between3(v, hi, hinc, lo, linc, TYPE)))	\
		     : not3(between3(v, lo, linc, hi, hinc, TYPE)))	\
		  : (symmetric						\
		     ? or3(between3(v, lo, linc, hi, hinc, TYPE),	\
			   between3(v, hi, hinc, lo, linc, TYPE))	\
		     : between3(v, lo, linc, hi, hinc, TYPE))))

static gdk_return
rangejoin(BAT *r1, BAT *r2, BATiter *li, BATiter *rli, BATiter *rhi,
	  struct canditer *lci, struct canditer *rci,
	  bool linc, bool hinc, bool anti, bool symmetric, BUN maxsize)
{
	if (!anti && !symmetric) {
		/* we'll need these */
		(void) BATIordered(li);
		(void) BATIordered_rev(li);
		(void) BATIprops(li);
	}
	const char *rlvals, *rhvals;
	const char *lvars, *rlvars, *rhvars;
	var_t off;
	const void *nil = ATOMnilptr(li->type);
	int (*cmp)(const void *, const void *) = ATOMcompare(li->type);
	bool (*eq)(const void *, const void *) = ATOMequal(li->type);
	int t;
	BUN cnt, ncnt, lncand = lci->ncand, rncand = rci->ncand;
	oid *restrict dst1, *restrict dst2;
	const void *vrl, *vrh;
	oid ro;
	oid rlval = oid_nil, rhval = oid_nil;
	int sorted = 0;		/* which output column is sorted */
	Heap *oidxh = NULL;

	QryCtx *qry_ctx = MT_thread_get_qry_ctx();

	assert(ATOMtype(li->type) == ATOMtype(rli->type));
	assert(ATOMtype(li->type) == ATOMtype(rhi->type));
	assert(rli->count == rhi->count);
	assert(rli->hseq == rhi->hseq);
	assert(r1->ttype == TYPE_oid);
	assert(r2 == NULL || r2->ttype == TYPE_oid);
	assert(r2 == NULL || BATcount(r1) == BATcount(r2));
	assert(li->type != TYPE_void || !is_oid_nil(li->tseq));
	assert(rli->type != TYPE_void || !is_oid_nil(rli->tseq));
	assert(rhi->type != TYPE_void || !is_oid_nil(rhi->tseq));

	TRC_DEBUG(ALGO, "l=" ALGOBATFMT ","
		  "rl=" ALGOBATFMT ",rh=" ALGOBATFMT ","
		  "sl=" ALGOOPTBATFMT ",sr=" ALGOOPTBATFMT ","
		  "anti=%s,symmetric=%s\n",
		  ALGOBATIPAR(li),
		  ALGOBATIPAR(rli),
		  ALGOBATIPAR(rhi),
		  ALGOOPTBATPAR(lci->s),
		  ALGOOPTBATPAR(rci->s),
		  anti ? "true" : "false",
		  symmetric ? "true" : "false");

	rlvals = rli->type == TYPE_void ? NULL : (const char *) rli->base;
	rhvals = rhi->type == TYPE_void ? NULL : (const char *) rhi->base;
	dst1 = (oid *) Tloc(r1, 0);
	dst2 = r2 ? (oid *) Tloc(r2, 0) : NULL;

	t = ATOMtype(li->type);
	t = ATOMbasetype(t);

	if (li->vh && li->type) {
		assert(rli->vh && rli->type);
		assert(rhi->vh && rhi->type);
		lvars = li->vh->base;
		rlvars = rli->vh->base;
		rhvars = rhi->vh->base;
	} else {
		assert(rli->vh == NULL);
		assert(rhi->vh == NULL);
		lvars = rlvars = rhvars = NULL;
	}

	if (!anti && !symmetric && !li->sorted && !li->revsorted) {
		(void) BATcheckorderidx(li->b);
		MT_lock_set(&li->b->batIdxLock);
		if ((oidxh = li->b->torderidx) != NULL)
			HEAPincref(oidxh);
		MT_lock_unset(&li->b->batIdxLock);
#if 0 /* needs checking */
		if (oidxh == NULL && VIEWtparentbi(li)) {
/* if enabled, need to fix/unfix parent bat */
			BAT *pb = BBP_desc(VIEWtparentbi(li));
			(void) BATcheckorderidx(pb);
			MT_lock_set(&pb->batIdxLock);
			if ((oidxh = pb->torderidx) != NULL) {
				HEAPincref(oidxh);
				bat_iterator_end(li);
				*li = bat_iterator(pb);
			}
			MT_lock_unset(&pb->batIdxLock);
		}
#endif
	}

	vrl = &rlval;
	vrh = &rhval;
	if (!anti && !symmetric && (li->sorted || li->revsorted || oidxh)) {
		/* left column is sorted, use binary search */
		sorted = 2;
		TIMEOUT_LOOP(rncand, qry_ctx) {
			BUN low, high;

			ro = canditer_next(rci);
			if (rlvals) {
				vrl = VALUE(rl, ro - rli->hseq);
			} else {
				/* TYPE_void */
				rlval = ro - rli->hseq + rli->tseq;
			}
			if (rhvals) {
				vrh = VALUE(rh, ro - rhi->hseq);
			} else {
				/* TYPE_void */
				rhval = ro - rhi->hseq + rhi->tseq;
			}
			if (eq(vrl, nil) || eq(vrh, nil))
				continue;
			if (li->sorted) {
				if (linc)
					low = SORTfndfirst(li->b, vrl);
				else
					low = SORTfndlast(li->b, vrl);
				if (hinc)
					high = SORTfndlast(li->b, vrh);
				else
					high = SORTfndfirst(li->b, vrh);
			} else  if (li->revsorted) {
				if (hinc)
					low = SORTfndfirst(li->b, vrh);
				else
					low = SORTfndlast(li->b, vrh);
				if (linc)
					high = SORTfndlast(li->b, vrl);
				else
					high = SORTfndfirst(li->b, vrl);
			} else {
				assert(oidxh);
				if (linc)
					low = ORDERfndfirst(li->b, oidxh, vrl);
				else
					low = ORDERfndlast(li->b, oidxh, vrl);
				if (hinc)
					high = ORDERfndlast(li->b, oidxh, vrh);
				else
					high = ORDERfndfirst(li->b, oidxh, vrh);
			}
			if (high <= low)
				continue;
			if (li->sorted || li->revsorted) {
				low = canditer_search(lci, low + li->hseq, true);
				high = canditer_search(lci, high + li->hseq, true);
				assert(high >= low);

				if (BATcapacity(r1) < BATcount(r1) + high - low) {
					cnt = BATcount(r1) + high - low + 1024;
					if (cnt > maxsize)
						cnt = maxsize;
					BATsetcount(r1, BATcount(r1));
					if (BATextend(r1, cnt) != GDK_SUCCEED)
						goto bailout;
					dst1 = (oid *) Tloc(r1, 0);
					if (r2) {
						BATsetcount(r2, BATcount(r2));
						if (BATextend(r2, cnt) != GDK_SUCCEED)
							goto bailout;
						assert(BATcapacity(r1) == BATcapacity(r2));
						dst2 = (oid *) Tloc(r2, 0);
					}
				}
				canditer_setidx(lci, low);
				while (low < high) {
					dst1[r1->batCount++] = canditer_next(lci);
					if (r2) {
						dst2[r2->batCount++] = ro;
					}
					low++;
				}
			} else {
				const oid *ord;

				assert(oidxh);
				ord = (const oid *) oidxh->base + ORDERIDXOFF;

				if (BATcapacity(r1) < BATcount(r1) + high - low) {
					cnt = BATcount(r1) + high - low + 1024;
					if (cnt > maxsize)
						cnt = maxsize;
					BATsetcount(r1, BATcount(r1));
					if (BATextend(r1, cnt) != GDK_SUCCEED)
						goto bailout;
					dst1 = (oid *) Tloc(r1, 0);
					if (r2) {
						BATsetcount(r2, BATcount(r2));
						if (BATextend(r2, cnt) != GDK_SUCCEED)
							goto bailout;
						assert(BATcapacity(r1) == BATcapacity(r2));
						dst2 = (oid *) Tloc(r2, 0);
					}
				}

				while (low < high) {
					if (canditer_contains(lci, ord[low])) {
						dst1[r1->batCount++] = ord[low];
						if (r2) {
							dst2[r2->batCount++] = ro;
						}
					}
					low++;
				}
			}
		}
		if (oidxh)
			HEAPdecref(oidxh, false);
		TIMEOUT_CHECK(qry_ctx, GOTO_LABEL_TIMEOUT_HANDLER(bailout, qry_ctx));
		cnt = BATcount(r1);
		assert(r2 == NULL || BATcount(r1) == BATcount(r2));
	} else {
		/* nested loop implementation */
		const void *vl;
		const char *lvals;
		oid lval;

		sorted = 1;
		lvals = li->type == TYPE_void ? NULL : (const char *) li->base;
		vl = &lval;
		TIMEOUT_LOOP(lncand, qry_ctx) {
			oid lo;

			lo = canditer_next(lci);
			if (lvals) {
				vl = VALUE(l, lo - li->hseq);
				if (eq(vl, nil))
					continue;
			} else {
				lval = lo - li->hseq + li->tseq;
			}
			canditer_reset(rci);
			for (BUN j = 0; j < rncand; j++) {
				ro = canditer_next(rci);
				if (rlvals) {
					vrl = VALUE(rl, ro - rli->hseq);
				} else {
					/* TYPE_void */
					rlval = ro - rli->hseq + rli->tseq;
				}
				if (rhvals) {
					vrh = VALUE(rh, ro - rhi->hseq);
				} else {
					/* TYPE_void */
					rhval = ro - rhi->hseq + rhi->tseq;
				}
				if (BETWEEN(vl, vrl, linc, vrh, hinc, any) != 1)
					continue;
				if (BATcount(r1) == BATcapacity(r1)) {
					BUN newcap = BATgrows(r1);
					if (newcap > maxsize)
						newcap = maxsize;
					BATsetcount(r1, BATcount(r1));
					if (BATextend(r1, newcap) != GDK_SUCCEED)
						goto bailout;
					dst1 = (oid *) Tloc(r1, 0);
					if (r2) {
						BATsetcount(r2, BATcount(r2));
						if (BATextend(r2, newcap) != GDK_SUCCEED)
							goto bailout;
						assert(BATcapacity(r1) == BATcapacity(r2));
						dst2 = (oid *) Tloc(r2, 0);
					}
				}
				dst1[r1->batCount++] = lo;
				if (r2) {
					dst2[r2->batCount++] = ro;
				}
			}
		}
		TIMEOUT_CHECK(qry_ctx, GOTO_LABEL_TIMEOUT_HANDLER(bailout, qry_ctx));
		cnt = BATcount(r1);
		assert(r2 == NULL || BATcount(r1) == BATcount(r2));
	}

	/* also set other bits of heap to correct value to indicate size */
	BATsetcount(r1, cnt);

	/* set properties using an extra scan (usually not complete) */
	dst1 = (oid *) Tloc(r1, 0);
	r1->tkey = true;
	r1->tsorted = true;
	r1->trevsorted = true;
	r1->tseqbase = 0;
	r1->tnil = false;
	r1->tnonil = true;
	for (ncnt = 1; ncnt < cnt; ncnt++) {
		if (dst1[ncnt - 1] == dst1[ncnt]) {
			r1->tseqbase = oid_nil;
			r1->tkey = false;
		} else if (dst1[ncnt - 1] < dst1[ncnt]) {
			r1->trevsorted = false;
			if (dst1[ncnt - 1] + 1 != dst1[ncnt])
				r1->tseqbase = oid_nil;
		} else {
			assert(sorted != 1);
			r1->tsorted = false;
			r1->tseqbase = oid_nil;
			r1->tkey = false;
		}
		if (!(r1->trevsorted | BATtdense(r1) | r1->tkey | ((sorted != 1) & r1->tsorted)))
			break;
	}
	if (BATtdense(r1))
		r1->tseqbase = cnt > 0 ? dst1[0] : 0;
	if (r2) {
		BATsetcount(r2, cnt);
		dst2 = (oid *) Tloc(r2, 0);
		r2->tkey = true;
		r2->tsorted = true;
		r2->trevsorted = true;
		r2->tseqbase = 0;
		r2->tnil = false;
		r2->tnonil = true;
		for (ncnt = 1; ncnt < cnt; ncnt++) {
			if (dst2[ncnt - 1] == dst2[ncnt]) {
				r2->tseqbase = oid_nil;
				r2->tkey = false;
			} else if (dst2[ncnt - 1] < dst2[ncnt]) {
				r2->trevsorted = false;
				if (dst2[ncnt - 1] + 1 != dst2[ncnt])
					r2->tseqbase = oid_nil;
			} else {
				assert(sorted != 2);
				r2->tsorted = false;
				r2->tseqbase = oid_nil;
				r2->tkey = false;
			}
			if (!(r2->trevsorted | BATtdense(r2) | r2->tkey | ((sorted != 2) & r2->tsorted)))
				break;
		}
		if (BATtdense(r2))
			r2->tseqbase = cnt > 0 ? dst2[0] : 0;
	}
	TRC_DEBUG(ALGO, "l=%s,rl=%s,rh=%s -> "
		  "(" ALGOBATFMT "," ALGOOPTBATFMT ")\n",
		  BATgetId(li->b), BATgetId(rli->b), BATgetId(rhi->b),
		  ALGOBATPAR(r1), ALGOOPTBATPAR(r2));
	return GDK_SUCCEED;

  bailout:
	BBPreclaim(r1);
	BBPreclaim(r2);
	return GDK_FAIL;
}

gdk_return
BATrangejoin(BAT **r1p, BAT **r2p, BAT *l, BAT *rl, BAT *rh,
	     BAT *sl, BAT *sr, bool linc, bool hinc, bool anti, bool symmetric,
	     BUN estimate)
{
	struct canditer lci, rci;
	BAT *r1 = NULL, *r2 = NULL;
	BUN maxsize;
	lng t0 = 0;
	BATiter li = bat_iterator(l);
	BATiter rli = bat_iterator(rl);
	BATiter rhi = bat_iterator(rh);
	gdk_return rc;

	TRC_DEBUG_IF(ALGO) t0 = GDKusec();
	*r1p = NULL;
	if (r2p) {
		*r2p = NULL;
	}
	if ((rc = joinparamcheck(&li, &rli, &rhi, sl, sr, __func__)) != GDK_SUCCEED) {
		goto doreturn;
	}
	canditer_init_bi(&lci, &li, sl);
	canditer_init_bi(&rci, &rli, sr);
	if (lci.ncand == 0 ||
	    rci.ncand == 0 ||
	    (li.type == TYPE_void && is_oid_nil(li.tseq)) ||
	    ((rli.type == TYPE_void && is_oid_nil(rli.tseq)) &&
	     (rhi.type == TYPE_void && is_oid_nil(rhi.tseq)))) {
		/* trivial: empty input */
		rc = nomatch(r1p, r2p, NULL, &li, &rli, &lci, 0, false, false,
			     0, __func__, t0);
	} else if (rl->ttype == TYPE_void && is_oid_nil(rli.tseq)) {
		if (!anti)
			rc = nomatch(r1p, r2p, NULL, &li, &rli, &lci, 0, false,
				     false, 0, __func__, t0);
		else
			rc = thetajoin(r1p, r2p, &li, &rhi, sl, sr, MASK_GT,
				       estimate, false, __func__, t0);
	} else if (rh->ttype == TYPE_void && is_oid_nil(rhi.tseq)) {
		if (!anti)
			rc = nomatch(r1p, r2p, NULL, &li, &rli, &lci, 0, false,
				     false, 0, __func__, t0);
		else
			rc = thetajoin(r1p, r2p, &li, &rli, sl, sr, MASK_LT,
				       estimate, false, __func__, t0);
	} else {
		if ((maxsize = joininitresults(&r1, r2p ? &r2 : NULL, NULL,
					       sl ? BATcount(sl) : li.count,
					       sr ? BATcount(sr) : rli.count,
					       false, false, false, false,
					       false, false, 0,
					       estimate)) == BUN_NONE)
			return GDK_FAIL;
		*r1p = r1;
		if (r2p) {
			*r2p = r2;
		}
		if (maxsize == 0)
			rc = GDK_SUCCEED;
		else
			rc = rangejoin(r1, r2, &li, &rli, &rhi, &lci, &rci,
				       linc, hinc, anti, symmetric, maxsize);
	}
  doreturn:
	bat_iterator_end(&li);
	bat_iterator_end(&rli);
	bat_iterator_end(&rhi);
	return rc;
}
