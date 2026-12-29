/*
 * SPDX-License-Identifier: MPL-2.0
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0.  If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * For copyright information, see the file debian/copyright.
 */

#define dec_round_body		FUN(TYPE, dec_round_body)
#define dec_round_wrap		FUN(TYPE, dec_round_wrap)
#define bat_dec_round_wrap	FUN(TYPE, bat_dec_round_wrap)
#define bat_dec_round_wrap_cst	FUN(TYPE, bat_dec_round_wrap_cst)
#define bat_dec_round_wrap_nocst	FUN(TYPE, bat_dec_round_wrap_nocst)
#define round_body		FUN(TYPE, round_body)
#define round_wrap		FUN(TYPE, round_wrap)
#define bat_round_wrap		FUN(TYPE, bat_round_wrap)
#define bat_round_wrap_cst	FUN(TYPE, bat_round_wrap_cst)
#define bat_round_wrap_nocst	FUN(TYPE, bat_round_wrap_nocst)
#define trunc_wrap		FUN(TYPE, trunc_wrap)

static inline TYPE
dec_round_body(TYPE v, TYPE r)
{
	assert(!ISNIL(TYPE)(v));

	return v / r;
}

str
dec_round_wrap(Client ctx, TYPE *res, const TYPE *v, const TYPE *r)
{
	(void) ctx;
	/* basic sanity checks */
	assert(res && v);
	TYPE rr = *r;

	if (ISNIL(TYPE)(rr))
		throw(MAL, "round", SQLSTATE(42000) "Argument 2 to round function cannot be null");
	if (rr <= 0)
		throw(MAL, "round", SQLSTATE(42000) "Argument 2 to round function must be positive");
	*res = ISNIL(TYPE)(*v) ? NIL(TYPE) : dec_round_body(*v, rr);
	if (isinf(*res))
		throw(MAL, "round", SQLSTATE(22003) "Overflow in round");
	return MAL_SUCCEED;
}

str
bat_dec_round_wrap(Client cntxt, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	BAT *bn = NULL, *b = NULL, *bs = NULL;
	TYPE *restrict src, *restrict dst, x, r = *(TYPE *)getArgReference(stk, pci, 2);
	str msg = MAL_SUCCEED;
	bool nils = false, btsorted = false, btrevsorted = false;
	struct canditer ci1 = {0};
	oid off1;
	bat *res = getArgReference_bat(stk, pci, 0), *bid = getArgReference_bat(stk, pci, 1),
		*sid1 = pci->argc == 4 ? getArgReference_bat(stk, pci, 3) : NULL;
	BATiter bi;

	(void) cntxt;
	(void) mb;
	if (ISNIL(TYPE)(r)) {
		msg = createException(MAL, "round", SQLSTATE(42000) "Argument 2 to round function cannot be null");
		goto bailout;
	}
	if (r <= 0) {
		msg = createException(MAL, "round", SQLSTATE(42000) "Argument 2 to round function must be positive");
		goto bailout;
	}
	if (!(b = BATdescriptor(*bid))) {
		msg = createException(MAL, "round", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto bailout;
	}
	if (b->ttype != TPE(TYPE)) {
		msg = createException(MAL, "round", SQLSTATE(42000) "Argument 1 must have a " STRING(TYPE) " tail");
		goto bailout;
	}
	if (sid1 && !is_bat_nil(*sid1) && !(bs = BATdescriptor(*sid1))) {
		msg = createException(MAL, "round", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto bailout;
	}
	bi = bat_iterator(b);
	canditer_init_bi(&ci1, &bi, bs);
	if (!(bn = COLnew(ci1.hseq, TPE(TYPE), ci1.ncand, TRANSIENT))) {
		bat_iterator_end(&bi);
		msg = createException(MAL, "round", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto bailout;
	}

	off1 = b->hseqbase;
	src = (TYPE *) bi.base;
	dst = (TYPE *) Tloc(bn, 0);
	if (ci1.tpe == cand_dense) {
		for (BUN i = 0; i < ci1.ncand; i++) {
			oid p1 = (canditer_next_dense(&ci1) - off1);
			x = src[p1];

			if (ISNIL(TYPE)(x)) {
				dst[i] = NIL(TYPE);
				nils = true;
			} else {
				dst[i] = dec_round_body(x, r);
				if (isinf(dst[i])) {
					msg = createException(MAL, "round", SQLSTATE(22003) "Overflow in round");
					goto bailout1;
				}
			}
		}
	} else {
		for (BUN i = 0; i < ci1.ncand; i++) {
			oid p1 = (canditer_next(&ci1) - off1);
			x = src[p1];

			if (ISNIL(TYPE)(x)) {
				dst[i] = NIL(TYPE);
				nils = true;
			} else {
				dst[i] = dec_round_body(x, r);
				if (isinf(dst[i])) {
					msg = createException(MAL, "round", SQLSTATE(22003) "Overflow in round");
					goto bailout1;
				}
			}
		}
	}
	btsorted = bi.sorted;
	btrevsorted = bi.revsorted;
bailout1:
	bat_iterator_end(&bi);
bailout:
	finalize_ouput_copy_sorted_property(res, bn, msg, nils, ci1.ncand, btsorted, btrevsorted);
	unfix_inputs(2, b, bs);
	return msg;
}

str
bat_dec_round_wrap_cst(Client cntxt, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	BAT *bn = NULL, *b = NULL, *bs = NULL;
	TYPE *restrict src, *restrict dst, x = *(TYPE *)getArgReference(stk, pci, 1), r;
	str msg = MAL_SUCCEED;
	bool nils = false;
	struct canditer ci1 = {0};
	oid off1;
	bat *res = getArgReference_bat(stk, pci, 0), *bid = getArgReference_bat(stk, pci, 2),
		*sid1 = pci->argc == 4 ? getArgReference_bat(stk, pci, 3) : NULL;
	BATiter bi;

	(void) cntxt;
	(void) mb;
	if (!(b = BATdescriptor(*bid))) {
		msg = createException(MAL, "round", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto bailout;
	}
	if (b->ttype != TPE(TYPE)) {
		msg = createException(MAL, "round", SQLSTATE(42000) "Argument 2 must have a " STRING(TYPE) " tail");
		goto bailout;
	}
	if (sid1 && !is_bat_nil(*sid1) && !(bs = BATdescriptor(*sid1))) {
		msg = createException(MAL, "round", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto bailout;
	}
	bi = bat_iterator(b);
	canditer_init_bi(&ci1, &bi, bs);
	if (!(bn = COLnew(ci1.hseq, TPE(TYPE), ci1.ncand, TRANSIENT))) {
		bat_iterator_end(&bi);
		msg = createException(MAL, "round", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto bailout;
	}

	off1 = b->hseqbase;
	src = (TYPE *) bi.base;
	dst = (TYPE *) Tloc(bn, 0);
	if (ci1.tpe == cand_dense) {
		for (BUN i = 0; i < ci1.ncand; i++) {
			oid p1 = (canditer_next_dense(&ci1) - off1);
			r = src[p1];

			if (ISNIL(TYPE)(r)) {
				msg = createException(MAL, "round", SQLSTATE(42000) "Argument 2 to round function cannot be null");
				goto bailout1;
			} else if (r <= 0) {
				msg = createException(MAL, "round", SQLSTATE(42000) "Argument 2 to round function must be positive");
				goto bailout1;
			} else if (ISNIL(TYPE)(x)) {
				dst[i] = NIL(TYPE);
				nils = true;
			} else {
				dst[i] = dec_round_body(x, r);
				if (isinf(dst[i])) {
					msg = createException(MAL, "round", SQLSTATE(22003) "Overflow in round");
					goto bailout1;
				}
			}
		}
	} else {
		for (BUN i = 0; i < ci1.ncand; i++) {
			oid p1 = (canditer_next(&ci1) - off1);
			r = src[p1];

			if (ISNIL(TYPE)(r)) {
				msg = createException(MAL, "round", SQLSTATE(42000) "Argument 2 to round function cannot be null");
				goto bailout1;
			} else if (r <= 0) {
				msg = createException(MAL, "round", SQLSTATE(42000) "Argument 2 to round function must be positive");
				goto bailout1;
			} else if (ISNIL(TYPE)(x)) {
				dst[i] = NIL(TYPE);
				nils = true;
			} else {
				dst[i] = dec_round_body(x, r);
				if (isinf(dst[i])) {
					msg = createException(MAL, "round", SQLSTATE(22003) "Overflow in round");
					goto bailout1;
				}
			}
		}
	}
bailout1:
	bat_iterator_end(&bi);

bailout:
	finalize_ouput_copy_sorted_property(res, bn, msg, nils, ci1.ncand, false, false/* don't propagate here*/);
	unfix_inputs(2, b, bs);
	return msg;
}

str
bat_dec_round_wrap_nocst(Client cntxt, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	BAT *bn = NULL, *left = NULL, *lefts = NULL, *right = NULL, *rights = NULL;
	TYPE *src1, *src2, *restrict dst, x, rr;
	str msg = MAL_SUCCEED;
	bool nils = false;
	struct canditer ci1 = {0}, ci2 = {0};
	oid off1, off2;
	bat *res = getArgReference_bat(stk, pci, 0), *l = getArgReference_bat(stk, pci, 1),
		*r = getArgReference_bat(stk, pci, 2),
		*sid1 = pci->argc == 5 ? getArgReference_bat(stk, pci, 3) : NULL,
		*sid2 = pci->argc == 5 ? getArgReference_bat(stk, pci, 4) : NULL;
	BATiter lefti, righti;

	(void) cntxt;
	(void) mb;
	if (!(left = BATdescriptor(*l)) || !(right = BATdescriptor(*r))) {
		msg = createException(MAL, "round", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto bailout;
	}
	if (left->ttype != TPE(TYPE) || right->ttype != TPE(TYPE)) {
		msg = createException(MAL, "round", SQLSTATE(42000) "Arguments must have a " STRING(TYPE) " tail");
		goto bailout;
	}
	if ((sid1 && !is_bat_nil(*sid1) && !(lefts = BATdescriptor(*sid1))) || (sid2 && !is_bat_nil(*sid2) && !(rights = BATdescriptor(*sid2)))) {
		msg = createException(MAL, "round", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto bailout;
	}
	lefti = bat_iterator(left);
	righti = bat_iterator(right);
	canditer_init_bi(&ci1, &lefti, lefts);
	canditer_init_bi(&ci2, &righti, rights);
	if (ci2.ncand != ci1.ncand || ci1.hseq != ci2.hseq) {
		bat_iterator_end(&lefti);
		bat_iterator_end(&righti);
		msg = createException(MAL, "round", ILLEGAL_ARGUMENT " Requires bats of identical size");
		goto bailout;
	}
	if (!(bn = COLnew(ci1.hseq, TPE(TYPE), ci1.ncand, TRANSIENT))) {
		bat_iterator_end(&lefti);
		bat_iterator_end(&righti);
		msg = createException(MAL, "round", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto bailout;
	}

	off1 = left->hseqbase;
	off2 = right->hseqbase;
	src1 = (TYPE *) lefti.base;
	src2 = (TYPE *) righti.base;
	dst = (TYPE *) Tloc(bn, 0);
	if (ci1.tpe == cand_dense && ci2.tpe == cand_dense) {
		for (BUN i = 0; i < ci1.ncand; i++) {
			oid p1 = (canditer_next_dense(&ci1) - off1), p2 = (canditer_next_dense(&ci2) - off2);
			x = src1[p1];
			rr = src2[p2];

			if (ISNIL(TYPE)(rr)) {
				msg = createException(MAL, "round", SQLSTATE(42000) "Argument 2 to round function cannot be null");
				goto bailout1;
			} else if (rr <= 0) {
				msg = createException(MAL, "round", SQLSTATE(42000) "Argument 2 to round function must be positive");
				goto bailout1;
			} else if (ISNIL(TYPE)(x)) {
				dst[i] = NIL(TYPE);
				nils = true;
			} else {
				dst[i] = dec_round_body(x, rr);
				if (isinf(dst[i])) {
					msg = createException(MAL, "round", SQLSTATE(22003) "Overflow in round");
					goto bailout1;
				}
			}
		}
	} else {
		for (BUN i = 0; i < ci1.ncand; i++) {
			oid p1 = (canditer_next(&ci1) - off1), p2 = (canditer_next(&ci2) - off2);
			x = src1[p1];
			rr = src2[p2];

			if (ISNIL(TYPE)(rr)) {
				msg = createException(MAL, "round", SQLSTATE(42000) "Argument 2 to round function cannot be null");
				goto bailout1;
			} else if (rr <= 0) {
				msg = createException(MAL, "round", SQLSTATE(42000) "Argument 2 to round function must be positive");
				goto bailout1;
			} else if (ISNIL(TYPE)(x)) {
				dst[i] = NIL(TYPE);
				nils = true;
			} else {
				dst[i] = dec_round_body(x, rr);
				if (isinf(dst[i])) {
					msg = createException(MAL, "round", SQLSTATE(22003) "Overflow in round");
					goto bailout1;
				}
			}
		}
	}
bailout1:
	bat_iterator_end(&lefti);
	bat_iterator_end(&righti);

bailout:
	finalize_ouput_copy_sorted_property(res, bn, msg, nils, ci1.ncand, false, false/* don't propagate here*/);
	unfix_inputs(4, left, lefts, right, rights);
	return msg;
}

static inline TYPE
round_body(TYPE v, int r)
{
	TYPE res = NIL(TYPE);

	assert(!ISNIL(TYPE)(v));

	if (r < 0) {
		int d = -r;
		TYPE rnd = (TYPE) (scales[d] >> 1);
		if (v < 0)
			res = (TYPE) -(floor((-v + rnd) / (TYPE) scales[d]) * scales[d]);
		else
			res = (TYPE) (floor((v + rnd) / (TYPE) scales[d]) * scales[d]);
	} else if (r > 0) {
		int d = r;
		if (v < 0)
			res = (TYPE) -(floor(-v * (TYPE) scales[d] + .5) / scales[d]);
		else
			res = (TYPE) (floor(v * (TYPE) scales[d] + .5) / scales[d]);
	} else {
		res = (TYPE) round(v);
	}
	return res;
}

str
round_wrap(Client ctx, TYPE *res, const TYPE *v, const bte *r)
{
	(void) ctx;
	/* basic sanity checks */
	assert(res && v && r);
	bte rr = *r;

	if (is_bte_nil(rr))
		throw(MAL, "round", SQLSTATE(42000) "Number of digits cannot be NULL");
	if ((size_t) abs(rr) >= countof(scales))
		throw(MAL, "round", SQLSTATE(42000) "Digits out of bounds");
	*res = (ISNIL(TYPE)(*v)) ? NIL(TYPE) : round_body(*v, rr);
	if (isinf(*res))
		throw(MAL, "round", SQLSTATE(22003) "Overflow in round");
	return MAL_SUCCEED;
}

str
bat_round_wrap(Client cntxt, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	BAT *bn = NULL, *b = NULL, *bs = NULL;
	TYPE *restrict src, *restrict dst, x;
	bte r = *getArgReference_bte(stk, pci, 2);
	str msg = MAL_SUCCEED;
	bool nils = false, btsorted = false, btrevsorted = false;
	struct canditer ci1 = {0};
	oid off1;
	bat *res = getArgReference_bat(stk, pci, 0), *bid = getArgReference_bat(stk, pci, 1),
		*sid1 = pci->argc == 4 ? getArgReference_bat(stk, pci, 3) : NULL;
	BATiter bi;

	(void) cntxt;
	(void) mb;
	if (is_bte_nil(r)) {
		msg = createException(MAL, "round", SQLSTATE(42000) "Number of digits cannot be NULL");
		goto bailout;
	}
	if ((size_t) abs(r) >= countof(scales)) {
		msg = createException(MAL, "round", SQLSTATE(42000) "Digits out of bounds");
		goto bailout;
	}
	if (!(b = BATdescriptor(*bid))) {
		msg = createException(MAL, "round", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto bailout;
	}
	if (b->ttype != TPE(TYPE)) {
		msg = createException(MAL, "round", SQLSTATE(42000) "Argument 1 must have a " STRING(TYPE) " tail");
		goto bailout;
	}
	if (sid1 && !is_bat_nil(*sid1) && !(bs = BATdescriptor(*sid1))) {
		msg = createException(MAL, "round", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto bailout;
	}
	bi = bat_iterator(b);
	canditer_init_bi(&ci1, &bi, bs);
	if (!(bn = COLnew(ci1.hseq, TPE(TYPE), ci1.ncand, TRANSIENT))) {
		bat_iterator_end(&bi);
		msg = createException(MAL, "round", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto bailout;
	}

	off1 = b->hseqbase;
	src = (TYPE *) bi.base;
	dst = (TYPE *) Tloc(bn, 0);
	if (ci1.tpe == cand_dense) {
		for (BUN i = 0; i < ci1.ncand; i++) {
			oid p1 = (canditer_next_dense(&ci1) - off1);
			x = src[p1];

			if (ISNIL(TYPE)(x)) {
				dst[i] = NIL(TYPE);
				nils = true;
			} else {
				dst[i] = round_body(x, r);
				if (isinf(dst[i])) {
					msg = createException(MAL, "round", SQLSTATE(22003) "Overflow in round");
					goto bailout1;
				}
			}
		}
	} else {
		for (BUN i = 0; i < ci1.ncand; i++) {
			oid p1 = (canditer_next(&ci1) - off1);
			x = src[p1];

			if (ISNIL(TYPE)(x)) {
				dst[i] = NIL(TYPE);
				nils = true;
			} else {
				dst[i] = round_body(x, r);
				if (isinf(dst[i])) {
					msg = createException(MAL, "round", SQLSTATE(22003) "Overflow in round");
					goto bailout1;
				}
			}
		}
	}
	btsorted = bi.sorted;
	btrevsorted = bi.revsorted;
bailout1:
	bat_iterator_end(&bi);
bailout:
	finalize_ouput_copy_sorted_property(res, bn, msg, nils, ci1.ncand, btsorted, btrevsorted);
	unfix_inputs(2, b, bs);
	return msg;
}

str
bat_round_wrap_cst(Client cntxt, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	BAT *bn = NULL, *b = NULL, *bs = NULL;
	TYPE *restrict dst, x = *(TYPE *)getArgReference(stk, pci, 1);
	bte *restrict src, r;
	str msg = MAL_SUCCEED;
	bool nils = false;
	struct canditer ci1 = {0};
	oid off1;
	bat *res = getArgReference_bat(stk, pci, 0), *bid = getArgReference_bat(stk, pci, 2),
		*sid1 = pci->argc == 4 ? getArgReference_bat(stk, pci, 3) : NULL;
	BATiter bi;

	(void) cntxt;
	(void) mb;
	if (!(b = BATdescriptor(*bid))) {
		msg = createException(MAL, "round", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto bailout;
	}
	if (b->ttype != TYPE_bte) {
		msg = createException(MAL, "round", SQLSTATE(42000) "Argument 2 must have a bte tail");
		goto bailout;
	}
	if (sid1 && !is_bat_nil(*sid1) && !(bs = BATdescriptor(*sid1))) {
		msg = createException(MAL, "round", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto bailout;
	}
	bi = bat_iterator(b);
	canditer_init_bi(&ci1, &bi, bs);
	if (!(bn = COLnew(ci1.hseq, TPE(TYPE), ci1.ncand, TRANSIENT))) {
		bat_iterator_end(&bi);
		msg = createException(MAL, "round", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto bailout;
	}

	off1 = b->hseqbase;
	src = (bte *) bi.base;
	dst = (TYPE *) Tloc(bn, 0);
	if (ci1.tpe == cand_dense) {
		for (BUN i = 0; i < ci1.ncand; i++) {
			oid p1 = (canditer_next_dense(&ci1) - off1);
			r = src[p1];

			if (is_bte_nil(r)) {
				msg = createException(MAL, "round", SQLSTATE(42000) "Number of digits cannot be NULL");
				goto bailout1;
			} else if ((size_t) abs(r) >= countof(scales)) {
				msg = createException(MAL, "round", SQLSTATE(42000) "Digits out of bounds");
				goto bailout1;
			} else if (ISNIL(TYPE)(x)) {
				dst[i] = NIL(TYPE);
				nils = true;
			} else {
				dst[i] = round_body(x, r);
				if (isinf(dst[i])) {
					msg = createException(MAL, "round", SQLSTATE(22003) "Overflow in round");
					goto bailout1;
				}
			}
		}
	} else {
		for (BUN i = 0; i < ci1.ncand; i++) {
			oid p1 = (canditer_next(&ci1) - off1);
			r = src[p1];

			if (is_bte_nil(r)) {
				msg = createException(MAL, "round", SQLSTATE(42000) "Number of digits cannot be NULL");
				goto bailout1;
			} else if ((size_t) abs(r) >= countof(scales)) {
				msg = createException(MAL, "round", SQLSTATE(42000) "Digits out of bounds");
				goto bailout1;
			} else if (ISNIL(TYPE)(x)) {
				dst[i] = NIL(TYPE);
				nils = true;
			} else {
				dst[i] = round_body(x, r);
				if (isinf(dst[i])) {
					msg = createException(MAL, "round", SQLSTATE(22003) "Overflow in round");
					goto bailout1;
				}
			}
		}
	}
bailout1:
	bat_iterator_end(&bi);

bailout:
	finalize_ouput_copy_sorted_property(res, bn, msg, nils, ci1.ncand, false, false/* don't propagate here*/);
	unfix_inputs(2, b, bs);
	return msg;
}

str
bat_round_wrap_nocst(Client cntxt, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	BAT *bn = NULL, *left = NULL, *lefts = NULL, *right = NULL, *rights = NULL;
	TYPE *src1, *restrict dst, x;
	bte *src2, rr;
	str msg = MAL_SUCCEED;
	bool nils = false;
	struct canditer ci1 = {0}, ci2 = {0};
	oid off1, off2;
	bat *res = getArgReference_bat(stk, pci, 0), *l = getArgReference_bat(stk, pci, 1),
		*r = getArgReference_bat(stk, pci, 2),
		*sid1 = pci->argc == 5 ? getArgReference_bat(stk, pci, 3) : NULL,
		*sid2 = pci->argc == 5 ? getArgReference_bat(stk, pci, 4) : NULL;
	BATiter lefti, righti;

	(void) cntxt;
	(void) mb;
	if (!(left = BATdescriptor(*l)) || !(right = BATdescriptor(*r))) {
		msg = createException(MAL, "round", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto bailout;
	}
	if (left->ttype != TPE(TYPE)) {
		msg = createException(MAL, "round", SQLSTATE(42000) "Argument 1 must have a " STRING(TYPE) " tail");
		goto bailout;
	}
	if (right->ttype != TYPE_bte) {
		msg = createException(MAL, "round", SQLSTATE(42000) "Argument 2 must have a bte tail");
		goto bailout;
	}
	if ((sid1 && !is_bat_nil(*sid1) && !(lefts = BATdescriptor(*sid1))) || (sid2 && !is_bat_nil(*sid2) && !(rights = BATdescriptor(*sid2)))) {
		msg = createException(MAL, "round", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto bailout;
	}
	lefti = bat_iterator(left);
	righti = bat_iterator(right);
	canditer_init_bi(&ci1, &lefti, lefts);
	canditer_init_bi(&ci2, &righti, rights);
	if (ci2.ncand != ci1.ncand || ci1.hseq != ci2.hseq) {
		bat_iterator_end(&lefti);
		bat_iterator_end(&righti);
		msg = createException(MAL, "round", ILLEGAL_ARGUMENT " Requires bats of identical size");
		goto bailout;
	}
	if (!(bn = COLnew(ci1.hseq, TPE(TYPE), ci1.ncand, TRANSIENT))) {
		bat_iterator_end(&lefti);
		bat_iterator_end(&righti);
		msg = createException(MAL, "round", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto bailout;
	}

	off1 = left->hseqbase;
	off2 = right->hseqbase;
	src1 = (TYPE *) lefti.base;
	src2 = (bte *) righti.base;
	dst = (TYPE *) Tloc(bn, 0);
	if (ci1.tpe == cand_dense && ci2.tpe == cand_dense) {
		for (BUN i = 0; i < ci1.ncand; i++) {
			oid p1 = (canditer_next_dense(&ci1) - off1), p2 = (canditer_next_dense(&ci2) - off2);
			x = src1[p1];
			rr = src2[p2];

			if (is_bte_nil(rr)) {
				msg = createException(MAL, "round", SQLSTATE(42000) "Number of digits cannot be NULL");
				goto bailout1;
			} else if ((size_t) abs(rr) >= countof(scales)) {
				msg = createException(MAL, "round", SQLSTATE(42000) "Digits out of bounds");
				goto bailout1;
			} else if (ISNIL(TYPE)(x)) {
				dst[i] = NIL(TYPE);
				nils = true;
			} else {
				dst[i] = round_body(x, rr);
				if (isinf(dst[i])) {
					msg = createException(MAL, "round", SQLSTATE(22003) "Overflow in round");
					goto bailout1;
				}
			}
		}
	} else {
		for (BUN i = 0; i < ci1.ncand; i++) {
			oid p1 = (canditer_next(&ci1) - off1), p2 = (canditer_next(&ci2) - off2);
			x = src1[p1];
			rr = src2[p2];

			if (is_bte_nil(rr)) {
				msg = createException(MAL, "round", SQLSTATE(42000) "Number of digits cannot be NULL");
				goto bailout1;
			} else if ((size_t) abs(rr) >= countof(scales)) {
				msg = createException(MAL, "round", SQLSTATE(42000) "Digits out of bounds");
				goto bailout1;
			} else if (ISNIL(TYPE)(x)) {
				dst[i] = NIL(TYPE);
				nils = true;
			} else {
				dst[i] = round_body(x, rr);
				if (isinf(dst[i])) {
					msg = createException(MAL, "round", SQLSTATE(22003) "Overflow in round");
					goto bailout1;
				}
			}
		}
	}
bailout1:
	bat_iterator_end(&lefti);
	bat_iterator_end(&righti);

bailout:
	finalize_ouput_copy_sorted_property(res, bn, msg, nils, ci1.ncand, false, false/* don't propagate here*/);
	unfix_inputs(4, left, lefts, right, rights);
	return msg;
}

str
trunc_wrap(Client ctx, TYPE *res, const TYPE *v, const int *r)
{
	(void) ctx;
	int rr = *r;

	if (is_int_nil(rr))
		throw(MAL, "trunc", SQLSTATE(42000) "Number of digits cannot be NULL");
	if ((size_t) abs(rr) >= countof(scales))
		throw(MAL, "trunc", SQLSTATE(42000) "Digits out of bounds");

	/* shortcut nil */
	if (ISNIL(TYPE)(*v)) {
		*res = NIL(TYPE);
	} else if (rr < 0) {
		int d = -rr;
		*res = (TYPE) (trunc((*v) / ((TYPE) scales[d])) * scales[d]);
	} else if (rr > 0) {
		int d = rr;
		*res = (TYPE) (trunc(*v * (TYPE) scales[d]) / ((TYPE) scales[d]));
	} else {
		*res = (TYPE) trunc(*v);
	}
	return MAL_SUCCEED;
}

#undef dec_round_body
#undef dec_round_wrap
#undef bat_dec_round_wrap
#undef bat_dec_round_wrap_cst
#undef bat_dec_round_wrap_nocst
#undef round_body
#undef round_wrap
#undef bat_round_wrap
#undef bat_round_wrap_cst
#undef bat_round_wrap_nocst
#undef trunc_wrap
