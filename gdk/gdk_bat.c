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
 * @a M. L. Kersten, P. Boncz, N. Nes
 * @* BAT Module
 * In this Chapter we describe the BAT implementation in more detail.
 * The routines mentioned are primarily meant to simplify the library
 * implementation.
 *
 * @+ BAT Construction
 * BATs are implemented in several blocks of memory, prepared for disk
 * storage and easy shipment over a network.
 *
 * The BAT starts with a descriptor, which indicates the required BAT
 * library version and the BAT administration details.  In particular,
 * it describes the binary relationship maintained and the location of
 * fields required for storage.
 *
 * The general layout of the BAT in this implementation is as follows.
 * Each BAT comes with a heap for the loc-size buns and, optionally,
 * with heaps to manage the variable-sized data items of both
 * dimensions.  The buns are assumed to be stored as loc-size objects.
 * This is essentially an array of structs to store the associations.
 * The size is determined at BAT creation time using an upper bound on
 * the number of elements to be accommodated.  In case of overflow,
 * its storage space is extended automatically.
 *
 * The capacity of a BAT places an upper limit on the number of BUNs
 * to be stored initially. The actual space set aside may be quite
 * large.  Moreover, the size is aligned to int boundaries to speedup
 * access and avoid some machine limitations.
 *
 * Initialization of the variable parts rely on type specific routines
 * called atomHeap.
 */
#include "monetdb_config.h"
#include "gdk.h"
#include "gdk_private.h"

#ifdef ALIGN
#undef ALIGN
#endif
#define ALIGN(n,b)	((b)?(b)*(1+(((n)-1)/(b))):n)

#define ATOMneedheap(tpe) (BATatoms[tpe].atomHeap != NULL)

const void *
BUNtpos(BATiter *bi, BUN p)
{
	assert(bi->base == NULL);
	if (bi->vh) {
		oid o;
		assert(!is_oid_nil(bi->tseq));
		if (((ccand_t *) bi->vh->base)->type == CAND_NEGOID) {
			BUN nexc = (bi->vhfree - sizeof(ccand_t)) / SIZEOF_OID;
			o = bi->tseq + p;
			if (nexc > 0) {
				const oid *exc = (const oid *) (bi->vh->base + sizeof(ccand_t));
				if (o >= exc[0]) {
					if (o + nexc > exc[nexc - 1]) {
						o += nexc;
					} else {
						BUN lo = 0;
						BUN hi = nexc - 1;
						while (hi - lo > 1) {
							BUN mid = (hi + lo) / 2;
							if (exc[mid] - mid > o)
								hi = mid;
							else
								lo = mid;
						}
						o += hi;
					}
				}
			}
		} else {
			const uint32_t *msk = (const uint32_t *) (bi->vh->base + sizeof(ccand_t));
			BUN nmsk = (bi->vhfree - sizeof(ccand_t)) / sizeof(uint32_t);
			o = 0;
			for (BUN i = 0; i < nmsk; i++) {
				uint32_t m = candmask_pop(msk[i]);
				if (o + m > p) {
					m = msk[i];
					for (int j = 0; j < 32; j++) {
						if (m & (1U << j)) {
							if (o == p) {
								o = i * 32 + j;
								break;
							}
							o++;
						}
					}
					break;
				}
				o += m;
			}
		}
		bi->tvid = o;
	} else if (is_oid_nil(bi->tseq)) {
		bi->tvid = oid_nil;
	} else {
		bi->tvid = bi->tseq + p;
	}
	return &bi->tvid;
}

BAT *
BATcreatedesc(oid hseq, int tt, bool heapnames, role_t role, uint32_t width)
{
	bat bid;
	BAT *bn;
	Heap *h = NULL, *vh = NULL, *sh = NULL;

	/*
	 * Alloc space for the BAT and its dependent records.
	 */
	assert(tt >= 0);

	if (heapnames) {
		if ((h = GDKmalloc(sizeof(Heap))) == NULL) {
			return NULL;
		}
		*h = (Heap) {
			.farmid = BBPselectfarm(role, tt, offheap),
			.role = role,
			.dirty = true,
			.refs = ATOMIC_VAR_INIT(1),
		};

		if (ATOMneedheap(tt)) {
			if ((vh = GDKmalloc(sizeof(Heap))) == NULL) {
				GDKfree(h);
				return NULL;
			}
			*vh = (Heap) {
				.farmid = BBPselectfarm(role, tt, varheap),
				.role = role,
				.dirty = true,
				.refs = ATOMIC_VAR_INIT(1),
			};
		}

		if (bat_needstats(tt, role)) {
			if ((sh = GDKmalloc(sizeof(Heap))) == NULL) {
				GDKfree(h);
				GDKfree(vh);
				return NULL;
			}
			*sh = (Heap) {
				.farmid = BBPselectfarm(role, tt, sketchheap),
				.role = role,
				.dirty = true,
				.refs = ATOMIC_VAR_INIT(1),
			};
		}
	}

	bid = BBPallocbat(tt);
	if (bid == 0) {
		GDKfree(h);
		GDKfree(vh);
		GDKfree(sh);
		return NULL;
	}
	bn = BBP_desc(bid);

	/*
	 * Fill in basic column info
	 */
	*bn = (BAT) {
		.batCacheid = bid,
		.hseqbase = hseq,

		.ttype = tt,
		.tkey = true,
		.tvkey = tt == TYPE_str,
		.tnonil = true,
		.tnil = false,
		.tsorted = ATOMlinear(tt),
		.trevsorted = ATOMlinear(tt),
		.tascii = tt == TYPE_str,
		.tseqbase = oid_nil,
		.tminpos = BUN_NONE,
		.tmaxpos = BUN_NONE,
		.tunique_est = 0.0,

		.batRole = role,
		.batTransient = true,
		.batRestricted = BAT_WRITE,
		.theap = h,
		.tvheap = vh,
		.tsheap = sh,
		.creator_tid = MT_getpid(),
		.qc = role == TRANSIENT ? MT_thread_get_qry_ctx() : NULL,
	};

	if (bn->theap) {
		bn->theap->parentid = bn->batCacheid;
		const char *nme = BBP_physical(bn->batCacheid);
		settailname(bn->theap, nme, tt, width);
		if (bn->tvheap) {
			bn->tvheap->parentid = bn->batCacheid;
			strtconcat(bn->tvheap->filename,
				   sizeof(bn->tvheap->filename),
				   nme, ".theap", NULL);
		}
		if (bn->tsheap) {
			bn->tsheap->parentid = bn->batCacheid;
			strtconcat(bn->tsheap->filename,
				   sizeof(bn->tsheap->filename),
				   nme, ".tsheap", NULL);
		}
	}
	char name[MT_NAME_LEN];
	snprintf(name, sizeof(name), "heaplock%d", bn->batCacheid); /* fits */
	MT_lock_init(&bn->theaplock, name);
	snprintf(name, sizeof(name), "BATlock%d", bn->batCacheid); /* fits */
	MT_lock_init(&bn->batIdxLock, name);
	snprintf(name, sizeof(name), "hashlock%d", bn->batCacheid); /* fits */
	MT_rwlock_init(&bn->thashlock, name);
	return bn;
}

uint8_t
ATOMelmshift(uint32_t sz)
{
	uint8_t sh;
	uint32_t i = sz >> 1;

	for (sh = 0; i != 0; sh++) {
		i >>= 1;
	}
	return sh;
}


void
BATsetdims(BAT *b, uint32_t width)
{
	b->twidth = b->ttype == TYPE_str ? width > 0 ? width : 1 : ATOMsize(b->ttype);
	b->tshift = ATOMelmshift(b->twidth);
	assert_shift_width(b->tshift, b->twidth);
}

const char *
BATtailname(const BAT *b)
{
	if (b->ttype == TYPE_str) {
		switch (b->twidth) {
		case 1:
			return "tail1";
		case 2:
			return "tail2";
		case 4:
#if SIZEOF_VAR_T == 8
			return "tail4";
		case 8:
#endif
			break;
		default:
			MT_UNREACHABLE();
		}
	}
	return "tail";
}

void
settailname(Heap *restrict tail, const char *restrict physnme, int tt, uint32_t width)
{
	if (tt == TYPE_str) {
		switch (width) {
		case 0:
		case 1:
			strtconcat(tail->filename,
				   sizeof(tail->filename), physnme,
				   ".tail1", NULL);
			return;
		case 2:
			strtconcat(tail->filename,
				   sizeof(tail->filename), physnme,
				   ".tail2", NULL);
			return;
		case 4:
#if SIZEOF_VAR_T == 8
			strtconcat(tail->filename,
				   sizeof(tail->filename), physnme,
				   ".tail4", NULL);
			return;
		case 8:
#endif
			break;
		default:
			MT_UNREACHABLE();
		}
	}
	strtconcat(tail->filename, sizeof(tail->filename), physnme,
		   ".tail", NULL);
}

/*
 * @- BAT allocation
 * Allocate BUN heap and variable-size atomheaps (see e.g. strHeap).
 * We now initialize new BATs with their heapname such that the
 * modified HEAPalloc/HEAPextend primitives can possibly use memory
 * mapped files as temporary heap storage.
 *
 * In case of huge bats, we want HEAPalloc to write a file to disk,
 * and memory map it. To make this possible, we must provide it with
 * filenames.
 */
BAT *
COLnew2(oid hseq, int tt, BUN cap, role_t role, uint32_t width)
{
	BAT *bn;

	assert(cap <= BUN_MAX);
	assert(hseq <= oid_nil);
	ERRORcheck((tt < 0) || (tt > GDKatomcnt), "tt error\n", NULL);

	/* round up to multiple of BATTINY */
	if (cap < BUN_MAX - BATTINY)
		cap = (cap + BATTINY - 1) & ~(BATTINY - 1);
	if (ATOMstorage(tt) == TYPE_msk) {
		if (cap < 8*BATTINY)
			cap = 8*BATTINY;
		else
			cap = (cap + 31) & ~(BUN)31;
	} else if (cap < BATTINY)
		cap = BATTINY;
	/* limit the size */
	if (cap > BUN_MAX)
		cap = BUN_MAX;

	bn = BATcreatedesc(hseq, tt, true, role, width);
	if (bn == NULL)
		return NULL;

	BATsetdims(bn, width);
	bn->batCapacity = cap;

	if (ATOMstorage(tt) == TYPE_msk)
		cap /= 8;	/* 8 values per byte */

	/* alloc the main heaps */
	if (tt && HEAPalloc(bn->theap, cap, bn->twidth) != GDK_SUCCEED) {
		goto bailout;
	}

	if (bn->tvheap && width == 0 && ATOMheap(tt, bn->tvheap, cap) != GDK_SUCCEED) {
		HEAPfree(bn->theap, true);
		goto bailout;
	}

	if (bn->tsheap) {
		if (HEAPalloc(bn->tsheap, SHEAP_SZ, 1) != GDK_SUCCEED) {
			HEAPfree(bn->theap, true);
			if (bn->tvheap)
				HEAPfree(bn->tvheap, true);
			goto bailout;
		}
		sheap_init(bn->tsheap);
	}

	BBPcacheit(bn, true);
	TRC_DEBUG(ALGO, "-> " ALGOBATFMT "\n", ALGOBATPAR(bn));
	return bn;
  bailout:
	BBPclear(bn->batCacheid);
	return NULL;
}

BAT *
COLnew(oid hseq, int tt, BUN cap, role_t role)
{
	return COLnew2(hseq, tt, cap, role, 0);
}

BAT *
BATdense(oid hseq, oid tseq, BUN cnt)
{
	BAT *bn;

	bn = COLnew(hseq, TYPE_void, 0, TRANSIENT);
	if (bn != NULL) {
		BATtseqbase(bn, tseq);
		BATsetcount(bn, cnt);
		TRC_DEBUG(ALGO, OIDFMT "," OIDFMT "," BUNFMT
			  "-> " ALGOBATFMT "\n", hseq, tseq, cnt,
			  ALGOBATPAR(bn));
	}
	return bn;
}

/*
 * If the BAT runs out of storage for BUNS it will reallocate space.
 * For memory mapped BATs we simple extend the administration after
 * having an assurance that the BAT still can be safely stored away.
 */
BUN
BATgrows(BAT *b)
{
	BUN oldcap, newcap;

	BATcheck(b, 0);

	newcap = oldcap = BATcapacity(b);
	if (newcap < BATTINY)
		newcap = 2 * BATTINY;
	else if (newcap < 10 * BATTINY)
		newcap = 4 * newcap;
	else if (newcap < 50 * BATTINY)
		newcap = 2 * newcap;
	else if ((double) newcap * BATMARGIN <= (double) BUN_MAX)
		newcap = (BUN) ((double) newcap * BATMARGIN);
	else
		newcap = BUN_MAX;
	if (newcap == oldcap) {
		if (newcap <= BUN_MAX - 10)
			newcap += 10;
		else
			newcap = BUN_MAX;
	}
	if (ATOMstorage(b->ttype) == TYPE_msk) /* round up to multiple of 32 */
		newcap = (newcap + 31) & ~(BUN)31;
	return newcap;
}

/*
 * The routine should ensure that the BAT keeps its location in the
 * BAT buffer.
 *
 * Overflow in the other heaps are dealt with in the atom routines.
 * Here we merely copy their references into the new administration
 * space.
 */
gdk_return
BATextend(BAT *b, BUN newcap)
{
	size_t theap_size;
	gdk_return rc = GDK_SUCCEED;

	assert(newcap <= BUN_MAX);
	BATcheck(b, GDK_FAIL);
	/*
	 * The main issue is to properly predict the new BAT size.
	 * storage overflow. The assumption taken is that capacity
	 * overflow is rare. It is changed only when the position of
	 * the next available BUN surpasses the free area marker.  Be
	 * aware that the newcap should be greater than the old value,
	 * otherwise you may easily corrupt the administration of
	 * malloc.
	 */
	MT_lock_set(&b->theaplock);
	if (newcap <= BATcapacity(b)) {
		MT_lock_unset(&b->theaplock);
		return GDK_SUCCEED;
	}

	if (ATOMstorage(b->ttype) == TYPE_msk) {
		newcap = (newcap + 31) & ~(BUN)31; /* round up to multiple of 32 */
		theap_size = (size_t) (newcap / 8); /* in bytes */
	} else {
		theap_size = (size_t) newcap << b->tshift;
	}

	if (b->theap->base) {
		TRC_DEBUG(HEAP, "HEAPgrow in BATextend %s %zu %zu\n",
			  b->theap->filename, b->theap->size, theap_size);
		rc = HEAPgrow(&b->theap, theap_size);
		if (rc == GDK_SUCCEED)
			b->batCapacity = newcap;
	} else {
		b->batCapacity = newcap;
	}
	MT_lock_unset(&b->theaplock);

	return rc;
}



/*
 * @+ BAT destruction
 * BATclear quickly removes all elements from a BAT. It must respect
 * the transaction rules; so stable elements must be moved to the
 * "deleted" section of the BAT (they cannot be fully deleted
 * yet). For the elements that really disappear, we must free
 * heapspace. As an optimization, in the case of no stable elements, we quickly empty
 * the heaps by copying a standard small empty image over them.
 */
gdk_return
BATclear(BAT *b, bool force)
{
	BUN p, q;

	BATcheck(b, GDK_FAIL);

	if (!force && b->batInserted > 0) {
		GDKerror("cannot clear committed BAT\n");
		return GDK_FAIL;
	}

	TRC_DEBUG(ALGO, ALGOBATFMT "\n", ALGOBATPAR(b));

	/* kill all search accelerators */
	HASHdestroy(b);
	OIDXdestroy(b);
	STRMPdestroy(b);
	RTREEdestroy(b);
	PROPdestroy(b);
	TSKdestroy(b);

	bat tvp = 0;

	/* we must dispose of all inserted atoms */
	MT_lock_set(&b->theaplock);
	if (!b->ustr) {
		if (force && BATatoms[b->ttype].atomDel == NULL) {
			assert(b->tvheap == NULL || b->tvheap->parentid == b->batCacheid);
			/* no stable elements: we do a quick heap clean */
			/* need to clean heap which keeps data even though the
			   BUNs got removed. This means reinitialize when
			   free > 0
			*/
			if (b->tvheap && b->tvheap->free > 0) {
				Heap *th = GDKmalloc(sizeof(Heap));

				if (th == NULL) {
					MT_lock_unset(&b->theaplock);
					return GDK_FAIL;
				}
				*th = (Heap) {
					.farmid = b->tvheap->farmid,
					.role = b->tvheap->role,
					.parentid = b->tvheap->parentid,
					.dirty = true,
					.hasfile = b->tvheap->hasfile,
					.refs = ATOMIC_VAR_INIT(1),
				};
				strtcpy(th->filename, b->tvheap->filename, sizeof(th->filename));
				if (ATOMheap(b->ttype, th, 0) != GDK_SUCCEED) {
					MT_lock_unset(&b->theaplock);
					return GDK_FAIL;
				}
				tvp = b->tvheap->parentid;
				HEAPdecref(b->tvheap, false);
				b->tvheap = th;
			}
		} else {
			/* do heap-delete of all inserted atoms */
			void (*tatmdel)(Heap*,var_t*) = BATatoms[b->ttype].atomDel;

			/* TYPE_str has no del method, so we shouldn't get here */
			assert(tatmdel == NULL || b->twidth == sizeof(var_t));
			if (tatmdel) {
				BATiter bi = bat_iterator_nolock(b);

				for (p = b->batInserted, q = BATcount(b); p < q; p++)
					(*tatmdel)(b->tvheap, (var_t*) BUNtloc(&bi,p));
				b->tvheap->dirty = true;
			}
		}
	}

	if (b->tsheap) {
		sheap_init(b->tsheap);
		b->tsheap->dirty = true;
	}

	b->batInserted = 0;
	b->batCount = 0;
	if (b->ttype == TYPE_void)
		b->batCapacity = 0;
	b->theap->free = 0;
	BAThseqbase(b, 0);
	BATtseqbase(b, ATOMtype(b->ttype) == TYPE_oid ? 0 : oid_nil);
	b->theap->dirty = true;
	b->tnonil = true;
	b->tnil = false;
	b->tsorted = b->trevsorted = ATOMlinear(b->ttype);
	b->tnosorted = b->tnorevsorted = 0;
	b->tkey = true;
	b->tnokey[0] = b->tnokey[1] = 0;
	b->tminpos = b->tmaxpos = BUN_NONE;
	b->tunique_est = 0;
	MT_lock_unset(&b->theaplock);
	if (tvp != 0 && tvp != b->batCacheid)
		BBPrelease(tvp);
	return GDK_SUCCEED;
}

/* free a cached BAT; leave the bat descriptor cached */
void
BATfree(BAT *b)
{
	if (b == NULL)
		return;

	/* deallocate all memory for a bat */
	MT_rwlock_rdlock(&b->thashlock);
	BUN nunique = BUN_NONE;
	if (b->thash && b->thash != (Hash *) 1) {
		nunique = b->thash->nunique;
	}
	MT_rwlock_rdunlock(&b->thashlock);
	HASHfree(b);
	OIDXfree(b);
	STRMPfree(b);
	RTREEfree(b);
	TSKfree(b);
	MT_lock_set(&b->theaplock);
	if (nunique != BUN_NONE) {
		b->tunique_est = (double) nunique;
	}
	/* wait until there are no other references to the heap; a
	 * reference is possible in e.g. BBPsync that uses a
	 * bat_iterator directly on the BBP_desc, i.e. without fix */
	while (b->theap && (ATOMIC_GET(&b->theap->refs) & HEAPREFS) > 1) {
		MT_lock_unset(&b->theaplock);
		MT_sleep_ms(1);
		MT_lock_set(&b->theaplock);
	}
	if (b->theap) {
		assert((ATOMIC_GET(&b->theap->refs) & HEAPREFS) == 1);
		assert(b->theap->parentid == b->batCacheid);
		HEAPfree(b->theap, false);
	}
	/* wait until there are no other references to the heap; a
	 * reference is possible in e.g. BBPsync that uses a
	 * bat_iterator directly on the BBP_desc, i.e. without fix */
	while (b->tvheap && (ATOMIC_GET(&b->tvheap->refs) & HEAPREFS) > 1) {
		MT_lock_unset(&b->theaplock);
		MT_sleep_ms(1);
		MT_lock_set(&b->theaplock);
	}
	if (b->tvheap) {
		assert((ATOMIC_GET(&b->tvheap->refs) & HEAPREFS) == 1);
		assert(b->tvheap->parentid == b->batCacheid);
		HEAPfree(b->tvheap, false);
	}
	/* wait until there are no other references to the heap; a
	 * reference is possible in e.g. BBPsync that uses a
	 * bat_iterator directly on the BBP_desc, i.e. without fix */
	while (b->tsheap && (ATOMIC_GET(&b->tsheap->refs) & HEAPREFS) > 1) {
		MT_lock_unset(&b->theaplock);
		MT_sleep_ms(1);
		MT_lock_set(&b->theaplock);
	}
	if (b->tsheap) {
		assert((ATOMIC_GET(&b->tsheap->refs) & HEAPREFS) == 1);
		assert(b->tsheap->parentid == b->batCacheid);
		HEAPfree(b->tsheap, false);
	}
	MT_lock_unset(&b->theaplock);
}

/* free a cached BAT descriptor */
void
BATdestroy(BAT *b)
{
	if (b->tvheap) {
		GDKfree(b->tvheap);
	}
	PROPdestroy_nolock(b);
	MT_lock_destroy(&b->theaplock);
	MT_lock_destroy(&b->batIdxLock);
	MT_rwlock_destroy(&b->thashlock);
	if (b->theap) {
		GDKfree(b->theap);
	}
	if (b->tsheap) {
		GDKfree(b->tsheap);
	}
	if (b->oldtail) {
		ATOMIC_AND(&b->oldtail->refs, ~DELAYEDREMOVE);
		/* the bat has not been committed, so we cannot remove
		 * the old tail file */
		HEAPdecref(b->oldtail, false);
		b->oldtail = NULL;
	}
	*b = (BAT) {
		.batCacheid = 0,
	};
}

/*
 * @+ BAT copying
 *
 * BAT copying is an often used operation. So it deserves attention.
 * When making a copy of a BAT, the following aspects are of
 * importance:
 *
 * - the requested head and tail types. The purpose of the copy may be
 *   to slightly change these types (e.g. void <-> oid). We may also
 *   remap between types as long as they share the same
 *   ATOMstorage(type), i.e. the types have the same physical
 *   implementation. We may even want to allow 'dirty' trick such as
 *   viewing a flt-column suddenly as int.
 *
 *   To allow such changes, the desired column-types is a
 *   parameter of COLcopy.
 *
 * - access mode. If we want a read-only copy of a read-only BAT, a
 *   VIEW may do (in this case, the user may be after just an
 *   independent BAT header and id). This is indicated by the
 *   parameter (writable = FALSE).
 *
 *   In other cases, we really want an independent physical copy
 *   (writable = TRUE).  Changing the mode to BAT_WRITE will be a
 *   zero-cost operation if the BAT was copied with (writable = TRUE).
 *
 * In GDK, the result is a BAT that is BAT_WRITE iff (writable ==
 * TRUE).
 *
 * In these cases the copy becomes a logical view on the original,
 * which ensures that the original cannot be modified or destroyed
 * (which could affect the shared heaps).
 */
static bool
wrongtype(int t1, int t2)
{
	/* check if types are compatible. be extremely forgiving */
	if (t1 != TYPE_void) {
		t1 = ATOMtype(ATOMstorage(t1));
		t2 = ATOMtype(ATOMstorage(t2));
		if (t1 != t2) {
			if (ATOMvarsized(t1) ||
			    ATOMvarsized(t2) ||
			    t1 == TYPE_msk || t2 == TYPE_msk ||
			    ATOMsize(t1) != ATOMsize(t2))
				return true;
		}
	}
	return false;
}

/*
 * There are four main implementation cases:
 * (1) we are allowed to return a view (zero effort),
 * (2) the result is void,void (zero effort),
 * (3) we can copy the heaps (memcopy, or even VM page sharing)
 * (4) we must insert BUN-by-BUN into the result (fallback)
 * The latter case is still optimized for the case that the result
 * is bat[void,T] for a simple fixed-size type T. In that case we
 * do inline array[T] inserts.
 */
BAT *
COLcopy2(BAT *b, int tt, bool writable, bool mayshare, role_t role)
{
	lng t0 = GDKusec();
	bool slowcopy = false;
	BAT *bn = NULL;
	BATiter bi;
	char strhash[GDK_STRHASHSIZE];
	const char *algo = NULL;

	BATcheck(b, NULL);

	/* can't share vheap when persistent (unless ustr) */
	assert(!mayshare || role == TRANSIENT || b->ustr);
	if (mayshare && role != TRANSIENT && !b->ustr)
		mayshare = false;

	/* maybe a bit ugly to change the requested bat type?? */
	if (b->ttype == TYPE_void && !writable)
		tt = TYPE_void;

	if (tt != b->ttype && wrongtype(tt, b->ttype)) {
		GDKerror("wrong tail-type requested\n");
		return NULL;
	}

	/* in case of a string bat, we save the string heap hash table
	 * while we have the lock so that we can restore it in the copy;
	 * this is because during our operation, a parallel thread could
	 * be adding strings to the vheap which would modify the hash
	 * table and that would result in buckets containing values
	 * beyond the original vheap that we're copying */
	MT_lock_set(&b->theaplock);
	BAT *pb = NULL, *pvb = NULL;
	if (b->theap->parentid != b->batCacheid) {
		pb = BBP_desc(b->theap->parentid);
		MT_lock_set(&pb->theaplock);
	}
	if (b->tvheap &&
	    b->tvheap->parentid != b->batCacheid &&
	    b->tvheap->parentid != b->theap->parentid) {
		pvb = BBP_desc(b->tvheap->parentid);
		MT_lock_set(&pvb->theaplock);
	}
	bi = bat_iterator_nolock(b);
	if (ATOMstorage(b->ttype) == TYPE_str && b->tvheap->free >= GDK_STRHASHSIZE && !b->tvheap->noelim)
		memcpy(strhash, b->tvheap->base, GDK_STRHASHSIZE);

	bat_iterator_incref(&bi);
	if (pvb)
		MT_lock_unset(&pvb->theaplock);
	if (pb)
		MT_lock_unset(&pb->theaplock);
	MT_lock_unset(&b->theaplock);

	/* first try case (1); create a view, possibly with different
	 * atom-types */
	if (!writable &&
	    role == TRANSIENT &&
	    bi.restricted == BAT_READ &&
	    ATOMstorage(b->ttype) != TYPE_msk && /* no view on TYPE_msk */
	    (bi.h == NULL ||
	     bi.h->parentid == b->batCacheid ||
	     BBP_desc(bi.h->parentid)->batRestricted == BAT_READ)) {
		bn = VIEWcreate(b->hseqbase, b, 0, BUN_MAX);
		if (bn == NULL) {
			goto bunins_failed;
		}
		if (tt != bn->ttype) {
			bn->ttype = tt;
			if (bn->tvheap && !ATOMvarsized(tt)) {
				if (bn->tvheap->parentid != bn->batCacheid)
					BBPrelease(bn->tvheap->parentid);
				HEAPdecref(bn->tvheap, false);
				bn->tvheap = NULL;
			}
			bn->tseqbase = ATOMtype(tt) == TYPE_oid ? bi.tseq : oid_nil;
		}
		bat_iterator_end(&bi);
		return bn;
	}

	/* check whether we need case (4); BUN-by-BUN copy (by
	 * setting slowcopy to true) */
	if (ATOMsize(tt) != ATOMsize(bi.type) ||
	    (bi.vh && bi.vh->noelim)) {
		/* oops, void materialization */
		slowcopy = true;
		mayshare = false;
	} else if (!mayshare) {
		if (bi.h && bi.h->parentid != b->batCacheid &&
		    BATcapacity(BBP_desc(bi.h->parentid)) > bi.count + bi.count) {
			/* reduced slice view: do not copy too much
			 * garbage */
			slowcopy = true;
		} else if (bi.vh && bi.vh->parentid != b->batCacheid &&
			   BATcount(BBP_desc(bi.vh->parentid)) > bi.count + bi.count) {
			/* reduced vheap view: do not copy too much
			 * garbage; this really is a heuristic since the
			 * vheap could be used completely, even if the
			 * offset heap is only (less than) half the size
			 * of the parent's offset heap */
			slowcopy = true;
		} else if (bi.vh && role == PERSISTENT && !writable) {
			/* writable usually means no view, but
			 * role==PERSISTENT already implies that, so we
			 * use it to decide whether we can do a faster
			 * memcpy (if true) or must do a slower
			 * individual insert (if false) */
			slowcopy = true;
		} else if (b->ustr) {
			/* copy is not a ustr bat so we don't want to
			 * carry all unused strings */
			slowcopy = true;
		}
	}

	bn = COLnew2(b->hseqbase, tt, bi.count, role, bi.width);
	if (bn == NULL) {
		goto bunins_failed;
	}
	if (bi.count == 0)
		goto do_return;
	if (b->ustr &&
	    mayshare) {
		BAT *bu = BATdescriptor(b->ustr);
		gdk_return rc = BATconvert2ustr(bn, bu);
		BBPreclaim(bu);
		if (rc != GDK_SUCCEED)
			goto bunins_failed;
	}
	if (bn->tvheap != NULL && bn->tvheap->base == NULL && !mayshare) {
		/* this combination can happen since the last
		 * argument of COLnew2 not being zero triggers a
		 * skip in the allocation of the tvheap */
		if (ATOMheap(bn->ttype, bn->tvheap, bn->batCapacity) != GDK_SUCCEED) {
			goto bunins_failed;
		}
	}

	if (tt == TYPE_void) {
		/* case (2): a void,void result => nothing to
		 * copy! */
		bn->theap->free = 0;
		algo = "void";
	} else if (!slowcopy) {
		/* case (3): just copy the heaps */
		if (bn->tvheap) {
			if (mayshare) {
				if (!bn->ustr) {
					HEAPincref(bi.vh);
					HEAPdecref(bn->tvheap, true);
					BBPretain(bi.vh->parentid);
					bn->tvheap = bi.vh;
					bn->tvkey = bi.vkey;
					bn->tascii = bi.ascii;
					algo = "share vheap, memcpy heap";
				}
			} else {
				if (HEAPextend(bn->tvheap, bi.vhfree) != GDK_SUCCEED)
					goto bunins_failed;
				memcpy(bn->tvheap->base, bi.vh->base, bi.vhfree);
				bn->tvkey = bi.vkey;
				bn->tvheap->free = bi.vhfree;
				bn->tvheap->dirty = true;
				bn->tascii = bi.ascii;
				if (ATOMstorage(b->ttype) == TYPE_str && bi.vhfree >= GDK_STRHASHSIZE)
					memcpy(bn->tvheap->base, strhash, GDK_STRHASHSIZE);
				algo = "memcpy vheap and heap";
			}
		}
		memcpy(bn->theap->base, bi.base, bi.hfree);
		bn->theap->free = bi.hfree;
		bn->theap->dirty = true;
		/* make sure we use the correct capacity */
		if (ATOMstorage(bn->ttype) == TYPE_msk)
			bn->batCapacity = (BUN) (bn->theap->size * 8);
		else if (bn->ttype)
			bn->batCapacity = (BUN) (bn->theap->size >> bn->tshift);
		else
			bn->batCapacity = 0;
		if (bi.count && bn->tsheap && bi.sh) {
			void *sk_bn = sheap_sketch(bn->tsheap);
			void *sk_b = sheap_sketch(bi.sh);
			memcpy(sk_bn, sk_b, SKETCH_SZ);
			bn->tsheap->dirty = true;
		} else if (bi.count && bn->tsheap && atom_sketchable(bi.type)) {
			void *sk_bn = sheap_sketch(bn->tsheap);
			if (bat_sketch(&bi, NULL, sk_bn) != GDK_SUCCEED)
				goto bunins_failed;
			bn->tsheap->dirty = true;
		}
	} else if (ATOMextern(tt)) {
		/* case (4): one-by-one BUN insert (really slow) */
		QryCtx *qry_ctx = MT_thread_get_qry_ctx();
		bool sketch_handled = false;
		if (bi.count && bn->tsheap && bi.sh) {
			void *sk_bn = sheap_sketch(bn->tsheap);
			void *sk_b = sheap_sketch(bi.sh);
			memcpy(sk_bn, sk_b, SKETCH_SZ);
			bn->tsheap->dirty = true;
			sketch_handled = true;
		}
		TIMEOUT_LOOP_IDX_DECL(p, bi.count, qry_ctx) {
			const void *t = BUNtail(&bi, p);
			if (bunfastapp_nocheck(bn, t) != GDK_SUCCEED)
				goto bunins_failed;
			if (!sketch_handled && bn->tsheap && atom_sketchable(bi.type) &&
			    sketch_update_one(&bi, sheap_sketch(bn->tsheap), t) != GDK_SUCCEED)
				goto bunins_failed;
		}
		TIMEOUT_CHECK(qry_ctx, GOTO_LABEL_TIMEOUT_HANDLER(bunins_failed, qry_ctx));
		bn->theap->dirty |= bi.count > 0;
		algo = "insert values";
	} else if (bi.type == TYPE_void) {
		/* case (4): optimized for unary void
		 * materialization */
		oid cur = bi.tseq, *dst = (oid *) Tloc(bn, 0);
		const oid inc = !is_oid_nil(cur);

		for (BUN p = 0; p < bi.count; p++) {
			dst[p] = cur;
			cur += inc;
		}
		bn->theap->free = bi.count * sizeof(oid);
		bn->theap->dirty |= bi.count > 0;
		algo = "materialize void";
		/* BN can be TYPE_oid, so mark this sketch to be removed ? */
		/* assert(bn->ttype == TYPE_void || bn->ttype == TYPE_oid); */
		/* assert(bi.sh == NULL); */
		/* if (bn->tsheap) { */
		/* 	*sheap_enabled(bn->tsheap) = 0; */
		/* 	bn->tsheap->dirty = true; */
		/* } */
	} else if (ATOMstorage(bi.type) == TYPE_msk) {
		/* convert number of bits to number of bytes,
		 * and round the latter up to a multiple of
		 * 4 (copy in units of 4 bytes) */
		bn->theap->free = ((bi.count + 31) / 32) * 4;
		memcpy(Tloc(bn, 0), bi.base, bn->theap->free);
		bn->theap->dirty |= bi.count > 0;
		algo = "memcpy msk";
		assert(bn->tsheap == NULL && bi.sh == NULL);
	} else {
		/* case (4): optimized for simple array copy */
		bn->theap->free = bi.count << bn->tshift;
		memcpy(Tloc(bn, 0), bi.base, bn->theap->free);
		bn->theap->dirty |= bi.count > 0;
		algo = "memcpy heap";
		if (bi.count && bn->tsheap && bi.sh) {
			void *sk_bn = sheap_sketch(bn->tsheap);
			void *sk_b = sheap_sketch(bi.sh);
			memcpy(sk_bn, sk_b, SKETCH_SZ);
			bn->tsheap->dirty = true;
		} else if (bi.count && bn->tsheap && atom_sketchable(bi.type)) {
			void *sk_bn = sheap_sketch(bn->tsheap);
			if (bat_sketch(&bi, NULL, sk_bn) != GDK_SUCCEED)
				goto bunins_failed;
			bn->tsheap->dirty = true;
		}
	}
	/* copy all properties (size+other) from the source bat */
	BATsetcount(bn, bi.count);

	/* set properties (note that types may have changed in the copy) */
	if (ATOMtype(tt) == ATOMtype(bi.type)) {
		if (ATOMtype(tt) == TYPE_oid)
			BATtseqbase(bn, bi.tseq);
		else
			BATtseqbase(bn, oid_nil);
		BATkey(bn, bi.key);
		bn->tsorted = bi.sorted;
		bn->trevsorted = bi.revsorted;
		bn->tnorevsorted = bi.norevsorted;
		if (bi.nokey[0] != bi.nokey[1]) {
			bn->tnokey[0] = bi.nokey[0];
			bn->tnokey[1] = bi.nokey[1];
		} else {
			bn->tnokey[0] = bn->tnokey[1] = 0;
		}
		bn->tnosorted = bi.nosorted;
		bn->tnonil = bi.nonil;
		bn->tnil = bi.nil;
		bn->tminpos = bi.minpos;
		bn->tmaxpos = bi.maxpos;
	} else if (ATOMstorage(tt) == ATOMstorage(b->ttype) &&
		   ATOMcompare(tt) == ATOMcompare(b->ttype)) {
		BUN h = bi.count;
		bn->tsorted = bi.sorted;
		bn->trevsorted = bi.revsorted;
		BATkey(bn, bi.key);
		bn->tnonil = bi.nonil;
		bn->tnil = bi.nil;
		if (bi.nosorted > 0 && bi.nosorted < h)
			bn->tnosorted = bi.nosorted;
		else
			bn->tnosorted = 0;
		if (bi.norevsorted > 0 && bi.norevsorted < h)
			bn->tnorevsorted = bi.norevsorted;
		else
			bn->tnorevsorted = 0;
		if (bi.nokey[0] < h &&
		    bi.nokey[1] < h &&
		    bi.nokey[0] != bi.nokey[1]) {
			bn->tnokey[0] = bi.nokey[0];
			bn->tnokey[1] = bi.nokey[1];
		} else {
			bn->tnokey[0] = bn->tnokey[1] = 0;
		}
		bn->tminpos = bi.minpos;
		bn->tmaxpos = bi.maxpos;
	} else {
		bn->tsorted = bn->trevsorted = false; /* set based on count later */
		bn->tnonil = bn->tnil = false;
		bn->tkey = false;
		bn->tnosorted = bn->tnorevsorted = 0;
		bn->tnokey[0] = bn->tnokey[1] = 0;

	}
	if (!bi.key) {
		if (bi.unique_est) {
			bn->tunique_est = bi.unique_est;
		} else if (bn->tsheap) {
			void *sk_bn = sheap_sketch(bn->tsheap);
			bn->tunique_est = sketch_estimate(sk_bn);
		}
	}
	if (BATcount(bn) <= 1) {
		bn->tsorted = ATOMlinear(b->ttype);
		bn->trevsorted = ATOMlinear(b->ttype);
		bn->tkey = true;
		bn->tunique_est = (double) bn->batCount;
	}
  do_return:
	bat_iterator_end(&bi);
	if (!writable)
		bn->batRestricted = BAT_READ;
	TRC_DEBUG(ALGO, ALGOBATFMT " -> " ALGOBATFMT " (%s) " LLFMT " usec\n",
		  ALGOBATPAR(b), ALGOBATPAR(bn), algo, GDKusec() - t0);
	return bn;
  bunins_failed:
	bat_iterator_end(&bi);
	BBPreclaim(bn);
	return NULL;
}

BAT *
COLcopy(BAT *b, int tt, bool writable, role_t role)
{
	return COLcopy2(b, tt, writable, false, role);
}

/* Append an array of values of length count to the bat.  For
 * fixed-sized values, `values' is an array of values, for
 * variable-sized values, `values' is an array of pointers to values.
 * If values equals NULL, count times nil will be appended. */
gdk_return
BUNappendmulti(BAT *b, const void *values, BUN count, bool force)
{
	BUN p;
	BUN nunique = 0;

	BATcheck(b, GDK_FAIL);

	assert(!VIEWtparent(b) || b->ustr);

	if (count == 0)
		return GDK_SUCCEED;

	TRC_DEBUG(ALGO, ALGOBATFMT " appending " BUNFMT " values%s\n",
		  ALGOBATPAR(b), count, values ? "" : " (all nil)");

	p = BATcount(b);		/* insert at end */
	if (p == BUN_MAX || BATcount(b) + count >= BUN_MAX) {
		GDKerror("bat too large\n");
		return GDK_FAIL;
	}

	ALIGNapp(b, force, GDK_FAIL);
	/* load hash so that we can maintain it */
	(void) BATcheckhash(b);

	if (b->ttype == TYPE_void && BATtdense(b)) {
		const oid *ovals = values;
		bool dense = b->batCount == 0 || (ovals != NULL && b->tseqbase + 1 == ovals[0]);
		if (ovals)
			for (BUN i = 1; dense && i < count; i++)
				dense = ovals[i - 1] + 1 == ovals[i];
		if (dense) {
			MT_lock_set(&b->theaplock);
			assert(BATtdense(b)); /* no change (coverity) */
			if (b->batCount == 0)
				b->tseqbase = ovals ? ovals[0] : oid_nil;
			BATsetcount(b, BATcount(b) + count);
			MT_lock_unset(&b->theaplock);
			return GDK_SUCCEED;
		} else {
			/* we need to materialize b; allocate enough capacity */
			if (BATmaterialize(b, BATcount(b) + count) != GDK_SUCCEED)
				return GDK_FAIL;
		}
	}

	if (!b->ustr && unshare_varsized_heap(b) != GDK_SUCCEED)
		return GDK_FAIL;

	if (BATcount(b) + count > BATcapacity(b)) {
		/* if needed space exceeds a normal growth extend just
		 * with what's needed */
		BUN ncap = BATcount(b) + count;
		BUN grows = BATgrows(b);

		if (ncap > grows)
			grows = ncap;
		gdk_return rc = BATextend(b, grows);
		if (rc != GDK_SUCCEED)
			return rc;
	}

	const void *t = b->ttype == TYPE_msk ? &(msk){false} : ATOMnilptr(b->ttype);
	MT_lock_set(&b->theaplock);
	BATiter bi = bat_iterator_nolock(b);
	ValRecord minprop, maxprop;
	const void *minbound = NULL, *maxbound = NULL;
	if (ATOMlinear(b->ttype)) {
		const ValRecord *prop;
		if ((prop = BATgetprop_nolock(b, GDK_MIN_BOUND)) != NULL &&
		    VALcopy(NULL, &minprop, prop) != NULL)
			minbound = VALptr(&minprop);
		if ((prop = BATgetprop_nolock(b, GDK_MAX_BOUND)) != NULL &&
		    VALcopy(NULL, &maxprop, prop) != NULL)
			maxbound = VALptr(&maxprop);
	}
	const bool notnull = BATgetprop_nolock(b, GDK_NOT_NULL) != NULL;
	bool setnil = false;
	MT_lock_unset(&b->theaplock);
	MT_rwlock_wrlock(&b->thashlock);
	if (values && b->ttype) {
		int (*atomcmp) (const void *, const void *) = ATOMlinear(b->ttype) ? ATOMcompare(b->ttype) : NULL;
		bool (*atomeq) (const void *, const void *) = ATOMequal(b->ttype);
		const void *atomnil = ATOMnilptr(b->ttype);
		const void *minvalp = NULL, *maxvalp = NULL;
		if (b->tvheap) {
			if (bi.minpos != BUN_NONE)
				minvalp = BUNtvar(&bi, bi.minpos);
			if (bi.maxpos != BUN_NONE)
				maxvalp = BUNtvar(&bi, bi.maxpos);
			const void *vbase = b->tvheap->base;
			Heap *oldheap = b->theap;
			for (BUN i = 0; i < count; i++) {
				t = ((void **) values)[i];
				bool isnil = atomeq(t, atomnil);
				gdk_return rc;
				if (notnull && isnil) {
					assert(0);
					GDKerror("NULL value not within bounds\n");
					rc = GDK_FAIL;
				} else if (minbound &&
					   !isnil &&
					   atomcmp(t, minbound) < 0) {
					assert(0);
					GDKerror("value not within bounds\n");
					rc = GDK_FAIL;
				} else if (maxbound &&
					   !isnil &&
					   atomcmp(t, maxbound) >= 0) {
					assert(0);
					GDKerror("value not within bounds\n");
					rc = GDK_FAIL;
				} else {
					rc = tfastins_nocheckVAR(b, p, t);
				}
				if (rc != GDK_SUCCEED) {
					MT_rwlock_wrunlock(&b->thashlock);
					if (minbound)
						VALclear(&minprop);
					if (maxbound)
						VALclear(&maxprop);
					return rc;
				}
				if (vbase != b->tvheap->base ||
				    oldheap != b->theap) {
					/* a heap changed location, so
					 * pointers may need to be
					 * updated */
					BUN minpos = bi.minpos;
					BUN maxpos = bi.maxpos;
					MT_lock_set(&b->theaplock);
					bi = bat_iterator_nolock(b);
					MT_lock_unset(&b->theaplock);
					bi.minpos = minpos;
					bi.maxpos = maxpos;
					vbase = b->tvheap->base;
					oldheap = b->theap;
					if (bi.minpos != BUN_NONE)
						minvalp = BUNtvar(&bi, bi.minpos);
					if (bi.maxpos != BUN_NONE)
						maxvalp = BUNtvar(&bi, bi.maxpos);
				}
				if (!isnil) {
					if (atomcmp != NULL) {
						if (p == 0) {
							bi.minpos = bi.maxpos = 0;
							minvalp = maxvalp = t;
						} else {
							if (bi.minpos != BUN_NONE &&
							    atomcmp(minvalp, t) > 0) {
								bi.minpos = p;
								minvalp = t;
							}
							if (bi.maxpos != BUN_NONE &&
							    atomcmp(maxvalp, t) < 0) {
								bi.maxpos = p;
								maxvalp = t;
							}
						}
					}
				} else {
					setnil = true;
				}
				p++;
			}
			if (minbound)
				VALclear(&minprop);
			if (maxbound)
				VALclear(&maxprop);
			if (b->thash) {
				bi.vh = b->tvheap;
				p -= count;
				if (b->ustr) {
					for (BUN i = 0; i < count; i++) {
						var_t o = VarHeapVal(b->theap->base, p, b->twidth);
						HASHappend_locked(&bi, p, &o);
						p++;
					}
				} else {
					for (BUN i = 0; i < count; i++) {
						t = ((void **) values)[i];
						HASHappend_locked(&bi, p, t);
						p++;
					}
				}
				nunique = b->thash ? b->thash->nunique : 0;
			}
			if (b->tsheap) {
				MT_lock_set(&b->theaplock);
				void *sk_b = sheap_sketch(b->tsheap);
				if (sketch_update_many(&bi, sk_b, values, count) != GDK_SUCCEED) {
					MT_rwlock_wrunlock(&b->thashlock);
					MT_lock_unset(&b->theaplock);
					return GDK_FAIL;
				}
				b->tsheap->dirty = true;
				MT_lock_unset(&b->theaplock);
			}
		} else if (ATOMstorage(b->ttype) == TYPE_msk) {
			bi.minpos = bi.maxpos = BUN_NONE;
			minvalp = maxvalp = NULL;
			assert(!b->tnil);
			for (BUN i = 0; i < count; i++) {
				t = (void *) ((char *) values + (i << b->tshift));
				mskSetVal(b, p, *(msk *) t);
				p++;
			}
		} else {
			if (bi.minpos != BUN_NONE)
				minvalp = BUNtloc(&bi, bi.minpos);
			if (bi.maxpos != BUN_NONE)
				maxvalp = BUNtloc(&bi, bi.maxpos);
			for (BUN i = 0; i < count; i++) {
				t = (void *) ((char *) values + (i << b->tshift));
				gdk_return rc = tfastins_nocheckFIX(b, p, t);
				if (rc != GDK_SUCCEED) {
					MT_rwlock_wrunlock(&b->thashlock);
					return rc;
				}
				if (b->thash) {
					HASHappend_locked(&bi, p, t);
				}
				if (!atomeq(t, atomnil)) {
					if (atomcmp != NULL) {
						if (p == 0) {
							bi.minpos = bi.maxpos = 0;
							minvalp = maxvalp = t;
						} else {
							if (bi.minpos != BUN_NONE &&
							    atomcmp(minvalp, t) > 0) {
								bi.minpos = p;
								minvalp = t;
							}
							if (bi.maxpos != BUN_NONE &&
							    atomcmp(maxvalp, t) < 0) {
								bi.maxpos = p;
								maxvalp = t;
							}
						}
					}
				} else {
					setnil = true;
				}
				p++;
			}
			nunique = b->thash ? b->thash->nunique : 0;
			if (b->tsheap) {
				MT_lock_set(&b->theaplock);
				void *sk_b = sheap_sketch(b->tsheap);
				if (sketch_update_many(&bi, sk_b, values, count) != GDK_SUCCEED) {
					MT_rwlock_wrunlock(&b->thashlock);
					MT_lock_unset(&b->theaplock);
					return GDK_FAIL;
				}
				b->tsheap->dirty = true;
				MT_lock_unset(&b->theaplock);
			}
		}
	} else {
		/* inserting nils, unless it's msk */
		for (BUN i = 0; i < count; i++) {
			gdk_return rc = tfastins_nocheck(b, p, t);
			if (rc != GDK_SUCCEED) {
				MT_rwlock_wrunlock(&b->thashlock);
				return rc;
			}
			if (b->thash) {
				HASHappend_locked(&bi, p, b->ustr ? &(var_t){0} : t);
			}
			p++;
		}
		nunique = b->thash ? b->thash->nunique : 0;
		setnil |= b->ttype != TYPE_msk;
	}
	MT_lock_set(&b->theaplock);
	if (setnil) {
		b->tnil = true;
		b->tnonil = false;
	}
	b->tminpos = bi.minpos;
	b->tmaxpos = bi.maxpos;
	if (count > BATcount(b) / gdk_unique_estimate_keep_fraction)
		b->tunique_est = 0;

	if (b->ttype == TYPE_oid) {
		/* spend extra effort on oid (possible candidate list) */
		if (values == NULL || is_oid_nil(((oid *) values)[0])) {
			b->tsorted = false;
			b->trevsorted = false;
			b->tkey = false;
			b->tseqbase = oid_nil;
		} else {
			if (b->batCount == 0) {
				b->tsorted = true;
				b->trevsorted = true;
				b->tkey = true;
				b->tseqbase = count == 1 ? ((oid *) values)[0] : oid_nil;
			} else {
				if (!is_oid_nil(b->tseqbase) &&
				    (count > 1 ||
				     b->tseqbase + b->batCount != ((oid *) values)[0]))
					b->tseqbase = oid_nil;
				if (b->tsorted && !is_oid_nil(((oid *) b->theap->base)[b->batCount - 1]) &&
				    ((oid *) b->theap->base)[b->batCount - 1] > ((oid *) values)[0]) {
					b->tsorted = false;
					if (b->tnosorted == 0)
						b->tnosorted = b->batCount;
				}
				if (b->trevsorted && !is_oid_nil(((oid *) values)[0]) &&
				    ((oid *) b->theap->base)[b->batCount - 1] < ((oid *) values)[0]) {
					b->trevsorted = false;
					if (b->tnorevsorted == 0)
						b->tnorevsorted = b->batCount;
				}
				if (b->tkey) {
					if (((oid *) b->theap->base)[b->batCount - 1] == ((oid *) values)[0]) {
						b->tkey = false;
						if (b->tnokey[1] == 0) {
							b->tnokey[0] = b->batCount - 1;
							b->tnokey[1] = b->batCount;
						}
					} else if (!b->tsorted && !b->trevsorted)
						b->tkey = false;
				}
			}
			for (BUN i = 1; i < count; i++) {
				if (is_oid_nil(((oid *) values)[i])) {
					b->tsorted = false;
					b->trevsorted = false;
					b->tkey = false;
					b->tseqbase = oid_nil;
					break;
				}
				if (((oid *) values)[i - 1] == ((oid *) values)[i]) {
					b->tkey = false;
					if (b->tnokey[1] == 0) {
						b->tnokey[0] = b->batCount + i - 1;
						b->tnokey[1] = b->batCount + i;
					}
				} else if (((oid *) values)[i - 1] > ((oid *) values)[i]) {
					b->tsorted = false;
					if (b->tnosorted == 0)
						b->tnosorted = b->batCount + i;
					if (!b->trevsorted)
						b->tkey = false;
				} else {
					if (((oid *) values)[i - 1] + 1 != ((oid *) values)[i])
						b->tseqbase = oid_nil;
					b->trevsorted = false;
					if (b->tnorevsorted == 0)
						b->tnorevsorted = b->batCount + i;
					if (!b->tsorted)
						b->tkey = false;
				}
			}
		}
	} else if (!ATOMlinear(b->ttype)) {
		b->tsorted = b->trevsorted = b->tkey = false;
	} else if (b->batCount == 0) {
		if (values == NULL) {
			b->tsorted = b->trevsorted = true;
			b->tkey = count == 1;
			b->tunique_est = 1;
		} else {
			int c;
			switch (count) {
			case 1:
				b->tsorted = b->trevsorted = b->tkey = true;
				b->tunique_est = 1;
				break;
			case 2:
				if (ATOMlinear(b->ttype)) {
					if (b->tvheap)
						c = ATOMcmp(b->ttype,
							    ((void **) values)[0],
							    ((void **) values)[1]);
					else
						c = ATOMcmp(b->ttype,
							    values,
							    (char *) values + b->twidth);
					b->tsorted = c <= 0;
					b->tnosorted = !b->tsorted;
					b->trevsorted = c >= 0;
					b->tnorevsorted = !b->trevsorted;
				} else {
					if (b->tvheap)
						c = !ATOMeq(b->ttype,
							    ((void **) values)[0],
							    ((void **) values)[1]);
					else
						c = !ATOMeq(b->ttype,
							    values,
							    (char *) values + b->twidth);
					b->tsorted = b->trevsorted = false;
					b->tnosorted = b->tnorevsorted = 0;
				}
				b->tkey = c != 0;
				b->tnokey[0] = 0;
				b->tnokey[1] = !b->tkey;
				b->tunique_est = (double) (1 + b->tkey);
				break;
			default:
				b->tsorted = b->trevsorted = b->tkey = false;
				break;
			}
		}
	} else if (b->batCount == 1 && count == 1) {
		bi = bat_iterator_nolock(b);
		t = b->ttype == TYPE_msk ? &(msk){false} : ATOMnilptr(b->ttype);
		if (values != NULL) {
			if (b->tvheap)
				t = ((void **) values)[0];
			else
				t = values;
		}
		int c;
		if (ATOMlinear(b->ttype)) {
			c = ATOMcmp(b->ttype, BUNtail(&bi, 0), t);
			b->tsorted = c <= 0;
			b->tnosorted = !b->tsorted;
			b->trevsorted = c >= 0;
			b->tnorevsorted = !b->trevsorted;
		} else {
			c = !ATOMeq(b->ttype, BUNtail(&bi, 0), t);
			b->tsorted = b->trevsorted = false;
		}
		b->tkey = c != 0;
		b->tnokey[0] = 0;
		b->tnokey[1] = !b->tkey;
		b->tunique_est = (double) (1 + b->tkey);
	} else {
		b->tsorted = b->trevsorted = b->tkey = false;
	}
	BATsetcount(b, p);
	if (nunique != 0) {
		b->tunique_est = (double) nunique;
	} else if (b->tsheap) {
		void *sk_b = sheap_sketch(b->tsheap);
		b->tunique_est = sketch_estimate(sk_b);
	}
	MT_lock_unset(&b->theaplock);
	MT_rwlock_wrunlock(&b->thashlock);

	OIDXdestroy(b);
	STRMPdestroy(b);	/* TODO: use STRMPappendBitstring */
	RTREEdestroy(b);
	BATrmprop(b, GDK_AVERAGE);
	BATrmprop(b, GDK_AVERAGE_COUNT);
	return GDK_SUCCEED;
}

/* Append a single value to the bat. */
gdk_return
BUNappend(BAT *b, const void *t, bool force)
{
	return BUNappendmulti(b, b->ttype && b->tvheap ? (const void *) &t : (const void *) t, 1, force);
}

gdk_return
BUNdelete(BAT *b, oid o)
{
	BATiter bi = bat_iterator(b);

	if (bi.count == 0) {
		bat_iterator_end(&bi);
		GDKerror("cannot delete from empty bat\n");
		return GDK_FAIL;
	}
	if (is_oid_nil(b->hseqbase)) {
		bat_iterator_end(&bi);
		GDKerror("cannot delete from bat with VOID hseqbase\n");
		return GDK_FAIL;
	}

	BUN p = o - b->hseqbase;

	if (bi.count - 1 != p) {
		bat_iterator_end(&bi);
		GDKerror("cannot delete anything other than last value\n");
		return GDK_FAIL;
	}
	if (b->batInserted >= bi.count) {
		bat_iterator_end(&bi);
		GDKerror("cannot delete committed value\n");
		return GDK_FAIL;
	}

	TRC_DEBUG(ALGO, ALGOBATFMT " deleting oid " OIDFMT "\n", ALGOBATPAR(b), o);
	/* load hash so that we can maintain it */
	(void) BATcheckhash(b);

	BUN nunique = HASHdelete(&bi, p, bi.ustr ? &(var_t){VarHeapVal(bi.base, p, bi.width)} : BUNtail(&bi, p));
	ATOMdel(b->ttype, b->tvheap, (var_t *) BUNtloc(&bi, p));
	bat_iterator_end(&bi);

	MT_lock_set(&b->theaplock);
	if (b->tmaxpos == p)
		b->tmaxpos = BUN_NONE;
	if (b->tminpos == p)
		b->tminpos = BUN_NONE;
	if (b->tnosorted >= p)
		b->tnosorted = 0;
	if (b->tnorevsorted >= p)
		b->tnorevsorted = 0;
	b->batCount--;
	if (nunique != 0)
		b->tunique_est = (double) nunique;
	else if (BATcount(b) < gdk_unique_estimate_keep_fraction)
		b->tunique_est = 0;
	if (b->batCount <= 1) {
		/* some trivial properties */
		b->tkey = true;
		b->tsorted = b->trevsorted = true;
		b->tnosorted = b->tnorevsorted = 0;
		if (b->batCount == 0) {
			b->tnil = false;
			b->tnonil = true;
		}
	}
	MT_lock_unset(&b->theaplock);
	OIDXdestroy(b);
	STRMPdestroy(b);
	RTREEdestroy(b);
	PROPdestroy(b);
	return GDK_SUCCEED;
}

/* @-  BUN replace
 * The last operation in this context is BUN replace. It assumes that
 * the header denotes a key. The old value association is destroyed
 * (if it exists in the first place) and the new value takes its
 * place.
 *
 * In order to make updates on void columns workable; replaces on them
 * are always done in-place. Performing them without bun-movements
 * greatly simplifies the problem. The 'downside' is that when
 * transaction management has to be performed, replaced values should
 * be saved explicitly.
 */
static gdk_return
BUNinplacemulti(BAT *b, const oid *positions, const void *values, BUN count, bool force, bool autoincr)
{
	BUN prv, nxt;
	const void *val;
	int (*atomcmp) (const void *, const void *) = ATOMlinear(b->ttype) ? ATOMcompare(b->ttype) : NULL;
	bool (*atomeq) (const void *, const void *) = ATOMequal(b->ttype);
	const void *atomnil = ATOMnilptr(b->ttype);

	MT_lock_set(&b->theaplock);
	BUN last = BATcount(b) - 1;
	BATiter bi = bat_iterator_nolock(b);
	/* zap alignment info */
	if (!force && (b->batRestricted != BAT_WRITE ||
		       ((ATOMIC_GET(&b->theap->refs) & HEAPREFS) > 1))) {
		MT_lock_unset(&b->theaplock);
		GDKerror("access denied to %s, aborting.\n",
			 BATgetId(b));
		assert(0);
		return GDK_FAIL;
	}
	TRC_DEBUG(ALGO, ALGOBATFMT " replacing " BUNFMT " values\n", ALGOBATPAR(b), count);
	if (b->ttype == TYPE_void) {
		PROPdestroy(b);
		b->tminpos = BUN_NONE;
		b->tmaxpos = BUN_NONE;
		b->tunique_est = 0.0;
	} else if (count > BATcount(b) / gdk_unique_estimate_keep_fraction) {
		b->tunique_est = 0;
	}
	ValRecord minprop, maxprop;
	const void *minbound = NULL, *maxbound = NULL;
	if (ATOMlinear(b->ttype)) {
		const ValRecord *prop;
		if ((prop = BATgetprop_nolock(b, GDK_MIN_BOUND)) != NULL &&
		    VALcopy(NULL, &minprop, prop) != NULL)
			minbound = VALptr(&minprop);
		if ((prop = BATgetprop_nolock(b, GDK_MAX_BOUND)) != NULL &&
		    VALcopy(NULL, &maxprop, prop) != NULL)
			maxbound = VALptr(&maxprop);
	}
	const bool notnull = BATgetprop_nolock(b, GDK_NOT_NULL) != NULL;
	MT_lock_unset(&b->theaplock);
	/* load hash so that we can maintain it */
	(void) BATcheckhash(b);
	MT_rwlock_wrlock(&b->thashlock);
	var_t off = 0;
	for (BUN i = 0; i < count; i++) {
		BUN p = autoincr ? positions[0] - b->hseqbase + i : positions[i] - b->hseqbase;
		const void *t = b->ttype && b->tvheap ?
			((const void **) values)[i] :
			(const void *) ((const char *) values + (i << b->tshift));
		bool isnil = atomnil && atomeq(t, atomnil);
		if (notnull && isnil) {
			assert(0);
			GDKerror("NULL value not within bounds\n");
			MT_rwlock_wrunlock(&b->thashlock);
			goto bailout;
		} else if (!isnil &&
			   ((minbound &&
			     atomcmp(t, minbound) < 0) ||
			    (maxbound &&
			     atomcmp(t, maxbound) >= 0))) {
			assert(0);
			GDKerror("value not within bounds\n");
			MT_rwlock_wrunlock(&b->thashlock);
			goto bailout;
		}

		/* retrieve old value, but if this comes from the
		 * logger, we need to deal with offsets that point
		 * outside of the valid vheap */
		if (b->ttype == TYPE_void) {
			val = BUNtpos(&bi, p);
		} else if (bi.type == TYPE_msk) {
			val = BUNtmsk(&bi, p);
		} else if (b->tvheap) {
			off = VarHeapVal(bi.base, p, bi.width);
			if (off == 0)
				val = ATOMnilptr(bi.type);
			else if (off < bi.vhfree)
				val = bi.vh->base + off;
			else
				val = NULL; /* bad offset */

		} else {
			val = BUNtloc(&bi, p);
		}

		if (val) {
			if (atomeq(val, t))
				continue; /* nothing to do */
			if (!isnil &&
			    b->tnil &&
			    atomeq(val, atomnil)) {
				/* if old value is nil and new value
				 * isn't, we're not sure anymore about
				 * the nil property, so we must clear
				 * it */
				MT_lock_set(&b->theaplock);
				b->tnil = false;
				MT_lock_unset(&b->theaplock);
			}
			if (b->ttype != TYPE_void && atomcmp != NULL) {
				if (bi.maxpos != BUN_NONE) {
					if (!isnil && atomcmp(BUNtail(&bi, bi.maxpos), t) < 0) {
						/* new value is larger
						 * than previous
						 * largest */
						bi.maxpos = p;
					} else if (bi.maxpos == p && !atomeq(BUNtail(&bi, bi.maxpos), t)) {
						/* old value is equal to
						 * largest and new value
						 * is smaller or nil (see
						 * above), so we don't
						 * know anymore which is
						 * the largest */
						bi.maxpos = BUN_NONE;
					}
				}
				if (bi.minpos != BUN_NONE) {
					if (!isnil && atomcmp(BUNtail(&bi, bi.minpos), t) > 0) {
						/* new value is smaller
						 * than previous
						 * smallest */
						bi.minpos = p;
					} else if (bi.minpos == p && !atomeq(BUNtail(&bi, bi.minpos), t)) {
						/* old value is equal to
						 * smallest and new value
						 * is larger or nil (see
						 * above), so we don't
						 * know anymore which is
						 * the largest */
						bi.minpos = BUN_NONE;
					}
				}
			}
			HASHdelete_locked(&bi, p, b->ustr ? &off : val);	/* first delete old value from hash */
		} else {
			/* out of range old value, so the properties and
			 * hash cannot be trusted */
			PROPdestroy(b);
			Hash *hs = b->thash;
			if (hs) {
				b->thash = NULL;
				doHASHdestroy(b, hs);
			}
			MT_lock_set(&b->theaplock);
			bi.minpos = BUN_NONE;
			bi.maxpos = BUN_NONE;
			b->tunique_est = 0.0;
			MT_lock_unset(&b->theaplock);
		}
		OIDXdestroy(b);
		STRMPdestroy(b);
		RTREEdestroy(b);
		BATrmprop(b, GDK_AVERAGE);
		BATrmprop(b, GDK_AVERAGE_COUNT);

		if (b->tvheap && b->ttype) {
			var_t _d;
			void *_ptr;
			_ptr = b->theap->base + p * b->twidth;
			switch (b->twidth) {
			case 1:
				_d = (var_t) * (uint8_t *) _ptr;
				if (_d != 0)
					_d += GDK_VAROFFSET;
				break;
			case 2:
				_d = (var_t) * (uint16_t *) _ptr;
				if (_d != 0)
					_d += GDK_VAROFFSET;
				break;
			case 4:
				_d = (var_t) * (uint32_t *) _ptr;
				break;
#if SIZEOF_VAR_T == 8
			case 8:
				_d = (var_t) * (uint64_t *) _ptr;
				break;
#endif
			default:
				MT_UNREACHABLE();
			}
			MT_lock_set(&b->theaplock);
			if (ATOMreplaceVAR(b, &_d, t) != GDK_SUCCEED) {
				MT_lock_unset(&b->theaplock);
				MT_rwlock_wrunlock(&b->thashlock);
				goto bailout;
			}
			off = _d;
			if (b->twidth < SIZEOF_VAR_T &&
			    (b->twidth <= 2 && _d != 0 ? _d - GDK_VAROFFSET : _d) >= ((size_t) 1 << (8 << b->tshift))) {
				/* doesn't fit in current heap, upgrade it */
				if (GDKupgradevarheap(b, _d, 0, bi.count) != GDK_SUCCEED) {
					MT_lock_unset(&b->theaplock);
					MT_rwlock_wrunlock(&b->thashlock);
					goto bailout;
				}
			}
			MT_lock_unset(&b->theaplock);
			/* reinitialize iterator after possible heap upgrade */
			{
				/* save and restore minpos/maxpos */
				BUN minpos = bi.minpos;
				BUN maxpos = bi.maxpos;
				bi = bat_iterator_nolock(b);
				bi.minpos = minpos;
				bi.maxpos = maxpos;
			}
			_ptr = b->theap->base + p * b->twidth;
			switch (b->twidth) {
			case 1:
				if (_d != 0)
					_d -= GDK_VAROFFSET;
				* (uint8_t *) _ptr = (uint8_t) _d;
				break;
			case 2:
				if (_d != 0)
					_d -= GDK_VAROFFSET;
				* (uint16_t *) _ptr = (uint16_t) _d;
				break;
			case 4:
				* (uint32_t *) _ptr = (uint32_t) _d;
				break;
#if SIZEOF_VAR_T == 8
			case 8:
				* (uint64_t *) _ptr = (uint64_t) _d;
				break;
#endif
			default:
				MT_UNREACHABLE();
			}
		} else if (ATOMstorage(b->ttype) == TYPE_msk) {
			mskSetVal(b, p, * (msk *) t);
		} else {
			assert(BATatoms[b->ttype].atomPut == NULL);
			switch (ATOMsize(b->ttype)) {
			case 0:	     /* void */
				break;
			case 1:
				((bte *) b->theap->base)[p] = * (bte *) t;
				break;
			case 2:
				((sht *) b->theap->base)[p] = * (sht *) t;
				break;
			case 4:
				((int *) b->theap->base)[p] = * (int *) t;
				break;
			case 8:
				((lng *) b->theap->base)[p] = * (lng *) t;
				break;
			case 16:
#ifdef HAVE_HGE
				((hge *) b->theap->base)[p] = * (hge *) t;
#else
				((uuid *) b->theap->base)[p] = * (uuid *) t;
#endif
				break;
			default:
				memcpy(b->theap->base + p * ATOMsize(b->ttype),
				       t, ATOMsize(b->ttype));
				break;
			}
		}

		HASHinsert_locked(&bi, p, b->ustr ? &off : t);	/* insert new value into hash */

		prv = p > 0 ? p - 1 : BUN_NONE;
		nxt = p < last ? p + 1 : BUN_NONE;

		MT_lock_set(&b->theaplock);
		if (atomcmp) {
			if (b->tsorted) {
				if (prv != BUN_NONE &&
				    atomcmp(t, BUNtail(&bi, prv)) < 0) {
					b->tsorted = false;
					b->tnosorted = p;
				} else if (nxt != BUN_NONE &&
					   atomcmp(t, BUNtail(&bi, nxt)) > 0) {
					b->tsorted = false;
					b->tnosorted = nxt;
				} else if (b->ttype != TYPE_void && BATtdense(b)) {
					if (prv != BUN_NONE &&
					    1 + * (oid *) BUNtloc(&bi, prv) != * (oid *) t) {
						b->tseqbase = oid_nil;
					} else if (nxt != BUN_NONE &&
						   * (oid *) BUNtloc(&bi, nxt) != 1 + * (oid *) t) {
						b->tseqbase = oid_nil;
					} else if (prv == BUN_NONE &&
						   nxt == BUN_NONE) {
						b->tseqbase = * (oid *) t;
					}
				}
			} else if (b->tnosorted == p || b->tnosorted == p + 1)
				b->tnosorted = 0;
			if (b->trevsorted) {
				if (prv != BUN_NONE &&
				    atomcmp(t, BUNtail(&bi, prv)) > 0) {
					b->trevsorted = false;
					b->tnorevsorted = p;
				} else if (nxt != BUN_NONE &&
					   atomcmp(t, BUNtail(&bi, nxt)) < 0) {
					b->trevsorted = false;
					b->tnorevsorted = nxt;
				}
			} else if (b->tnorevsorted == p || b->tnorevsorted == p + 1)
				b->tnorevsorted = 0;
		}
		if (((b->ttype != TYPE_void) & b->tkey) && b->batCount > 1) {
			BATkey(b, false);
		} else if (!b->tkey && (b->tnokey[0] == p || b->tnokey[1] == p))
			b->tnokey[0] = b->tnokey[1] = 0;
		if (b->tnonil && ATOMstorage(b->ttype) != TYPE_msk)
			b->tnonil = t && !atomeq(t, atomnil);
		MT_lock_unset(&b->theaplock);
	}
	BUN nunique = b->thash ? b->thash->nunique : 0;
	MT_rwlock_wrunlock(&b->thashlock);
	MT_lock_set(&b->theaplock);
	if (nunique != 0) {
		b->tunique_est = (double) nunique;
		if (nunique == b->batCount && !b->tkey)
			BATkey(b, true);
	} else if (b->tkey)
		b->tunique_est = (double) b->batCount;
	b->tminpos = bi.minpos;
	b->tmaxpos = bi.maxpos;
	b->theap->dirty = true;
	if (b->tvheap)
		b->tvheap->dirty = true;
	if (b->tsheap)
		b->tsheap->dirty = true;
	MT_lock_unset(&b->theaplock);

	return GDK_SUCCEED;

  bailout:
	if (minbound)
		VALclear(&minprop);
	if (maxbound)
		VALclear(&maxprop);
	return GDK_FAIL;
}

/* Replace multiple values given by their positions with the given values. */
gdk_return
BUNreplacemulti(BAT *b, const oid *positions, const void *values, BUN count, bool force)
{
	BATcheck(b, GDK_FAIL);

	if (b->ttype == TYPE_void && BATmaterialize(b, BUN_NONE) != GDK_SUCCEED)
		return GDK_FAIL;

	return BUNinplacemulti(b, positions, values, count, force, false);
}

/* Replace multiple values starting from a given position with the given
 * values. */
gdk_return
BUNreplacemultiincr(BAT *b, oid position, const void *values, BUN count, bool force)
{
	BATcheck(b, GDK_FAIL);

	if (b->ttype == TYPE_void && BATmaterialize(b, BUN_NONE) != GDK_SUCCEED)
		return GDK_FAIL;

	return BUNinplacemulti(b, &position, values, count, force, true);
}

gdk_return
BUNreplace(BAT *b, oid id, const void *t, bool force)
{
	return BUNreplacemulti(b, &id, b->ttype && b->tvheap ? (const void *) &t : t, 1, force);
}

/* very much like BUNreplace, but this doesn't make any changes if the
 * tail column is void */
gdk_return
void_inplace(BAT *b, oid id, const void *val, bool force)
{
	assert(id >= b->hseqbase && id < b->hseqbase + BATcount(b));
	if (id < b->hseqbase || id >= b->hseqbase + BATcount(b)) {
		GDKerror("id out of range\n");
		return GDK_FAIL;
	}
	if (b->ttype == TYPE_void)
		return GDK_SUCCEED;
	return BUNinplacemulti(b, &id, b->ttype && b->tvheap ? (const void *) &val : (const void *) val, 1, force, false);
}

/*
 * @- BUN Lookup
 * Location of a BUN using a value should use the available indexes to
 * speed up access. If indexes are lacking then a hash index is
 * constructed under the assumption that 1) multiple access to the BAT
 * can be expected and 2) building the hash is only slightly more
 * expensive than the full linear scan.  BUN_NONE is returned if no
 * such element could be found.  In those cases where the type is
 * known and a hash index is available, one should use the inline
 * functions to speed-up processing.
 */
static inline BUN
slowfnd(BATiter *bi, const void *v)
{
	BUN p, q;

	if (bi->ustr) {
		var_t off = *(var_t *) v;
		BATloop(bi, p, q) {
			if (off == VarHeapVal(bi->base, p, bi->width))
				return p;
		}
	} else {
		bool (*atomeq)(const void *, const void *) = ATOMequal(bi->type);
		BATloop(bi, p, q) {
			if ((*atomeq)(v, BUNtail(bi, p))) {
				return p;
			}
		}
	}
	return BUN_NONE;
}

static BUN
mskfnd(BAT *b, msk v)
{
	BUN p, q;

	if (v) {
		/* find a 1 value */
		for (p = 0, q = (BATcount(b) + 31) / 32; p < q; p++) {
			if (((uint32_t *) b->theap->base)[p] != 0) {
				/* there's at least one 1 bit */
				return p * 32 + candmask_lobit(((uint32_t *) b->theap->base)[p]);
			}
		}
	} else {
		/* find a 0 value */
		for (p = 0, q = (BATcount(b) + 31) / 32; p < q; p++) {
			if (((uint32_t *) b->theap->base)[p] != ~0U) {
				/* there's at least one 0 bit */
				return p * 32 + candmask_lobit(~((uint32_t *) b->theap->base)[p]);
			}
		}
	}
	return BUN_NONE;
}

BUN
BUNfnd(BAT *b, const void *v)
{
	BUN r = BUN_NONE;
	BATiter bi;

	BATcheck(b, BUN_NONE);
	if (!v || BATcount(b) == 0)
		return r;
	if (complex_cand(b)) {
		struct canditer ci;
		canditer_init(&ci, NULL, b);
		return canditer_search(&ci, * (const oid *) v, false);
	}
	if (BATtvoid(b))
		return BUNfndVOID(b, v);
	if (ATOMstorage(b->ttype) == TYPE_msk) {
		return mskfnd(b, *(msk*)v);
	}
	if (!BATcheckhash(b)) {
		if (BATordered(b) || BATordered_rev(b))
			return SORTfnd(b, v);
	}
	var_t off = 0;
	if (b->ustr) {
		BAT *u = BBP_desc(b->ustr);
		if ((r = BUNfnd(u, v)) == BUN_NONE)
			return r;
		bi = bat_iterator(u);
		off = VarHeapVal(bi.base, r, bi.width);
		bat_iterator_end(&bi);
		v = &off;
	}
	(void) BAThash(b);
	bi = bat_iterator_hash(b);
	if (bi.hash) {
		switch (ATOMbasetype(bi.type)) {
		case TYPE_bte:
			HASHloop_bte(&bi, bi.hash, r, v)
				break;
			break;
		case TYPE_sht:
			HASHloop_sht(&bi, bi.hash, r, v)
				break;
			break;
		case TYPE_int:
			HASHloop_int(&bi, bi.hash, r, v)
				break;
			break;
		case TYPE_flt:
			HASHloop_flt(&bi, bi.hash, r, v)
				break;
			break;
		case TYPE_dbl:
			HASHloop_dbl(&bi, bi.hash, r, v)
				break;
			break;
		case TYPE_lng:
			HASHloop_lng(&bi, bi.hash, r, v)
				break;
			break;
#ifdef HAVE_HGE
		case TYPE_hge:
			HASHloop_hge(&bi, bi.hash, r, v)
				break;
			break;
#endif
		case TYPE_uuid:
			HASHloop_uuid(&bi, bi.hash, r, v)
				break;
			break;
		case TYPE_inet4:
			HASHloop_inet4(&bi, bi.hash, r, v)
				break;
			break;
		case TYPE_inet6:
			HASHloop_inet6(&bi, bi.hash, r, v)
				break;
			break;
		case TYPE_str:
			if (bi.ustr) {
				HASHloop_var_t(&bi, bi.hash, r, v)
					break;
			} else {
				HASHloop_str(&bi, bi.hash, r, v)
					break;
			}
			break;
		default:
			HASHloop(&bi, bi.hash, r, v)
				break;
			break;
		}
	} else {
		/* can't build hash table, search the slow way */
		GDKclrerr();
		r = slowfnd(&bi, v);
	}
	bat_iterator_end(&bi);
	return r;
}

/*
 * @+ BAT Property Management
 *
 * The function BATcount returns the number of active elements in a
 * BAT.  Counting is type independent.  It can be implemented quickly,
 * because the system ensures a dense BUN list.
 */
void
BATsetcapacity(BAT *b, BUN cnt)
{
	b->batCapacity = cnt;
	assert(b->batCount <= cnt);
}

/* Set the batCount value for the bat and also set some dependent
 * properties.  This function should be called only when it is save from
 * concurrent use (e.g. when theaplock is being held). */
void
BATsetcount(BAT *b, BUN cnt)
{
	/* head column is always VOID, and some head properties never change */
	assert(!is_oid_nil(b->hseqbase));
	assert(cnt <= BUN_MAX);

	b->batCount = cnt;
	if (b->theap->parentid == b->batCacheid) {
		b->theap->dirty |= b->ttype != TYPE_void && cnt > 0;
		b->theap->free = tailsize(b, cnt);
	}
	if (b->ttype == TYPE_void)
		b->batCapacity = cnt;
	if (cnt <= 1) {
		b->tsorted = b->trevsorted = ATOMlinear(b->ttype);
		b->tnosorted = b->tnorevsorted = 0;
	}
	/* if the BAT was made smaller, we need to zap some values */
	if (b->tnosorted >= BATcount(b))
		b->tnosorted = 0;
	if (b->tnorevsorted >= BATcount(b))
		b->tnorevsorted = 0;
	if (b->tnokey[0] >= BATcount(b) || b->tnokey[1] >= BATcount(b)) {
		b->tnokey[0] = 0;
		b->tnokey[1] = 0;
	}
	if (b->ttype == TYPE_void) {
		b->tsorted = true;
		if (is_oid_nil(b->tseqbase)) {
			b->tkey = cnt <= 1;
			b->trevsorted = true;
			b->tnil = true;
			b->tnonil = false;
		} else {
			b->tkey = true;
			b->trevsorted = cnt <= 1;
			b->tnil = false;
			b->tnonil = true;
		}
	}
	assert(b->batCapacity >= cnt);
}

/*
 * The key and name properties can be changed at any time.  Keyed
 * dimensions are automatically supported by an auxiliary hash-based
 * access structure to speed up searching. Turning off the key
 * integrity property does not cause the index to disappear. It can
 * still be used to speed-up retrieval. The routine BATkey sets the
 * key property of the association head.
 */
gdk_return
BATkey(BAT *b, bool flag)
{
	BATcheck(b, GDK_FAIL);
	if (b->ttype == TYPE_void) {
		if (BATtdense(b) && !flag) {
			GDKerror("dense column must be unique.\n");
			return GDK_FAIL;
		}
		if (is_oid_nil(b->tseqbase) && flag && b->batCount > 1) {
			GDKerror("void column cannot be unique.\n");
			return GDK_FAIL;
		}
	}
	b->tkey = flag;
	if (!flag) {
		b->tseqbase = oid_nil;
	} else {
		b->tnokey[0] = b->tnokey[1] = 0;
		b->tunique_est = (double) b->batCount;
		if (b->tsheap) {
			*sheap_enabled(b->tsheap) = 0;
			b->tsheap->dirty = true;
		}
	}
	gdk_return rc = GDK_SUCCEED;
	if (flag && VIEWtparent(b)) {
		/* if a view is key, then so is the parent if the two
		 * are aligned */
		BAT *bp = BATdescriptor(VIEWtparent(b));
		if (bp != NULL) {
			MT_lock_set(&bp->theaplock);
			if (BATcount(b) == BATcount(bp) &&
			    ATOMtype(BATttype(b)) == ATOMtype(BATttype(bp)) &&
			    !BATtkey(bp) &&
			    ((BATtvoid(b) && BATtvoid(bp) && b->tseqbase == bp->tseqbase) ||
			     BATcount(b) == 0))
				rc = BATkey(bp, true);
			MT_lock_unset(&bp->theaplock);
			BBPunfix(bp->batCacheid);
		}
	}
	return rc;
}

void
BAThseqbase(BAT *b, oid o)
{
	if (b != NULL) {
		assert(o <= GDK_oid_max);	/* i.e., not oid_nil */
		assert(o + BATcount(b) <= GDK_oid_max);
		b->hseqbase = o;
	}
}

void
BATtseqbase(BAT *b, oid o)
{
	assert(o <= oid_nil);
	if (b == NULL)
		return;
	assert(is_oid_nil(o) || o + BATcount(b) <= GDK_oid_max);
	if (ATOMtype(b->ttype) == TYPE_oid) {
		b->tseqbase = o;

		/* adapt keyness */
		if (BATtvoid(b)) {
			b->tsorted = true;
			if (is_oid_nil(o)) {
				b->tkey = b->batCount <= 1;
				b->tnonil = b->batCount == 0;
				b->tnil = b->batCount > 0;
				b->trevsorted = true;
				b->tnosorted = b->tnorevsorted = 0;
				if (!b->tkey) {
					b->tnokey[0] = 0;
					b->tnokey[1] = 1;
				} else {
					b->tnokey[0] = b->tnokey[1] = 0;
				}
			} else {
				if (!b->tkey) {
					b->tkey = true;
					b->tnokey[0] = b->tnokey[1] = 0;
				}
				b->tnonil = true;
				b->tnil = false;
				b->trevsorted = b->batCount <= 1;
				if (!b->trevsorted)
					b->tnorevsorted = 1;
				b->tunique_est = (double) b->batCount;
			}
		}
	} else {
		assert(o == oid_nil);
		b->tseqbase = oid_nil;
	}
}

BAT *
BATsetaccess(BAT *b, restrict_t newmode)
{
	BATcheck(b, NULL);
	if (newmode != BAT_READ &&
	    (isVIEW(b) || (ATOMIC_GET(&b->theap->refs) & HEAPREFS) > 1)) {
		BAT *bn = COLcopy(b, b->ttype, true, b->batRole);
		BBPunfix(b->batCacheid);
		if (bn == NULL)
			return NULL;
		b = bn;
	}
	MT_lock_set(&b->theaplock);
	if (b->batRestricted != BAT_WRITE && newmode == BAT_WRITE) {
		GDKerror("cannot make read-only bat read-write");
		MT_lock_unset(&b->theaplock);
		BBPunfix(b->batCacheid);
		return NULL;
	}

	if (b->batRestricted != newmode &&
	    (b->tvheap == NULL || b->tvheap->storage != STORE_NOWN)) {
		b->batRestricted = newmode;
	}
	MT_lock_unset(&b->theaplock);
	return b;
}

restrict_t
BATgetaccess(BAT *b)
{
	BATcheck(b, BAT_WRITE);
	MT_lock_set(&b->theaplock);
	restrict_t restricted = b->batRestricted;
	MT_lock_unset(&b->theaplock);
	return restricted;
}

/*
 * @- change BAT persistency (persistent,session,transient)
 * In the past, we prevented BATS with certain types from being saved at all:
 * - BATs of BATs, as having recursive bats creates cascading
 *   complexities in commits/aborts.
 * - any atom with refcounts, as the BBP has no overview of such
 *   user-defined refcounts.
 * - pointer types, as the values they point to are bound to be transient.
 *
 * However, nowadays we do allow such saves, as the BBP swapping
 * mechanism was altered to be able to save transient bats temporarily
 * to disk in order to make room.  Thus, we must be able to save any
 * transient BAT to disk.
 *
 * What we don't allow is to make such bats persistent.
 *
 * Although the persistent state does influence the allowed mmap
 * modes, this only goes for the *real* committed persistent
 * state. Making the bat persistent with BATmode does not matter for
 * the heap modes until the commit point is reached. So we do not need
 * to do anything with heap modes yet at this point.
 */
gdk_return
BATmode(BAT *b, bool transient)
{
	BATcheck(b, GDK_FAIL);

	/* can only make a bat PERSISTENT if its role is already
	 * PERSISTENT */
	assert(transient || b->batRole == PERSISTENT);
	/* cannot make a view PERSISTENT */
	assert(transient || !isVIEW(b));

	if (b->batRole == TRANSIENT && !transient) {
		GDKerror("cannot change mode of BAT in TRANSIENT farm.\n");
		return GDK_FAIL;
	}

	BATiter bi = bat_iterator(b);
	bool mustrelease = false;
	bool mustretain = false;
	bat bid = b->batCacheid;

	if (transient != bi.transient) {
		if (!transient) {
			if (ATOMisdescendant(b->ttype, TYPE_ptr)) {
				GDKerror("%s type implies that %s[%s] "
					 "cannot be made persistent.\n",
					 ATOMname(b->ttype), BATgetId(b),
					 ATOMname(b->ttype));
				bat_iterator_end(&bi);
				return GDK_FAIL;
			}
		}

		/* we need to delay the calls to BBPretain and
		 * BBPrelease until after we have released our reference
		 * to the heaps (i.e. until after bat_iterator_end),
		 * because in either case, BBPfree can be called (either
		 * directly here or in BBPtrim) which waits for the heap
		 * reference to come down.  BBPretain calls incref which
		 * waits until the trim that is waiting for us is done,
		 * so that causes deadlock, and BBPrelease can call
		 * BBPfree which causes deadlock with a single thread */
		if (!transient) {
			/* persistent BATs get a logical reference */
			mustretain = true;
		} else if (!bi.transient) {
			/* transient BATs loose their logical reference */
			mustrelease = true;
		}
		MT_lock_set(&GDKswapLock(bid));
		if (!transient) {
			if (BBP_status(bid) & BBPDELETED) {
				BBP_status_on(bid, BBPEXISTING);
				BBP_status_off(bid, BBPDELETED);
			} else
				BBP_status_on(bid, BBPNEW);
		} else if (!bi.transient) {
			if (!(BBP_status(bid) & BBPNEW))
				BBP_status_on(bid, BBPDELETED);
			BBP_status_off(bid, BBPPERSISTENT);
		}
		/* session bats or persistent bats that did not
		 * witness a commit yet may have been saved */
		MT_lock_set(&b->theaplock);
		if (b->batCopiedtodisk) {
			if (!transient) {
				BBP_status_off(bid, BBPTMP);
			} else {
				/* TMcommit must remove it to
				 * guarantee free space */
				BBP_status_on(bid, BBPTMP);
			}
		}
		b->batTransient = transient;
		MT_lock_unset(&b->theaplock);
		MT_lock_unset(&GDKswapLock(bid));
	}
	bat_iterator_end(&bi);
	/* retain/release after bat_iterator_end because of refs to heaps */
	if (mustretain)
		BBPretain(bid);
	else if (mustrelease)
		BBPrelease(bid);
	return GDK_SUCCEED;
}

/* BATassertProps checks whether properties are set correctly.  Under
 * no circumstances will it change any properties.  Note that the
 * "nil" property is not actually used anywhere, but it is checked. */

#ifdef NDEBUG
/* assertions are disabled, turn failing tests into a message */
#undef assert
#define assert(test)	((void) ((test) || (TRC_CRITICAL(CHECK, "Assertion `%s' failed\n", #test), 0)))
#endif

static void
assert_ascii(const char *s)
{
	if (!strNil(s)) {
		while (*s) {
			assert((*s & 0x80) == 0);
			s++;
		}
	}
}

/* Assert that properties are set correctly.
 *
 * A BAT can have a bunch of properties set.  Mostly, the property
 * bits are set if we *know* the property holds, and not set if we
 * don't know whether the property holds (or if we know it doesn't
 * hold).  All properties are per column.
 *
 * The properties currently maintained are:
 *
 * seqbase	Only valid for TYPE_oid and TYPE_void columns: each
 *		value in the column is exactly one more than the
 *		previous value, starting at position 0 with the value
 *		stored in this property.
 *		This implies sorted, key, nonil (which therefore need
 *		to be set).
 * nil		There is at least one NIL value in the column.
 * nonil	There are no NIL values in the column.
 * key		All values in the column are distinct.
 * sorted	The column is sorted (ascending).  If also revsorted,
 *		then all values are equal.
 * revsorted	The column is reversely sorted (descending).  If
 *		also sorted, then all values are equal.
 * nosorted	BUN position which proofs not sorted (given position
 *		and one before are not ordered correctly).
 * norevsorted	BUN position which proofs not revsorted (given position
 *		and one before are not ordered correctly).
 * nokey	Pair of BUN positions that proof not all values are
 *		distinct (i.e. values at given locations are equal).
 * ascii	Only valid for TYPE_str columns: all strings in the column
 *		are ASCII, i.e. the UTF-8 encoding for all characters is a
 *		single byte.
 *
 * Note that the functions BATtseqbase and BATkey also set more
 * properties than you might suspect.  When setting properties on a
 * newly created and filled BAT, you may want to first make sure the
 * batCount is set correctly (e.g. by calling BATsetcount), then use
 * BATtseqbase and BATkey, and finally set the other properties.
 *
 * For a view, we cannot check all properties, since it is possible with
 * the way the SQL layer works, that a parent BAT gets changed, changing
 * the properties, while there is a view.  The view is supposed to look
 * at only the non-changing part of the BAT (through candidate lists),
 * but this means that the properties of the view might not be correct.
 * For this reason, for views, we skip all property checking that looks
 * at the BAT content.
 */

void
BATassertProps(BAT *b)
{
	unsigned bbpstatus;
	BUN p, q;
	int (*cmpf)(const void *, const void *);
	bool (*eqf)(const void *, const void *);
	int cmp;
	const void *prev = NULL, *valp, *nilp;
	char filename[sizeof(b->theap->filename)];
	bool isview1, isview2;

	/* do the complete check within a lock */
	MT_lock_set(&b->theaplock);

	/* general BAT sanity */
	assert(b != NULL);
	assert(b->batCacheid > 0);
	assert(b->batCacheid < getBBPsize());
	assert(b == BBP_desc(b->batCacheid));
	assert(b->batCount >= b->batInserted);

	/* headless */
	assert(b->hseqbase <= GDK_oid_max); /* non-nil seqbase */
	assert(b->hseqbase + BATcount(b) <= GDK_oid_max);

	isview1 = b->theap->parentid != b->batCacheid;
	isview2 = b->tvheap && b->tvheap->parentid != b->batCacheid;

	bbpstatus = BBP_status(b->batCacheid);
	/* only at most one of BBPDELETED, BBPEXISTING, BBPNEW may be set */
	assert(((bbpstatus & BBPDELETED) != 0) +
	       ((bbpstatus & BBPEXISTING) != 0) +
	       ((bbpstatus & BBPNEW) != 0) <= 1);

	assert(b->ttype >= TYPE_void);
	assert(b->ttype < GDKatomcnt);
	assert(isview1 ||
	       b->ttype == TYPE_void ||
	       BBPfarms[b->theap->farmid].roles & (1 << b->batRole));
	assert(b->ttype == TYPE_void ||
	       BBPfarms[b->theap->farmid].roles & (1 << b->theap->role));
	assert(isview2 ||
	       b->tvheap == NULL ||
	       (BBPfarms[b->tvheap->farmid].roles & (1 << b->batRole)));
	assert(b->tvheap == NULL ||
	       (BBPfarms[b->tvheap->farmid].roles & (1 << b->tvheap->role)));
	assert(b->tvheap == NULL ||
	       !b->tvheap->noelim ||
	       b->tvheap->role != PERSISTENT);

	cmpf = ATOMcompare(b->ttype);
	eqf = ATOMequal(b->ttype);
	nilp = ATOMnilptr(b->ttype);

	assert(isview1 || b->theap->free >= tailsize(b, BATcount(b)));
	if (b->ttype != TYPE_void) {
		assert(b->batCount <= b->batCapacity);
		assert(isview1 || b->theap->size >= b->theap->free);
		if (ATOMstorage(b->ttype) == TYPE_msk) {
			/* 32 values per 4-byte word (that's not the
			 * same as 8 values per byte...) */
			assert(isview1 || b->theap->size >= 4 * ((b->batCapacity + 31) / 32));
		} else
			assert(isview1 || b->theap->size >> b->tshift >= b->batCapacity);
	}
	if (!isview1) {
		strtconcat(filename, sizeof(filename),
			   BBP_physical(b->theap->parentid),
			   b->ttype == TYPE_str ? b->twidth == 1 ? ".tail1" : b->twidth == 2 ? ".tail2" :
#if SIZEOF_VAR_T == 8
			   b->twidth == 4 ? ".tail4" :
#endif
			   ".tail" : ".tail",
			   NULL);
		assert(strcmp(b->theap->filename, filename) == 0);
	}
	if (!isview2 && b->tvheap) {
		strtconcat(filename, sizeof(filename),
			   BBP_physical(b->tvheap->parentid),
			   ".theap",
			   NULL);
		assert(strcmp(b->tvheap->filename, filename) == 0);
	}

	/* void, str and blob imply varsized */
	if ((ATOMstorage(b->ttype) == TYPE_str && !b->ustr) ||
	    ATOMstorage(b->ttype) == TYPE_blob)
		assert(b->tvheap != NULL);
	/* other "known" types are not varsized */
	if (ATOMstorage(b->ttype) > TYPE_void &&
	    ATOMstorage(b->ttype) < TYPE_str)
		assert(b->tvheap == NULL);
	/* shift and width have a particular relationship */
	if (ATOMstorage(b->ttype) == TYPE_str)
		assert(b->twidth >= 1 && b->twidth <= ATOMsize(b->ttype));
	else
		assert(b->twidth == ATOMsize(b->ttype));
	assert(b->tseqbase <= oid_nil);
	/* only oid/void columns can be dense */
	assert(is_oid_nil(b->tseqbase) || b->ttype == TYPE_oid || b->ttype == TYPE_void);
	/* a column cannot both have and not have NILs */
	assert(!b->tnil || !b->tnonil);
	/* only string columns can be ASCII */
	assert(!b->tascii || ATOMstorage(b->ttype) == TYPE_str);
	if (b->ttype == TYPE_void) {
		assert(b->tshift == 0);
		assert(b->twidth == 0);
		assert(b->tsorted);
		if (is_oid_nil(b->tseqbase)) {
			assert(b->tvheap == NULL);
			assert(BATcount(b) == 0 || !b->tnonil);
			assert(BATcount(b) <= 1 || !b->tkey);
			assert(b->trevsorted);
		} else {
			if (b->tvheap != NULL) {
				/* candidate list with exceptions */
				assert(b->batRole == TRANSIENT || b->batRole == SYSTRANS);
				assert(b->tvheap->free <= b->tvheap->size);
				assert(b->tvheap->free >= sizeof(ccand_t));
				assert((negoid_cand(b) && ccand_free(b) % SIZEOF_OID == 0) || mask_cand(b));
				if (negoid_cand(b) && ccand_free(b) > 0) {
					const oid *oids = (const oid *) ccand_first(b);
					q = ccand_free(b) / SIZEOF_OID;
					assert(oids != NULL);
					assert(b->tseqbase + BATcount(b) + q <= GDK_oid_max);
					/* exceptions within range */
					assert(oids[0] >= b->tseqbase);
					assert(oids[q - 1] < b->tseqbase + BATcount(b) + q);
					/* exceptions sorted */
					for (p = 1; p < q; p++)
						assert(oids[p - 1] < oids[p]);
				}
			}
			assert(b->tseqbase + b->batCount <= GDK_oid_max);
			assert(BATcount(b) == 0 || !b->tnil);
			assert(BATcount(b) <= 1 || !b->trevsorted);
			assert(b->tkey);
			assert(b->tnonil);
		}
		MT_lock_unset(&b->theaplock);
		return;
	}

	BATiter bi  = bat_iterator_nolock(b);

	if (BATtdense(b)) {
		assert(b->tseqbase + b->batCount <= GDK_oid_max);
		assert(b->ttype == TYPE_oid);
		assert(b->tsorted);
		assert(b->tkey);
		assert(b->tnonil);
		if ((q = b->batCount) != 0) {
			const oid *o = (const oid *) Tloc(b, 0);
			assert(*o == b->tseqbase);
			for (p = 1; p < q; p++)
				assert(o[p - 1] + 1 == o[p]);
		}
		MT_lock_unset(&b->theaplock);
		return;
	}
	assert(UINT32_C(1) << b->tshift == b->twidth);
	/* only linear atoms can be sorted */
	assert(!b->tsorted || ATOMlinear(b->ttype));
	assert(!b->trevsorted || ATOMlinear(b->ttype));
	if (ATOMlinear(b->ttype)) {
		assert(b->tnosorted == 0 ||
		       (b->tnosorted > 0 &&
			b->tnosorted < b->batCount));
		assert(!b->tsorted || b->tnosorted == 0);
		if (!isview1 &&
		    !isview2 &&
		    !b->tsorted &&
		    b->tnosorted > 0 &&
		    b->tnosorted < b->batCount)
			assert(cmpf(BUNtail(&bi, b->tnosorted - 1),
				    BUNtail(&bi, b->tnosorted)) > 0);
		assert(b->tnorevsorted == 0 ||
		       (b->tnorevsorted > 0 &&
			b->tnorevsorted < b->batCount));
		assert(!b->trevsorted || b->tnorevsorted == 0);
		if (!isview1 &&
		    !isview2 &&
		    !b->trevsorted &&
		    b->tnorevsorted > 0 &&
		    b->tnorevsorted < b->batCount)
			assert(cmpf(BUNtail(&bi, b->tnorevsorted - 1),
				    BUNtail(&bi, b->tnorevsorted)) < 0);
	}
	/* if tkey property set, both tnokey values must be 0 */
	assert(!b->tkey || (b->tnokey[0] == 0 && b->tnokey[1] == 0));
	if (!isview1 &&
	    !isview2 &&
	    !b->tkey &&
	    (b->tnokey[0] != 0 || b->tnokey[1] != 0)) {
		/* if tkey not set and tnokey indicates a proof of
		 * non-key-ness, make sure the tnokey values are in
		 * range and indeed provide a proof */
		assert(b->tnokey[0] != b->tnokey[1]);
		assert(b->tnokey[0] < b->batCount);
		assert(b->tnokey[1] < b->batCount);
		assert(eqf(BUNtail(&bi, b->tnokey[0]),
			   BUNtail(&bi, b->tnokey[1])));
	}
	/* var heaps must have sane sizes */
	assert(b->tvheap == NULL || b->tvheap->free <= b->tvheap->size);

	if (!b->tkey && !b->tsorted && !b->trevsorted &&
	    !b->tnonil && !b->tnil) {
		/* nothing more to prove */
		MT_lock_unset(&b->theaplock);
		return;
	}

	/* only do a scan if the bat is not a view */
	if (!isview1 && !isview2) {
		const ValRecord *prop;
		const void *maxval = NULL;
		const void *minval = NULL;
		const void *maxbound = NULL;
		const void *minbound = NULL;
		const bool notnull = BATgetprop_nolock(b, GDK_NOT_NULL) != NULL;
		bool seenmax = false, seenmin = false;
		bool seennil = false;

		if ((prop = BATgetprop_nolock(b, GDK_MAX_BOUND)) != NULL)
			maxbound = VALptr(prop);
		if ((prop = BATgetprop_nolock(b, GDK_MIN_BOUND)) != NULL)
			minbound = VALptr(prop);
		if (b->tmaxpos != BUN_NONE) {
			assert(b->tmaxpos < BATcount(b));
			maxval = BUNtail(&bi, b->tmaxpos);
			assert(!eqf(maxval, nilp));
		}
		if (b->tminpos != BUN_NONE) {
			assert(b->tminpos < BATcount(b));
			minval = BUNtail(&bi, b->tminpos);
			assert(!eqf(minval, nilp));
		}
		/* min and max only make sense for linear types */
		assert(maxbound == NULL || ATOMlinear(b->ttype));
		assert(minbound == NULL || ATOMlinear(b->ttype));
		assert(maxval == NULL || ATOMlinear(b->ttype));
		assert(minval == NULL || ATOMlinear(b->ttype));
		if (ATOMstorage(b->ttype) == TYPE_msk || !ATOMlinear(b->ttype)) {
			/* for now, don't do extra checks for bit mask */
			;
		} else if (b->tsorted || b->trevsorted || !b->tkey) {
			/* if sorted (either way), or we don't have to
			 * prove uniqueness, we can do a simple
			 * scan */
			/* only call compare function if we have to */
			bool cmpprv = b->tsorted | b->trevsorted | b->tkey;

			BATloop(&bi, p, q) {
				valp = BUNtail(&bi, p);
				bool isnil = eqf(valp, nilp);
				assert(!isnil || !notnull);
				assert(!b->tnonil || !isnil);
				assert(b->ttype != TYPE_flt || !isinf(*(flt*)valp));
				assert(b->ttype != TYPE_dbl || !isinf(*(dbl*)valp));
				if (b->tascii)
					assert_ascii(valp);
				if (minbound && !isnil) {
					cmp = cmpf(minbound, valp);
					assert(cmp <= 0);
				}
				if (maxbound && !isnil) {
					cmp = cmpf(maxbound, valp);
					assert(cmp > 0);
				}
				if (maxval && !isnil) {
					cmp = cmpf(maxval, valp);
					assert(cmp >= 0);
					seenmax |= cmp == 0;
				}
				if (minval && !isnil) {
					cmp = cmpf(minval, valp);
					assert(cmp <= 0);
					seenmin |= cmp == 0;
				}
				if (prev && cmpprv) {
					cmp = cmpf(prev, valp);
					assert(!b->tsorted || cmp <= 0);
					assert(!b->trevsorted || cmp >= 0);
					assert(!b->tkey || cmp != 0);
				}
				seennil |= isnil;
				if (seennil && !cmpprv &&
				    maxval == NULL && minval == NULL &&
				    minbound == NULL && maxbound == NULL) {
					/* we've done all the checking
					 * we can do */
					break;
				}
				prev = valp;
			}
		} else {	/* b->tkey && !b->tsorted && !b->trevsorted */
			/* we need to check for uniqueness the hard
			 * way (i.e. using a hash table) */
			const char *nme = BBP_physical(b->batCacheid);
			Hash hsh;
			BUN mask;

			hsh = (Hash) {
				.heapbckt.parentid = b->batCacheid,
				.heaplink.parentid = b->batCacheid,
				.heaplink.farmid = BBPselectfarm(
					TEMPFARM, b->ttype, hashheap),
				.heaplink.role = TEMPFARM,
				.heapbckt.farmid = BBPselectfarm(
					TEMPFARM, b->ttype, hashheap),
				.heapbckt.role = TEMPFARM,
			};
			if (ATOMsize(b->ttype) == 1)
				mask = (BUN) 1 << 8;
			else if (ATOMsize(b->ttype) == 2)
				mask = (BUN) 1 << 16;
			else
				mask = HASHmask(b->batCount);
			if (hsh.heaplink.farmid < 0 ||
			    hsh.heapbckt.farmid < 0 ||
			    snprintf(hsh.heaplink.filename, sizeof(hsh.heaplink.filename), "%s.thshprpl%x", nme, (unsigned) MT_getpid()) >= (int) sizeof(hsh.heaplink.filename) ||
			    snprintf(hsh.heapbckt.filename, sizeof(hsh.heapbckt.filename), "%s.thshprpb%x", nme, (unsigned) MT_getpid()) >= (int) sizeof(hsh.heapbckt.filename) ||
			    HASHnew(&hsh, b->ttype, BATcount(b),
				    mask, BUN_NONE, false) != GDK_SUCCEED) {
				/* snprintf failing cannot happen, see
				 * comment in gdk.h about sizes near
				 * definition of BBPINIT */
				TRC_WARNING(BAT, "Cannot allocate hash table\n");
				goto abort_check;
			}
			BATloop(&bi, p, q) {
				BUN hb;
				BUN prb;
				valp = BUNtail(&bi, p);
				bool isnil = eqf(valp, nilp);
				assert(!isnil || !notnull);
				assert(b->ttype != TYPE_flt || !isinf(*(flt*)valp));
				assert(b->ttype != TYPE_dbl || !isinf(*(dbl*)valp));
				if (b->tascii)
					assert_ascii(valp);
				if (minbound && !isnil) {
					cmp = cmpf(minbound, valp);
					assert(cmp <= 0);
				}
				if (maxbound && !isnil) {
					cmp = cmpf(maxbound, valp);
					assert(cmp > 0);
				}
				if (maxval && !isnil) {
					cmp = cmpf(maxval, valp);
					assert(cmp >= 0);
					seenmax |= cmp == 0;
				}
				if (minval && !isnil) {
					cmp = cmpf(minval, valp);
					assert(cmp <= 0);
					seenmin |= cmp == 0;
				}
				prb = HASHprobe(&hsh, valp);
				for (hb = HASHget(&hsh, prb);
				     hb != BUN_NONE;
				     hb = HASHgetlink(&hsh, hb))
					if (eqf(valp, BUNtail(&bi, hb)))
						assert(!b->tkey);
				HASHputlink(&hsh, p, HASHget(&hsh, prb));
				HASHput(&hsh, prb, p);
				assert(!b->tnonil || !isnil);
				seennil |= isnil;
			}
			HEAPfree(&hsh.heaplink, true);
			HEAPfree(&hsh.heapbckt, true);
		}
	  abort_check:
		GDKclrerr();
		assert(maxval == NULL || seenmax);
		assert(minval == NULL || seenmin);
		assert(!b->tnil || seennil);
	}
	MT_lock_unset(&b->theaplock);
}
