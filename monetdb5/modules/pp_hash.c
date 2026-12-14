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
#include "gdk_time.h"
#include "mal_arguments.h"
#include "mal_interpreter.h"
#include "mal_instruction.h"
#include "mal_exception.h"
#include "mal_pipelines.h"
#include "matomic.h"
#include "pipeline.h"
#include "stream.h"
#include "pp_hash.h"

static int
str_cmp(const char * s1, const char * s2)
{
	return strcmp(s1,s2);
}

static unsigned int
log_base2(size_t n)
{
	unsigned int l ;

	for (l = 0; n; l++) {
		n >>= 1 ;
	}
	return l ;
}

/* ***** HASH TABLE ***** */
static hash_table *
_ht_init(hash_table *h)
{
	if (h->gids == NULL) {
		if (!h->perfect)
			h->vals = (char*)GDKmalloc(h->size * (size_t)h->width);
		h->gids = (hash_key_t*)GDKzalloc(sizeof(hash_key_t)* h->size);
		if (ATOMvarsized(h->type)) {
			h->pinned = GDKzalloc(sizeof(*h->pinned)*1024);
		}
		if ((!h->perfect && h->vals == NULL) || h->gids == NULL)
			goto error;
		if (h->p) {
			assert(h->pl_io.type == PIPELINE_IO_HASH_TABLE);
			h->pgids = (gid*)GDKmalloc(sizeof(gid)* h->size);
			if (h->pgids == NULL)
				goto error;
		}
	}
	return h;
  error:
	GDKfree(h->vals);
	GDKfree((void *)h->gids);
	GDKfree(h->pgids);
	return NULL;
}

static void
ht_destroy(hash_table *ht)
{
	GDKfree(ht->vals);
	GDKfree((void*)ht->gids);
	GDKfree(ht->pgids);
	if (ht->pinned) {
		for(int i=0; i < ht->pinned_nr; i++) {
			BBPunfix(ht->pinned[i]->parentid);
			HEAPdecref(ht->pinned[i], false);
		}
		GDKfree(ht->pinned);
	}
	if (ht->allocators) {
		for(int i = 0; i<ht->nr_allocators; i++) {
			if(ht->allocators[i])
				ma_destroy(ht->allocators[i]);
		}
		GDKfree(ht->allocators);
	}
	GDKfree(ht);
}

static hash_table *
_ht_create( int type, size_t size, hash_table *p, int vkey, bool perfect)
{
	hash_table *h = (hash_table*)GDKzalloc(sizeof(hash_table));
	if (!h)
		return NULL;
	int bits = log_base2(size-1);

	if (!type)
		type = TYPE_oid;
	h->pl_io.destroy = (pipeline_io_destroy)&ht_destroy;
	h->pl_io.type = PIPELINE_IO_HASH_TABLE;
	if (bits >= GIDBITS)
		bits = GIDBITS-1;
	h->bits = bits;
	h->size = (gid)1<<bits;
	h->mask = h->size-1;
	h->type = type;
	h->width = ATOMsize(type);
	h->last = 0;
	h->empty = 1;
	h->has_nil = 0;
	h->gid_NULL = oid_nil;
	h->p = p;
	h->pinned = NULL;
	h->pinned_nr = 0; /* no more than 1024 */
	h->vkey = vkey;
	h->perfect = perfect;
	if (type == TYPE_str && !h->vkey) {
		h->cmp = (fcmp)str_cmp;
		h->hsh = (fhsh)str_hsh;
	} else {
		type = !vkey ? type : vkey == 1 ? TYPE_bte : vkey == 2 ? TYPE_sht : vkey == 4 ? TYPE_int : TYPE_lng;
		h->cmp = (fcmp)ATOMcompare(type);
		h->hsh = (fhsh)BATatoms[type].atomHash;
		h->len = (flen)BATatoms[type].atomLen;
		if (vkey)
			h->type = type;
	}
	h->processed = 0;
	MT_rwlock_init(&h->rwlock, "ht_create");

	hash_table *h2 = _ht_init(h);
	if (h2 == NULL) {
		GDKfree(h);
		return NULL;
	}
	return h2;
}

hash_table *
ht_create(int type, size_t size, hash_table *p, int vkey, bool perfect)
{
	if (size < HT_MIN_SIZE)
		size = HT_MIN_SIZE;
	if (size > HT_MAX_SIZE)
		size = HT_MAX_SIZE;
	return _ht_create(type, size, p, vkey, perfect);
}

#define prnt(Type)							\
	do {								\
		Type *vals = ht->vals;					\
		for (gid i = 0; i < ht->size; i++)			\
		{							\
			gid g = (gid) ATOMIC_GET(&ht->gids[i]);		\
			if (g) {					\
				mnstr_printf(fdout, "#| %7"PRIuOID" ", i); \
				if (ht->pgids)				\
					mnstr_printf(fdout,  "| %7"PRIuOID" ", ht->pgids[g]); \
				mnstr_printf(fdout,  "| %7"PRIuOID" ", g - 1); \
				if (is_##Type##_nil(vals[g]))		\
					mnstr_printf(fdout, "| NIL\n"); \
				else					\
					mnstr_printf(fdout, "| %lld\n", (long long) vals[g]); \
			}						\
		}							\
	} while (0)
void
ht_print(stream *fdout, BAT *b)
{
	hash_table *ht = (hash_table*)b->pl_io;
	if (!ht) {
		mnstr_printf(fdout, "ht_print: BAT contains no pipeline_io hash_table\n");
	} else if (ht->pl_io.type != PIPELINE_IO_HASH_TABLE) {
		mnstr_printf(fdout, "ht_print: wrong pipeline_io type: expected %d, got %d\n", PIPELINE_IO_HASH_TABLE, ht->pl_io.type);
	} else {
		if (ht->pgids) {
			mnstr_printf(fdout, "#------------------------------------\n");
			mnstr_printf(fdout, "#|   HSH   |   PGID   |   GID   | VAL\n");
		} else {
			mnstr_printf(fdout, "#--------------------------\n");
			mnstr_printf(fdout, "#|   HSH   |   GID   | VAL\n");
		}
		switch(ht->type) {
		case TYPE_bit:
			prnt(bit);
			break;
		case TYPE_bte:
			prnt(bte);
			break;
		case TYPE_sht:
			prnt(sht);
			break;
		case TYPE_int:
		case TYPE_inet4:
			prnt(int);
			break;
		case TYPE_date:
			prnt(date);
			break;
		case TYPE_lng:
			prnt(lng);
			break;
		case TYPE_oid:
			prnt(oid);
			break;
		case TYPE_daytime:
			prnt(daytime);
			break;
		case TYPE_timestamp:
			prnt(timestamp);
			break;
#ifdef HAVE_HGE
		case TYPE_hge:
		case TYPE_uuid:
			prnt(hge);
			break;
#endif
		case TYPE_flt:
			prnt(flt);
			break;
		case TYPE_dbl:
			prnt(dbl);
			break;
		default:
			mnstr_printf(fdout, "ht_print: unsupported type %d\n", ht->type);
		}
		if (ht->pgids) {
			mnstr_printf(fdout, "#------------------------------------\n");
		} else {
			mnstr_printf(fdout, "#--------------------------\n");
		}
	}
}

void
ht_activate(hash_table *ht)
{
	MT_rwlock_rdlock(&ht->rwlock);
}

void
ht_deactivate(hash_table *ht)
{
	MT_rwlock_rdunlock(&ht->rwlock);
}

#define REHASH(Type)							\
	for(size_t i = 0; i < oldsize; i++) {				\
		Type *vals = ht->vals;					\
		hash_key_t og = ogids[i];				\
		if (og) {						\
			gid hv = (gid)Type##Hash(vals + og)&ht->mask, k = hv; \
			hash_key_t g = ngids[k];			\
			for (gid l=1; g; l++) {				\
				nextk;					\
				k &= ht->mask;				\
				g = ngids[k];				\
			}						\
			assert(!g);					\
			ngids[k] = og;					\
		}							\
	}								\

#define REHASH_f(Type)							\
	for(size_t i = 0; i < oldsize; i++) {				\
		Type *vals = ht->vals;					\
		hash_key_t og = ogids[i];				\
		if (og) {						\
			gid hv = (gid)Type##Hash(vals + og)&ht->mask, k = hv; \
			hash_key_t g = ngids[k];			\
			for (gid l=1; g; l++) {				\
				nextk;					\
				k &= ht->mask;				\
				g = ngids[k];				\
			}						\
			assert(!g);					\
			ngids[k] = og;					\
		}							\
	}								\

#define REHASH_a()							\
	for(size_t i = 0; i < oldsize; i++) {				\
		char **vals = ht->vals;					\
		hash_key_t og = ogids[i];				\
		if (og) {						\
			gid hv = (gid)ht->hsh(vals[og])&ht->mask, k = hv; \
			hash_key_t g = ngids[k];			\
			for (gid l=1; g; l++) {				\
				nextk;					\
				k &= ht->mask;				\
				g = ngids[k];				\
			}						\
			assert(!g);					\
			ngids[k] = og;					\
		}							\
	}								\

#define CREHASH(Type)							\
	for(size_t i = 0; i < oldsize; i++) {				\
		Type *vals = ht->vals;					\
		hash_key_t og = ogids[i];				\
		if (og) {						\
			gid hv = (gid)combine(pgids[og], Type##Hash(vals + og), prime)&ht->mask, k = hv; \
			hash_key_t g = ngids[k];			\
			for (gid l=1; g; l++) {				\
				nextk;					\
				k &= ht->mask;				\
				g = ngids[k];				\
			}						\
			assert(!g);					\
			ngids[k] = og;					\
		}							\
	}								\

#define CREHASH_f(Type)							\
	for(size_t i = 0; i < oldsize; i++) {				\
		Type *vals = ht->vals;					\
		hash_key_t og = ogids[i];				\
		if (og) {						\
			gid hv = (gid)combine(pgids[og], Type##Hash(vals + og), prime)&ht->mask, k = hv; \
			hash_key_t g = ngids[k];			\
			for (gid l=1; g; l++) {				\
				nextk;					\
				k &= ht->mask;				\
				g = ngids[k];				\
			}						\
			assert(!g);					\
			ngids[k] = og;					\
		}							\
	}								\

#define CREHASH_a()							\
	for(size_t i = 0; i < oldsize; i++) {				\
		char **vals = ht->vals;					\
		hash_key_t og = ogids[i];				\
		if (og) {						\
			gid hv = (gid)combine(pgids[og], ht->hsh(vals[og]), prime)&ht->mask, k = hv; \
			hash_key_t g = ngids[k];			\
			for (gid l=1; g; l++) {				\
				nextk;					\
				k &= ht->mask;				\
				g = ngids[k];				\
			}						\
			assert(!g);					\
			ngids[k] = og;					\
		}							\
	}								\


int
ht_rehash(hash_table *ht)
{
	size_t size = ht->size;
	ht_deactivate(ht);
	MT_rwlock_wrlock(&ht->rwlock);
	if (ht->size == size) { /* the lucky one ... */
		//dbl ratio = (ht->processed / (dbl)ht->last); /* hit ratio */
		//
		size_t newsize = ht->size * 4; /* later learn from growth and expected (max) number (of influx) */
		size_t oldsize = ht->size;

		int bits = log_base2(newsize-1);
		ht->size = (gid)1<<bits;
		ht->bits = bits;
		ht->mask = ht->size-1;
		/* realloc data */
		ht->vals = (char*)GDKrealloc(ht->vals, ht->size * (size_t)ht->width);
		if (ht->pgids)
			ht->pgids = (gid*)GDKrealloc(ht->pgids, sizeof(gid)* ht->size);
		if (ht->vals == NULL || ht->gids == NULL)
			goto error;

		hash_key_t *ogids = ht->gids;
		hash_key_t *ngids = (hash_key_t*)GDKzalloc(sizeof(hash_key_t)* ht->size);
		if (!ngids)
			goto error;

		int prime = hash_prime_nr[ht->bits-5];
		if (!ht->pgids) {
			switch(ht->type) {
			case TYPE_bit:
				REHASH(bit);
				break;
			case TYPE_bte:
				REHASH(bit);
				break;
			case TYPE_sht:
				REHASH(sht);
				break;
			case TYPE_int:
			case TYPE_inet4:
				REHASH(int);
				break;
			case TYPE_date:
				REHASH(date);
				break;
			case TYPE_lng:
				REHASH(lng);
				break;
			case TYPE_oid:
				REHASH(oid);
				break;
			case TYPE_daytime:
				REHASH(daytime);
				break;
			case TYPE_timestamp:
				REHASH(timestamp);
				break;
#ifdef HAVE_HGE
			case TYPE_hge:
			case TYPE_uuid:
				REHASH(hge);
				break;
#endif
			case TYPE_flt:
				REHASH_f(flt);
				break;
			case TYPE_dbl:
				REHASH_f(dbl);
				break;
			default:
				if (ATOMvarsized(ht->type)) {
					REHASH_a();
				}
			}
		} else {
			gid *pgids = ht->pgids;
			switch(ht->type) {
			case TYPE_bit:
				CREHASH(bit);
				break;
			case TYPE_bte:
				CREHASH(bit);
				break;
			case TYPE_sht:
				CREHASH(sht);
				break;
			case TYPE_int:
			case TYPE_inet4:
				CREHASH(int);
				break;
			case TYPE_date:
				CREHASH(date);
				break;
			case TYPE_lng:
				CREHASH(lng);
				break;
			case TYPE_oid:
				CREHASH(oid);
				break;
			case TYPE_daytime:
				CREHASH(daytime);
				break;
			case TYPE_timestamp:
				CREHASH(timestamp);
				break;
#ifdef HAVE_HGE
			case TYPE_hge:
			case TYPE_uuid:
				CREHASH(hge);
				break;
#endif
			case TYPE_flt:
				CREHASH_f(flt);
				break;
			case TYPE_dbl:
				CREHASH_f(dbl);
				break;
			default:
				if (ATOMvarsized(ht->type)) {
					CREHASH_a();
				}
			}
		}
		GDKfree((void*)ht->gids);
		ht->gids = ngids;
		MT_rwlock_wrunlock(&ht->rwlock);
		ht_activate(ht);
	} else {
		MT_rwlock_wrunlock(&ht->rwlock);
		ht_activate(ht);
	}
	return 0;
  error:
	GDKfree(ht->vals);
	GDKfree((void *)ht->gids);
	GDKfree(ht->pgids);
	return -1;
}

static str
OAHASHnew(Client cntxt, MalBlkPtr m, MalStkPtr s, InstrPtr p)
{
	(void)cntxt;

	bat *res = getArgReference_bat(s, p, 0);
	int tt = getArgType(m, p, 1);
	lng size = *getArgReference_lng(s, p, 2);
	hash_table *parent = NULL;
	BAT *pht = NULL;
	int vkey = 0;

	/* multiply with the magic estimation while avoiding overflow */
	size = size > ((dbl)INT64_MAX / 1.2 / 2.1)? INT64_MAX : (lng)(size * 1.2 * 2.1);

	if (p->argc >= 4) {
		int tt4 = getArgType(m, p, 3);
		int tt5 = (p->argc == 5) ? getArgType(m, p, 4) : 0;

		if (tt5 || tt4 != TYPE_int) {
			bat pid = *getArgReference_bat(s, p, 3);
			if ((pht = BATdescriptor(pid)) == NULL)
				return createException(MAL, "oahash.new", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
			parent = (hash_table*)pht->pl_io;
		}
		vkey = (tt5 || tt4 == TYPE_int) ? *getArgReference_int(s, p, tt4 == TYPE_int ? 3 : 4) : false;
	}

	BAT *b = COLnew(0, tt, 0, TRANSIENT);
	if (b == NULL) {
		BBPreclaim(pht);
		return createException(MAL, "oahash.new", SQLSTATE(HY013) MAL_MALLOC_FAIL);
	}
	b->pl_io = (struct pipeline_io*)ht_create(tt, (size_t)size, parent, vkey, false);
	BBPreclaim(pht);
	if (b->pl_io == NULL) {
		BBPunfix(b->batCacheid);
		return createException(MAL, "oahash.new", SQLSTATE(HY013) MAL_MALLOC_FAIL);
	}
	*res = b->batCacheid;
	BBPkeepref(b);
	return MAL_SUCCEED;
}

static str
FHASHnew(Client cntxt, MalBlkPtr m, MalStkPtr s, InstrPtr p)
{
	(void)cntxt;

	bat *res = getArgReference_bat(s, p, 0);
	int tt = getArgType(m, p, 1);
	lng size = *getArgReference_lng(s, p, 2);
	lng max = *getArgReference_lng(s, p, 3);
	hash_table *parent = NULL;
	BAT *pht = NULL;

	/* multiply with the magic estimation while avoiding overflow */
	size = size > ((dbl)INT64_MAX / 1.2 / 2.1)? INT64_MAX : (lng)(size * 1.2 * 2.1);

	BAT *b = COLnew(0, tt, 0, TRANSIENT);
	if (b == NULL) {
		BBPreclaim(pht);
		return createException(MAL, "fhash.new", SQLSTATE(HY013) MAL_MALLOC_FAIL);
	}
	hash_table *ht = ht_create(tt, (size_t)max, parent, 0, true);
	b->pl_io = (struct pipeline_io*)ht;
	BBPreclaim(pht);
	if (b->pl_io == NULL) {
		BBPunfix(b->batCacheid);
		return createException(MAL, "fhash.new", SQLSTATE(HY013) MAL_MALLOC_FAIL);
	}
	*res = b->batCacheid;
	BBPkeepref(b);
	return MAL_SUCCEED;
}

static str
OAHASHhashmark_init(Client ctx, bat *res, const bat *ht_sink, const bat *payload)
{
	(void)ctx;

	BAT *r = NULL, *ht = NULL, *hp = NULL;
	str err = NULL;

	ht = BATdescriptor(*ht_sink);
	if (!ht) {
		err = createException(SQL, "oahash.hashmark_init", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto error;
	}
	if (ht && ht->pl_io && ht->pl_io->error) {
		err = ht->pl_io->error;
		goto error;
	}
	if (payload && !is_bat_nil(*payload)) {
		hp = BATdescriptor(*payload);
		if (!hp) {
			err = createException(SQL, "oahash.hashmark_init", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
			goto error;
		}
	}

	hash_table *h = (hash_table*)ht->pl_io;
	if (hp)
		h = (hash_table*)hp->pl_io;
	/* assert(h && h->pl_io.type == PIPELINE_IO_HASH_TABLE); */
	BUN sz = h?(BUN)h->last:BATcount(ht); /* no hash ie outer cross product case */

	r = COLnew(0, TYPE_bit, sz, TRANSIENT);
	if (!r) {
		err = createException(SQL, "oahash.hashmark_init", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto error;
	}

	QryCtx *qry_ctx = MT_thread_get_qry_ctx();
	qry_ctx = qry_ctx ? qry_ctx : &(QryCtx) {.endtime = 0};
	bit *mrk = Tloc(r, 0);
	gid g = 0;
	/* init unused GIDs with bit_nil, used GIDs with FALSE */
	if (!h) {
		TIMEOUT_LOOP_IDX_DECL(i, sz, qry_ctx) {
			mrk[i] = false;
		}
	} else {
		TIMEOUT_LOOP_IDX_DECL(i, sz, qry_ctx) {
			mrk[i] = bit_nil;
		}
		TIMEOUT_LOOP_IDX_DECL(i, h->size, qry_ctx) {
			g = ATOMIC_GET_GID(h->gids+i);
			if(g) {
				mrk[g-1] = false;
			}
		}
	}
	TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.hashmark_init", RUNTIME_QRY_TIMEOUT));
	if (err)
		goto error;

	BATsetcount(r, sz);
	BATclearprops(r);
	r->tkey = FALSE;
	r->tsorted = r->trevsorted = FALSE;
	//*res = r->batCacheid;
	//BBPkeepref(r);
	//leave writable
	BBPretain(*res = r->batCacheid);
	BBPunfix(r->batCacheid);
	BBPunfix(ht->batCacheid);
	BBPreclaim(hp);
	return MAL_SUCCEED;
  error:
	BBPreclaim(r);
	BBPreclaim(ht);
	BBPreclaim(hp);
	return err;
}

static str
OAHASHmatched(Client ctx, bat *matched_first, const bat *matched, const bat *rows)
{
	(void)ctx;
	BAT *m = BATdescriptor(*matched);
	if (!m)
		return createException(MAL, "oahash.matched", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	BAT *r = BATdescriptor(*rows);
	if (!r) {
		BBPreclaim(m);
		return createException(MAL, "oahash.matched", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	BUN cnt = BATcount(r), k = 0;
	BAT *mo = COLnew(0, TYPE_oid, cnt, TRANSIENT);
	if (mo == NULL) {
		BBPreclaim(m);
		BBPreclaim(r);
		return createException(MAL, "oahash.matched", SQLSTATE(HY013) MAL_MALLOC_FAIL);
	}
	QryCtx *qry_ctx = MT_thread_get_qry_ctx();
	qry_ctx = qry_ctx ? qry_ctx : &(QryCtx) {.endtime = 0};
	bit *mrk = Tloc(m, 0);
	oid *row = Tloc(r, 0);
	oid *matched_only = Tloc(mo, 0);

	MT_lock_set(&m->theaplock);
	if (r->ttype == TYPE_oid) {
		TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {
			oid j = row[i];
			if (mrk[j] == FALSE) {
				mrk[j] = TRUE;
				matched_only[k++] = i;
			}
		}
	} else { /* handle voids */
		BUN off = r->tseqbase;
		TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {
			oid j = off + i;
			if (mrk[j] == FALSE) {
				mrk[j] = TRUE;
				matched_only[k++] = i;
			}
		}
	}
	MT_lock_unset(&m->theaplock);
	BATsetcount(mo, k);
	mo->tnonil = TRUE;
	mo->tkey = TRUE;
	mo->tsorted = TRUE;
	mo->trevsorted = FALSE;
	str err = MAL_SUCCEED;
	if (!err)
		TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.build", RUNTIME_QRY_TIMEOUT));
	BBPreclaim(m);
	BBPreclaim(r);
	*matched_first = mo->batCacheid;
	BBPkeepref(mo);
	return err;
}

static str
OAHASHmark_nils(Client ctx, bat *res, const bat *matched, const bat *nils, const bat *rows)
{
	(void)ctx;
	BAT *m = BATdescriptor(*matched);
	if (!m)
		return createException(MAL, "oahash.matched", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	BAT *n = BATdescriptor(*nils);
	if (!n) {
		BBPreclaim(m);
		return createException(MAL, "oahash.matched", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	BAT *r = BATdescriptor(*rows);
	if (!r) {
		BBPreclaim(m);
		BBPreclaim(n);
		return createException(MAL, "oahash.matched", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}
	BUN cnt = BATcount(r);
	QryCtx *qry_ctx = MT_thread_get_qry_ctx();
	qry_ctx = qry_ctx ? qry_ctx : &(QryCtx) {.endtime = 0};

	MT_lock_set(&m->theaplock);
	bit *mrk = Tloc(m, 0);
	bit *nil = Tloc(n, 0);
	oid *row = Tloc(r, 0);

	oid max = BATcount(m);
	oid maxval = r->tmaxval;
	str err = MAL_SUCCEED;

	if (!maxval) {
		if (r->ttype == TYPE_oid) {
			for(BUN i=0; i<cnt; i++) {
				oid j = row[i];
				if ((j+1) > maxval)
					maxval = j+1;
			}
		} else {
			maxval = r->tseqbase + BATcount(r) + 1;
		}
	}
	if (maxval > max && cnt) {
		MT_lock_unset(&m->theaplock);
		if (maxval > BATcapacity(m) && BATextend(m, maxval + 1024) != GDK_SUCCEED) {
			MT_lock_set(&m->theaplock);
			err = MAL_MALLOC_FAIL;
		}
		if (!err) {
			MT_lock_set(&m->theaplock);
			assert(BATcapacity(m) >= maxval);
			mrk = Tloc(m, 0);
			max = BATcount(m);
			if (max < maxval)
				memset(mrk+max, bit_nil, maxval-max);
			if (maxval > max)
				BATsetcount(m, maxval);
		}
	}
	if (!err && cnt) {
		if (r->ttype == TYPE_oid) {
			TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {
				oid j = row[i];
				assert(j<maxval);
				if (nil[i]) {
					mrk[j] = TRUE;
				} else {
					mrk[j] = FALSE;
				}
			}
		} else { /* handle voids */
			oid seq = r->tseqbase;
			TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {
				oid j = i + seq;
				assert(j<maxval);
				if (nil[i]) {
					mrk[j] = TRUE;
				} else {
					mrk[j] = FALSE;
				}
			}
		}
	}
	BATclearprops(m);
	MT_lock_unset(&m->theaplock);
	if (!err)
		TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.build", RUNTIME_QRY_TIMEOUT));
	BBPreclaim(m);
	BBPreclaim(n);
	*res = r->batCacheid;
	BBPkeepref(r);
	return err;
}

static str
UHASHext(Client cntxt, MalBlkPtr m, MalStkPtr s, InstrPtr p)
{
	(void)cntxt;
	(void)m;

	bat *res = getArgReference_bat(s, p, 0);
	bat *in = getArgReference_bat(s, p, 1);

	BAT *i = BATdescriptor(*in);
	if (!i)
		return createException(MAL, "hash.ext", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	hash_table *h = (hash_table*)i->pl_io;
	if (!h || h->pl_io.type != PIPELINE_IO_HASH_TABLE) {
		BBPreclaim(i);
		return createException(MAL, "hash.ext", SQLSTATE(HY002) "Missing hash table");
	}
	BAT *r = BATdense(0, 0, (BUN)h->last);
	BBPreclaim(i);
	if (!r) {
		return createException(MAL, "hash.ext", SQLSTATE(HY013) MAL_MALLOC_FAIL);
	}
	*res = r->batCacheid;
	BBPkeepref(r);
	return MAL_SUCCEED;
}

/* ***** HASH OPERATORS ***** */

#define aprep_heap(BT, SB, SK)						\
	do {								\
		MT_lock_set(&SB->theaplock);				\
		MT_lock_set(&BT->theaplock);				\
		if (!VIEWvtparent(BT)) { /* TODO this VIEWvtparent probably doesn't need the locks */ \
			MT_lock_unset(&BT->theaplock);			\
			MT_lock_unset(&SB->theaplock);			\
			local_storage = true;				\
			pipeline_lock(pl);				\
			if (!SK->allocators) {				\
				SK->allocators = (allocator**)GDKzalloc(pl->p->nr_workers*sizeof(allocator*)); \
				if (!SK->allocators) {			\
					pipeline_unlock(pl);		\
					err = createException(MAL, "oahash.build", SQLSTATE(HY013) MAL_MALLOC_FAIL); \
					goto error;			\
				} else {				\
					SK->nr_allocators = pl->p->nr_workers; \
				}					\
			}						\
			pipeline_unlock(pl);				\
			assert(pl->wid < pl->p->nr_workers);		\
			if (!SK->allocators[pl->wid]) {			\
				char name[MT_NAME_LEN];			\
				snprintf(name, sizeof(name), "pp%d", pl->wid); \
				SK->allocators[pl->wid] = create_allocator(name, false); \
				if (!SK->allocators[pl->wid]) {		\
					err = createException(MAL, "oahash.build", SQLSTATE(HY013) MAL_MALLOC_FAIL); \
					goto error;			\
				}					\
			}						\
		} else if (BATcount(BT) && BATcount(SB) == 0 && SB->tvheap->parentid == SB->batCacheid) { \
			MT_lock_unset(&BT->theaplock);			\
			MT_lock_unset(&SB->theaplock);			\
			BATswap_heaps(SB, BT, pl);			\
		} else if (SB->tvheap->parentid != BT->tvheap->parentid) { \
			int i = 0;					\
			for(i = 0; i < SK->pinned_nr; i++) {		\
				if (SK->pinned[i] == BT->tvheap)	\
					break;				\
			}						\
			if (i == SK->pinned_nr) {			\
				BBPfix(BT->tvheap->parentid);		\
				HEAPincref(BT->tvheap);			\
				SK->pinned[SK->pinned_nr++] = BT->tvheap; \
				assert(SK->pinned_nr < 1024);		\
			}						\
			MT_lock_unset(&BT->theaplock);			\
			MT_lock_unset(&SB->theaplock);			\
		} else {						\
			MT_lock_unset(&BT->theaplock);			\
			MT_lock_unset(&SB->theaplock);			\
		}							\
	} while(0)

#define group(Type)							\
	do {								\
		Type *bp = Tloc(b, 0);					\
		Type *vals = h->vals;					\
									\
		TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {		\
			bool fnd = 0;					\
			gid g = 0;					\
			while (!fnd) {					\
				gid k = (gid)Type##Hash(bp + i)&h->mask; \
				g = ATOMIC_GET_GID(h->gids+k);		\
				assert(g<(gid)h->size);			\
				while (g && vals[g] != bp[i]) {		\
					k++;				\
					k &= h->mask;			\
					g = ATOMIC_GET_GID(h->gids+k);	\
				}					\
				if (!g) {				\
					if (slots == 0) {		\
						slots = ht_preclaim(private); \
						slot = ATOMIC_ADD_GID(&h->last, slots); \
						if (((slot*100)/70) >= (gid)h->size) { \
							hash_rehash(h, pl, err); \
							vals = h->vals; \
							continue;	\
						}			\
					}				\
					slots--;			\
					g = ++slot;			\
					vals[g] = bp[i];		\
					if (!ATOMIC_CAS(h->gids+k, &expected, g)) { \
						slots++;		\
						slot--;			\
						continue;		\
					}				\
				}					\
				fnd = 1;				\
			}						\
			gp[i] = g-1;					\
			if (need_has_nil) {				\
				bit is_nil = is_##Type##_nil(bp[i]);	\
				if (!h->has_nil && is_nil) {		\
					bit old_has_nil = (bit) ATOMIC_OR(&h->has_nil, is_nil); \
					if (old_has_nil != (bit) h->has_nil) { \
						assert(!old_has_nil && h->has_nil && is_oid_nil(h->gid_NULL)); \
						ATOMIC_SET(&h->gid_NULL, gp[i]); \
					}				\
				}					\
			}						\
		}							\
	} while (0)

#define vgroup()							\
	do {								\
		if (BATtdense(b)) {					\
			oid *vals = h->vals;				\
			struct canditer ci;				\
			canditer_init(&ci, NULL, b);			\
			cnt = ci.ncand;					\
									\
			TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {	\
				bool fnd = 0;				\
				oid bpi = canditer_next(&ci);		\
				gid g = 0;				\
				while (!fnd) {				\
					gid k = (gid)oidHash(&bpi)&h->mask; \
					g = ATOMIC_GET_GID(h->gids+k);	\
					while (g && vals[g] != bpi) {	\
						k++;			\
						k &= h->mask;		\
						g = ATOMIC_GET_GID(h->gids+k); \
					}				\
					if (!g) {			\
						if (slots == 0) {	\
							slots = ht_preclaim(private); \
							slot = ATOMIC_ADD_GID(&h->last, slots); \
							if (((slot*100)/70) >= (gid)h->size) { \
								hash_rehash(h, pl, err); \
								vals = h->vals; \
								continue; \
							}		\
						}			\
						slots--;		\
						g = ++slot;		\
						vals[g] = bpi;		\
						if (!ATOMIC_CAS(h->gids+k, &expected, g)) { \
							slots++;	\
							slot--;		\
							continue;	\
						}			\
					}				\
					fnd = 1;			\
				}					\
				gp[i] = g-1;				\
			}						\
		} else {						\
			oid *vals = h->vals;				\
			cnt = BATcount(b);				\
			oid bpi = oid_nil;				\
									\
			TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {	\
				bool fnd = 0;				\
				gid g = 0;				\
				while (!fnd) {				\
					gid k = (gid)oidHash(&bpi)&h->mask; \
					g = ATOMIC_GET_GID(h->gids+k);	\
					while (g && vals[g] != bpi) {	\
						k++;			\
						k &= h->mask;		\
						g = ATOMIC_GET_GID(h->gids+k); \
					}				\
					if (!g) {			\
						if (slots == 0) {	\
							slots = ht_preclaim(private); \
							slot = ATOMIC_ADD_GID(&h->last, slots); \
							if (((slot*100)/70) >= (gid)h->size) { \
								hash_rehash(h, pl, err); \
								vals = h->vals; \
								continue; \
							}		\
						}			\
						slots--;		\
						g = ++slot;		\
						vals[g] = bpi;		\
						if (!ATOMIC_CAS(h->gids+k, &expected, g)) { \
							slots++;	\
							slot--;		\
							continue;	\
						}			\
					}				\
					fnd = 1;			\
				}					\
				gp[i] = g-1;				\
			}						\
		}							\
	} while (0)

#define fgroup(Type)							\
	do {								\
		Type *bp = Tloc(b, 0);					\
		Type *vals = h->vals;					\
									\
		TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {		\
			bool fnd = 0;					\
			gid g = 0;					\
			while (!fnd) {					\
				gid k = (gid)Type##Hash(bp + i)&h->mask; \
				g = ATOMIC_GET_GID(h->gids+k);		\
				while (g && (!(is_##Type##_nil(bp[i]) && is_##Type##_nil(vals[g])) && \
					     vals[g] != bp[i])) {	\
					k++;				\
					k &= h->mask;			\
					g = ATOMIC_GET_GID(h->gids+k);	\
				}					\
				if (!g) {				\
					if (slots == 0) {		\
						slots = ht_preclaim(private); \
						slot = ATOMIC_ADD_GID(&h->last, slots); \
						if (((slot*100)/70) >= (gid)h->size) { \
							hash_rehash(h, pl, err); \
							vals = h->vals; \
							continue;	\
						}			\
					}				\
					slots--;			\
					g = ++slot;			\
					vals[g] = bp[i];		\
					if (!ATOMIC_CAS(h->gids+k, &expected, g)) { \
						slots++;		\
						slot--;			\
						continue;		\
					}				\
				}					\
				fnd = 1;				\
			}						\
			gp[i] = g-1;					\
			if (need_has_nil) {				\
				bit is_nil = is_##Type##_nil(bp[i]);	\
				if (!h->has_nil && is_nil) {		\
					bit old_has_nil = (bit) ATOMIC_OR(&h->has_nil, is_nil); \
					if (old_has_nil != (bit) h->has_nil) { \
						assert(!old_has_nil && h->has_nil && is_oid_nil(h->gid_NULL)); \
						ATOMIC_SET(&h->gid_NULL, gp[i]); \
					}				\
				}					\
			}						\
		}							\
	} while (0)

#define agroup()							\
	do {								\
		BATiter bi = bat_iterator(b);				\
		char **vals = h->vals;					\
									\
		TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {		\
			bool fnd = 0;					\
			var_t voff = VarHeapVal(bi.base,i,bi.width);	\
			void *bpi = voff == 0 ? (void*) ATOMnilptr((bi).type) : (void *) ((bi).vh->base+voff); \
			gid g = 0;					\
			while (!fnd) {					\
				gid k = (gid)h->hsh(bpi)&h->mask;	\
				g = ATOMIC_GET_GID(h->gids+k);		\
				while (g && (vals[g] && h->cmp(vals[g], bpi) != 0)) { \
					k++;				\
					k &= h->mask;			\
					g = ATOMIC_GET_GID(h->gids+k);	\
				}					\
				if (!g) {				\
					if (slots == 0) {		\
						slots = ht_preclaim(private); \
						slot = ATOMIC_ADD_GID(&h->last, slots); \
						if (((slot*100)/70) >= (gid)h->size) { \
							hash_rehash(h, pl, err); \
							vals = h->vals; \
							continue;	\
						}			\
					}				\
					slots--;			\
					g = ++slot;			\
					vals[g] = bpi;			\
					if (!ATOMIC_CAS(h->gids+k, &expected, g)) { \
						slots++;		\
						slot--;			\
						continue;		\
					}				\
				}					\
				fnd = 1;				\
			}						\
			gp[i] = g-1;					\
			if (need_has_nil) {				\
				bit is_nil = (voff == 0);		\
				if (!h->has_nil && is_nil) {		\
					bit old_has_nil = (bit) ATOMIC_OR(&h->has_nil, is_nil); \
					if (old_has_nil != (bit) h->has_nil) { \
						assert(!old_has_nil && h->has_nil && is_oid_nil(h->gid_NULL)); \
						ATOMIC_SET(&h->gid_NULL, gp[i]); \
					}				\
				}					\
			}						\
		}							\
		bat_iterator_end(&bi);					\
	} while (0)

#define agroup_(P)							\
	do {								\
		BATiter bi = bat_iterator(b);				\
		char **vals = h->vals;					\
		allocator *ma = h->allocators[P->wid];			\
									\
		if (ATOMstorage(tt) == TYPE_str) {			\
			TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {	\
				bool fnd = 0;				\
				var_t voff = VarHeapVal(bi.base,i,bi.width); \
				void *bpi = voff == 0 ? (void*) ATOMnilptr((bi).type) : (void *) ((bi).vh->base+voff); \
				gid g = 0;				\
				while (!fnd) {				\
					gid k = (gid)str_hsh(bpi)&h->mask; \
					g = ATOMIC_GET_GID(h->gids+k);	\
					while (g && (vals[g] && h->cmp(vals[g], bpi) != 0)) { \
						k++;			\
						k &= h->mask;		\
						g = ATOMIC_GET_GID(h->gids+k); \
					}				\
					if (!g) {			\
						if (slots == 0) {	\
							slots = ht_preclaim(private); \
							slot = ATOMIC_ADD_GID(&h->last, slots); \
							if (((slot*100)/70) >= (gid)h->size) { \
								hash_rehash(h, pl, err); \
								vals = h->vals; \
								continue; \
							}		\
						}			\
						slots--;		\
						g = ++slot;		\
						vals[g] = ma_strdup(ma, bpi); \
						if (!ATOMIC_CAS(h->gids+k, &expected, g)) { \
							slots++;	\
							slot--;		\
							continue;	\
						}			\
					}				\
					fnd = 1;			\
				}					\
				gp[i] = g-1;				\
				if (need_has_nil) {			\
					bit is_nil = (voff == 0);	\
					if (!h->has_nil && is_nil) {	\
						bit old_has_nil = (bit) ATOMIC_OR(&h->has_nil, is_nil); \
						if (old_has_nil != (bit) h->has_nil) { \
							assert(!old_has_nil && h->has_nil && is_oid_nil(h->gid_NULL)); \
							ATOMIC_SET(&h->gid_NULL, gp[i]); \
						}			\
					}				\
				}					\
			}						\
		} else { /* other ATOMvarsized, e.g. BLOB */		\
			int (*atomcmp)(const void *, const void *) = ATOMcompare(tt); \
			TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {	\
				bool fnd = 0;				\
				var_t voff = VarHeapVal(bi.base,i,bi.width); \
				void *bpi = voff == 0 ? (void*) ATOMnilptr((bi).type) : (void *) ((bi).vh->base+voff); \
				gid g = 0;				\
				while (!fnd) {				\
					gid k = (gid)h->hsh(bpi)&h->mask; \
					g = ATOMIC_GET_GID(h->gids+k);	\
					while (g && (vals[g] && atomcmp(vals[g], bpi) != 0)) { \
						k++;			\
						k &= h->mask;		\
						g = ATOMIC_GET_GID(h->gids+k); \
					}				\
					if (!g) {			\
						if (slots == 0) {	\
							slots = ht_preclaim(private); \
							slot = ATOMIC_ADD_GID(&h->last, slots); \
							if (((slot*100)/70) >= (gid)h->size) { \
								hash_rehash(h, pl, err); \
								vals = h->vals; \
								continue; \
							}		\
						}			\
						slots--;		\
						g = ++slot;		\
						vals[g] = ma_copy(ma, bpi, h->len(bpi)); \
						if (!ATOMIC_CAS(h->gids+k, &expected, g)) { \
							slots++;	\
							slot--;		\
							continue;	\
						}			\
					}				\
					fnd = 1;			\
				}					\
				gp[i] = g-1;				\
				if (need_has_nil) {			\
					bit is_nil = (voff == 0);	\
					if (!h->has_nil && is_nil) {	\
						bit old_has_nil = (bit) ATOMIC_OR(&h->has_nil, is_nil); \
						if (old_has_nil != (bit) h->has_nil) { \
							assert(!old_has_nil && h->has_nil && is_oid_nil(h->gid_NULL)); \
							ATOMIC_SET(&h->gid_NULL, gp[i]); \
						}			\
					}				\
				}					\
			}						\
		}							\
		bat_iterator_end(&bi);					\
	} while (0)

#define derive(Type)							\
	do {								\
		Type *bp = Tloc(b, 0);					\
		Type *vals = h->vals;					\
									\
		TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {		\
			if (need_has_nil)				\
				(void)ATOMIC_OR(&h->has_nil, is_##Type##_nil(bp[i])); \
			bool fnd = 0;					\
			gid g = 0;					\
			while (!fnd) {					\
				gid k = (gid)combine(gi[i], Type##Hash(bp + i), prime)&h->mask; \
				g = ATOMIC_GET_GID(h->gids+k);		\
				while (g && (pgids[g] != gi[i] || vals[g] != bp[i])) { \
					k++;				\
					k &= h->mask;			\
					g = ATOMIC_GET_GID(h->gids+k);	\
				}					\
				if (!g) {				\
					if (slots == 0) {		\
						slots = ht_preclaim(private); \
						slot = ATOMIC_ADD_GID(&h->last, slots); \
						if (((slot*100)/70) >= (gid)h->size) { \
							hash_rehash(h, pl, err); \
							vals = h->vals; \
							pgids = h->pgids; \
							prime = hash_prime_nr[h->bits-5]; \
							continue;	\
						}			\
					}				\
					slots--;			\
					g = ++slot;			\
					vals[g] = bp[i];		\
					pgids[g] = gi[i];		\
					if (!ATOMIC_CAS(h->gids+k, &expected, g)) { \
						slots++;		\
						slot--;			\
						continue;		\
					}				\
				}					\
				fnd = 1;				\
			}						\
			gp[i] = g-1;					\
		}							\
	} while (0)

#define vderive()							\
	do {								\
		if (BATtdense(b)) {					\
			oid *vals = h->vals;				\
			struct canditer ci;				\
			canditer_init(&ci, NULL, b);			\
			cnt = ci.ncand;					\
									\
			TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {	\
				bool fnd = 0;				\
				oid bpi = canditer_next(&ci);		\
				gid g = 0;				\
				while (!fnd) {				\
					gid k = (gid)combine(gi[i], oidHash(&bpi), prime)&h->mask; \
					g = ATOMIC_GET_GID(h->gids+k);	\
					while (g && (pgids[g] != gi[i] || vals[g] != bpi)) { \
						k++;			\
						k &= h->mask;		\
						g = ATOMIC_GET_GID(h->gids+k); \
					}				\
					if (!g) {			\
						if (slots == 0) {	\
							slots = ht_preclaim(private); \
							slot = ATOMIC_ADD_GID(&h->last, slots); \
							if (((slot*100)/70) >= (gid)h->size) { \
								hash_rehash(h, pl, err); \
								vals = h->vals; \
								pgids = h->pgids; \
								prime = hash_prime_nr[h->bits-5]; \
								continue; \
							}		\
						}			\
						slots--;		\
						g = ++slot;		\
						vals[g] = bpi;		\
						pgids[g] = gi[i];	\
						if (!ATOMIC_CAS(h->gids+k, &expected, g)) { \
							slots++;	\
							slot--;		\
							continue;	\
						}			\
					}				\
					fnd = 1;			\
				}					\
				gp[i] = g-1;				\
			}						\
		} else {						\
			oid *vals = h->vals;				\
			cnt = BATcount(b);				\
			oid bpi = oid_nil;				\
									\
			TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {	\
				bool fnd = 0;				\
				gid g = 0;				\
				while (!fnd) {				\
					gid k = (gid)combine(gi[i], oidHash(&bpi), prime)&h->mask; \
					g = ATOMIC_GET_GID(h->gids+k);	\
					while (g && (pgids[g] != gi[i] || vals[g] != bpi)) { \
						k++;			\
						k &= h->mask;		\
						g = ATOMIC_GET_GID(h->gids+k); \
					}				\
					if (!g) {			\
						if (slots == 0) {	\
							slots = ht_preclaim(private); \
							slot = ATOMIC_ADD_GID(&h->last, slots); \
							if (((slot*100)/70) >= (gid)h->size) { \
								hash_rehash(h, pl, err); \
								vals = h->vals; \
								pgids = h->pgids; \
								prime = hash_prime_nr[h->bits-5]; \
								continue; \
							}		\
						}			\
						slots--;		\
						g = ++slot;		\
						vals[g] = bpi;		\
						pgids[g] = gi[i];	\
						if (!ATOMIC_CAS(h->gids+k, &expected, g)) { \
							slots++;	\
							slot--;		\
							continue;	\
						}			\
					}				\
					fnd = 1;			\
				}					\
				gp[i] = g-1;				\
			}						\
		}							\
	} while (0)

#define fderive(Type)							\
	do {								\
		Type *bp = Tloc(b, 0);					\
		Type *vals = h->vals;					\
									\
		TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {		\
			if (need_has_nil)				\
				(void)ATOMIC_OR(&h->has_nil, is_##Type##_nil(bp[i])); \
			bool fnd = 0;					\
			gid g = 0;					\
			while (!fnd) {					\
				gid k = (gid)combine(gi[i], Type##Hash(bp + i), prime)&h->mask; \
				g = ATOMIC_GET_GID(h->gids+k);		\
				while (g && (pgids[g] != gi[i] || (!(is_##Type##_nil(bp[i]) && is_##Type##_nil(vals[g])) && vals[g] != bp[i]))) { \
					k++;				\
					k &= h->mask;			\
					g = ATOMIC_GET_GID(h->gids+k);	\
				}					\
				if (!g) {				\
					if (slots == 0) {		\
						slots = ht_preclaim(private); \
						slot = ATOMIC_ADD_GID(&h->last, slots); \
						if (((slot*100)/70) >= (gid)h->size) { \
							hash_rehash(h, pl, err); \
							vals = h->vals; \
							pgids = h->pgids; \
							prime = hash_prime_nr[h->bits-5]; \
							continue;	\
						}			\
					}				\
					slots--;			\
					g = ++slot;			\
					vals[g] = bp[i];		\
					pgids[g] = gi[i];		\
					if (!ATOMIC_CAS(h->gids+k, &expected, g)) { \
						slots++;		\
						slot--;			\
						continue;		\
					}				\
				}					\
				fnd = 1;				\
			}						\
			gp[i] = g-1;					\
		}							\
	} while (0)

#define aderive()							\
	do {								\
		BATiter bi = bat_iterator(b);				\
		char **vals = h->vals;					\
									\
		TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {		\
			bool fnd = 0;					\
			var_t voff = VarHeapVal(bi.base,i,bi.width);	\
			void *bpi = voff == 0 ? (void*) ATOMnilptr((bi).type) : (void *) ((bi).vh->base+voff); \
			if (need_has_nil)				\
				(void)ATOMIC_OR(&h->has_nil, (voff == 0)); \
			gid g = 0;					\
			while (!fnd) {					\
				gid k = (gid)combine(gi[i], h->hsh(bpi), prime)&h->mask; \
				g = ATOMIC_GET_GID(h->gids+k);		\
				while (g && (pgids[g] != gi[i] || (vals[g] && h->cmp(vals[g], bpi) != 0))) { \
					k++;				\
					k &= h->mask;			\
					g = ATOMIC_GET_GID(h->gids+k);	\
				}					\
				if (!g) {				\
					if (slots == 0) {		\
						slots = ht_preclaim(private); \
						slot = ATOMIC_ADD_GID(&h->last, slots); \
						if (((slot*100)/70) >= (gid)h->size) { \
							hash_rehash(h, pl, err); \
							vals = h->vals; \
							pgids = h->pgids; \
							prime = hash_prime_nr[h->bits-5]; \
							continue;	\
						}			\
					}				\
					slots--;			\
					g = ++slot;			\
					vals[g] = bpi;			\
					pgids[g] = gi[i];		\
					if (!ATOMIC_CAS(h->gids+k, &expected, g)) { \
						slots++;		\
						slot--;			\
						continue;		\
					}				\
				}					\
				fnd = 1;				\
			}						\
			gp[i] = g-1;					\
		}							\
		bat_iterator_end(&bi);					\
	} while (0)

#define aderive_(P)							\
	do {								\
		BATiter bi = bat_iterator(b);				\
		char **vals = h->vals;					\
		allocator *ma = h->allocators[P->wid];			\
									\
		if (ATOMstorage(tt) == TYPE_str) {			\
			TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {	\
				bool fnd = 0;				\
				var_t voff = VarHeapVal(bi.base,i,bi.width); \
				void *bpi = voff == 0 ? (void*) ATOMnilptr((bi).type) : (void *) ((bi).vh->base+voff); \
				if (need_has_nil)			\
					(void)ATOMIC_OR(&h->has_nil, (voff == 0)); \
				gid g = 0;				\
				while (!fnd) {				\
					gid k = (gid)combine(gi[i], str_hsh(bpi), prime)&h->mask; \
					g = ATOMIC_GET_GID(h->gids+k);	\
					while (g && (pgids[g] != gi[i] || (vals[g] && h->cmp(vals[g], bpi) != 0))) { \
						k++;			\
						k &= h->mask;		\
						g = ATOMIC_GET_GID(h->gids+k); \
					}				\
					if (!g) {			\
						if (slots == 0) {	\
							slots = ht_preclaim(private); \
							slot = ATOMIC_ADD_GID(&h->last, slots); \
							if (((slot*100)/70) >= (gid)h->size) { \
								hash_rehash(h, pl, err); \
								vals = h->vals; \
								pgids = h->pgids; \
								prime = hash_prime_nr[h->bits-5]; \
								continue; \
							}		\
						}			\
						slots--;		\
						g = ++slot;		\
						vals[g] = ma_strdup(ma, bpi); \
						pgids[g] = gi[i];	\
						if (!ATOMIC_CAS(h->gids+k, &expected, g)) { \
							slots++;	\
							slot--;		\
							continue;	\
						}			\
					}				\
					fnd = 1;			\
				}					\
				gp[i] = g-1;				\
			}						\
			bat_iterator_end(&bi);				\
		} else { /* other ATOMvarsized, e.g. BLOB */		\
			int (*atomcmp)(const void *, const void *) = ATOMcompare(tt); \
			TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {	\
				bool fnd = 0;				\
				var_t voff = VarHeapVal(bi.base,i,bi.width); \
				void *bpi = voff == 0 ? (void*) ATOMnilptr((bi).type) : (void *) ((bi).vh->base+voff); \
				if (need_has_nil)			\
					(void)ATOMIC_OR(&h->has_nil, (voff == 0)); \
				gid g = 0;				\
				while (!fnd) {				\
					gid k = (gid)combine(gi[i], h->hsh(bpi), prime)&h->mask; \
					g = ATOMIC_GET_GID(h->gids+k);	\
					while (g && (pgids[g] != gi[i] || (vals[g] && atomcmp(vals[g], bpi) != 0))) { \
						k++;			\
						k &= h->mask;		\
						g = ATOMIC_GET_GID(h->gids+k); \
					}				\
					if (!g) {			\
						if (slots == 0) {	\
							slots = ht_preclaim(private); \
							slot = ATOMIC_ADD_GID(&h->last, slots); \
							if (((slot*100)/70) >= (gid)h->size) \
								hash_rehash(h, pl, err); \
							vals = h->vals; \
							pgids = h->pgids; \
							prime = hash_prime_nr[h->bits-5]; \
							continue;	\
						}			\
						slots--;		\
						g = ++slot;		\
						vals[g] = ma_copy(ma, bpi, h->len(bpi)); \
						pgids[g] = gi[i];	\
						if (!ATOMIC_CAS(h->gids+k, &expected, g)) { \
							slots++;	\
							slot--;		\
							continue;	\
						}			\
					}				\
					fnd = 1;			\
				}					\
				gp[i] = g-1;				\
			}						\
			bat_iterator_end(&bi);				\
		}							\
	} while (0)

static str
OAHASHbuild(Client ctx, MalBlkPtr m, MalStkPtr s, InstrPtr p)
{
	(void)ctx;
	(void)m;

	bat *gids      = getArgReference_bat(s, p, 0);
	bat *hashtable = getArgReference_bat(s, p, 1);
	bat *keys      = getArgReference_bat(s, p, 2);
	bat *parents   = NULL;
	if (p->argc > 4)
		parents= getArgReference_bat(s, p, 3);
	bit need_has_nil = *getArgReference_bit(s, p, p->argc-1);

	Pipeline *pl = pipeline_get_thread_private_pipeline();
	bool private = 0, local_storage = false;
	str err = NULL;
	BAT *u = NULL, *b = NULL, *G = NULL, *g = NULL;

	/* we only work with shared hashtable in the build phase */
	assert(*hashtable && !is_bat_nil(*hashtable));

	b = BATdescriptor(*keys);
	u = BATdescriptor(*hashtable);
	if (!b || !u) {
		err = createException(MAL, "oahash.build", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto error;
	}
	hash_table *h = (hash_table*)u->pl_io;
	assert(h && h->pl_io.type == PIPELINE_IO_HASH_TABLE);

	BUN cnt = BATcount(b);
	g = COLnew(b->hseqbase, TYPE_oid, cnt, TRANSIENT);
	if (g == NULL) {
		err = createException(MAL, "oahash.build", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto error;
	}

	if (cnt) {
		ATOMIC_BASE_TYPE expected = 0;
		int tt = b->ttype;
		gid *gp = Tloc(g, 0);

		int slots = 0;
		gid slot = 0;
		QryCtx *qry_ctx = MT_thread_get_qry_ctx();
		qry_ctx = qry_ctx ? qry_ctx : &(QryCtx) {.endtime = 0};

		if (h->empty == 1)
			ATOMIC_SET(&h->empty, 0);

		ht_activate(h);
		if (!parents) {
			switch(tt) {
			case TYPE_void:
				vgroup();
				break;
			case TYPE_bit:
				group(bit);
				break;
			case TYPE_bte:
				group(bte);
				break;
			case TYPE_sht:
				group(sht);
				break;
			case TYPE_int:
			case TYPE_inet4:
				group(int);
				break;
			case TYPE_date:
				group(date);
				break;
			case TYPE_lng:
				group(lng);
				break;
			case TYPE_oid:
				if (BATtdense(b))
					vgroup();
				else
					group(oid);
				break;
			case TYPE_daytime:
				group(daytime);
				break;
			case TYPE_timestamp:
				group(timestamp);
				break;
#ifdef HAVE_HGE
			case TYPE_hge:
			case TYPE_uuid:
				group(hge);
				break;
#endif
			case TYPE_flt:
				fgroup(flt);
				break;
			case TYPE_dbl:
				fgroup(dbl);
				break;
			default:
				if (ATOMvarsized(tt)) {
					aprep_heap(b, u, h);
					if (local_storage) {
						agroup_(pl);
					} else {
						agroup();
					}
				} else {
					err = createException(MAL, "oahash.build", SQLSTATE(HY000) TYPE_NOT_SUPPORTED);
				}
			}
		} else {
			G = BATdescriptor(*parents);
			if (!G) {
				err = createException(MAL, "oahash.build", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
				goto error;
			}

			gid *gi = Tloc(G, 0);
			gid *pgids = h->pgids;
			int prime = hash_prime_nr[h->bits-5];

			switch(tt) {
			case TYPE_void:
				vderive();
				break;
			case TYPE_bit:
				derive(bit);
				break;
			case TYPE_bte:
				derive(bte);
				break;
			case TYPE_sht:
				derive(sht);
				break;
			case TYPE_int:
			case TYPE_inet4:
				derive(int);
				break;
			case TYPE_date:
				derive(date);
				break;
			case TYPE_lng:
				derive(lng);
				break;
			case TYPE_oid:
				if (BATtdense(b))
					vderive();
				else
					derive(oid);
				break;
			case TYPE_daytime:
				derive(daytime);
				break;
			case TYPE_timestamp:
				derive(timestamp);
				break;
#ifdef HAVE_HGE
			case TYPE_hge:
			case TYPE_uuid:
				derive(hge);
				break;
#endif
			case TYPE_flt:
				fderive(flt);
				break;
			case TYPE_dbl:
				fderive(dbl);
				break;
			default:
				if (ATOMvarsized(tt)) {
					aprep_heap(b, u, h);
					if (local_storage) {
						aderive_(pl);
					} else {
						aderive();
					}
				} else {
					err = createException(MAL, "oahash.build", SQLSTATE(HY000) TYPE_NOT_SUPPORTED);
				}
			}
		}
		ht_deactivate(h);
		if (!err)
			TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.build", RUNTIME_QRY_TIMEOUT));
	}
	if (err || pl->p->status) {
		if (!err)
			err = createException(MAL, "oahash.build", "pipeline execution error");
		goto error;
	}
	BATsetcount(g, cnt);
	pipeline_lock2(g);
	BATclearprops(g);
	pipeline_unlock2(g);
	gid last = ATOMIC_GET_GID(&h->last);
	g->tmaxval = last;
	g->tkey = FALSE;
	*gids = g->batCacheid;
	//skip propcheck
	//BBPkeepref(u);
	BBPretain(u->batCacheid);
	BBPunfix(u->batCacheid);
	BBPkeepref(g);
	(void)private;

	BBPunfix(b->batCacheid);
	BBPreclaim(G);
	return MAL_SUCCEED;
  error:
	BBPreclaim(u);
	BBPreclaim(b);
	BBPreclaim(g);

	BBPreclaim(G);
	return err;
}

#define vfetch()						\
	do {							\
		slot = ATOMIC_ADD_GID(&h->last, cnt);		\
		oid *hgids = (oid*)h->gids;			\
		struct canditer ci;				\
		canditer_init(&ci, NULL, b);			\
		cnt = ci.ncand;					\
								\
		TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {	\
			oid bpi = canditer_next(&ci);		\
			assert(bpi != oid_nil);			\
			gid g = ++slot;				\
			hgids[bpi] = g;				\
			gp[i] = g-1;				\
		}						\
	} while (0)

#define fetch()							\
	do {							\
		slot = ATOMIC_ADD_GID(&h->last, cnt);		\
		oid *bp = Tloc(b, 0);				\
		oid *hgids = (oid*)h->gids;			\
								\
		TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {	\
			oid bpi = bp[i];			\
			assert(bpi != oid_nil);			\
			gid g = ++slot;				\
			hgids[bpi] = g;				\
			gp[i] = g-1;				\
		}						\
	} while (0)

static str
FHASHbuild(Client ctx, MalBlkPtr m, MalStkPtr s, InstrPtr p)
{
	(void)ctx;
	(void)m;

	bat *gids      = getArgReference_bat(s, p, 0);
	bat *hashtable = getArgReference_bat(s, p, 1);
	bat *keys      = getArgReference_bat(s, p, 2);
	bit need_has_nil = *getArgReference_bit(s, p, 3);
	assert(need_has_nil == FALSE);
	(void)need_has_nil;

	Pipeline *pl = pipeline_get_thread_private_pipeline();
	str err = NULL;
	BAT *u = NULL, *b = NULL, *g = NULL;

	/* we only work with shared hashtable in the build phase */
	assert(*hashtable && !is_bat_nil(*hashtable));

	b = BATdescriptor(*keys);
	u = BATdescriptor(*hashtable);
	if (!b || !u) {
		err = createException(MAL, "fhash.build", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto error;
	}
	hash_table *h = (hash_table*)u->pl_io;
	assert(h && h->pl_io.type == PIPELINE_IO_HASH_TABLE);

	BUN cnt = BATcount(b);
	g = COLnew(b->hseqbase, TYPE_oid, cnt, TRANSIENT);
	if (g == NULL) {
		err = createException(MAL, "fhash.build", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto error;
	}

	if (cnt) {
		int tt = b->ttype;
		gid *gp = Tloc(g, 0);

		if (h->empty == 1)
			ATOMIC_SET(&h->empty, 0);
		gid slot = 0;
		QryCtx *qry_ctx = MT_thread_get_qry_ctx();
		qry_ctx = qry_ctx ? qry_ctx : &(QryCtx) {.endtime = 0};

		assert(tt == TYPE_void || tt == TYPE_oid); /* for now only oids */

		if (tt == TYPE_void) {
			vfetch();
		} else if (tt == TYPE_oid) {
			if (BATtdense(b))
				vfetch();
			else
				fetch();
		}
		if (!err)
			TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "fhash.build", RUNTIME_QRY_TIMEOUT));
	}
	if (err || pl->p->status) {
		if (!err)
			err = createException(MAL, "fhash.build", "pipeline execution error");
		goto error;
	}
	BATsetcount(g, cnt);
	pipeline_lock2(g);
	BATclearprops(g);
	pipeline_unlock2(g);
	gid last = ATOMIC_GET_GID(&h->last);
	g->tmaxval = last;
	g->tkey = FALSE;
	*gids = g->batCacheid;
	//skip propcheck
	//BBPkeepref(u);
	BBPretain(u->batCacheid);
	BBPunfix(u->batCacheid);
	BBPkeepref(g);

	BBPunfix(b->batCacheid);
	return MAL_SUCCEED;
  error:
	BBPreclaim(u);
	BBPreclaim(b);
	BBPreclaim(g);
	return err;
}

static str
OAHASHadd_freq(Client cntxt, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	(void) cntxt;
	(void) mb;

	assert(pci->retc == 1 || pci->retc == 2);

	bat *occrrence_idx = pci->retc == 2? getArgReference_bat(stk, pci, 0) : NULL;
	bat *frequencies = getArgReference_bat(stk, pci, pci->retc - 1);
	bat *slot_id = getArgReference_bat(stk, pci, pci->retc);
	Pipeline *p = pipeline_get_thread_private_pipeline();
	BAT *frq = NULL, *slt = NULL, *res = NULL;
	bool locked = false;
	str err = NULL;

	assert(frequencies && !is_bat_nil(*frequencies));

	frq = BATdescriptor(*frequencies);
	slt = BATdescriptor(*slot_id);
	if (!frq || !slt) {
		err = createException(MAL, "oahash.frequency", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto error;
	}

	assert(frq->ttype == TYPE_lng);

	BUN cnt = BATcount(slt);

	if (occrrence_idx) {
		res = COLnew(slt->hseqbase, TYPE_oid, cnt, TRANSIENT);
		if (!res) {
			err = createException(MAL, "oahash.frequency", SQLSTATE(HY013) MAL_MALLOC_FAIL);
			goto error;
		}
	}

	if (cnt) {
		pipeline_lock1(frq);
		locked = true;

		if (BATcapacity(frq) < slt->tmaxval) {
			BUN sz = slt->tmaxval * 2;
			if (BATextend(frq, sz) != GDK_SUCCEED) {
				err = createException(MAL, "oahash.frequency", MAL_MALLOC_FAIL);
				goto error;
			}
		}

		BUN cnt2 = BATcount(frq);
		if (cnt2 < slt->tmaxval) {
			memset(Tloc(frq, cnt2), 0, frq->twidth*(slt->tmaxval-cnt2));
			pipeline_lock2(frq);
			BATsetcount(frq, slt->tmaxval);
			// TODO: would be nice to have a bat.new variant that initiates props
			BATclearprops(frq);
			frq->tnonil = true;
			pipeline_unlock2(frq);
		}

		gid *sltid = Tloc(slt, 0);
		lng *freqs = Tloc(frq, 0);

		QryCtx *qry_ctx = MT_thread_get_qry_ctx();
		qry_ctx = qry_ctx ? qry_ctx : &(QryCtx) {.endtime = 0};
		if (occrrence_idx) {
			gid *occIdx = Tloc(res, 0);
			TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {
				occIdx[i] = (oid)freqs[sltid[i]];
				freqs[sltid[i]]++;
			}
		} else {
			TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {
				freqs[sltid[i]]++;
			}
		}
		pipeline_unlock1(frq);
		locked = false;

		TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.frequency", RUNTIME_QRY_TIMEOUT));
	}
	if (err || p->p->status) {
		if (!err)
			err = createException(MAL, "oahash.frequency", "pipeline execution error");
		goto error;
	}

	BBPunfix(slt->batCacheid);
	//skip propcheck
	//BBPkeepref(frq);
	BBPretain(frq->batCacheid);
	BBPunfix(frq->batCacheid);
	if (occrrence_idx) {
		BATsetcount(res, cnt);
		BATclearprops(res);
		*occrrence_idx = res->batCacheid;
		BBPkeepref(res);
	}
	return MAL_SUCCEED;
  error:
	if (locked) pipeline_unlock1(frq);
	BBPreclaim(frq);
	BBPreclaim(slt);
	BBPreclaim(res);
	return err;
}

#define BATvprobe()							\
	do {								\
		if (BATtdense(k)) {					\
			struct canditer ci;				\
			canditer_init(&ci, NULL, k);			\
			keycnt = ci.ncand;				\
			oid *vals = ht->vals;				\
									\
			TIMEOUT_LOOP_IDX_DECL(i, keycnt, qry_ctx) {	\
				oid ky = canditer_next(&ci);		\
				assert(ky != oid_nil);			\
				gid k = (gid)oidHash(&ky)&ht->mask;	\
				hash_key_t slot = ht->gids[k];		\
				while (slot && vals[slot] != ky) {	\
					k++;				\
					k &= ht->mask;			\
					slot = ht->gids[k];		\
				}					\
				if ((slot?1:0) == match) {		\
					oid_mtd[mtdcnt] = off+i;	\
					slt[mtdcnt] = (oid)(slot - 1);	\
					mtdcnt++;			\
					if (match && single && freq[slot - 1] > 1) { \
						err = createException(SQL, "oahash.probe", "more than one match"); \
						goto error;		\
					}				\
				}					\
			}						\
		} else {						\
			keycnt = BATcount(k);				\
			oid *vals = ht->vals;				\
			oid ky = oid_nil;				\
									\
			TIMEOUT_LOOP_IDX_DECL(i, keycnt, qry_ctx) {	\
				gid k = (gid)oidHash(&ky)&ht->mask;	\
				hash_key_t slot = ht->gids[k];		\
				while (slot && vals[slot] != ky) {	\
					k++;				\
					k &= ht->mask;			\
					slot = ht->gids[k];		\
				}					\
				if ((slot?1:0) == match) {		\
					oid_mtd[mtdcnt] = off+i;	\
					slt[mtdcnt] = (oid)(slot - 1);	\
					mtdcnt++;			\
					if (match && single && freq[slot - 1] > 1) { \
						err = createException(SQL, "oahash.probe", "more than one match"); \
						goto error;		\
					}				\
				}					\
			}						\
		}							\
	} while (0)

#define _BATprobe(Type, ne)						\
	do {								\
		Type *ky = Tloc(k, 0);					\
		Type *vals = ht->vals;					\
									\
		if (!match) {						\
			gid k = (gid)Type##Hash(&Type##_nil)&ht->mask;	\
			hash_key_t slot = ht->gids[k];			\
			while (slot && !is_##Type##_nil(vals[slot])) {	\
				k++;					\
				k &= ht->mask;				\
				slot = ht->gids[k];			\
			}						\
			if (slot)					\
				break;					\
		}							\
		TIMEOUT_LOOP_IDX_DECL(i, keycnt, qry_ctx) {		\
			if (!(semantics) && is_##Type##_nil(ky[i])) {	\
				if (!match && empty) {			\
					oid_mtd[mtdcnt] = off+i;	\
					slt[mtdcnt] = oid_nil;		\
					mtdcnt++;			\
				}					\
				continue;				\
			}						\
			gid k = (gid)Type##Hash(ky + i)&ht->mask;	\
			hash_key_t slot = ht->gids[k];			\
			while (slot && (!(is_##Type##_nil(ky[i]) && is_##Type##_nil(vals[slot])) && (ne))) { \
				k++;					\
				k &= ht->mask;				\
				slot = ht->gids[k];			\
			}						\
			if ((slot?1:0) == match) {			\
				oid_mtd[mtdcnt] = off+i;		\
				slt[mtdcnt] = match?(oid)(slot - 1):oid_nil; \
				mtdcnt++;				\
				if (match && single && freq[slot - 1] > 1) { \
					err = createException(SQL, "oahash.probe", "more than one match"); \
					goto error;			\
				}					\
			}						\
		}							\
	} while (0)

#define BATprobe(Type)				\
	_BATprobe(Type, vals[slot] != ky[i])

#define BATcprobe(Type)							\
	_BATprobe(Type, memcmp(vals+slot, ky+i, sizeof(Type))!=0)

#define BATfprobe(Type)							\
	do {								\
		Type *ky = Tloc(k, 0);					\
		Type *vals = ht->vals;					\
									\
		TIMEOUT_LOOP_IDX_DECL(i, keycnt, qry_ctx) {		\
			if (!(semantics) && is_##Type##_nil(ky[i])) {	\
				if (!match && empty) {			\
					oid_mtd[mtdcnt] = off+i;	\
					slt[mtdcnt] = oid_nil;		\
					mtdcnt++;			\
				}					\
				continue;				\
			}						\
			gid k = (gid)Type##Hash(ky + i)&ht->mask;	\
			hash_key_t slot = ht->gids[k];			\
			while (slot && (!(is_##Type##_nil(ky[i]) && is_##Type##_nil(vals[slot])) && vals[slot] != ky[i])) { \
				k++;					\
				k &= ht->mask;				\
				slot = ht->gids[k];			\
			}						\
			if ((slot?1:0) == match) {			\
				oid_mtd[mtdcnt] = off+i;		\
				slt[mtdcnt] = match?(oid)(slot - 1):oid_nil; \
				mtdcnt++;				\
				if (match && single && freq[slot - 1] > 1) { \
					err = createException(SQL, "oahash.probe", "more than one match"); \
					goto error;			\
				}					\
			}						\
		}							\
	} while (0)

#define BATaprobe()							\
	do {								\
		BATiter bi = bat_iterator(k);				\
		char **vals = ht->vals;					\
		int (*atomcmp)(const void *, const void *) = ATOMstorage(tt) == TYPE_str? (int (*)(const void *, const void *)) str_cmp : ATOMcompare(tt); \
		const void *nil = ATOMnilptr(tt);			\
									\
		TIMEOUT_LOOP_IDX_DECL(i, keycnt, qry_ctx) {		\
			var_t voff = VarHeapVal(bi.base,i,bi.width);	\
			char *val = voff == 0 ? (char*) ATOMnilptr((bi).type) : (char *) ((bi).vh->base+voff); \
			if (!(semantics) && atomcmp(val, nil) == 0) {	\
				if (!match && empty) {			\
					oid_mtd[mtdcnt] = off+i;	\
					slt[mtdcnt] = oid_nil;		\
					mtdcnt++;			\
				}					\
				continue;				\
			}						\
			gid k = (gid)str_hsh(val)&ht->mask;		\
			hash_key_t slot = ht->gids[k];			\
			while (slot && atomcmp(vals[slot], val) != 0) { \
				k++;					\
				k &= ht->mask;				\
				slot = ht->gids[k];			\
			}						\
			if ((slot?1:0) == match) {			\
				oid_mtd[mtdcnt] = off+i;		\
				slt[mtdcnt] = match?(oid)(slot - 1):oid_nil; \
				mtdcnt++;				\
				if (match && single && freq[slot - 1] > 1) { \
					err = createException(SQL, "oahash.probe", "more than one match"); \
					bat_iterator_end(&bi);		\
					goto error;			\
				}					\
			}						\
		}							\
		bat_iterator_end(&bi);					\
	} while (0)

static str
_OAHASHprobe1(Client ctx, bat *PRB_oid, bat *HSH_slotid, const bat *PRB_key, const bat *HSH_ht, const bat *frequency, bit single, bit semantics, bit match)
{
	(void)ctx;
	BAT *o = NULL, *s = NULL, *k = NULL, *t = NULL, *f = NULL;
	BUN keycnt, mtdcnt = 0;
	lng *freq = NULL;
	str err = NULL;

	assert(((single) && frequency) || !(single));

	k = BATdescriptor(*PRB_key);
	t = BATdescriptor(*HSH_ht);
	if (!k || !t) {
		err = createException(SQL, "oahash.probe", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto error;
	}
	if (single) {
		/* frequency is required to check if a match is single */
		f = BATdescriptor(*frequency);
		if (!f) {
			err = createException(SQL, "oahash.probe", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
			goto error;
		}
		freq = Tloc(f, 0);
	}

	keycnt = BATcount(k);
	o = COLnew(0, TYPE_oid, keycnt, TRANSIENT);
	s = COLnew(0, TYPE_oid, keycnt, TRANSIENT);
	if (!o || !s) {
		err = createException(SQL, "oahash.probe", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto error;
	}

	if (keycnt) {
		if (t->pl_io->error) {
			err = t->pl_io->error;
			goto error;
		}

		hash_table *ht = (hash_table*)t->pl_io;
		bool empty = (ht->last == 0);
		int tt = k->ttype;
		QryCtx *qry_ctx = MT_thread_get_qry_ctx();
		qry_ctx = qry_ctx ? qry_ctx : &(QryCtx) {.endtime = 0};

		oid *oid_mtd = Tloc(o, 0);
		oid *slt = Tloc(s, 0);

		BUN off = k->hseqbase;
		switch(tt) {
		case TYPE_void:
			BATvprobe();
			break;
		case TYPE_bit:
			BATprobe(bit);
			break;
		case TYPE_bte:
			BATprobe(bte);
			break;
		case TYPE_sht:
			BATprobe(sht);
			break;
		case TYPE_int:
			BATprobe(int);
			break;
		case TYPE_date:
			BATprobe(date);
			break;
		case TYPE_inet4:
			BATcprobe(inet4);
			break;
		case TYPE_lng:
			BATprobe(lng);
			break;
		case TYPE_oid:
			BATprobe(oid);
			break;
		case TYPE_daytime:
			BATprobe(daytime);
			break;
		case TYPE_timestamp:
			BATprobe(timestamp);
			break;
#ifdef HAVE_HGE
		case TYPE_hge:
		case TYPE_uuid:
			BATprobe(hge);
			break;
#endif
		case TYPE_flt:
			BATfprobe(flt);
			break;
		case TYPE_dbl:
			BATfprobe(dbl);
			break;
		default:
			if (ATOMvarsized(tt)) {
				BATaprobe();
			} else {
				err = createException(MAL, "oahash.probe", SQLSTATE(HY000) TYPE_NOT_SUPPORTED);
				goto error;
			}
		}
		TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.probe", RUNTIME_QRY_TIMEOUT));
		if (err)
			goto error;
	}

	BBPreclaim(k);
	BBPunfix(t->batCacheid);
	BBPreclaim(f);
	BATsetcount(o, mtdcnt);
	BATsetcount(s, mtdcnt);
	BATclearprops(o);
	BATclearprops(s);
	o->tnonil = true;
	s->tnonil = match?true:false;
	o->tsorted = true;
	BATkey(o, true);
	*PRB_oid = o->batCacheid;
	*HSH_slotid = s->batCacheid;
	BBPkeepref(o);
	BBPkeepref(s);
	return MAL_SUCCEED;
  error:
	BBPreclaim(o);
	BBPreclaim(s);
	BBPreclaim(k);
	BBPreclaim(t);
	BBPreclaim(f);
	return err;
}

#define BATvlookup()						\
	do {							\
		struct canditer ci;				\
		canditer_init(&ci, NULL, k);			\
		keycnt = ci.ncand;				\
		oid *gids = (oid*)ht->gids;			\
								\
		TIMEOUT_LOOP_IDX_DECL(i, keycnt, qry_ctx) {	\
			oid ky = canditer_next(&ci);		\
			assert(ky != oid_nil);			\
			gid k = ky < ht->size ? gids[ky] : 0;	\
			if (k) {				\
				oid_mtd[mtdcnt] = off+i;	\
				slt[mtdcnt] = (oid)(k - 1);	\
				mtdcnt++;			\
			}					\
		}						\
	} while (0)

#define BATlookup()						\
	do {							\
		oid *gids = (oid*)ht->gids;			\
		oid *kp = Tloc(k, 0);				\
								\
		TIMEOUT_LOOP_IDX_DECL(i, keycnt, qry_ctx) {	\
			oid kpi = kp[i];			\
			/*assert(kpi != oid_nil);*/		\
			gid k = kpi < ht->size ? gids[kpi] : 0; \
			if (k) {				\
				oid_mtd[mtdcnt] = off+i;	\
				slt[mtdcnt] = (oid)(k - 1);	\
				mtdcnt++;			\
			}					\
		}						\
	} while (0)

static str
FHASHprobe(Client ctx, bat *PRB_oid, bat *HSH_slotid, const bat *PRB_key, const bat *HSH_ht, const bit *single, const bit *semantics)
{
	(void)ctx;
	BAT *o = NULL, *s = NULL, *k = NULL, *t = NULL;
	BUN keycnt, mtdcnt = 0;
	str err = NULL;

	k = BATdescriptor(*PRB_key);
	t = BATdescriptor(*HSH_ht);
	if (!k || !t) {
		err = createException(SQL, "oahash.probe", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto error;
	}
	assert(!*single && !*semantics);
	(void)single;
	(void)semantics;

	keycnt = BATcount(k);
	o = COLnew(0, TYPE_oid, keycnt, TRANSIENT);
	s = COLnew(0, TYPE_oid, keycnt, TRANSIENT);
	if (!o || !s) {
		err = createException(SQL, "oahash.probe", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto error;
	}

	if (keycnt) {
		if (t->pl_io->error) {
			err = t->pl_io->error;
			goto error;
		}

		hash_table *ht = (hash_table*)t->pl_io;
		int tt = k->ttype;
		QryCtx *qry_ctx = MT_thread_get_qry_ctx();
		qry_ctx = qry_ctx ? qry_ctx : &(QryCtx) {.endtime = 0};

		oid *oid_mtd = Tloc(o, 0);
		oid *slt = Tloc(s, 0);

		BUN off = k->hseqbase;
		if(tt == TYPE_void) {
			BATvlookup();
		} else if(tt == TYPE_oid) {
			BATlookup();
		} else {
			err = createException(MAL, "oahash.probe", SQLSTATE(HY000) TYPE_NOT_SUPPORTED);
			goto error;
		}
		TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.probe", RUNTIME_QRY_TIMEOUT));
		if (err)
			goto error;
	}

	BBPreclaim(k);
	BBPunfix(t->batCacheid);
	BATsetcount(o, mtdcnt);
	BATsetcount(s, mtdcnt);
	BATclearprops(o);
	BATclearprops(s);
	o->tnonil = true;
	s->tnonil = true;
	o->tsorted = true;
	BATkey(o, true);
	*PRB_oid = o->batCacheid;
	*HSH_slotid = s->batCacheid;
	BBPkeepref(o);
	BBPkeepref(s);
	return MAL_SUCCEED;
  error:
	BBPreclaim(o);
	BBPreclaim(s);
	BBPreclaim(k);
	BBPreclaim(t);
	return err;
}


static str
OAHASHprobe_single(Client ctx, bat *PRB_oid, bat *HSH_slotid, const bat *PRB_key, const bat *HSH_ht, const bat *frequency, const bit *single, const bit *semantics)
{
	return _OAHASHprobe1(ctx, PRB_oid, HSH_slotid, PRB_key, HSH_ht, frequency, *single, *semantics, true);
}

static str
OAHASHprobe(Client ctx, bat *PRB_oid, bat *HSH_slotid, const bat *PRB_key, const bat *HSH_ht, const bit *single, const bit *semantics)
{
	return _OAHASHprobe1(ctx, PRB_oid, HSH_slotid, PRB_key, HSH_ht, NULL, *single, *semantics, true);
}

static str
OAHASHnprobe_single(Client ctx, bat *PRB_oid, bat *HSH_slotid, const bat *PRB_key, const bat *HSH_ht, const bat *frequency, const bit *single, const bit *semantics)
{
	return _OAHASHprobe1(ctx, PRB_oid, HSH_slotid, PRB_key, HSH_ht, frequency, *single, *semantics, false);
}

static str
OAHASHnprobe(Client ctx, bat *PRB_oid, bat *HSH_slotid, const bat *PRB_key, const bat *HSH_ht, const bit *single, const bit *semantics)
{
	return _OAHASHprobe1(ctx, PRB_oid, HSH_slotid, PRB_key, HSH_ht, NULL, *single, *semantics, false);
}

#define BATvoprobe()							\
	do {								\
		struct canditer ci;					\
		canditer_init(&ci, NULL, k);				\
		keycnt = ci.ncand;					\
		oid *vals = ht->vals;					\
									\
		TIMEOUT_LOOP_IDX_DECL(i, keycnt, qry_ctx) {		\
			oid ky = canditer_next(&ci);			\
			assert(ky != oid_nil);				\
			gid k = (gid)oidHash(&ky)&ht->mask;		\
			hash_key_t slot = ht->gids[k];			\
			while (slot && vals[slot] != ky) {		\
				k++;					\
				k &= ht->mask;				\
				slot = ht->gids[k];			\
			}						\
			oid_mtd[mtdcnt] = off+i;			\
			if (slot) {					\
				slt[mtdcnt] = (oid)(slot - 1);		\
				mark[mtdcnt] = true;			\
				if (single && freq[slot - 1] > 1) {	\
					err = createException(SQL, "oahash.probe", "more than one match"); \
					goto error;			\
				}					\
									\
				if (match_nulls && ht->has_nil) {	\
					assert(ht->gid_NULL != oid_nil); \
					mtdcnt++;			\
					oid_mtd[mtdcnt] = off+i;	\
					slt[mtdcnt] = (oid)ht->gid_NULL; \
					mark[mtdcnt] = bit_nil;		\
				}					\
			} else {					\
				slt[mtdcnt] = (match_nulls)?(oid)ht->gid_NULL:oid_nil; \
				mark[mtdcnt] = (any && ht->has_nil)?bit_nil:false; \
			}						\
			mtdcnt++;					\
		}							\
	} while (0)

#define _BAToprobe(Type, ne)						\
	do {								\
		Type *ky = Tloc(k, 0);					\
		Type *vals = ht->vals;					\
									\
		TIMEOUT_LOOP_IDX_DECL(i, keycnt, qry_ctx) {		\
			if (!(semantics) && is_##Type##_nil(ky[i])) {	\
				oid_mtd[mtdcnt] = off+i;		\
				slt[mtdcnt] = oid_nil;			\
				mark[mtdcnt] = any?empty:false;		\
				mtdcnt++;				\
				continue;				\
			}						\
			gid k = (gid)Type##Hash(ky + i)&ht->mask;	\
			hash_key_t slot = ht->gids[k];			\
			while (slot && (!(is_##Type##_nil(ky[i]) && is_##Type##_nil(vals[slot])) && (ne))) { \
				k++;					\
				k &= ht->mask;				\
				slot = ht->gids[k];			\
			}						\
			oid_mtd[mtdcnt] = off+i;			\
			if (slot) {					\
				slt[mtdcnt] = (oid)(slot - 1);		\
				mark[mtdcnt] = true;			\
				if (single && freq[slot - 1] > 1) {	\
					err = createException(SQL, "oahash.probe", "more than one match"); \
					goto error;			\
				}					\
									\
				if (match_nulls && ht->has_nil) {	\
					assert(ht->gid_NULL != oid_nil); \
					mtdcnt++;			\
					oid_mtd[mtdcnt] = off+i;	\
					slt[mtdcnt] = (oid)ht->gid_NULL; \
					mark[mtdcnt] = bit_nil;		\
				}					\
			} else {					\
				slt[mtdcnt] = (match_nulls)?(oid)ht->gid_NULL:oid_nil; \
				mark[mtdcnt] = (any && ht->has_nil)?bit_nil:false; \
			}						\
			mtdcnt++;					\
		}							\
	} while (0)

#define BAToprobe(Type)				\
	_BAToprobe(Type, vals[slot] != ky[i])

#define BATcoprobe(Type)						\
	_BAToprobe(Type, memcmp(vals+slot, ky+i, sizeof(Type))!=0)

#define BATfoprobe(Type)						\
	do {								\
		Type *ky = Tloc(k, 0);					\
		Type *vals = ht->vals;					\
									\
		TIMEOUT_LOOP_IDX_DECL(i, keycnt, qry_ctx) {		\
			if (!(semantics) && is_##Type##_nil(ky[i])) {	\
				oid_mtd[mtdcnt] = off+i;		\
				slt[mtdcnt] = oid_nil;			\
				mark[mtdcnt] = any?empty:false;		\
				mtdcnt++;				\
				continue;				\
			}						\
			gid k = (gid)Type##Hash(ky + i)&ht->mask;	\
			hash_key_t slot = ht->gids[k];			\
			while (slot && (!(is_##Type##_nil(ky[i]) && is_##Type##_nil(vals[slot])) && vals[slot] != ky[i])) { \
				k++;					\
				k &= ht->mask;				\
				slot = ht->gids[k];			\
			}						\
			oid_mtd[mtdcnt] = off+i;			\
			if (slot) {					\
				slt[mtdcnt] = (oid)(slot - 1);		\
				mark[mtdcnt] = true;			\
				if (single && freq[slot - 1] > 1) {	\
					err = createException(SQL, "oahash.probe", "more than one match"); \
					goto error;			\
				}					\
									\
				if (match_nulls && ht->has_nil) {	\
					assert(ht->gid_NULL != oid_nil); \
					mtdcnt++;			\
					oid_mtd[mtdcnt] = off+i;	\
					slt[mtdcnt] = (oid)ht->gid_NULL; \
					mark[mtdcnt] = bit_nil;		\
				}					\
			} else {					\
				slt[mtdcnt] = (match_nulls)?(oid)ht->gid_NULL:oid_nil; \
				mark[mtdcnt] = (any && ht->has_nil)?bit_nil:false; \
			}						\
			mtdcnt++;					\
		}							\
	} while (0)

#define BATaoprobe()							\
	do {								\
		BATiter bi = bat_iterator(k);				\
		char **vals = ht->vals;					\
		int (*atomcmp)(const void *, const void *) = ATOMstorage(tt) == TYPE_str? (int (*)(const void *, const void *)) str_cmp : ATOMcompare(tt); \
		const void *nil = ATOMnilptr(tt);			\
									\
		TIMEOUT_LOOP_IDX_DECL(i, keycnt, qry_ctx) {		\
			var_t voff = VarHeapVal(bi.base,i,bi.width);	\
			char *val = voff == 0 ? (char*) ATOMnilptr((bi).type) : (char *) ((bi).vh->base+voff); \
			if (!(semantics) && atomcmp(val, nil) == 0) {	\
				oid_mtd[mtdcnt] = off+i;		\
				slt[mtdcnt] = oid_nil;			\
				mark[mtdcnt] = any?empty:false;		\
				mtdcnt++;				\
				continue;				\
			}						\
			gid k = (gid)str_hsh(val)&ht->mask;		\
			hash_key_t slot = ht->gids[k];			\
			while (slot && atomcmp(vals[slot], val) != 0) { \
				k++;					\
				k &= ht->mask;				\
				slot = ht->gids[k];			\
			}						\
			oid_mtd[mtdcnt] = off+i;			\
			if (slot) {					\
				slt[mtdcnt] = (oid)(slot - 1);		\
				mark[mtdcnt] = true;			\
				if (single && freq[slot - 1] > 1) {	\
					err = createException(SQL, "oahash.oprobe", "more than one match"); \
					bat_iterator_end(&bi);		\
					goto error;			\
				}					\
									\
				if (match_nulls && ht->has_nil) {	\
					assert(ht->gid_NULL != oid_nil); \
					mtdcnt++;			\
					oid_mtd[mtdcnt] = off+i;	\
					slt[mtdcnt] = (oid)ht->gid_NULL; \
					mark[mtdcnt] = bit_nil;		\
				}					\
			} else {					\
				slt[mtdcnt] = (match_nulls)?(oid)ht->gid_NULL:oid_nil; \
				mark[mtdcnt] = (any && ht->has_nil)?bit_nil:false; \
			}						\
			mtdcnt++;					\
		}							\
		bat_iterator_end(&bi);					\
	} while (0)

static str
_OAHASHomprobe(Client ctx, bat *PRB_oid, bat *HSH_slotid, bat *PRB_mark, const bat *PRB_key, const bat *HSH_ht, const bat *frequency, bit single, bit semantics, bit any, bit match_nulls)
{
	(void)ctx;
	BAT *o = NULL, *s = NULL, *m = NULL, *k = NULL, *t = NULL, *f = NULL;
	BUN keycnt, rescnt, mtdcnt = 0;
	lng *freq = NULL;
	str err = NULL;

	assert(((single) && frequency) || !(single));
	if (match_nulls) assert(any && !semantics);

	k = BATdescriptor(*PRB_key);
	t = BATdescriptor(*HSH_ht);
	if (!k || !t) {
		err = createException(SQL, "oahash.probe", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto error;
	}
	if (single) {
		/* frequency is required to check if a match is single */
		f = BATdescriptor(*frequency);
		if (!f) {
			err = createException(SQL, "oahash.probe", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
			goto error;
		}
		freq = Tloc(f, 0);
	}

	hash_table *ht = (hash_table*)t->pl_io;
	rescnt = keycnt = BATcount(k);
	if (match_nulls && ht->has_nil)
		rescnt *= 2;

	o = COLnew(0, TYPE_oid, rescnt, TRANSIENT);
	s = COLnew(0, TYPE_oid, rescnt, TRANSIENT);
	m = COLnew(k->hseqbase, TYPE_bit, rescnt, TRANSIENT);
	if (!o || !s || !m) {
		err = createException(SQL, "oahash.probe", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto error;
	}

	if (keycnt) {
		if (t->pl_io->error) {
			err = t->pl_io->error;
			goto error;
		}

		int tt = k->ttype;
		QryCtx *qry_ctx = MT_thread_get_qry_ctx();
		qry_ctx = qry_ctx ? qry_ctx : &(QryCtx) {.endtime = 0};

		oid *oid_mtd = Tloc(o, 0);
		oid *slt = Tloc(s, 0);
		bit *mark = Tloc(m, 0);
		/* probing an empty hash table always yields FALSE; otherwise, bit_nil for unknown */
		bit empty = (ht->empty == 1)?false:bit_nil;

		BUN off = k->hseqbase;
		switch(tt) {
		case TYPE_void:
			BATvoprobe();
			break;
		case TYPE_bit:
			BAToprobe(bit);
			break;
		case TYPE_bte:
			BAToprobe(bte);
			break;
		case TYPE_sht:
			BAToprobe(sht);
			break;
		case TYPE_int:
			BAToprobe(int);
			break;
		case TYPE_date:
			BAToprobe(date);
			break;
		case TYPE_inet4:
			BATcoprobe(inet4);
			break;
		case TYPE_lng:
			BAToprobe(lng);
			break;
		case TYPE_oid:
			BAToprobe(oid);
			break;
		case TYPE_daytime:
			BAToprobe(daytime);
			break;
		case TYPE_timestamp:
			BAToprobe(timestamp);
			break;
#ifdef HAVE_HGE
		case TYPE_hge:
		case TYPE_uuid:
			BAToprobe(hge);
			break;
#endif
		case TYPE_flt:
			BATfoprobe(flt);
			break;
		case TYPE_dbl:
			BATfoprobe(dbl);
			break;
		default:
			if (ATOMvarsized(tt)) {
				BATaoprobe();
			} else {
				err = createException(MAL, "oahash.probe", SQLSTATE(HY000) TYPE_NOT_SUPPORTED);
				goto error;
			}
		}
		TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.probe", RUNTIME_QRY_TIMEOUT));
		if (err)
			goto error;
	}

	BBPunfix(k->batCacheid);
	BBPunfix(t->batCacheid);
	BBPreclaim(f);
	BATsetcount(o, mtdcnt);
	BATsetcount(s, mtdcnt);
	BATsetcount(m, mtdcnt);
	BATclearprops(o);
	BATclearprops(s);
	BATclearprops(m);
	o->tnonil = true;
	s->tnonil = false;
	o->tsorted = true;
	if (keycnt == mtdcnt)
		BATkey(o, true);
	*PRB_oid = o->batCacheid;
	*HSH_slotid = s->batCacheid;
	*PRB_mark = m->batCacheid;
	BBPkeepref(o);
	BBPkeepref(s);
	BBPkeepref(m);
	return MAL_SUCCEED;
  error:
	BBPreclaim(o);
	BBPreclaim(s);
	BBPreclaim(m);
	BBPreclaim(k);
	BBPreclaim(t);
	BBPreclaim(f);
	return err;
}

static str
OAHASHoprobe_single(Client ctx, bat *PRB_oid, bat *HSH_slotid, bat *PRB_mark, const bat *PRB_key, const bat *HSH_ht, const bat *frequency, const bit *single, const bit *semantics)
{
	return _OAHASHomprobe(ctx, PRB_oid, HSH_slotid, PRB_mark, PRB_key, HSH_ht, frequency, *single, *semantics, false /*any*/, false /*match_nulls*/);
}

static str
OAHASHoprobe(Client ctx, bat *PRB_oid, bat *HSH_slotid, bat *PRB_mark, const bat *PRB_key, const bat *HSH_ht, const bit *single, const bit *semantics)
{
	return _OAHASHomprobe(ctx, PRB_oid, HSH_slotid, PRB_mark, PRB_key, HSH_ht, NULL, *single, *semantics, false /*any*/, false /*match_nulls*/);
}

static str
OAHASHmprobe_single(Client ctx, bat *PRB_oid, bat *HSH_slotid, bat *PRB_mark, const bat *PRB_key, const bat *HSH_ht, const bat *frequency, const bit *single, const bit *semantics, const bit *match_nulls)
{
	return _OAHASHomprobe(ctx, PRB_oid, HSH_slotid, PRB_mark, PRB_key, HSH_ht, frequency, *single, *semantics, true /*any*/, *match_nulls);
}

static str
OAHASHmprobe(Client ctx, bat *PRB_oid, bat *HSH_slotid, bat *PRB_mark, const bat *PRB_key, const bat *HSH_ht, const bit *single, const bit *semantics, const bit *match_nulls)
{
	return _OAHASHomprobe(ctx, PRB_oid, HSH_slotid, PRB_mark, PRB_key, HSH_ht, NULL, *single, *semantics, true /*any*/, *match_nulls);
}

#define BATvprobe_cmbd()						\
	do {								\
		if (BATtdense(k)) {					\
			struct canditer ci;				\
			canditer_init(&ci, NULL, k);			\
			oid *vals = ht->vals;				\
									\
			TIMEOUT_LOOP_IDX_DECL(i, mtdcnt, qry_ctx) {	\
				oid ky = canditer_idx(&ci, sltd[i]-off); \
				gid hsh = (gid)combine(gi[i], oidHash(&ky), prime)&ht->mask; \
				gid slot = ATOMIC_GET_GID(ht->gids+hsh); \
				while (slot && (pgids[slot] != gi[i] || vals[slot] != ky)) { \
					hsh++;				\
					hsh &= ht->mask;		\
					slot = ATOMIC_GET_GID(ht->gids+hsh); \
				}					\
				if (slot) {				\
					oid_mtd[mtdcnt2] = sltd[i];	\
					slt[mtdcnt2] = slot - 1;	\
					mtdcnt2++;			\
					if (*single && freq[slot - 1] > 1) { \
						err = createException(SQL, "oahash.combined_probe", "more than one match"); \
						goto error;		\
					}				\
				}					\
			}						\
		} else {						\
			oid *vals = ht->vals;				\
			oid ky = oid_nil;				\
									\
			TIMEOUT_LOOP_IDX_DECL(i, mtdcnt, qry_ctx) {	\
				gid hsh = (gid)combine(gi[i], oidHash(&ky), prime)&ht->mask; \
				gid slot = ATOMIC_GET_GID(ht->gids+hsh); \
				while (slot && (pgids[slot] != gi[i] || vals[slot] != ky)) { \
					hsh++;				\
					hsh &= ht->mask;		\
					slot = ATOMIC_GET_GID(ht->gids+hsh); \
				}					\
				if (slot) {				\
					oid_mtd[mtdcnt2] = sltd[i];	\
					slt[mtdcnt2] = slot - 1;	\
					mtdcnt2++;			\
					if (*single && freq[slot - 1] > 1) { \
						err = createException(SQL, "oahash.combined_probe", "more than one match"); \
						goto error;		\
					}				\
				}					\
			}						\
		}							\
	} while (0)

#define _BATprobe_cmbd(Type, ne)					\
	do {								\
		Type *ky = Tloc(k, 0);					\
		Type *vals = ht->vals;					\
									\
		TIMEOUT_LOOP_IDX_DECL(i, mtdcnt, qry_ctx) {		\
			Type val = ky[sltd[i]-off];			\
			if (!(*semantics) && is_##Type##_nil(val))	\
				continue;				\
									\
			gid hsh = (gid)combine(gi[i], Type##Hash(&val), prime)&ht->mask; \
			gid slot = ATOMIC_GET_GID(ht->gids+hsh);	\
			while (slot && (pgids[slot] != gi[i] || (is_##Type##_nil(vals[slot]) != is_##Type##_nil(val)) || (ne))) { \
				hsh++;					\
				hsh &= ht->mask;			\
				slot = ATOMIC_GET_GID(ht->gids+hsh);	\
			}						\
			if (slot) {					\
				oid_mtd[mtdcnt2] = sltd[i];		\
				slt[mtdcnt2] = slot - 1;		\
				mtdcnt2++;				\
				if (*single && freq[slot - 1] > 1) {	\
					err = createException(SQL, "oahash.combined_probe", "more than one match"); \
					goto error;			\
				}					\
			}						\
		}							\
	} while (0)

#define BATprobe_cmbd(Type)			\
	_BATprobe_cmbd(Type, vals[slot] != val)

#define BATcprobe_cmbd(Type)						\
	_BATprobe_cmbd(Type, memcmp(vals+slot, &val, sizeof(Type))!=0)

#define BATfprobe_cmbd(Type)						\
	do {								\
		Type *ky = Tloc(k, 0);					\
		Type *vals = ht->vals;					\
									\
		TIMEOUT_LOOP_IDX_DECL(i, mtdcnt, qry_ctx) {		\
			Type val = ky[sltd[i]-off];			\
			if (!(*semantics) && is_##Type##_nil(val))	\
				continue;				\
									\
			gid hsh = (gid)combine(gi[i], Type##Hash(ky+sltd[i]-off), prime)&ht->mask; \
			gid slot = ATOMIC_GET_GID(ht->gids+hsh);	\
			while (slot && (pgids[slot] != gi[i] ||		\
					((*semantics) && is_##Type##_nil(val) && !is_##Type##_nil(vals[slot])) || \
					(!is_##Type##_nil(val) && vals[slot] != val))) { \
				hsh++;					\
				hsh &= ht->mask;			\
				slot = ATOMIC_GET_GID(ht->gids+hsh);	\
			}						\
			if (slot) {					\
				oid_mtd[mtdcnt2] = sltd[i];		\
				slt[mtdcnt2] = slot - 1;		\
				mtdcnt2++;				\
				if (*single && freq[slot - 1] > 1) {	\
					err = createException(SQL, "oahash.combined_probe", "more than one match"); \
					goto error;			\
				}					\
			}						\
		}							\
	} while (0)

#define BATaprobe_cmbd()						\
	do {								\
		BATiter bi = bat_iterator(k);				\
		char **vals = ht->vals;					\
		int (*atomcmp)(const void *, const void *) = ATOMstorage(tt) == TYPE_str? (int (*)(const void *, const void *)) str_cmp : ATOMcompare(tt); \
		const void *nil = ATOMnilptr(tt);			\
									\
		TIMEOUT_LOOP_IDX_DECL(i, mtdcnt, qry_ctx) {		\
			var_t voff = VarHeapVal(bi.base,sltd[i]-off,bi.width); \
			char *val = voff == 0 ? (char*) ATOMnilptr((bi).type) : (char *) ((bi).vh->base+voff); \
			if (!(*semantics) && atomcmp(val, nil) == 0)	\
				continue;				\
									\
			gid hsh = (gid)combine(gi[i], str_hsh(val), prime)&ht->mask; \
			gid slot = ATOMIC_GET_GID(ht->gids+hsh);	\
			while (slot && (pgids[slot] != gi[i] || atomcmp(vals[slot], val) != 0)) { \
				hsh++;					\
				hsh &= ht->mask;			\
				slot = ATOMIC_GET_GID(ht->gids+hsh);	\
			}						\
			if (slot) {					\
				oid_mtd[mtdcnt2] = sltd[i];		\
				slt[mtdcnt2] = slot - 1;		\
				mtdcnt2++;				\
				if (*single && freq[slot - 1] > 1) {	\
					err = createException(SQL, "oahash.combined_probe", "more than one match"); \
					bat_iterator_end(&bi);		\
					goto error;			\
				}					\
			}						\
		}							\
		bat_iterator_end(&bi);					\
	} while (0)

static str
OAHASHprobe_cmbd_single(Client ctx, bat *PRB_oid, bat *HSH_slotid, const bat *PRB_key, const bat *PRB_selected, const bat *HSH_gid, const bat *HSH_ht, const bat *frequency, const bit *single, const bit *semantics)
{
	(void)ctx;
	BAT *res_o = NULL, *res_s = NULL, *k = NULL, *s = NULL, *t = NULL, *p = NULL, *f = NULL;
	BUN mtdcnt, mtdcnt2 = 0;
	lng *freq = NULL;
	str err = NULL;

	assert(((*single) && frequency) || !(*single));

	k = BATdescriptor(*PRB_key);
	s = BATdescriptor(*PRB_selected);
	p = BATdescriptor(*HSH_gid);
	t = BATdescriptor(*HSH_ht);
	if (!k || !s || !t || !p) {
		err = createException(SQL, "oahash.combined_probe", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto error;
	}
	if (*single) {
		/* frequency is required to check if a match is single */
		f = BATdescriptor(*frequency);
		if (!f) {
			err = createException(SQL, "oahash.probe", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
			goto error;
		}
		freq = Tloc(f, 0);
	}

	mtdcnt = BATcount(s);
	res_o = COLnew(0, TYPE_oid, mtdcnt, TRANSIENT);
	res_s = COLnew(0, TYPE_oid, mtdcnt, TRANSIENT);
	if (!res_o || !res_s) {
		err = createException(SQL, "oahash.combined_probe", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto error;
	}

	if (mtdcnt) {
		if (t->pl_io->error) {
			err = t->pl_io->error;
			goto error;
		}

		hash_table *ht = (hash_table*)t->pl_io;
		unsigned int prime = hash_prime_nr[ht->bits-5];
		int tt = k->ttype;
		QryCtx *qry_ctx = MT_thread_get_qry_ctx();
		qry_ctx = qry_ctx ? qry_ctx : &(QryCtx) {.endtime = 0};

		oid *sltd = Tloc(s, 0);
		oid *oid_mtd = Tloc(res_o, 0);
		oid *slt = Tloc(res_s, 0);
		gid *gi = Tloc(p, 0);
		gid *pgids = ht->pgids;

		BUN off = k->hseqbase;
		switch(tt) {
		case TYPE_void:
			BATvprobe_cmbd();
			break;
		case TYPE_bit:
			BATprobe_cmbd(bit);
			break;
		case TYPE_bte:
			BATprobe_cmbd(bte);
			break;
		case TYPE_sht:
			BATprobe_cmbd(sht);
			break;
		case TYPE_int:
			BATprobe_cmbd(int);
			break;
		case TYPE_date:
			BATprobe_cmbd(date);
			break;
		case TYPE_inet4:
			BATcprobe_cmbd(inet4);
			break;
		case TYPE_lng:
			BATprobe_cmbd(lng);
			break;
		case TYPE_oid:
			if (BATtdense(k))
				BATvprobe_cmbd();
			else
				BATprobe_cmbd(oid);
			break;
		case TYPE_daytime:
			BATprobe_cmbd(daytime);
			break;
		case TYPE_timestamp:
			BATprobe_cmbd(timestamp);
			break;
#ifdef HAVE_HGE
		case TYPE_hge:
		case TYPE_uuid:
			BATprobe_cmbd(hge);
			break;
#endif
		case TYPE_flt:
			BATfprobe_cmbd(flt);
			break;
		case TYPE_dbl:
			BATfprobe_cmbd(dbl);
			break;
		default:
			if (ATOMvarsized(tt)) {
				BATaprobe_cmbd();
			} else {
				err = createException(MAL, "oahash.combined_probe", SQLSTATE(HY000) TYPE_NOT_SUPPORTED);
				goto error;
			}
		}
		TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.combined_probe", RUNTIME_QRY_TIMEOUT));
		if (err)
			goto error;
	}

	BBPunfix(k->batCacheid);
	BBPunfix(s->batCacheid);
	BBPunfix(t->batCacheid);
	BBPunfix(p->batCacheid);
	BBPreclaim(f);
	BATsetcount(res_o, mtdcnt2);
	BATsetcount(res_s, mtdcnt2);
	BATclearprops(res_o);
	BATclearprops(res_s);
	res_o->tnonil = true;
	res_s->tnonil = true;
	res_o->tsorted = true;
	BATkey(res_o, true);
	*PRB_oid = res_o->batCacheid;
	*HSH_slotid = res_s->batCacheid;
	BBPkeepref(res_o);
	BBPkeepref(res_s);
	return MAL_SUCCEED;
  error:
	BBPreclaim(res_o);
	BBPreclaim(res_s);
	BBPreclaim(k);
	BBPreclaim(s);
	BBPreclaim(t);
	BBPreclaim(p);
	BBPreclaim(f);
	return err;
}

static str
OAHASHprobe_cmbd(Client ctx, bat *PRB_oid, bat *HSH_slotid, const bat *PRB_key, const bat *PRB_selected, const bat *HSH_gid, const bat *HSH_ht, const bit *single, const bit *semantics)
{
	return OAHASHprobe_cmbd_single(ctx, PRB_oid, HSH_slotid, PRB_key, PRB_selected, HSH_gid, HSH_ht, NULL, single, semantics);
}

#define BATvoprobe_cmbd()						\
	do {								\
		assert (BATtdense(k));					\
		struct canditer ci;					\
		canditer_init(&ci, NULL, k);				\
		oid *vals = ht->vals;					\
									\
		TIMEOUT_LOOP_IDX_DECL(i, mtdcnt, qry_ctx) {		\
			oid ky = canditer_idx(&ci, sltd[i]-off);	\
			assert(ky != oid_nil);				\
			gid hsh = (gid)combine(gi[i], oidHash(&ky), prime)&ht->mask; \
			gid slot = ATOMIC_GET_GID(ht->gids+hsh);	\
			while (slot && (pgids[slot] != gi[i] || vals[slot] != ky)) { \
				hsh++;					\
				hsh &= ht->mask;			\
				slot = ATOMIC_GET_GID(ht->gids+hsh);	\
			}						\
			if (slot) {					\
				oid_mtd[mtdcnt2] = sltd[i];		\
				slt[mtdcnt2] = slot - 1;		\
				mark[i] = true;				\
				mtdcnt2++;				\
				if (*single && freq[slot - 1] > 1) {	\
					err = createException(SQL, "oahash.combined_probe", "more than one match"); \
					goto error;			\
				}					\
			} else {					\
				oid_mtd[mtdcnt2] = sltd[i];		\
				slt[mtdcnt2] = oid_nil;			\
				bit has_nil = false;			\
				if (any && ht->has_nil) {		\
					gid hsh = (gid)combine(gi[i], oidHash(&oid_nil), prime)&ht->mask; \
					slot = ATOMIC_GET_GID(ht->gids+hsh); \
					while (slot && (pgids[slot] != gi[i] || vals[slot] != oid_nil)) { \
						hsh++;			\
						hsh &= ht->mask;	\
						slot = ATOMIC_GET_GID(ht->gids+hsh); \
					}				\
					if (slot)			\
						has_nil = bit_nil;	\
				}					\
				mark[i] = (any)?has_nil:false;		\
				mtdcnt2++;				\
			}						\
		}							\
	} while (0)

#define _BAToprobe_cmbd(Type, ne)					\
	do {								\
		Type *ky = Tloc(k, 0);					\
		Type *vals = ht->vals;					\
									\
		TIMEOUT_LOOP_IDX_DECL(i, mtdcnt, qry_ctx) {		\
			Type val = ky[sltd[i]-off];			\
			if (!mark[i] || (!(*semantics) && is_##Type##_nil(val))) { \
				oid_mtd[mtdcnt2] = sltd[i];		\
				slt[mtdcnt2] = oid_nil;			\
				mark[i] = (any && mark[i])?bit_nil:false; \
				mtdcnt2++;				\
				continue;				\
			}						\
			gid hsh = (gid)combine(gi[i], Type##Hash(&val), prime)&ht->mask; \
			gid slot = ATOMIC_GET_GID(ht->gids+hsh);	\
			while (slot && (pgids[slot] != gi[i] || (is_##Type##_nil(vals[slot]) != is_##Type##_nil(val)) || (ne))) { \
				hsh++;					\
				hsh &= ht->mask;			\
				slot = ATOMIC_GET_GID(ht->gids+hsh);	\
			}						\
			if (slot) {					\
				oid_mtd[mtdcnt2] = sltd[i];		\
				slt[mtdcnt2] = slot - 1;		\
				mark[i] = true;				\
				mtdcnt2++;				\
				if (*single && freq[slot - 1] > 1) {	\
					err = createException(SQL, "oahash.combined_probe", "more than one match"); \
					goto error;			\
				}					\
			} else {					\
				oid_mtd[mtdcnt2] = sltd[i];		\
				slt[mtdcnt2] = oid_nil;			\
				bit has_nil = false;			\
				if (any && ht->has_nil) {		\
					gid hsh = (gid)combine(gi[i], Type##Hash(&Type##_nil), prime)&ht->mask; \
					slot = ATOMIC_GET_GID(ht->gids+hsh); \
					while (slot && (pgids[slot] != gi[i] || !is_##Type##_nil(vals[slot]))) { \
						hsh++;			\
						hsh &= ht->mask;	\
						slot = ATOMIC_GET_GID(ht->gids+hsh); \
					}				\
					if (slot)			\
						has_nil = bit_nil;	\
				}					\
				mark[i] = (any)?has_nil:false;		\
				mtdcnt2++;				\
			}						\
		}							\
	} while (0)

#define BAToprobe_cmbd(Type)				\
	_BAToprobe_cmbd(Type, vals[slot] != val)

#define BATcoprobe_cmbd(Type)						\
	_BAToprobe_cmbd(Type, memcmp(vals+slot, &val, sizeof(Type))!=0);

#define BATfoprobe_cmbd(Type)						\
	do {								\
		Type *ky = Tloc(k, 0);					\
		Type *vals = ht->vals;					\
									\
		TIMEOUT_LOOP_IDX_DECL(i, mtdcnt, qry_ctx) {		\
			Type val = ky[sltd[i]-off];			\
			if (!mark[i] || (!(*semantics) && is_##Type##_nil(val))) { \
				oid_mtd[mtdcnt2] = sltd[i];		\
				slt[mtdcnt2] = oid_nil;			\
				mark[i] = (any && mark[i])?bit_nil:false; \
				mtdcnt2++;				\
				continue;				\
			}						\
			gid hsh = (gid)combine(gi[i], Type##Hash(ky+sltd[i]-off), prime)&ht->mask; \
			gid slot = ATOMIC_GET_GID(ht->gids+hsh);	\
			while (slot && (pgids[slot] != gi[i] ||		\
					((*semantics) && is_##Type##_nil(val) && !is_##Type##_nil(vals[slot])) || \
					(!is_##Type##_nil(val) && vals[slot] != val))) { \
				hsh++;					\
				hsh &= ht->mask;			\
				slot = ATOMIC_GET_GID(ht->gids+hsh);	\
			}						\
			if (slot) {					\
				oid_mtd[mtdcnt2] = sltd[i];		\
				slt[mtdcnt2] = slot - 1;		\
				mark[i] = true;				\
				mtdcnt2++;				\
				if (*single && freq[slot - 1] > 1) {	\
					err = createException(SQL, "oahash.combined_probe", "more than one match"); \
					goto error;			\
				}					\
			} else {					\
				oid_mtd[mtdcnt2] = sltd[i];		\
				slt[mtdcnt2] = oid_nil;			\
				bit has_nil = false;			\
				if (any && ht->has_nil) {		\
					gid hsh = (gid)combine(gi[i], Type##Hash(&Type##_nil), prime)&ht->mask; \
					slot = ATOMIC_GET_GID(ht->gids+hsh); \
					while (slot && (pgids[slot] != gi[i] || !is_##Type##_nil(vals[slot]))) { \
						hsh++;			\
						hsh &= ht->mask;	\
						slot = ATOMIC_GET_GID(ht->gids+hsh); \
					}				\
					if (slot)			\
						has_nil = bit_nil;	\
				}					\
				mark[i] = (any)?has_nil:false;		\
				mtdcnt2++;				\
			}						\
		}							\
	} while (0)

#define BATaoprobe_cmbd()						\
	do {								\
		BATiter bi = bat_iterator(k);				\
		char **vals = ht->vals;					\
		int (*atomcmp)(const void *, const void *) = ATOMstorage(tt) == TYPE_str? (int (*)(const void *, const void *)) str_cmp : ATOMcompare(tt); \
		const void *nil = ATOMnilptr(tt);			\
									\
		TIMEOUT_LOOP_IDX_DECL(i, mtdcnt, qry_ctx) {		\
			var_t voff = VarHeapVal(bi.base,sltd[i]-off,bi.width); \
			char *val = voff == 0 ? (char*) ATOMnilptr((bi).type) : (char *) ((bi).vh->base+voff); \
			if (!mark[i] || (!(*semantics) && atomcmp(val, nil) == 0)) { \
				oid_mtd[mtdcnt2] = sltd[i];		\
				slt[mtdcnt2] = oid_nil;			\
				mark[i] = (any && mark[i])?bit_nil:false; \
				mtdcnt2++;				\
				continue;				\
			}						\
			gid hsh = (gid)combine(gi[i], str_hsh(val), prime)&ht->mask; \
			gid slot = ATOMIC_GET_GID(ht->gids+hsh);	\
			while (slot && (pgids[slot] != gi[i] || atomcmp(vals[slot], val) != 0)) { \
				hsh++;					\
				hsh &= ht->mask;			\
				slot = ATOMIC_GET_GID(ht->gids+hsh);	\
			}						\
			if (slot) {					\
				oid_mtd[mtdcnt2] = sltd[i];		\
				slt[mtdcnt2] = slot - 1;		\
				mark[i] = true;				\
				mtdcnt2++;				\
				if (*single && freq[slot - 1] > 1) {	\
					err = createException(SQL, "oahash.combined_probe", "more than one match"); \
					bat_iterator_end(&bi);		\
					goto error;			\
				}					\
			} else {					\
				oid_mtd[mtdcnt2] = sltd[i];		\
				slt[mtdcnt2] = oid_nil;			\
				bit has_nil = false;			\
				if (any && ht->has_nil) {		\
					gid hsh = (gid)combine(gi[i], ht->hsh((void*)nil), prime)&ht->mask; \
					slot = ATOMIC_GET_GID(ht->gids+hsh); \
					while (slot && (pgids[slot] != gi[i] || atomcmp(vals[slot], nil) != 0)) { \
						hsh++;			\
						hsh &= ht->mask;	\
						slot = ATOMIC_GET_GID(ht->gids+hsh); \
					}				\
					if (slot)			\
						has_nil = bit_nil;	\
				}					\
				mark[i] = (any)?has_nil:false;		\
				mtdcnt2++;				\
			}						\
		}							\
		bat_iterator_end(&bi);					\
	} while (0)

static str
OAHASHomprobe_cmbd(Client ctx, bat *PRB_oid, bat *HSH_slotid, bat *PRB_mark, const bat *PRB_key, const bat *PRB_selected, const bat *HSH_gid, const bat *HSH_ht, const bat *frequency, const bit *single, const bit *semantics, bool any)
{
	(void)ctx;
	BAT *res_o = NULL, *res_s = NULL, *res_m = NULL, *k = NULL, *s = NULL, *t = NULL, *p = NULL, *f = NULL;
	BUN mtdcnt, mtdcnt2 = 0;
	lng *freq = NULL;
	str err = NULL;

	assert(((*single) && frequency) || !(*single));

	k = BATdescriptor(*PRB_key);
	s = BATdescriptor(*PRB_selected);
	p = BATdescriptor(*HSH_gid);
	t = BATdescriptor(*HSH_ht);
	res_m = BATdescriptor(*PRB_mark);
	if (!k || !s || !t || !p || !res_m) {
		err = createException(SQL, "oahash.combined_probe", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto error;
	}
	if (*single) {
		/* frequency is required to check if a match is single */
		f = BATdescriptor(*frequency);
		if (!f) {
			err = createException(SQL, "oahash.probe", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
			goto error;
		}
		freq = Tloc(f, 0);
	}

	mtdcnt = BATcount(s);
	res_o = COLnew(0, TYPE_oid, mtdcnt, TRANSIENT);
	res_s = COLnew(0, TYPE_oid, mtdcnt, TRANSIENT);
	if (!res_o || !res_s) {
		err = createException(SQL, "oahash.combined_probe", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto error;
	}

	if (mtdcnt) {
		if (t->pl_io->error) {
			err = t->pl_io->error;
			goto error;
		}

		hash_table *ht = (hash_table*)t->pl_io;
		unsigned int prime = hash_prime_nr[ht->bits-5];
		int tt = k->ttype;
		QryCtx *qry_ctx = MT_thread_get_qry_ctx();
		qry_ctx = qry_ctx ? qry_ctx : &(QryCtx) {.endtime = 0};

		oid *sltd = Tloc(s, 0);
		oid *oid_mtd = Tloc(res_o, 0);
		oid *slt = Tloc(res_s, 0);
		gid *gi = Tloc(p, 0);
		gid *pgids = ht->pgids;
		bit *mark = Tloc(res_m, 0);
		BUN off = k->hseqbase;
		switch(tt) {
		case TYPE_void:
			BATvoprobe_cmbd();
			break;
		case TYPE_bit:
			BAToprobe_cmbd(bit);
			break;
		case TYPE_bte:
			BAToprobe_cmbd(bte);
			break;
		case TYPE_sht:
			BAToprobe_cmbd(sht);
			break;
		case TYPE_int:
			BAToprobe_cmbd(int);
			break;
		case TYPE_date:
			BAToprobe_cmbd(date);
			break;
		case TYPE_inet4:
			BATcoprobe_cmbd(inet4);
			break;
		case TYPE_lng:
			BAToprobe_cmbd(lng);
			break;
		case TYPE_oid:
			if (BATtdense(k))
				BATvoprobe_cmbd();
			else
				BAToprobe_cmbd(oid);
			break;
		case TYPE_daytime:
			BAToprobe_cmbd(daytime);
			break;
		case TYPE_timestamp:
			BAToprobe_cmbd(timestamp);
			break;
#ifdef HAVE_HGE
		case TYPE_hge:
		case TYPE_uuid:
			BAToprobe_cmbd(hge);
			break;
#endif
		case TYPE_flt:
			BATfoprobe_cmbd(flt);
			break;
		case TYPE_dbl:
			BATfoprobe_cmbd(dbl);
			break;
		default:
			if (ATOMvarsized(tt)) {
				BATaoprobe_cmbd();
			} else {
				err = createException(MAL, "oahash.combined_probe", SQLSTATE(HY000) TYPE_NOT_SUPPORTED);
				goto error;
			}
		}
		TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.combined_probe", RUNTIME_QRY_TIMEOUT));
		if (err)
			goto error;
	}

	assert(BATcount(res_m) == BATcount(k));
	BBPunfix(k->batCacheid);
	BBPunfix(s->batCacheid);
	BBPunfix(t->batCacheid);
	BBPunfix(p->batCacheid);
	BBPreclaim(f);
	BATsetcount(res_o, mtdcnt2);
	BATsetcount(res_s, mtdcnt2);
	BATclearprops(res_o);
	BATclearprops(res_s);
	BATclearprops(res_m);
	res_o->tnonil = true;
	//res_s->tnil = true;
	res_o->tsorted = true;
	BATkey(res_o, true);
	*PRB_oid = res_o->batCacheid;
	*HSH_slotid = res_s->batCacheid;
	BBPkeepref(res_o);
	BBPkeepref(res_s);
	BBPkeepref(res_m);
	return MAL_SUCCEED;
  error:
	BBPreclaim(res_o);
	BBPreclaim(res_s);
	BBPreclaim(res_m);
	BBPreclaim(k);
	BBPreclaim(s);
	BBPreclaim(t);
	BBPreclaim(p);
	BBPreclaim(f);
	return err;
}

static str
OAHASHoprobe_cmbd_single(Client ctx, bat *PRB_oid, bat *HSH_slotid, bat *PRB_mark, const bat *PRB_key, const bat *PRB_selected, const bat *HSH_gid, const bat *HSH_ht, const bat *frequency, const bit *single, const bit *semantics)
{
	return OAHASHomprobe_cmbd(ctx, PRB_oid, HSH_slotid, PRB_mark, PRB_key, PRB_selected, HSH_gid, HSH_ht, frequency, single, semantics, false);
}

static str
OAHASHoprobe_cmbd(Client ctx, bat *PRB_oid, bat *HSH_slotid, bat *PRB_mark, const bat *PRB_key, const bat *PRB_selected, const bat *HSH_gid, const bat *HSH_ht, const bit *single, const bit *semantics)
{
	return OAHASHomprobe_cmbd(ctx, PRB_oid, HSH_slotid, PRB_mark, PRB_key, PRB_selected, HSH_gid, HSH_ht, NULL, single, semantics, false);
}

static str
OAHASHmprobe_cmbd_single(Client ctx, bat *PRB_oid, bat *HSH_slotid, bat *PRB_mark, const bat *PRB_key, const bat *PRB_selected, const bat *HSH_gid, const bat *HSH_ht, const bat *frequency, const bit *single, const bit *semantics)
{
	return OAHASHomprobe_cmbd(ctx, PRB_oid, HSH_slotid, PRB_mark, PRB_key, PRB_selected, HSH_gid, HSH_ht, frequency, single, semantics, true);
}

static str
OAHASHmprobe_cmbd(Client ctx, bat *PRB_oid, bat *HSH_slotid, bat *PRB_mark, const bat *PRB_key, const bat *PRB_selected, const bat *HSH_gid, const bat *HSH_ht, const bit *single, const bit *semantics)
{
	return OAHASHomprobe_cmbd(ctx, PRB_oid, HSH_slotid, PRB_mark, PRB_key, PRB_selected, HSH_gid, HSH_ht, NULL, single, semantics, true);
}

static str
OAHASHexpand(Client ctx, MalBlkPtr m, MalStkPtr s, InstrPtr p)
{
	(void)ctx;
	(void)m;

	bat *expanded  = getArgReference_bat(s, p, 0);
	bat *prb_oids  = getArgReference_bat(s, p, 1);
	bat *hsh_gids  = getArgReference_bat(s, p, 2);
	bat *frequency = getArgReference_bat(s, p, 3);
	bit  leftouter =*getArgReference_bit(s, p, 4);

	BAT *e = NULL, *o = NULL, *l = NULL, *f = NULL;
	BUN selcnt, ttlcnt = 0, xpdcnt = 0;
	str err = NULL;

	o = BATdescriptor(*prb_oids);
	l = BATdescriptor(*hsh_gids);
	f = BATdescriptor(*frequency);
	if (!o || !l || !f) {
		err = createException(SQL, "oahash.expand", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto error;
	}
	assert(BATcount(o) == BATcount(l));

	gid *gids = Tloc(l, 0);
	lng *freq = Tloc(f, 0);
	QryCtx *qry_ctx = MT_thread_get_qry_ctx();
	qry_ctx = qry_ctx ? qry_ctx : &(QryCtx) {.endtime = 0};
	selcnt = BATcount(o);
	if (selcnt) {
		TIMEOUT_LOOP_IDX_DECL(i, selcnt, qry_ctx) {
			if (gids[i] != oid_nil && freq[gids[i]])
				xpdcnt += (oid)freq[gids[i]];
			else
				xpdcnt++;
		}
		TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.expand", RUNTIME_QRY_TIMEOUT));
		if (err)
			goto error;
	}
	ttlcnt = xpdcnt;

	e = COLnew(0, TYPE_oid, ttlcnt, TRANSIENT);
	if (!e) {
		err = createException(SQL, "oahash.expand", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto error;
	}

	BUN idx = 0;
	oid *sel = Tloc(o, 0);
	oid *res = Tloc(e, 0);

	if (leftouter) {
		TIMEOUT_LOOP_IDX_DECL(i, selcnt, qry_ctx) {
			oid slt = gids[i];
			if (slt != oid_nil) {
				gid frq = (gid)freq[slt];
				assert(frq);
				TIMEOUT_LOOP(frq, qry_ctx) {
					res[idx++] = sel[i];
				}
			} else {
				res[idx++] = sel[i];
			}
		}
	} else {
		TIMEOUT_LOOP_IDX_DECL(i, selcnt, qry_ctx) {
			gid frq = (gid)freq[gids[i]];
			assert(frq);
			TIMEOUT_LOOP(frq, qry_ctx) {
				res[idx++] = sel[i];
			}
		}
	}
	TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.expand", RUNTIME_QRY_TIMEOUT));
	if (err)
		goto error;

	assert(idx == ttlcnt);

	BATsetcount(e, ttlcnt);
	BATclearprops(e);
	e->tsorted = o->tsorted;
	e->trevsorted = o->trevsorted;
	*expanded = e->batCacheid;
	BBPkeepref(e);
	BBPunfix(o->batCacheid);
	BBPunfix(l->batCacheid);
	BBPreclaim(f);
	return MAL_SUCCEED;
  error:
	BBPreclaim(e);
	BBPreclaim(o);
	BBPreclaim(l);
	BBPreclaim(f);
	return err;
}

static str
OAHASHexpand3(Client ctx, MalBlkPtr mbp, MalStkPtr s, InstrPtr p)
{
	(void)ctx;
	(void)mbp;

	bat *expdprb   = getArgReference_bat(s, p, 0);
	bat *expdhsh   = getArgReference_bat(s, p, 1);
	bat *expdmrk   = getArgReference_bat(s, p, 2);
	bat *prb_oid   = getArgReference_bat(s, p, 3);
	bat *hsh_gid   = getArgReference_bat(s, p, 4);
	bat *mrk       = getArgReference_bat(s, p, 5);
	bat *hp_pos    = getArgReference_bat(s, p, 6);
	bat *frequency = getArgReference_bat(s, p, 7);
	gid *allgids = NULL;

	BAT *ep = NULL, *eh = NULL, *em = NULL;
	BAT *o = NULL, *g = NULL, *m = NULL, *f = NULL, *h = NULL;
	str err = NULL;

	/* Possible value combinations:
	 *
	 * prb_oid, hsh_gid, mrk
	 *  <oid>    <oid>    T	 => LHS_val  matches RHS_val
	 *  <oid>     nil    nil => LHS_NULL matches RHS_*
	 *  <oid>    <oid>   nil => LHS_val  matches RHS_NULL
	 *  <oid>     nil     F  => LHS_val  no match
	 */

	o = BATdescriptor(*prb_oid);
	g = BATdescriptor(*hsh_gid);
	m = BATdescriptor(*mrk);
	h = BATdescriptor(*hp_pos);
	if (!o || !g || !m || !h) {
		err = createException(SQL, "oahash.expand", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto error;
	}
	oid *oids = Tloc(o, 0);
	gid *gids = Tloc(g, 0);
	bit *mrks = Tloc(m, 0);
	hash_table *ht = (hash_table*)h->pl_io;
	BUN selcnt = BATcount(o), hpcnt = 0, xpdcnt = 0;
	assert(selcnt == BATcount(g) && selcnt == BATcount(m));

	lng *freq = NULL;
	if (frequency && !is_bat_nil(*frequency)) {
		f = BATdescriptor(*frequency);
		if (!f) {
			err = createException(SQL, "oahash.expand", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
			goto error;
		}
		freq = Tloc(f, 0);
	}

	QryCtx *qry_ctx = MT_thread_get_qry_ctx();
	qry_ctx = qry_ctx ? qry_ctx : &(QryCtx) {.endtime = 0};
	if (selcnt && (ht->empty == 0)) {
		TIMEOUT_LOOP_IDX_DECL(i, selcnt, qry_ctx) {
			if (is_oid_nil(gids[i]) && is_bit_nil(mrks[i])) {
				if (!allgids) {
					/* ht->last marks the maximal possible value in ht->gids, but we need
					 * to go over all of ht->size to find the gids.
					 * ht->size might be large, so we only compute allgids when it's really needed
					 */
					allgids = GDKzalloc((size_t)ht->last * sizeof(gid));
					if (!allgids) {
						err = createException(SQL, "oahash.expand", SQLSTATE(HY013) MAL_MALLOC_FAIL);
						goto error;
					}
					oid *hgids = (oid*)ht->gids;
					TIMEOUT_LOOP_IDX_DECL(i, ht->size, qry_ctx) {
						if(hgids[i]) {
							assert(hgids[i] < ht->last);
							allgids[hpcnt++] = hgids[i] -1;
						}
					}
				}
				xpdcnt += hpcnt;
			} else if (!is_oid_nil(gids[i]) && freq)
				xpdcnt += (oid)freq[gids[i]];
			else
				xpdcnt++;
		}
		TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.expand", RUNTIME_QRY_TIMEOUT));
		if (err)
			goto error;
	} else {
		xpdcnt = selcnt;
	}

	ep = COLnew(0, TYPE_oid, xpdcnt, TRANSIENT);
	eh = COLnew(0, TYPE_oid, xpdcnt, TRANSIENT);
	em = COLnew(0, TYPE_bit, xpdcnt, TRANSIENT);
	if (!ep || !eh || !em) {
		err = createException(SQL, "oahash.expand", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto error;
	}
	oid *resp = Tloc(ep, 0);
	oid *resh = Tloc(eh, 0);
	bit *resm = Tloc(em, 0);

	BUN idx = 0;
	if (ht->empty == 1) {
		TIMEOUT_LOOP_IDX_DECL(i, selcnt, qry_ctx) {
			resp[idx] = oids[i];
			resh[idx] = gids[i];
			resm[idx] = mrks[i];
			idx++;
		}
	} else {
		TIMEOUT_LOOP_IDX_DECL(i, selcnt, qry_ctx) {
			if (is_oid_nil(gids[i]) && is_bit_nil(mrks[i])) {
				/* expand a NULL to all of ht->gids */
				TIMEOUT_LOOP_IDX_DECL(j, hpcnt, qry_ctx) {
					resp[idx] = oids[i];
					resh[idx] = allgids[j];
					resm[idx] = mrks[i];
					idx++;
				}
			} else if (!is_oid_nil(gids[i]) && freq) {
				gid frq = (gid)freq[gids[i]];
				assert(frq);
				int prime = hash_prime_nr[ht->bits-5];
				TIMEOUT_LOOP_IDX_DECL(j, frq, qry_ctx) {
					oid k = (gid)combine(gids[i], oidHash(&j), prime) & ht->mask;
					hash_key_t hk = ht->gids[k];
					while (hk && (ht->pgids[hk] != gids[i] || ((oid*)ht->vals)[hk] != j)) {
						k++;
						k &= ht->mask;
						hk = ht->gids[k];
					}
					assert(hk > 0);

					resp[idx] = oids[i];
					resh[idx] = (oid)(hk-1);
					resm[idx] = mrks[i];
					idx++;
				}
			} else {
				resp[idx] = oids[i];
				resh[idx] = gids[i];
				resm[idx] = mrks[i];
				idx++;
			}
		}
	}
	TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.expand", RUNTIME_QRY_TIMEOUT));
	if (err)
		goto error;

	assert(idx == xpdcnt);

	GDKfree(allgids);
	BATsetcount(ep, xpdcnt);
	BATsetcount(eh, xpdcnt);
	BATsetcount(em, xpdcnt);
	BATclearprops(ep);
	BATclearprops(eh);
	BATclearprops(em);
	ep->tsorted = o->tsorted;
	ep->trevsorted = o->trevsorted;
	*expdprb = ep->batCacheid;
	*expdhsh = eh->batCacheid;
	*expdmrk = em->batCacheid;
	BBPkeepref(ep);
	BBPkeepref(eh);
	BBPkeepref(em);
	BBPunfix(o->batCacheid);
	BBPunfix(g->batCacheid);
	BBPunfix(m->batCacheid);
	BBPunfix(h->batCacheid);
	BBPreclaim(f);
	return MAL_SUCCEED;
  error:
	GDKfree(allgids);
	BBPreclaim(ep);
	BBPreclaim(eh);
	BBPreclaim(em);
	BBPreclaim(o);
	BBPreclaim(g);
	BBPreclaim(m);
	BBPreclaim(h);
	BBPreclaim(f);
	return err;
}

static str
OAHASHexpand_cart(Client ctx, bat *expanded, const bat *col, const bat *rowrepeat, const bit *left_outer)
{
	(void)ctx;
	BAT *e = NULL, *k = NULL, *d;
	BUN keycnt, ttlcnt, repcnt;
	str err = NULL;

	k = BATdescriptor(*col);
	d = BATdescriptor(*rowrepeat);
	if (!k || !d) {
		err = createException(SQL, "oahash.expand_cartesian", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto error;
	}

	QryCtx *qry_ctx = MT_thread_get_qry_ctx();
	qry_ctx = qry_ctx ? qry_ctx : &(QryCtx) {.endtime = 0};
	keycnt = BATcount(k);
	repcnt = BATcount(d);
	if (*left_outer && repcnt == 0)
		repcnt = 1;
	ttlcnt = keycnt * repcnt;

	e = COLnew(0, TYPE_oid, ttlcnt, TRANSIENT);
	if (!e) {
		err = createException(SQL, "oahash.expand_cartesian", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto error;
	}

	BUN idx = 0;

	oid *res = Tloc(e, 0);
	BUN off = k->hseqbase;
	TIMEOUT_LOOP_IDX_DECL(i, keycnt, qry_ctx) {
		TIMEOUT_LOOP(repcnt, qry_ctx) {
			res[idx++] = off+i;
		}
	}
	TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.expand_cart", RUNTIME_QRY_TIMEOUT));
	if (err)
		goto error;

	assert(idx == ttlcnt);

	BATsetcount(e, ttlcnt);
	BATclearprops(e);
	*expanded = e->batCacheid;
	e->tsorted = TRUE;
	e->trevsorted = FALSE;
	BBPkeepref(e);
	BBPunfix(k->batCacheid);
	BBPunfix(d->batCacheid);
	return MAL_SUCCEED;
  error:
	BBPreclaim(e);
	BBPreclaim(k);
	BBPreclaim(d);
	return err;
}

static str
OAHASHexplode(Client ctx, bat *fetched, const bat *slotid, const bat *frequency, const bat *ht_sink, const bit *left_outer)
{
	(void)ctx;
	BAT *f = NULL, *l = NULL, *h = NULL, *r = NULL;
	BUN selcnt, fchcnt = 0;
	str err = NULL;

	l = BATdescriptor(*slotid);
	f = BATdescriptor(*frequency);
	h = BATdescriptor(*ht_sink);
	if (!l || !f || !h) {
		err = createException(SQL, "oahash.explode", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto error;
	}

	oid *sid = Tloc(l, 0);
	lng *freq = Tloc(f, 0);
	hash_table *ht = (hash_table*)h->pl_io;
	QryCtx *qry_ctx = MT_thread_get_qry_ctx();
	qry_ctx = qry_ctx ? qry_ctx : &(QryCtx) {.endtime = 0};
	selcnt = BATcount(l);
	if (selcnt) {
		if (*left_outer) {
			TIMEOUT_LOOP_IDX_DECL(i, selcnt, qry_ctx) {
				if (sid[i] != oid_nil)
					fchcnt += (oid)freq[sid[i]];
				else
					fchcnt++;
			}
		} else {
			TIMEOUT_LOOP_IDX_DECL(i, selcnt, qry_ctx)
				fchcnt += (oid)freq[sid[i]];
		}
		TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.explode", RUNTIME_QRY_TIMEOUT));
		if (err)
			goto error;
	}

	r = COLnew(0, TYPE_oid, fchcnt, TRANSIENT);
	if (!r) {
		err = createException(SQL, "oahash.explode", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto error;
	}

	if (fchcnt) {
		BUN idx = 0;

		int prime = hash_prime_nr[ht->bits-5];
		oid *res = Tloc(r, 0);
		oid *vals = ht->vals;
		oid *pgids = ht->pgids;
		if (*left_outer) {
			TIMEOUT_LOOP_IDX_DECL(i, selcnt, qry_ctx) {
				oid s = sid[i];
				if (s != oid_nil) {
					gid frq = (gid)freq[s];
					TIMEOUT_LOOP_IDX_DECL(j, frq, qry_ctx) {
						oid k = (gid)combine(s, oidHash(&j), prime)&ht->mask;
						hash_key_t g = ht->gids[k];
						while (g && (pgids[g] != s || vals[g] != j)) {
							k++;
							k &= ht->mask;
							g = ht->gids[k];
						}
						assert(g>0);
						res[idx++] = (oid)(g-1);
					}
				} else {
					res[idx++] = oid_nil;
				}
			}
		} else {
			TIMEOUT_LOOP_IDX_DECL(i, selcnt, qry_ctx) {
				oid s = sid[i];
				gid frq = (gid)freq[s];
				TIMEOUT_LOOP_IDX_DECL(j, frq, qry_ctx) {
					oid k = (gid)combine(s, oidHash(&j), prime)&ht->mask;
					hash_key_t g = ht->gids[k];
					while (g && (pgids[g] != s || vals[g] != j)) {
						k++;
						k &= ht->mask;
						g = ht->gids[k];
					}
					assert(g>0);
					res[idx++] = (oid)(g-1);
				}
			}
		}

		TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.explode", RUNTIME_QRY_TIMEOUT));
		if (err)
			goto error;

		assert(idx == fchcnt);
	}

	BBPunfix(f->batCacheid);
	BBPunfix(l->batCacheid);
	BBPunfix(h->batCacheid);

	r->tseqbase = 0;
	BATsetcount(r, fchcnt);
	BATclearprops(r);
	*fetched = r->batCacheid;
	BBPkeepref(r);
	return MAL_SUCCEED;
  error:
	BBPreclaim(f);
	BBPreclaim(l);
	BBPreclaim(h);
	BBPreclaim(r);
	return err;
}

static str
OAHASHexplode_cart(Client ctx, bat *fetched, const bat *col, const bat *setrepeat, const bit *left_outer)
{
	(void)ctx;
	BAT *f = NULL, *k = NULL, *d = NULL;
	BUN ttlcnt, keycnt, repcnt;
	bool append_nulls = false;
	str err = NULL;

	k = BATdescriptor(*col);
	d = BATdescriptor(*setrepeat);
	if (!k || !d) {
		err = createException(SQL, "oahash.fetch_payload_cartesian", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto error;
	}

	QryCtx *qry_ctx = MT_thread_get_qry_ctx();
	qry_ctx = qry_ctx ? qry_ctx : &(QryCtx) {.endtime = 0};

	keycnt = BATcount(k);
	if (*left_outer && keycnt == 0) {
		append_nulls = true;
		keycnt = 1;
	}
	repcnt = BATcount(d);
	ttlcnt = keycnt * repcnt;
	f = COLnew(0, TYPE_oid, ttlcnt, TRANSIENT);
	if (!f) {
		err = createException(SQL, "oahash.fetch_payload_cartesian", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto error;
	}

	if (ttlcnt) {
		BUN idx = 0;

		if (append_nulls) {
			oid *res = Tloc(f, 0);
			TIMEOUT_LOOP(repcnt, qry_ctx) {
				res[idx++] = oid_nil;
			}
		} else {
			oid *res = Tloc(f, 0);
			BUN off = k->hseqbase;
			TIMEOUT_LOOP(repcnt, qry_ctx) {
				TIMEOUT_LOOP_IDX_DECL(j, keycnt, qry_ctx) {
					res[idx++] = off+j;
				}
			}
		}

		TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.fetch_payload_cartesian", RUNTIME_QRY_TIMEOUT));
		if (err)
			goto error;

		assert(idx == ttlcnt);
	}

	BBPunfix(k->batCacheid);
	BBPunfix(d->batCacheid);

	BATsetcount(f, ttlcnt);
	BATclearprops(f);
	*fetched = f->batCacheid;
	BBPkeepref(f);
	return MAL_SUCCEED;
  error:
	BBPreclaim(f);
	BBPreclaim(k);
	BBPreclaim(d);
	return err;
}

static str
OAHASHexplode_unmatched(Client ctx, bat *res, const bat *ht_sink, const bat *unmatched, const bat *frequency)
{
	(void)ctx;
	(void)ht_sink;

	BAT *r = NULL, *u = NULL, *f = NULL;
	str err = NULL;

	u = BATdescriptor(*unmatched);
	f = BATdescriptor(*frequency);
	if (!u || !f) {
		err = createException(SQL, "oahash.explode_unmatched", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto error;
	}

	lng *freq = Tloc(f, 0);
	oid *umrk = Tloc(u, 0);

	QryCtx *qry_ctx = MT_thread_get_qry_ctx();
	qry_ctx = qry_ctx ? qry_ctx : &(QryCtx) {.endtime = 0};
	BUN cnt = BATcount(u), ttlcnt = 0;
	// FIXME: replace this hacky solution with proper BATiter!!!
	if (umrk)
		TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {
			ttlcnt += (oid)freq[umrk[i]];
		}
	else /* !umrk: u has dense tail */
		TIMEOUT_LOOP_IDX_DECL(i, cnt, qry_ctx) {
			ttlcnt += (oid)freq[u->hseqbase+i];
		}
	TIMEOUT_CHECK(qry_ctx, err = createException(SQL, "oahash.explode_unmatched", RUNTIME_QRY_TIMEOUT));
	if (err)
		goto error;

	r = COLnew(0, TYPE_oid, ttlcnt, TRANSIENT);
	if (!r) {
		err = createException(SQL, "oahash.explode_unmatched", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto error;
	}
	BATsetcount(r, ttlcnt);
	BATclearprops(r);
	r->tsorted = r->trevsorted = true;
	*res = r->batCacheid;
	BBPkeepref(r);
	BBPunfix(u->batCacheid);
	BBPunfix(f->batCacheid);
	return MAL_SUCCEED;
  error:
	BBPreclaim(r);
	BBPreclaim(f);
	BBPreclaim(u);
	return err;
}

static str
OAHASHselect_unmatched(Client ctx, bat *res, const bat *slice, const lng *cnt)
{
	(void)ctx;

	BAT *r = NULL, *s = NULL;
	str err = NULL;

	s = BATdescriptor(*slice);
	if (!s) {
		err = createException(SQL, "oahash.select_unmatched", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
		goto error;
	}

	if (*cnt) {
		bit f = FALSE;
		r = BATthetaselect(s, NULL, (ptr)&f, "==");
	} else { /* select non nil */
		bit n = bit_nil;
		r = BATthetaselect(s, NULL, (ptr)&n, "ne");
	}
	if (!r) {
		err = createException(SQL, "oahash.select_unmatched", SQLSTATE(HY013) MAL_MALLOC_FAIL);
		goto error;
	}
	*res = r->batCacheid;
	BBPkeepref(r);
	BBPunfix(s->batCacheid);
	return MAL_SUCCEED;
  error:
	BBPreclaim(r);
	BBPreclaim(s);
	return err;
}

static str
OAHASHno_slices(Client ctx, int *no_slices, bat *ht_sink)
{
	(void)ctx;
	/* return nr of slices */
	assert(*ht_sink && !is_bat_nil(*ht_sink));
	BAT *b = BATdescriptor(*ht_sink);
	if (!b)
		return createException(SQL, "oahash.no_slices",	SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	hash_table *h = (hash_table*)b->pl_io;
	assert(h && h->pl_io.type == PIPELINE_IO_HASH_TABLE);

	if (h->size < SLICE_SIZE )
		*no_slices = 1;
	else
		*no_slices = (int)((h->size+SLICE_SIZE-1)/SLICE_SIZE);
	FORCEMITODEBUG
		if (*no_slices < GDKnr_pipeline_threads)
			*no_slices = GDKnr_pipeline_threads;
	BBPunfix(b->batCacheid);
	return MAL_SUCCEED;
}

static str
OAHASHnth_slice(Client ctx, bat *slice, bat *ht_sink, int *slice_nr)
{
	(void)ctx;
	/* return the nth slice */
	assert(*ht_sink && !is_bat_nil(*ht_sink));
	BAT *b = BATdescriptor(*ht_sink);
	if (!b)
		return createException(SQL, "oahash.nth_slice",	SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	hash_table *h = (hash_table*)b->pl_io;
	assert(h && h->pl_io.type == PIPELINE_IO_HASH_TABLE);
	BUN s = *slice_nr * SLICE_SIZE, e = s + SLICE_SIZE;
	BAT *r = NULL;

	if (h->size < s) {
		r = COLnew(b->hseqbase, TYPE_oid, 0, TRANSIENT);
	} else {
		r = COLnew(b->hseqbase, TYPE_oid, SLICE_SIZE, TRANSIENT);
	}
	if (e > h->size)
		e = h->size;
	if (!r) {
		BBPunfix(b->batCacheid);
		return createException(SQL, "slicer.nth_slice",	SQLSTATE(HY013) MAL_MALLOC_FAIL);
	}
	// FIXME: replace the hacky Tloc with proper BUNappend or something
	oid *o = Tloc(r, 0);
	BUN j = 0;
	for (BUN i = s; i<e; i++) {
		if (h->gids[i])
			o[j++] = (oid)(h->gids[i]-1);
	}
	BATsetcount(r, j);
	BATclearprops(r);

	*ht_sink = b->batCacheid;
	*slice = r->batCacheid;
	BBPunfix(b->batCacheid);
	BBPkeepref(r);
	return MAL_SUCCEED;
}

static str
OAHASHempty(Client ctx, bit *empty, bat *ht_sink)
{
	(void)ctx;
	/* return the nth slice */
	assert(*ht_sink && !is_bat_nil(*ht_sink));
	BAT *b = BATdescriptor(*ht_sink);
	if (!b)
		return createException(SQL, "oahash.empty",	SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	hash_table *h = (hash_table*)b->pl_io;
	assert(h && h->pl_io.type == PIPELINE_IO_HASH_TABLE);
	*empty = (h->empty == 1);
	BBPunfix(b->batCacheid);
	return MAL_SUCCEED;
}

#define hashloop(T)				\
	do {					\
		T *v = Tloc(i, 0);		\
		for (BUN j = 0; j<cnt; j++)	\
			h[j] = T##Hash(v + j);	\
	} while (0)

#define hashloopf(T, BT)			\
	do {					\
		T *v = Tloc(i, 0);		\
		for (BUN j = 0; j<cnt; j++)	\
			h[j] = T##Hash(v + j);	\
	} while (0)

static str
OAHASHhash(Client cntxt, MalBlkPtr m, MalStkPtr stk, InstrPtr p)
{
	(void)cntxt;
	/* value case skipped for now */
	int tt = getArgType(m, p, 1);
	assert(isaBatType(tt));

	bat *rb = getArgReference_bat(stk, p, 0);
	bat ib = *getArgReference_bat(stk, p, 1);

	BAT *r, *i = BATdescriptor(ib);

	if (!i)
		return createException(MAL, "oahash.hash", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	BUN cnt = BATcount(i);
	r = COLnew(i->hseqbase, TYPE_lng, cnt, TRANSIENT);
	if (!r) {
		BBPreclaim(i);
		return createException(MAL, "oahash.hash", SQLSTATE(HY013) MAL_MALLOC_FAIL);
	}
	lng *h = Tloc(r, 0);
	tt = getBatType(tt);
	switch(tt) {
	case TYPE_bit:
	case TYPE_bte:
		hashloop(bte);
		break;
	case TYPE_sht:
		hashloop(sht);
		break;
	case TYPE_int:
	case TYPE_date:
	case TYPE_inet4:
		hashloop(int);
		break;
	case TYPE_oid:
	case TYPE_lng:
	case TYPE_daytime:
	case TYPE_timestamp:
		hashloop(lng);
		break;
#ifdef HAVE_HGE
	case TYPE_hge:
	case TYPE_uuid:
		hashloop(hge);
		break;
#endif
	case TYPE_flt:
		hashloopf(flt, int);
		break;
	case TYPE_dbl:
		hashloopf(dbl, lng);
		break;
	default:
		printf("todo\n");
	}
	BBPreclaim(i);
	BATsetcount(r, cnt);
	BATclearprops(r);
	*rb = r->batCacheid;
	BBPkeepref(r);
	return MAL_SUCCEED;
}

#include "mel.h"
static mel_func oa_hash_init_funcs[] = {
 pattern("oahash", "new", OAHASHnew, false, "", args(1,3, batargany("ht_sink",1),argany("tt",1),arg("size",lng))),
 pattern("oahash", "new", OAHASHnew, false, "", args(1,4, batargany("ht_sink",1),argany("tt",1),arg("size",lng),batargany("p",2))),
 pattern("oahash", "new", OAHASHnew, false, "", args(1,4, batargany("ht_sink",1),argany("tt",1),arg("size",lng), arg("vkey", int))),
 pattern("oahash", "new", OAHASHnew, false, "", args(1,5, batargany("ht_sink",1),argany("tt",1),arg("size",lng),batargany("p",2), arg("vkey", int))),

 pattern("fhash", "new", FHASHnew, false, "", args(1,4, batargany("ht_sink",1), argany("tt",1), arg("size", lng), arg("max",lng))),

 command("oahash", "hashmark_init", OAHASHhashmark_init, false, "", args(1,3, batarg("hashmark",bit),batargany("ht_sink",1),batargany("payload",2))),
 pattern("hash", "ext", UHASHext, false, "", args(1,2, batarg("ext",oid),batargany("in",1))),

 pattern("oahash", "build", OAHASHbuild, false, "Add `keys` to the `hashtable`. If `need_has_nil`, denote if `keys` contains NULL. Returns corresponding `gids` of the `keys` and the updated `hashtable`", args(2,4, batarg("gids",oid),batargany("hashtable",1),batargany("keys",1),arg("need_has_nil",bit))),
 pattern("oahash", "build", OAHASHbuild, false, "Add `keys` with `parents` to the `hashtable`. If `need_has_nil`, denote if `keys` contains NULL. Returns corresponding `gids` of the `keys` and the updated `hashtable`", args(2,5, batarg("gids",oid),batargany("hashtable",1),batargany("keys",1),batarg("parents",oid),arg("need_has_nil",bit))),

 pattern("fhash", "build", FHASHbuild, false, "Add `keys` to the `hashtable`. If `need_has_nil`, denote if `keys` contains NULL. Returns corresponding `gids` of the `keys` and the updated `hashtable`", args(2,4, batarg("gids",oid),batargany("hashtable",1),batargany("keys",1),arg("need_has_nil",bit))),

 pattern("oahash", "frequency", OAHASHadd_freq, false, "Add `slot_id` to the shared `frequencies` BAT. Returns the updated `frequencies`", args(1,2, batarg("frequencies",lng),batarg("slot_id",oid))),
 pattern("oahash", "frequency", OAHASHadd_freq, false, "Add `slot_id` to the shared `frequencies` BAT. Returns the occurrence index for each `slot_id` (i.e. it is the n-th time the `slot_id` is seen so far) and the updated `frequencies`", args(2,3, batarg("occrrence_idx",oid),batarg("frequencies",lng),batarg("slot_id",oid))),

 command("oahash", "probe", OAHASHprobe_single, false, "Probe the `key`-s in the hash table. For a matched key, return its OID in the 'key' column and the slot ID in the hash table", args(2,7, batarg("PRB_oid",oid),batarg("HSH_slotid",oid),batargany("PRB_key",1),batargany("HSH_ht",1),batarg("frequency",lng),arg("single",bit),arg("semantics",bit))),
 command("oahash", "probe", OAHASHprobe, false, "Probe the `key` in the hash table. For a matched key, return its OID in the 'key' column and the slot ID in the hash table", args(2,6, batarg("PRB_oid",oid),batarg("HSH_slotid",oid),batargany("PRB_key",1),batargany("HSH_ht",1),arg("single",bit),arg("semantics",bit))),

 command("oahash", "nprobe", OAHASHnprobe_single, false, "Probe the `key`-s in the hash table. For a not-matched key, return its OID in the 'key' column and the slot ID in the hash table", args(2,7, batarg("PRB_oid",oid),batarg("HSH_slotid",oid),batargany("PRB_key",1),batargany("HSH_ht",1),batarg("frequency",lng),arg("single",bit),arg("semantics",bit))),
 command("oahash", "nprobe", OAHASHnprobe, false, "Probe the `key` in the hash table. For a not-matched key, return its OID in the 'key' column and the slot ID in the hash table", args(2,6, batarg("PRB_oid",oid),batarg("HSH_slotid",oid),batargany("PRB_key",1),batargany("HSH_ht",1),arg("single",bit),arg("semantics",bit))),

 command("oahash", "oprobe", OAHASHoprobe_single, false, "Probe the `key`-s in the hash table. For a matched key, return its OID in the 'key' column and the slot ID in the hash table", args(3,8, batarg("PRB_oid",oid),batarg("HSH_slotid",oid),batarg("PRB_mark",bit),batargany("PRB_key",1),batargany("HSH_ht",1),batarg("frequency",lng),arg("single",bit),arg("semantics",bit))),
 command("oahash", "oprobe", OAHASHoprobe, false, "Probe the `key`-s in the hash table. For a matched key, return its OID in the 'key' column and the slot ID in the hash table", args(3,7, batarg("PRB_oid",oid),batarg("HSH_slotid",oid),batarg("PRB_mark",bit),batargany("PRB_key",1),batargany("HSH_ht",1),arg("single",bit),arg("semantics",bit))),

 command("oahash", "mprobe", OAHASHmprobe_single, false, "Probe the `key`-s in the hash table. For a matched key, return its OID in the 'key' column and the slot ID in the hash table", args(3,9, batarg("PRB_oid",oid),batarg("HSH_slotid",oid),batarg("PRB_matched",bit),batargany("PRB_key",1),batargany("HSH_ht",1),batarg("frequency",lng),arg("single",bit),arg("semantics",bit),arg("match_nulls",bit))),
 command("oahash", "mprobe", OAHASHmprobe, false, "Probe the `key`-s in the hash table. For a matched key, return its OID in the 'key' column and the slot ID in the hash table", args(3,8, batarg("PRB_oid",oid),batarg("HSH_slotid",oid),batarg("PRB_matched",bit),batargany("PRB_key",1),batargany("HSH_ht",1),arg("single",bit),arg("semantics",bit),arg("match_nulls",bit))),

 command("oahash", "combined_probe", OAHASHprobe_cmbd_single, false, "Probe the selected `key`-s in the hash table. For a matched item, return its OID in the 'key' column and the slot ID in the hash table", args(2,9, batarg("PRB_oid",oid),batarg("HSH_slotid",oid),batargany("PRB_key",1),batarg("PRB_selected",oid),batarg("HSH_pgids",oid),batargany("HSH_ht",1),batarg("frequency",lng),arg("single",bit),arg("semantics",bit))),
 command("oahash", "combined_probe", OAHASHprobe_cmbd, false, "Probe the selected `key`-s in the hash table. For a matched item, return its OID in the 'key' column and the slot ID in the hash table", args(2,8, batarg("PRB_oid",oid),batarg("HSH_slotid",oid),batargany("PRB_key",1),batarg("PRB_selected",oid),batarg("HSH_pgids",oid),batargany("HSH_ht",1),arg("single",bit),arg("semantics",bit))),

 command("oahash", "combined_oprobe", OAHASHoprobe_cmbd_single, false, "Probe the selected `key`-s in the hash table. For a matched item, return its OID in the 'key' column and the slot ID in the hash table", args(3,10, batarg("PRB_oid",oid),batarg("HSH_slotid",oid),batarg("PRB_mark",bit),batargany("PRB_key",1),batarg("PRB_selected",oid),batarg("HSH_pgids",oid),batargany("HSH_ht",1),batarg("frequency",lng),arg("single",bit),arg("semantics",bit))),
 command("oahash", "combined_oprobe", OAHASHoprobe_cmbd, false, "Probe the selected `key`-s in the hash table. For a matched item, return its OID in the 'key' column and the slot ID in the hash table", args(3,9, batarg("PRB_oid",oid),batarg("HSH_slotid",oid),batarg("PRB_mark",bit),batargany("PRB_key",1),batarg("PRB_selected",oid),batarg("HSH_pgids",oid),batargany("HSH_ht",1),arg("single",bit),arg("semantics",bit))),

 command("oahash", "combined_mprobe", OAHASHmprobe_cmbd_single, false, "Probe the selected `key`-s pairs in the hash table. For a matched item, return its OID in the 'key' column and the slot ID in the hash table", args(3,10, batarg("PRB_oid",oid),batarg("HSH_slotid",oid),batarg("PRB_matched",bit),batargany("PRB_key",1),batarg("PRB_selected",oid),batarg("HSH_pgids",oid),batargany("HSH_ht",1),batarg("frequency",lng),arg("single",bit),arg("semantics",bit))),
 command("oahash", "combined_mprobe", OAHASHmprobe_cmbd, false, "Probe the selected `key`-s in the hash table. For a matched item, return its OID in the 'key' column and the slot ID in the hash table", args(3,9, batarg("PRB_oid",oid),batarg("HSH_slotid",oid),batarg("PRB_matched",bit),batargany("PRB_key",1),batarg("PRB_selected",oid),batarg("HSH_pgids",oid),batargany("HSH_ht",1),arg("single",bit),arg("semantics",bit))),

 command("fhash", "probe", FHASHprobe, false, "Probe the `key` in the hash table. For a matched key, return its OID in the 'key' column and the slot ID in the hash table", args(2,6, batarg("PRB_oid",oid),batarg("HSH_slotid",oid),batargany("PRB_key",1),batargany("HSH_ht",1),arg("single",bit),arg("semantics",bit))),

 pattern("oahash", "expand", OAHASHexpand, false, "Expand the probe-side OIDs according to their matching hash-side GIDs and frequencies. If 'leftouter' is true, include the not matched OIDs", args(1,5,batarg("expanded",oid),batarg("prb_oids",oid),batarg("hsh_gids",oid),batarg("frequency",lng),arg("leftouter",bit))),
 pattern("oahash", "expand", OAHASHexpand3, false, "Expand the probe-side OIDs, hash-side GIDs and the marks where NULL matches all", args(3,8,batarg("expdprb",oid),batarg("expdhsh",oid),batarg("expdmrk",bit),batarg("prb_oid",oid),batarg("hsh_gid",oid),batarg("mrk",bit),batarg("hp_pos",any),batarg("frequency",lng))),

 command("oahash", "expand_cartesian", OAHASHexpand_cart, false, "Duplicate each value in 'col' the number of times as the count of 'rowrepeat'. For a left/right-outer join, if 'rowrepeat' is empty, output the values in 'col' once.", args(1,4, batarg("expanded",oid),batargany("col",1),batargany("rowrepeat",2),arg("left_outer",bit))),

 command("oahash", "explode", OAHASHexplode, false, "Explode the result vector 'frequency' times and return payload heap slot ids. If 'left_outer' is true, fill the not 'selected' slot with oid_nil", args(1,5, batarg("fetched",oid),batarg("slotid",oid),batarg("frequency",lng),batargany("hash_sink",2),arg("left_outer",bit))),

 command("oahash", "explode_cartesian", OAHASHexplode_cart, false, "Duplicate the whole 'col' the number of times as the count of 'setrepeat'.  For a left/right-ourter join, if 'col' is empty, output NULLs.", args(1,4, batarg("fetched",oid),batargany("col",1),batarg("setrepeat",2),arg("left_outer",bit))),

 command("oahash", "explode_unmatched", OAHASHexplode_unmatched, false, "Expand the count of 'unmatched' with 'frequency'.  Returns the count in a VOID BAT.", args(1,4, batarg("",oid),batargany("ht_sink",1),batarg("unmatched",oid),batarg("frequency",lng))),
 command("oahash", "select_unmatched", OAHASHselect_unmatched, false, "Select unmatched rows, if cnt == 0 return all.", args(1,3, batarg("",oid),batarg("slice",bit),arg("cnt",lng))),


 command("oahash", "no_slices", OAHASHno_slices, false, "Get the number of slices for this hashtable.", args(1,2, arg("slices",int),batargany("ht_sink",1))),
 command("oahash", "nth_slice", OAHASHnth_slice, false, "Get the nth slice of this hashtable.", args(1,3, batarg("slice",oid),batargany("ht_sink",1),arg("slice_nr",int))),
 command("oahash", "empty", OAHASHempty, false, "Hash empty.", args(1,2, arg("empty", bit), batargany("hash", 1))),

 pattern("oahash", "hash", OAHASHhash, false, "Compute hash.", args(1,2, arg("hash", lng), argany("in",1))),
 pattern("batoahash", "hash", OAHASHhash, false, "Compute hash.", args(1,2, batarg("hash", lng), batargany("in",1))),

 command("ialgebra", "matched", OAHASHmatched, true, "Mark matched rows, only return rows matched rows on first match.", args(1,3, batarg("matched_once", oid), batarg("matched", bit), batarg("rows", oid))),

 command("ialgebra", "matched", OAHASHmark_nils, true, "Mark rows (nil no value, 1 nil, 0 rest), return rows.", args(1,4, batarg("dummy", oid), batarg("matched", bit), batarg("isnil", bit), batarg("rows", oid))),

 { .imp=NULL }
};
#include "mal_import.h"
#ifdef _MSC_VER
#undef read
#pragma section(".CRT$XCU",read)
#endif
LIB_STARTUP_FUNC(init_oa_hash_mal)
{ mal_module("oa_hash", NULL, oa_hash_init_funcs); }
