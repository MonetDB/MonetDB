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
#include "store_sequence.h"
#include "sql_storage.h"

static void
sequence_lock(sql_sequence *seq)
{
	MT_lock_set(&seq->lock);
}

static void
sequence_unlock(sql_sequence *seq)
{
	MT_lock_unset(&seq->lock);
}

typedef struct store_sequence {
	sqlid seqid;
	lng cur;
	bool intrans;
} store_sequence;

void
log_store_sequence(sql_store Store, void *s)
{
	sqlstore *store = Store;
	store_sequence *seq = s;
	store->logger_api.log_tsequence(store, seq->seqid,  seq->cur);
	seq->intrans = false;
}

int
seq_hash(void *s)
{
	store_sequence *seq = s;
	return seq->seqid;
}

static void
sequence_destroy( void *dummy, store_sequence *s )
{
	(void)dummy;
	_DELETE(s);
}

void
seq_hash_destroy( sql_hash *h )
{
	if (h == NULL || h->sa)
		return ;
	for (int i = 0; i < h->size; i++) {
		sql_hash_e *e = h->buckets[i];

		while (e) {
			sql_hash_e *next = e->chain;

			sequence_destroy(NULL, e->value);
			_DELETE(e);
			e = next;
		}
	}
	_DELETE(h->buckets);
	_DELETE(h);
}

static store_sequence *
sequence_lookup( sql_hash *h, sqlid id)
{
	sql_hash_e *e = h->buckets[id & (h->size-1)];
	while(e) {
		sql_hash_e *next = e->chain;
		store_sequence *s = e->value;

		if (s->seqid == id)
			return s;
		e = next;
	}
	return NULL;
}

/* lock is held */
static store_sequence *
update_sequence(sqlstore *store, store_sequence *s)
{
	if (!s->intrans && !list_append(store->seqchanges, s))
		return NULL;
	s->intrans = true;
	return s;
}

/* lock is held */
static store_sequence *
sequence_create(sqlstore *store, sql_sequence *seq )
{
	lng val = 0;
	store_sequence *s = NULL;
	s = MNEW(store_sequence);
	if(!s)
		return NULL;

	*s = (store_sequence) {
		.seqid = seq->base.id,
		.cur = seq->start,
	};

	if (!isNew(seq) && store->logger_api.get_sequence(store, seq->base.id, &val ))
		s->cur = val;
	if (!hash_add(store->sequences, seq_hash(s), s)) {
		_DELETE(s);
		return NULL;
	}
	return s;
}

int
seq_restart(sql_store Store, sql_sequence *seq, lng start)
{
	store_sequence *s;
	sqlstore *store = Store;

	assert(!is_lng_nil(start));
	sequence_lock(seq);
	s = sequence_lookup(store->sequences, seq->base.id);

	if (!s) {
		lng val = 0;

		if (isNew(seq) || !store->logger_api.get_sequence(store, seq->base.id, &val )) {
			sequence_unlock(seq);
			return 1;
		} else {
			s = sequence_create(store, seq);
			if (!s) {
				sequence_unlock(seq);
				return 0;
			}
		}
	}
	lng ocur = s->cur;
	s->cur = start;
	if (!update_sequence(store, s)) {
		s->cur = ocur;
		sequence_unlock(seq);
		return 0;
	}
	sequence_unlock(seq);
	return 1;
}

/*
 * Overflow-safe room check for bulk sequence generation: with steps = cnt-1
 * (>= 0) and inc > 0,
 *   upward:   cur + steps*inc <= max
 *   downward: cur - steps*inc >= min
 * must hold for all cnt values of the batch to be within the bounds.  The
 * product is computed in unsigned 64-bit arithmetic with a wrap check, and
 * the bound difference is exact modulo 2^64 (hence exact whenever cur is on
 * the valid side of bound), so no lng subtraction can overflow.
 */
static bool
seq_room(lng cur, lng steps, lng inc, lng bound, bool upward)
{
	unsigned long long p, r;

	if (steps <= 0)
		return upward ? cur <= bound : cur >= bound;
	if (inc != 0 && (unsigned long long) steps >
			       ~(unsigned long long) 0 / (unsigned long long) inc)
		return false;
	p = (unsigned long long) steps * (unsigned long long) inc;
	r = upward ? (unsigned long long) bound - (unsigned long long) cur :
		     (unsigned long long) cur - (unsigned long long) bound;
	return p <= r;
}

static int
seqbulk_next_value_intern(sql_store Store, sql_sequence *seq, lng cnt, lng* dest, bool dest_array)
{
	store_sequence *s;
	sqlstore *store = Store;

	// either dest is an array of size cnt or dest is a normal pointer and cnt == 1.

	assert(dest);

	sequence_lock(seq);
	s = sequence_lookup(store->sequences, seq->base.id);
	if (!s) {
		s = sequence_create(store, seq);
		if (!s) {
			sequence_unlock(seq);
			return 0;
		}
	}

	lng min = seq->minvalue;
	lng max = seq->maxvalue;
	lng cur = s->cur;

	if (!seq->cycle) {
		if ((seq->increment > 0 && (s->cur > max || s->cur == lng_nil)) ||
		    (seq->increment < 0 && (s->cur < min || s->cur == lng_nil))) {
			sequence_unlock(seq);
			return 0;
		}
	}
	bool store_unlocked = false;
	if (seq->increment > 0) {
		lng inc = seq->increment; // new value = old value + inc;

		if (0 < cnt && !seq->cycle) {
			if (seq_room(cur, cnt - 1, inc, max, true)) {
				lng last = cur + (cnt - 1) * inc; /* <= max: no overflow */
				lng ocur = s->cur;
				/* last+inc can leave the lng range when the
				 * sequence is exhausted right after this batch;
				 * mark it with lng_nil, which the entry guard
				 * above recognises. */
				s->cur = ((unsigned long long) last +
					   (unsigned long long) inc >
					   (unsigned long long) GDK_lng_max)
						 ? lng_nil
						 : last + inc;
				if (!update_sequence(store, s)) {
					s->cur = ocur;
					sequence_unlock(seq);
					return 0;
				}
				sequence_unlock(seq);
				store_unlocked = true;
			} else {
				sequence_unlock(seq);
				return 0;
			}
		}
		if (!dest_array) {
			for(lng i = 0; i < cnt; i++) {
				dest[i] = cur;
				if ((GDK_lng_max - inc < cur) || ((cur += inc) > max)) {
					// overflow
					cur = (seq->cycle)?min:lng_nil;
				}
			}
		} else {
			dest[0] = cur;
		}
	} else { // seq->increment < 0
		lng inc = -seq->increment; // new value = old value - inc;

		if (0 < cnt && !seq->cycle) {
			if (seq_room(cur, cnt - 1, inc, min, false)) {
				lng last = cur - (cnt - 1) * inc; /* >= min: no overflow */
				lng ocur = s->cur;
				s->cur = ((unsigned long long) last -
					   (unsigned long long) inc <
					   (unsigned long long) GDK_lng_min) ?
						 lng_nil : last - inc;
				if (!update_sequence(store, s)) {
					s->cur = ocur;
					sequence_unlock(seq);
					return 0;
				}
				sequence_unlock(seq);
				store_unlocked = true;
			} else {
				sequence_unlock(seq);
				return 0;
			}
		}
		if (!dest_array) {
			for(lng i = 0; i < cnt; i++) {
				dest[i] = cur;
				if ((-GDK_lng_max + inc > cur) || ((cur -= inc)  < min)) {
					// underflow
					cur = (seq->cycle)?max:lng_nil;
				}
			}
		} else {
			dest[0] = cur;
		}
	}

	if (!store_unlocked) {
		lng ocur = s->cur;
		s->cur = cur;

		if (!update_sequence(store, s)) {
			s->cur = ocur;
			sequence_unlock(seq);
			return 0;
		}
		sequence_unlock(seq);
	}
	return 1;
}

int
seqbulk_claim_next_values(sql_store Store, sql_sequence *seq, lng cnt, lng* dest)
{
	return seqbulk_next_value_intern(Store, seq, cnt, dest, true);
}

int
seqbulk_next_value(sql_store Store, sql_sequence *seq, lng cnt, lng* dest)
{
	return seqbulk_next_value_intern(Store, seq, cnt, dest, false);
}

int
seq_next_value(sql_store store, sql_sequence *seq, lng *val)
{
	return seqbulk_next_value(store, seq, 1, val);
}

int
seq_get_value(sql_store Store, sql_sequence *seq, lng *val)
{
	store_sequence *s;
	sqlstore *store = Store;

	*val = 0;
	sequence_lock(seq);
	s = sequence_lookup(store->sequences, seq->base.id);
	if (!s) {
		s = sequence_create(store, seq);
		if (!s) {
			sequence_unlock(seq);
			return 0;
		}
	}
	*val = s->cur;
	sequence_unlock(seq);
	return 1;
}
