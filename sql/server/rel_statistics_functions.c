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
#include "rel_statistics.h"
#include "mtime.h"

sql_hash *sql_functions_lookup = NULL;

static void
sql_add_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data, *second = l->h->next->data;
	atom *lmax, *rmax, *lmin, *rmin, *res1 = NULL, *res2 = NULL;
	str msg1 = NULL, msg2 = NULL;
	prop *est;

	if ((lmax = find_prop_and_get(first->p, PROP_MAX)) && (rmax = find_prop_and_get(second->p, PROP_MAX)) &&
		(lmin = find_prop_and_get(first->p, PROP_MIN)) && (rmin = find_prop_and_get(second->p, PROP_MIN))) {
		sql_subfunc *f = (sql_subfunc *)e->f;

		if (strcmp(f->func->mod, "calc") == 0) {
			res1 = atom_add(sql->sa, atom_copy(sql->sa, lmax), atom_copy(sql->sa, rmax));
			res2 = atom_add(sql->sa, atom_copy(sql->sa, lmin), atom_copy(sql->sa, rmin));
		} else {
			sql_subtype tp;

			assert(strcmp(f->func->mod, "mtime") == 0);
			if (strcmp(f->func->imp, "date_add_msec_interval") == 0) {
				date sub1, sub2;

				if (!(msg1 = date_add_msec_interval(&sub1, (date)lmax->data.val.ival, rmax->data.val.lval)) &&
					!(msg2 = date_add_msec_interval(&sub2, (date)lmin->data.val.ival, rmin->data.val.lval))) {
					sql_find_subtype(&tp, "date", 0, 0);
					res1 = atom_general_ptr(sql->sa, &tp, &sub1);
					res2 = atom_general_ptr(sql->sa, &tp, &sub2);
				}
			} else if (strcmp(f->func->imp, "addmonths") == 0) {
				date sub1, sub2;

				if (!(msg1 = date_addmonths(&sub1, (date)lmax->data.val.ival, rmax->data.val.ival)) &&
					!(msg2 = date_addmonths(&sub2, (date)lmin->data.val.ival, rmin->data.val.ival))) {
					sql_find_subtype(&tp, "date", 0, 0);
					res1 = atom_general_ptr(sql->sa, &tp, &sub1);
					res2 = atom_general_ptr(sql->sa, &tp, &sub2);
				}
			} else if (strcmp(f->func->imp, "time_add_msec_interval") == 0) {
				daytime v1 = (daytime)lmax->data.val.lval, v2 = (daytime)lmin->data.val.lval,
						sub1 = time_add_msec_interval(v1, rmax->data.val.lval),
						sub2 = time_add_msec_interval(v2, rmin->data.val.lval);

				if (sub1 >= v1 && sub2 >= v2) { /* look for overflows */
					sql_find_subtype(&tp, "time", 0, 0);
					res1 = atom_general_ptr(sql->sa, &tp, &sub1);
					res2 = atom_general_ptr(sql->sa, &tp, &sub2);
				}
			} else if (strcmp(f->func->imp, "timestamp_add_msec_interval") == 0) {
				timestamp sub1, sub2;

				if (!(msg1 = timestamp_add_msec_interval(&sub1, (timestamp)lmax->data.val.lval, rmax->data.val.lval)) &&
					!(msg2 = timestamp_add_msec_interval(&sub2, (timestamp)lmin->data.val.lval, rmin->data.val.lval))) {
					sql_find_subtype(&tp, "timestamp", 0, 0);
					res1 = atom_general_ptr(sql->sa, &tp, &sub1);
					res2 = atom_general_ptr(sql->sa, &tp, &sub2);
				}
			} else if (strcmp(f->func->imp, "timestamp_add_month_interval") == 0) {
				timestamp sub1, sub2;

				if (!(msg1 = timestamp_add_month_interval(&sub1, (timestamp)lmax->data.val.lval, rmax->data.val.ival)) &&
					!(msg2 = timestamp_add_month_interval(&sub2, (timestamp)lmin->data.val.lval, rmin->data.val.ival))) {
					sql_find_subtype(&tp, "timestamp", 0, 0);
					res1 = atom_general_ptr(sql->sa, &tp, &sub1);
					res2 = atom_general_ptr(sql->sa, &tp, &sub2);
				}
			}
		}

		if (res1 && res2) { /* if the min/max pair overflows, then don't propagate */
			if (atom_cmp(res1, res2) > 0) {
				set_minmax_property(sql, e, PROP_MAX, res1);
				set_minmax_property(sql, e, PROP_MIN, res2);
			} else {
				set_minmax_property(sql, e, PROP_MAX, res2);
				set_minmax_property(sql, e, PROP_MIN, res1);
			}
		}
	}
	/* propagate estimate */
	if (!exp_is_atom(first) && exp_is_atom(second) && (est = find_prop(first->p, PROP_NUNIQUES))) {
		prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
		p->value.dval = est->value.dval;
	} else if (exp_is_atom(first) && !exp_is_atom(second) && (est = find_prop(second->p, PROP_NUNIQUES))) {
		prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
		p->value.dval = est->value.dval;
	}
}

static void
sql_sub_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data, *second = l->h->next->data;
	atom *lmax, *rmax, *lmin, *rmin, *res1 = NULL, *res2 = NULL;
	prop *est;

	if ((lmax = find_prop_and_get(first->p, PROP_MAX)) && (rmax = find_prop_and_get(second->p, PROP_MAX)) &&
		(lmin = find_prop_and_get(first->p, PROP_MIN)) && (rmin = find_prop_and_get(second->p, PROP_MIN))) {
		sql_subfunc *f = (sql_subfunc *)e->f;
		str msg1 = NULL, msg2 = NULL;

		if (strcmp(f->func->mod, "calc") == 0) {
			res1 = atom_sub(sql->sa, atom_copy(sql->sa, lmax), atom_copy(sql->sa, rmin));
			res2 = atom_sub(sql->sa, atom_copy(sql->sa, lmin), atom_copy(sql->sa, rmax));
		} else {
			sql_subtype tp;

			assert(strcmp(f->func->mod, "mtime") == 0);
			if (strcmp(f->func->imp, "diff") == 0) {
				sql_subtype *t1 = exp_subtype(first);

				switch (t1->type->eclass) {
				case EC_DATE: {
					res1 = atom_int(sql->sa, exp_subtype(e), date_diff_imp((date)lmax->data.val.ival, (date)rmin->data.val.ival));
					res2 = atom_int(sql->sa, exp_subtype(e), date_diff_imp((date)lmin->data.val.ival, (date)rmax->data.val.ival));
				} break;
				case EC_TIME: {
					res1 = atom_int(sql->sa, exp_subtype(e), daytime_diff((daytime)lmax->data.val.lval, (daytime)rmin->data.val.lval));
					res2 = atom_int(sql->sa, exp_subtype(e), daytime_diff((daytime)lmin->data.val.lval, (daytime)rmax->data.val.lval));
				} break;
				case EC_TIMESTAMP: {
					res1 = atom_int(sql->sa, exp_subtype(e), timestamp_diff_msec((timestamp)lmax->data.val.lval, (timestamp)rmin->data.val.lval));
					res2 = atom_int(sql->sa, exp_subtype(e), timestamp_diff_msec((timestamp)lmin->data.val.lval, (timestamp)rmax->data.val.lval));
				} break;
				default:
					break;
				}
			} else if (strcmp(f->func->imp, "date_sub_msec_interval") == 0) {
				date sub1, sub2;

				if (!(msg1 = date_sub_msec_interval(&sub1, (date)lmax->data.val.ival, rmin->data.val.lval)) &&
					!(msg2 = date_sub_msec_interval(&sub2, (date)lmin->data.val.ival, rmax->data.val.lval))) {
					sql_find_subtype(&tp, "date", 0, 0);
					res1 = atom_general_ptr(sql->sa, &tp, &sub1);
					res2 = atom_general_ptr(sql->sa, &tp, &sub2);
				}
			} else if (strcmp(f->func->imp, "date_sub_month_interval") == 0) {
				date sub1, sub2;

				if (!(msg1 = date_submonths(&sub1, (date)lmax->data.val.ival, rmin->data.val.ival)) &&
					!(msg2 = date_submonths(&sub2, (date)lmin->data.val.ival, rmax->data.val.ival))) {
					sql_find_subtype(&tp, "date", 0, 0);
					res1 = atom_general_ptr(sql->sa, &tp, &sub1);
					res2 = atom_general_ptr(sql->sa, &tp, &sub2);
				}
			} else if (strcmp(f->func->imp, "time_sub_msec_interval") == 0) {
				daytime v1 = (daytime)lmax->data.val.lval, v2 = (daytime)lmin->data.val.lval,
						sub1 = time_sub_msec_interval(v1, rmin->data.val.lval),
						sub2 = time_sub_msec_interval(v2, rmax->data.val.lval);

				if (sub1 <= v1 && sub2 <= v2) { /* look for overflows */
					sql_find_subtype(&tp, "time", 0, 0);
					res1 = atom_general_ptr(sql->sa, &tp, &sub1);
					res2 = atom_general_ptr(sql->sa, &tp, &sub2);
				}
			} else if (strcmp(f->func->imp, "timestamp_sub_msec_interval") == 0) {
				timestamp sub1, sub2;

				if (!(msg1 = timestamp_sub_msec_interval(&sub1, (timestamp)lmax->data.val.lval, rmin->data.val.lval)) &&
					!(msg2 = timestamp_sub_msec_interval(&sub2, (timestamp)lmin->data.val.lval, rmax->data.val.lval))) {
					sql_find_subtype(&tp, "timestamp", 0, 0);
					res1 = atom_general_ptr(sql->sa, &tp, &sub1);
					res2 = atom_general_ptr(sql->sa, &tp, &sub2);
				}
			} else if (strcmp(f->func->imp, "timestamp_sub_month_interval") == 0) {
				timestamp sub1, sub2;

				if (!(msg1 = timestamp_sub_month_interval(&sub1, (timestamp)lmax->data.val.lval, rmin->data.val.ival)) &&
					!(msg2 = timestamp_sub_month_interval(&sub2, (timestamp)lmin->data.val.lval, rmax->data.val.ival))) {
					sql_find_subtype(&tp, "timestamp", 0, 0);
					res1 = atom_general_ptr(sql->sa, &tp, &sub1);
					res2 = atom_general_ptr(sql->sa, &tp, &sub2);
				}
			}
		}

		if (res1 && res2) { /* if the min/max pair overflows, then don't propagate */
			if (atom_cmp(res1, res2) > 0) {
				set_minmax_property(sql, e, PROP_MAX, res1);
				set_minmax_property(sql, e, PROP_MIN, res2);
			} else {
				set_minmax_property(sql, e, PROP_MAX, res2);
				set_minmax_property(sql, e, PROP_MIN, res1);
			}
		}
	}
	/* propagate estimate */
	if (!exp_is_atom(first) && exp_is_atom(second) && (est = find_prop(first->p, PROP_NUNIQUES))) {
		prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
		p->value.dval = est->value.dval;
	} else if (exp_is_atom(first) && !exp_is_atom(second) && (est = find_prop(second->p, PROP_NUNIQUES))) {
		prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
		p->value.dval = est->value.dval;
	}
}

static void
sql_mul_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data, *second = l->h->next->data;
	atom *lmax, *rmax, *lmin, *rmin;

	if ((lmax = find_prop_and_get(first->p, PROP_MAX)) && (rmax = find_prop_and_get(second->p, PROP_MAX)) &&
		(lmin = find_prop_and_get(first->p, PROP_MIN)) && (rmin = find_prop_and_get(second->p, PROP_MIN))) {
		atom *res1 = atom_mul(sql->sa, atom_copy(sql->sa, lmax), atom_copy(sql->sa, rmax));
		atom *res2 = atom_mul(sql->sa, atom_copy(sql->sa, lmin), atom_copy(sql->sa, rmin));

		if (res1 && res2) { /* if the min/max pair overflows, then don't propagate */
			atom *zero1 = atom_zero_value(sql->sa, &(lmax->tpe)), *zero2 = atom_zero_value(sql->sa, &(rmax->tpe));
			int cmp1 = atom_cmp(lmax, zero1), cmp2 = atom_cmp(lmin, zero1), cmp3 = atom_cmp(rmin, zero2), cmp4 = atom_cmp(rmax, zero2);

			if (cmp1 >= 0 && cmp2 >= 0 && cmp3 >= 0 && cmp4 >= 0) { /* if all positive then propagate */
				set_minmax_property(sql, e, PROP_MAX, res1);
				set_minmax_property(sql, e, PROP_MIN, res2);
			} else if (cmp1 < 0 && cmp2 < 0 && cmp3 < 0 && cmp4 < 0) { /* if all negative propagate by swapping min and max */
				set_minmax_property(sql, e, PROP_MAX, res2);
				set_minmax_property(sql, e, PROP_MIN, res1);
			}
		}
	}
}

static void
sql_div_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data, *second = l->h->next->data;
	atom *lmax, *rmax, *lmin, *rmin;
	bool isint = false;
	if ((lmax = find_prop_and_get(first->p, PROP_MAX)) && (rmax = find_prop_and_get(second->p, PROP_MAX)) &&
		(lmin = find_prop_and_get(first->p, PROP_MIN)) && (rmin = find_prop_and_get(second->p, PROP_MIN))) {
		atom *res1 = atom_div(sql->sa, atom_copy(sql->sa, lmax), atom_copy(sql->sa, rmin));
		atom *res2 = atom_div(sql->sa, atom_copy(sql->sa, lmin), atom_copy(sql->sa, rmax));

		if (res1 && res2) { /* on div by zero don't propagate */
			isint = lmax->tpe.type->eclass == EC_NUM;
			atom *zero1 = atom_zero_value(sql->sa, &(lmax->tpe)), *zero2 = atom_zero_value(sql->sa, &(rmax->tpe));
			int cmp1 = atom_cmp(lmax, zero1), cmp2 = atom_cmp(lmin, zero1), cmp3 = atom_cmp(rmin, zero2), cmp4 = atom_cmp(rmax, zero2);

			if (cmp1 >= 0 && cmp2 >= 0 && cmp3 >= 0 && cmp4 >= 0) { /* if all positive then propagate */
				set_minmax_property(sql, e, PROP_MAX, res1);
				set_minmax_property(sql, e, PROP_MIN, res2);
				if (isint && !find_prop(e->p, PROP_NUNIQUES)) {
					prop *np = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
					atom *nuniques = atom_sub(sql->sa, res1, res2);
					np->value.dval = (dbl) atom_get_int(nuniques);
					if (np->value.dval <= 1.0)
						np->value.dval = 1;
				}
			} else if (cmp1 < 0 && cmp2 < 0 && cmp3 < 0 && cmp4 < 0) { /* if all negative propagate by swapping min and max */
				set_minmax_property(sql, e, PROP_MAX, res2);
				set_minmax_property(sql, e, PROP_MIN, res1);
				if (isint && !find_prop(e->p, PROP_NUNIQUES)) {
					prop *np = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
					atom *nuniques = atom_sub(sql->sa, res1, res2);
					np->value.dval = (dbl) atom_get_int(nuniques);
					if (np->value.dval <= 1.0)
						np->value.dval = 1;
				}
			}
		}
	}
}

static void
sql_extend_min_max(mvc *sql, sql_exp *e, sql_exp *first, sql_exp *second)
{
	atom *lval, *rval;

	if ((lval = find_prop_and_get(first->p, PROP_MAX)) && (rval = find_prop_and_get(second->p, PROP_MAX)))
		set_minmax_property(sql, e, PROP_MAX, atom_cmp(lval, rval) > 0 ? lval : rval);
	if ((lval = find_prop_and_get(first->p, PROP_MIN)) && (rval = find_prop_and_get(second->p, PROP_MIN)))
		set_minmax_property(sql, e, PROP_MIN, atom_cmp(lval, rval) > 0 ? rval : lval);
}

static void
sql_least_greatest_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_extend_min_max(sql, e, l->h->data, l->h->next->data);
}

static void
sql_propagate_statistics(mvc *sql, sql_exp *e)
{
	/* for now just single inputs */
	list *l = e->l;
	if (list_empty(l) || list_length(l) > 1)
		return ;
	sql_exp *ie = l->h->data;
	prop *p = find_prop(ie->p, PROP_NUNIQUES);
	if (p && !find_prop(e->p, PROP_NUNIQUES)) {
		prop *np = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
		np->value.dval = p->value.dval;
	}
	p = find_prop(ie->p, PROP_MIN);
	if (p && !find_prop(e->p, PROP_MIN))
		set_minmax_property(sql, e, PROP_MIN, p->value.pval);
	p = find_prop(ie->p, PROP_MAX);
	if (p && !find_prop(e->p, PROP_MAX))
		set_minmax_property(sql, e, PROP_MAX, p->value.pval);
}

static void
sql_ifthenelse_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	int len = list_length(l);
	sql_exp *first = l->h->next->data;
	atom *curmin = NULL, *curmax = NULL, *lval;
	unsigned int i = 0;

	assert(list_length(l) >= 2);
	if ((lval = find_prop_and_get(first->p, PROP_MAX)))
		curmax = lval;
	if ((lval = find_prop_and_get(first->p, PROP_MIN)))
		curmin = lval;
	for (node *n = l->h->next->next ; n && curmin && curmax ; n = n->next) {
		if ((i & 1) || n == l->t) { /* the last expression, ie the result, must be included */
			sql_exp *next = n->data;
			if ((lval = find_prop_and_get(next->p, PROP_MAX))) {
				curmax = atom_cmp(lval, curmax) > 0 ? lval : curmax;
			} else {
				curmax = NULL;
			}
			if ((lval = find_prop_and_get(next->p, PROP_MIN))) {
				curmin = atom_cmp(lval, curmin) > 0 ? curmin : lval;
			} else {
				curmin = NULL;
			}
		}
		i++;
	}

	if (curmin && curmax) {
		set_minmax_property(sql, e, PROP_MAX, curmax);
		set_minmax_property(sql, e, PROP_MIN, curmin);
	}
	if (!find_prop(e->p, PROP_NUNIQUES)) { /* TODO change into sum of nuniques of the cases */
		prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
		p->value.dval = len-1;
	}
}

static void
sql_casewhen_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	int len = list_length(l);
	sql_exp *first = (len>=3) ? l->h->next->next->data : NULL;
	atom *curmin = NULL, *curmax = NULL, *lval;
	unsigned int i = 0;

	assert(list_length(l) >= 3);
	if (first && (lval = find_prop_and_get(first->p, PROP_MAX)))
		curmax = lval;
	if (first && (lval = find_prop_and_get(first->p, PROP_MIN)))
		curmin = lval;
	if (len >= 3) {
		for (node *n = l->h->next->next->next ; n && curmin && curmax ; n = n->next) {
			if ((i & 1) || n == l->t) { /* the last expression, ie the result, must be included */
				sql_exp *next = n->data;
				if ((lval = find_prop_and_get(next->p, PROP_MAX))) {
					curmax = atom_cmp(lval, curmax) > 0 ? lval : curmax;
				} else {
					curmax = NULL;
				}
				if ((lval = find_prop_and_get(next->p, PROP_MIN))) {
					curmin = atom_cmp(lval, curmin) > 0 ? curmin : lval;
				} else {
					curmin = NULL;
				}
			}
			i++;
		}
	}

	if (curmin && curmax) {
		set_minmax_property(sql, e, PROP_MAX, curmax);
		set_minmax_property(sql, e, PROP_MIN, curmin);
	}
	if (!find_prop(e->p, PROP_NUNIQUES)) { /* TODO change into sum of nuniques of the cases */
		prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
		p->value.dval = len-1;
	}
}

static void
sql_case_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	int len = list_length(l);
	sql_exp *first = (len>=2) ? l->h->next->data : NULL;
	atom *curmin = NULL, *curmax = NULL, *lval;
	unsigned int i = 0;

	assert(list_length(l) >= 3);
	if (first && (lval = find_prop_and_get(first->p, PROP_MAX)))
		curmax = lval;
	if (first && (lval = find_prop_and_get(first->p, PROP_MIN)))
		curmin = lval;

	prop *p = first ? find_prop(first->p, PROP_NUNIQUES) : NULL;
	dbl nuniques = p ? p->value.dval : 1;
	if (len >= 2) {
		for (node *n = l->h->next->next ; n ; n = n->next) {
			sql_exp *next = n->data;
			if ((i & 1) || n == l->t) { /* only the result branches, not the conditions */
				if (curmax && (lval = find_prop_and_get(next->p, PROP_MAX)))
					curmax = !curmax || atom_cmp(lval, curmax) > 0 ? lval : curmax;
				else
					curmax = NULL;
				if (curmin && (lval = find_prop_and_get(next->p, PROP_MIN)))
					curmin = !curmin || atom_cmp(lval, curmin) > 0 ? curmin : lval;
				else
					curmin = 0;
				p = find_prop(next->p, PROP_NUNIQUES);
				nuniques += p ? p->value.dval : 1;
			}
			i++;
		}
	}

	if (curmin && curmax) {
		set_minmax_property(sql, e, PROP_MAX, curmax);
		set_minmax_property(sql, e, PROP_MIN, curmin);
	}
	if (!find_prop(e->p, PROP_NUNIQUES)) {
		prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
		p->value.dval = nuniques;
	}
}

static void
sql_nullif_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data;
	atom *lval;

	if ((lval = find_prop_and_get(first->p, PROP_MAX)))
		set_minmax_property(sql, e, PROP_MAX, lval);
	if ((lval = find_prop_and_get(first->p, PROP_MIN)))
		set_minmax_property(sql, e, PROP_MIN, lval);
}

static void
sql_neg_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data;
	atom *lval;
	prop *est;

	if ((lval = find_prop_and_get(first->p, PROP_MIN))) {
		atom *res = atom_copy(sql->sa, lval);
		if ((res = atom_neg(sql->sa, res)))
			set_minmax_property(sql, e, PROP_MAX, res);
	}
	if ((lval = find_prop_and_get(first->p, PROP_MAX))) {
		atom *res = atom_copy(sql->sa, lval);
		if ((res = atom_neg(sql->sa, res)))
			set_minmax_property(sql, e, PROP_MIN, res);
	}
	if ((est = find_prop(first->p, PROP_NUNIQUES))) {
		prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
		p->value.dval = est->value.dval;
	}
}

static void
sql_sign_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data;
	atom *omin, *omax;
	sql_subtype *bte = sql_fetch_localtype(TYPE_bte);
	bool properties_set = false;

	if ((omin = find_prop_and_get(first->p, PROP_MIN)) && (omax = find_prop_and_get(first->p, PROP_MAX))) {
		atom *zero1 = atom_zero_value(sql->sa, &(omin->tpe));
		int cmp1 = atom_cmp(omax, zero1), cmp2 = atom_cmp(omin, zero1);

		if (cmp1 == 0 && cmp2 == 0) {
			set_minmax_property(sql, e, PROP_MAX, atom_int(sql->sa, bte, 0));
			set_minmax_property(sql, e, PROP_MIN, atom_int(sql->sa, bte, 0));
			properties_set = true;
		} else if (cmp1 > 0 && cmp2 > 0) {
			set_minmax_property(sql, e, PROP_MAX, atom_int(sql->sa, bte, 1));
			set_minmax_property(sql, e, PROP_MIN, atom_int(sql->sa, bte, 1));
			properties_set = true;
		} else if (cmp1 < 0 && cmp2 < 0) {
			set_minmax_property(sql, e, PROP_MAX, atom_int(sql->sa, bte, -1));
			set_minmax_property(sql, e, PROP_MIN, atom_int(sql->sa, bte, -1));
			properties_set = true;
		}
	}
	if (!properties_set) {
		set_minmax_property(sql, e, PROP_MAX, atom_int(sql->sa, bte, 1));
		set_minmax_property(sql, e, PROP_MIN, atom_int(sql->sa, bte, -1));
	}
	prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
	p->value.dval = 2;
}

static void
sql_abs_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data;
	atom *omin, *omax;

	if ((omin = find_prop_and_get(first->p, PROP_MIN)) && (omax = find_prop_and_get(first->p, PROP_MAX))) {
		atom *zero = atom_zero_value(sql->sa, &(omin->tpe));
		int cmp1 = atom_cmp(omax, zero), cmp2 = atom_cmp(omin, zero);

		if (cmp1 >= 0 && cmp2 >= 0) {
			set_minmax_property(sql, e, PROP_MAX, omax);
			set_minmax_property(sql, e, PROP_MIN, omin);
		} else if (cmp1 < 0 && cmp2 < 0) {
			atom *res1 = atom_copy(sql->sa, omin), *res2 = atom_copy(sql->sa, omax);

			if ((res1 = atom_absolute(sql->sa, res1)) && (res2 = atom_absolute(sql->sa, res2))) {
				set_minmax_property(sql, e, PROP_MAX, res1);
				set_minmax_property(sql, e, PROP_MIN, res2);
			}
		} else {
			atom *res1 = atom_copy(sql->sa, omin);

			if ((res1 = atom_absolute(sql->sa, res1))) {
				set_minmax_property(sql, e, PROP_MAX, atom_cmp(res1, omax) > 0 ? res1 : omax);
				set_minmax_property(sql, e, PROP_MIN, zero);
			}
		}
	}
}

static void
sql_mod_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	if (list_length(l) != 2)
		return;
	sql_exp *d = l->t->data;

	if (exp_is_atom(d) && d->type != e_func) {
		while (d && d->type == e_convert)
			d = d->l;
		atom *a = d ? (atom*)d->l : NULL;
		if (a && !a->isnull && a->tpe.type && a->tpe.type->eclass == EC_NUM) {
			/* mod takes the sign of the dividend, so a non-zero constant
			 * divisor a produces the values -(|a|-1) .. |a|-1, not 0 .. a
			 * (#8210) */
			atom *absd = atom_absolute(sql->sa, atom_copy(sql->sa, a));
			atom *dm1 = absd ? atom_sub(sql->sa, absd, atom_int(sql->sa, &(absd->tpe), 1)) : NULL;
			atom *min = dm1 ? atom_neg(sql->sa, dm1) : NULL;

			if (dm1 && min && !atom_is_zero(absd)) {
				prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
				p->value.dval = 2 * (dbl)atom_get_int(absd) - 1;
				set_minmax_property(sql, e, PROP_MIN, min);
				set_minmax_property(sql, e, PROP_MAX, dm1);
			}
		}
	}
}

static void
sql_coalesce_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data;
	atom *curmin = NULL, *curmax = NULL, *lval;

	if ((lval = find_prop_and_get(first->p, PROP_MAX)))
		curmax = lval;
	if ((lval = find_prop_and_get(first->p, PROP_MIN)))
		curmin = lval;
	for (node *n = l->h->next ; n && curmin && curmax ; n = n->next) {
		sql_exp *next = n->data;

		if ((lval = find_prop_and_get(next->p, PROP_MAX))) {
			curmax = atom_cmp(lval, curmax) > 0 ? lval : curmax;
		} else {
			curmax = NULL;
		}
		if ((lval = find_prop_and_get(next->p, PROP_MIN))) {
			curmin = atom_cmp(lval, curmin) > 0 ? curmin : lval;
		} else {
			curmin = NULL;
		}
	}

	if (curmin && curmax) {
		set_minmax_property(sql, e, PROP_MAX, curmax);
		set_minmax_property(sql, e, PROP_MIN, curmin);
	}
}

static void
sql_century_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data;
	atom *omin, *omax;
	int nmin = -50, nmax = 1800;

	if ((omin = find_prop_and_get(first->p, PROP_MIN)) && (omax = find_prop_and_get(first->p, PROP_MAX))) {
		sql_subtype *tp = exp_subtype(first);
		if (tp->type->eclass == EC_TIMESTAMP) {
			nmin = timestamp_century((timestamp)omin->data.val.lval);
			nmax = timestamp_century((timestamp)omax->data.val.lval);
		} else if (tp->type->eclass == EC_DATE) {
			nmin = date_century((date)omin->data.val.ival);
			nmax = date_century((date)omax->data.val.ival);
		}
	}

	set_minmax_property(sql, e, PROP_MAX, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), nmax));
	set_minmax_property(sql, e, PROP_MIN, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), nmin));
}

static void
sql_decade_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data;
	atom *omin, *omax;
	int nmin = -500, nmax = 18000;

	if ((omin = find_prop_and_get(first->p, PROP_MIN)) && (omax = find_prop_and_get(first->p, PROP_MAX))) {
		sql_subtype *tp = exp_subtype(first);
		if (tp->type->eclass == EC_TIMESTAMP) {
			nmin = timestamp_decade((timestamp)omin->data.val.lval);
			nmax = timestamp_decade((timestamp)omax->data.val.lval);
		} else if (tp->type->eclass == EC_DATE) {
			nmin = date_decade((date)omin->data.val.ival);
			nmax = date_decade((date)omax->data.val.ival);
		}
	}

	set_minmax_property(sql, e, PROP_MAX, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), nmax));
	set_minmax_property(sql, e, PROP_MIN, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), nmin));
}

static void
sql_year_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data;
	atom *omin, *omax;
	int nmin = -5000, nmax = 180000;

	if ((omin = find_prop_and_get(first->p, PROP_MIN)) && (omax = find_prop_and_get(first->p, PROP_MAX))) {
		sql_subtype *tp = exp_subtype(first);
		if (tp->type->eclass == EC_TIMESTAMP) {
			nmin = timestamp_year((timestamp)omin->data.val.lval);
			nmax = timestamp_year((timestamp)omax->data.val.lval);
		} else if (tp->type->eclass == EC_DATE) {
			nmin = date_year((date)omin->data.val.ival);
			nmax = date_year((date)omax->data.val.ival);
		}
	}

	set_minmax_property(sql, e, PROP_MAX, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), nmax));
	set_minmax_property(sql, e, PROP_MIN, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), nmin));
}

static void
sql_quarter_propagate_statistics(mvc *sql, sql_exp *e)
{
	set_minmax_property(sql, e, PROP_MAX, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), 4));
	set_minmax_property(sql, e, PROP_MIN, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), 1));
	prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
	p->value.dval = 4;
}

static void
sql_month_propagate_statistics(mvc *sql, sql_exp *e)
{
	set_minmax_property(sql, e, PROP_MAX, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), 12));
	set_minmax_property(sql, e, PROP_MIN, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), 1));
	prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
	p->value.dval = 12;
}

/* day(date), day(timestamp), day(interval_day), day(interval_sec) */
static void
sql_day_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data;
	sql_subtype *tp = exp_subtype(first);
	int localtype = tp->type->eclass == EC_SEC ? TYPE_lng : TYPE_int;
	atom *omin, *omax;
	lng nmin = 1, nmax = 31; /* for timestamp and date the min/max is within those bounds */

	if ((omin = find_prop_and_get(first->p, PROP_MIN)) && (omax = find_prop_and_get(first->p, PROP_MAX))) {
		if (tp->type->eclass == EC_SEC) {
			nmin = sql_day(omin->data.val.lval);
			nmax = sql_day(omax->data.val.lval);
		} else if (tp->type->eclass == EC_MONTH) {
			nmin = omin->data.val.ival;
			nmax = omax->data.val.ival;
		}
	} else if (tp->type->eclass == EC_SEC || tp->type->eclass == EC_MONTH) {
		return;
	}

	set_minmax_property(sql, e, PROP_MAX, atom_int(sql->sa, sql_fetch_localtype(localtype), nmax));
	set_minmax_property(sql, e, PROP_MIN, atom_int(sql->sa, sql_fetch_localtype(localtype), nmin));
	prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
	p->value.dval = (dbl) (nmax - nmin + 1);
}

static void
sql_dayofyear_propagate_statistics(mvc *sql, sql_exp *e)
{
	set_minmax_property(sql, e, PROP_MAX, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), 366));
	set_minmax_property(sql, e, PROP_MIN, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), 1));
	prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
	p->value.dval = 366;
}

static void
sql_weekofyear_propagate_statistics(mvc *sql, sql_exp *e)
{
	set_minmax_property(sql, e, PROP_MAX, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), 53));
	set_minmax_property(sql, e, PROP_MIN, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), 1));
	prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
	p->value.dval = 53;
}

static void
sql_dayofweek_propagate_statistics(mvc *sql, sql_exp *e)
{
	set_minmax_property(sql, e, PROP_MAX, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), 7));
	set_minmax_property(sql, e, PROP_MIN, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), 1));
	prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
	p->value.dval = 7;
}

static void
sql_hour_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data;
	atom *omin, *omax;
	int nmin = 0, nmax = 23;
	sql_subtype *tp = exp_subtype(first);
	int localtype = tp->type->eclass == EC_SEC ? TYPE_lng : TYPE_int;

	if ((omin = find_prop_and_get(first->p, PROP_MIN)) && (omax = find_prop_and_get(first->p, PROP_MAX))) {
		if (tp->type->eclass == EC_TIME) {
			nmin = daytime_hour((daytime)omin->data.val.lval);
			nmax = daytime_hour((daytime)omax->data.val.lval);
		}
	}

	set_minmax_property(sql, e, PROP_MAX, atom_int(sql->sa, sql_fetch_localtype(localtype), nmax));
	set_minmax_property(sql, e, PROP_MIN, atom_int(sql->sa, sql_fetch_localtype(localtype), nmin));
	prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
	p->value.dval = 24;
}

static void
sql_minute_propagate_statistics(mvc *sql, sql_exp *e)
{
	set_minmax_property(sql, e, PROP_MAX, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), 59));
	set_minmax_property(sql, e, PROP_MIN, atom_int(sql->sa, sql_fetch_localtype(TYPE_int), 0));
	prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
	p->value.dval = 60;
}

static void
sql_second_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data;
	sql_subtype *tp = exp_subtype(first), tp_res;
	int nmin = 0, nmax = 59;

	if (tp->type->eclass == EC_TIMESTAMP || tp->type->eclass == EC_TIME) {
		nmax = 59999999;
		sql_find_subtype(&tp_res, "decimal", 8, 6);
	} else {
		sql_find_subtype(&tp_res, "int", 0, 0);
	}
	set_minmax_property(sql, e, PROP_MAX, atom_int(sql->sa, &tp_res, nmax));
	set_minmax_property(sql, e, PROP_MIN, atom_int(sql->sa, &tp_res, nmin));
	prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
	p->value.dval = 60;
}

static void
sql_epoch_ms_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data;
	atom *omin, *omax, *nmin = NULL, *nmax = NULL;
	sql_subtype *tp = exp_subtype(first);

	if ((omin = find_prop_and_get(first->p, PROP_MIN)) && (omax = find_prop_and_get(first->p, PROP_MAX))) {
		switch (tp->type->eclass) {
		case EC_DATE: {
			nmax = atom_int(sql->sa, sql_fetch_localtype(TYPE_lng), date_to_msec_since_epoch((date)omax->data.val.ival));
			nmin = atom_int(sql->sa, sql_fetch_localtype(TYPE_lng), date_to_msec_since_epoch((date)omin->data.val.ival));
		} break;
		case EC_TIME: {
			nmax = atom_int(sql->sa, sql_fetch_localtype(TYPE_lng), daytime_to_msec_since_epoch((daytime)omax->data.val.lval));
			nmin = atom_int(sql->sa, sql_fetch_localtype(TYPE_lng), daytime_to_msec_since_epoch((daytime)omin->data.val.lval));
		} break;
		case EC_TIMESTAMP: {
			nmax = atom_int(sql->sa, sql_fetch_localtype(TYPE_lng), timestamp_to_msec_since_epoch((timestamp)omax->data.val.lval));
			nmin = atom_int(sql->sa, sql_fetch_localtype(TYPE_lng), timestamp_to_msec_since_epoch((timestamp)omin->data.val.lval));
		} break;
		case EC_SEC: {
			nmax = atom_int(sql->sa, sql_fetch_localtype(TYPE_lng), msec_since_epoch(omax->data.val.lval));
			nmin = atom_int(sql->sa, sql_fetch_localtype(TYPE_lng), msec_since_epoch(omin->data.val.lval));
		} break;
		default:
			break;
		}
		if (nmin && nmax) {
			set_minmax_property(sql, e, PROP_MAX, nmax);
			set_minmax_property(sql, e, PROP_MIN, nmin);
		}
	}
}

static void
sql_min_max_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	if (list_empty(l))
		return;
	sql_exp *first = l->h->data;
	atom *omin, *omax;

	if ((omin = find_prop_and_get(first->p, PROP_MIN)) && (omax = find_prop_and_get(first->p, PROP_MAX))) {
		set_minmax_property(sql, e, PROP_MAX, omax);
		set_minmax_property(sql, e, PROP_MIN, omin);
	}
}

static void
sql_avg_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data;
	atom *omin, *omax;

	if ((omin = find_prop_and_get(first->p, PROP_MIN)) && (omax = find_prop_and_get(first->p, PROP_MAX))) {
		sql_subtype *etype = exp_subtype(e), *ftype = exp_subtype(first);
		if (ftype && etype->type->base.id == ftype->type->base.id) { /* average on decimals or intervals */
			set_minmax_property(sql, e, PROP_MAX, omax);
			set_minmax_property(sql, e, PROP_MIN, omin);
		} else if (ftype && etype) { /* average on integer types */
			assert(etype->type->eclass == EC_FLT);
			atom *min_cast = atom_copy(sql->sa, omin), *max_cast = atom_copy(sql->sa, omax);
			if ((min_cast = atom_cast(sql->sa, min_cast, etype)) && (max_cast = atom_cast(sql->sa, max_cast, etype))) {
				set_minmax_property(sql, e, PROP_MAX, max_cast);
				set_minmax_property(sql, e, PROP_MIN, min_cast);
			}
		}
	}
}

static void
sql_zero_or_one_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *l = e->l;
	sql_exp *first = l->h->data;
	atom *omin, *omax;

	if ((omin = find_prop_and_get(first->p, PROP_MIN)) && (omax = find_prop_and_get(first->p, PROP_MAX))) {
		set_minmax_property(sql, e, PROP_MAX, omax);
		set_minmax_property(sql, e, PROP_MIN, omin);
	}
}

static bool
rank_order_keys_nuniques(sql_exp *e, dbl *nuniques)
{
	sql_subfunc *f = e->f;
	list *args = e->l;

	if (e->type == e_func && f && !f->func->s && strcmp(f->func->base.name, "diff") == 0 && args && !list_empty(args)) {
		sql_exp *first = args->h->data;
		sql_exp *second = list_length(args) == 2 ? args->h->next->data : NULL;
		bool found = false;

		if (first && rank_order_keys_nuniques(first, nuniques))
			found = true;
		if (second) {
			prop *est = find_prop(second->p, PROP_NUNIQUES);
			if (est) {
				*nuniques *= est->value.dval;
				found = true;
			}
		}
		return found;
	}
	if (e->type != e_func) {
		prop *est = find_prop(e->p, PROP_NUNIQUES);
		if (est) {
			*nuniques *= est->value.dval;
			return true;
		}
	}
	return false;
}

static void
sql_rank_propagate_statistics(mvc *sql, sql_exp *e)
{
	/* the last argument of rank()/dense_rank() is the ORDER BY 'diff' chain */
	list *args = e->l;
	sql_exp *oe = (args && !list_empty(args)) ? args->t->data : NULL;
	dbl nuniques = 1;

	if (oe && rank_order_keys_nuniques(oe, &nuniques)) {
		prop *p = e->p = prop_create(sql->sa, PROP_NUNIQUES, e->p);
		p->value.dval = nuniques;
	}
}

static void
sql_row_number_propagate_statistics(mvc *sql, sql_exp *e)
{
	list *args = e->l;

	(void)sql;
	/* row_number() is only globally unique without PARTITION BY.  The
	 * second and third arguments are the partition/order "diff" chains;
	 * both are the false atom for OVER (). */
	if (args && list_length(args) >= 3 &&
		exp_is_false(list_fetch(args, 1)) &&
		exp_is_false(list_fetch(args, 2)))
		e->unique = true;
}

void
sql_propagate_function_uniqueness(mvc *sql, sql_exp *e)
{
	sql_subfunc *f;

	if (!e || (e->type != e_func && e->type != e_aggr) || !(f = e->f) ||
		!f->func || f->func->s)
		return;
	/* Only function properties that hold without any column statistics are
	 * propagated this early.  Add new cases here with care. */
	if (strcmp(f->func->base.name, "row_number") == 0)
		sql_row_number_propagate_statistics(sql, e);
}

static struct function_properties functions_list[] = {
	/* arithmetic functions */
	{"sql_add", &sql_add_propagate_statistics},
	{"sql_sub", &sql_sub_propagate_statistics},
	{"sql_mul", &sql_mul_propagate_statistics},
	{"sql_div", &sql_div_propagate_statistics},
	{"sql_neg", &sql_neg_propagate_statistics},
	{"sign", &sql_sign_propagate_statistics},
	{"abs", &sql_abs_propagate_statistics},
	{"mod", &sql_mod_propagate_statistics},
	{"floor", &sql_propagate_statistics}, /* keep same as outer expression */

	/* sql comparison functions */
	{"sql_min", &sql_least_greatest_propagate_statistics},
	{"sql_max", &sql_least_greatest_propagate_statistics},
	{"least", &sql_least_greatest_propagate_statistics},
	{"greatest", &sql_least_greatest_propagate_statistics},
	{"ifthenelse", &sql_ifthenelse_propagate_statistics},
	{"nullif", &sql_nullif_propagate_statistics},
	{"coalesce", &sql_coalesce_propagate_statistics},
	{"casewhen", &sql_casewhen_propagate_statistics},
	{"case", &sql_case_propagate_statistics},

	/* time functions */
	{"century", &sql_century_propagate_statistics},
	{"decade", &sql_decade_propagate_statistics},
	{"year", &sql_year_propagate_statistics},
	{"quarter", &sql_quarter_propagate_statistics},
	{"month", &sql_month_propagate_statistics},
	{"day", &sql_day_propagate_statistics},
	{"dayofyear", &sql_dayofyear_propagate_statistics},
	{"weekofyear", &sql_weekofyear_propagate_statistics},
	{"usweekofyear", &sql_weekofyear_propagate_statistics},
	{"dayofweek", &sql_dayofweek_propagate_statistics},
	{"dayofmonth", &sql_day_propagate_statistics},
	{"week", &sql_weekofyear_propagate_statistics},
	{"hour", &sql_hour_propagate_statistics},
	{"minute", &sql_minute_propagate_statistics},
	{"second", &sql_second_propagate_statistics},
	{"epoch_ms", &sql_epoch_ms_propagate_statistics},

	/* aggregates */
	{"min", &sql_min_max_propagate_statistics},
	{"max", &sql_min_max_propagate_statistics},
	{"avg", &sql_avg_propagate_statistics},
	{"zero_or_one", &sql_zero_or_one_propagate_statistics},

	/* window functions */
	{"rank", &sql_rank_propagate_statistics},
	{"dense_rank", &sql_rank_propagate_statistics},
	{"row_number", &sql_row_number_propagate_statistics},
};

void
initialize_sql_functions_lookup(allocator *sa)
{
	const int nentries = countof(functions_list);

	sql_functions_lookup = hash_new(sa, nentries, (fkeyvalue)&hash_key);
	for (int i = 0; i < nentries ; i++) {
		int key = hash_key(functions_list[i].name);

		hash_add(sql_functions_lookup, key, &(functions_list[i]));
	}
}
