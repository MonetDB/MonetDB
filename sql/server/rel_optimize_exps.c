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
#include "rel_optimizer_private.h"
#include "rel_select.h"
#include "rel_exp.h"
#include "rel_rewriter.h"
#include "sql_decimal.h"

static inline int
str_ends_with(const char *s, const char *suffix)
{
	size_t slen = strlen(s), suflen = strlen(suffix);
	if (suflen > slen)
		return 1;
	return strncmp(s + slen - suflen, suffix, suflen);
}

static sql_exp * exp_simplify_math( mvc *sql, sql_exp *e, int *changes);

/* Simplify addition: a-0 = a, a - a = 0, constant folding */
static sql_exp *
simplify_sub(mvc *sql, sql_exp *e, sql_subfunc *f, list *l, int *changes)
{
	(void)f;  /* unused parameter */
	sql_exp *le = l->h->data;
	sql_exp *re = l->h->next->data;

	/* a - 0 = a */
	if (exp_is_atom(re) && exp_is_zero(re) && !has_nil(le)) {
		if (subtype_cmp(exp_subtype(e), exp_subtype(le)) != 0)
			le = exp_convert(sql, le, exp_subtype(le), exp_subtype(e));
		(*changes)++;
		if (exp_name(e))
			exp_prop_alias(sql->sa, le, e);
		return le;
	}
	/* a - a = 0 */
	if (!has_nil(le) && !has_nil(re) && exp_equal(le,re) == 0) {
		atom *a;
		sql_exp *ne;

		if (exp_subtype(le)->type->eclass == EC_NUM) {
			a = atom_int(sql->sa, exp_subtype(le), 0);
		} else if (exp_subtype(le)->type->eclass == EC_FLT) {
			a = atom_float(sql->sa, exp_subtype(le), 0);
		} else {
			return e;
		}
		ne = exp_atom(sql->sa, a);
		if (subtype_cmp(exp_subtype(e), exp_subtype(ne)) != 0)
			ne = exp_convert(sql, ne, exp_subtype(ne), exp_subtype(e));
		(*changes)++;
		if (exp_name(e))
			exp_prop_alias(sql->sa, ne, e);
		return ne;
	}
	/* constant folding */
	if (exp_is_atom(le) && exp_is_atom(re)) {
		atom *la = exp_flatten(sql, true, le);
		atom *ra = exp_flatten(sql, true, re);

		if (la && ra) {
			atom *a = atom_sub(sql->sa, la, ra);

			if (a) {
				sql_exp *ne = exp_atom(sql->sa, a);
				if (subtype_cmp(exp_subtype(e), exp_subtype(ne)) != 0)
					ne = exp_convert(sql, ne, exp_subtype(ne), exp_subtype(e));
				(*changes)++;
				if (exp_name(e))
					exp_prop_alias(sql->sa, ne, e);
				return ne;
			}
		}
	}
	/* bring out the constants */
	if (is_func(le->type)) {
		list *ll = le->l;
		sql_subfunc *f = le->f;
		if (!f->func->s && !strcmp(f->func->base.name, "sql_add") && list_length(ll) == 2) {
			sql_exp *lle = ll->h->data;
			sql_exp *lre = ll->h->next->data;
			/* (x+a)-a = x is only valid when the cancelled term cannot
			 * be NULL: with a NULL, (x+a)-a is NULL, not x (#8198) */
			if (exp_equal(re, lre) == 0 && !has_nil(lre)) {
				if (subtype_cmp(exp_subtype(e), exp_subtype(lle)) != 0)
					lle = exp_convert(sql, lle, exp_subtype(lle), exp_subtype(e));
				if (exp_name(e))
					exp_prop_alias(sql->sa, lle, e);
				(*changes)++;
				return lle;
			}
			if (exp_is_atom(lle) && exp_is_atom(lre))
				return e;
			if (!exp_is_atom(re) && exp_is_atom(lre)) {
				/* (x+c1)-y -> (x-y) + c1 */
				ll->h->next->data = re;
				l->h->next->data = lre;
				le->f = e->f;
				e->f = f;
				if (!(l->h->data = exp_simplify_math(sql, le, changes)))
					return NULL;
				(*changes)++;
				return e;
			}
			if (exp_is_atom(re) && exp_is_atom(lre)) {
				/* (x+c1)-c2 -> (c1-c2) + x */
				ll->h->data = lre;
				ll->h->next->data = re;
				l->h->next->data = lle;
				le->f = e->f;
				e->f = f;
				if (!(l->h->data = exp_simplify_math(sql, le, changes)))
					return NULL;
				(*changes)++;
				return e;
			}
		}
	}
	return e;
}

/* Simplify addition: 0+a = a, a+0 = a, constant folding */
static sql_exp *
simplify_add(mvc *sql, sql_exp *e, sql_subfunc *f, list *l, int *changes)
{
	(void)f;  /* unused parameter */
	sql_exp *le = l->h->data;
	sql_exp *re = l->h->next->data;

	/* 0 + a = a */
	if (exp_is_atom(le) && exp_is_zero(le)) {
		if (subtype_cmp(exp_subtype(e), exp_subtype(re)) != 0)
			re = exp_convert(sql, re, exp_subtype(re), exp_subtype(e));
		(*changes)++;
		if (exp_name(e))
			exp_prop_alias(sql->sa, re, e);
		return re;
	}
	/* a + 0 = a */
	if (exp_is_atom(re) && exp_is_zero(re)) {
		if (subtype_cmp(exp_subtype(e), exp_subtype(le)) != 0)
			le = exp_convert(sql, le, exp_subtype(le), exp_subtype(e));
		(*changes)++;
		if (exp_name(e))
			exp_prop_alias(sql->sa, le, e);
		return le;
	}
	/* constant folding */
	if (exp_is_atom(le) && exp_is_atom(re)) {
		atom *la = exp_flatten(sql, true, le);
		atom *ra = exp_flatten(sql, true, re);

		if (la && ra) {
			atom *a = atom_add(sql->sa, la, ra);

			if (a) {
				sql_exp *ne = exp_atom(sql->sa, a);
				if (subtype_cmp(exp_subtype(e), exp_subtype(ne)) != 0)
					ne = exp_convert(sql, ne, exp_subtype(ne), exp_subtype(e));
				(*changes)++;
				if (exp_name(e))
					exp_prop_alias(sql->sa, ne, e);
				return ne;
			}
		}
	}
	/* bring out the constants */
	if (is_func(le->type)) {
		list *ll = le->l;
		sql_subfunc *f = le->f;
		if (!f->func->s && !strcmp(f->func->base.name, "sql_add") && list_length(ll) == 2) {
			sql_exp *lle = ll->h->data;
			sql_exp *lre = ll->h->next->data;

			if (exp_is_atom(lle) && exp_is_atom(lre))
				return e;
			if (!exp_is_atom(re) && exp_is_atom(lre)) {
				/* (x+c1)+y -> (x+y) + c1 */
				ll->h->next->data = re;
				l->h->next->data = lre;
				if (!(l->h->data = exp_simplify_math(sql, le, changes)))
					return NULL;
				(*changes)++;
				return e;
			}
			if (exp_is_atom(re) && exp_is_atom(lre)) {
				/* (x+c1)+c2 -> (c2+c1) + x */
				ll->h->data = re;
				l->h->next->data = lle;
				if (!(l->h->data = exp_simplify_math(sql, le, changes)))
					return NULL;
				(*changes)++;
				return e;
			}
		}
	}
	return e;
}

/* Simplify multiplication: a*1 = a, 0*a = 0, a*a and a*(pow(a,n)) ->pow(a,n+1)constant folding */
static sql_exp *
simplify_mul(mvc *sql, sql_exp *e, sql_subfunc *f, list *l, int *changes)
{
	(void)f;  /* unused parameter */
	sql_exp *le = l->h->data;
	sql_exp *re = l->h->next->data;
	sql_subtype *et = exp_subtype(e);

	/* 0*a = 0 */
	if (exp_is_atom(le) && exp_is_zero(le) && /*exp_is_atom(re) &&*/ !has_nil(re) && !exp_is_fallible(re)) {
		(*changes)++;
		le = exp_zero(sql->sa, et);
		if (subtype_cmp(exp_subtype(e), exp_subtype(le)) != 0)
			le = exp_convert(sql, le, exp_subtype(le), exp_subtype(e));
		if (exp_name(e))
			exp_prop_alias(sql->sa, le, e);
		return le;
	}
	/* a*0 = 0 */
	if (exp_is_atom(re) && exp_is_zero(re) && /*exp_is_atom(le) &&*/ !has_nil(le) && !exp_is_fallible(le)) {
		(*changes)++;
		re = exp_zero(sql->sa, et);
		if (subtype_cmp(exp_subtype(e), exp_subtype(re)) != 0)
			re = exp_convert(sql, re, exp_subtype(re), exp_subtype(e));
		if (exp_name(e))
			exp_prop_alias(sql->sa, re, e);
		return re;
	}
	/* a*1 = a */
	if (exp_is_atom(re) && exp_is_one(re) && !has_nil(le)) {
		if (subtype_cmp(exp_subtype(e), exp_subtype(le)) != 0)
			le = exp_convert(sql, le, exp_subtype(le), exp_subtype(e));
		(*changes)++;
		if (exp_name(e))
			exp_prop_alias(sql->sa, le, e);
		return le;
	}
	/* 1*a = a */
	if (exp_is_atom(le) && exp_is_one(le) && !has_nil(re)) {
		if (subtype_cmp(exp_subtype(e), exp_subtype(re)) != 0)
			re = exp_convert(sql, re, exp_subtype(re), exp_subtype(e));
		(*changes)++;
		if (exp_name(e))
			exp_prop_alias(sql->sa, re, e);
		return re;
	}
	/* Constant folding: c1 * c2 */
	if (exp_is_atom(le) && exp_is_atom(re)) {
		atom *la = exp_flatten(sql, true, le);
		atom *ra = exp_flatten(sql, true, re);

		if (la && ra && subtype_cmp(atom_type(la), atom_type(ra)) == 0 && subtype_cmp(atom_type(la), exp_subtype(e)) == 0) {
			atom *a = atom_mul(sql->sa, la, ra);

			if (a && (a = atom_cast(sql->sa, a, exp_subtype(e)))) {
				sql_exp *ne = exp_atom(sql->sa, a);
				if (subtype_cmp(exp_subtype(e), exp_subtype(ne)) != 0)
					ne = exp_convert(sql, ne, exp_subtype(ne), exp_subtype(e));
				(*changes)++;
				if (exp_name(e))
					exp_prop_alias(sql->sa, ne, e);
				return ne;
			}
		}
	}
	/* change a*pow(a,n) or pow(a,n)*a into pow(a,n+1) */
	if (is_func(le->type)) {
		list *l = le->l;
		sql_subfunc *f = le->f;

		if (!f->func->s && !strcmp(f->func->base.name, "power") && list_length(l) == 2) {
			sql_exp *lle = l->h->data;
			sql_exp *lre = l->h->next->data;
			if (exp_equal(re, lle)==0) {
				atom *a = exp_value(sql, lre);
				if (a && (a = atom_inc(sql->sa, a))) {
					lre->l = a;
					lre->r = NULL;
					if (subtype_cmp(exp_subtype(e), exp_subtype(le)) != 0)
						le = exp_convert(sql, le, exp_subtype(le), exp_subtype(e));
					(*changes)++;
					if (exp_name(e))
						exp_prop_alias(sql->sa, le, e);
					return le;
				}
			}
		}
		if (!f->func->s && !strcmp(f->func->base.name, "sql_mul") && list_length(l) == 2) {
			sql_exp *lle = l->h->data;
			sql_exp *lre = l->h->next->data;
			if (!exp_is_atom(lle) && exp_is_atom(lre) && exp_is_atom(re)) {
				/* (x*c1)*c2 -> x * (c1*c2) */
				sql_exp *ne = NULL;

				if (!(le = rel_binop_(sql, NULL, lre, re, "sys", "sql_mul", card_value, true))) {
					sql->session->status = 0;
					sql->errstr[0] = '\0';
					return e; /* error, fallback to original expression */
				}
				if (!(ne = rel_binop_(sql, NULL, lle, le, "sys", "sql_mul", card_value, true))) {
					sql->session->status = 0;
					sql->errstr[0] = '\0';
					return e; /* error, fallback to original expression */
				}
				if (subtype_cmp(exp_subtype(e), exp_subtype(ne)) != 0)
					ne = exp_convert(sql, ne, exp_subtype(ne), exp_subtype(e));
				(*changes)++;
				if (exp_name(e))
					exp_prop_alias(sql->sa, ne, e);
				return ne;
			}
		}
	}
	return e;
}

/* Simplify division: a/1 = a, 0/a = 0 (a!=0), a/a = 1 (a!=0), constant folding */
static sql_exp *
simplify_div(mvc *sql, sql_exp *e, sql_subfunc *f, list *l, int *changes)
{
	(void)f;  /* unused parameter */
	sql_exp *le = l->h->data;
	sql_exp *re = l->h->next->data;

	/* a/1 = a */
	if (exp_is_one(re) && !has_nil(le)) {
		sql_exp *ne = le;
		if (subtype_cmp(exp_subtype(e), exp_subtype(ne)) != 0)
			ne = exp_convert(sql, ne, exp_subtype(ne), exp_subtype(e));
		(*changes)++;
		if (exp_name(e))
			exp_prop_alias(sql->sa, ne, e);
		return ne;
	}
	/* 0/a = 0 (if a != 0); only for a constant a, a column may hold 0 */
	if (exp_is_atom(le) && exp_is_zero(le) && exp_is_atom(re) && !has_nil(re) && !exp_is_zero(re) && !exp_is_fallible(re)) {
		sql_exp *ne = exp_zero(sql->sa, exp_subtype(e));
		if (subtype_cmp(exp_subtype(e), exp_subtype(ne)) != 0)
			ne = exp_convert(sql, ne, exp_subtype(ne), exp_subtype(e));
		(*changes)++;
		if (exp_name(e))
			exp_prop_alias(sql->sa, ne, e);
		return ne;
	}
	/* a/a = 1 (if a != 0); only for a constant a, a column may hold 0 */
	if (exp_is_atom(re) && !has_nil(le) && !has_nil(re) && exp_equal(le, re) == 0 && !exp_is_zero(le)) {
		/* Create 1 with proper type */
		sql_subtype *tpe = exp_subtype(e);
		atom *one = NULL;
		if (tpe->type->eclass == EC_NUM) {
			one = atom_int(sql->sa, tpe, 1);
		} else if (tpe->type->eclass == EC_FLT) {
			one = atom_float(sql->sa, tpe, 1.0);
		} else if (tpe->type->eclass == EC_DEC) {
			one = atom_dec(sql->sa, tpe, scale2value(tpe->scale));
		}
		if (one) {
			sql_exp *ne = exp_atom(sql->sa, one);
			if (subtype_cmp(exp_subtype(e), exp_subtype(ne)) != 0)
				ne = exp_convert(sql, ne, exp_subtype(ne), exp_subtype(e));
			(*changes)++;
			if (exp_name(e))
				exp_prop_alias(sql->sa, ne, e);
			return ne;
		}
	}
	/* Constant folding: c1 / c2 */
	if (exp_is_atom(le) && exp_is_atom(re) && exp_subtype(le)->type->eclass != EC_DEC /* decimal needs scale handling */) {
		atom *la = exp_flatten(sql, true, le);
		atom *ra = exp_flatten(sql, true, re);
		if (la && ra && !atom_is_zero(ra)) {
			atom *res = atom_cast(sql->sa, atom_div(sql->sa, la, ra), exp_subtype(e));
			if (res) {
				sql_exp *ne = exp_atom(sql->sa, res);
				(*changes)++;
				if (exp_name(e))
					exp_prop_alias(sql->sa, ne, e);
				return ne;
			}
		}
	}
	return e;
}

/* Simplify power: a^0 = 1, a^1 = a, 1^a = 1, constant folding */
static sql_exp *
simplify_power(mvc *sql, sql_exp *e, sql_subfunc *f, list *l, int *changes)
{
	(void)f;  /* unused parameter */
	sql_exp *le = l->h->data;
	sql_exp *re = l->h->next->data;

	/* a^0 = 1 */
	if (exp_is_atom(re) && exp_is_zero(re) && !has_nil(le)) {
		sql_subtype *tpe = exp_subtype(e);
		atom *one = NULL;
		if (tpe->type->eclass == EC_NUM) {
			one = atom_int(sql->sa, tpe, 1);
		} else if (tpe->type->eclass == EC_FLT || tpe->type->eclass == EC_DEC) {
			one = atom_float(sql->sa, tpe, 1.0);
		}
		if (one) {
			sql_exp *ne = exp_atom(sql->sa, one);
			if (subtype_cmp(exp_subtype(e), exp_subtype(ne)) != 0)
				ne = exp_convert(sql, ne, exp_subtype(ne), exp_subtype(e));
			(*changes)++;
			if (exp_name(e))
				exp_prop_alias(sql->sa, ne, e);
			return ne;
		}
	}
	/* a^1 = a */
	if (exp_is_one(re) && !has_nil(le)) {
		sql_exp *ne = le;
		if (subtype_cmp(exp_subtype(e), exp_subtype(ne)) != 0)
			ne = exp_convert(sql, ne, exp_subtype(ne), exp_subtype(e));
		(*changes)++;
		if (exp_name(e))
			exp_prop_alias(sql->sa, ne, e);
		return ne;
	}
	/* 1^a = 1 (if a >0) */
	if (exp_is_one(le) && !has_nil(re)) {
		sql_subtype *tpe = exp_subtype(e);
		atom *one = NULL;
		if (tpe->type->eclass == EC_NUM) {
			one = atom_int(sql->sa, tpe, 1);
		} else if (tpe->type->eclass == EC_FLT || tpe->type->eclass == EC_DEC) {
			one = atom_float(sql->sa, tpe, 1.0);
		}
		if (one) {
			sql_exp *ne = exp_atom(sql->sa, one);
			if (subtype_cmp(exp_subtype(e), exp_subtype(ne)) != 0)
				ne = exp_convert(sql, ne, exp_subtype(ne), exp_subtype(e));
			(*changes)++;
			if (exp_name(e))
				exp_prop_alias(sql->sa, ne, e);
			return ne;
		}
	}
	/* Constant folding: c1 ^ c2 - skip for now (no atom_pow function) */
	return e;
}

/* Simplify negation: -(-a) = a and -0 = 0 */
static sql_exp *
simplify_neg(mvc *sql, sql_exp *e, sql_subfunc *f, list *l, int *changes)
{
	(void)f;  /* unused parameter */
	sql_exp *le = l->h->data;

	/* -0 = 0 */
	if (exp_is_atom(le) && exp_is_zero(le)) {
		sql_exp *ne = exp_zero(sql->sa, exp_subtype(e));
		if (subtype_cmp(exp_subtype(e), exp_subtype(ne)) != 0)
			ne = exp_convert(sql, ne, exp_subtype(ne), exp_subtype(e));
		(*changes)++;
		if (exp_name(e))
			exp_prop_alias(sql->sa, ne, e);
		return ne;
	}
	/* -(-a) = a */
	if (is_func(le->type)) {
		sql_subfunc *lf = le->f;
		if (!lf->func->s && !strcmp(lf->func->base.name, "sql_neg") && list_length(le->l) == 1) {
			list *ll = (list *)le->l;
			node *n = ll->h;
			if (n) {
				sql_exp *inner = (sql_exp *)n->data;
				sql_exp *ne = inner;
				if (subtype_cmp(exp_subtype(e), exp_subtype(ne)) != 0)
					ne = exp_convert(sql, ne, exp_subtype(ne), exp_subtype(e));
				(*changes)++;
				if (exp_name(e))
					exp_prop_alias(sql->sa, ne, e);
				return ne;
			}
		}
	}
	return e;
}

static sql_exp *
exp_simplify_math( mvc *sql, sql_exp *e, int *changes)
{
	if (e->type == e_func || e->type == e_aggr) {
		list *l = e->l;
		sql_subfunc *f = e->f;
		node *n;
		sql_exp *le;

		if (list_length(l) < 1)
			return e;

		if (l)
			for (n = l->h; n; n = n->next)
				if (!(n->data = exp_simplify_math(sql, n->data, changes)))
					return NULL;

		/* if the function has no null semantics we can return NULL if one of the arguments is NULL */
		if (!f->func->semantics && f->func->type != F_PROC) {
			for (node *n = l->h ; n ; n = n->next) {
				sql_exp *arg = n->data;

				if (exp_is_atom(arg) && exp_is_null(arg)) {
					sql_exp *ne = exp_null(sql->sa, exp_subtype(e));
					(*changes)++;
					if (exp_name(e))
						exp_prop_alias(sql->sa, ne, e);
					return ne;
				}
			}
		}
		if (!f->func->s && list_length(l) == 2 && str_ends_with(sql_func_imp(f->func), "_no_nil") == 0) {
			sql_exp *le = l->h->data;
			sql_exp *re = l->h->next->data;

			/* if "_no_nil" is in the name of the
			 * implementation function (currently either
			 * min_no_nil or max_no_nil), in which case we
			 * ignore the NULL and return the other value */

			if (exp_is_atom(le) && exp_is_null(le)) {
				(*changes)++;
				if (exp_name(e))
					exp_prop_alias(sql->sa, re, e);
				return re;
			}
			if (exp_is_atom(re) && exp_is_null(re)) {
				(*changes)++;
				if (exp_name(e))
					exp_prop_alias(sql->sa, le, e);
				return le;
			}
		}

		le = l->h->data;
		if (!EC_COMPUTE(exp_subtype(le)->type->eclass) && exp_subtype(le)->type->eclass != EC_DEC)
			return e;

		if (!f->func->s && !strcmp(f->func->base.name, "sql_sub") && list_length(l) == 2) {
			return simplify_sub(sql, e, f, l, changes);
		}
		if (!f->func->s && !strcmp(f->func->base.name, "sql_add") && list_length(l) == 2) {
			return simplify_add(sql, e, f, l, changes);
		}
		if (!f->func->s && !strcmp(f->func->base.name, "sql_mul") && list_length(l) == 2) {
			return simplify_mul(sql, e, f, l, changes);
		}
		if (!f->func->s && !strcmp(f->func->base.name, "sql_div") && list_length(l) == 2) {
			return simplify_div(sql, e, f, l, changes);
		}
		if (!f->func->s && !strcmp(f->func->base.name, "sql_sub") && list_length(l) == 2) {
			sql_exp *le = l->h->data;
			sql_exp *re = l->h->next->data;

			if (exp_is_atom(le) && exp_is_atom(re)) {
				atom *la = exp_flatten(sql, true, le);
				atom *ra = exp_flatten(sql, true, re);

				if (la && ra) {
					atom *a = atom_sub(sql->sa, la, ra);

					if (a) {
						sql_exp *ne = exp_atom(sql->sa, a);
						if (subtype_cmp(exp_subtype(e), exp_subtype(ne)) != 0)
							ne = exp_convert(sql, ne, exp_subtype(ne), exp_subtype(e));
						(*changes)++;
						if (exp_name(e))
							exp_prop_alias(sql->sa, ne, e);
						return ne;
					}
				}
			}
			if (!has_nil(le) && !has_nil(re) && exp_equal(le,re) == 0) { /* a - a = 0 */
				atom *a;
				sql_exp *ne;

				if (exp_subtype(le)->type->eclass == EC_NUM) {
					a = atom_int(sql->sa, exp_subtype(le), 0);
				} else if (exp_subtype(le)->type->eclass == EC_FLT) {
					a = atom_float(sql->sa, exp_subtype(le), 0);
				} else {
					return e;
				}
				ne = exp_atom(sql->sa, a);
				if (subtype_cmp(exp_subtype(e), exp_subtype(ne)) != 0)
					ne = exp_convert(sql, ne, exp_subtype(ne), exp_subtype(e));
				(*changes)++;
				if (exp_name(e))
					exp_prop_alias(sql->sa, ne, e);
				return ne;
			}
			if (is_func(le->type)) {
				list *ll = le->l;
				sql_subfunc *f = le->f;
				if (!f->func->s && !strcmp(f->func->base.name, "sql_add") && list_length(ll) == 2) {
					sql_exp *lle = ll->h->data;
					sql_exp *lre = ll->h->next->data;
					if (exp_equal(re, lre) == 0 && !has_nil(lre)) {
						/* (x+a)-a = x: only valid when the cancelled
						 * term cannot be NULL (#8198) */
						if (subtype_cmp(exp_subtype(e), exp_subtype(lle)) != 0)
							lle = exp_convert(sql, lle, exp_subtype(lle), exp_subtype(e));
						if (exp_name(e))
							exp_prop_alias(sql->sa, lle, e);
						(*changes)++;
						return lle;
					}
					if (exp_is_atom(lle) && exp_is_atom(lre))
						return e;
					if (!exp_is_atom(re) && exp_is_atom(lre)) {
						/* (x+c1)-y -> (x-y) + c1 */
						ll->h->next->data = re;
						l->h->next->data = lre;
						le->f = e->f;
						e->f = f;
						if (!(l->h->data = exp_simplify_math(sql, le, changes)))
							return NULL;
						(*changes)++;
						return e;
					}
					if (exp_is_atom(re) && exp_is_atom(lre)) {
						/* (x+c1)-c2 -> (c1-c2) + x */
						ll->h->data = lre;
						ll->h->next->data = re;
						l->h->next->data = lle;
						le->f = e->f;
						e->f = f;
						if (!(l->h->data = exp_simplify_math(sql, le, changes)))
							return NULL;
						(*changes)++;
						return e;
					}
				}
			}
		}
		if (!f->func->s && !strcmp(f->func->base.name, "power") && list_length(l) == 2) {
			return simplify_power(sql, e, f, l, changes);
		}
		if (!f->func->s && !strcmp(f->func->base.name, "sql_neg") && list_length(l) == 1) {
			return simplify_neg(sql, e, f, l, changes);
		}
	}
	if (e->type == e_convert)
		if (!(e->l = exp_simplify_math(sql, e->l, changes)))
			return NULL;
	return e;
}

static inline sql_rel *
rel_simplify_math_(visitor *v, sql_rel *rel)
{
	if ((is_simple_project(rel->op) || (rel->op == op_ddl && rel->flag == ddl_psm)) && rel->exps) {
		int needed = 0, ochanges = 0;

		for (node *n = rel->exps->h; n && !needed; n = n->next) {
			sql_exp *e = n->data;

			if (e->type == e_func || e->type == e_convert || e->type == e_aggr || e->type == e_psm)
				needed = 1;
		}
		if (!needed)
			return rel;

		for (node *n = rel->exps->h; n; n = n->next) {
			sql_exp *ne = exp_simplify_math(v->sql, n->data, &ochanges);

			if (!ne)
				return NULL;
			n->data = ne;
		}
		v->changes += ochanges;
	}
	return rel;
}

static sql_rel *
rel_simplify_math(visitor *v, global_props *gp, sql_rel *rel)
{
	(void) gp;
	return rel_visitor_bottomup(v, rel, &rel_simplify_math_);
}

run_optimizer
bind_simplify_math(visitor *v, global_props *gp)
{
	int flag = v->sql->sql_optimizer;
	return gp->opt_cycle == 0 && gp->opt_level == 1 && v->value_based_opt && (gp->cnt[op_project]
		   || gp->cnt[op_ddl] || gp->cnt[ddl_psm]) && (flag & simplify_math) ? rel_simplify_math : NULL;
}


/*
 * Casting decimal values on both sides of a compare expression is expensive,
 * both in performance (cpu cost) and memory requirements (need for large
 * types).
 */

#define reduce_scale_tpe(tpe, uval, scale) \
	do { \
		tpe v = uval; \
		if (v != 0) { \
			while(i < (int)scale && (v/10)*10 == v ) { \
				i++; \
				v /= 10; \
			} \
			nval = v; \
		} \
	} while (0)

atom *
reduce_scale(mvc *sql, atom *a)
{
	int i = 0;
	atom *na = a;
#ifdef HAVE_HGE
	hge nval = 0;
#else
	lng nval = 0;
#endif

#ifdef HAVE_HGE
	if (a->data.vtype == TYPE_hge) {
		reduce_scale_tpe(hge, a->data.val.hval, a->tpe.scale);
	} else
#endif
	if (a->data.vtype == TYPE_lng) {
		reduce_scale_tpe(lng, a->data.val.lval, a->tpe.scale);
	} else if (a->data.vtype == TYPE_int) {
		reduce_scale_tpe(int, a->data.val.ival, a->tpe.scale);
	} else if (a->data.vtype == TYPE_sht) {
		reduce_scale_tpe(sht, a->data.val.shval, a->tpe.scale);
	} else if (a->data.vtype == TYPE_bte) {
		reduce_scale_tpe(bte, a->data.val.btval, a->tpe.scale);
	}
	if (i) {
		na = atom_int(sql->sa, &a->tpe, nval);
		if (na->tpe.scale)
			na->tpe.scale -= i;
		else
			return NULL;
	}
	return na;
}

static inline sql_exp *
simplify_isnull_isnotnull_equals_bool(visitor *v, sql_exp *e)
{
	/* rewrite isnull/isnotnull(x) = TRUE/FALSE => x =/<> NULL */
	if (!(is_compare(e->type) && (e->flag == cmp_equal)))
		return e;
	sql_exp *l = e->l;
	sql_exp *r = e->r;

	/*if (is_atom(r->type) && r->l &&*/
		/*strcmp(((atom*)r->l)->tpe.type->base.name, "boolean") != 0)*/
		/*return e;*/

	if (!is_func(l->type))
		return e;

	sql_subfunc *f = l->f;
	if (f->func->s || (!is_isnull_func(f) && !is_isnotnull_func(f)))
		return e;

	list *args = l->l;
	sql_exp *ie = args->h->data;

	if (!has_nil(ie) || exp_is_not_null(ie)) {
		if (is_isnull_func(f)) {
			/* is null on something that is never null, is always false */
			ie = exp_atom_bool(v->sql->sa, 0);
		} else if (is_isnotnull_func(f)) {
			/* is NOT null on something that is never null, is always true */
			ie = exp_atom_bool(v->sql->sa, 1);
		}
		v->changes++;
		e->l = ie;
	} else if (exp_is_null(ie)) {
		if (is_isnull_func(f)) {
			/* is null on something that is always null, is always true */
			ie = exp_atom_bool(v->sql->sa, 1);
		} else if (is_isnotnull_func(f)) {
			/* is NOT null on something that is always null, is always false */
			ie = exp_atom_bool(v->sql->sa, 0);
		}
		v->changes++;
		e->l = ie;
	} else if (is_atom(r->type) && r->l) {
		/* direct literal */
		atom *a = r->l;

		if (a->isnull) {
			if (is_semantics(e)) {
				/* isnull/isnotnull(x) = NULL -> false,
				 * isnull/isnotnull(x) <> NULL -> true */
				int flag = is_anti(e) != 0; /* old cmp_notequal */
				e = exp_atom_bool(v->sql->sa, flag);
			} else {
				/* always NULL */
				e = exp_null(v->sql->sa, sql_fetch_localtype(TYPE_bit));
			}
			v->changes++;
		} else {
			/* case isnull(x)  = TRUE  => x  = NULL */
			/* case isnull(x) != TRUE  => x != NULL */
			/* case isnull(x)  = FALSE => x != NULL <-- op switch */
			/* case isnull(x) != FALSE => x  = NULL <-- op switch */
			/* case isnotnull(x)  = TRUE  => x != NULL <-- op switch */
			/* case isnotnull(x) != TRUE  => x  = NULL <-- op switch */
			/* case isnotnull(x)  = FALSE => x  = NULL */
			/* case isnotnull(x) != FALSE => x != NULL */
			bool bval = a->data.val.bval;
			bool outer_anti = is_anti(e) != 0;

			assert(list_length(args) == 1);

			l = ie;
			if (exp_subtype(l)->type) {
				r = exp_atom(v->sql->sa, atom_general(v->sql->sa, exp_subtype(l), NULL, 0));
				e = exp_compare(v->sql->sa, l, r, cmp_equal);
				if (e)
					set_semantics(e);
				if (e && (((bval == false && is_isnull_func(f)) ||
					   (bval == true && is_isnotnull_func(f))) != outer_anti))
					(void) exp_set_anti(v->sql->sa, e);
				v->changes++;
			}
		}
	}
	return e;
}

static inline sql_exp *
simplify_not(visitor *v, sql_exp *e)
{
	if (is_func(e->type)) {
		sql_subfunc *f = e->f;
		list *l = e->l;

		if (f->func->s || !is_not_func(f) || list_length(l) != 1)
			return e;

		sql_exp *i = l->h->data;

		if (is_compare(i->type) && i->flag != cmp_filter) {
			if (is_anti(i))
				(void) exp_reset_anti(v->sql->sa, i);
			else
				(void) exp_set_anti(v->sql->sa, i);
			v->changes++;
			if (exp_name(e))
				exp_prop_alias(v->sql->sa, i, e);
			return i;
		}
		v->changes++;
		sql_exp *ne = exp_compare(v->sql->sa, i, exp_atom_bool(v->sql->sa, 0), cmp_equal);
		if (exp_name(e))
			exp_prop_alias(v->sql->sa, ne, e);
		return ne;
	}
	return e;
}

static inline sql_exp *
simplify_not_over_equality_exp(visitor *v, sql_exp *e)
{
	if (!(is_compare(e->type) && (e->flag == cmp_equal)))
		return e;
	sql_exp *l = e->l;
	sql_exp *r = e->r;

	bool outer_anti = is_anti(e) != 0;

	if (l->type == e_cmp && (l->flag == cmp_equal)) {
		/* ((x = y) = TRUE/FALSE) -> (x = y) / (x <> y) */
		if (is_atom(r->type) && r->l && !is_semantics(e)) {
			/* direct literal */
			atom *a = r->l;
			if (a && a->data.vtype == TYPE_bit) {
				if ((exp_is_true(r) && !outer_anti) ||
				    (exp_is_false(r) && outer_anti)) {
					v->changes++;
					return l;
				}

				if ((exp_is_false(r) && !outer_anti) ||
				    (exp_is_true(r) && outer_anti)) {
					l = is_anti(l) ? exp_reset_anti(v->sql->sa, l) : exp_set_anti(v->sql->sa, l);
					v->changes++;
					return l;
				}
				return e;
			}
		}
	}
	if (l->type == e_cmp && (l->flag == cmp_in) &&
	    is_atom(r->type) && r->l && !is_semantics(e)) {
		/* ((in/not in) = TRUE/FALSE) -> the in-list or its negation.
		 * NOT(NOT(i IN (...))) is first turned into (i !in (...)) = FALSE;
		 * without this rewrite the equality wrapper prevents the fast
		 * in-list select path (issue 8095). */
		atom *a = r->l;
		bool negate, notin;

		if (a->isnull || a->data.vtype != TYPE_bit)
			return e;
		negate = exp_is_false(r) != outer_anti;
		notin = (bool) is_anti(l) != negate;

		l = notin ? exp_set_anti(v->sql->sa, l) : exp_reset_anti(v->sql->sa, l);
		if (exp_name(e))
			exp_prop_alias(v->sql->sa, l, e);
		v->changes++;
		return l;
	}

	if (!is_func(l->type))
		return e;
	sql_subfunc *f = l->f;

	if (f->func->s || !is_not_func(f))
		return e;

	if (is_atom(r->type) && r->l) {
		/* direct literal */
		atom *a = r->l;
		list *args = l->l;
		sql_exp *inner = args->h->data;
		sql_subfunc *inf = inner->f;

		assert(list_length(args) == 1);

		if (is_func(inner->type) && !inf->func->s && is_not_func(inf)) {
			/* not(not(x)) = TRUE/FALSE => x = TRUE/FALSE */
			int anti = is_anti(e), is_semantics = is_semantics(e);

			args = inner->l;
			assert(list_length(args) == 1);
			l = args->h->data;
			e = exp_compare(v->sql->sa, l, r, e->flag);
			if (anti) (void) exp_set_anti(v->sql->sa, e);
			if (is_semantics) set_semantics(e);
			v->changes++;
		} else if (is_func(inner->type) && !inf->func->s &&
				   (!strcmp(inf->func->base.name, "=") || !strcmp(inf->func->base.name, "<>"))) {
			/* rewrite not(=/<>(a,b)) = TRUE/FALSE => a=b / a<>b */
			int flag = a->data.val.bval;
			sql_exp *ne;
			args = inner->l;

			if (!strcmp(inf->func->base.name, "<>"))
				flag = !flag;
			if (is_anti(e))
				flag = !flag;
			assert(list_length(args) == 2);
			l = args->h->data;
			r = args->h->next->data;
			ne = flag ? exp_ne(v->sql->sa, l, r) : exp_compare(v->sql->sa, l, r, cmp_equal);
			if (a->isnull)
				e->l = ne;
			else
				e = ne;
			v->changes++;
		} else if (a && a->data.vtype == TYPE_bit) {
			int anti = is_anti(e), is_semantics = is_semantics(e);

			/* change atom's value on right */
			l = args->h->data;
			if (!a->isnull)
				r = exp_atom_bool(v->sql->sa, !a->data.val.bval);
			e = exp_compare(v->sql->sa, l, r, e->flag);
			if (anti) (void) exp_set_anti(v->sql->sa, e);
			if (is_semantics) set_semantics(e);
			v->changes++;
		}
	}
	return e;
}

static inline sql_exp *
rel_simplify_predicates(visitor *v, sql_rel *rel, sql_exp *e)
{
	if (is_func(e->type) && list_length(e->l) == 3 && is_case_func((sql_subfunc*)e->f)) {
		list *args = e->l;
		sql_exp *ie = args->h->data;

		if (exp_is_true(ie)) { /* ifthenelse(true, x, y) -> x */
			sql_exp *res = args->h->next->data;
			if (exp_name(e))
				exp_prop_alias(v->sql->sa, res, e);
			v->changes++;
			return res;
		} else if (exp_is_false(ie) || exp_is_null(ie)) { /* ifthenelse(false or null, x, y) -> y */
			sql_exp *res = args->h->next->next->data;
			if (exp_name(e))
				exp_prop_alias(v->sql->sa, res, e);
			v->changes++;
			return res;
		}
	}
	if (is_func(e->type) && list_length(e->l) == 1 && is_not_func((sql_subfunc*)e->f))
		return simplify_not(v, e);
	if (is_func(e->type) && list_length(e->l) == 4 && is_casewhen_func((sql_subfunc*)e->f)) {
		/* case x when y then a else b */
		list *args = e->l;
		node *n = args->h;
		sql_exp *le = n->data;
		sql_exp *re = n->next->data;

		if (exp_is_atom(le) && exp_is_not_null(le) && exp_is_atom(re) && le->type == e_atom && le->l && re->type == e_atom && re->l) {
			n = n->next->next;
			if (exp_match_exp(le, re)) { /* x==y -> a */
				sql_exp *res = n->data;
				if (exp_name(e))
					exp_prop_alias(v->sql->sa, res, e);
				v->changes++;
				return res;
			} else { /*  -> b */
				sql_exp *res = n->next->data;
				if (exp_name(e))
					exp_prop_alias(v->sql->sa, res, e);
				v->changes++;
				return res;
			}
		}
	}
	if (is_func(e->type) && list_length(e->l) >= 5 && (list_length(e->l) & 1) && is_case_func((sql_subfunc *) e->f)) {
		/* search CASE: case(c1, r1, c2, r2, ..., else); a constant
		 * condition decides whether an arm is reachable. The dead arms
		 * are dropped here; a join input that was unnested for a dropped
		 * arm is removed by the dead code elimination once nothing
		 * references it anymore (issues #8158, #8134) */
		list *args = e->l;
		sql_exp *elsee = args->t->data;
		list *keep = sa_list(v->sql->sa);
		int dropped = 0;

		for (node *n = args->h; n && n->next; n = n->next->next) {
			sql_exp *cond = n->data, *res = n->next->data;

			if (exp_is_atom(cond) && cond->l) {
				if (exp_is_true(cond)) { /* the first true condition wins */
					if (exp_name(e))
						exp_prop_alias(v->sql->sa, res, e);
					v->changes++;
					return res;
				}
				if (exp_is_false(cond) || exp_is_null(cond)) {
					dropped = 1;
					continue;
				}
			}
			append(keep, cond);
			append(keep, res);
		}
		if (dropped) {
			sql_exp *win;

			if (list_empty(keep))
				win = elsee; /* no reachable arm: the ELSE result */
			else {
				append(keep, elsee);
				win = exp_op(v->sql->sa, keep, (sql_subfunc *) e->f);
				if (!win)
					return e;
			}
			if (exp_name(e))
				exp_prop_alias(v->sql->sa, win, e);
			v->changes++;
			return win;
		}
	}
	if (is_func(e->type) && list_length(e->l) >= 6 && is_casewhen_func((sql_subfunc *) e->f)) {
		/* simple CASE: casewhen(x, y1, r1, y2, r2, ..., else); a constant
		 * operand x decides which arms can match */
		list *args = e->l;
		sql_exp *x = args->h->data;
		sql_exp *elsee = args->t->data;
		list *keep = sa_list(v->sql->sa);
		int dropped = 0;

		if (exp_is_atom(x) && x->l) {
			for (node *n = args->h->next; n && n->next && n->next->next; n = n->next->next) {
				sql_exp *y = n->data, *res = n->next->data;

				if (exp_is_atom(y) && y->l) {
					if (exp_match_exp(x, y)) { /* x matches this arm */
						if (exp_name(e))
							exp_prop_alias(v->sql->sa, res, e);
						v->changes++;
						return res;
					}
					dropped = 1; /* both constant, no match: dead arm */
					continue;
				}
				append(keep, y);
				append(keep, res);
			}
			if (dropped) {
				sql_exp *win;

				if (list_empty(keep))
					win = elsee;
				else {
					list *nargs = sa_list(v->sql->sa);
					node *n;

					/* the rebuilt casewhen keeps its operand */
					append(nargs, x);
					append(keep, elsee);
					for (n = keep->h; n; n = n->next)
						append(nargs, n->data);
					win = exp_op(v->sql->sa, nargs, (sql_subfunc *) e->f);
					if (!win)
						return e;
				}
				if (exp_name(e))
					exp_prop_alias(v->sql->sa, win, e);
				v->changes++;
				return win;
			}
		}
	}
	if (is_func(e->type) && list_length(e->l) >= 2 && e->f && ((sql_subfunc *) e->f)->func->base.name) {
		const char *fname = ((sql_subfunc *) e->f)->func->base.name;

		if (strcmp(fname, "coalesce") == 0) {
			/* COALESCE: leading constant NULL arguments never contribute
			 * and are dropped; the first constant argument that remains
			 * then decides the result and the remaining arguments are
			 * unreachable.  A non-constant argument stops the scan: it
			 * can be NULL, so later arguments are still reachable */
			for (node *n = ((list *) e->l)->h; n; n = n->next) {
				sql_exp *a = n->data;

				if (exp_is_atom(a) && a->l && exp_is_null(a))
					continue;
				if (exp_is_atom(a) && a->l) {
					list *fnargs = sa_list(v->sql->sa);
					sql_exp *res;

					append(fnargs, a);
					res = exp_op(v->sql->sa, fnargs, (sql_subfunc *) e->f);
					if (!res)
						return e;
					if (exp_name(e))
						exp_prop_alias(v->sql->sa, res, e);
					v->changes++;
					return res;
				}
				break;
			}
		} else if (strcmp(fname, "nullif") == 0 && list_length(e->l) == 2) {
			/* NULLIF(a, b): a constant NULL a is always NULL; two constant
			 * arguments are compared directly */
			sql_exp *a = ((list *) e->l)->h->data;
			sql_exp *b = ((list *) e->l)->h->next->data;
			sql_exp *win = NULL;

			if (exp_is_atom(a) && a->l && exp_is_null(a))
				win = exp_null(v->sql->sa, exp_subtype(e));
			else if (exp_is_atom(a) && a->l && exp_is_atom(b) && b->l)
				win = exp_match_exp(a, b) ? exp_null(v->sql->sa, exp_subtype(e)) : a;
			if (win) {
				if (exp_name(e))
					exp_prop_alias(v->sql->sa, win, e);
				v->changes++;
				return win;
			}
		}
	}
	if (is_select(rel->op) || is_join(rel->op) || is_semi(rel->op)) {
		/* simplify like expressions */
		if (is_compare(e->type) && e->flag == cmp_filter && !((sql_subfunc*)e->f)->func->s && strcmp(((sql_subfunc*)e->f)->func->base.name, "like") == 0 &&
			list_length((list *)e->l) == 1 && list_length((list *)e->r) == 3) {
			list *r = e->r;
			sql_exp *fmt = r->h->data;
			sql_exp *esc = r->h->next->data;
			sql_exp *isen = r->h->next->next->data;
			int rewrite = 0, isnull = 0;

			if (fmt->type == e_convert)
				fmt = fmt->l;
			/* check for simple like expression */
			if (exp_is_null(fmt)) {
				isnull = 1;
			} else if (is_atom(fmt->type)) {
				atom *fa = NULL;

				if (fmt->l)
					fa = fmt->l;
				if (fa && fa->data.vtype == TYPE_str && !strchr(fa->data.val.sval, '%') && !strchr(fa->data.val.sval, '_'))
					rewrite = 1;
			}
			if (rewrite && !isnull) { /* check escape flag */
				if (exp_is_null(esc)) {
					isnull = 1;
				} else {
					atom *ea = esc->l;

					if (!is_atom(esc->type) || !ea)
						rewrite = 0;
					else if (ea->data.vtype != TYPE_str || strlen(ea->data.val.sval) != 0)
						rewrite = 0;
				}
			}
			if (rewrite && !isnull) { /* check insensitive flag */
				if (exp_is_null(isen)) {
					isnull = 1;
				} else {
					atom *ia = isen->l;

					if (!is_atom(isen->type) || !ia)
						rewrite = 0;
					else if (ia->data.vtype != TYPE_bit || ia->data.val.btval == 1)
						rewrite = 0;
				}
			}
			if (isnull) {
				e = exp_null(v->sql->sa, sql_fetch_localtype(TYPE_bit));
				v->changes++;
				return e;
			} else if (rewrite) { /* rewrite to cmp_equal ! */
				list *l = e->l;
				list *r = e->r;
				e = is_anti(e) ? exp_ne(v->sql->sa, l->h->data, r->h->data) : exp_compare(v->sql->sa, l->h->data, r->h->data, cmp_equal);
				v->changes++;
			}
		}
		/* rewrite e if left or right is a cast */
		if (is_compare(e->type) && !e->f && is_theta_exp(e->flag) && (((sql_exp*)e->l)->type == e_convert || ((sql_exp*)e->r)->type == e_convert)) {
			sql_rel *r = rel->r;
			sql_exp *le = e->l, *re = e->r;

			/* if convert on left then find mul or div on right which increased scale! */
			if (le->type == e_convert && re->type == e_column && (e->flag == cmp_lt || e->flag == cmp_gt) && r && is_project(r->op)) {
				sql_exp *nre = rel_find_exp(r, re);
				sql_subtype *tt = exp_totype(le), *ft = exp_fromtype(le);

				if (nre && nre->type == e_func) {
					sql_subfunc *f = nre->f;

					if (!f->func->s && !strcmp(f->func->base.name, "sql_mul")) {
						list *args = nre->l;
						sql_exp *ce = args->t->data;
						sql_subtype *fst = exp_subtype(args->h->data);

						if (fst->scale && fst->scale == ft->scale && is_atom(ce->type) && ce->l) {
							atom *a = ce->l;
							int anti = is_anti(e);
							sql_exp *arg1, *arg2;
							sql_subfunc *f;
#ifdef HAVE_HGE
							hge val = 1;
#else
							lng val = 1;
#endif
							/* multiply with smallest value, then scale and (round) */
							int scale = (int) tt->scale - (int) ft->scale, rs = 0;
							atom *na = reduce_scale(v->sql, a);

							if (na != a) {
								rs = a->tpe.scale - na->tpe.scale;
								ce->l = na;
							}
							scale -= rs;

							while (scale > 0) {
								scale--;
								val *= 10;
							}
							arg1 = re;
#ifdef HAVE_HGE
							arg2 = exp_atom_hge(v->sql->sa, val);
#else
							arg2 = exp_atom_lng(v->sql->sa, val);
#endif
							if ((f = sql_bind_func(v->sql, "sys", "scale_down", exp_subtype(arg1), exp_subtype(arg2), F_FUNC, true, true))) {
								e = exp_compare(v->sql->sa, le->l, exp_binop(v->sql->sa, arg1, arg2, f), e->flag);
								if (anti) (void) exp_set_anti(v->sql->sa, e);
								v->changes++;
							} else {
								v->sql->session->status = 0;
								v->sql->errstr[0] = '\0';
							}
						}
					}
				}
			}
		}
		if (is_compare(e->type) && is_semantics(e) && (e->flag == cmp_equal) && exp_is_null(e->r)) {
			/* simplify 'is null' predicates on constants */
			if (exp_is_null(e->l)) {
				int nval = e->flag == cmp_equal;
				if (is_anti(e)) nval = !nval;
				e = exp_atom_bool(v->sql->sa, nval);
				v->changes++;
				return e;
			} else if (exp_is_not_null(e->l)) {
				int nval = is_anti(e) != 0; /* old cmp_notequal */
				e = exp_atom_bool(v->sql->sa, nval);
				v->changes++;
				return e;
			}
		}
		if (is_atom(e->type) && ((!e->l && !e->r && !e->f) || e->r)) /* prepared statement parameter or argument */
			return e;
		if (is_atom(e->type) && e->l) { /* direct literal */
			atom *a = e->l;
			int flag = a->data.val.bval;

			/* remove simple select true expressions */
			if (flag)
				return e;
		}
		if (is_compare(e->type) && is_theta_exp(e->flag)) {
			sql_exp *l = e->l;
			sql_exp *r = e->r;

			e = simplify_isnull_isnotnull_equals_bool(v, e);
			e = simplify_not_over_equality_exp(v, e);

			if (is_atom(l->type) && is_atom(r->type) && !is_semantics(e) && !is_any(e) && !e->f) {
				/* compute comparisons on atoms */
				if (exp_is_null(l) || exp_is_null(r)) {
					e = exp_null(v->sql->sa, sql_fetch_localtype(TYPE_bit));
					v->changes++;
				} else if (l->l && r->l) {
					int res = atom_cmp(l->l, r->l);

					if (e->flag == cmp_equal) {
						/* <> is equality plus the anti flag */
						e = exp_atom_bool(v->sql->sa, is_anti(e) ? res != 0 : res == 0);
					} else {
						bool flag = !is_anti(e);

						if (res == 0)
							e = exp_atom_bool(v->sql->sa, (e->flag == cmp_gte || e->flag == cmp_lte) ? flag : !flag);
						else if (res > 0)
							e = exp_atom_bool(v->sql->sa, (e->flag == cmp_gt || e->flag == cmp_gte) ? flag : !flag);
						else
							e = exp_atom_bool(v->sql->sa, (e->flag == cmp_lt || e->flag == cmp_lte) ? flag : !flag);
					}
					v->changes++;
				}
			}
		}
	}
	return e;
}

static inline sql_exp *
rel_remove_alias(visitor *v, sql_rel *rel, sql_exp *e)
{
	if (e->type != e_column || is_selfref(e) || rel_is_ref(rel))
		return e;
	if (rel->op == op_project && rel->l && list_length(rel->exps) > 1) {
		sql_rel *l = rel->l;
		if (l->op == op_project) {
			sql_exp *ne = rel_find_exp(l, e);
			if (ne && ne->type == e_column && is_selfref(ne)) {
				/* found ne in projection, try to find reference in the same list */
				sql_exp *nne = exps_bind_nid(l->exps, ne->nid);
				if (nne && nne != ne && list_position(l->exps, nne) < list_position(l->exps, ne)) {
					e->l = (char*)exp_relname(nne);
					e->r = (char*)exp_name(nne);
					e->nid = nne->alias.label;
					v->changes++;
				}
			}
		}
	}
	if (rel->op != op_project) {
		bool found = false;
		if ((is_select(rel->op) || is_join(rel->op)) && rel->l && list_length(rel->exps) > 1) {
			sql_rel *l = rel->l;
			if (l->op == op_project) {
				sql_exp *ne = rel_find_exp(l, e);
				found = true;
				if (ne && ne->type == e_column && is_selfref(ne)) {
					sql_exp *nne = exps_bind_nid(l->exps, ne->nid);
					if (nne && nne != ne && list_position(l->exps, nne) < list_position(l->exps, ne)) {
						e->l = (char*)exp_relname(nne);
						e->r = (char*)exp_name(nne);
						e->nid = nne->alias.label;
						v->changes++;
					}
				}
			}
		}
		if (!found && is_join(rel->op) && rel->r && list_length(rel->exps) > 1 && !is_semi(rel->op)) {
			sql_rel *l = rel->r;
			if (l->op == op_project) {
				sql_exp *ne = rel_find_exp(l, e);
				found = true;
				if (ne && ne->type == e_column && is_selfref(ne)) {
					sql_exp *nne = exps_bind_nid(l->exps, ne->nid);
					if (nne && nne != ne && list_position(l->exps, nne) < list_position(l->exps, ne)) {
						e->l = (char*)exp_relname(nne);
						e->r = (char*)exp_name(nne);
						e->nid = nne->alias.label;
						v->changes++;
					}
				}
			}
		}
	}
	return e;
}

static inline sql_exp *
rel_merge_project_rse(visitor *v, sql_rel *rel, sql_exp *e)
{
	if (is_simple_project(rel->op) && is_compare(e->type) && e->flag == cmp_con) {
		list *fexps = e->l;

		if (list_length(fexps) == 2) {
			sql_exp *l = list_fetch(fexps, 0), *r = list_fetch(fexps, 1);

			/* check merge into single between */
			if (is_compare(l->type) && !l->f && is_compare(r->type) && !r->f) {
				if ((l->flag == cmp_gte || l->flag == cmp_gt) &&
				    (r->flag == cmp_lte || r->flag == cmp_lt)) {
					sql_exp *le = l->l, *lf = r->l;
					int c_le = is_numeric_upcast(le), c_lf = is_numeric_upcast(lf);

					if (exp_equal(c_le?le->l:le, c_lf?lf->l:lf) == 0) {
						sql_exp *re = l->r, *rf = r->r, *ne = NULL;
						sql_subtype super;

						supertype(&super, exp_subtype(le), exp_subtype(lf)); /* le/re and lf/rf must have the same type */
						if (!(le = exp_check_type(v->sql, &super, rel, le, type_equal)) ||
							!(re = exp_check_type(v->sql, &super, rel, re, type_equal)) ||
							!(rf = exp_check_type(v->sql, &super, rel, rf, type_equal))) {
								v->sql->session->status = 0;
								v->sql->errstr[0] = 0;
								return e;
							}
						if ((ne = exp_compare2(v->sql->sa, le, re, rf, compare2range(l->flag, r->flag), 0))) {
							if (exp_name(e))
								exp_prop_alias(v->sql->sa, ne, e);
							e = ne;
							v->changes++;
						}
					}
				}
			}
		}
	}
	if (is_simple_project(rel->op) && is_func(e->type) && e->l) {
		list *fexps = e->l;
		sql_subfunc *f = e->f;

		/* is and function */
		if (!f->func->s && strcmp(f->func->base.name, "and") == 0 && list_length(fexps) == 2) {
			sql_exp *l = list_fetch(fexps, 0), *r = list_fetch(fexps, 1);

			/* check merge into single between */
			if (is_func(l->type) && is_func(r->type)) {
				list *lfexps = l->l, *rfexps = r->l;
				sql_subfunc *lff = l->f, *rff = r->f;

				if (((strcmp(lff->func->base.name, ">=") == 0 || strcmp(lff->func->base.name, ">") == 0) && list_length(lfexps) == 2) &&
					((strcmp(rff->func->base.name, "<=") == 0 || strcmp(rff->func->base.name, "<") == 0) && list_length(rfexps) == 2)) {
					sql_exp *le = list_fetch(lfexps, 0), *lf = list_fetch(rfexps, 0);
					int c_le = is_numeric_upcast(le), c_lf = is_numeric_upcast(lf);

					if (exp_equal(c_le?le->l:le, c_lf?lf->l:lf) == 0) {
						sql_exp *re = list_fetch(lfexps, 1), *rf = list_fetch(rfexps, 1), *ne = NULL;
						sql_subtype super;

						supertype(&super, exp_subtype(le), exp_subtype(lf)); /* le/re and lf/rf must have the same type */
						if (!(le = exp_check_type(v->sql, &super, rel, le, type_equal)) ||
							!(re = exp_check_type(v->sql, &super, rel, re, type_equal)) ||
							!(rf = exp_check_type(v->sql, &super, rel, rf, type_equal))) {
								v->sql->session->status = 0;
								v->sql->errstr[0] = 0;
								return e;
							}
						if ((ne = exp_compare2(v->sql->sa, le, re, rf, compare_funcs2range(lff->func->base.name, rff->func->base.name), 0))) {
							if (exp_name(e))
								exp_prop_alias(v->sql->sa, ne, e);
							e = ne;
							v->changes++;
						}
					}
				}
			}
		}
	}
	return e;
}

static sql_exp *
rel_optimize_exps_(visitor *v, sql_rel *rel, sql_exp *e, int depth)
{
	(void) depth;
	if (v->value_based_opt)
		e = rel_simplify_predicates(v, rel, e);
	e = rel_merge_project_rse(v, rel, e);
	e = rel_remove_alias(v, rel, e);
	return e;
}

static sql_rel *
rel_optimize_exps(visitor *v, global_props *gp, sql_rel *rel)
{
	(void) gp;
	return rel_exp_visitor_bottomup(v, rel, &rel_optimize_exps_, false);
}

run_optimizer
bind_optimize_exps(visitor *v, global_props *gp)
{
	int flag = v->sql->sql_optimizer;
	return gp->opt_cycle < 2 && gp->opt_level == 1 && (gp->cnt[op_project] || gp->cnt[op_join]
		   || gp->cnt[op_left] || gp->cnt[op_right] || gp->cnt[op_full] || gp->cnt[op_semi]
		   || gp->cnt[op_anti] || gp->cnt[op_select]) && (flag & optimize_exps) ? rel_optimize_exps : NULL;
}
