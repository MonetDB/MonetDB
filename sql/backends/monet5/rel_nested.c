
#include "monetdb_config.h"

#include "rel_exp.h"
#include "rel_nested.h"
#include "rel_bin.h"
#include "mal_namespace.h"
#include "mal_builder.h"

typedef struct result_subtype {
	sql_subtype st;
	bool multiset; /* multiset id */
} result_subtype;

int
composite_type_resultsize(sql_subtype *t)
{
	int nr = 0;

	if (t->multiset) {
		if (t->multiset == MS_VECTOR) {
			return t->dim;
		} else {
			nr += 2 + (t->multiset == MS_ARRAY);
		}
	}
	if (t->type->composite) {
		for (node *n = t->type->d.fields->h; n; n = n->next) {
			sql_arg *a = n->data;
			nr += composite_type_resultsize(&a->type);
		}
	} else {
		nr++;
	}
	return nr;
}

int
nested_len(list *l)
{
	int nr = 0;
	if (list_empty(l))
		return 0;
	for(node *n = l->h; n; n = n->next) {
		stmt *s = n->data;
		if (s->nested)
			nr += nested_len(unnest_stmt(s)) + 1;
		else
			nr++;
	}
	return nr;
}

/* mark multiset rowid and msid as multiset, for later id correction */
static int
composite_type_result(backend *be, InstrPtr q, sql_subtype *t, result_subtype *tps)
{
	unsigned int i = 0;
	if (t->multiset || t->type->composite) {
		if (t->type->composite) {
			for (node *n = t->type->d.fields->h; n; n = n->next) {
				sql_arg *a = n->data;
				int r = 0;
				if ((r = composite_type_result(be, q, &a->type, tps+i)) < 0)
					return -1;
				i += r;
			}
		} else if (t->multiset == MS_VECTOR) {
			for (; i < t->dim; i++) {
				q = pushReturn(be->mb, q, newTmpVariable(be->mb, newBatType(t->type->localtype)));
				tps[i].st = *t;
				tps[i].multiset = false;
			}
		} else {
			q = pushReturn(be->mb, q, newTmpVariable(be->mb, newBatType(t->type->localtype)));
			tps[i].st = *t;
			tps[i++].multiset = false;
		}
		if (t->multiset && (t->multiset != MS_VECTOR)) { /* msid */
			q = pushReturn(be->mb, q, newTmpVariable(be->mb, newBatType(TYPE_int)));
			tps[i].st = *sql_fetch_localtype(TYPE_int);
			tps[i++].multiset = true;
		}
		if (t->multiset == MS_ARRAY) { /* msnr */
			q = pushReturn(be->mb, q, newTmpVariable(be->mb, newBatType(TYPE_int)));
			tps[i].st = *sql_fetch_localtype(TYPE_int);
			tps[i++].multiset = false;
		}
		/* end with the rowid */
		if (t->multiset == MS_ARRAY || t->multiset == MS_SETOF) { /* id col : rowid */
			q = pushReturn(be->mb, q, newTmpVariable(be->mb, newBatType(TYPE_int)));
			tps[i].st = *sql_fetch_localtype(TYPE_int);
			tps[i++].multiset = true;
		}
	} else {
		q = pushReturn(be->mb, q, newTmpVariable(be->mb, newBatType(t->type->localtype)));
		tps[i].st = *t;
		tps[i++].multiset = false;
	}
	return i;
}

list *
unnest_stmt_deep(stmt *o)
{
	while (o->type == st_alias)
		o = o->op1;
	assert(o && o->type == st_list);
	if (o && o->type == st_list && o->op4.lval) {
		list *l = sa_list(o->op4.lval->sa);
		for (node *n = o->op4.lval->h; n; n = n->next) {
			stmt *s = n->data;
			if (s->nested)
				list_join(l, unnest_stmt_deep(s));
			else
				list_append(l, s);
		}
		return l;
	}
	return o->op4.lval;
}

list *
unnest_stmt(stmt *o)
{
	while (o->type == st_alias)
		o = o->op1;
	assert(o && o->type == st_list);
	return o->op4.lval;
}

static void
nested_to_json(backend *be, InstrPtr q, list *l)
{
	for(node *n = l->h; n; n = n->next) {
		stmt *s = n->data;
		if (s->nested) {
			nested_to_json(be, q, unnest_stmt(s));
		} else {
			pushArgument(be->mb, q, s->nr);
		}
	}
}

stmt *
stmt_to_json(backend *be, stmt *v, stmt *sel, sql_subtype *f, sql_subtype *t)
{
	/* to_json(json res, ptr st, bats vararg) 1, 3 */
	int nrcols = nested_len(unnest_stmt(v));
	(void)sel;

	InstrPtr q = newStmtArgs(be->mb, "sql", "to_json", nrcols + 2);
	setVarType(be->mb, getArg(q, 0), t->type->localtype);
	q = pushPtr(be->mb, q, f);
	nested_to_json(be, q, unnest_stmt(v));

	bool enabled = ma_get_eb(be->mvc->sa)->enabled;
	ma_get_eb(be->mvc->sa)->enabled = false;
	stmt *s = stmt_create(be->mvc->sa, st_convert);
	ma_get_eb(be->mvc->sa)->enabled = enabled;
	if(!s) {
		freeInstruction(be->mb, q);
		goto bailout;
	}
	s->op1 = v;
	s->nrcols = 2;
	s->key = v->key;
	s->aggr = v->aggr;
	s->subtype = *t;
	s->nr = getDestVar(q);
	s->q = q;
	//s->cand = pushed ? sel : NULL;
	pushInstruction(be->mb, q);
	return s;
bailout:
	if (ma_get_eb(be->mvc->sa)->enabled)
		eb_error(ma_get_eb(be->mvc->sa), be->mvc->errstr[0] ? be->mvc->errstr : be->mb->errors ? be->mb->errors : *GDKerrbuf ? GDKerrbuf : "out of memory", 1000);
	return NULL;
}

/* for each result create stmt_result and return stmt list */
static stmt *
result_list(backend *be, InstrPtr q, int cur, result_subtype *tps, int nrcols)
{
	list *r = sa_list(be->mvc->sa);
	for(int i = cur; i < nrcols; i++) {
		stmt *br = stmt_blackbox_result(be, q, i, &tps[i].st);
		append(r, br);
		if (tps[i].multiset)
			br->multiset = true;
	}
	return stmt_list(be, r);
}

stmt *
stmt_from_json(backend *be, stmt *v, stmt *sel, sql_subtype *t)
{
	(void)sel;
	int nrcols = composite_type_resultsize(t);
	result_subtype *tps = SA_NEW_ARRAY(be->mvc->sa, result_subtype, nrcols);

	InstrPtr q = newStmtArgs(be->mb, "sql", "from_json", nrcols + 2);
	if (q == NULL)
		goto bailout;

	q->retc = q->argc = 0;
	if (composite_type_result(be, q, t, tps) < 0) {
		freeInstruction(be->mb, q);
		goto bailout;
	}

	q = pushArgument(be->mb, q, v->nr);
	q = pushPtr(be->mb, q, t);

	bool enabled = ma_get_eb(be->mvc->sa)->enabled;
	ma_get_eb(be->mvc->sa)->enabled = false;
	stmt *s = stmt_create(be->mvc->sa, st_convert);
	ma_get_eb(be->mvc->sa)->enabled = enabled;
	if(!s) {
		freeInstruction(be->mb, q);
		goto bailout;
	}
	s->op1 = v;
	s->nrcols = 2;
	s->key = v->key;
	s->aggr = v->aggr;
	s->subtype = *t;
	s->nr = getDestVar(q);
	s->q = q;
	//s->cand = pushed ? sel : NULL;
	pushInstruction(be->mb, q);
	s = result_list(be, s->q, 0, tps, nrcols);
	s->subtype = *t;
	s->nested = true;
	s->multiset = t->multiset;
	return s;
bailout:
	if (ma_get_eb(be->mvc->sa)->enabled)
		eb_error(ma_get_eb(be->mvc->sa), be->mvc->errstr[0] ? be->mvc->errstr : be->mb->errors ? be->mb->errors : *GDKerrbuf ? GDKerrbuf : "out of memory", 1000);
	return NULL;
}

stmt *
stmt_from_varchar(backend *be, stmt *v, stmt *sel, sql_subtype *t)
{
	(void)sel;
	int nrcols = composite_type_resultsize(t);
	result_subtype *tps = SA_NEW_ARRAY(be->mvc->sa, result_subtype, nrcols);

	InstrPtr q = newStmtArgs(be->mb, "sql", "from_varchar", nrcols + 2);
	if (q == NULL)
		goto bailout;

	q->retc = q->argc = 0;
	if (composite_type_result(be, q, t, tps) < 0) {
		freeInstruction(be->mb, q);
		goto bailout;
	}

	q = pushArgument(be->mb, q, v->nr);
	q = pushPtr(be->mb, q, t);

	bool enabled = ma_get_eb(be->mvc->sa)->enabled;
	ma_get_eb(be->mvc->sa)->enabled = false;
	stmt *s = stmt_create(be->mvc->sa, st_convert);
	ma_get_eb(be->mvc->sa)->enabled = enabled;
	if(!s) {
		freeInstruction(be->mb, q);
		goto bailout;
	}
	s->op1 = v;
	s->nrcols = 2;
	s->key = v->key;
	s->aggr = v->aggr;
	s->subtype = *t;
	s->nr = getDestVar(q);
	s->q = q;
	//s->cand = pushed ? sel : NULL;
	pushInstruction(be->mb, q);
	s = result_list(be, s->q, 0, tps, nrcols);
	s->subtype = *t;
	s->nested = true;
	s->multiset = t->multiset;
	return s;
bailout:
	if (ma_get_eb(be->mvc->sa)->enabled)
		eb_error(ma_get_eb(be->mvc->sa), be->mvc->errstr[0] ? be->mvc->errstr : be->mb->errors ? be->mb->errors : *GDKerrbuf ? GDKerrbuf : "out of memory", 1000);
	return NULL;
}

static stmt *
stmt_nest2(backend *be, stmt *op1, stmt *op2, fstmt call)
{
	list *ops1 = unnest_stmt(op1);
	list *ops2 = unnest_stmt(op2);
	list *nops = sa_list(be->mvc->sa);
	sql_subtype *st = tail_type(op2);
	bool propagate = (st->multiset == MS_VECTOR) || (!st->multiset && st->type->composite);
	for(node *n = ops1->h, *m = ops2->h; n && m; n = n->next, m = m->next) {
		stmt *i1 = n->data;
		stmt *i2 = m->data;
		stmt *i = i2;
		if (propagate || (st->multiset && n == ops1->t)) {
			stmt *oi = i;
			i = call(be, i1, oi);
			i->nested = oi->nested;
			i->subtype = *tail_type(oi);
			i->tname = oi->tname;
			i->cname = oi->cname;
			i->label = oi->label;
		}
		append(nops, i);
	}
	stmt *s = stmt_list(be, nops);
	if (s == NULL)
		return NULL;
	s->nested = true;
	s->subtype = *st;
	s->tname = op2->tname;
	s->cname = op2->cname;
	s->label = op2->label;
	if (op2->type == st_alias)
		return stmt_alias(be, s, op2->label, op2->tname, op2->cname);
	return s;
}

static stmt *
stmt_nest1(backend *be, stmt *op1, stmt *op2, fstmt call)
{
	assert(op1->nested);
	list *ops = unnest_stmt(op1);
	list *nops = sa_list(be->mvc->sa);
	sql_subtype *st = tail_type(op1);
	bool propagate = (st->multiset == MS_VECTOR) || (!st->multiset && st->type->composite);
	for(node *n = ops->h; n; n = n->next) {
		stmt *i = n->data;
		if (propagate || (st->multiset && n == ops->t)) {
			stmt *oi = i;
			i = call(be, oi, op2);
			i->nested = oi->nested;
			i->subtype = *tail_type(oi);
			i->tname = oi->tname;
			i->cname = oi->cname;
			i->label = oi->label;
		}
		append(nops, i);
	}
	stmt *s = stmt_list(be, nops);
	if (s == NULL)
		return NULL;
	s->nested = true;
	s->subtype = *st;
	s->tname = op1->tname;
	s->cname = op1->cname;
	s->label = op1->label;
	if (op1->type == st_alias)
		return stmt_alias(be, s, op1->label, op1->tname, op1->cname);
	return s;
}

stmt *
stmt_nest(backend *be, stmt *op1, stmt *op2, fstmt call)
{
	if (!op2)
		op2 = op1;
	if (op1->nested && op2->nested)
		return stmt_nest2(be, op1, op2, call);
	if (op1->nested && !op2->nested)
		return stmt_nest1(be, op1, op2, call);
	assert(op2->nested);
	list *ops = unnest_stmt(op2);
	list *nops = sa_list(be->mvc->sa);
	sql_subtype *st = tail_type(op2);
	bool propagate = (st->multiset == MS_VECTOR) || (!st->multiset && st->type->composite);
	for(node *n = ops->h; n; n = n->next) {
		stmt *i = n->data;
		if (propagate || (st->multiset && n == ops->t)) {
			stmt *oi = i;
			i = call(be, op1, oi);
			i->nested = oi->nested;
			i->subtype = *tail_type(oi);
			i->tname = oi->tname;
			i->cname = oi->cname;
			i->label = oi->label;
		}
		append(nops, i);
	}
	stmt *s = stmt_list(be, nops);
	if (s == NULL)
		return NULL;
	s->nested = true;
	s->subtype = *st;
	s->tname = op2->tname;
	s->cname = op2->cname;
	s->label = op2->label;
	if (op2->type == st_alias)
		return stmt_alias(be, s, op2->label, op2->tname, op2->cname);
	return s;
}

/*
static stmt *
project_nested(backend *be, stmt *b, stmt *nested_obj)
{
	list *nl = sa_list(be->mvc->sa);
	stmt *n = nested_obj;
	assert(n->nested && n->op1 && n->op4.lval);
	for(node *nn = n->op4.lval->h; nn; nn = nn->next) {
		stmt *s = nn->data;
		stmt_project(be, b, s);
	}
	assert(b->op4.lval == NULL);
	b->op4.lval = nl;
	return b;
}
*/

typedef struct vec_dim {
	int index;
	sql_subtype *t;
	list *vals;
} vec_dim;

static vec_dim*
vec_values(backend *be, sql_exp *exp, stmt *left, stmt *sel, vec_dim *acc, unsigned int dim)
{
	sql_subtype *t = exp_subtype(exp);
	assert(t->multiset == MS_VECTOR);
	list *vals = exp_get_values(exp);
	if (!vals || t->multiset != MS_VECTOR)
		return acc;
	unsigned int i = 0;
	for (node *n = vals->h; n; n = n->next, i++) {
		sql_exp *e = n->data;
		sql_subtype *t = exp_subtype(e);
		if (t->multiset == MS_VECTOR)
			acc = vec_values(be, e, left, sel, acc, dim);
		else {
			stmt *s = exp_bin(be, e, e->card <= CARD_ATOM ? NULL : left, NULL, NULL, NULL, NULL, sel, 0, 0, 0);
			vec_dim d = acc[i];
			if (!d.t)
				d.t = t;
			if (d.index < 0)
				d.index = i;
			if (i < dim && d.vals)
				list_append(d.vals, s);
			acc[i] = d;
		}
	}
	return acc;
}

stmt*
exp2bin_vector(backend *be, sql_exp *e, stmt *left, stmt *sel)
{
	sql_subtype *t = exp_subtype(e);
	assert(t->multiset == MS_VECTOR);
	unsigned int ndim = t->dim;
	vec_dim *vals = ma_alloc(be->mvc->sa, sizeof(vec_dim) * ndim);
	if (!vals)
		return NULL;
	for (size_t i=0; i < ndim; i++) {
		list *l = sa_list(be->mvc->sa);
		vals[i] = (vec_dim) {
			.index = -1,
			.vals = l
		};
	}
	vals = vec_values(be, e, left, sel, vals, ndim);
	list *l = sa_list(be->mvc->sa);
	for (size_t i = 0; i < ndim; i++) {
		vec_dim d = vals[i];
		stmt *s = NULL;
		assert(list_length(d.vals));
		if (list_length(d.vals) != 1)
			s = stmt_append_bulk(be, stmt_temp(be, d.t), d.vals);
		else
			s = d.vals->h->data;
		assert(s);
		list_append(l, s);
	}
	stmt *s = stmt_list(be, l);
	s->nested = true;
	s->subtype = *t;
	return s;
}

stmt*
exp2bin_multiset(backend *be, sql_exp *fe, stmt *left, stmt *right, stmt *sel)
{
	//assert(0);
	//return left;
	(void)fe;
	(void)right;
	(void)sel;
	list *l = sa_list(be->mvc->sa);
	for(node *n = left->op4.lval->h; n; n = n->next) {
		stmt *s = n->data, *ns = s;
		while(ns->type == st_alias)
			ns = ns->op1;
		if (ns->type == st_list) {
			for(node *m = ns->op4.lval->h; m; m = m->next)
				append(l, m->data);
		} else {
			append(l, s);
		}
	}
	return stmt_list(be, l);
}

stmt *
nested_stmts(backend *be, sql_exp *e, node **M)
{
	assert(is_nested(e));
	node *m = *M;
	list *r = sa_list(be->mvc->sa);
	list *exps = e->f;

	if (!list_empty(exps)) {
		for (node *n = exps->h; n && m; n = n->next) {
			sql_exp *e = n->data;
			if (e->type == e_column && e->f) {
				stmt *s = nested_stmts(be, e, &m);
				s = stmt_alias(be, s, e->alias.label, exp_relname(e), exp_name(e));
				s->subtype = *exp_subtype(e);
				s->nested = true;
				append(r, s);
			} else {
				stmt *s = m->data;
				s = stmt_alias(be, s, e->alias.label, exp_relname(e), exp_name(e));
				m = m->next;
				append(r, s);
			}
		}
	}
	*M = m;
	stmt *s = stmt_list(be, r);
	s->nrcols = 3;
	s->nested = true;
	s->subtype = *exp_subtype(e);
	s->multiset = s->subtype.multiset;
	return s;
}

stmt *
rel2bin_subtable(backend *be, sql_table *t, stmt *dels, sql_column *c, node *cn, list *exps)
{
	mvc *sql = be->mvc;
	list *l = sa_list(sql->sa);
	stmt *col = NULL;

	if (c->type.multiset && (c->type.multiset != MS_VECTOR)) {
		t = mvc_bind_table(sql, c->t->s, c->storage_type);
		if (!t)
			return NULL;
		dels = stmt_tid(be, t, false);
		cn = NULL;
	}
	for (node *en = exps->h; en; en = en->next) {
		sql_exp *exp = en->data;
		sql_alias *rname = exp_relname(exp)?exp_relname(exp):exp->l;
		const char *oname = exp->r;
		stmt *s = NULL;

		assert(!is_func(exp->type));
		if (oname[0] == '%' && strcmp(oname, TID) == 0) {
			/* tid function  sql.tid(t) */

			if (col)
				s = stmt_mirror(be, col);
			else {
				s = dels?dels:stmt_tid(be, t, 0);
				dels = NULL;
			}
		} else if (oname[0] == '%') {
			sql_idx *i = find_sql_idx(t, oname+1);

			/* do not include empty indices in the plan */
			if ((hash_index(i->type) && list_length(i->columns) <= 1) || !idx_has_column(i->type))
				continue;
			s = stmt_idx(be, i, dels, dels->partition);
		} else {
			cn = find_next_sql_column(t, cn, oname);
			assert(cn);
			sql_column *c = cn->data;
			if (exp->f && (c->type.multiset || c->type.type->composite)) {
				s = rel2bin_subtable(be, t, dels, c, cn, exp->f);
				if (!s)
					return s;
				s->nested = true;
				if (s && s->type == st_list
					   	&& c->type.multiset
					   	&& (c->type.multiset != MS_VECTOR)) { /* keep rowid at the end */
					stmt *ls = s->op4.lval->t->data;
					stmt *ns = stmt_col(be, c, dels, dels->partition);
					ns->subtype = ls->subtype; // TODO find correct type of rowid/msid (don't use msnr type
					list_append(s->op4.lval, ns);
					s->nr = ns->nr;
					s->subtype = *exp_subtype(exp);
					s->multiset = s->subtype.multiset;
				} else if (s && s->type == st_list
					   	&& (c->type.type->composite || c->type.multiset != MS_VECTOR)) {
					s->subtype = *exp_subtype(exp);
				}
			} else {
				s = stmt_col(be, c, dels, dels->partition);
			}
		}
		s = stmt_alias(be, s, exp->alias.label, rname, exp_name(exp));
		list_append(l, s);
	}
	return stmt_list(be, l);
}

bool
stmt_is_nested(stmt *b)
{
	return b->nested;
}

bool
has_nested(list *l)
{
	if (list_empty(l))
		return false;
	for(node *n = l->h; n; n = n->next) {
		stmt *s = n->data;
		if (s->nested)
			return true;
	}
	return false;
}

