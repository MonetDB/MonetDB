
#include "monetdb_config.h"

#include "rel_exp.h"
#include "rel_nested.h"
#include "rel_bin.h"
#include "mal.h"

typedef struct result_subtype {
	sql_subtype *st;
	bool multiset; /* multiset id */
	int label;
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
		if (s->nested) {
			nr += nested_len(unnest_stmt(s)) + 1;
			if (s->multiset && s->multiset != MS_VECTOR)
				nr++;
		} else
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
				tps[i].st = t;
				tps[i].multiset = false;
			}
		} else {
			q = pushReturn(be->mb, q, newTmpVariable(be->mb, newBatType(t->type->localtype)));
			tps[i].st = t;
			tps[i++].multiset = false;
		}
		if (t->multiset && (t->multiset != MS_VECTOR)) { /* msid */
			q = pushReturn(be->mb, q, newTmpVariable(be->mb, newBatType(TYPE_int)));
			tps[i].st = sql_fetch_localtype(TYPE_int);
			tps[i++].multiset = true;
		}
		if (t->multiset == MS_ARRAY) { /* msnr */
			q = pushReturn(be->mb, q, newTmpVariable(be->mb, newBatType(TYPE_int)));
			tps[i].st = sql_fetch_localtype(TYPE_int);
			tps[i++].multiset = false;
		}
		/* end with the rowid */
		if (t->multiset == MS_ARRAY || t->multiset == MS_SETOF) { /* id col : rowid */
			q = pushReturn(be->mb, q, newTmpVariable(be->mb, newBatType(TYPE_int)));
			tps[i].st = sql_fetch_localtype(TYPE_int);
			tps[i++].multiset = true;
		}
	} else {
		q = pushReturn(be->mb, q, newTmpVariable(be->mb, newBatType(t->type->localtype)));
		tps[i].st = t;
		tps[i++].multiset = false;
	}
	return i;
}

bool
stmt_has_nested_objs(stmt *o)
{
	if (o && o->nested && o->op4.lval && o->type != st_alias)
		return true;
	return false;
}

list *
unnest_stmt(stmt *o)
{
	while (o->type == st_alias)
		o = o->op1;
	assert(stmt_has_nested_objs(o));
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

stmt *
nstmt_create(backend *be, sql_subtype *st, stmt *bcol, list *nlist)
{
	stmt *ncol = stmt_create(be->mvc->sa, st_list);
	ncol->subtype = *st;
	if (st->multiset && st->multiset != MS_VECTOR) /* todo check ms_vector into composite */
		ncol->multiset = st->multiset;
	ncol->op1 = bcol;
	ncol->op4.lval = nlist;
	ncol->nested = true;
	ncol->nrcols = 1;
	ncol->label = bcol->label;
	if (st->multiset && st->multiset != MS_VECTOR) {
		ncol->nr = bcol->nr;
		ncol->multiset = st->multiset;
	} else {
		stmt *f = nlist->h->data;
		ncol->nr = f->nr;
		ncol->composite = true;
	}
	return ncol;
}

static stmt *
nested_result(backend *be, InstrPtr q, int *cur, sql_subtype *t, result_subtype *tps, int nrcols)
{
	list *r = NULL;
	stmt *res = NULL;
	int i = *cur;

	if (t->multiset || t->type->composite)
		r = sa_list(be->mvc->sa);
	if (t->type->composite) {
		for(node *n = t->type->d.fields->h; n; n = n->next) {
			sql_arg *f = n->data;
			stmt *br = nested_result(be, q, cur, &f->type, tps, nrcols);
			append(r, br);
		}
		i = *cur;
	} else {
		assert(tps[i].st == t);
		stmt *br = stmt_blackbox_result(be, q, i, tps[i].st);
		i++;
		if (r)
			append(r, br);
		else
			res = br;
	}
	if (t->multiset && t->multiset != MS_VECTOR) {
		stmt *br = stmt_blackbox_result(be, q, i, tps[i].st);
		i++;
		append(r, br);
	}
	if (t->multiset == MS_ARRAY) {
		stmt *br = stmt_blackbox_result(be, q, i, tps[i].st);
		i++;
		append(r, br);
	}
	if (t->multiset && t->multiset != MS_VECTOR) { /* rowid */
		stmt *br = stmt_blackbox_result(be, q, i, tps[i].st);

		i++;
		*cur = i;
		return nstmt_create(be, t, br, r);
	} else if (t->type->composite || t->multiset == MS_VECTOR) {
		stmt *br = stmt_create(be->mvc->sa, st_none);
		br->virt = true;
		br->composite = true;
		br->subtype = *t;
		*cur = i;
		return nstmt_create(be, t, br, r);
	}
	*cur = i;
	if (res)
		return res;
	assert(0);
	return stmt_list(be, r);
}

stmt *
stmt_from_json(backend *be, stmt *v, stmt *sel, sql_subtype *t)
{
	(void)sel;
	int nrcols = composite_type_resultsize(t);
	result_subtype *tps = SA_NEW_ARRAY(be->mvc->sa, result_subtype, nrcols);

	/* returns set of bats, 1 bat for a value, 4 bats for an array [ element, ms_id, ms_nr, rowid ], where elements
	 * could be nested again */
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
	pushInstruction(be->mb, q);

	bool enabled = ma_get_eb(be->mvc->sa)->enabled;
	ma_get_eb(be->mvc->sa)->enabled = false;
	int cur = 0;
	stmt *s = nested_result(be, q, &cur, t, tps, nrcols);
	ma_get_eb(be->mvc->sa)->enabled = enabled;
	if(!s) {
		freeInstruction(be->mb, q);
		goto bailout;
	}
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
	pushInstruction(be->mb, q);
	int cur = 0;
	bool enabled = ma_get_eb(be->mvc->sa)->enabled;
	ma_get_eb(be->mvc->sa)->enabled = false;
	stmt *s = nested_result(be, q, &cur, t, tps, nrcols);
	ma_get_eb(be->mvc->sa)->enabled = enabled;
	if(!s) {
		freeInstruction(be->mb, q);
		goto bailout;
	}
	s->subtype = *t;
	s->nested = true;
	s->multiset = t->multiset;
	return s;
bailout:
	if (ma_get_eb(be->mvc->sa)->enabled)
		eb_error(ma_get_eb(be->mvc->sa), be->mvc->errstr[0] ? be->mvc->errstr : be->mb->errors ? be->mb->errors : *GDKerrbuf ? GDKerrbuf : "out of memory", 1000);
	return NULL;
}

static bool
stmt_is_ms(stmt *b)
{
	return b->nested && b->multiset && b->multiset != MS_VECTOR;
}

static stmt *
stmt_nest2(backend *be, stmt *op1, stmt *op2, fstmt call)
{
	list *ops1 = unnest_stmt(op1);
	list *ops2 = unnest_stmt(op2);
	list *nops = sa_list(be->mvc->sa);
	sql_subtype *st = tail_type(op2);
	bool propagate = (st->multiset == MS_VECTOR) || (!st->multiset && st->type->composite);
	stmt *rowid1 = nested_rowid(op1);
	if (stmt_is_ms(op1)) {
		stmt *rowid2 = nested_rowid(op2);
		rowid1 = call(be, rowid1, rowid2);
	}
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
	stmt *s = nstmt_create(be, st, rowid1, nops);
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
	stmt *rowid = nested_rowid(op1);
	if (rowid && !stmt_is_nested(rowid))
		rowid = call(be, rowid, op2);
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
	stmt *s = nstmt_create(be, st, rowid, nops);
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

stmt *
stmt_nested(backend *be, stmt *b, stmt *nested_obj, fstmt call)
{
	list *nl = sa_list(be->mvc->sa);
	stmt *n = nested_obj;
	assert(n->nested && n->op1 && n->op4.lval);
	for(node *nn = n->op4.lval->h; nn; nn = nn->next) {
		stmt *i = nn->data;
		stmt *oi = i;
		i = call(be, b, i);
		i->nested = oi->nested;
		i->subtype = *tail_type(oi);
		i->tname = oi->tname;
		i->cname = oi->cname;
		i->label = oi->label;
		append(nl, i);
	}
	assert(b->op4.lval == NULL);
	b->op4.lval = nl;
	b->nested = true;
	return b;
}

static stmt *
nested_get_ms_id(stmt *nested)
{
	list *elems = unnest_stmt(nested);
	stmt *t = elems->t->data;

	if (nested->subtype.multiset == MS_SETOF)
		return t;
	else if (nested->subtype.multiset == MS_ARRAY)
		return list_fetch(elems, list_length(elems)-2);
	assert(0);
	return t;
}

stmt *
nested_rowid(stmt *o)
{
	while(o && o->nested && o->op1)
		o = o->op1;
	return o;
}

static stmt *
stmt_nested_project_intern(backend *be, stmt *b, stmt *msid)
{
	InstrPtr q = newStmt(be->mb, nestedRef, projectRef);
	q = pushArgument(be->mb, q, b->nr);
	q = pushArgument(be->mb, q, msid->nr);
	pushInstruction(be->mb, q);
	stmt *nb = stmt_create(be->mvc->sa, st_join);
	nb->q = q;
	nb->nr = q->argv[0];
	nb->nested = true;
	nb->op1=b;
	nb->op2=msid;
	return nb;
}

stmt *
stmt_nested_project(backend *be, stmt *b, stmt *nested_obj)
{
	if (b == NULL || nested_obj == NULL || b->nr < 0 || nested_obj->nr < 0)
		return NULL;
	/* get ms_id (or composite stmt) */
	if (!stmt_is_ms(nested_obj)) { /* composite */
		stmt *composite = nested_rowid(nested_obj);

		list *nl = sa_list(be->mvc->sa);
		stmt *n = nested_obj;
		assert(n->nested && n->op1 && unnest_stmt(n));
		for(node *nn = unnest_stmt(n)->h; nn; nn = nn->next) {
			stmt *i = nn->data;
			stmt *oi = i;
			i = stmt_project(be, b, i);
			i->nested = oi->nested;
			i->subtype = *tail_type(oi);
			i->tname = oi->tname;
			i->cname = oi->cname;
			i->label = oi->label;
			append(nl, i);
		}
		return nstmt_create(be, &nested_obj->subtype, composite, nl);
	} else {
		stmt *rowid = nested_rowid(nested_obj);
		b = stmt_project(be, b, rowid);
		stmt *ms_id = nested_get_ms_id(nested_obj);
		stmt *project = stmt_nested_project_intern(be, b, ms_id);

		list *nl = sa_list(be->mvc->sa);
		stmt *n = nested_obj;
		assert(n->nested && n->op1 && unnest_stmt(n));
		for(node *nn = unnest_stmt(n)->h; nn; nn = nn->next) {
			stmt *i = nn->data;
			stmt *oi = i;
			i = stmt_project(be, project, i);
			i->nested = oi->nested;
			i->subtype = *tail_type(oi);
			i->tname = oi->tname;
			i->cname = oi->cname;
			i->label = oi->label;
			append(nl, i);
		}
		return nstmt_create(be, &nested_obj->subtype, b, nl);
	}
}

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
rel2bin_subtable(backend *be, sql_table *t, stmt *bdels, sql_column *c, stmt *bcol, node *cn, sql_exp *bexp)
{
	list *exps = bexp->f;
	mvc *sql = be->mvc;
	list *l = sa_list(sql->sa);
	stmt *col = NULL;
	stmt *dels = bdels;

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
				s = rel2bin_subtable(be, t, dels, c, NULL, cn, exp);
				if (!s)
					return s;
			} else {
				s = stmt_col(be, c, dels, dels->partition);
			}
		}
		s = stmt_alias(be, s, exp->alias.label, rname, exp_name(exp));
		list_append(l, s);
	}
	/* create nested stmt, ie op1 (base col), op4 list */
	if (!bcol) {
		if (c->type.multiset && (c->type.multiset != MS_VECTOR)) {
			bcol = stmt_col(be, c, bdels, bdels->partition);
		} else {
			bcol = stmt_list(be, l);
			bcol->virt = true;
		}
	}
	if (bcol)
		bcol = nstmt_create(be, exp_subtype(bexp), bcol, l);
	return bcol;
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

void
nested_map_nids(stmt *ns, sql_exp *ne)
{
	/* output list remap nids */
	if (ne->f) {
		list *nexps = ne->f;
		list *nstms = unnest_stmt(ns);
		for(node *n = nexps->h, *m = nstms->h; n && m; n = n->next, m = m->next) {
			sql_exp *nne = n->data;
			stmt *nns = m->data;
			if (nne->f)
				nested_map_nids(nns, nne);
			else
				nns->label = nne->alias.label;
		}
		ns->label = ne->alias.label;
		ns = nested_rowid(ns);
		ns->label = ne->alias.label;
	}
}

stmt *
stmt_renumber(backend *be, stmt *rowids, stmt *msid, stmt *p)
{
	/* call next_value_ms */
	InstrPtr r = newStmt(be->mb, batsqlRef, "next_value_ms");
	r = pushReturn(be->mb, r, newTmpVariable(be->mb, TYPE_int));
	r = pushArgument(be->mb, r, rowids->nr);
	if (p)
		r = pushArgument(be->mb, r, p->flag);
	else
		r = pushInt(be->mb, r, 0); /* start from 1 */
	pushInstruction(be->mb, r);

	/* call renumber */
	InstrPtr q = newStmt(be->mb, batsqlRef, "renumber");
	q = pushArgument(be->mb, q, msid->nr);
	q = pushArgument(be->mb, q, rowids->nr);
	q = pushArgument(be->mb, q, getArg(r, 0));
	pushInstruction(be->mb, q);

	/* now update msid and rowids */
	rowids->q = r;
	rowids->nr = getArg(r, 0);
	if (r)		/* pass the counter to the next call of next_value_ms */
		rowids->flag = getArg(r, 1);
	msid->nr = getArg(q, 0);
	return rowids;
}

static int
renumber(backend *be, stmt *p, stmt *c)
{
	/* next_value_ms + renumber */
	stmt *rowids = nested_rowid(c);
	stmt *msid = nested_get_ms_id(c);

	rowids = stmt_renumber(be, rowids, msid, p);
	return getArg(rowids->q, 1);
}

stmt *
nested_packn( backend *be, stmt *c, stmt *nr)
{
	int ctnr = 0;
	stmt *rowid = nested_rowid(c);
	if (c->subtype.multiset) {
		ctnr = renumber(be, NULL, c);
		rowid = stmt_packn(be, rowid, nr);
	}

	list *ops = unnest_stmt(c);
	list *nops = sa_list(be->mvc->sa);
	sql_subtype *st = tail_type(c);
	for(node *n = ops->h; n; n = n->next) {
		stmt *i = n->data, *oi = i;

		i = stmt_packn(be, oi, nr);
		i->nested = oi->nested;
		i->subtype = *tail_type(oi);
		i->tname = oi->tname;
		i->cname = oi->cname;
		i->label = oi->label;
		append(nops, i);
	}
	stmt *r = nstmt_create(be, st, rowid, nops);

	r->tname = c->tname;
	r->cname = c->cname;
	r->label = c->label;
	if (c->type == st_alias)
		r = stmt_alias(be, r, c->label, c->tname, c->cname);

	if (r && ctnr)
		r->flag = ctnr;
	return r;
}

stmt *
nested_pack_add(backend *be, stmt *c, stmt *a)
{
	int ctnr = 0;
	stmt *irowid = nested_rowid(c);
	stmt *rowid = nested_rowid(a);
	if (c->subtype.multiset) {
		ctnr = renumber(be, c, a);
		rowid = stmt_pack_add(be, irowid, rowid);
	}
	list *ops1 = unnest_stmt(c);
	list *ops2 = unnest_stmt(a);
	list *nops = sa_list(be->mvc->sa);
	sql_subtype *st = tail_type(a);
	for(node *n = ops1->h, *m = ops2->h; n && m; n = n->next, m = m->next) {
		stmt *i1 = n->data, *i2 = m->data;
		stmt *i = i2, *oi = i;
		i = stmt_pack_add(be, i1, oi);
		i->nested = oi->nested;
		i->subtype = *tail_type(oi);
		i->tname = oi->tname;
		i->cname = oi->cname;
		i->label = oi->label;
		append(nops, i);
	}
	stmt *r = nstmt_create(be, st, rowid, nops);
	r->tname = a->tname;
	r->cname = a->cname;
	r->label = a->label;
	if (a->type == st_alias)
		r = stmt_alias(be, r, a->label, a->tname, a->cname);
	if (r && ctnr)
		r->flag = ctnr;
	return r;
}
