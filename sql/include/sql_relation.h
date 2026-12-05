/*
 * SPDX-License-Identifier: MPL-2.0
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0.  If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * For copyright information, see the file debian/copyright.
 */

#ifndef SQL_RELATION_H
#define SQL_RELATION_H

#include "sql_catalog.h"

typedef enum prop_kind {
	PROP_COUNT,     /* Number of expect rows for the relation */
	PROP_NUNIQUES,  /* Estimated number of distinct rows for the expression */
	PROP_MIN,       /* min value if available */
	PROP_MAX,       /* max value if available */
	PROP_JOINIDX,   /* could use join idx */
	PROP_HASHIDX,   /* is hash idx */
	PROP_HASHCOL,   /* could use hash idx */
	PROP_UKEY,		/* p = list of exps */
	PROP_REMOTE,    /* uri for remote execution */
	PROP_USED,      /* number of times exp is used */
	PROP_GROUPINGS, /* used by ROLLUP/CUBE/GROUPING SETS, value contains the list of sets */
	PROP_NESTED,     /* used by basetable too pass the nested table name */
	PROP_UNNEST,    /* used by UNNEST function, value contains the unnest expression */
	PROP_UNNESTING,	/* used by unnesting rewriter */
	PROP_SELECTIVITY,	/* selectivity estimate for predicates (dbl, 0.0-1.0) */
	PROP_HASH,		/* an hash for the relational sub graph */
	PROP_PUSHDOWN,		/* pushed-down select predicates for file/proto loader (list of exps), pruning hint by default */
} prop_kind;

typedef struct prop {
	prop_kind kind;  /* kind of property */
	sqlid id;		/* optional id of object involved */
	union {
		BUN lval; /* property with simple counts */
		dbl dval; /* property with estimate */
		void *pval; /* property value */
	} value;
	list *exps;
	struct prop *p; /* some relations may have many properties, which are kept in a chain list */
} prop;

/* for REMOTE prop we need to keep a list with tids and uris for the remote tables */
typedef struct tid_uri {
	sqlid id;
	const char* uri;
} tid_uri;


typedef enum expression_type {
	e_atom,
	e_column,
	e_cmp,
	e_func,
	e_aggr,
	e_convert,
	e_psm
} expression_type;

#define CARD_ATOM 1
#define CARD_AGGR 2
#define CARD_MULTI 3

typedef struct sql_alias {
	int label;
	struct sql_alias *parent;
	const char *name;
} sql_alias;

typedef struct sql_var_name {
	const char *name;
	const char *sname;
} sql_var_name;

typedef struct expression {
	expression_type type;	/* atom, cmp, func/aggr */
	sql_alias alias;
	void *l;
	void *r;
	void *f;	/* func's and aggr's, also e_cmp may have have 2 arguments */
	unsigned short flag; /* cmp types, PSM types/level */
	unsigned short tmp;
	int nid;
	unsigned int
	 card:2,	/* card (0 truth value!) (1 atoms) (2 aggr) (3 multi value) */
	 freevar:8,	/* free variable, ie binds to the upper dependent join */
	 intern:1,		/* mark as internal expression, for example count aggregation for number of rows affected */
	 selfref:1,		/* set when the expression references a expression in the same projection list */
	 anti:1,
	 partitioning:1,	/* partitioning */
	 ascending:1,	/* order direction */
	 nulls_last:1,	/* return null after all other rows */
	 zero_if_empty:1, 	/* in case of partial aggregator computation, some aggregators need to return 0 instead of NULL */
	 distinct:1,

	 semantics:1,	/* is vs = semantics (nil = nil vs unknown != unknown), ranges with or without nil, aggregation with or without nil */
	 any:1,			/* = vs any semantics (keep nil results) */
	 need_no_nil:1,
	 has_no_nil:1,
	 unique:1,	/* expression has unique values, but it may have multiple NULL values! */
	 row:1,		/* e_atom ->f is a list of values or a list of attributes aka a row/tuple */

	 base:1,
	 virt:1,
	 ref:1,		/* used to indicate an other expression may reference this one */
	 used:1,	/* used for quick dead code removal */
	 symmetric:1; /* compare between symmetric */
	sql_subtype	tpe;
	int shared;		/* shared variable */
	prop *p;	/* properties for the optimizer */
	str comment;
} sql_exp;

#define TABLE_PROD_FUNC		1
#define TABLE_FROM_RELATION	2
#define TRIGGER_WRAPPER		4

#define IS_TABLE_PROD_FUNC(X)  ((X & TABLE_PROD_FUNC) == TABLE_PROD_FUNC)

/* or-ed with the above TABLE_PROD_FUNC */
#define OUTER_ZERO		32

/* We need bit wise exclusive numbers as we merge the level also in the flag */
#define PSM_SET 1
#define PSM_VAR 2
#define PSM_RETURN 4
#define PSM_WHILE 8
#define PSM_IF 16
#define PSM_REL 32
#define PSM_EXCEPTION 64

#define SET_PSM_LEVEL(level)	(level<<8)
#define GET_PSM_LEVEL(level)	(level>>8)

typedef enum ddl_statement {
	ddl_output,
	ddl_list,
	ddl_psm,
	ddl_exception,
	ddl_create_seq,
	ddl_alter_seq,
	ddl_drop_seq,
	ddl_alter_table_add_range_partition,
	ddl_alter_table_add_list_partition,
	ddl_release,
	ddl_commit,
	ddl_rollback,
	ddl_trans,
	ddl_create_schema,
	ddl_drop_schema,
	ddl_create_table,
	ddl_drop_table,
	ddl_create_view,
	ddl_drop_view,
	ddl_drop_constraint,
	ddl_alter_table,
	ddl_create_type,
	ddl_drop_type,
	ddl_drop_index,
	ddl_create_function,
	ddl_drop_function,
	ddl_create_trigger,
	ddl_drop_trigger,
	ddl_grant_roles,
	ddl_revoke_roles,
	ddl_grant,
	ddl_revoke,
	ddl_grant_func,
	ddl_revoke_func,
	ddl_create_user,
	ddl_drop_user,
	ddl_alter_user,
	ddl_rename_user,
	ddl_create_role,
	ddl_drop_role,
	ddl_alter_table_add_table,
	ddl_alter_table_del_table,
	ddl_alter_table_set_access,
	ddl_comment_on,
	ddl_rename_schema,
	ddl_rename_table,
	ddl_rename_column,
	ddl_create_ustr,
	ddl_drop_ustr,
} ddl_statement;

typedef enum operator_type {
	op_basetable = 0,
	op_table,
	op_ddl,
	op_project,		/* includes order by */
	op_select,
	op_join,
	op_left,
	op_right,
	op_full,
	op_semi,
	op_anti,
	op_munion,
	op_inter,
	op_except,
	op_groupby,
	op_topn,
	op_sample,
	op_insert,	/* insert(l=table, r insert expressions) */
	op_update,	/* update(l=table, r update expressions) */
	op_delete,	/* delete(l=table, r delete expression) */
	op_truncate, /* truncate(l=table) */
	op_buildhash,
	op_probehash,
	op_partition
} operator_type;

#define is_atom(et) 		(et == e_atom)
/* a simple atom is a literal or on the query stack */
#define is_simple_atom(e) 	(is_atom((e)->type) && !(e)->r && !(e)->f)
#define is_values(e) 		((e)->type == e_atom && (e)->f)
#define is_row(e)			((e)->type == e_atom && (e)->f && (e)->row)
#define is_func(et) 		(et == e_func)
#define is_aggr(et) 		(et == e_aggr)
#define is_convert(et) 		(et == e_convert)
#define is_map_op(et) 		(et == e_func || et == e_convert)
#define is_compare(et) 		(et == e_cmp)
#define is_column(et)		(et != e_cmp)
#define is_alias(et) 		(et == e_column)
#define is_analytic(e) 		((e)->type == e_func && ((sql_subfunc*)(e)->f)->func->type == F_ANALYTIC)
#define is_nested(e)		(e->f && ((e)->type == e_convert || (e)->type == e_column))

#define is_base(op)  		(op == op_basetable || op == op_table)
#define is_basetable(op) 	(op == op_basetable)
#define is_ddl(op)	 		(op == op_ddl)
#define is_outerjoin(op) 	(op == op_left || op == op_right || op == op_full)
#define is_left(op) 		(op == op_left)
#define is_right(op) 		(op == op_right)
#define is_full(op) 		(op == op_full)
#define is_innerjoin(op)	(op == op_join)
#define is_join(op) 		(op == op_join || is_outerjoin(op))
#define is_semi(op) 		(op == op_semi || op == op_anti)
#define is_joinop(op) 		(is_join(op) || is_semi(op))
#define is_select(op) 		(op == op_select)
#define is_set(op) 			(op == op_inter || op == op_except)
#define is_mset(op) 		(op == op_munion || op == op_inter || op == op_except)
#define is_inter(op) 		(op == op_inter)
#define is_except(op) 		(op == op_except)
#define is_munion(op) 		(op == op_munion)
#define is_simple_project(op) 	(op == op_project)
#define is_project(op) 		((op) == op_project || (op) == op_groupby || is_set(op) || is_munion(op) || (op) == op_partition)
#define is_groupby(op) 		(op == op_groupby)
#define is_topn(op) 		(op == op_topn)
#define is_modify(op) 	 	(op == op_insert || op == op_update || op == op_delete || op == op_truncate)
#define is_sample(op) 		(op == op_sample)
#define is_insert(op) 		(op == op_insert)
#define is_update(op) 		(op == op_update)
#define is_delete(op) 		(op == op_delete)
#define is_truncate(op) 	(op == op_truncate)
#define is_physical(op) 	((op) == op_buildhash || (op) == op_probehash || (op) == op_partition)

/* ZERO on empty sets, needed for sum (of counts)). */
#define zero_if_empty(e) 	((e)->zero_if_empty)
#define set_zero_if_empty(e) 	(e)->zero_if_empty = 1

/* NO NIL semantics of aggr operations */
#define need_no_nil(e) 		((e)->need_no_nil)
#define set_no_nil(e) 		(e)->need_no_nil = 1

/* does the expression (possibly) have nils */
#define has_nil(e)			((e)->has_no_nil==0)
#define set_has_no_nil(e) 	(e)->has_no_nil = 1
#define set_has_nil(e) 		(e)->has_no_nil = 0

#define is_partitioning(e) 	((e)->partitioning)
#define set_partitioning(e) ((e)->partitioning = 1)
#define is_ascending(e) 	((e)->ascending)
#define set_ascending(e) 	((e)->ascending = 1)
#define set_descending(e) 	((e)->ascending = 0)
#define nulls_last(e) 		((e)->nulls_last)
#define set_nulls_last(e) 	((e)->nulls_last=1)
#define set_nulls_first(e) 	((e)->nulls_last=0)
#define set_direction(e, dir) 	((e)->ascending = (dir&1), (e)->nulls_last = (dir&2)?1:0)

#define is_unique(e)		((e)->unique)
#define set_unique(e)		(e)->unique = 1
#define set_not_unique(e)	(e)->unique = 0
#define is_anti(e) 			((e)->anti)
#define set_anti(e)  		(e)->anti = 1
#define reset_anti(e)  		(e)->anti = 0
#define negate_anti(e)  		(e)->anti = !(e)->anti
#define is_semantics(e) 	((e)->semantics)
#define set_semantics(e) 	(e)->semantics = 1
#define is_any(e)			((e)->any)
#define set_any(e)			(e)->any = 1
#define reset_any(e)		(e)->any = 0
#define is_symmetric(e) 	((e)->symmetric)
#define set_symmetric(e) 	(e)->symmetric = 1
#define is_intern(e) 		((e)->intern)
#define set_intern(e) 		(e)->intern = 1
#define reset_intern(e) 	(e)->intern = 0
#define is_selfref(e) 		((e)->selfref)
#define set_selfref(e) 		(e)->selfref = 1
#define is_basecol(e) 		((e)->base)
#define set_basecol(e) 		(e)->base = 1

/* o is referenced by r */
#define is_referenced_by(o,r)	(r->nid && o->alias.label == r->nid)

#define has_label(e)  		((e)->alias.label > 0)

/* used for expressions and relations */
#define need_distinct(er) 	((er)->distinct)
#define set_distinct(er) 	(er)->distinct = 1
#define set_nodistinct(er)	(er)->distinct = 0

#define is_processed(rel) 	((rel)->processed)
#define set_processed(rel) 	(rel)->processed = 1
#define reset_processed(rel) 	(rel)->processed = 0
#define is_dependent(rel) 	((rel)->dependent)
#define set_dependent(rel) 	(rel)->dependent = 1
#define reset_dependent(rel) 	(rel)->dependent = 0
#define is_outer(rel)		((rel)->outer)
#define set_outer(rel)		(rel)->outer = 1
#define reset_outer(rel)	(rel)->outer = 0
#define is_single(rel) 		((rel)->single)
#define set_single(rel) 	(rel)->single = 1
#define reset_single(rel) 	(rel)->single = 0
#define set_recursive(rel) 	(rel)->recursive = 1
#define is_recursive(rel) 	((rel)->recursive)
#define set_dynamic(rel) 	(rel)->dynamic = 1
#define is_dynamic(rel) 	((rel)->dynamic)

#define is_freevar(e) 		((e)->freevar)
//#define set_freevar(e,level) 	(e)->freevar = level+1, (e)->unique=0
static inline  void set_freevar(sql_exp *e, int level)
{
	e->freevar = level+1;
	e->unique = 0;
}
#define reset_freevar(e) 	(e)->freevar = 0

#define rel_is_ref(rel)		(((sql_rel*)(rel))->ref.refcnt > 1)

typedef struct relation {
	sql_ref ref;

	operator_type op;
	void *l;
	void *r;
	list *exps;
	list *attr; /* attributes: mark-joins return extra attributes */
				/* later put all 'projection' attributes in here, ie for set ops, project/group/table/basetable by
				 * select/ (semi/anti/left/outer/right)join will use exps for predicates
				 * groupby will use exps for group by exps
				 * project can use exps for the order by bits
				 * topn/sample use exps for the input arguments of the limit/sample
				 */
	int nrcols;	/* nr of cols */
	unsigned int
	 card:2,	/* 0, 1 (row), 2 aggr, 3 */
	 dependent:1, 	/* dependent join */
	 distinct:1,
	 fv_distinct:1,	/* set during general unnest */
	 lunique:1,		/* left side of join unique */
	 runique:1,		/* right side of join unique */
	 processed:1,   /* fully processed or still in the process of building */
	 outer:1,	/* used as outer (ungrouped) */
	 grouped:1,	/* groupby processed all the group by exps */
	 single:1,
	 recursive:1,	/* recursive unions */
	 dynamic:1,		/* dynamic content (ie the double used base side of the recursive union) */
	 parallel:1,	/* suitable for parallel pipeline? */
	 partition:2,	/* partition input relation?
					 * 0 (no), 1 (left relation), 2 (right relation) */
	 oahash:2,		/* op_join: generate parallel OAHash join plan?
					 * 0 (no), 1 (hash left), 2 (hash right)
					 * op_basetable: generate parallel hash table plan
					 * op_buildhash, 1 means (anti) ie create bit matched, with nils already marked */
	 spb:1;			/* should this `rel` start a pipeline block? */
	/*
	 * Used by rewriters at rel_unnest, rel_optimizer and rel_distribute so a relation is not modified twice
	 * The list is kept at rel_optimizer_private.h Please update it accordingly
	 */
	uint16_t flag;
	uint16_t used;
	uint16_t nr_outers;
	int opt;
	prop *p;	/* properties for the optimizer, distribution */
} sql_rel;

#endif /* SQL_RELATION_H */
