/*
 * SPDX-License-Identifier: MPL-2.0
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0.  If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * For copyright information, see the file debian/copyright.
 */

#ifndef _REL_NESTED_H_
#define _REL_NESTED_H_

#include "sql_statement.h"
#include "mal_backend.h"

extern stmt *stmt_from_varchar(backend *be, stmt *v, stmt *sel, sql_subtype *t);
extern stmt *stmt_from_json(backend *be, stmt *v, stmt *sel, sql_subtype *t);
extern stmt * stmt_to_json(backend *be, stmt *v, stmt *sel, sql_subtype *f, sql_subtype *t);

extern stmt *nstmt_create(backend *be, sql_subtype *st, stmt *bcol, list *nlist);

typedef stmt *(*fstmt)(backend *be, stmt *op1, stmt *op2);
extern stmt *stmt_nest(backend *be, stmt *op1, stmt *op2, fstmt call);
extern stmt *stmt_nested(backend *be, stmt *new_base, stmt *op2, fstmt call);	/* propagate the call through the
																				   elements of the nested structures,
																				   keeps resulting nested attributes in
																				   the new_base and
																				   returns new_base */
extern stmt *stmt_nested_project(backend *be, stmt *b, stmt *nested_obj);
extern list *unnest_stmt(stmt *o);
extern list *unnest_stmt_deep(stmt *o);
extern stmt *nested_rowid(stmt *o);	/* if nested return the rowid stmt */

extern int nested_len(list *l);
extern int composite_type_resultsize(sql_subtype *t);

extern stmt* exp2bin_vector(backend *be, sql_exp *e, stmt *left, stmt *sel);
extern stmt* exp2bin_multiset(backend *be, sql_exp *fe, stmt *left, stmt *right, stmt *sel);
extern stmt* rel2bin_subtable(backend *be, sql_table *t, stmt *dels, sql_column *c, stmt *bcol, node *cn, sql_exp *bexp);

extern bool has_nested(list *l);
extern bool stmt_is_nested(stmt *b);
extern bool stmt_has_nested_objs(stmt *o);

extern void nested_map_nids(stmt *ns, sql_exp *ne);
extern stmt *nested_packn(backend *be, stmt *c, stmt *nr);
extern stmt *nested_pack_add(backend *be, stmt *c, stmt *a);

extern stmt *stmt_renumber(backend *be, stmt *rid, stmt *msid, stmt *p);

#endif /* _REL_NESTED_H_ */
