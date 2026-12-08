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

typedef stmt *(*fstmt)(backend *be, stmt *op1, stmt *op2);
extern stmt *stmt_nest(backend *be, stmt *op1, stmt *op2, fstmt call);
extern list *unnest_stmt(stmt *o);
extern list *unnest_stmt_deep(stmt *o);
extern stmt *nested_stmts(backend *be, sql_exp *e, node **M);

extern int nested_len(list *l);
extern int composite_type_resultsize(sql_subtype *t);

extern stmt* exp2bin_vector(backend *be, sql_exp *e, stmt *left, stmt *sel);
extern stmt* exp2bin_multiset(backend *be, sql_exp *fe, stmt *left, stmt *right, stmt *sel);
extern stmt* rel2bin_subtable(backend *be, sql_table *t, stmt *dels, sql_column *c, node *cn, list *exps);

extern bool has_nested(list *l);
extern bool stmt_is_nested(stmt *b);

#endif /* _REL_NESTED_H_ */
