/*
 * SPDX-License-Identifier: MPL-2.0
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0.  If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * For copyright information, see README.rst in the top level directory.
 */

#ifndef _REL_PROTO_LOADER_H_
#define _REL_PROTO_LOADER_H_

#include "sql_types.h"
#include "sql_mvc.h"
#include "rel_file_loader.h" /* for pushdown_mode */

typedef str (*pl_add_types_fptr)(mvc *sql, sql_subfunc *f, char *url, list *in_exps, list *res_exps, char *name);
typedef void *(*pl_load_fptr)(void *be, sql_subfunc *f, char *url, list *in_exps, sql_exp *topn, list *pushdown); /* use void * as both return type and be argument are unknown types at this layer */
typedef pushdown_mode (*pl_supports_pushdown_fptr)(sql_subfunc *f, sql_exp *e);

typedef struct proto_loader_t {
	char *name;
	pl_add_types_fptr add_types;
	pl_load_fptr load;
	pl_supports_pushdown_fptr supports_pushdown;
} proto_loader_t;

sql_export int pl_register(const char *name, pl_add_types_fptr add_types, pl_load_fptr pl_load, pl_supports_pushdown_fptr supports_pushdown);
sql_export void pl_unregister(const char *name);

extern proto_loader_t* pl_find(const char *name);
extern void pl_exit(void);

#endif /*_REL_PROTO_LOADER_H_*/
