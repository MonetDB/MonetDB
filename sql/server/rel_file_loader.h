/*
 * SPDX-License-Identifier: MPL-2.0
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0.  If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * For copyright information, see the file debian/copyright.
 */

#ifndef _REL_FILE_LOADER_H_
#define _REL_FILE_LOADER_H_

#include "sql_types.h"
#include "sql_mvc.h"

typedef enum pushdown_mode {
	PUSHDOWN_NONE = 0,
	PUSHDOWN_PRUNE,	/* hint: loader may skip chunks, relational plan must keep filter */
	PUSHDOWN_EXACT	/* loader guarantees filter, relational plan may remove it */
} pushdown_mode;

typedef str (*fl_add_types_fptr)(mvc *sql, sql_subfunc *f, char *filename, list *in_exps, list *res_exps, char *name, lng *est);
typedef void *(*fl_load_fptr)(void *be, sql_subfunc *f, char *filename, list *in_exps, sql_exp *topn, list *pushdown); /* use void * as both return type and be argument are unknown types at this layer */
typedef pushdown_mode (*fl_supports_pushdown_fptr)(sql_subfunc *f, sql_exp *e);

typedef struct file_loader_t {
	char *name;
	fl_add_types_fptr add_types;
	fl_load_fptr load;
	fl_supports_pushdown_fptr supports_pushdown;
} file_loader_t;

sql_export int fl_register(char *name, fl_add_types_fptr add_types, fl_load_fptr fl_load, fl_supports_pushdown_fptr supports_pushdown);
sql_export void fl_unregister(char *name);
extern file_loader_t* fl_find(char *name);

extern void fl_exit(void);

#endif /*_REL_FILE_LOADER_H_*/
