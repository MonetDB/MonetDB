/*
 * SPDX-License-Identifier: MPL-2.0
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0.  If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 *
 * Copyright 2024 MonetDB Foundation;
 * Copyright August 2008 - 2023 MonetDB B.V.;
 * Copyright 1997 - July 2008 CWI.
 */

#include "monetdb_config.h"
#include "rel_file_loader.h"
#include "rel_exp.h"

#include "mal_instruction.h"
#include "mal_interpreter.h"
#include "mal_parser.h"
#include "mal_builder.h"
#include "mal_namespace.h"
#include "mal_exception.h"
#include "mal_linker.h"
#include "mal_backend.h"
#include "sql_types.h"
#include "rel_bin.h"
#include "json.h"
#include "mutils.h"

#ifdef HAVE_FCNTL_H
#include <fcntl.h>
#endif

#include <unistd.h>
// #include <glob.h> // not available on Windows


typedef struct JSONFileHandle {
	char *filename;
	int fd;
	size_t size;
} JSONFileHandle;


static JSONFileHandle *
json_open(const char *fname, allocator *sa)
{
	if (!sa)
		return NULL;
	int fd = MT_open(fname, O_RDONLY);
	if (fd < 0){
		// TODO add relevant trace component
		TRC_ERROR(SQL_EXECUTION, "Error opening file %s: %s", fname, strerror(errno));
		return NULL;
	}
	struct stat stb;
    if (MT_stat(fname, &stb) != 0) {
		TRC_ERROR(SQL_EXECUTION, "Error stat file %s: %s", fname, strerror(errno));
		close(fd);
		return NULL;
	}
	if (stb.st_size > 2000000000) {
		close(fd);
		TRC_ERROR(SQL_EXECUTION, "Error file %s: Too large", fname);
		return NULL;
	}

	JSONFileHandle *res = ma_alloc(sa, sizeof(JSONFileHandle));
	res->filename = ma_strdup(sa, fname);
	res->fd = fd;
	res->size = (size_t)stb.st_size;
	return res;
}


static void
json_close(JSONFileHandle *jfh)
{
	if (jfh && jfh->fd)
		close(jfh->fd);
}


static char *
read_json_file(allocator *ma, JSONFileHandle *jfh)
{
	char *content = NULL;
	if (jfh) {
		unsigned int length = (unsigned int)jfh->size;
		content = ma_zalloc(ma, length + 1);
		if (content) {
			ssize_t nbytes = read(jfh->fd, content, length);
			if (nbytes < 0)
				return NULL;
			content[length + 1] = '\0';
		}
	}
	return content;
}


static str
append_terms(allocator *sa, JSON *jt, BAT *b)
{
	str error = MAL_SUCCEED;
	size_t offset = 0;
	JSONterm *root = jt->elm, *t;
	char *v = NULL;
	int depth = 0;

	while(offset < (size_t) jt->free && !error) {
		t = jt->elm + offset;
		JSONterm *prev = offset > 0 ? jt->elm + (offset - 1) : NULL;
		switch(t->kind) {
			case JSON_ARRAY:
			case JSON_OBJECT:
				if ((root->kind == JSON_ARRAY && depth == 1) || root->kind == JSON_OBJECT) {
					v = ma_strndup(sa, t->value, t->valuelen);
					if (v) {
						if (BUNappend(b, v, false) != GDK_SUCCEED) {
							error = createException(SQL, "json.append_terms", "BUNappend failed!");
						}
					}
				}
				if ((prev && (prev->kind == JSON_ARRAY || prev->kind == JSON_VALUE)) || (prev==NULL && root->kind ==
							JSON_ARRAY))
					depth ++;
				break;
			case JSON_ELEMENT:
			case JSON_STRING:
			case JSON_NUMBER:
			case JSON_NULL:
				break;
			case JSON_VALUE:
				depth --;
				break;
			default:
				error = createException(SQL, "json.append_terms", "unknown json term");
				break;
		}
		offset +=1;
	}
	return error;
}


static str
json_relation(mvc *sql, sql_subfunc *f, char *filename, list *in_exps, list *res_exps, char *tname, lng *est)
{
	(void)in_exps;
	(void) filename;
	(void) est;
	char *res = MAL_SUCCEED;
	list *types = sa_list(sql->sa);
	list *names = sa_list(sql->sa);
	// use file name as columnn name ?
	char *cname = ma_strdup(sql->sa, "json");
	list_append(names, cname);
	sql_schema *jsons = mvc_bind_schema(sql, "sys");
	if (!jsons)
		return NULL;
	sql_subtype *st = SA_ZNEW(sql->sa, sql_subtype);
	st->digits = st->scale = 0;
	st->multiset = 0;
	st->type = schema_bind_type(sql, jsons, "json");
	list_append(types, st);
	sql_exp *ne = exp_column(sql->sa, a_create(sql->sa, tname), cname, st, CARD_MULTI, 1, 0, 0);
	set_basecol(ne);
	ne->alias.label = -(sql->nid++);
	list_append(res_exps, ne);
	f->tname = tname;
	f->res = types;
	f->coltypes = types;
	f->colnames = names;
	return res;
}


static void *
load_json(void *BE, sql_subfunc *f, char *filename, list *in_exps, sql_exp *topn, list *pushdown)
{
	(void)in_exps;
	(void) topn; // TODO include topn
	(void) pushdown;
	backend *be = BE;
	allocator *sa = be->mvc->sa;
	sql_subtype *tpe = f->res->h->data;
	const char *tname = f->tname;
	const char *cname = f->colnames->h->data;

	stmt *s = stmt_none(be);
	InstrPtr q = newStmt(be->mb, "json", "read_json");
	q = pushStr(be->mb, q, filename);
	pushInstruction(be->mb, q);
	s->nr = getDestVar(q);
	s->q = q;
	s->nrcols = 1;
	s->subtype = *tpe;
	// is alias essential here?
	s = stmt_alias(be, s, 1, a_create(sa, tname), cname);
	return s;
}

static void *
load_ndjson(void *BE, sql_subfunc *f, char *filename, list *in_exps, sql_exp *topn, list *pushdown)
{
	(void)in_exps;
	(void) topn; // TODO include topn
	(void) pushdown;
	backend *be = BE;
	allocator *sa = be->mvc->sa;
	sql_subtype *tpe = f->res->h->data;
	const char *tname = f->tname;
	const char *cname = f->colnames->h->data;

	stmt *s = stmt_none(be);
	InstrPtr q = newStmt(be->mb, "json", "read_ndjson");
	q = pushStr(be->mb, q, filename);
	pushInstruction(be->mb, q);
	s->nr = getDestVar(q);
	s->q = q;
	s->nrcols = 1;
	s->subtype = *tpe;
	// is alias essential here?
	s = stmt_alias(be, s, 1, a_create(sa, tname), cname);
	return s;
}

static int TYPE_json;


static str
JSONprelude(Client cntxt, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	(void)cntxt; (void)mb; (void)stk; (void)pci;
	TYPE_json = ATOMindex("json");

	fl_register("json", &json_relation, &load_json, NULL);
	fl_register("ndjson", &json_relation, &load_ndjson, NULL);
	return MAL_SUCCEED;
}


static str
JSONepilogue(void *ret)
{
	fl_unregister("json");
	fl_unregister("ndjson");
	(void)ret;
	return MAL_SUCCEED;
}


static str
JSONread_json(Client cntxt, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	(void) cntxt; (void) mb;
	char *msg = MAL_SUCCEED;
	allocator *ta = MT_thread_getallocator();
	allocator_state ta_state = ma_open(ta);
	char *fname = *(str*)getArgReference(stk, pci, pci->retc);
	JSONFileHandle *jfh = json_open(fname, ta);
	const char* json_str = NULL;
	JSON *jt = NULL;
	BAT *b = NULL;
	if (!jfh) {
		msg = createException(SQL, "json.read_json", "Failed to open file %s", fname);
		ma_close(&ta_state);
		return msg;
	}
	json_str = read_json_file(ta, jfh);
	json_close(jfh);
	if (json_str)
		jt = JSONparse(ta, json_str);
	if (jt) {
		if (jt->error == NULL) {
			b = COLnew(0, TYPE_json, 0, TRANSIENT);
			if ((msg = append_terms(ta, jt, b)) == MAL_SUCCEED) {
				bat *res = getArgReference_bat(stk, pci, 0);
				*res = b->batCacheid;
				BBPkeepref(b);
			} else
				BBPreclaim(b);
		} else {
			msg = ma_strdup(mb->ma, jt->error);
		}
		//JSONfree(jt);
	} else {
		msg = createException(SQL, "json.read_json", "JSONparse error");
	}
	ma_close(&ta_state);
	return msg;
}


static str
JSONread_ndjson(Client cntxt, MalBlkPtr mb, MalStkPtr stk, InstrPtr pci)
{
	(void) cntxt; (void) mb;
	char *msg = MAL_SUCCEED;
	allocator *ta = MT_thread_getallocator();
	allocator_state ta_state = ma_open(ta);
	char *fname = *(str*)getArgReference(stk, pci, pci->retc);
	JSONFileHandle *jfh = json_open(fname, ta);
	if (!jfh) {
		msg = createException(SQL, "json.read_ndjson", "Failed to open file %s", fname);
		ma_close(&ta_state);
		return msg;
	}
	char *content = read_json_file(ta, jfh);
	json_close(jfh);
	BAT *b = COLnew(0, TYPE_json, 0, TRANSIENT);
	if (content) {
		if (b) {
			size_t cnt = 0;
			char *head = content;
			char *tail = content;
			while (cnt < (jfh->size + 1)) {
				if (head && *head != '\0') {
					if (head[0] == '\n' || ((head[0] == '\r' && head[1] == '\n'))) {
						int skip = 1;
						if (head[0] == '\r' && head[1] == '\n')
							skip = 2;
						head[0] = '\0';
						JSON *jt = JSONparse(ta, tail);
						if (jt) {
							// must be valid json obj str
							if (BUNappend(b, tail, false) != GDK_SUCCEED) {
								msg = createException(SQL, "json.read_ndjson", "BUNappend failed!");
								break;
							}
						} else {
								msg = createException(SQL, "json.read_ndjson", "Invalid json object, JSONparse failed!");
								break;
						}
						//JSONfree(jt);
						tail = head + skip;
						while (tail[0] == '\n') // multiple newlines e.g. \n\n
							tail ++;
						head = tail;
					}
					head ++;
				}
				cnt ++;
			}
		} else {
			msg = createException(SQL, "json.read_ndjson", "Failed to allocate bat");
		}
	} else {
		msg = createException(SQL, "json.read_ndjson", "Failed to read file %s", fname);
	}
	if (msg == MAL_SUCCEED) {
		bat *res = getArgReference_bat(stk, pci, 0);
		*res = b->batCacheid;
		BBPkeepref(b);
	} else {
		BBPreclaim(b);
	}
	ma_close(&ta_state);
	return msg;
}


#include "mel.h"

unsigned char _json_sql[300] = {
"create function sys.read_ndjson(fname string)\n"
"returns table(json JSON)\n"
"external name json.read_ndjson;\n"
"create function sys.read_json(fname string)\n"
"returns table(json JSON)\n"
"external name json.read_json;\n"
};
#include "monetdb_config.h"
#include "sql_import.h"

static mel_func json_init_funcs[] = {
	pattern("json", "prelude", JSONprelude, false, "", noargs),
	command("json", "epilogue", JSONepilogue, false, "", noargs),
	pattern("json", "read_json", JSONread_json, false, "Reads json file", args(1,2, batarg("", json), arg("filename", str))),
	pattern("json", "read_ndjson", JSONread_ndjson, false, "Reads new line delimited json objects", args(1,2, batarg("", json), arg("filename", str))),
{ .imp=NULL }
};

#ifdef _MSC_VER
#undef read
#pragma section(".CRT$XCU",read)
#endif
LIB_STARTUP_FUNC(init_json_mal)
{ mal_module("json", NULL, json_init_funcs);
  sql_register("json", _json_sql); }

