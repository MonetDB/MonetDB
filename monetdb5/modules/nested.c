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
#include "gdk.h"
#include "mal.h"

static str
NSTproject(Client ctx, bat *res, const bat *base_cand, const bat *nested)
{
	(void) ctx;
	BAT *c, *n;

	if ((c = BATdescriptor(*base_cand)) == NULL)
		throw(MAL, "nested.project", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	if ((n = BATdescriptor(*nested)) == NULL) {
		BBPunfix(c->batCacheid);
		throw(MAL, "nested.project", SQLSTATE(HY002) RUNTIME_OBJECT_MISSING);
	}

	/* merge scan */

	BAT *r = NULL;
	gdk_return gres = BATsemijoin(&r, NULL, n, c, NULL, NULL, false, false, BATcount(n));
	BBPunfix(c->batCacheid);
	BBPunfix(n->batCacheid);
	if (gres != GDK_SUCCEED)
		throw(MAL, "nested.project", GDK_EXCEPTION);
	*res = r->batCacheid;
	BBPkeepref(r);
	return MAL_SUCCEED;
}

static mel_func algebra_init_funcs[] = {
 command("nested", "project", NSTproject, false, "", args(1,3, batarg("r",oid),batarg("c",int), batarg("b",int))),
 { .imp=NULL }
};
#ifdef _MSC_VER
#undef read
#pragma section(".CRT$XCU",read)
#endif
LIB_STARTUP_FUNC(init_algebra_mal)
{ mal_module("algebra", NULL, algebra_init_funcs); }
