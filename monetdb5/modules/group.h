/*
 * SPDX-License-Identifier: MPL-2.0
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0.  If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * For copyright information, see the file debian/copyright.
 */

#ifndef _GROUP_H_
#define _GROUP_H_
#include "gdk.h"
#include "mal_client.h"

extern str GRPgroup1(Client ctx, bat *ngid, bat *next, bat *nhis,
		     const bat *bid)
	ATTR_VISIBILITY_HIDDEN;
extern str GRPsubgroup5(Client ctx, bat *ngid, bat *next, bat *nhis,
			const bat *bid, const bat *sid,
			const bat *gid, const bat *eid, const bat *hid)
	ATTR_VISIBILITY_HIDDEN;

extern str GRPsubgroup2(Client ctx, bat *ngid, bat *next, bat *nhis,
			const bat *bid, const bat *gid)
	ATTR_VISIBILITY_HIDDEN;
extern str GRPgroup3(Client ctx, bat *ngid, bat *next, const bat *bid)
	ATTR_VISIBILITY_HIDDEN;
#endif /* _GROUP_H_ */
