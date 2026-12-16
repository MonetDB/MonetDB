/*
 * SPDX-License-Identifier: MPL-2.0
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0.  If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * For copyright information, see the file debian/copyright.
 */

#ifndef _MAL_CLIENT_INTERN_H_
#define _MAL_CLIENT_INTERN_H_

#include "mal_client.h"

extern int MCinitClientThread(Client c)
	ATTR_VISIBILITY_HIDDEN;
extern bool MCshutdowninprogress(void)
	ATTR_VISIBILITY_HIDDEN;
extern void MCstopClients(Client c)
	ATTR_VISIBILITY_HIDDEN;
extern int MCactiveClients(void)
	ATTR_VISIBILITY_HIDDEN;
extern str MCsuspendClient(int id)
	ATTR_VISIBILITY_HIDDEN;
extern str MCawakeClient(int id)
	ATTR_VISIBILITY_HIDDEN;

#endif
