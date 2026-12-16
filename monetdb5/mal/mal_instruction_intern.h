/*
 * SPDX-License-Identifier: MPL-2.0
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0.  If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * For copyright information, see the file debian/copyright.
 */

#ifndef _MAL_INSTR_INTERN_H
#define _MAL_INSTR_INTERN_H

#include "mal_instruction.h"
#include "mal_exception.h"

extern void trimMalVariables(MalBlkPtr mb, MalStkPtr stk)
	ATTR_VISIBILITY_HIDDEN;
extern void addMalException(MalBlkPtr mb, const char *msg)
	ATTR_VISIBILITY_HIDDEN;
extern str createMalException(MalBlkPtr, int, enum malexception,
			      _Printf_format_string_ const char *,
			      ...)
	ATTR_VISIBILITY_HIDDEN
	ATTR_MALLOC
	ATTR_FORMAT(__printf__, 4, 5)
	ATTR_RETURNS_NONNULL;
extern void resetMalTypes(MalBlkPtr mb, int stop)
	ATTR_VISIBILITY_HIDDEN;

#endif
