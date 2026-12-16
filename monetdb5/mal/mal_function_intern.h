/*
 * SPDX-License-Identifier: MPL-2.0
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0.  If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * For copyright information, see the file debian/copyright.
 */

#ifndef _MAL_FUNCTION_INTERN_H_
#define _MAL_FUNCTION_INTERN_H_

#include "mal_function.h"

extern str chkFlow(MalBlkPtr mb);
extern str chkDeclarations(MalBlkPtr mb);
extern void clrDeclarations(MalBlkPtr mb);
extern int isLoopBarrier(MalBlkPtr mb, int pc);
extern int getBlockExit(MalBlkPtr mb, int pc);
extern int getBlockBegin(MalBlkPtr mb, int pc);

#endif
