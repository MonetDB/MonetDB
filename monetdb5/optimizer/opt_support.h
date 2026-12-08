/*
 * SPDX-License-Identifier: MPL-2.0
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0.  If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * For copyright information, see the file debian/copyright.
 */

#ifndef _OPT_SUPPORT_H
#define _OPT_SUPPORT_H

#include "mal.h"
#include "mal_function.h"
#include "mal_client.h"
#include "mal_builder.h"

/*
 * The optimizers should all be equipped with debugging code
 * to easily trace their performance.
 */
extern bool isSimpleSQL(MalBlkPtr mb)
	ATTR_VISIBILITY_HIDDEN;
extern bool optimizerIsApplied(MalBlkPtr mb, const char *opt)
	ATTR_VISIBILITY_HIDDEN;
extern bool isUnsafeInstruction(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isUnsafeFunction(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool safetyBarrier(InstrPtr p, InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool hasSameSignature(MalBlkPtr mb, InstrPtr p, InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool hasSameArguments(MalBlkPtr mb, InstrPtr p, InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool hasCommonResults(InstrPtr p, InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isUpdateInstruction(InstrPtr p)
	ATTR_VISIBILITY_HIDDEN;
mal_export bool hasSideEffects(MalBlkPtr mb, InstrPtr p, bool strict);
extern bool mayhaveSideEffects(Client cntxt, MalBlkPtr mb, InstrPtr p,
							   bool strict)
	ATTR_VISIBILITY_HIDDEN;
extern bool isSideEffectFree(MalBlkPtr mb)
	ATTR_VISIBILITY_HIDDEN;
extern bool isFragmentGroup(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isFragmentGroup2(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isDelta(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isMatJoinOp(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isMatLeftJoinOp(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isMapOp(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isMap2Op(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isLikeOp(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isTopn(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isSlice(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isSample(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isOrderby(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isSelect(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isSubJoin(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isMultiplex(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isUnion(InstrPtr q)
	ATTR_VISIBILITY_HIDDEN;
extern bool isOptimizerEnabled(MalBlkPtr mb, const char *opt)
	ATTR_VISIBILITY_HIDDEN;

#define MB_LARGE(mb) (mb->vtop > 2048000)
#endif /* _OPT_SUPPORT_H */
