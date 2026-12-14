/*
 * SPDX-License-Identifier: MPL-2.0
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0.  If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * For copyright information, see the file debian/copyright.
 */

/* (c) M. Kersten
 */
#include "monetdb_config.h"
#include "opt_support.h"
#include "mal_interpreter.h"
#include "mal_listing.h"
#include "opt_multiplex.h"
#include "optimizer_private.h"
#include "manifold.h"

/* Some optimizers can/need only be applied once.
 * The optimizer trace at the end of the MAL block
 * can be used to check for this.
 */
bool
optimizerIsApplied(MalBlkPtr mb, const char *opt)
{
	InstrPtr p;
	int i;
	for (i = mb->stop; i < mb->ssize; i++) {
		p = getInstrPtr(mb, i);
		if (p && getModuleId(p) == optimizerRef && p->token == REMsymbol
		    && getFunctionId(p) == opt)
			return true;
	}
	return false;
}

/*
 * Some optimizers are interdependent (e.g. mitosis ), which
 * requires inspection of the pipeline attached to a MAL block.
 */
bool
isOptimizerEnabled(MalBlkPtr mb, const char *opt)
{
	int i;
	InstrPtr q;

	for (i = mb->stop - 1; i > 0; i--) {
		q = getInstrPtr(mb, i);
		if (q->token == ENDsymbol)
			break;
		if (q->token != REMsymbol && getModuleId(q) == optimizerRef
		    && getFunctionId(q) == opt)
			return true;
	}
	return false;
}

/* Simple insertion statements do not require complex optimizer steps */
bool
isSimpleSQL(MalBlkPtr mb)
{
	int cnt = 0;

	for (int i = 0; i < mb->stop; i++) {
		InstrPtr p = getInstrPtr(mb, i);

		if (p && getModuleId(p) == sqlRef && getFunctionId(p) == appendRef)
			cnt++;
		if (p && getModuleId(p) == sqlRef && getFunctionId(p) == setVariableRef)
			return true;
		if (p && getModuleId(p) == sqlcatalogRef)
			return true;
	}
	return cnt > 0.63 * mb->stop;
}

/* Only used by opt_commonTerms! */
bool
hasSameSignature(MalBlkPtr mb, InstrPtr p, InstrPtr q)
{
	int i;

	if (q->retc != p->retc || q->argc != p->argc)
		return false;
	for (i = 0; i < p->argc; i++)
		if (getArgType(mb, p, i) != getArgType(mb, q, i))
			return false;
	return true;
}

/* Only used by opt_commonTerms! */
bool
hasSameArguments(MalBlkPtr mb, InstrPtr p, InstrPtr q)
{
	int k;
	VarPtr w, u;

	(void) mb;
	if (p->retc != q->retc || p->argc != q->argc)
		return false;
	/* heuristic, because instructions are linked using last constant argument */
	for (k = p->argc - 1; k >= p->retc; k--)
		if (q->argv[k] != p->argv[k]) {
			if (isVarConstant(mb, getArg(p, k))
			    && isVarConstant(mb, getArg(q, k))) {
				w = getVar(mb, getArg(p, k));
				u = getVar(mb, getArg(q, k));
				if (w->value.vtype == u->value.vtype
				    && ATOMeq(w->value.vtype, VALptr(&w->value), VALptr(&u->value)))
					continue;
			}
			return false;
		}
	return true;
}

/*
 * If two instructions have elements in common in their target list,
 * it means a variable is re-initialized and should not be considered
 * an alias.
 */
bool
hasCommonResults(InstrPtr p, InstrPtr q)
{
	int k, l;

	for (k = 0; k < p->retc; k++)
		for (l = 0; l < q->retc; l++)
			if (p->argv[k] == q->argv[l])
				return true;
	return false;
}

/*
 * Dependency between target variables and arguments can be
 * checked with isDependent().
 */
static bool
isDependent(InstrPtr p, InstrPtr q)
{
	int i, j;
	for (i = 0; i < q->retc; i++)
		for (j = p->retc; j < p->argc; j++)
			if (getArg(q, i) == getArg(p, j))
				return true;
	return false;
}

/*
 * The safety property should be relatively easy to determine for
 * each MAL function. This calls for accessing the function MAL block
 * and to inspect the arguments of the signature.
 */
inline bool
isUnsafeFunction(InstrPtr q)
{
	InstrPtr p;

	if (q->unsafeProp)
		return true;
	if (q->fcn == 0 || getFunctionId(q) == 0 || q->blk == NULL)
		return false;
	p = getInstrPtr(q->blk, 0);
	if (p->retc == 0)
		return true;
	return false;
}

/*
 * Instructions are unsafe if one of the arguments is also mentioned
 * in the result list. Alternatively, the 'unsafe' property is set
 * for the function call itself.
 */
bool
isUnsafeInstruction(InstrPtr q)
{
	int j, k;

	for (j = 0; j < q->retc; j++)
		for (k = q->retc; k < q->argc; k++)
			if (q->argv[k] == q->argv[j])
				return true;
	return false;
}

/*
 * Any instruction may block identification of a common
 * subexpression. It suffices to stumble upon an unsafe function
 * whose parameter lists has a non-empty intersection with the
 * targeted instruction.
 * To illustrate, consider the sequence
 * @example
 * L1 := f(A,B,C);
 * ...
 * G1 := g(D,E,F);
 * ...
 * l2:= f(A,B,C);
 * ...
 * L2:= h()
 * @end example
 *
 * The instruction G1:=g(D,E,F) is blocking if G1 is an alias
 * for @verb{ { }A,B,C@verb{ } }.
 * Alternatively, function g() may be unsafe and @verb{ { }D,E,F@verb{ } }
 * has a non-empty intersection with @verb{ { }A,B,C@verb{ } }.
 * An alias can only be used later on for readonly (and not be used for a function with side effects).
 */
bool
safetyBarrier(InstrPtr p, InstrPtr q)
{
	int i, j;
	if (isDependent(q, p))
		return true;
	if (isUnsafeFunction(q)) {
		for (i = p->retc; i < p->argc; i++)
			for (j = q->retc; j < q->argc; j++)
				if (p->argv[i] == q->argv[j]) {
					/* TODO check safety property of the argument */
					return true;
				}
	}
	return false;
}

inline bool
isUpdateInstruction(InstrPtr p)
{
	if (getModuleId(p) == sqlRef &&
	    (getFunctionId(p) == appendRef || getFunctionId(p) == updateRef
	     || getFunctionId(p) == deleteRef || getFunctionId(p) == claimRef
	     || getFunctionId(p) == growRef || getFunctionId(p) == clear_tableRef
	     || getFunctionId(p) == setVariableRef || getFunctionId(p) == dependRef
	     || getFunctionId(p) == predicateRef))
		return true;
	if (getModuleId(p) == batRef
	    && (getFunctionId(p) == appendRef || getFunctionId(p) == replaceRef
		|| getFunctionId(p) == deleteRef))
		return true;
	return false;
}

bool
hasSideEffects(MalBlkPtr mb, InstrPtr p, bool strict)
{
	if (getFunctionId(p) == NULL)
		return false;

/*
 * Void-returning operations have side-effects and
 * should be considered as such
 */
	if (p->retc == 0 || (p->retc == 1 && getArgType(mb, p, 0) == TYPE_void))
		return true;

/*
 * Any function marked as unsafe can not be moved around without
 * affecting its behavior on the program. For example, because they
 * check for volatile resource levels.
 */
	if (isUnsafeFunction(p))
		return true;

	/* update instructions have side effects, they can be marked as unsafe */
	if (isUpdateInstruction(p))
		return true;

	if ((getModuleId(p) == batRef || getModuleId(p) == sqlRef)
	    && (getFunctionId(p) == setAccessRef || getFunctionId(p) == singleRef))
		return true;

	if (getModuleId(p) == malRef && getFunctionId(p) == multiplexRef)
		return false;

	if (getModuleId(p) == ioRef ||
	    getModuleId(p) == streamsRef ||
	    getModuleId(p) == bstreamRef ||
	    getModuleId(p) == mdbRef ||
	    getModuleId(p) == malRef ||
	    getModuleId(p) == remapRef ||
	    getModuleId(p) == optimizerRef ||
	    getModuleId(p) == lockRef ||
	    getModuleId(p) == semaRef ||
	    getModuleId(p) == alarmRef)
		return true;

	if (getModuleId(p) == sqlcatalogRef)
		return true;
	if (getModuleId(p) == sqlRef) {
		if (getFunctionId(p) == tidRef)
			return false;
		if (getFunctionId(p) == deltaRef)
			return false;
		if (getFunctionId(p) == subdeltaRef)
			return false;
		if (getFunctionId(p) == projectdeltaRef)
			return false;
		if (getFunctionId(p) == bindRef)
			return false;
		if (getFunctionId(p) == bind_idxbatRef)
			return false;
		if (getFunctionId(p) == bind_dbatRef)
			return false;
		if (getFunctionId(p) == columnBindRef)
			return false;
		if (getFunctionId(p) == copy_fromRef)
			return false;
		/* assertions are the end-point of a flow path */
		if (getFunctionId(p) == not_uniqueRef)
			return false;
		if (getFunctionId(p) == zero_or_oneRef)
			return false;
		if (getFunctionId(p) == mvcRef)
			return false;
		if (getFunctionId(p) == importColumnRef)
			return false;
		if (getFunctionId(p) == importRawRef)
			return false;
		if (getFunctionId(p) == importNulTerminatedRef)
			return false;
		return true;
	}
	if (getModuleId(p) == mapiRef) {
		if (getFunctionId(p) == rpcRef)
			return true;
		if (getFunctionId(p) == reconnectRef)
			return true;
		if (getFunctionId(p) == disconnectRef)
			return true;
	}
	if (strict && getFunctionId(p) == newRef && getModuleId(p) != groupRef)
		return true;

	if (getModuleId(p) == sqlcatalogRef)
		return true;
	if (getModuleId(p) == remoteRef)
		return true;
	return false;
}

/* Void returning functions always have side-effects.
 */
bool
mayhaveSideEffects(Client cntxt, MalBlkPtr mb, InstrPtr p, bool strict)
{
	int tpe;
	tpe = getVarType(mb, getArg(p, 0));
	if (tpe == TYPE_void)
		return true;
	if (getModuleId(p) != malRef || getFunctionId(p) != multiplexRef)
		return hasSideEffects(mb, p, strict);
	//  a manifold instruction can also have side effects.
	//  for this to check we need the function signature, not its function address.
	//  The easy way out now is to consider all manifold instructions as potentially having side effects.
	if (getModuleId(p) == malRef && getFunctionId(p) == manifoldRef)
		return true;
	if (MANIFOLDtypecheck(cntxt, mb, p, 1) == NULL)
		return true;
	return false;
}

/*
 * Side-effect free functions are crucial for several operators.
 */
bool
isSideEffectFree(MalBlkPtr mb)
{
	int i;
	for (i = 1; i < mb->stop && getInstrPtr(mb, i)->token != ENDsymbol; i++) {
		if (hasSideEffects(mb, getInstrPtr(mb, i), true))
			return false;
	}
	return true;
}

/*
 * Used in the merge table optimizer. It is built incrementally
 * and should be conservative.
 */

static bool
isOrderDepenent(InstrPtr p)
{
	if (getModuleId(p) != batsqlRef)
		return false;
	if (getFunctionId(p) == diffRef || getFunctionId(p) == window_boundRef
/*|| getFunctionId(p) == row_numberRef*/ || getFunctionId(p) == rankRef
	    || getFunctionId(p) == dense_rankRef
	    || getFunctionId(p) == percent_rankRef
	    || getFunctionId(p) == cume_distRef || getFunctionId(p) == ntileRef
	    || getFunctionId(p) == first_valueRef
	    || getFunctionId(p) == last_valueRef || getFunctionId(p) == nth_valueRef
	    || getFunctionId(p) == lagRef || getFunctionId(p) == leadRef
	    || getFunctionId(p) == corrRef)
		return true;
	return false;
}

inline bool
isMapOp(InstrPtr p)
{
	if (isUnsafeFunction(p))
		return false;
	return getModuleId(p)
		&& ((getModuleId(p) == malRef && getFunctionId(p) == multiplexRef)
		    || (getModuleId(p) == malRef && getFunctionId(p) == manifoldRef)
		    || (getModuleId(p) == batcalcRef)
		    || (getModuleId(p) != batcalcRef && getModuleId(p) != batRef
			&& strncmp(getModuleId(p), "bat", 3) == 0)
		    || (getModuleId(p) == batmkeyRef)) && !isOrderDepenent(p);
}

inline bool
isMap2Op(InstrPtr p)
{
	if (isUnsafeFunction(p))
		return false;
	return getModuleId(p)
		&& ((getModuleId(p) == malRef && getFunctionId(p) == multiplexRef)
		    || (getModuleId(p) == malRef && getFunctionId(p) == manifoldRef)
		    || (getModuleId(p) == batsqlRef && getFunctionId(p) == row_numberRef)
		    || (getModuleId(p) == batcalcRef)
		    || (getModuleId(p) != batcalcRef && getModuleId(p) != batRef
			&& strncmp(getModuleId(p), "bat", 3) == 0)
		    || (getModuleId(p) == batmkeyRef)) && !isOrderDepenent(p);
}

inline bool
isLikeOp(InstrPtr p)
{
	return (getModuleId(p) == batalgebraRef
		&& (getFunctionId(p) == likeRef
		    || getFunctionId(p) == not_likeRef));
}

inline bool
isTopn(InstrPtr p)
{
	return ((getFunctionId(p) && strcmp(getFunctionId(p), "bond") == 0) ||
		(getModuleId(p) == algebraRef && getFunctionId(p) == firstnRef)
		|| isSlice(p));
}

inline bool
isSlice(InstrPtr p)
{
	return (getModuleId(p) == algebraRef
		&& (getFunctionId(p) == subsliceRef
		    || getFunctionId(p) == sliceRef));
}

bool
isSample(InstrPtr p)
{
	return (getModuleId(p) == sampleRef && getFunctionId(p) == subuniformRef);
}

inline bool
isOrderby(InstrPtr p)
{
	return getModuleId(p) == algebraRef && getFunctionId(p) == sortRef;
}

inline bool
isMatJoinOp(InstrPtr p)
{
	return (isSubJoin(p)
		|| (getModuleId(p) == algebraRef
		    && (getFunctionId(p) == crossproductRef || getFunctionId(p) == joinRef
			|| getFunctionId(p) == thetajoinRef
			|| getFunctionId(p) == bandjoinRef
			|| getFunctionId(p) == rangejoinRef)
			));
}

inline bool
isMatLeftJoinOp(InstrPtr p)
{
	return (getModuleId(p) == algebraRef
		&& (getFunctionId(p) == leftjoinRef
		    || getFunctionId(p) == outerjoinRef
		    || getFunctionId(p) == markjoinRef));
}

inline bool
isDelta(InstrPtr p)
{
	return (getModuleId(p) == sqlRef
		&& (getFunctionId(p) == deltaRef
		    || getFunctionId(p) == projectdeltaRef
		    || getFunctionId(p) == subdeltaRef)
		);
}

bool
isFragmentGroup2(InstrPtr p)
{
	if (getModuleId(p) == batRef && getFunctionId(p) == replaceRef)
		return true;
	return (getModuleId(p) == algebraRef && (getFunctionId(p) == projectionRef))
		|| (getModuleId(p) == batRef
		    && (getFunctionId(p) == mergecandRef
			|| getFunctionId(p) == intersectcandRef
			|| getFunctionId(p) == diffcandRef)
			);
}

inline bool
isSelect(InstrPtr p)
{
	const char *func = getFunctionId(p);
	size_t l = func ? strlen(func) : 0;

	return (l >= 6 && strcmp(func + l - 6, "select") == 0);
}

inline bool
isSubJoin(InstrPtr p)
{
	const char *func = getFunctionId(p);
	size_t l = func ? strlen(func) : 0;

	return (l >= 4 && strcmp(func + l - 4, "join") == 0);
}

inline bool
isMultiplex(InstrPtr p)
{
	return ((getModuleId(p) == malRef || getModuleId(p) == batmalRef)
		&& getFunctionId(p) == multiplexRef);
}

inline bool
isUnion(InstrPtr p)
{
	return ((getModuleId(p) == malRef || getModuleId(p) == batmalRef)
		&& getFunctionId(p) == multiplexRef) ||
		(getModuleId(p) == sqlRef && getFunctionId(p) == unionfuncRef);
}

bool
isFragmentGroup(InstrPtr p)
{
	return (getModuleId(p) == algebraRef
		&& (getFunctionId(p) == projectRef
		    || getFunctionId(p) == selectNotNilRef)) || isSelect(p)
		|| (getModuleId(p) == batRef && (getFunctionId(p) == mirrorRef));
}
