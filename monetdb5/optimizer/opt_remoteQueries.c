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
#include "opt_remoteQueries.h"
#include "mal.h"
#include "mal_interpreter.h"	/* for showErrors() */
#include "mal_function_intern.h"

/*
 * The instruction sent is produced with a variation of call2str
 * from the debugger.
 */
static char *
RQcall2str(char *buf, char *endbuf, MalBlkPtr mb, InstrPtr p)
{
	int k;
	char *cv = NULL;
	char tmpbuf[IDLENGTH];

	buf = stpecpy(buf, endbuf, "#");
	if (p->barrier)
		buf = stpecpy(buf, endbuf, operatorName(p->barrier));

	if (p->retc > 1)
		buf = stpecpy(buf, endbuf, "(");
	for (k = 0; k < p->retc; k++) {
		buf = stpecpy(buf, endbuf,
			      getVarNameIntoBuffer(mb, getArg(p, k), tmpbuf));
		if (k < p->retc - 1)
			buf = stpecpy(buf, endbuf, ",");
	}
	if (p->retc > 1)
		buf = stpecpy(buf, endbuf, ")");
	buf = stpecpy(buf, endbuf, ":= ");
	buf = stpecpy(buf, endbuf, getModuleId(p));
	buf = stpecpy(buf, endbuf, ".");
	buf = stpecpy(buf, endbuf, getFunctionId(p));
	buf = stpecpy(buf, endbuf, "(");
	allocator *ta = MT_thread_getallocator();
	for (k = p->retc; k < p->argc; k++) {
		VarPtr v = getVar(mb, getArg(p, k));
		if (isVarConstant(mb, getArg(p, k))) {
			if (v->type == TYPE_void) {
				buf = stpecpy(buf, endbuf, "nil");
			} else {
				allocator_state ta_state = ma_open(ta);
				if ((cv = VALformat(ta, &v->value)) == NULL) {
					ma_close(&ta_state);
					return NULL;
				}
				buf = stpecpy(buf, endbuf, cv);
				buf = stpecpy(buf, endbuf, ":");
				buf = stpecpy(buf, endbuf, ATOMname(v->type));
				ma_close(&ta_state);
			}
		} else {
			buf = stpecpy(buf, endbuf,
				      getVarNameIntoBuffer(mb, getArg(p, k), tmpbuf));
		}
		if (k < p->argc - 1)
			buf = stpecpy(buf, endbuf, ",");
	}
	buf = stpecpy(buf, endbuf, ");");
/* printf("#RQcall:%s\n",buf);*/
	return buf;
}

/*
 * The algorithm follows the common scheme used so far.
 * Instructions are taken out one-by-one and copied
 * to the new block.
 *
 * A local cache of connections is established, because
 * the statements related to a single remote database
 * should be executed in the same stack context.
 * A pitfall is to create multiple connections with
 * their isolated runtime environment.
 */
#define lookupServer(X)							\
	do {								\
		/* lookup the server connection */			\
		if (location[getArg(p, 0)] == 0) {			\
			db = 0;						\
			if (isVarConstant(mb, getArg(p, X)))		\
				db = getVarConstant(mb, getArg(p, X)).val.sval;	\
			for (k = 0; k < dbtop; k++)			\
				if (strcmp(db, dbalias[k].dbname) == 0)	\
					break;				\
									\
			if (k == dbtop) {				\
				r = newInstruction(mb, mapiRef, lookupRef); \
				if (r == NULL) {			\
					msg = createException(MAL, "optimizer.remote", \
							      SQLSTATE(HY013) MAL_MALLOC_FAIL); \
					goto bailout;			\
				}					\
				j = getArg(r, 0) = newTmpVariable(mb, TYPE_int); \
				r = pushArgument(mb, r, getArg(p, X));	\
				pushInstruction(mb, r);			\
				dbalias[dbtop].dbhdl = j;		\
				dbalias[dbtop++].dbname = db;		\
				if (dbtop == 127)			\
					dbtop--;			\
			} else						\
				j = dbalias[k].dbhdl;			\
			location[getArg(p, 0)] = j;			\
		} else							\
			j = location[getArg(p, 0)];			\
	} while (0)

#define prepareRemote(X)						\
	do {								\
		r = newInstruction(mb, mapiRef, rpcRef);		\
		if (r == NULL) {					\
			msg = createException(MAL, "optimizer.remote",	\
					      SQLSTATE(HY013) MAL_MALLOC_FAIL);	\
			goto bailout;					\
		}							\
		getArg(r, 0) = newTmpVariable(mb, X);			\
		r = pushArgument(mb, r, j);				\
	} while (0)

#define putRemoteVariables()						\
	do {								\
		for (j = p->retc; j < p->argc; j++) {			\
			if (location[getArg(p, j)] == 0 && !isVarConstant(mb, getArg(p, j))) { \
				q = newInstruction(mb, mapiRef, putRef); \
				if (q == NULL) {			\
					freeInstruction(mb, r);		\
					msg = createException(MAL, "optimizer.remote", SQLSTATE(HY013) MAL_MALLOC_FAIL); \
					break;				\
				}					\
				getArg(q, 0) = newTmpVariable(mb, TYPE_void); \
				q = pushArgument(mb, q, location[getArg(p, j)]); \
				q = pushStr(mb, q, getVarNameIntoBuffer(mb, getArg(p, j), name)); \
				q = pushArgument(mb, q, getArg(p, j));	\
				pushInstruction(mb, q);			\
			}						\
		}							\
	} while (0)

#define remoteAction()						\
	do {							\
		s = RQcall2str(buf, buf + sizeof(buf), mb, p);	\
		if (s != NULL) {				\
			r = pushStr(mb, r, s + 1);		\
			pushInstruction(mb, r);			\
			freeInstruction(mb, p);			\
			actions++;				\
		}						\
	} while (0)

typedef struct {
	str dbname;
	int dbhdl;
} DBalias;

str
OPTremoteQueriesImplementation(Client ctx, MalBlkPtr mb, MalStkPtr stk,
			       InstrPtr pci)
{
	InstrPtr p, q, r, *old;
	int i, j, k, cnt, limit, slimit, actions = 0;
	int remoteSite;
	bool collectFirst;
	int *location;
	DBalias *dbalias;
	int dbtop;
	char buf[BUFSIZ], *s, *db, name[IDLENGTH];
	ValRecord cst;
	str msg = MAL_SUCCEED;

	cst.vtype = TYPE_int;
	cst.val.ival = 0;
	cst.len = 0;

	(void) stk;

	limit = mb->stop;
	slimit = mb->ssize;
	old = mb->stmt;
	allocator *ta = MT_thread_getallocator();

	allocator_state ta_state = ma_open(ta);
	location = (int *) ma_zalloc(ta, mb->vsize * sizeof(int));
	dbalias = (DBalias *) ma_zalloc(ta, 128 * sizeof(DBalias));
	if (location == NULL || dbalias == NULL || newMalBlkStmt(mb, mb->ssize) < 0) {
		ma_close(&ta_state);
		throw(MAL, "optimizer.remote", SQLSTATE(HY013) MAL_MALLOC_FAIL);
	}
	dbtop = 0;

	for (i = 0; i < limit; i++) {
		p = old[i];

		/* detect remote instructions */
		cnt = 0;
		for (j = 0; j < p->argc; j++)
			if (location[getArg(p, j)])
				cnt++;

		/* detect remote variable binding */

		if ((getModuleId(p) == mapiRef && getFunctionId(p) == bindRef)) {
			if (p->argc == 3 && getArgType(mb, p, 1) == TYPE_int) {
				int tpe;
				j = getArg(p, 1);	/* lookupServer with key */
				tpe = getArgType(mb, p, 0);
				/* result is remote */
				location[getArg(p, 0)] = j;

				/* turn the instruction into a local one */
				/* one argument less */
				p->argc--;
				/* only use the second argument (string) */
				getArg(p, 1) = getArg(p, 2);

				getModuleId(p) = bbpRef;

				prepareRemote(tpe);
				putRemoteVariables();
				remoteAction();
				if (s == NULL) {
					msg = createException(MAL, "optimizer.remote",
							      SQLSTATE(HY013) MAL_MALLOC_FAIL);
					break;
				}
			} else
				pushInstruction(mb, p);
		} else if ((getModuleId(p) == sqlRef && getFunctionId(p) == evalRef)) {
			/* Bug 8226: only the legacy remote form
			 * sql.eval(ret, db, query) carries a string query in
			 * argument 2; the current patterns are sql.eval(ret,
			 * cmd) and sql.eval(ret, cmd, columnar:bit), so the
			 * branch used to fire on those as well. */
			if (p->argc == 3 && getArgType(mb, p, 2) == TYPE_str) {
				/* a remote sql eval is needed */
				lookupServer(1);
				/* turn the instruction into a local one */
				/* one argument less */
				p->argc--;
				/* only use the second argument (string) */
				getArg(p, 1) = getArg(p, 2);

				prepareRemote(TYPE_void);
				s = RQcall2str(buf, buf + sizeof(buf), mb, p);
				if (s == NULL) {
					msg = createException(MAL, "optimizer.remote",
							      SQLSTATE(HY013) MAL_MALLOC_FAIL);
					break;
				}
				r = pushStr(mb, r, s + 1);
				pushInstruction(mb, r);
				freeInstruction(mb, p);
				actions++;
			}
		} else if ((getModuleId(p) == sqlRef && getFunctionId(p) == bindRef)) {

			/* Bug 8226: the legacy remote form
			 * sql.bind(ret, db, schema, table, column, access)
			 * has a string server name in argument 1; the
			 * current pattern is sql.bind(ret, mvc:int, schema,
			 * table, column, access), so the branch used to
			 * fire on every local bind (column:str). */
			if (p->argc == 6 && getArgType(mb, p, 4) == TYPE_str
			    && getVarType(mb, getArg(p, 1)) == TYPE_str) {
				int tpe;
				j = getArg(p, 1);	/* lookupServer with key */
				tpe = getArgType(mb, p, 0);

				lookupServer(4);
				/* turn the instruction into a local one */
				k = defConstant(mb, TYPE_int, &cst);
				if (k >= 0) {
					getArg(p, 4) = k;
					prepareRemote(tpe);
					putRemoteVariables();
					remoteAction();
					if (s == NULL) {
						msg = createException(MAL, "optimizer.remote",
								      SQLSTATE(HY013) MAL_MALLOC_FAIL);
						break;
					}
				}
			} else
				pushInstruction(mb, p);
		} else if (getModuleId(p) == sqlRef && getFunctionId(p) == bind_dbatRef) {

			if (p->argc == 5 && getArgType(mb, p, 3) == TYPE_str) {
				lookupServer(3);
				/* turn the instruction into a local one */
				k = defConstant(mb, TYPE_int, &cst);
				if (k >= 0) {
					getArg(p, 3) = defConstant(mb, TYPE_int, &cst);
					prepareRemote(TYPE_void);
					putRemoteVariables();
					remoteAction();
					if (s == NULL) {
						msg = createException(MAL, "optimizer.remote",
								      SQLSTATE(HY013) MAL_MALLOC_FAIL);
						break;
					}
				}
			} else {
				pushInstruction(mb, p);
			}
		} else if (getModuleId(p) == optimizerRef || cnt == 0 || p->barrier)	/* local only or flow control statement */
			pushInstruction(mb, p);
		else {
			/*
			 * The hard part is to decide what to do with instructions that
			 * contain a reference to a remote variable.
			 * In the first implementation we use the following policy.
			 * If there are multiple sites involved, all arguments are
			 * moved local for processing. Moreover, all local arguments
			 * to be shipped should be simple.
			 */
			remoteSite = 0;
			collectFirst = false;
			for (j = 0; j < p->argc; j++)
				if (location[getArg(p, j)]) {
					if (remoteSite == 0)
						remoteSite = location[getArg(p, j)];
					else if (remoteSite != location[getArg(p, j)])
						collectFirst = true;
				}
			if (getModuleId(p) == ioRef
			    || (getModuleId(p) == sqlRef
				&& (getFunctionId(p) == resultSetRef
				    || getFunctionId(p) == rsColumnRef)))
				collectFirst = true;

			/* local BATs are not shipped */
			if (remoteSite && !collectFirst)
				for (j = p->retc; j < p->argc; j++)
					if (location[getArg(p, j)] == 0
					    && isaBatType(getVarType(mb, getArg(p, j))))
						collectFirst = true;

			if (collectFirst) {
				/* perform locally */
				for (j = p->retc; j < p->argc; j++)
					if (location[getArg(p, j)]) {
						q = newInstruction(mb, mapiRef, rpcRef);
						if (q == NULL) {
							msg = createException(MAL, "optimizer.remote",
									      SQLSTATE(HY013)
									      MAL_MALLOC_FAIL);
							break;
						}
						getArg(q, 0) = getArg(p, j);
						q = pushArgument(mb, q, location[getArg(p, j)]);
						snprintf(buf, sizeof(buf), "io.print(%s);",
							 getVarNameIntoBuffer(mb, getArg(p, j), name));
						q = pushStr(mb, q, buf);
						pushInstruction(mb, q);
					}
				if (msg)
					break;
				pushInstruction(mb, p);
				/* as of now all the targets are also local */
				for (j = 0; j < p->retc; j++)
					location[getArg(p, j)] = 0;
				actions++;
			} else if (remoteSite) {
				/* single remote site involved */
				r = newInstruction(mb, mapiRef, rpcRef);
				if (r == NULL) {
					msg = createException(MAL, "optimizer.remote",
							      SQLSTATE(HY013) MAL_MALLOC_FAIL);
					break;
				}
				getArg(r, 0) = newTmpVariable(mb, TYPE_void);
				r = pushArgument(mb, r, remoteSite);

				for (j = p->retc; j < p->argc; j++)
					if (location[getArg(p, j)] == 0
						&& !isVarConstant(mb, getArg(p, j))) {
						q = newInstruction(mb, mapiRef, putRef);
						if (q == NULL) {
							freeInstruction(mb, r);
							msg = createException(MAL, "optimizer.remote",
									      SQLSTATE(HY013)
									      MAL_MALLOC_FAIL);
							break;
						}
						getArg(q, 0) = newTmpVariable(mb, TYPE_void);
						q = pushArgument(mb, q, remoteSite);
						q = pushStr(mb, q, getVarNameIntoBuffer(mb, getArg(p, j), name));
						q = pushArgument(mb, q, getArg(p, j));
						pushInstruction(mb, q);
					}
				s = RQcall2str(buf, buf + sizeof(buf), mb, p);
				if (s == NULL) {
					msg = createException(MAL, "optimizer.remote",
							      SQLSTATE(HY013) MAL_MALLOC_FAIL);
					break;
				}
				pushInstruction(mb, r);
				(void) pushStr(mb, r, s + 1);
				for (j = 0; j < p->retc; j++)
					location[getArg(p, j)] = remoteSite;
				freeInstruction(mb, p);
				actions++;
			} else {
				pushInstruction(mb, p);
			}
		}
	}
  bailout:
	ma_close(&ta_state);
	for (; i < slimit; i++)
		if (old[i])
			pushInstruction(mb, old[i]);

	/* Defense line against incorrect plans */
	if (msg == MAL_SUCCEED && actions) {
		msg = chkTypes(ctx->usermodule, mb, FALSE);
		if (!msg)
			msg = chkFlow(mb);
		if (!msg)
			msg = chkDeclarations(mb);
	}
	/* keep actions taken as a fake argument */
	(void) pushInt(mb, pci, actions);
	return msg;
}
