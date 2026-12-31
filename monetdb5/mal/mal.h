/*
 * SPDX-License-Identifier: MPL-2.0
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0.  If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * For copyright information, see the file debian/copyright.
 */

#ifndef _MAL_H_
#define _MAL_H_

#include "monetdb_config.h"
#include <stdbool.h>
#include <stdint.h>
#include "gdk.h"

#ifdef WIN32
#ifndef LIBMONETDB5
#define mal_export extern __declspec(dllimport)
#else
#define mal_export extern __declspec(dllexport)
#endif
#else
#define mal_export extern
#endif

/*
 * MonetDB assumes it can use most of the machines memory,
 * leaving a small portion for other programs.
 */
#define MEMORY_THRESHOLD  (0.2 * GDK_mem_maxsize > (LL_CONSTANT(8) << 30) \
			   ? GDK_mem_maxsize - (LL_CONSTANT(8) << 30)	\
			   : 0.8 * GDK_mem_maxsize)

/*
  See gdk/gdk.h for the definition of all debug masks.
  See `man mserver5` or tools/mserver/mserver5.1
  for a documentation of all debug options.
*/
#define GRPthreads (THRDMASK | PARMASK)
#define GRPmemory (ALLOCMASK )
#define GRPproperties (CHECKMASK )
#define GRPio (IOMASK | PERFMASK )
#define GRPheaps (HEAPMASK)
#define GRPtransactions (TMMASK | DELTAMASK | TEMMASK)
#define GRPmodules (LOADMASK)
#define GRPalgorithms (ALGOMASK)
#define GRPperformance (DEADBEEFMASK)
#define GRPforcemito (FORCEMITOMASK | NOSYNCMASK)

typedef int malType;
typedef void (*MALfcn)(void);

/* forward reference */
typedef struct SYMDEF *Symbol, SymRecord;
typedef struct VARRECORD *VarPtr, VarRecord;
typedef struct INSTR *InstrPtr, InstrRecord;
typedef struct MALBLK *MalBlkPtr, MalBlkRecord;
typedef struct MALSTK *MalStkPtr, MalStack;
typedef struct CLIENT *Client, ClientRec;
typedef struct mel_func mel_func;

struct SYMDEF {
	Symbol peer;	/* where to look next */
	Symbol skip;	/* skip to next different symbol */
	const char *name;
	int kind;		/* what kind of symbol */
	bool allocated;	/* allocated using mallocs or compiled inside the binary */
	MalBlkPtr def;	/* the details of the MAL fcn */
	mel_func *func;
};

struct VARRECORD {
	char *name;		/* use the space for the full name */
	malType type;		/* internal type signature */
	char kind; /* Could be either _, X or C to stamp the variable type */
	bool constant:1;
	bool typevar:1;
	bool fixedtype:1;
	bool cleanup:1;
	bool initialized:1;
	bool used:1;
	bool disabled:1;
	short depth;	  /* scope block depth, set to -1 if not used */
	ValRecord value;
	int declared; /* pc index when it was first assigned */
	int updated;  /* pc index when it was first updated */
	int eolife;   /* pc index when it should be garbage collected */
	int stc;      /* pc index for rendering schema.table.column  */
	BUN rowcnt;   /* estimated row count */
};

struct INSTR {
	bte token;		/* instruction type */
	bte barrier;		/* flow of control modifier takes:
				   BARRIER, LEAVE, REDO, EXIT, CATCH, RAISE */
	uint16_t polymorphic:3;	/* complex type analysis */
	bool varargs:1;		/* variable number of arguments */
	bool varrets:1;		/* variable number of return arguments */
	bool inlineProp:1;	/* inline property */
	bool unsafeProp:1;	/* unsafe property */
	bool gc:1;		/* garbage control flags */
	bool typeresolved:1;	/* true if type is resolved */
	int jump;		/* controlflow program counter */
	int pc;			/* location in MAL plan for profiler */
	MALfcn fcn;		/* resolved function address */
	MalBlkPtr blk;	/* resolved MAL function address */
	/* inline statistics */
	lng wbytes; /* number of bytes produced in last instruction */
	lng ticks;  /* number of clock ticks this instruction has run */
	/* the core admin */
	const char *modname; /* module context, reference into namespace */
	const char *fcnname; /* function name, reference into namespace */
	int argc, retc, maxarg;	/* total and result argument count */
	int inout; /* starting index of the inout result arguments in argv, -1 if none*/
	int argv[] ATTR_COUNTED_BY(maxarg); /* at least a few entries */
};

struct MALBLK {
	char binding[IDLENGTH];	/* related C-function */
	str help;		/* supportive commentary */
	oid tag;		/* unique block tag */
	int vtop;		/* next free slot */
	int vsize;		/* size of variable arena */
	VarRecord *var;		/* Variable table */
	int stop;		/* next free slot */
	int ssize;		/* byte size of arena */
	InstrPtr *stmt;		/* Instruction location */

	bool inlineProp:1;	/* inline property */
	bool unsafeProp:1;	/* unsafe property */

	str errors;	  /* left over errors */
	int maxarg;	  /* keep track on the maximal arguments used */
	allocator *ma; /* mal blocks are fully allocated using a single allocator */
	allocator *instr_allocator; /* mal instructions allocator */

	/* During the run we keep track on the maximum number of concurrent threads and memory claim */
	ATOMIC_TYPE workers;
	lng memory;
	lng runtime;	  /* average execution time of block in ticks */
	int calls;	  /* number of calls */
	lng optimize;	  /* total optimizer time */
};

typedef int (*DFhook)(void *, void *, void *, void *);

struct MALSTK {
	bool allocated;
	int stksize;
	int stktop;
	int stkbot;	 /* the first variable to be initialized */
	int stkdepth;	 /* to protect against runtime stack overflow */
	int calldepth;	 /* to protect against runtime stack overflow */
	bool keepAlive:1;	/* do not garbage collect when set */
	bool keepTmps:1; /* also do not garbage collect tmps (needed for interactive debugging only) */
	/*
	 * Parallel processing is mostly driven by dataflow, but within
	 * this context there may be different schemes to take
	 * instructions into execution.  The admission scheme (and
	 * wrapup) are the necessary scheduler hooks.
	 */
	DFhook admit;
	DFhook wrapup;

	/*
	 * It is handy to administer the timing in the stack frame
	 * for use in profiling instructions.
	 */
	char status;	   /* running 'R' suspended 'S', quitting 'Q' */
	int pcup;	   /* saved pc upon a recursive all */
	oid tag;	   /* unique invocation call tag */
	lng memory;	   /* Actual memory claims for highwater mark */

	MalStkPtr up;	/* stack trace list */
	MalBlkPtr blk;	/* associated definition */
	ValRecord stk[] ATTR_COUNTED_BY(stksize);
};

mal_export MT_Lock mal_contextLock;

mal_export int mal_init(const char *const *modules, bool embedded,
			const char *initpasswd, const char *caller_revision);
mal_export _Noreturn void mal_exit(int status);
mal_export void mal_reset(void);
mal_export const char *mal_version(void)
	ATTR_CONST;

#define LIST_INPUT         1		/* echo original input */
#define LIST_MAL_NAME      2		/* show variable name */
#define LIST_MAL_TYPE      4		/* show type resolutoin */
#define LIST_MAL_VALUE     8		/* list bat tuple count */
#define LIST_MAL_PROPS    16		/* show variable properties */
#define LIST_MAL_MAPI     32		/* output Mapi compatible output */
#define LIST_MAL_REMOTE   64		/* output MAL for remote execution */
#define LIST_MAL_FLOW    128		/* output MAL dataflow dependencies */
#define LIST_MAL_ALGO	 256		/* output algorithm used */
#define LIST_MAL_NOCFUNC 512		/* skip C function */
#define LIST_MAL_CALL  (LIST_MAL_NAME | LIST_MAL_VALUE )
#define LIST_MAL_DEBUG (LIST_MAL_NAME | LIST_MAL_VALUE | LIST_MAL_TYPE | LIST_MAL_PROPS | LIST_MAL_FLOW)
#define LIST_MAL_ALL   (LIST_MAL_NAME | LIST_MAL_VALUE | LIST_MAL_TYPE | LIST_MAL_MAPI)

/* MonetDB Extension "Language" aka MEL */

#define MEL_OK 0
#define MEL_ERR 1

typedef struct ATTR_DESIGNATED_INIT mel_atom {
	char name[14];
	char basetype[14];
	int size;
	ssize_t (*tostr)(allocator *, char **, size_t *, const void *, bool);
	ssize_t (*fromstr)(allocator *, const char *, size_t *, void **, bool);
	int (*cmp)(const void *, const void *);
	bool (*equal)(const void *, const void *);
	int (*nequal)(const void *, const void *);
	BUN (*hash)(const void *);
	const void *(*null)(void);
	void *(*read)(allocator *, void *, size_t *, stream *, size_t);
	gdk_return (*write)(const void *, stream *, size_t);
	var_t (*put)(BAT *, var_t *, const void *);
	void (*del)(Heap *, var_t *);
	size_t (*length)(const void *);
	gdk_return (*heap)(Heap *, size_t);
	int (*storage)(void);
} mel_atom;

typedef struct ATTR_DESIGNATED_INIT mel_arg {
	//char *name;
	char type[14];
	uint16_t typeid:8;
	uint16_t nr:2;		/* nr for any types 0, 1,2 */
	bool isbat:1;
	bool vargs:1;
	bool opt:1;
	bool inout:1;	/* some arguments may be used as input and output */
	bool shared:1;	/* mark arguments as shared among the various pipeline execution workers, shared implies inout */
} mel_arg;

struct ATTR_DESIGNATED_INIT mel_func {
	const char *mod;
	const char *fcn;
	const char *cname;
	const char *comment;
	uint32_t poly:3;
	uint32_t retc:5;
	uint32_t argc:5;
	bool command:1;
	unsigned flags : 8;	/* MF_* flags (below), ORed into the FLAGS slot of
				   the command()/pattern() macros */
	bool vargs:1;
	bool vrets:1;
	bool allocated:1;
	union {
		MALfcn imp;
		char *(*pimp)(Client, MalBlkPtr, MalStkPtr, InstrPtr);
	};
	mel_arg *args;
};

/* mel_func flags: OR these into the FLAGS slot of the command() and
 * pattern() macros; the plain 0/1 values used by existing definitions
 * keep working because MF_UNSAFE is 1 */
#define MF_UNSAFE	(1 << 0)	/* the function is not thread-safe */
#define MF_NOADD	(1 << 1)	/* internal backend function: may not be added
				   as a SQL function via CREATE FUNCTION ...
				   EXTERNAL NAME (e.g. the merge-table bind
				   family) */

#define mf_is_unsafe(F) (((F)->flags & MF_UNSAFE) != 0)
#define mf_is_noadd(F) (((F)->flags & MF_NOADD) != 0)

#define command(MOD,FCN,IMP,FLAGS,COMMENT,ARGS) { .command=true, .mod=MOD, .fcn=FCN, .imp=(MALfcn)IMP, .cname=#IMP, .flags=(FLAGS), .args=ARGS, .comment=COMMENT }
#define pattern(MOD,FCN,IMP,FLAGS,COMMENT,ARGS) { .command=false, .mod=MOD, .fcn=FCN, .pimp=IMP, .cname=#IMP, .flags=(FLAGS), .args=ARGS, .comment=COMMENT }

#define args(RETC,ARGC,...) (mel_arg[ARGC]){__VA_ARGS__}, .retc=RETC, .argc=ARGC
#define noargs		    NULL, .retc=0, .argc=0

#define arg(n,t)			{ /*.name=n,*/ .type=# t }
#define optbatarg(n,t)		{ /*.name=n,*/ .type=# t, .opt=1 }
#define vararg(n,t)			{ /*.name=n,*/ .type=# t, .vargs=true }
#define batarg(n,t)			{ /*.name=n,*/ .type=# t, .isbat=true }
#define batvararg(n,t)		{ /*.name=n,*/ .type=# t, .isbat=true, .vargs=true }
#define optbatvararg(n,t)	{ /*.name=n,*/ .type=# t, .opt=1, .vargs=true }
#define argany(n,a)			{ /*.name=n,*/ .nr=a, }
#define varargany(n,a)		{ /*.name=n,*/ .nr=a, .vargs=true, }
#define batargany(n,a)		{ /*.name=n,*/ .isbat=true, .nr=a, }
#define optbatargany(n,a)	{ /*.name=n,*/ .nr=a, .opt=1, }
#define batvarargany(n,a)	{ /*.name=n,*/ .isbat=true, .vargs=true, .nr=a, }

#define sharedbatvararg(n,t){ /*.name=n,*/ .type=# t, .isbat=true, .vargs=true, .shared=true, .inout=true }
#define sharedbatargany(n,a){ /*.name=n,*/ .isbat=true, .nr=a, .shared=true, .inout=true }
#define sharedbatarg(n,t)   { /*.name=n,*/ .type=# t, .isbat=true, .shared=true, .inout=true }

typedef str (*mel_init)(void);

typedef struct ATTR_DESIGNATED_INIT mel_func_arg {
	uint16_t type:8;
	uint16_t nr:2;
	bool isbat:1;
	bool vargs:1;
	bool opt:1;
} mel_func_arg;

/* var arg of arguments of type mel_func_arg */
int melFunction(bool command, const char *mod, const char *fcn, MALfcn imp,
		const char *fname, bool unsafe, const char *comment, int retc,
		int argc, ...);

/* MAL Modules */

typedef struct SCOPEDEF *Module, ModuleRecord;

#define MAXSCOPE 256

struct SCOPEDEF {
	Module link;		/* module with same index value */
	const char *name;	/* index in namespace */
	int isAtomModule;	/* atom module definition ? */
	str help;	 /* short description of module functionality */
	Symbol space[MAXSCOPE];	/* type dispatcher table */
};

mal_export Module userModule(void);
mal_export Module globalModule(const char *nme);
mal_export Module fixModule(const char *nme);
mal_export Module getModule(const char *nme);
mal_export void freeModule(Module cur);
mal_export void insertSymbol(Module scope, Symbol prg);
mal_export void deleteSymbol(Module scope, Symbol prg);
mal_export Module findModule(Module scope, const char *name);
mal_export Symbol findSymbol(Module usermodule, const char *mod,
			     const char *fcn);
mal_export Symbol findSymbolInModule(Module v, const char *fcn);
mal_export void getModuleList(allocator *ma, Module **out, int *length);
mal_export BAT *getModules(void);

#define getSymbolIndex(N)  (int)(*(unsigned char*)(N))

/* MAL Clients */

enum clientmode {
	FREECLIENT,
	FINISHCLIENT,
	RUNCLIENT,
	BLOCKCLIENT
};

/*
 * The prompt structure is designed to simplify recognition of the
 * language framework for interaction. For access through an API we
 * assume the prompt is an ASCII string surrounded by a \001 character. This
 * simplifies recognition.  The information between the prompt brackets
 * can be used to pass the mode to the front-end. Moreover, the prompt
 * can be dropped if a single stream of information is expected from the
 * server (see mal_profiler.c).
 *
 * The user can request server-side compilation as part of the
 * initialization string. See the documentation on Scenarios.
 */
typedef struct CLIENT_INPUT {
	bstream *fdin;
	size_t yycur;
	int listing;
	const char *prompt;
	struct CLIENT_INPUT *next;
} ClientInput;

typedef str (*init_client)(Client, const char *, const char *, const char *);
typedef str (*exit_client)(Client);
typedef void (*engine_fptr)(Client);

struct CLIENT {
	int idx;		/* entry in mal_clients (-1 if free) */
	oid user;		/* user id in the auth administration */
	str username;		/* for event processor */
	/*
	 * The actions for a client is separated into several stages:
	 * parsing, strategic optimization, tactical optimization, and
	 * execution.  The routines to handle them are obtained once the
	 * scenario is chosen.  Each stage carries a state descriptor,
	 * but they share the IO state description. A backup structure
	 * is provided to temporarily switch to another scenario.
	 */
	str scenario;		/* scenario management references */
	engine_fptr engine;
	init_client initClient;
	exit_client exitClient;
	/* if set to 'S' it will put the process to sleep */
	bool sqlprofiler; /* control off-line sql performance monitoring */
	bool no_mitosis;  /* don't use mitosis optimizer */
	/*
	 * Each session comes with resource limitations and predefined settings.
	 */
	char optimizer[IDLENGTH]; /* The optimizer pipe preferred for this session */
	int workerlimit; /* maximum number of workthreads processing a query */
	int maxworkers;	 /* max_workers from db_user_info table */
	int memorylimit; /* maximum memory currently allowed in MB */
	lng maxmem;	 /* max_memory from db_user_info table */
	lng sessiontimeout; /* GDKusec() time when session should abort, 0 = no limit */
	int logical_sessiontimeout; /* logical session timeout, client defined */
	lng idletimeout;   /* idle in active transaction timeout */
	lng querytimeout;  /* timeout per query in usec, 0 = no limit */
	QryCtx qryctx;	   /* per query limitations */

	time_t login;		/* Time when this session started */
	lng session;		/* usec since start of server */
	time_t idle;		/* Time when the session became idle */
	str peer;		/* Remote end of network connection */
	const char *client_hostname; /* Host name if reported by client, peer otherwise */
	const char *client_application;	/* Application name reported by the client*/
	const char *client_library; /* MAPI client library reported by the client */
	long client_pid;  /* client process id reported by the client */
	const char *client_remark; /* Other information reported by the client */

	/*
	 * For program debugging and performance trace we keep the
	 * actual resource claims.
	 */
	time_t lastcmd;		/* set when query is received */

	/* The user can request a TRACE SQL statement, calling for
	 * collecting the events locally */
	BAT *profticks;
	BAT *profstmt;
	BAT *profevents;

	ATOMIC_TYPE lastprint; /* when we last printed the query, to be deprecated */
	ATOMIC_TYPE workers; /* number of threads working for this context */
	/*
	 * Communication channels for the interconnect are stored here.
	 * It is perfectly legal to have a client without input stream.
	 * It will simply terminate after consuming the input buffer.
	 */
	const char *srcFile;	/* NULL for stdin, or file name */
	bstream *fdin;
	size_t yycur;		/* the scanners current position */
	/*
	 * Keeping track of instructions executed is a valuable tool for
	 * script processing and debugging.  It can be changed at
	 * runtime for individual clients using the operation
	 * clients.listing(mask).  A listing bit controls the level of
	 * detail to be generated during program execution tracing.  The
	 * lowest level (1) simply dumps the input, (2) also
	 * demonstrates the MAL internal structure, (4) adds the type
	 * information.
	 */
	int listing;
	const char *prompt;	/* acknowledge prompt */
	size_t promptlength;
	ClientInput *bak; /* used for recursive script and string execution */

	stream *fdout;		/* streams from and to user. */
	/*
	 * In interactive mode, reading one line at a time, we should be
	 * aware of parsing compound structures, such as functions and
	 * barrier blocks. The level of nesting is maintained in
	 * blkmode, which is reset to zero upon encountering an end
	 * instruction, or the closing bracket has been detected. Once
	 * the complete structure has been parsed the program can be
	 * checked and executed.  Nesting is indicated using a '+'
	 * before the prompt.
	 */
	int blkmode;		/* control block parsing */
	enum clientmode mode;	/* FREECLIENT..BLOCKED */
	/*
	 * Client records are organized into a two-level dependency
	 * tree, where children may be created to deal with parallel
	 * processing activities. Each client runs in its own process
	 * thread. Its identity is retained here for access by others
	 * (=father).
	 */
	MT_Sema s;		/* sema to (de)activate thread */
	const char *mythread;
	Client father;
	/*
	 * Each client has a private entry point into the namespace and
	 * object space (the global variables).  Moreover, the parser
	 * needs some administration variables to keep track of critical
	 * elements.
	 */
	Module usermodule;	/* private user scope */
	Module curmodule; /* where to deliver the symbol, used by parser , only freed globally */
	Symbol curprg;	  /* container for the malparser */
	Symbol backup; /* saving the parser context for functions,commands/patterns */
	MalStkPtr glb; /* global variable stack */

	allocator *ma;		/* main client memory allocator */
	/*
	 * Here are pointers to scenario backends contexts.  For the
	 * time being just SQL.  We need a pointer for each of them,
	 * since they have to be able to interoperate with each other,
	 * e.g.  both contexts at the same time are in use.
	 */
	void *sqlcontext;

	/*
	 * Errors during copy into are collected in a user specific
	 * column set
	 */
	MT_Lock error_lock;
	BAT *error_row;
	BAT *error_fld;
	BAT *error_msg;
	BAT *error_input;

	size_t blocksize;
	protocol_version protocol;
	bool filetrans;	  /* whether the client can read files for us */
	char *handshake_options;
	char *query;	/* string, identify whatever we're working on */
};

mal_export int MAL_MAXCLIENTS;
mal_export ClientRec *mal_clients;
mal_export bool default_pipeline_mode;

mal_export Client MCgetClient(int id);
mal_export Client MCinitClient(oid user, bstream *fin, stream *fout);
mal_export void MCcloseClient(Client c);
mal_export int MCpushClientInput(Client c, bstream *new_input, int listing,
				 const char *prompt);
mal_export int MCvalid(Client c);
mal_export void MCsetClientInfo(Client c, const char *property,
				const char *value);

/* MAL Arguments */

#if !defined(NDEBUG) && defined(__GNUC__)
/* for ease of programming and debugging (assert reporting a useful
 * location), we use a GNU C extension to check the type of arguments,
 * and of course only when assertions are enabled */
#define getArgReference_TYPE(s, pci, k, TYPE)				\
	({								\
		assert((s)->stk[(pci)->argv[k]].vtype == TYPE_##TYPE);	\
		(TYPE *) getArgReference((s), (pci), (k));		\
	})
#define getArgReference_msk(s, pci, k)				\
	({							\
		ValRecord *v = &(s)->stk[(pci)->argv[k]];	\
		assert(v->vtype == TYPE_msk);			\
		&v->val.mval;					\
	})
#define getArgReference_bit(s, pci, k)				\
	({							\
		ValRecord *v = &(s)->stk[(pci)->argv[k]];	\
		assert(v->vtype == TYPE_bit);			\
		(bit *) &v->val.btval;				\
	})
#define getArgReference_sht(s, pci, k)				\
	({							\
		ValRecord *v = &(s)->stk[(pci)->argv[k]];	\
		assert(v->vtype == TYPE_sht);			\
		&v->val.shval;					\
	})
#define getArgReference_bat(s, pci, k)				\
	({							\
		ValRecord *v = &(s)->stk[(pci)->argv[k]];	\
		assert(v->bat);					\
		&v->val.bval;					\
	})
#define getArgReference_int(s, pci, k)				\
	({							\
		ValRecord *v = &(s)->stk[(pci)->argv[k]];	\
		assert(v->vtype == TYPE_int);			\
		&v->val.ival;					\
	})
#define getArgReference_bte(s, pci, k)				\
	({							\
		ValRecord *v = &(s)->stk[(pci)->argv[k]];	\
		assert(v->vtype == TYPE_bte);			\
		&v->val.btval;					\
	})
#define getArgReference_oid(s, pci, k)					\
	({								\
		ValRecord *v = &(s)->stk[(pci)->argv[k]];		\
		assert(v->vtype == TYPE_oid || v->vtype == TYPE_void);	\
		&v->val.oval;						\
	})
#define getArgReference_ptr(s, pci, k)				\
	({							\
		ValRecord *v = &(s)->stk[(pci)->argv[k]];	\
		assert(v->vtype == TYPE_ptr);			\
		&v->val.pval;					\
	})
#define getArgReference_flt(s, pci, k)				\
	({							\
		ValRecord *v = &(s)->stk[(pci)->argv[k]];	\
		assert(v->vtype == TYPE_flt);			\
		&v->val.fval;					\
	})
#define getArgReference_dbl(s, pci, k)				\
	({							\
		ValRecord *v = &(s)->stk[(pci)->argv[k]];	\
		assert(v->vtype == TYPE_dbl);			\
		&v->val.dval;					\
	})
#define getArgReference_lng(s, pci, k)				\
	({							\
		ValRecord *v = &(s)->stk[(pci)->argv[k]];	\
		assert(v->vtype == TYPE_lng);			\
		&v->val.lval;					\
	})
#ifdef HAVE_HGE
#define getArgReference_hge(s, pci, k)				\
	({							\
		ValRecord *v = &(s)->stk[(pci)->argv[k]];	\
		assert(v->vtype == TYPE_hge);			\
		&v->val.hval;					\
	})
#endif
#define getArgReference_str(s, pci, k)				\
	({							\
		ValRecord *v = &(s)->stk[(pci)->argv[k]];	\
		assert(v->vtype == TYPE_str);			\
		&v->val.sval;					\
	})
#else
#define getArgReference_TYPE(s, pci, k, TYPE)	((TYPE *) getArgReference(s, pci, k))
#define getArgReference_msk(s, pci, k)	(&(s)->stk[(pci)->argv[k]].val.mval)
#define getArgReference_bit(s, pci, k)	((bit *) &(s)->stk[(pci)->argv[k]].val.btval)
#define getArgReference_sht(s, pci, k)	(&(s)->stk[(pci)->argv[k]].val.shval)
#define getArgReference_bat(s, pci, k)	(&(s)->stk[(pci)->argv[k]].val.bval)
#define getArgReference_int(s, pci, k)	(&(s)->stk[(pci)->argv[k]].val.ival)
#define getArgReference_bte(s, pci, k)	(&(s)->stk[(pci)->argv[k]].val.btval)
#define getArgReference_oid(s, pci, k)	(&(s)->stk[(pci)->argv[k]].val.oval)
#define getArgReference_ptr(s, pci, k)	(&(s)->stk[(pci)->argv[k]].val.pval)
#define getArgReference_flt(s, pci, k)	(&(s)->stk[(pci)->argv[k]].val.fval)
#define getArgReference_dbl(s, pci, k)	(&(s)->stk[(pci)->argv[k]].val.dval)
#define getArgReference_lng(s, pci, k)	(&(s)->stk[(pci)->argv[k]].val.lval)
#ifdef HAVE_HGE
#define getArgReference_hge(s, pci, k)	(&(s)->stk[(pci)->argv[k]].val.hval)
#endif
#define getArgReference_str(s, pci, k)	(&(s)->stk[(pci)->argv[k]].val.sval)
#endif

/* MAL Types */

/* #define DEBUG_MAL_TYPE 1 */

#define TMPMARKER '_'
#define REFMARKER 'X'
#define REFMARKERC 'C'

#define newBatType(T)  (1 << 16 |  (T & 0377) )
#define getBatType(X)  ((X) & 0377 )
#define isaBatType(X)   (((1 << 16) & (X)) != 0)

#define isAnyExpression(X) ((X) >> 17)
#define isPolymorphic(X) isAnyExpression(X)

#define setTypeIndex(X,I) do { X |= ((I & 7)<<18); } while (0)
#define getTypeIndex(X)  (((X) >> 18) & 7)

#define setOptBat(X)   do { X |= (1 << 9); } while (0)
#define getOptBat(X)   (((X) >> 9) & 1)

#define isPolyType(X) (isAnyExpression(X) && getTypeIndex(X) > 0)

/*
 * The symbol/instruction kinds are introduced here instead of reusing
 * the defines derived from the parser to avoid a loop in the
 * define-structure.
 */

#define RAISEsymbol     21	/* flow of control modifiers */
#define CATCHsymbol     22
#define RETURNsymbol    23
#define BARRIERsymbol   24
#define REDOsymbol      25
#define LEAVEsymbol     26
#define EXITsymbol      27

#define ASSIGNsymbol    40	/* interpreter entry points */
#define ENDsymbol       41

#define COMMANDsymbol   61 /* these tokens should be the last group !! */
#define FUNCTIONsymbol  62 /* the designate the signature start */
#define PATTERNsymbol   63 /* the MAL self-reflection commands */

#define FCNcall     50		/* internal symbols */
#define CMDcall     51
#define PATcall     52		/* pattern call */

#define REMsymbol     99	/* commentary to be retained */

mal_export str getTypeName(allocator *ma, malType tpe);
mal_export str getTypeIdentifier(allocator *ma, malType tpe);
mal_export int getAtomIndex(const char *nme, size_t len, int deftpe);

/* MAL Stack */

#define STACKINCR   128
#define MAXGLOBALS  (4 * STACKINCR)

#define stackSize(CNT) (sizeof(ValRecord)*(CNT) + offsetof(MalStack, stk))

mal_export MalStkPtr newGlobalStack(allocator *ma, int size);
mal_export MalStkPtr reallocGlobalStack(allocator *ma, MalStkPtr s, int cnt);
mal_export void freeStack(MalStkPtr stk);

#define getStkRecord(S, P, I) (&(S)->stk[(P)->argv[I]])
#define getStkValue(S, P, I)  (getStkType(S, P, I) == TYPE_str		\
			       ? getStkRecord(S, P, I)->val.sval	\
			       : getStkRecord(S, P, I)->val.pval)
#define getStkType(S, P, I)   (S)->stk[(P)->argv[I]].vtype
#define setStkType(S, P, I, T) do { (S)->stk[(P)->argv[I]].vtype = T; } while (0)

/* MAL Namespace */

/* ! please keep this list sorted for easier maintenance ! */
#define FOREACH_NAME(FUNC)					\
	FUNC(affectedRows);					\
	FUNC(aggr);						\
	FUNC(alarm);						\
	FUNC(algebra);						\
	FUNC(alter_add_range_partition);			\
	FUNC(alter_add_table);					\
	FUNC(alter_add_value_partition);			\
	FUNC(alter_del_table);					\
	FUNC(alter_seq);					\
	FUNC(alter_set_table);					\
	FUNC(alter_table);					\
	FUNC(alter_user);					\
	FUNC(and);						\
	FUNC(append);						\
	FUNC(appendBulk);					\
	FUNC(assert);						\
	FUNC(avg);						\
	FUNC(bandjoin);						\
	FUNC(bat);						\
	FUNC(batalgebra);					\
	FUNC(batcalc);						\
	FUNC(batmal);						\
	FUNC(batmkey);						\
	FUNC(batmmath);						\
	FUNC(batmtime);						\
	FUNC(batsql);						\
	FUNC(batstr);						\
	FUNC(bbp);						\
	FUNC(between);						\
	FUNC(bind);						\
	FUNC(bind_dbat);					\
	FUNC(bind_idxbat);					\
	FUNC(block);						\
	FUNC(bstream);						\
	FUNC(calc);						\
	FUNC(claim);						\
	FUNC(clear_table);					\
	FUNC(columnBind);					\
	FUNC(comment_on);					\
	FUNC(compress);						\
	FUNC(connect);						\
	FUNC(contains);						\
	FUNC(copy_from);					\
	FUNC(corr);						\
	FUNC(count);						\
	FUNC(count_no_nil);					\
	FUNC(create_function);					\
	FUNC(create_role);					\
	FUNC(create_schema);					\
	FUNC(create_seq);					\
	FUNC(create_table);					\
	FUNC(create_trigger);					\
	FUNC(create_type);					\
	FUNC(create_user);					\
	FUNC(create_ustr);					\
	FUNC(create_view);					\
	FUNC(crossproduct);					\
	FUNC(cume_dist);					\
	FUNC(dataflow);						\
	FUNC(dbl);						\
	FUNC(decompress);					\
	FUNC(defaultpipe);					\
	FUNC(define);						\
	FUNC(delete);						\
	FUNC(delta);						\
	FUNC(dense_rank);					\
	FUNC(depend);						\
	FUNC(deregister);					\
	FUNC(dict);						\
	FUNC(diff);						\
	FUNC(diffcand);						\
	FUNC(difference);					\
	FUNC(disconnect);					\
	FUNC(drop_constraint);					\
	FUNC(drop_function);					\
	FUNC(drop_index);					\
	FUNC(drop_role);					\
	FUNC(drop_schema);					\
	FUNC(drop_seq);						\
	FUNC(drop_table);					\
	FUNC(drop_trigger);					\
	FUNC(drop_type);					\
	FUNC(drop_user);					\
	FUNC(drop_ustr);					\
	FUNC(drop_view);					\
	FUNC(emptybind);					\
	FUNC(emptybindidx);					\
	FUNC(endsWith);						\
	FUNC(eval);						\
	FUNC(exec);						\
	FUNC(export_bin_column);				\
	FUNC(exportOperation);					\
	FUNC(export_table);					\
	FUNC(fetch);						\
	FUNC(find);						\
	FUNC(firstn);						\
	FUNC(first_value);					\
	FUNC(for);						\
	FUNC(generator);					\
	FUNC(get);						\
	FUNC(getVariable);					\
	FUNC(grant);						\
	FUNC(grant_function);					\
	FUNC(grant_roles);					\
	FUNC(group);						\
	FUNC(groupby);						\
	FUNC(groupdone);					\
	FUNC(groupedfirstn);					\
	FUNC(grow);						\
	FUNC(hge);						\
	FUNC(iaggr);						\
	FUNC(ialgebra);						\
	FUNC(identity);						\
	FUNC(ifthenelse);					\
	FUNC(igroup);						\
	FUNC(importColumn);					\
	FUNC(importNulTerminated);				\
	FUNC(importRaw);					\
	FUNC(ilockedaggr);					\
	FUNC(int);						\
	FUNC(intersect);					\
	FUNC(intersectcand);					\
	FUNC(io);						\
	FUNC(iterator);						\
	FUNC(join);						\
	FUNC(json);						\
	FUNC(lag);						\
	FUNC(language);						\
	FUNC(last_value);					\
	FUNC(lead);						\
	FUNC(leftjoin);						\
	FUNC(like);						\
	FUNC(likejoin);						\
	FUNC(likeselect);					\
	FUNC(likeuselect);					\
	FUNC(lng);						\
	FUNC(lock);						\
	FUNC(lockedaggr);					\
	FUNC(lookup);						\
	FUNC(main);						\
	FUNC(mal);						\
	FUNC(manifold);						\
	FUNC(mapi);						\
	FUNC(markjoin);						\
	FUNC(markselect);					\
	FUNC(mask);						\
	FUNC(mat);						\
	FUNC(max);						\
	FUNC(maxlevenshtein);					\
	FUNC(mdb);						\
	FUNC(mergecand);					\
	FUNC(mergepack);					\
	FUNC(mergetable);					\
	FUNC(min);						\
	FUNC(minjarowinkler);					\
	FUNC(mirror);						\
	FUNC(mitosis);						\
	FUNC(mmath);						\
	FUNC(mtime);						\
	FUNC(multiplex);					\
	FUNC(mvc);						\
	FUNC(new);						\
	FUNC(nested);						\
	FUNC(next);						\
	FUNC(no_slices);					\
	FUNC(not);						\
	FUNC(not_like);						\
	FUNC(not_unique);					\
	FUNC(nth_slice);					\
	FUNC(nth_value);					\
	FUNC(ntile);						\
	FUNC(optimizer);					\
	FUNC(outercrossproduct);				\
	FUNC(outerjoin);					\
	FUNC(outerselect);					\
	FUNC(pack);						\
	FUNC(packIncrement);					\
	FUNC(parameters);					\
	FUNC(pass);						\
	FUNC(percent_rank);					\
	FUNC(pipelines);					\
	FUNC(predicate);					\
	FUNC(print);						\
	FUNC(prod);						\
	FUNC(profiler);						\
	FUNC(project);						\
	FUNC(projectdelta);					\
	FUNC(projection);					\
	FUNC(projectionpath);					\
	FUNC(put);						\
	FUNC(querylog);						\
	FUNC(raise);						\
	FUNC(rangejoin);					\
	FUNC(rank);						\
	FUNC(reconnect);					\
	FUNC(register);						\
	FUNC(register_supervisor);				\
	FUNC(remap);						\
	FUNC(remote);						\
	FUNC(rename_column);					\
	FUNC(rename_schema);					\
	FUNC(rename_table);					\
	FUNC(rename_user);					\
	FUNC(renumber);						\
	FUNC(replace);						\
	FUNC(resultSet);					\
	FUNC(revoke);						\
	FUNC(revoke_function);					\
	FUNC(revoke_roles);					\
	FUNC(row_number);					\
	FUNC(rpc);						\
	FUNC(rsColumn);						\
	FUNC(rtree);						\
	FUNC(sample);						\
	FUNC(select);						\
	FUNC(selectNotNil);					\
	FUNC(sema);						\
	FUNC(semijoin);						\
	FUNC(series);						\
	FUNC(setAccess);					\
	FUNC(set_protocol);					\
	FUNC(setVariable);					\
	FUNC(single);						\
	FUNC(slice);						\
	FUNC(slicer);						\
	FUNC(sort);						\
	FUNC(sortReverse);					\
	FUNC(sql);						\
	FUNC(sqlcatalog);					\
	FUNC(startsWith);					\
	FUNC(stoptrace);					\
	FUNC(str);						\
	FUNC(streams);						\
	FUNC(strimps);						\
	FUNC(subavg);						\
	FUNC(subcount);						\
	FUNC(subdelta);						\
	FUNC(subdiff);						\
	FUNC(subgroup);						\
	FUNC(subgroupdone);					\
	FUNC(submax);						\
	FUNC(submin);						\
	FUNC(subprod);						\
	FUNC(subslice);						\
	FUNC(subsum);						\
	FUNC(subuniform);					\
	FUNC(sum);						\
	FUNC(take);						\
	FUNC(thetajoin);					\
	FUNC(thetaselect);					\
	FUNC(tid);						\
	FUNC(total);						\
	FUNC(transaction);					\
	FUNC(transaction_abort);				\
	FUNC(transaction_begin);				\
	FUNC(transaction_commit);				\
	FUNC(transaction_release);				\
	FUNC(transaction_rollback);				\
	FUNC(umask);						\
	FUNC(unionfunc);					\
	FUNC(unique);						\
	FUNC(unlock);						\
	FUNC(update);						\
	FUNC(user);						\
	FUNC(window_bound);					\
	FUNC(zero_or_one)	/* no ; on last entry */
/* ! please keep this list sorted for easier maintenance ! */

#define NAME_EXPORT(NAME) mal_export const char NAME##Ref[]

FOREACH_NAME(NAME_EXPORT);
mal_export const char divRef[];
mal_export const char eqRef[];
mal_export const char minusRef[];
mal_export const char modRef[];
mal_export const char mulRef[];
mal_export const char plusRef[];

mal_export void initNamespace(void);
mal_export const char *putName(const char *nme);
mal_export const char *putNameLen(const char *nme, size_t len);
mal_export const char *getName(const char *nme);
mal_export const char *getNameLen(const char *nme, size_t len);

/* MAL Instruction */

#define isaSignature(P)  ((P)->token >=COMMANDsymbol || (P)->token == PATTERNsymbol)

#define DEBUG_MAL_INSTR
#define MAXARG 8				/* was 4 BEWARE the code depends on this knowledge, where? */
#define STMT_INCREMENT 4
#define MAL_VAR_WINDOW  16		// was 32
#define MAXLISTING (64*1024)

/* Allocation of space assumes a rather exotic number of
 * arguments. Access to module and function name are cast in macros to
 * prepare for separate name space management. */
#define getModuleId(P)		((P)->modname)
#ifdef NDEBUG
#define setModuleId(P,S)	do { (P)->modname = (S); } while (0)
#else
static inline void
setModuleId(InstrPtr p, const char *s)
{
	assert(s == getName(s));
	p->modname = s;
}
#endif
#define setModuleScope(P,S)	do {(P)->modname= (S)==NULL?NULL: (S)->name;} while (0)

#define getFunctionId(P)	((P)->fcnname)
#ifdef NDEBUG
#define setFunctionId(P,S)	do { (P)->fcnname = (S); } while (0)
#else
static inline void
setFunctionId(InstrPtr p, const char *s)
{
	assert(s == getName(s));
	p->fcnname = s;
}
#endif
#define garbageControl(P)	((P)->gc)

#define getInstrPtr(M,I)	((M)->stmt[I])
#define putInstrPtr(M,I,P)	(M)->stmt[I] = P
#define getSignature(S)		getInstrPtr((S)->def,0)
#define getFcnName(M)		getFunctionId(getInstrPtr(M,0))
#define getArgCount(M)		getInstrPtr(M,0)->argc
#define getModName(M)		getModuleId(getInstrPtr(M,0))
#define getPrgSize(M)		(M)->stop

#define getVar(M,I)			(&(M)->var[I])
#define getVarType(M,I)		((M)->var[I].type)
mal_export char *getVarNameIntoBuffer(MalBlkPtr mb, int idx, char *buf)
ATTR_ACCESS(write_only, 3);

static inline int
getGDKType(int type)
{
	if (type <= TYPE_str)
		return type;
	if (type == TYPE_any || type == TYPE_void)
		return TYPE_void;
	return ATOMtype(type);
}
#define getVarKind(M,I)		((M)->var[I].kind)
#define getVarGDKType(M,I)	getGDKType((M)->var[I].type)
#define setVarType(M,I,V)	((M)->var[I].type = (V))
#define setVarKind(M,I,V)	((M)->var[I].kind = (V))	/* either _, X, or C */

#define clrVarFixed(M,I)	((M)->var[I].fixedtype = 0)
#define setVarFixed(M,I)	((M)->var[I].fixedtype = 1)
#define isVarFixed(M,I)		((M)->var[I].fixedtype)

#define clrVarCleanup(M,I)	((M)->var[I].cleanup = 0)
#define setVarCleanup(M,I)	((M)->var[I].cleanup = 1)
#define isVarCleanup(M,I)	((M)->var[I].cleanup)

#define isTmpVar(M,I)		(getVarKind(M,I) == REFMARKER)

#define clrVarUsed(M,I)		((M)->var[I].used = 0)
#define setVarUsed(M,I)		((M)->var[I].used = 1)
#define isVarUsed(M,I)		((M)->var[I].used)

#define clrVarDisabled(M,I)	((M)->var[I].disabled = 0)
#define setVarDisabled(M,I)	((M)->var[I].disabled = 1)
#define isVarDisabled(M,I)	((M)->var[I].disabled)

#define clrVarInit(M,I)		((M)->var[I].initialized = 0)
#define setVarInit(M,I)		((M)->var[I].initialized = 1)
#define isVarInit(M,I)		((M)->var[I].initialized)

#define clrVarTypedef(M,I)	((M)->var[I].typevar = 0)
#define setVarTypedef(M,I)	((M)->var[I].typevar = 1)
#define isVarTypedef(M,I)	((M)->var[I].typevar)

#define clrVarConstant(M,I)	((M)->var[I].constant = 0)
#define setVarConstant(M,I)	((M)->var[I].constant = 1)
#define isVarConstant(M,I)	((M)->var[I].constant)

#define setVarDeclared(M,I,X)	((M)->var[I].declared = (X))
#define getVarDeclared(M,I)	((M)->var[I].declared)

#define setVarUpdated(M,I,X)	((M)->var[I].updated = (X))
#define getVarUpdated(M,I)	((M)->var[I].updated)

#define setVarEolife(M,I,X)	((M)->var[I].eolife = (X))
#define getVarEolife(M,I)	((M)->var[I].eolife)

#define setVarScope(M,I,S)	((M)->var[I].depth = (S))
#define getVarScope(M,I)	((M)->var[I].depth)

#define clrVarCList(M,I)	((M)->var[I].kind = REFMARKER)
#define setVarCList(M,I)	((M)->var[I].kind = REFMARKERC)
#define isVarCList(M,I)		((M)->var[I].kind == REFMARKERC)

#define getVarConstant(M,I)	((M)->var[I].value)
#define getVarValue(M,I)	VALget(&(M)->var[I].value)

#define setRowCnt(M,I,C)	((M)->var[I].rowcnt = (C))
#define getRowCnt(M,I)		((M)->var[I].rowcnt)

#define getVarSTC(M,I)		((M)->var[I].stc)

#define getDestVar(P)		((P)->argv[0])
#define setDestVar(P,X)		((P)->argv[0] = (X))
#define setDestType(M,P,V)	setVarType((M),getDestVar(P),V)
static inline malType
getDestType(MalBlkPtr mb, InstrPtr p)
{
	if (p->argc > 0)
		return getVarType(mb, getDestVar(p));
	return TYPE_any;
}
#define getArg(P,I)			(P)->argv[I]
#define setArg(P,I,R)		((P)->argv[I] = (R))
#define getArgName(M,P,I)	(M)->var[(P)->argv[I]].name
#define getArgNameIntoBuffer(M,P,I,B)	getVarNameIntoBuffer((M),(P)->argv[I], B)
#define getArgType(M,P,I)	getVarType((M),(P)->argv[I])
#define getArgGDKType(M,P,I) getVarGDKType((M),(P)->argv[I])

mal_export InstrPtr newInstruction(MalBlkPtr mb, const char *modnme,
				   const char *fcnnme);
mal_export InstrPtr newInstructionArgs(MalBlkPtr mb, const char *modnme,
				       const char *fcnnme, int args);
mal_export InstrPtr copyInstruction(MalBlkPtr mb, const InstrRecord *p);
mal_export InstrPtr copyInstructionArgs(MalBlkPtr mb, const InstrRecord *p, int args);
mal_export void freeInstruction(MalBlkPtr mb, InstrPtr p);
mal_export void clrFunction(InstrPtr p);
mal_export Symbol newSymbol(const char *nme, int kind);
mal_export void freeSymbol(Symbol s);
mal_export void freeSymbolList(Symbol s);

mal_export MalBlkPtr newMalBlk(int elements);
mal_export str resetMalBlk(MalBlkPtr *mb);
mal_export int newMalBlkStmt(MalBlkPtr mb, int elements);
mal_export int resizeMalBlk(MalBlkPtr mb, int elements);
mal_export void freeMalBlk(MalBlkPtr mb);
mal_export MalBlkPtr copyMalBlk(MalBlkPtr mb);
mal_export void moveInstruction(MalBlkPtr mb, int pc, int target);
mal_export str operatorName(int i);

mal_export int findVariable(MalBlkPtr mb, const char *name);
mal_export int findVariableLength(MalBlkPtr mb, const char *name, int len);
mal_export str getArgDefault(MalBlkPtr mb, InstrPtr p, int idx);
mal_export int newVariable(MalBlkPtr mb, const char *name, size_t len,
			   malType type);
mal_export void setVariableType(MalBlkPtr mb, const int idx, malType type);
mal_export int newTmpVariable(MalBlkPtr mb, malType type);
mal_export int newTypeVariable(MalBlkPtr mb, malType type);
mal_export void clearVariable(MalBlkPtr mb, int varid);
mal_export int cpyConstant(MalBlkPtr mb, VarPtr vr);
mal_export int defConstant(MalBlkPtr mb, int type, ValPtr cst);
mal_export int fndConstant(MalBlkPtr mb, const ValRecord *cst, int depth);
mal_export str convertConstant(allocator *ma, malType type, ValPtr vr);

mal_export void pushInstruction(MalBlkPtr mb, InstrPtr p);
mal_export InstrPtr pushArgument(MalBlkPtr mb, InstrPtr p, int varid);
mal_export InstrPtr pushReturn(MalBlkPtr mb, InstrPtr p, int varid);
mal_export InstrPtr pushArgumentId(MalBlkPtr mb, InstrPtr p, const char *name);
mal_export void delArgument(InstrPtr p, int varid);
mal_export void setArgType(MalBlkPtr mb, InstrPtr p, int i, int tpe);
mal_export void setReturnArgument(InstrPtr p, int varid);
mal_export void setPolymorphic(InstrPtr p, int tpe, int force);
/* Utility macros to inspect an instruction */
#define functionStart(X) ((X)->token == FUNCTIONsymbol ||	\
			  (X)->token == COMMANDsymbol)
#define patternStart(X)  ((X)->token == PATTERNsymbol)
#define functionExit(X)  ((X)->token == ENDsymbol)

#define blockStart(X)   ((X)->barrier && (((X)->barrier == BARRIERsymbol || \
					   (X)->barrier == CATCHsymbol)))
#define blockExit(X) ((X)->barrier == EXITsymbol)
#define blockReturn(X) ((X)->barrier == RETURNsymbol)
#define blockCntrl(X) ((X)->barrier== LEAVEsymbol ||	\
		       (X)->barrier== REDOsymbol ||	\
		       (X)->barrier== RETURNsymbol)
#define isLinearFlow(X)  (!(blockStart(X) || blockExit(X) ||		\
			    (X)->barrier== LEAVEsymbol ||  (X)->barrier== REDOsymbol))

/* MAL Authorization */

#define MAL_ADMIN ((oid) 0)

mal_export str AUTHunlockVault(const char *password);
mal_export str AUTHverifyPassword(const char *passwd);
mal_export str AUTHdecypherValue(allocator *, str *ret, const char *value);
mal_export str AUTHcypherValue(allocator *, str *ret, const char *value);
mal_export str AUTHrequireAdmin(Client c);
mal_export str AUTHGeneratePasswordHash(allocator *, str *res, const char *value);

/* MAL Builder */

mal_export InstrPtr newStmt(MalBlkPtr mb, const char *module, const char *name);
mal_export InstrPtr newStmtArgs(MalBlkPtr mb, const char *module,
				const char *name, int args);
mal_export InstrPtr newAssignment(MalBlkPtr mb);
mal_export InstrPtr newAssignmentArgs(MalBlkPtr mb, int args);
mal_export InstrPtr newCatchStmt(MalBlkPtr mb, const char *nme);
mal_export InstrPtr newRaiseStmt(MalBlkPtr mb, const char *nme);
mal_export InstrPtr newExitStmt(MalBlkPtr mb, const char *nme);
mal_export InstrPtr newFcnCall(MalBlkPtr mb, const char *mod, const char *fcn);
mal_export InstrPtr newFcnCallArgs(MalBlkPtr mb, const char *mod,
				   const char *fcn, int args);
mal_export InstrPtr pushEndInstruction(MalBlkPtr mb);

/* all the below push* functions (and also pushArgument) return NULL
 * _only_ if q is NULL, else they return q or a valid new instruction
 * (and the old q was then freed); in case of error, mb->errors is set
 * to a non-NULL value */
mal_export InstrPtr pushSht(MalBlkPtr mb, InstrPtr q, sht val);
mal_export InstrPtr pushInt(MalBlkPtr mb, InstrPtr q, int val);
mal_export InstrPtr pushLng(MalBlkPtr mb, InstrPtr q, lng val);
#ifdef HAVE_HGE
mal_export InstrPtr pushHge(MalBlkPtr mb, InstrPtr q, hge val);
#endif
mal_export InstrPtr pushBte(MalBlkPtr mb, InstrPtr q, bte val);
mal_export InstrPtr pushOid(MalBlkPtr mb, InstrPtr q, oid val);
mal_export InstrPtr pushVoid(MalBlkPtr mb, InstrPtr q);
mal_export InstrPtr pushDbl(MalBlkPtr mb, InstrPtr q, dbl val);
mal_export InstrPtr pushFlt(MalBlkPtr mb, InstrPtr q, flt val);
mal_export InstrPtr pushStr(MalBlkPtr mb, InstrPtr q, const char *val);
mal_export InstrPtr pushBit(MalBlkPtr mb, InstrPtr q, bit val);
mal_export InstrPtr pushNil(MalBlkPtr mb, InstrPtr q, int tpe);
mal_export InstrPtr pushNilBat(MalBlkPtr mb, InstrPtr q);
mal_export InstrPtr pushType(MalBlkPtr mb, InstrPtr q, int tpe);
mal_export InstrPtr pushNilType(MalBlkPtr mb, InstrPtr q, char *tpe);
mal_export InstrPtr pushZero(MalBlkPtr mb, InstrPtr q, int tpe);
mal_export InstrPtr pushValue(MalBlkPtr mb, InstrPtr q, const ValRecord *cst);

mal_export int getIntConstant(MalBlkPtr mb, int val);
mal_export int getLngConstant(MalBlkPtr mb, lng val);
mal_export int getShtConstant(MalBlkPtr mb, sht val);
mal_export int getBteConstant(MalBlkPtr mb, bte val);
mal_export int getOidConstant(MalBlkPtr mb, oid val);
mal_export int getDblConstant(MalBlkPtr mb, dbl val);
mal_export int getFltConstant(MalBlkPtr mb, flt val);
mal_export int getStrConstant(MalBlkPtr mb, str val);
mal_export int getBitConstant(MalBlkPtr mb, bit val);
#ifdef HAVE_HGE
mal_export int getHgeConstant(MalBlkPtr mb, hge val);
#endif

/* MAL Exceptions */

/* These are the exceptions known, adding new ones here requires to also
 * add the "full" name to the exceptionNames array in mal_exception.c */
enum malexception {
	MAL = 0,
	ILLARG,
	OUTOFBNDS,
	IO,
	INVCRED,
	OPTIMIZER,
	STKOF,
	SYNTAX,
	TYPE,
	LOADER,
	PARSE,
	ARITH,
	PERMD,
	SQL,
	REMOTE
};

#define MAL_SUCCEED ((str) 0)	/* no error */

#define throw		return createException

#define rethrow(FCN, TMP, PRV)						\
	do { if ((TMP = (PRV)) != MAL_SUCCEED) return(TMP); } while(0)

mal_export str createException(enum malexception, const char *,
			       _Printf_format_string_ const char *, ...)
	ATTR_MALLOC
	ATTR_FORMAT(__printf__, 3, 4)
	ATTR_RETURNS_NONNULL;
mal_export char *concatErrors(char *err1, const char *err2)
	ATTR_NONNULL(1, 2)
	ATTR_RETURNS_NONNULL;
mal_export bool isExceptionVariable(const char *nme);

mal_export enum malexception getExceptionType(const char *);
mal_export str getExceptionPlace(allocator *ma, const char *);
mal_export str getExceptionMessageAndState(const char *);
mal_export str getExceptionMessage(const char *);

/* MAL Errors */

#define MANUAL_HELP "See documentation for details"

#define PROGRAM_GENERAL "Program contains errors."
#define PROGRAM_NYI  "Not yet implemented"

#define SYNTAX_GENERAL	"Syntax error detected."
#define SYNTAX_SIGNATURE "Function signature missing."

#define SEMANTIC_GENERAL "Semantic errors detected"
#define SEMANTIC_PROGRAM_ERRORS "Program contains semantic errors."
#define SEMANTIC_SIGNATURE_MISSING "Function signature missing."
#define SEMANTIC_OPERATION_MISSING "Operation not found."
#define SEMANTIC_TYPE_ERROR "Explicit type required"
#define SEMANTIC_TYPE_MISMATCH "Type mismatch"

#define INTERNAL_BAT_ACCESS "Internal error, can not access BAT."
#define INTERNAL_BAT_HEAD "BAT has wrong head type"
#define INTERNAL_OBJ_CREATE "Can not create object"
#define INTERNAL_AUTHORIZATION "authorization BATs not empty"

#define MAL_STACK_FAIL	"Running out of stack space."
#define MAL_CALLDEPTH_FAIL	"Recursive call limit reached."

#define INVCRED_ACCESS_DENIED "access denied for user"
#define INVCRED_INVALID_USER "invalid credentials for user"
#define INVCRED_REMOVE_USER "Can not remove user"
#define INVCRED_WRONG_ID "Undefined client id"

#define RUNTIME_IO_EOF "Attempt to read beyond end-of-file"
#define RUNTIME_FILE_NOT_FOUND "File not found"
#define RUNTIME_UNLINK "File could not be unlinked"
#define RUNTIME_DIR_ERROR "Unable to open directory"
#define RUNTIME_CREATE_ERROR "Unable to create file/directory"
#define RUNTIME_STREAM_FAILED "Could not create stream"
#define RUNTIME_STREAM_WRITE "Could not write to stream"
#define RUNTIME_STREAM_INPUT "Could not read from stream"

#define RUNTIME_LOAD_ERROR "Loading error"
#define RUNTIME_OBJECT_MISSING "Object not found"
#define RUNTIME_SIGNATURE_MISSING "The <module>.<function> not found"
#define RUNTIME_OBJECT_UNDEFINED "Object not found"
#define RUNTIME_UNKNOWN_INSTRUCTION "Instruction type not supported"
#define RUNTIME_QRY_TIMEOUT "Query aborted due to timeout"
#define RUNTIME_QRY_INTERRUPT "Query interrupted"
#define RUNTIME_SESSION_TIMEOUT "Query aborted due to session timeout"
#define OPERATION_FAILED "operation failed"
#define _OPERATION_FAILED "Operation failed"

#define BOX_CLOSED "Box is not open"

#define SABAOTH_NOT_INITIALIZED "Sabaoth not initialized"
#define SABAOTH_USE_RESTRICTION "Sabaoth was not initialized as active database"

#define SCENARIO_NOT_FOUND "Scenario not initialized"

#define MACRO_SYNTAX_ERROR "RETURN statement is not the last one"
#define MACRO_DUPLICATE "Duplicate macro expansion"
#define MACRO_TOO_DEEP "Too many macro expansions"

#define OPTIMIZER_CYCLE "Too many optimization cycles"

#define ILLARG_NOTNIL " NIL not allowed"
#define ILLARG_CONSTANTS "Constant argument required"

#define ILLEGAL_ARGUMENT "Illegal argument"
#define IDENTIFIER_EXPECTED "Identifier expected"
#define POSITIVE_EXPECTED "Argument must be positive"
#define ARGUMENT_TOO_LARGE "Argument too large"
#define TOO_MANY_BITS "Too many bits"
#define DUPLICATE_DEFINITION "Duplicate definition"
#define RANGE_ERROR "Range error"

#define SERVER_STOPPED "Server stopped"

#define XML_PARSE_ERROR "Document parse error"
#define XML_COMMENT_ERROR "Comment may not contain '--'"
#define XML_PI_ERROR "No processing instruction target specified"
#define XML_VERSION_ERROR "Illegal XML version"
#define XML_STANDALONE_ERROR "Illegal XML standalone value"
#define XML_NOT_WELL_FORMED "Resulting document not well-formed"
#define XML_ATTRIBUTE_ERROR "No attribute name specified"
#define XML_ATTRIBUTE_INVALID "Invalid attribute name"
#define XML_NO_ELEMENT "No element name specified"
#define XML_NO_NAMESPACE "Namespace support not implemented"
#define XML_ILLEGAL_NAMESPACE "Illegal namespace"
#define XML_ILLEGAL_ATTRIBUTE "Illegal attribute"
#define XML_ILLEGAL_CONTENT "Illegal content"

/* GDK_EXCEPTION should be by itself, i.e. not concatenated with some
 * other string; to enforce this we have the parentheses */
#define GDK_EXCEPTION ("GDK reported error.")
#define MAL_DEPRECATED "Deprecated MAL operation."

#define TYPE_NOT_SUPPORTED "Type is not supported"

/* MAL Resolver */

mal_export str chkProgram(Module s, MalBlkPtr mb);
mal_export int chkInstruction(Module s, MalBlkPtr mb, InstrPtr p);
mal_export str chkTypes(Module s, MalBlkPtr mb, int silent);
mal_export void typeChecker(Module scope, MalBlkPtr mb, InstrPtr p, int p_idx,
			    int silent);

/*
 * @- Type resolution algorithm.
 * Every actual argument of a function call should be type compatible
 * with the formal argument, and the function result type should be
 * compatible with the destination variable.
 * In both cases the 'receiving' variable may not be fully qualified,
 * i.e. of type 'any'. The type resolution algorithm creates the concrete
 * type for subsequent use.
 */
mal_export int resolvedType(int dsttype, int srctype);

/* MAL Function */

#define getLastUpdate(L,I)	((L)->var[I].updated)
#define getEndScope(L,I)	((L)->var[I].eolife)
#define getBeginScope(L,I)	((L)->var[I].declared)

mal_export Symbol newFunction(const char *mod, const char *nme, int kind);
mal_export Symbol newFunctionArgs(const char *mod, const char *nme, int kind,
				  int args);
mal_export int getPC(MalBlkPtr mb, InstrPtr p);
mal_export void setVariableScope(MalBlkPtr mb);
mal_export void printFunction(stream *fd, MalBlkPtr mb, MalStkPtr stk,
			      int flg);

/* MAL Prelude */

mal_export void mal_module(const char *name, mel_atom * atoms,
			   mel_func * funcs);
mal_export void mal_module2(const char *name, mel_atom * atoms,
			    mel_func * funcs, mel_init initfunc,
			    const char *code);
mal_export str malIncludeModules(Client c, const char *const *modules,
				 int listing, bool embedded,
				 const char *initpasswd);

/* MAL Import */

mal_export str malIncludeString(Client c, const char *name, str mal,
				int listing, MALfcn address);
mal_export str malInclude(Client c, const char *name, int listing);

/* MAL Linker */

#define MAL_EXT ".mal"
#define SQL_EXT ".sql"

#ifdef HAVE_DLFCN_H
#include <dlfcn.h>
#else
#define RTLD_LAZY   1
#define RTLD_NOW    2
#define RTLD_GLOBAL 4
#endif

mal_export char *MSP_locate_sqlscript(allocator *ma, const char *mod_name);
mal_export str loadLibrary(const char *modulename, int flag);

/* MAL Listing */

mal_export str fcnDefinition(MalBlkPtr mb, InstrPtr p, str t, int flg,
			     str base, size_t len);
mal_export str cfcnDefinition(Symbol s, str base, size_t len);
mal_export void printInstruction(stream *fd, MalBlkPtr mb, MalStkPtr stk,
				 InstrPtr p, int flg);
mal_export str instruction2str(MalBlkPtr mb, MalStkPtr stl, InstrPtr p,
			       int hidden);
mal_export str mal2str(MalBlkPtr mb, int first, int last);

#endif
