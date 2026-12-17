/*-------------------------------------------------------------------------
 *
 * copyapi.h
 *	  API for COPY TO/FROM handlers
 *
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/commands/copyapi.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef COPYAPI_H
#define COPYAPI_H

#include "commands/copy_state.h"
#include "commands/copy.h"

/*
 * API structure for a COPY TO format implementation. Note this must be
 * allocated in a server-lifetime manner, typically as a static const struct.
 *
 * A custom format can keep its own state for the COPY in
 * cstate->format_private.  It allocates the state in cstate->copycontext,
 * since CopyToOneRow is called in a memory context that is reset for each
 * row.  CopyToEnd isn't called if an error aborts the COPY.
 */
typedef struct CopyToRoutine
{
	/*
	 * Set output function information. This callback is called once at the
	 * beginning of COPY TO.
	 *
	 * 'finfo' can be optionally filled to provide the catalog information of
	 * the output function.
	 *
	 * 'atttypid' is the OID of data type used by the relation's attribute.
	 *
	 * 'finfo' points to cstate->out_functions[attnum - 1].  A custom format
	 * can leave this callback NULL.
	 */
	void		(*CopyToOutFunc) (CopyToState cstate, Oid atttypid,
								  FmgrInfo *finfo);

	/*
	 * Start a COPY TO. This callback is called once at the beginning of COPY
	 * TO.
	 *
	 * 'tupDesc' is the tuple descriptor of the relation from where the data
	 * is read.
	 */
	void		(*CopyToStart) (CopyToState cstate, TupleDesc tupDesc);

	/*
	 * Write one row stored in 'slot' to the destination.
	 *
	 * The slot has all the attributes of the relation, but a custom format
	 * writes only the ones in cstate->attnumlist.  The user may have no
	 * privileges for the others.
	 */
	void		(*CopyToOneRow) (CopyToState cstate, TupleTableSlot *slot);

	/*
	 * End a COPY TO. This callback is called once at the end of COPY TO.
	 */
	void		(*CopyToEnd) (CopyToState cstate);
} CopyToRoutine;

/*
 * API structure for a COPY FROM format implementation. Note this must be
 * allocated in a server-lifetime manner, typically as a static const struct.
 *
 * A custom format can keep its own state for the COPY in
 * cstate->format_private.  It allocates the state in cstate->copycontext,
 * since CopyFromOneRow is called in a memory context that is reset for each
 * row.  CopyFromEnd isn't called if an error aborts the COPY.
 */
typedef struct CopyFromRoutine
{
	/*
	 * Set input function information. This callback is called once at the
	 * beginning of COPY FROM.
	 *
	 * 'finfo' can be optionally filled to provide the catalog information of
	 * the input function.
	 *
	 * 'typioparam' can be optionally filled to define the OID of the type to
	 * pass to the input function.'atttypid' is the OID of data type used by
	 * the relation's attribute.
	 *
	 * 'finfo' and 'typioparam' point to cstate->in_functions[attnum - 1] and
	 * cstate->typioparams[attnum - 1].  A custom format can leave this
	 * callback NULL.
	 */
	void		(*CopyFromInFunc) (CopyFromState cstate, Oid atttypid,
								   FmgrInfo *finfo, Oid *typioparam);

	/*
	 * Start a COPY FROM. This callback is called once at the beginning of
	 * COPY FROM.
	 *
	 * 'tupDesc' is the tuple descriptor of the relation where the data needs
	 * to be copied. This can be used for any initialization steps required by
	 * a format.
	 */
	void		(*CopyFromStart) (CopyFromState cstate, TupleDesc tupDesc);

	/*
	 * Read one row from the source and fill *values and *nulls.
	 *
	 * The arrays have an element for each attribute of the relation, and are
	 * initialized to null.  The callback sets the attributes in
	 * cstate->attnumlist.  Core resets the others, which the user may have no
	 * privileges for, and fills in their default values.
	 *
	 * 'econtext' is used to evaluate default expression for each column that
	 * is either not read from the file or is using the DEFAULT option of COPY
	 * FROM. It is NULL if no default values are used.
	 *
	 * Returns false if there are no more tuples to read.
	 *
	 * A custom format must return values that are valid for the attributes,
	 * including the typmod and the domain constraints, which core doesn't
	 * check.  The type's input or receive function applies them when called
	 * with the typmod, as CopyFromConvertField() below does.
	 *
	 * Once a custom format returns false, core reports an error if more input
	 * follows, as the binary format does after its end marker, so that a
	 * CopyFail message that the client sends after the data aborts the COPY.
	 * A format that reads ahead into a buffer of its own has to check the
	 * rest of it by itself.
	 */
	bool		(*CopyFromOneRow) (CopyFromState cstate, ExprContext *econtext,
								   Datum *values, bool *nulls);

	/*
	 * End a COPY FROM. This callback is called once at the end of COPY FROM.
	 */
	void		(*CopyFromEnd) (CopyFromState cstate);
} CopyFromRoutine;

/*
 * Optional callback to process an option of a custom format.  Core calls it
 * for each option that it doesn't recognize, once it has parsed all of its
 * own options.  The format keeps what it needs in opts->format_private_opts.
 *
 * Returns false if the option isn't the format's either, and core reports it
 * as not recognized.  The callback reports an invalid value or a duplicate
 * option by itself; see errorConflictingDefElem().  'pstate' can be NULL.
 */
typedef bool (*ProcessOneCopyOptionFn) (ParseState *pstate,
										CopyFormatOptions *opts,
										bool is_from, DefElem *option);

/*
 * Optional callback to validate the options of a custom format as a whole,
 * called once all the options have been processed, even if no option of the
 * format was given.
 *
 * Core sets the options of the built-in formats, such as DELIMITER and NULL,
 * only if they are given, and records the ones given in opts->specified_opts,
 * which also tells HEADER false from no HEADER option.  The format gives its
 * own meaning to the ones in its accept_options, and checks them here.  Core
 * rejects the others, as well as DEFAULT and ON_ERROR, and checks only what
 * doesn't depend on the format, such as the direction of FORCE_QUOTE.  A
 * callback that sets opts->null_print sets opts->null_print_len too.
 *
 * opts->format_private_opts and what the callback sets in 'opts' are
 * allocated in the current memory context, which is cstate->copycontext for
 * a COPY.
 */
typedef void (*ValidateCopyOptionsFn) (CopyFormatOptions *opts, bool is_from);

/*
 * The COPY_OPTION_* flags (see copy.h) of the options of the built-in formats
 * that a custom format can accept.  Core implements the other options by
 * itself, or doesn't allow them with a custom format, such as DEFAULT.
 */
#define COPY_CUSTOM_FORMAT_OPTIONS \
	(COPY_OPTION_DELIMITER | COPY_OPTION_NULL | COPY_OPTION_HEADER | \
	 COPY_OPTION_QUOTE | COPY_OPTION_ESCAPE | COPY_OPTION_FORCE_QUOTE | \
	 COPY_OPTION_FORCE_NOT_NULL | COPY_OPTION_FORCE_NULL | \
	 COPY_OPTION_FORCE_ARRAY)

/*
 * Information about a custom format, passed to RegisterCopyCustomFormat().
 * Core keeps a pointer to it, so it must be allocated in a server-lifetime
 * manner, typically as a static const struct.
 *
 * accept_options is a bitmask of the flags in COPY_CUSTOM_FORMAT_OPTIONS for
 * the options that the format accepts.  Core rejects the others, so a format
 * written before a flag is added rejects the option too.
 */
typedef struct CopyCustomFormatEntry
{
	const char *name;			/* format name */
	bool		binary;			/* use binary format in the COPY protocol? */
	const CopyToRoutine *to_routine;	/* NULL if COPY TO isn't supported */
	const CopyFromRoutine *from_routine;	/* NULL if COPY FROM isn't
											 * supported */
	uint32		accept_options; /* COPY_OPTION_* flags; see above */
	ProcessOneCopyOptionFn option_fn;	/* optional */
	ValidateCopyOptionsFn validate_fn;	/* optional */
} CopyCustomFormatEntry;

extern void RegisterCopyCustomFormat(const CopyCustomFormatEntry *entry);

extern const CopyCustomFormatEntry *GetCopyCustomFormatEntry(const char *name);

/*
 * Functions for a format to read and write the data of COPY.
 *
 * CopyToSendData() appends data to the output buffer.  Core sends the buffer
 * after each of the CopyToStart, CopyToOneRow and CopyToEnd callbacks, so that
 * each row of a textual format goes in a CopyData message of its own, as the
 * protocol documents.  A format needs to call CopyToFlushData() only if it
 * writes much data in one callback, since the buffer can't grow beyond 1GB.
 * Neither function adds a line terminator.
 *
 * CopyFromGetData() reads at least 'minread' and at most 'maxread' bytes into
 * 'databuf', where 0 < 'minread' <= 'maxread', and returns the number of
 * bytes read; if this is less than 'minread', EOF was detected.
 *
 * The data is in the file encoding, which is opts.file_encoding, or the
 * client encoding if that is -1.  CopyToConvertFromServer() and
 * CopyFromConvertToServer() convert between it and the server encoding.  Both
 * return 'str' itself if no conversion is needed, and a palloc'd
 * null-terminated string otherwise.  CopyFromConvertToServer() also verifies
 * the data, and accepts only whole characters.
 *
 * In a client-only encoding such as SJIS, a byte after the first byte of a
 * multibyte character can look like an ASCII character, such as a backslash.
 * A format that looks for an ASCII byte before converting the data has to
 * skip over multibyte characters with pg_encoding_mblen(), as the built-in
 * formats do in COPY TO.
 */
extern void CopyToSendData(CopyToState cstate, const void *databuf,
						   int datasize);
extern void CopyToFlushData(CopyToState cstate);
extern char *CopyToConvertFromServer(CopyToState cstate, const char *str,
									 int len);
extern int	CopyFromGetData(CopyFromState cstate, void *databuf, int minread,
							int maxread);
extern char *CopyFromConvertToServer(CopyFromState cstate, const char *str,
									 int len);

/*
 * Convert a field in the CopyFromOneRow callback of a custom format.  'str'
 * is a null-terminated string in the server encoding, or NULL for a null
 * value.  It is converted with the input function of attribute 'attnum',
 * which must be in cstate->attnumlist, and the result is stored in
 * values[attnum - 1] and nulls[attnum - 1].  The input function applies the
 * typmod and the domain constraints, and an invalid value is reported as an
 * error, with the attribute and the value in the error context.
 *
 * Core looks up the input function the first time it converts a field of the
 * attribute.  It doesn't use the functions that CopyFromInFunc looked up,
 * which can be receive functions.
 */
extern void CopyFromConvertField(CopyFromState cstate, AttrNumber attnum,
								 char *str, Datum *values, bool *nulls);

#endif							/* COPYAPI_H */
