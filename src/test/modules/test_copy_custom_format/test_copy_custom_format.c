/*--------------------------------------------------------------------------
 *
 * test_copy_custom_format.c
 *		Code for testing custom COPY format.
 *
 * Portions Copyright (c) 2026, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *		src/test/modules/test_copy_custom_format/test_copy_custom_format.c
 *
 * -------------------------------------------------------------------------
 */

#include "postgres.h"

#include "catalog/pg_type.h"
#include "commands/copyapi.h"
#include "commands/defrem.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"

PG_MODULE_MAGIC;

/*
 * test_format writes each row as a line of comma-separated values, with
 * "null" for a null value, followed by a line "END", and reads the same.  In
 * COPY FROM, the line "END" is optional.  It has core look up its I/O
 * functions.  It takes the NULL option for its NULL marker, and an option of
 * its own, max_attributes, which limits the number of columns copied.
 *
 * test_helper_format is the same as test_format, except that in COPY FROM it
 * has core convert the fields.  Its CopyFromInFunc looks up the receive
 * functions, which core must not use for that.  It takes no options.
 *
 * test_binary_format supports only COPY FROM.  It reads all the input as
 * binary data, and reports how many bytes it got without returning any row.
 *
 * test_unlisted_format supports only COPY FROM.  It reads no data, and returns
 * one row in which it sets every int4 attribute, even one that isn't in the
 * column list, as a format that maps its fields by name might.  Core must
 * reset the attributes that aren't in the list.
 */

/* test_format's own options */
typedef struct TestCopyOptions
{
	int			max_attributes; /* 0 means no limit */
} TestCopyOptions;

/* test_format's and test_helper_format's state in COPY FROM */
typedef struct TestCopyFromState
{
	bool		use_helper;		/* have core convert the fields? */
	StringInfoData line;		/* the current line */
} TestCopyFromState;

static bool
TestCopyProcessOneOption(ParseState *pstate, CopyFormatOptions *opts,
						 bool is_from, DefElem *option)
{
	TestCopyOptions *topts;

	if (strcmp(option->defname, "max_attributes") != 0)
		return false;

	if (opts->format_private_opts == NULL)
		opts->format_private_opts = palloc0_object(TestCopyOptions);
	topts = opts->format_private_opts;

	if (topts->max_attributes != 0)
		errorConflictingDefElem(option, pstate);
	topts->max_attributes = defGetInt32(option);
	if (topts->max_attributes <= 0)
		ereport(ERROR,
				errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				errmsg("\"%s\" must be positive", "max_attributes"));

	return true;
}

/*
 * Check the NULL option, the only option of the built-in formats that
 * test_format accepts.
 */
static void
TestCopyValidateOptions(CopyFormatOptions *opts, bool is_from)
{
	/* A NULL marker containing a comma or a newline would break a record */
	if (opts->null_print &&
		(strchr(opts->null_print, ',') || strchr(opts->null_print, '\n')))
		ereport(ERROR,
				errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				errmsg("NULL marker of test_format cannot contain a comma or a newline"));
}

/* Check max_attributes when the COPY starts */
static void
TestCopyCheckMaxAttributes(CopyFormatOptions *opts, List *attnumlist)
{
	TestCopyOptions *topts = opts->format_private_opts;

	if (topts != NULL && topts->max_attributes > 0 &&
		list_length(attnumlist) > topts->max_attributes)
		ereport(ERROR,
				errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				errmsg("too many columns: %d, max_attributes is %d",
					   list_length(attnumlist), topts->max_attributes));
}

/* The NULL marker of test_format */
static inline const char *
TestCopyNullMarker(CopyFormatOptions *opts)
{
	return opts->null_print ? opts->null_print : "null";
}

static void
TestCopyToOutFunc(CopyToState cstate, Oid atttypid, FmgrInfo *finfo)
{
	Oid			func_oid;
	bool		isvarlena;

	getTypeOutputInfo(atttypid, &func_oid, &isvarlena);
	fmgr_info(func_oid, finfo);
}

static void
TestCopyToStart(CopyToState cstate, TupleDesc tupDesc)
{
	TestCopyCheckMaxAttributes(&cstate->opts, cstate->attnumlist);

	ereport(NOTICE,
			errmsg("CopyToStart: the number of attributes of table: %d, the number of attributes to output: %d",
				   tupDesc->natts, list_length(cstate->attnumlist)));
}

static void
TestCopyToOneRow(CopyToState cstate, TupleTableSlot *slot)
{
	bool		need_delim = false;

	ereport(NOTICE, (errmsg("CopyToOneRow: the number of valid values: %u", slot->tts_nvalid)));

	foreach_int(attnum, cstate->attnumlist)
	{
		Datum		value = slot->tts_values[attnum - 1];
		bool		isnull = slot->tts_isnull[attnum - 1];
		char	   *str;

		if (need_delim)
			CopyToSendData(cstate, ",", 1);
		need_delim = true;

		if (isnull)
			str = unconstify(char *, TestCopyNullMarker(&cstate->opts));
		else
			str = OutputFunctionCall(&cstate->out_functions[attnum - 1],
									 value);

		/* The NULL marker is in the server encoding too */
		str = CopyToConvertFromServer(cstate, str, strlen(str));
		CopyToSendData(cstate, str, strlen(str));
	}

	/* Leave the row in the buffer, for core to send */
	CopyToSendData(cstate, "\n", 1);
}

static void
TestCopyToEnd(CopyToState cstate)
{
	ereport(NOTICE, (errmsg("CopyToEnd")));

	/* Leave END in the buffer, for core to send */
	CopyToSendData(cstate, "END\n", 4);
}

static void
TestCopyFromInFunc(CopyFromState cstate, Oid atttypid, FmgrInfo *finfo,
				   Oid *typioparam)
{
	Oid			func_oid;

	getTypeInputInfo(atttypid, &func_oid, typioparam);
	fmgr_info(func_oid, finfo);
}

static void
TestCopyFromStart(CopyFromState cstate, TupleDesc tupDesc)
{
	MemoryContext oldcxt = MemoryContextSwitchTo(cstate->copycontext);
	TestCopyFromState *state = palloc_object(TestCopyFromState);

	TestCopyCheckMaxAttributes(&cstate->opts, cstate->attnumlist);

	state->use_helper = false;
	initStringInfo(&state->line);

	cstate->format_private = state;
	MemoryContextSwitchTo(oldcxt);
}

static void
TestCopyFromHelperInFunc(CopyFromState cstate, Oid atttypid, FmgrInfo *finfo,
						 Oid *typioparam)
{
	Oid			func_oid;

	getTypeBinaryInputInfo(atttypid, &func_oid, typioparam);
	fmgr_info(func_oid, finfo);
}

static void
TestCopyFromHelperStart(CopyFromState cstate, TupleDesc tupDesc)
{
	MemoryContext oldcxt = MemoryContextSwitchTo(cstate->copycontext);
	TestCopyFromState *state = palloc_object(TestCopyFromState);

	state->use_helper = true;
	initStringInfo(&state->line);

	cstate->format_private = state;
	MemoryContextSwitchTo(oldcxt);
}

/*
 * Read a line into 'line', without the newline.  Returns false at the end of
 * the input.
 *
 * We read one byte at a time so that we never read past the "END" line.  A
 * format that reads ahead into a buffer of its own has to check by itself
 * that no data follows the end of its data in that buffer.
 */
static bool
TestCopyFromReadLine(CopyFromState cstate, StringInfo line)
{
	char		c;

	resetStringInfo(line);
	for (;;)
	{
		if (CopyFromGetData(cstate, &c, 1, 1) == 0)
			return line->len > 0;
		if (c == '\n')
			return true;
		appendStringInfoChar(line, c);
	}
}

static bool
TestCopyFromOneRow(CopyFromState cstate, ExprContext *econtext,
				   Datum *values, bool *nulls)
{
	TestCopyFromState *state = cstate->format_private;
	TupleDesc	tupDesc = RelationGetDescr(cstate->rel);
	char	   *next;

	if (!TestCopyFromReadLine(cstate, &state->line))
		return false;

	next = CopyFromConvertToServer(cstate, state->line.data, state->line.len);
	if (strcmp(next, "END") == 0)
		return false;

	foreach_int(attnum, cstate->attnumlist)
	{
		char	   *field = next;
		char	   *comma;

		if (field == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_BAD_COPY_FILE_FORMAT),
					 errmsg("missing data for column \"%s\"",
							NameStr(TupleDescAttr(tupDesc, attnum - 1)->attname))));

		comma = strchr(field, ',');
		if (comma != NULL)
		{
			*comma = '\0';
			next = comma + 1;
		}
		else
			next = NULL;

		if (strcmp(field, TestCopyNullMarker(&cstate->opts)) == 0)
			field = NULL;

		if (state->use_helper)
			CopyFromConvertField(cstate, attnum, field, values, nulls);
		else
		{
			int			m = attnum - 1;
			int32		typmod = TupleDescAttr(tupDesc, m)->atttypmod;

			/*
			 * The input function applies the typmod and the domain
			 * constraints of the attribute, which core doesn't check for us.
			 */
			values[m] = InputFunctionCall(&cstate->in_functions[m], field,
										  cstate->typioparams[m], typmod);
			nulls[m] = (field == NULL);
		}
	}

	if (next != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_BAD_COPY_FILE_FORMAT),
				 errmsg("extra data after last expected column")));

	return true;
}

static void
TestCopyFromEnd(CopyFromState cstate)
{
	/* nothing to do */
}

static void
TestCopyFromBinaryStart(CopyFromState cstate, TupleDesc tupDesc)
{
	/* nothing to do */
}

static bool
TestCopyFromBinaryOneRow(CopyFromState cstate, ExprContext *econtext,
						 Datum *values, bool *nulls)
{
	char		buf[64];
	int			total = 0;
	int			nbytes;

	while ((nbytes = CopyFromGetData(cstate, buf, 1, sizeof(buf))) > 0)
		total += nbytes;

	ereport(NOTICE, (errmsg("CopyFromOneRow: read %d bytes", total)));

	return false;
}

static void
TestCopyFromBinaryEnd(CopyFromState cstate)
{
	/* nothing to do */
}

static void
TestCopyFromUnlistedStart(CopyFromState cstate, TupleDesc tupDesc)
{
	/* whether the row has been returned */
	cstate->format_private = MemoryContextAllocZero(cstate->copycontext,
													sizeof(bool));
}

static bool
TestCopyFromUnlistedOneRow(CopyFromState cstate, ExprContext *econtext,
						   Datum *values, bool *nulls)
{
	bool	   *done = cstate->format_private;
	TupleDesc	tupDesc = RelationGetDescr(cstate->rel);

	if (*done)
		return false;
	*done = true;

	for (int i = 0; i < tupDesc->natts; i++)
	{
		if (TupleDescAttr(tupDesc, i)->atttypid == INT4OID)
		{
			values[i] = Int32GetDatum(i + 1);
			nulls[i] = false;
		}
	}

	return true;
}

static void
TestCopyFromUnlistedEnd(CopyFromState cstate)
{
	/* nothing to do */
}

static const CopyToRoutine TestCopyToRoutine = {
	.CopyToOutFunc = TestCopyToOutFunc,
	.CopyToStart = TestCopyToStart,
	.CopyToOneRow = TestCopyToOneRow,
	.CopyToEnd = TestCopyToEnd,
};

static const CopyFromRoutine TestCopyFromRoutine = {
	.CopyFromInFunc = TestCopyFromInFunc,
	.CopyFromStart = TestCopyFromStart,
	.CopyFromOneRow = TestCopyFromOneRow,
	.CopyFromEnd = TestCopyFromEnd,
};

static const CopyFromRoutine TestCopyFromHelperRoutine = {
	.CopyFromInFunc = TestCopyFromHelperInFunc,
	.CopyFromStart = TestCopyFromHelperStart,
	.CopyFromOneRow = TestCopyFromOneRow,
	.CopyFromEnd = TestCopyFromEnd,
};

static const CopyFromRoutine TestCopyFromBinaryRoutine = {
	.CopyFromStart = TestCopyFromBinaryStart,
	.CopyFromOneRow = TestCopyFromBinaryOneRow,
	.CopyFromEnd = TestCopyFromBinaryEnd,
};

static const CopyFromRoutine TestCopyFromUnlistedRoutine = {
	.CopyFromStart = TestCopyFromUnlistedStart,
	.CopyFromOneRow = TestCopyFromUnlistedOneRow,
	.CopyFromEnd = TestCopyFromUnlistedEnd,
};

static const CopyCustomFormatEntry TestCopyFormat = {
	.name = "test_format",
	.to_routine = &TestCopyToRoutine,
	.from_routine = &TestCopyFromRoutine,
	.accept_options = COPY_OPTION_NULL,
	.option_fn = TestCopyProcessOneOption,
	.validate_fn = TestCopyValidateOptions,
};

static const CopyCustomFormatEntry TestCopyHelperFormat = {
	.name = "test_helper_format",
	.to_routine = &TestCopyToRoutine,
	.from_routine = &TestCopyFromHelperRoutine,
};

static const CopyCustomFormatEntry TestCopyBinaryFormat = {
	.name = "test_binary_format",
	.binary = true,
	.from_routine = &TestCopyFromBinaryRoutine,
};

static const CopyCustomFormatEntry TestCopyUnlistedFormat = {
	.name = "test_unlisted_format",
	.from_routine = &TestCopyFromUnlistedRoutine,
};

void
_PG_init(void)
{
	RegisterCopyCustomFormat(&TestCopyFormat);
	RegisterCopyCustomFormat(&TestCopyHelperFormat);
	RegisterCopyCustomFormat(&TestCopyBinaryFormat);
	RegisterCopyCustomFormat(&TestCopyUnlistedFormat);
}
