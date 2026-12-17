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
#include "utils/rel.h"

PG_MODULE_MAGIC;

/*
 * test_format reports the callbacks that core calls, without writing or
 * reading any data.  It takes the NULL option, and checks it as a format
 * that writes comma-separated values would.
 *
 * test_binary_format supports only COPY FROM, and uses the binary format in
 * the COPY protocol.
 *
 * test_unlisted_format supports only COPY FROM.  It reads no data, and returns
 * one row in which it sets every int4 attribute, even one that isn't in the
 * column list, as a format that maps its fields by name might.  Core must
 * reset the attributes that aren't in the list.
 */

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

static void
TestCopyToStart(CopyToState cstate, TupleDesc tupDesc)
{
	ereport(NOTICE,
			errmsg("CopyToStart: the number of attributes of table: %d, the number of attributes to output: %d",
				   tupDesc->natts, list_length(cstate->attnumlist)));
}

static void
TestCopyToOneRow(CopyToState cstate, TupleTableSlot *slot)
{
	ereport(NOTICE, (errmsg("CopyToOneRow: the number of valid values: %u", slot->tts_nvalid)));
}

static void
TestCopyToEnd(CopyToState cstate)
{
	ereport(NOTICE, (errmsg("CopyToEnd")));
}

static void
TestCopyFromStart(CopyFromState cstate, TupleDesc tupDesc)
{
	ereport(NOTICE,
			errmsg("CopyFromStart: the number of attributes of table: %d, the number of attributes to input: %d",
				   tupDesc->natts, list_length(cstate->attnumlist)));
}

static bool
TestCopyFromOneRow(CopyFromState cstate, ExprContext *econtext,
				   Datum *values, bool *nulls)
{
	ereport(NOTICE, (errmsg("CopyFromOneRow")));

	/* There is no data */
	return false;
}

static void
TestCopyFromEnd(CopyFromState cstate)
{
	ereport(NOTICE, (errmsg("CopyFromEnd")));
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
	.CopyToStart = TestCopyToStart,
	.CopyToOneRow = TestCopyToOneRow,
	.CopyToEnd = TestCopyToEnd,
};

static const CopyFromRoutine TestCopyFromRoutine = {
	.CopyFromStart = TestCopyFromStart,
	.CopyFromOneRow = TestCopyFromOneRow,
	.CopyFromEnd = TestCopyFromEnd,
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
	.validate_fn = TestCopyValidateOptions,
};

static const CopyCustomFormatEntry TestCopyBinaryFormat = {
	.name = "test_binary_format",
	.binary = true,
	.from_routine = &TestCopyFromRoutine,
};

static const CopyCustomFormatEntry TestCopyUnlistedFormat = {
	.name = "test_unlisted_format",
	.from_routine = &TestCopyFromUnlistedRoutine,
};

void
_PG_init(void)
{
	RegisterCopyCustomFormat(&TestCopyFormat);
	RegisterCopyCustomFormat(&TestCopyBinaryFormat);
	RegisterCopyCustomFormat(&TestCopyUnlistedFormat);
}
