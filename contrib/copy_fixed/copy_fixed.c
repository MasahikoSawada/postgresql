/*-------------------------------------------------------------------------
 *
 * copy_fixed.c
 *		A fixed-width COPY TO/FROM format.
 *
 * Each column occupies a fixed number of bytes in the file encoding, padded
 * with a fill character, with no delimiter between columns.  So COPY FROM
 * reads the raw data and converts each field on its own.  The layout is given
 * by the options widths, pad, align and record_delimiter, and the NULL marker
 * by the NULL option.
 *
 * Portions Copyright (c) 2026, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *		contrib/copy_fixed/copy_fixed.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "commands/copyapi.h"
#include "commands/defrem.h"
#include "common/int.h"
#include "fmgr.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"

PG_MODULE_MAGIC_EXT(
					.name = "copy_fixed",
					.version = PG_VERSION
);

typedef enum FixedAlign
{
	FIXED_ALIGN_LEFT,
	FIXED_ALIGN_RIGHT,
} FixedAlign;

typedef enum FixedRecordDelim
{
	FIXED_DELIM_LF,
	FIXED_DELIM_CRLF,
	FIXED_DELIM_NONE,
} FixedRecordDelim;

/*
 * Format-specific options, kept in CopyFormatOptions.format_private_opts.
 * The *_specified flags detect an option given twice, since the defaults of
 * pad, align and record_delimiter can't be told from an unset value.
 */
typedef struct FixedFormatOptions
{
	int		   *widths;			/* NULL until "widths" has been seen */
	int			nwidths;
	char		pad;
	bool		pad_specified;
	FixedAlign	align;
	bool		align_specified;
	FixedRecordDelim record_delim;
	bool		record_delim_specified;
} FixedFormatOptions;

/*
 * Per-COPY working state, hung off Copy{To,From}StateData.format_private and
 * allocated in cstate->copycontext.
 */
typedef struct FixedCopyState
{
	int		   *widths;			/* one per entry of cstate->attnumlist */
	int			nwidths;
	char		pad;
	FixedAlign	align;
	FixedRecordDelim record_delim;
	int			total_width;	/* sum of widths; excludes the delimiter */
	/* COPY TO only */
	StringInfoData fieldbuf;	/* scratch space for one field */
	const char *null_print_file;	/* NULL marker in the file encoding */
	int			null_print_file_len;

	/*
	 * COPY FROM only.  recbuf holds one record as it is in the file, and
	 * recordbuf holds its fields converted to the server encoding, without
	 * the padding.  field_off has offsets rather than pointers, since
	 * appending to recordbuf can move it.
	 */
	char	   *recbuf;			/* total_width + 1 bytes */
	StringInfoData recordbuf;	/* one record's fields, NUL-terminated */
	int		   *field_off;		/* one entry per field; -1 means NULL */
} FixedCopyState;

/* Number of bytes the record delimiter occupies */
static inline int
fixed_delim_len(FixedRecordDelim d)
{
	switch (d)
	{
		case FIXED_DELIM_LF:
			return 1;
		case FIXED_DELIM_CRLF:
			return 2;
		case FIXED_DELIM_NONE:
			return 0;
	}
	return 0;					/* keep compiler quiet */
}

/*
 * Fetch our options, creating them with the defaults on first use.  That can
 * be in the validation callback, if no option of the format is given.
 */
static FixedFormatOptions *
fixed_get_opts(CopyFormatOptions *opts)
{
	FixedFormatOptions *fopts = (FixedFormatOptions *) opts->format_private_opts;

	if (fopts == NULL)
	{
		fopts = palloc0_object(FixedFormatOptions);
		fopts->pad = ' ';
		fopts->align = FIXED_ALIGN_LEFT;
		fopts->record_delim = FIXED_DELIM_LF;
		opts->format_private_opts = fopts;
	}

	return fopts;
}

/*
 * Parse the "widths" option: a comma-separated list of positive integers,
 * such as '10,5,20'.
 */
static void
fixed_parse_widths(FixedFormatOptions *fopts, const char *str)
{
	List	   *elems = NIL;
	const char *p = str;
	int			i;

	for (;;)
	{
		char	   *end;
		long		val;

		while (*p == ' ')
			p++;

		errno = 0;
		val = strtol(p, &end, 10);
		if (end == p || errno != 0 || val <= 0 || val > PG_INT32_MAX)
			goto invalid;

		elems = lappend_int(elems, (int) val);

		p = end;
		while (*p == ' ')
			p++;
		if (*p == '\0')
			break;
		if (*p != ',')
			goto invalid;
		p++;
	}

	fopts->nwidths = list_length(elems);
	fopts->widths = palloc_array(int, fopts->nwidths);
	i = 0;
	foreach_int(w, elems)
		fopts->widths[i++] = w;
	list_free(elems);
	return;

invalid:
	ereport(ERROR,
			errcode(ERRCODE_INVALID_PARAMETER_VALUE),
			errmsg("invalid value for COPY option \"%s\": \"%s\"",
				   "widths", str),
			errdetail("Widths must be a comma-separated list of positive integers."));
}

/* Process one option that core did not recognize */
static bool
fixed_process_one_option(ParseState *pstate, CopyFormatOptions *opts,
						 bool is_from, DefElem *option)
{
	FixedFormatOptions *fopts = fixed_get_opts(opts);
	char	   *val;

	if (strcmp(option->defname, "widths") == 0)
	{
		if (fopts->widths != NULL)
			errorConflictingDefElem(option, pstate);
		fixed_parse_widths(fopts, defGetString(option));
		return true;
	}
	else if (strcmp(option->defname, "pad") == 0)
	{
		if (fopts->pad_specified)
			errorConflictingDefElem(option, pstate);

		val = defGetString(option);
		if (strlen(val) != 1 || IS_HIGHBIT_SET(val[0]))
			ereport(ERROR,
					errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					errmsg("COPY option \"%s\" must be a single one-byte ASCII character",
						   "pad"));
		if (val[0] == '\n' || val[0] == '\r')
			ereport(ERROR,
					errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					errmsg("COPY option \"%s\" must be a single one-byte ASCII character",
						   "pad"),
					errdetail("Newline and carriage return are not accepted."));
		fopts->pad = val[0];
		fopts->pad_specified = true;
		return true;
	}
	else if (strcmp(option->defname, "align") == 0)
	{
		if (fopts->align_specified)
			errorConflictingDefElem(option, pstate);

		val = defGetString(option);
		if (strcmp(val, "left") == 0)
			fopts->align = FIXED_ALIGN_LEFT;
		else if (strcmp(val, "right") == 0)
			fopts->align = FIXED_ALIGN_RIGHT;
		else
			ereport(ERROR,
					errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					errmsg("COPY option \"%s\" must be \"left\" or \"right\"",
						   "align"));
		fopts->align_specified = true;
		return true;
	}
	else if (strcmp(option->defname, "record_delimiter") == 0)
	{
		if (fopts->record_delim_specified)
			errorConflictingDefElem(option, pstate);

		val = defGetString(option);
		if (strcmp(val, "lf") == 0)
			fopts->record_delim = FIXED_DELIM_LF;
		else if (strcmp(val, "crlf") == 0)
			fopts->record_delim = FIXED_DELIM_CRLF;
		else if (strcmp(val, "none") == 0)
			fopts->record_delim = FIXED_DELIM_NONE;
		else
			ereport(ERROR,
					errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					errmsg("COPY option \"%s\" must be \"lf\", \"crlf\" or \"none\"",
						   "record_delimiter"));
		fopts->record_delim_specified = true;
		return true;
	}

	return false;
}

/*
 * Validate the options as a whole.
 *
 * Core leaves the NULL option unset unless it is given, so we can pick our
 * own NULL marker.  Core rejects the other options of the built-in formats,
 * since we don't accept them.
 */
static void
fixed_validate_options(CopyFormatOptions *opts, bool is_from)
{
	FixedFormatOptions *fopts = fixed_get_opts(opts);

	if (fopts->widths == NULL)
		ereport(ERROR,
				errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				errmsg("COPY format \"fixed\" requires the \"widths\" option"));

	/*
	 * COPY FROM strips the padding, and nothing in the file tells where a
	 * value ends and its padding begins.  That is usually harmless with a
	 * space, but with pad '0', the value 100 in a width of five is written as
	 * 10000 and read back as 1.  So COPY FROM accepts only a space, while
	 * COPY TO accepts any pad character, for a file that another system
	 * reads.
	 */
	if (is_from && fopts->pad != ' ')
		ereport(ERROR,
				errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				errmsg("COPY option \"%s\" must be a space in COPY FROM",
					   "pad"),
				errdetail("Padding cannot be stripped unambiguously, because the padding character can also occur in the data."),
				errhint("Use a space, the default, for a file that has to be read back."));

	/*
	 * An unpadded field is the natural spelling of NULL in a fixed-width
	 * file, so that is our default.
	 */
	if (opts->null_print == NULL)
		opts->null_print = "";
	opts->null_print_len = strlen(opts->null_print);

	/* A marker containing a newline would break record framing */
	if (strchr(opts->null_print, '\r') != NULL ||
		strchr(opts->null_print, '\n') != NULL)
		ereport(ERROR,
				errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				errmsg("COPY null representation cannot use newline or carriage return"));
}

/*
 * Build the per-COPY state.  'cxt' must be the COPY's own context.
 */
static FixedCopyState *
fixed_init_state(CopyFormatOptions *opts, List *attnumlist, MemoryContext cxt)
{
	FixedFormatOptions *fopts = (FixedFormatOptions *) opts->format_private_opts;
	MemoryContext oldcxt;
	FixedCopyState *fstate;
	int			natts = list_length(attnumlist);
	int			total = 0;

	Assert(fopts != NULL && fopts->widths != NULL);

	if (fopts->nwidths != natts)
		ereport(ERROR,
				errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				errmsg("COPY format \"fixed\" requires one width per copied column"),
				errdetail("Widths given: %d; columns being copied: %d.",
						  fopts->nwidths, natts));

	for (int i = 0; i < fopts->nwidths; i++)
	{
		if (pg_add_s32_overflow(total, fopts->widths[i], &total))
			ereport(ERROR,
					errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					errmsg("total width of a \"fixed\" format record is too large"));
	}

	oldcxt = MemoryContextSwitchTo(cxt);

	fstate = palloc0_object(FixedCopyState);
	fstate->nwidths = fopts->nwidths;
	fstate->widths = palloc_array(int, fopts->nwidths);
	memcpy(fstate->widths, fopts->widths, fopts->nwidths * sizeof(int));
	fstate->pad = fopts->pad;
	fstate->align = fopts->align;
	fstate->record_delim = fopts->record_delim;
	fstate->total_width = total;

	MemoryContextSwitchTo(oldcxt);

	return fstate;
}

/* Append 'n' copies of the pad character to 'buf' */
static void
fixed_append_pad(StringInfo buf, char pad, int n)
{
	Assert(n >= 0);

	enlargeStringInfo(buf, n);
	memset(buf->data + buf->len, pad, n);
	buf->len += n;
	buf->data[buf->len] = '\0';
}

/*
 * COPY TO callbacks
 */

static void
fixed_CopyToOutFunc(CopyToState cstate, Oid atttypid, FmgrInfo *finfo)
{
	Oid			func_oid;
	bool		isvarlena;

	getTypeOutputInfo(atttypid, &func_oid, &isvarlena);
	fmgr_info(func_oid, finfo);
}

static void
fixed_CopyToStart(CopyToState cstate, TupleDesc tupDesc)
{
	FixedCopyState *fstate;
	MemoryContext oldcxt;

	fstate = fixed_init_state(&cstate->opts, cstate->attnumlist,
							  cstate->copycontext);

	oldcxt = MemoryContextSwitchTo(cstate->copycontext);

	initStringInfo(&fstate->fieldbuf);

	/*
	 * The NULL marker goes to the file verbatim, so convert it once here
	 * instead of for every row.  CopyToSendData() applies no conversion.
	 */
	fstate->null_print_file = CopyToConvertFromServer(cstate,
													  cstate->opts.null_print,
													  cstate->opts.null_print_len);
	fstate->null_print_file_len = strlen(fstate->null_print_file);

	MemoryContextSwitchTo(oldcxt);

	cstate->format_private = fstate;
}

static void
fixed_CopyToOneRow(CopyToState cstate, TupleTableSlot *slot)
{
	FixedCopyState *fstate = (FixedCopyState *) cstate->format_private;
	TupleDesc	tupDesc = slot->tts_tupleDescriptor;
	int			i = 0;

	foreach_int(attnum, cstate->attnumlist)
	{
		int			width = fstate->widths[i++];
		const char *value;
		int			len;
		bool		isnull = slot->tts_isnull[attnum - 1];

		if (isnull)
		{
			value = fstate->null_print_file;
			len = fstate->null_print_file_len;
		}
		else
		{
			char	   *string;

			string = OutputFunctionCall(&cstate->out_functions[attnum - 1],
										slot->tts_values[attnum - 1]);

			/*
			 * Widths are counted in bytes of the file encoding, so convert
			 * before measuring the length, not after.
			 */
			string = CopyToConvertFromServer(cstate, string, strlen(string));
			value = string;
			len = strlen(string);

			/*
			 * A newline or carriage return in a value would split the record,
			 * since the format has no escaping.  Without a record delimiter,
			 * there is nothing to split.
			 */
			if (fstate->record_delim != FIXED_DELIM_NONE &&
				(memchr(value, '\n', len) != NULL ||
				 memchr(value, '\r', len) != NULL))
				ereport(ERROR,
						errcode(ERRCODE_INVALID_TEXT_REPRESENTATION),
						errmsg("value contains a record delimiter character"),
						errdetail("Column \"%s\" contains a newline or carriage return.",
								  NameStr(TupleDescAttr(tupDesc, attnum - 1)->attname)));
		}

		if (len > width)
		{
			if (isnull)
				ereport(ERROR,
						errcode(ERRCODE_STRING_DATA_RIGHT_TRUNCATION),
						errmsg("NULL marker too long for fixed-width field"),
						errdetail("Column \"%s\" has a NULL marker that needs %d bytes, but its field width is %d.",
								  NameStr(TupleDescAttr(tupDesc, attnum - 1)->attname),
								  len, width));
			else
				ereport(ERROR,
						errcode(ERRCODE_STRING_DATA_RIGHT_TRUNCATION),
						errmsg("value too long for fixed-width field"),
						errdetail("Column \"%s\" needs %d bytes, but its field width is %d.",
								  NameStr(TupleDescAttr(tupDesc, attnum - 1)->attname),
								  len, width));
		}

		resetStringInfo(&fstate->fieldbuf);
		if (fstate->align == FIXED_ALIGN_RIGHT)
			fixed_append_pad(&fstate->fieldbuf, fstate->pad, width - len);
		appendBinaryStringInfo(&fstate->fieldbuf, value, len);
		if (fstate->align == FIXED_ALIGN_LEFT)
			fixed_append_pad(&fstate->fieldbuf, fstate->pad, width - len);

		Assert(fstate->fieldbuf.len == width);
		CopyToSendData(cstate, fstate->fieldbuf.data, width);
	}

	switch (fstate->record_delim)
	{
		case FIXED_DELIM_LF:
			CopyToSendData(cstate, "\n", 1);
			break;
		case FIXED_DELIM_CRLF:
			CopyToSendData(cstate, "\r\n", 2);
			break;
		case FIXED_DELIM_NONE:
			break;
	}
}

static void
fixed_CopyToEnd(CopyToState cstate)
{
	/* Nothing to do here */
}

static const CopyToRoutine FixedCopyToRoutine = {
	.CopyToOutFunc = fixed_CopyToOutFunc,
	.CopyToStart = fixed_CopyToStart,
	.CopyToOneRow = fixed_CopyToOneRow,
	.CopyToEnd = fixed_CopyToEnd,
};

/*
 * COPY FROM callbacks
 */

static void
fixed_CopyFromStart(CopyFromState cstate, TupleDesc tupDesc)
{
	FixedCopyState *fstate;
	MemoryContext oldcxt;

	fstate = fixed_init_state(&cstate->opts, cstate->attnumlist,
							  cstate->copycontext);

	oldcxt = MemoryContextSwitchTo(cstate->copycontext);

	fstate->recbuf = palloc((Size) fstate->total_width + 1);
	fstate->field_off = palloc_array(int, fstate->nwidths);
	initStringInfo(&fstate->recordbuf);

	MemoryContextSwitchTo(oldcxt);

	cstate->format_private = fstate;
}

/*
 * Consume the record delimiter, if the layout has one.
 *
 * Returns normally at end of input, so that a final record without a
 * trailing delimiter is accepted, as it is for the text format.
 */
static void
fixed_read_record_delimiter(CopyFromState cstate, FixedCopyState *fstate)
{
	char		buf[2];
	int			len = fixed_delim_len(fstate->record_delim);
	int			nread;

	if (len == 0)
		return;

	nread = CopyFromGetData(cstate, buf, len, len);
	if (nread == 0)
		return;					/* no delimiter after the last record */

	if (nread != len ||
		(fstate->record_delim == FIXED_DELIM_LF && buf[0] != '\n') ||
		(fstate->record_delim == FIXED_DELIM_CRLF &&
		 (buf[0] != '\r' || buf[1] != '\n')))
		ereport(ERROR,
				errcode(ERRCODE_BAD_COPY_FILE_FORMAT),
				errmsg("expected record delimiter not found"),
				errdetail("The \"record_delimiter\" option is \"%s\".",
						  fstate->record_delim == FIXED_DELIM_LF ? "lf" : "crlf"));
}

static bool
fixed_CopyFromOneRow(CopyFromState cstate, ExprContext *econtext,
					 Datum *values, bool *nulls)
{
	FixedCopyState *fstate = (FixedCopyState *) cstate->format_private;
	TupleDesc	tupDesc = RelationGetDescr(cstate->rel);
	int			nread;
	int			off = 0;
	int			i;

	nread = CopyFromGetData(cstate, fstate->recbuf, fstate->total_width,
							fstate->total_width);
	if (nread == 0)
		return false;			/* clean EOF at a record boundary */

	fstate->recbuf[nread] = '\0';

	if (nread < fstate->total_width)
		ereport(ERROR,
				errcode(ERRCODE_BAD_COPY_FILE_FORMAT),
				errmsg("incomplete record at end of COPY data"),
				errdetail("Read %d bytes, but the record width is %d.",
						  nread, fstate->total_width));

	/*
	 * A record delimiter among the record's own bytes means that the record
	 * is shorter than the layout says.  Report that, rather than reading the
	 * delimiter as data.
	 */
	if (fstate->record_delim != FIXED_DELIM_NONE &&
		memchr(fstate->recbuf, '\n', nread) != NULL)
		ereport(ERROR,
				errcode(ERRCODE_BAD_COPY_FILE_FORMAT),
				errmsg("record is shorter than the expected width of %d bytes",
					   fstate->total_width));

	fixed_read_record_delimiter(cstate, fstate);

	/*
	 * First pass: convert every field of the record, strip its padding, and
	 * stash the result in recordbuf, remembering where each one landed.
	 */
	resetStringInfo(&fstate->recordbuf);
	i = 0;
	foreach_int(attnum, cstate->attnumlist)
	{
		int			width = fstate->widths[i];
		char	   *field;
		int			flen;

		/*
		 * A null byte cannot be part of a value, since the field reaches the
		 * input function as a C string.  CopyFromConvertToServer() would
		 * reject it below in any case, but this error names the column.
		 */
		if (memchr(fstate->recbuf + off, '\0', width) != NULL)
			ereport(ERROR,
					errcode(ERRCODE_BAD_COPY_FILE_FORMAT),
					errmsg("null byte in fixed-width field"),
					errdetail("Column \"%s\" contains a null byte.",
							  NameStr(TupleDescAttr(tupDesc, attnum - 1)->attname)));

		/*
		 * Slice the record on file-encoding byte boundaries, then convert the
		 * field on its own.  CopyFromConvertToServer() also validates the
		 * encoding.
		 */
		field = CopyFromConvertToServer(cstate, fstate->recbuf + off, width);
		flen = (field == fstate->recbuf + off) ? width : strlen(field);
		off += width;

		/*
		 * Only now is it safe to strip the padding.  In the server encoding
		 * no continuation byte can look like an ASCII pad character, which is
		 * not true of every encoding a file may be in.
		 */
		if (fstate->align == FIXED_ALIGN_RIGHT)
		{
			while (flen > 0 && *field == fstate->pad)
			{
				field++;
				flen--;
			}
		}
		else
		{
			while (flen > 0 && field[flen - 1] == fstate->pad)
				flen--;
		}

		if (flen == cstate->opts.null_print_len &&
			strncmp(field, cstate->opts.null_print, flen) == 0)
		{
			fstate->field_off[i++] = -1;
			continue;
		}

		fstate->field_off[i++] = fstate->recordbuf.len;
		appendBinaryStringInfo(&fstate->recordbuf, field, flen);
		appendStringInfoChar(&fstate->recordbuf, '\0');
	}

	/* Now that recordbuf has stopped growing, have core convert the fields */
	i = 0;
	foreach_int(attnum, cstate->attnumlist)
	{
		int			field_off = fstate->field_off[i++];

		CopyFromConvertField(cstate, attnum,
							 field_off < 0 ? NULL :
							 fstate->recordbuf.data + field_off,
							 values, nulls);
	}

	return true;
}

static void
fixed_CopyFromEnd(CopyFromState cstate)
{
	/* Nothing to do here */
}

static const CopyFromRoutine FixedCopyFromRoutine = {
	.CopyFromStart = fixed_CopyFromStart,
	.CopyFromOneRow = fixed_CopyFromOneRow,
	.CopyFromEnd = fixed_CopyFromEnd,
};

static const CopyCustomFormatEntry FixedCopyFormat = {
	.name = "fixed",
	.binary = false,
	.to_routine = &FixedCopyToRoutine,
	.from_routine = &FixedCopyFromRoutine,
	.accept_options = COPY_OPTION_NULL,
	.option_fn = fixed_process_one_option,
	.validate_fn = fixed_validate_options,
};

void
_PG_init(void)
{
	RegisterCopyCustomFormat(&FixedCopyFormat);
}
