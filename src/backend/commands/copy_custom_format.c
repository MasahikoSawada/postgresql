/*-------------------------------------------------------------------------
 *
 * copy_custom_format.c
 *	  Registry of custom COPY formats.
 *
 * Extensions register their formats from _PG_init(), and ProcessCopyOptions()
 * looks up a FORMAT name that isn't a built-in format here.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *	  src/backend/commands/copy_custom_format.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "commands/copyapi.h"
#include "utils/memutils.h"

static const CopyCustomFormatEntry **CopyCustomFormatArray = NULL;
static int	CopyCustomFormatsAssigned = 0;
static int	CopyCustomFormatsAllocated = 0;

/*
 * Register a custom COPY format.  Intended to be called from an extension's
 * _PG_init().  Core keeps a pointer to 'entry'; see CopyCustomFormatEntry.
 */
void
RegisterCopyCustomFormat(const CopyCustomFormatEntry *entry)
{
	const char *name = entry->name;
	const CopyToRoutine *to = entry->to_routine;
	const CopyFromRoutine *from = entry->from_routine;
	CopyFormat	builtin;

	Assert(name != NULL);

	/*
	 * Check the entry in any build, since a broken one would crash COPY
	 * later.  A flag in accept_options that a format sets by mistake would
	 * take effect if a later release let formats accept the option.
	 */
	if (to == NULL && from == NULL)
		elog(ERROR, "COPY format \"%s\" supports neither COPY TO nor COPY FROM",
			 name);
	if (to != NULL &&
		(to->CopyToStart == NULL || to->CopyToOneRow == NULL ||
		 to->CopyToEnd == NULL))
		elog(ERROR, "COPY format \"%s\" has invalid COPY TO callbacks", name);
	if (from != NULL &&
		(from->CopyFromStart == NULL || from->CopyFromOneRow == NULL ||
		 from->CopyFromEnd == NULL))
		elog(ERROR, "COPY format \"%s\" has invalid COPY FROM callbacks", name);
	if ((entry->accept_options & ~COPY_CUSTOM_FORMAT_OPTIONS) != 0)
		elog(ERROR, "COPY format \"%s\" accepts invalid options 0x%x",
			 name, entry->accept_options & ~COPY_CUSTOM_FORMAT_OPTIONS);

	/*
	 * Allow only the names that replication slots allow.  The parser folds an
	 * unquoted FORMAT name to lower case and truncates it to NAMEDATALEN - 1
	 * bytes, so other names could be chosen only by quoting them.
	 */
	if (name[0] == '\0')
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_NAME),
				 errmsg("COPY format name \"%s\" is too short", name)));
	if (strlen(name) >= NAMEDATALEN)
		ereport(ERROR,
				(errcode(ERRCODE_NAME_TOO_LONG),
				 errmsg("COPY format name \"%s\" is too long", name)));
	for (const char *p = name; *p != '\0'; p++)
	{
		if (!((*p >= 'a' && *p <= 'z') || (*p >= '0' && *p <= '9') ||
			  *p == '_'))
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_NAME),
					 errmsg("COPY format name \"%s\" contains invalid character",
							name),
					 errhint("COPY format names may only contain lower case letters, numbers, and the underscore character.")));
	}

	/* Reject a name that is already used */
	if (GetBuiltinCopyFormat(name, &builtin))
		ereport(ERROR,
				(errcode(ERRCODE_RESERVED_NAME),
				 errmsg("COPY format name \"%s\" is reserved", name),
				 errdetail("A built-in format has the same name.")));

	for (int i = 0; i < CopyCustomFormatsAssigned; i++)
	{
		if (strcmp(CopyCustomFormatArray[i]->name, name) == 0)
			ereport(ERROR,
					(errcode(ERRCODE_DUPLICATE_OBJECT),
					 errmsg("COPY format \"%s\" is already registered",
							CopyCustomFormatArray[i]->name)));
	}

	/* Create the array on first use; it must outlive the current context. */
	if (CopyCustomFormatArray == NULL)
	{
		CopyCustomFormatsAllocated = 16;
		CopyCustomFormatArray = (const CopyCustomFormatEntry **)
			MemoryContextAlloc(TopMemoryContext,
							   CopyCustomFormatsAllocated * sizeof(CopyCustomFormatEntry *));
	}

	/* Expand if full. */
	if (CopyCustomFormatsAssigned >= CopyCustomFormatsAllocated)
	{
		CopyCustomFormatsAllocated *= 2;
		CopyCustomFormatArray =
			repalloc_array(CopyCustomFormatArray, const CopyCustomFormatEntry *,
						   CopyCustomFormatsAllocated);
	}

	CopyCustomFormatArray[CopyCustomFormatsAssigned++] = entry;
}

/*
 * Look up a previously registered custom format. Returns NULL if 'name' is
 * not registered.
 */
const CopyCustomFormatEntry *
GetCopyCustomFormatEntry(const char *name)
{
	for (int i = 0; i < CopyCustomFormatsAssigned; i++)
	{
		if (strcmp(CopyCustomFormatArray[i]->name, name) == 0)
			return CopyCustomFormatArray[i];
	}

	return NULL;
}
