LOAD 'test_copy_custom_format';

CREATE TABLE copy_data (a smallint, b integer, c bigint);
INSERT INTO copy_data VALUES (1,2,3),(12,34,56),(123,456,789),(NULL,NULL,NULL);
CREATE TABLE copy_data_in (a smallint, b integer, c bigint DEFAULT 42);

COPY copy_data TO stdout WITH (format 'test_format');          -- Start, OneRow x4, End
COPY copy_data (a, b) TO stdout WITH (format 'test_format');   -- Start: natts 2
COPY (SELECT a FROM copy_data) TO stdout WITH (format 'test_format'); -- Start: natts 1

COPY copy_data_in FROM stdin WITH (format 'test_format');
1,2,3
null,5,null
\.
-- Core sets the columns not in the column list
COPY copy_data_in (b, a) FROM stdin WITH (format 'test_format');
8,7
\.
SELECT * FROM copy_data_in;

-- Write to and read from a file.
\getenv abs_builddir PG_ABS_BUILDDIR
\set filename :abs_builddir '/results/test_copy_custom_format.data'
COPY copy_data TO :'filename' WITH (format 'test_format');
TRUNCATE copy_data_in;
COPY copy_data_in FROM :'filename' WITH (format 'test_format');
SELECT * FROM copy_data_in;

-- file_fdw reads the file with COPY FROM, so it can read a custom format too.
-- Selecting some of the columns has file_fdw pass convert_selectively.
CREATE EXTENSION file_fdw;
CREATE SERVER file_server FOREIGN DATA WRAPPER file_fdw;
CREATE FOREIGN TABLE copy_data_fdw (a smallint, b integer, c bigint)
  SERVER file_server OPTIONS (filename :'filename', format 'test_format');
SELECT * FROM copy_data_fdw;
SELECT a, c FROM copy_data_fdw WHERE a > 10;
ANALYZE copy_data_fdw;
SELECT reltuples FROM pg_class WHERE relname = 'copy_data_fdw';

-- Core sends what the format writes for each row.  Write rows larger than
-- the initial output buffer, and check that each is written once.
\set large_filename :abs_builddir '/results/test_copy_custom_format_large.data'
COPY (SELECT repeat('x', 50000) FROM generate_series(1, 3)) TO :'large_filename' WITH (format 'test_format');
SELECT pg_read_file(:'large_filename') = repeat(repeat('x', 50000) || E'\n', 3) || E'END\n' AS ok;

-- The format converts the fields with the input functions, which apply the
-- typmod and the domain constraints of the columns.
CREATE DOMAIN short_text AS text CHECK (length(VALUE) < 4);
CREATE TABLE copy_typmod (a varchar(3), b short_text);
COPY copy_typmod FROM stdin WITH (format 'test_format');
abc,abc
\.
COPY copy_typmod FROM stdin WITH (format 'test_format'); -- ERROR: too long
ab,ab
abcd,ab
\.
COPY copy_typmod FROM stdin WITH (format 'test_format'); -- ERROR: domain check
ab,abcd
\.
SELECT * FROM copy_typmod;

-- test_helper_format has core convert the fields.  The error context shows
-- the column and the value.  The table has a dropped column, so that the
-- attribute numbers aren't the positions in the column list.
CREATE TABLE copy_helper (a int, x int, b varchar(3), c short_text);
ALTER TABLE copy_helper DROP COLUMN x;
COPY copy_helper FROM stdin WITH (format 'test_helper_format');
1,abc,ab
null,null,null
\.
COPY copy_helper (c, a) FROM stdin WITH (format 'test_helper_format');
xyz,3
\.
COPY copy_helper FROM stdin WITH (format 'test_helper_format'); -- ERROR: too long
4,abc,ab
5,abcd,ab
\.
COPY copy_helper FROM stdin WITH (format 'test_helper_format'); -- ERROR: domain check
6,ab,abcd
\.
COPY copy_helper FROM stdin WITH (format 'test_helper_format'); -- ERROR: invalid integer
x,ab,ab
\.
SELECT * FROM copy_helper ORDER BY a;

-- Malformed records
COPY copy_data_in FROM stdin WITH (format 'test_format'); -- ERROR: missing data
1,2
\.
COPY copy_data_in FROM stdin WITH (format 'test_format'); -- ERROR: extra data
1,2,3,4
\.

-- The format's data ends at a line "END".  Core reports data that follows.
COPY copy_data_in FROM stdin WITH (format 'test_format');
7,8,9
END
\.
COPY copy_data_in FROM stdin WITH (format 'test_format'); -- ERROR
10,11,12
END
13,14,15
\.
SELECT * FROM copy_data_in WHERE a IN (7, 10, 13);

-- test_unlisted_format sets columns that aren't in the column list.  Core
-- resets them, so that b is null and c gets its default.
CREATE TABLE copy_unlisted (a int, b int, c int DEFAULT 42);
COPY copy_unlisted (a) FROM stdin WITH (format 'test_unlisted_format');
\.
SELECT * FROM copy_unlisted;

COPY copy_data TO stdout WITH (format 'nonexistent');          -- ERROR: not recognized
COPY copy_data TO stdout WITH (format 'text', format 'csv');   -- ERROR: conflicting
COPY copy_data TO stdout WITH (format 'test_binary_format');   -- ERROR: no COPY TO

-- test_helper_format accepts no options, so core rejects the options of the
-- text format.
COPY copy_data TO stdout WITH (format 'test_helper_format', delimiter ',');  -- ERROR
COPY copy_data TO stdout WITH (format 'test_helper_format', null 'x');       -- ERROR
COPY copy_data TO stdout WITH (format 'test_helper_format', header);         -- ERROR
COPY copy_data TO stdout WITH (format 'test_helper_format', quote '"');      -- ERROR

-- test_format accepts NULL for its NULL marker, and has an option of its own.
-- Core rejects the other options of the text format.
COPY copy_data TO stdout WITH (format 'test_format', null 'NULL');
COPY copy_data_in FROM stdin WITH (format 'test_format', null 'NULL');
100,NULL,300
\.
SELECT * FROM copy_data_in WHERE a = 100;
COPY copy_data TO stdout WITH (max_attributes 3, format 'test_format'); -- OK, FORMAT comes later
COPY copy_data TO stdout WITH (format 'test_format', max_attributes 2); -- ERROR: 3 columns
COPY copy_data_in FROM stdin WITH (format 'test_format', max_attributes 2); -- ERROR: 3 columns
\.
COPY copy_data TO stdout WITH (format 'test_format', max_attributes 0); -- ERROR
COPY copy_data TO stdout WITH (format 'test_format', max_attributes 'x'); -- ERROR
COPY copy_data TO stdout WITH (max_attributes 3, format 'test_format', max_attributes 3); -- ERROR
COPY copy_data TO stdout WITH (format 'test_format', bogus 1);         -- ERROR
COPY copy_data TO stdout WITH (format 'text', max_attributes 3);       -- ERROR: not a text option
COPY copy_data_in FROM stdin WITH (format 'test_binary_format', max_attributes 3); -- ERROR: no options of its own
\.
COPY copy_data TO stdout WITH (format 'test_format', delimiter ',');   -- ERROR
COPY copy_data TO stdout WITH (format 'test_format', quote '"');       -- ERROR
COPY copy_data TO stdout WITH (format 'test_format', null 'a,b');      -- ERROR

-- Core can't implement DEFAULT or ON_ERROR for a custom format.
COPY copy_data_in FROM stdin WITH (format 'test_format', default 'x');   -- ERROR
\.
COPY copy_data_in FROM stdin WITH (format 'test_format', on_error ignore); -- ERROR
\.
COPY copy_data_in FROM stdin WITH (format 'test_format', reject_limit 1); -- ERROR
\.
COPY copy_data TO stdout WITH (format 'test_format', freeze true);       -- ERROR: FREEZE with COPY TO
COPY copy_data_in FROM stdin WITH (format 'test_format', on_error stop, log_verbosity verbose, freeze false); -- OK
\.
