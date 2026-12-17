LOAD 'test_copy_custom_format';

CREATE TABLE copy_data (a smallint, b integer, c bigint);
INSERT INTO copy_data VALUES (1,2,3),(12,34,56),(123,456,789),(NULL,NULL,NULL);
CREATE TABLE copy_data_in (a smallint, b integer, c bigint DEFAULT 42);

COPY copy_data TO stdout WITH (format 'test_format');          -- Start, OneRow x4, End
COPY copy_data (a, b) TO stdout WITH (format 'test_format');   -- Start: natts 2
COPY (SELECT a FROM copy_data) TO stdout WITH (format 'test_format'); -- Start: natts 1

COPY copy_data_in FROM stdin WITH (format 'test_format');      -- Start, OneRow, End
\.
COPY copy_data_in (b, a) FROM stdin WITH (format 'test_format'); -- Start: natts 2
\.

-- test_format reads no data, so core reports any data that follows the end
-- of its data.
COPY copy_data_in FROM stdin WITH (format 'test_format'); -- ERROR
1,2,3
\.

-- test_unlisted_format sets columns that aren't in the column list.  Core
-- resets them, so that b is null and c gets its default.
CREATE TABLE copy_unlisted (a int, b int, c int DEFAULT 42);
COPY copy_unlisted (a) FROM stdin WITH (format 'test_unlisted_format');
\.
SELECT * FROM copy_unlisted;

COPY copy_data TO stdout WITH (format 'nonexistent');          -- ERROR: not recognized
COPY copy_data TO stdout WITH (format 'text', format 'csv');   -- ERROR: conflicting
COPY copy_data TO stdout WITH (format 'test_binary_format');   -- ERROR: no COPY TO

-- test_format accepts NULL for its NULL marker.  Core rejects the other
-- options of the text format.
COPY copy_data TO stdout WITH (format 'test_format', null 'NULL');
COPY copy_data TO stdout WITH (format 'test_format', bogus 1);         -- ERROR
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
