# Copyright (c) 2026, PostgreSQL Global Development Group

# Test how a custom COPY format converts its data with
# CopyFromConvertToServer(): from the encoding given by the ENCODING option,
# from the client encoding, and without conversion, in which case the data is
# only verified.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('main');
$node->init(extra => [ '--encoding=UTF8', '--locale=C' ]);
$node->append_conf('postgresql.conf',
	"shared_preload_libraries = 'test_copy_custom_format'");
$node->start;

$node->safe_psql('postgres', 'CREATE TABLE t (a text)');

# Write $bytes to a file, and read it into t with test_format, after running
# $setup in the same session.
sub copy_from
{
	my ($name, $bytes, $options, $setup) = @_;
	my $file = $node->basedir . "/$name.dat";

	open my $fh, '>:raw', $file or die "could not open $file: $!";
	print $fh $bytes;
	close $fh;

	return $node->psql('postgres',
		($setup // '')
		  . "COPY t FROM '$file' WITH (format 'test_format'$options);");
}

my ($ret, $stdout, $stderr);

($ret, $stdout, $stderr) =
  copy_from('latin1', "caf\xe9\n", ", encoding 'LATIN1'");
is($ret, 0, 'data in the encoding of the ENCODING option is accepted');
is( $node->safe_psql(
		'postgres', "SELECT count(*) FROM t WHERE a = U&'caf\\00E9'"),
	'1',
	'data in the encoding of the ENCODING option is converted');

($ret, $stdout, $stderr) =
  copy_from('client', "na\xefve\n", '', "SET client_encoding = 'LATIN1';");
is($ret, 0, 'data in the client encoding is accepted');
is( $node->safe_psql(
		'postgres', "SELECT count(*) FROM t WHERE a = U&'na\\00EFve'"),
	'1',
	'data in the client encoding is converted');

($ret, $stdout, $stderr) =
  copy_from('badutf8', "a\xffb\n", ", encoding 'UTF8'");
like(
	$stderr,
	qr/invalid byte sequence for encoding "UTF8": 0xff/,
	'invalid data is rejected without conversion');

# A line that ends in the middle of a multibyte character
($ret, $stdout, $stderr) =
  copy_from('sjissplit', "\x95\n", ", encoding 'SJIS'");
like(
	$stderr,
	qr/invalid byte sequence for encoding "SJIS": 0x95/,
	'an incomplete character is rejected');

$node->stop;

done_testing();
