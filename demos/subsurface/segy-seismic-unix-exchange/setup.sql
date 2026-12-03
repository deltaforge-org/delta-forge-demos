-- ============================================================================
-- Seismic Line Exchange in Every Encoding - Setup Script
-- ============================================================================
-- A processing group takes the same line from eleven partners, and each of
-- them writes a sample its own way. SEG-Y has a code for how a sample is
-- written, and a group that works in Seismic Unix has no SEG-Y headers at all:
--
--   encodings/ibm      code 1    4-byte hexadecimal float
--   encodings/int32    code 2    encodings/int16   code 3
--   encodings/ieee32   code 5    encodings/ieee64  code 6
--   encodings/int8     code 8    encodings/uint32  code 10
--   encodings/uint16   code 11   encodings/uint64  code 12
--   encodings/uint8    code 16
--   su                 Seismic Unix, once in each byte order
--   renamed            Seismic Unix under a name that does not say so
--   mislabelled        IEEE floats whose header says code 1
--   fine               numbers that code 1 cannot hold exactly
--
-- The amplitudes are whole numbers between -100 and 100, which every encoding
-- can hold, so a difference is a fault and not a rounding. The unsigned
-- encodings hold them with 128 added.
--
-- The SEG-Y was written with segyio and the Seismic Unix with ObsPy, both
-- independent libraries, for a line that does not exist.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.line_exchange
    COMMENT 'One seismic line in every SEG-Y sample encoding and as Seismic Unix';


-- ----------------------------------------------------------------------------
-- STEP 2: The ten encodings, a row a sample
-- ----------------------------------------------------------------------------
-- A table has one type for its amplitudes, so an encoding is a table.
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.enc_ibm
USING SEGY LOCATION '{{data_subdir}}/encodings/ibm' OPTIONS (long_form = 'true', headers = 'common');

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.enc_int32
USING SEGY LOCATION '{{data_subdir}}/encodings/int32' OPTIONS (long_form = 'true', headers = 'common');

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.enc_int16
USING SEGY LOCATION '{{data_subdir}}/encodings/int16' OPTIONS (long_form = 'true', headers = 'common');

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.enc_ieee32
USING SEGY LOCATION '{{data_subdir}}/encodings/ieee32' OPTIONS (long_form = 'true', headers = 'common');

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.enc_ieee64
USING SEGY LOCATION '{{data_subdir}}/encodings/ieee64' OPTIONS (long_form = 'true', headers = 'common');

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.enc_int8
USING SEGY LOCATION '{{data_subdir}}/encodings/int8' OPTIONS (long_form = 'true', headers = 'common');

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.enc_uint32
USING SEGY LOCATION '{{data_subdir}}/encodings/uint32' OPTIONS (long_form = 'true', headers = 'common');

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.enc_uint16
USING SEGY LOCATION '{{data_subdir}}/encodings/uint16' OPTIONS (long_form = 'true', headers = 'common');

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.enc_uint64
USING SEGY LOCATION '{{data_subdir}}/encodings/uint64' OPTIONS (long_form = 'true', headers = 'common');

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.enc_uint8
USING SEGY LOCATION '{{data_subdir}}/encodings/uint8' OPTIONS (long_form = 'true', headers = 'common');


-- ----------------------------------------------------------------------------
-- STEP 3: Seismic Unix, which says nothing of itself
-- ----------------------------------------------------------------------------
-- There is no reel header to say the byte order or the encoding: the samples
-- are 32-bit floats and the order is found from the first trace. The file that
-- is called .dat is read as one because su = 'true' says it is.
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.unix_samples
USING SEGY
LOCATION '{{data_subdir}}/su'
OPTIONS (
    long_form = 'true',
    file_metadata = '{"columns":["df_file_name"]}',
    headers = 'common'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.unix_traces
USING SEGY
LOCATION '{{data_subdir}}/su'
OPTIONS (
    include_samples = 'false',
    file_metadata = '{"columns":["df_file_name"]}',
    headers = 'common'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.unix_renamed
USING SEGY
LOCATION '{{data_subdir}}/renamed'
OPTIONS (
    su = 'true',
    file_extension = 'dat',
    long_form = 'true',
    headers = 'common'
);


-- ----------------------------------------------------------------------------
-- STEP 4: A header that is wrong, and numbers that do not fit
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.as_labelled
USING SEGY
LOCATION '{{data_subdir}}/mislabelled'
OPTIONS (
    long_form = 'true',
    headers = 'common'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.relabelled
USING SEGY
LOCATION '{{data_subdir}}/mislabelled'
OPTIONS (
    long_form = 'true',
    sample_format = '5',
    headers = 'common'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.fine_ieee32
USING SEGY LOCATION '{{data_subdir}}/fine/ieee32' OPTIONS (long_form = 'true', headers = 'common');

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.fine_ibm
USING SEGY LOCATION '{{data_subdir}}/fine/ibm' OPTIONS (long_form = 'true', headers = 'common');


-- ----------------------------------------------------------------------------
-- STEP 5: The same file in many pieces, and the beginning of it
-- ----------------------------------------------------------------------------
-- A scan is cut into pieces of about split_target_bytes that are read at the
-- same time, and a batch is batch_size traces. Neither may change an answer.
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.in_pieces
USING SEGY
LOCATION '{{data_subdir}}/encodings/ieee32'
OPTIONS (
    long_form = 'true',
    split_target_bytes = '4096',
    batch_size = '7',
    headers = 'common'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.line_exchange.preview
USING SEGY
LOCATION '{{data_subdir}}/encodings/ieee32'
OPTIONS (
    include_samples = 'false',
    max_rows = '25',
    headers = 'common'
);


-- ----------------------------------------------------------------------------
-- STEP 6: What the group keeps
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.line_exchange.trace_energy (
    source_file  VARCHAR,
    trace_no     BIGINT,
    samples      BIGINT,
    energy       DOUBLE
) LOCATION '{{data_subdir}}/curated/trace_energy';
