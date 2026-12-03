-- ============================================================================
-- Wavelet Tolerance Ladder - Setup Script
-- ============================================================================
-- A cube is to be streamed to an office with a thin line, and the question is
-- how hard it may be compressed. OpenVDS compresses with wavelets to a
-- tolerance, which is how far a sample may be moved, in 255ths of the range of
-- the values, and the same cube is here seven times:
--
--   tampen_none                  no wavelet, the reference
--   tampen_wavelet_01, _04, _16  three tolerances
--   tampen_normalized_04         each block scaled before it is compressed
--   tampen_lossless              a wavelet and what is left over
--   tampen_normalized_lossless   both
--
-- and the fold of the same survey, 16-bit integers, without and with a
-- lossless wavelet.
--
-- The files were written with OpenVDS, the reference implementation of the
-- format, for a survey that does not exist.
--
--   1. cube            external, one row per sample of each of the seven
--   2. traces          external, one row per trace, with its samples in a list
--   3. fold            external, the integers
--   4. trace_fidelity  DELTA, the error of each trace of each copy
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.tolerance_ladder
    COMMENT 'One VDS cube in seven compressions, measured against each other';


-- ----------------------------------------------------------------------------
-- STEP 2: The seven copies
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.tolerance_ladder.cube
USING VDS
LOCATION '{{data_subdir}}/cube'
OPTIONS (
    long_form = 'true',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.tolerance_ladder.traces
USING VDS
LOCATION '{{data_subdir}}/cube'
OPTIONS (
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);


-- ----------------------------------------------------------------------------
-- STEP 3: Integers
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.tolerance_ladder.fold
USING VDS
LOCATION '{{data_subdir}}/fold'
OPTIONS (
    long_form = 'true',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);


-- ----------------------------------------------------------------------------
-- STEP 4: What the decision is made on
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.tolerance_ladder.trace_fidelity (
    copy_name    VARCHAR,
    il           BIGINT,
    xl           BIGINT,
    samples      BIGINT,
    worst        DOUBLE,
    squares      DOUBLE
) LOCATION '{{data_subdir}}/curated/trace_fidelity';
