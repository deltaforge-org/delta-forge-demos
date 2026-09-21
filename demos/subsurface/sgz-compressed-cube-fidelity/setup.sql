-- ============================================================================
-- Compressed Cube Fidelity: SGZ Against Its SEG-Y Original - Setup Script
-- ============================================================================
-- A geophysicist is taking the Hild West near-stack cube offshore on a
-- laptop. The cube is converted from SEG-Y to SGZ, Equinor's ZFP-compressed
-- seismic format: the SEG-Y geometry and trace headers are kept and the
-- amplitudes are compressed at a FIXED rate, so n bits per sample is exactly
-- n/32 of the float32 original. Before choosing a rate, the team measures
-- what each one costs:
--
--   segy/  hild_west_nearstack.segy            float32, the original
--   sgz/   hild_west_nearstack_16bit.sgz       rate 16, blocks 4 x 4 x 128
--          hild_west_nearstack_8bit.sgz        rate 8,  blocks 4 x 4 x 256
--          hild_west_nearstack_8bit_cube.sgz   rate 8,  blocks 16 x 16 x 16
--          hild_west_nearstack_4bit.sgz        rate 4,  blocks 4 x 4 x 512
--
-- 32 inlines by 16 crosslines by 512 samples at 4 ms on the Hild West bin
-- grid. SEG-Y and SGZ are two formats, so they land in two folders: DISCOVER
-- registers one format per path.
--
--   1. original           external, the SEG-Y, one row per sample
--   2. compressed         external, the four SGZ copies, one row per sample
--   3. compressed_traces  external, the four SGZ copies, one row per trace
--   4. trace_fidelity     DELTA, the error of every trace of every copy
--
-- Every expected value in queries.sql was computed by compute_proofs.py,
-- which decodes the SGZ blocks with zfpy, the Python binding of LLNL's
-- reference ZFP library, rather than with the engine.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.seismic_compression
    COMMENT 'A SEG-Y cube and its SGZ copies, read in place and compared into Delta';


-- ----------------------------------------------------------------------------
-- STEP 2: The original, one row per sample
-- ----------------------------------------------------------------------------

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_compression.original;

DISCOVER {{zone_name}}.seismic_compression.original
    PATH '{{data_subdir}}/landing/segy'
    WITH (FILE_METADATA = true, long_form = 'true');


-- ----------------------------------------------------------------------------
-- STEP 3: The compressed copies, one row per sample and one row per trace
-- ----------------------------------------------------------------------------
-- SGZ has no magic number. DISCOVER recognises it by an arithmetic identity
-- four separately stored header fields must satisfy together: the block
-- shape's three dimensions times the rate is exactly one 4096-byte disk
-- block in bits.
-- ----------------------------------------------------------------------------

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_compression.compressed;

DISCOVER {{zone_name}}.seismic_compression.compressed
    PATH '{{data_subdir}}/landing/sgz'
    WITH (FILE_METADATA = true, long_form = 'true');

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_compression.compressed_traces;

DISCOVER {{zone_name}}.seismic_compression.compressed_traces
    PATH '{{data_subdir}}/landing/sgz'
    WITH (FILE_METADATA = true, include_samples = 'false');


-- ----------------------------------------------------------------------------
-- STEP 4: The curated trace fidelity
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.seismic_compression.trace_fidelity (
    source_file      VARCHAR,
    bits_per_sample  INTEGER,
    inline_no        INTEGER,
    crossline_no     INTEGER,
    rms_error        DOUBLE,
    max_error        DOUBLE,
    signal_rms       DOUBLE
) LOCATION '{{data_subdir}}/curated/trace_fidelity';
