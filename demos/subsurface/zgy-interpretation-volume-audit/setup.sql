-- ============================================================================
-- Interpretation Volume Audit: ZGY Bricked Seismic - Setup Script
-- ============================================================================
-- Before an interpretation project goes live, the geophysics team audits the
-- ZGY volumes the interpretation software will work from. ZGY is the bricked
-- form a SEG-Y survey takes once it is in use: the amplitudes cut into
-- 32-sample cubes so a crossline section costs what an inline one does, with
-- a decimated pyramid above so a zoomed-out view does not read the whole cube.
-- Two copies of the Hild West full-stack cube were exported on 1 September:
--
--   hild_west_fullstack_int16.zgy     16-bit, quantised to a (-8, 8) range
--   hild_west_fullstack_float32.zgy   32-bit float, the master
--
-- 40 inlines by 30 crosslines by 70 samples at 4 ms, on the Hild West bin
-- grid (inline 1000 and crossline 2000 at easting 455000, northing 6790000).
--
--   1. volumes           external, one row per trace, both copies
--   2. samples           external, one row per sample, both copies
--   3. overview          external, level of detail 1, one row per sample
--   4. trace_attributes  DELTA, RMS and peak amplitude per trace, per copy
--
-- Every expected value in queries.sql was computed by compute_proofs.py, a
-- second ZGY decoder that parses the bytes on disk rather than the engine.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.seismic_interpretation
    COMMENT 'ZGY interpretation volumes, read in place and summarised into Delta';


-- ----------------------------------------------------------------------------
-- STEP 2: One row per trace
-- ----------------------------------------------------------------------------
-- The SEG-Y shape: inline and crossline annotation, the survey indices, the
-- world coordinate from the header's control points, and the 70 samples as
-- one fixed-size list, so a ZGY volume and the SEG-Y it came from compare
-- without reshaping either.
-- ----------------------------------------------------------------------------

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_interpretation.volumes;

DISCOVER {{zone_name}}.seismic_interpretation.volumes
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true);


-- ----------------------------------------------------------------------------
-- STEP 3: One row per sample
-- ----------------------------------------------------------------------------
-- long_form puts each amplitude on its own row beside its z value, which is
-- what a sample-by-sample comparison of the two copies needs.
-- ----------------------------------------------------------------------------

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_interpretation.samples;

DISCOVER {{zone_name}}.seismic_interpretation.samples
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true, long_form = 'true');


-- ----------------------------------------------------------------------------
-- STEP 4: The decimated pyramid, level 1
-- ----------------------------------------------------------------------------
-- Every level of detail halves each axis. Level 1 is 20 by 15 by 35, and its
-- annotation steps double: inline 1000, 1002, 1004 and so on, 8 ms samples.
-- ----------------------------------------------------------------------------

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_interpretation.overview;

DISCOVER {{zone_name}}.seismic_interpretation.overview
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true, long_form = 'true', lod = '1');


-- ----------------------------------------------------------------------------
-- STEP 5: The curated trace attributes
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.seismic_interpretation.trace_attributes (
    volume_copy       VARCHAR,
    source_file       VARCHAR,
    inline_no         INTEGER,
    crossline_no      INTEGER,
    x                 DOUBLE,
    y                 DOUBLE,
    rms_amplitude     DOUBLE,
    peak_amplitude    DOUBLE,
    samples_at_limit  BIGINT
) LOCATION '{{data_subdir}}/curated/trace_attributes';
