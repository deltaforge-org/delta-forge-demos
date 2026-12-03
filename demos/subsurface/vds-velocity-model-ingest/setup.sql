-- ============================================================================
-- Velocity Model Ingest Audit: VDS in OSDU - Setup Script
-- ============================================================================
-- A depth-imaging team publishes the Hild West PSDM interval velocity model
-- to OSDU, where volumes live as VDS. The ingestion service was run three
-- times while its storage settings were chosen, so the same model exists in
-- three VDS files, one per lossless compression method:
--
--   hild_west_vint_none.vds   CompressionMethod None   268 KB
--   hild_west_vint_rle.vds    CompressionMethod RLE    268 KB
--   hild_west_vint_zip.vds    CompressionMethod Zip     25 KB
--
-- Before the model is released to imaging, the team audits that all three
-- decode to the same velocities and that the model carries no impossible
-- values. 72 depth samples from 1000 m at 25 m, 40 crosslines, 36 inlines.
--
--   1. models      external, one row per trace, all three copies
--   2. velocities  external, one row per sample, all three copies
--   3. trace_qc    DELTA, the QC state of every trace of every copy
--
-- Every expected value in queries.sql was computed by compute_proofs.py, a
-- second VDS decoder that parses the bytes on disk rather than the engine.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.velocity_models
    COMMENT 'VDS velocity models from the OSDU ingest, read in place and audited into Delta';


-- ----------------------------------------------------------------------------
-- STEP 2: One row per trace, and one row per sample
-- ----------------------------------------------------------------------------
-- A .vds file is an object store with a JSON descriptor inside it. The
-- descriptor names the axes (Depth in metres, Crossline, Inline), the
-- channel (Vint, in m/s, with a declared no-value of -999.25), and the brick
-- size; the layer file holds the bricks. The compression method belongs to
-- the layer, so one table spans all three copies.
-- ----------------------------------------------------------------------------

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.velocity_models.models;

DISCOVER {{zone_name}}.velocity_models.models
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true, blank_undefined = 'true');

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.velocity_models.velocities;

DISCOVER {{zone_name}}.velocity_models.velocities
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true, long_form = 'true', blank_undefined = 'true');


-- ----------------------------------------------------------------------------
-- STEP 3: The curated trace QC
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.velocity_models.trace_qc (
    source_file         VARCHAR,
    inline_no           INTEGER,
    crossline_no        INTEGER,
    samples             BIGINT,
    salt_samples        BIGINT,
    no_value_samples    BIGINT,
    min_velocity        DOUBLE,
    max_velocity        DOUBLE
) LOCATION '{{data_subdir}}/curated/trace_qc';
