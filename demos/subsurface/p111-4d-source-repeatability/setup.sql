-- ============================================================================
-- 4D Source Repeatability: UKOOA P1/90 Base, IOGP P1/11 Monitor - Setup
-- ============================================================================
-- A 4D survey measures how a reservoir changed between two surveys shot along
-- the same lines, and the difference is only meaningful where the sources
-- fired in the same place both times. The team audits source positioning
-- repeatability on preplot line 1001 of the Hild West field:
--
--   14 June 1998    the base survey      UKOOA P1/90, fixed width
--   3 August 2026   the monitor survey   IOGP P1/11, comma separated
--
-- Twenty-eight years apart, the two surveys were delivered in two different
-- navigation formats, and they have to meet in one table to be compared.
--
--   1. navigation        external, DISCOVER over both deliveries
--   2. source_positions  DELTA, the source positions of both surveys
--
-- Every expected value in queries.sql was computed by compute_proofs.py, a
-- second reader for both dialects written from the standards rather than from
-- the engine's.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.four_d_monitoring
    COMMENT 'Base and monitor survey navigation, read in place and curated into Delta';


-- ----------------------------------------------------------------------------
-- STEP 2: One DISCOVER over both deliveries
-- ----------------------------------------------------------------------------
-- USING UKOOA reads three dialects, and the dialect is decided per FILE from
-- its own bytes: HC or H1 header records make it P1/11, anything else is read
-- as the P1/90 card image. So a folder holding a 1998 .p190 and a 2026 .p111
-- is one table, with one schema, and neither file is read in the other's
-- grammar. P1/11 latitudes are decimal degrees; P1/90 ones are packed
-- DDMMSS.SSH; both arrive in the latitude column as decimal degrees.
-- ----------------------------------------------------------------------------

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.four_d_monitoring.navigation;

DISCOVER {{zone_name}}.four_d_monitoring.navigation
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true);


-- ----------------------------------------------------------------------------
-- STEP 3: The curated source positions
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.four_d_monitoring.source_positions (
    survey        VARCHAR,
    dialect       VARCHAR,
    source_file   VARCHAR,
    line_name     VARCHAR,
    shot_point    INTEGER,
    easting       DOUBLE,
    northing      DOUBLE,
    latitude      DOUBLE,
    longitude     DOUBLE,
    day_of_year   INTEGER
) LOCATION '{{data_subdir}}/curated/source_positions';
