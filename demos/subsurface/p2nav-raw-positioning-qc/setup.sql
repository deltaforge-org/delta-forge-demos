-- ============================================================================
-- Raw Positioning QC: IOGP P2/11 Sail Lines - Setup Script
-- ============================================================================
-- The Hild West 4D monitor survey is being shot, and the onboard QC
-- geophysicist checks each sail line's raw positioning before the line is
-- accepted. IOGP P2/11 carries what the navigation system recorded before it
-- was adjusted into post-plot positions: the shot events, the network
-- adjustment quality figures per shot, and the realtime tide.
--
--   3 August   sail line HW26M-1001, shot points 1001 to 1060
--   4 August   sail line HW26M-1002, shot points 2001 to 2050
--
--   1. positioning   external, every record of every line, in long form
--   2. network_qc    external, the same folder narrowed to one record type
--   3. shot_qc       DELTA, one row per shot with its quality figures
--
-- Every expected value in queries.sql was computed by compute_proofs.py, a
-- second P2/11 reader written from IOGP report 483-2 rather than from the
-- engine's. The field meanings used in the pivots are the specification's.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.survey_positioning
    COMMENT 'IOGP P2/11 raw positioning, read in place and curated into Delta';


-- ----------------------------------------------------------------------------
-- STEP 2: Every record, in long form
-- ----------------------------------------------------------------------------
-- P2/11 defines 48 header and 13 data record types with nothing structurally
-- in common, so the reader reports one row per FIELD: the record class, the
-- four-part record tag, which occurrence of that tag it is, and the field
-- number exactly as the specification numbers it. The header is data here,
-- because it defines the line, the time system and the record layouts, so
-- HC and H2 records come back alongside the E2 and T2 observations.
-- ----------------------------------------------------------------------------

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.survey_positioning.positioning;

DISCOVER {{zone_name}}.survey_positioning.positioning
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true);


-- ----------------------------------------------------------------------------
-- STEP 3: The same lines, narrowed to the network quality records
-- ----------------------------------------------------------------------------
-- record_tags takes whole tags separated by semicolons, because a tag
-- contains commas of its own. E2,1,0,1 is Event Attribute Data: the
-- per-shot quality of the navigation network solution.
-- ----------------------------------------------------------------------------

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.survey_positioning.network_qc;

DISCOVER {{zone_name}}.survey_positioning.network_qc
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true, record_tags = 'E2,1,0,1');


-- ----------------------------------------------------------------------------
-- STEP 4: The curated shot QC table
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.survey_positioning.shot_qc (
    sail_line           VARCHAR,
    delivered_on        VARCHAR,
    source_file         VARCHAR,
    shot_point          BIGINT,
    shot_time           VARCHAR,
    unit_variance       DOUBLE,
    degrees_of_freedom  BIGINT,
    misclosure_m        DOUBLE,
    flagged             BOOLEAN
) LOCATION '{{data_subdir}}/curated/shot_qc';
