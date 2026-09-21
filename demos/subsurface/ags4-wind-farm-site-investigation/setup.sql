-- ============================================================================
-- Wind Farm Site Investigation: AGS4 Ground Data - Setup Script
-- ============================================================================
-- An offshore wind developer is designing monopile foundations for a North
-- Sea array. A geotechnical contractor drills the turbine positions and
-- delivers factual results in AGS4, the UK transfer format for ground
-- investigation data, one file per campaign:
--
--   2 June    campaign A   WTG-01, WTG-02, WTG-03
--   16 June   campaign B   WTG-04, WTG-05, and legacy borehole 0412 from the
--                          2004 site survey, re-logged for the array
--
-- An AGS4 file looks like CSV and is not one: it is eight tables in one
-- document, each a GROUP with its own HEADING, UNIT and TYPE rows.
--
--   1. ags_fields    external, the whole delivery in long form
--   2. locations     external, the LOCA group pivoted into boreholes
--   3. strata        external, the GEOL group pivoted into strata
--   4. spt_tests     external, the ISPT group pivoted into SPT tests
--   5. ground_model  DELTA, strata with their SPT results, per campaign
--
-- Every expected value in queries.sql was computed by compute_proofs.py, a
-- second AGS4 reader built on Python's own csv module rather than on the
-- engine's parser.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.site_investigation
    COMMENT 'AGS4 ground investigation deliveries, read in place and curated into Delta';


-- ----------------------------------------------------------------------------
-- STEP 2: The whole delivery, in long form
-- ----------------------------------------------------------------------------
-- One row per FIELD: the group, the DATA row within it, the heading, the unit
-- and TYPE the file declares for that heading, the value as a number where
-- the TYPE says it is one, and the text as written. The AGS4 dictionary
-- defines over a hundred groups whose columns have nothing in common, so
-- this is the one shape that fits a file rather than one group of it.
-- ----------------------------------------------------------------------------

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.site_investigation.ags_fields;

DISCOVER {{zone_name}}.site_investigation.ags_fields
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true);


-- ----------------------------------------------------------------------------
-- STEP 3: Three groups, each pivoted into the table it actually is
-- ----------------------------------------------------------------------------
-- The `group` option picks one group and reads it wide: one row per DATA
-- row, one column per heading, typed from the TYPE row. LOCA_ID is TYPE ID,
-- which is text, so the legacy borehole keeps its leading zero. The option
-- key is quoted because `group` is a SQL keyword.
-- ----------------------------------------------------------------------------

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.site_investigation.locations;

DISCOVER {{zone_name}}.site_investigation.locations
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true, 'group' = 'LOCA');

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.site_investigation.strata;

DISCOVER {{zone_name}}.site_investigation.strata
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true, 'group' = 'GEOL');

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.site_investigation.spt_tests;

DISCOVER {{zone_name}}.site_investigation.spt_tests
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true, 'group' = 'ISPT');


-- ----------------------------------------------------------------------------
-- STEP 4: The curated ground model
-- ----------------------------------------------------------------------------
-- One row per stratum per borehole, with the SPT tests that fall inside it
-- summarised beside it: how many, how many refused, and the N values. This
-- is the table a foundation designer works from.
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.site_investigation.ground_model (
    campaign      VARCHAR,
    source_file   VARCHAR,
    location_id   VARCHAR,
    top_m         DOUBLE,
    base_m        DOUBLE,
    thickness_m   DOUBLE,
    geology       VARCHAR,
    description   VARCHAR,
    spt_tests     BIGINT,
    spt_refusals  BIGINT,
    min_n         DOUBLE,
    max_n         DOUBLE
) LOCATION '{{data_subdir}}/curated/ground_model';
