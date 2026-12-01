-- ============================================================================
-- Legacy Navigation Datum Audit - Setup Script
-- ============================================================================
-- Two surveys of the shelf south of Long Island, shot in 1996 and 1997 and
-- published by the U.S. Geological Survey with their navigation in SEG-P1, the
-- fixed-width format of 1983. The files are real and unchanged:
--
--   a1sp1k.seg    Open-File Report 00-242, 349 positions
--   fire200.seg   Open-File Report 00-396, 167 positions
--
-- A SEG-P1 record has a position twice, as an angle and on the map, and a
-- header that says in words which spheroid it is of. The audit is whether the
-- three agree, and they do not.
--
-- The measure is PROJ, which is not DeltaForge: proj_positions.csv is what it
-- makes of every latitude and longitude on three ellipsoids. A coordinate that
-- was read from the wrong columns would be nowhere near it.
--
--   1. positions   external, one row per position, the dialect found
--   2. stated      external, dialect = 'segp1'
--   3. headers     external, records = 'true', what is not a position
--   4. reference   external, what PROJ makes of the angles
--   5. line_audit  DELTA, one row per line, loaded once
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.datum_audit
    COMMENT 'USGS SEG-P1 navigation, its angles held against its map coordinates';


-- ----------------------------------------------------------------------------
-- STEP 2: The navigation
-- ----------------------------------------------------------------------------
-- .seg says nothing, and is SEG-D or SEG-Y as often. The format is the table's.
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.datum_audit.positions
USING UKOOA
LOCATION '{{data_subdir}}/navigation'
OPTIONS (
    file_extension = 'seg',
    file_metadata = '{"columns":["df_file_name"]}'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.datum_audit.stated
USING UKOOA
LOCATION '{{data_subdir}}/navigation'
OPTIONS (
    dialect = 'segp1',
    file_extension = 'seg',
    file_metadata = '{"columns":["df_file_name"]}'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.datum_audit.headers
USING UKOOA
LOCATION '{{data_subdir}}/navigation'
OPTIONS (
    records = 'true',
    file_extension = 'seg',
    file_metadata = '{"columns":["df_file_name"]}'
);


-- ----------------------------------------------------------------------------
-- STEP 3: The measure
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.datum_audit.reference
USING CSV
LOCATION '{{data_subdir}}/reference'
OPTIONS (
    header = 'true'
);


-- ----------------------------------------------------------------------------
-- STEP 4: What the audit keeps
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.datum_audit.line_audit (
    source_file  VARCHAR,
    line_name    VARCHAR,
    positions    BIGINT,
    first_point  BIGINT,
    last_point   BIGINT
) LOCATION '{{data_subdir}}/curated/line_audit';
