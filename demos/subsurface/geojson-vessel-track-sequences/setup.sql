-- ============================================================================
-- Survey Fleet Track Feeds - Setup Script
-- ============================================================================
-- Four vessels work a seismic survey and a tracking service publishes where
-- they are, as GeoJSON that is never finished: a feature to a line, appended
-- as it happens, with no collection around it to close.
--
--   11 August   .geojsonl     newline-delimited
--   12 August   .geojsonseq   the service upgraded, and each feature now
--                             begins with the record separator of RFC 8142
--
-- 84 position reports a day and two sail lines. A guard vessel lost its fix
-- twice each day, and a report without a fix is a feature whose geometry is
-- null, which is not a feature to be dropped: that it was not known where the
-- vessel was is the most important thing about it.
--
-- The files were written with GDAL for vessels that do not exist.
--
--   1. positions    external, one row per report, both kinds of sequence
--   2. sail_lines   external, one row per line
--   3. fleet_log    DELTA, the survey manager's log
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.fleet_tracking
    COMMENT 'Survey fleet: GeoJSON sequences, newline-delimited and RFC 8142';


-- ----------------------------------------------------------------------------
-- STEP 2: The feeds
-- ----------------------------------------------------------------------------
-- One table over both kinds. The record separators are not part of a feature
-- and a geometry is kept whole, so a line of twenty points is one value and
-- not forty columns.
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.fleet_tracking.positions
USING GEOJSON
LOCATION '{{data_subdir}}/positions'
OPTIONS (
    file_metadata = '{"columns":["df_file_name"]}'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.fleet_tracking.sail_lines
USING GEOJSON
LOCATION '{{data_subdir}}/lines'
OPTIONS (
    file_metadata = '{"columns":["df_file_name"]}'
);


-- ----------------------------------------------------------------------------
-- STEP 3: The survey manager's log
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.fleet_tracking.fleet_log (
    report_id    BIGINT,
    vessel       VARCHAR,
    role         VARCHAR,
    reported_on  VARCHAR,
    speed_kn     DOUBLE,
    is_on_line   BOOLEAN,
    has_fix      BOOLEAN
) LOCATION '{{data_subdir}}/curated/fleet_log';
