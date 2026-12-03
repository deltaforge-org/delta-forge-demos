-- ============================================================================
-- Realtime Drilling Log Feeds - Setup Script
-- ============================================================================
-- Three rigs stream their drilling mechanics to the operations centre, and
-- each contractor speaks another version of WITSML:
--
--   1 June   6407/1-A-12 H   WITSML 1.3.1.1   160 steps
--   2 June   6407/1-B-4      WITSML 1.4.1.1   140 steps, one torn
--   3 June   6407/1-C-9      WITSML 2.1       120 steps
--
-- WITSML is XML, and the survey demo reads it as XML. A log is the one object
-- that cannot be read that way: its measurements are not elements but text
-- inside one, separated by a comma, by whatever the log says, or as JSON,
-- depending on the version. log_data = 'true' reads them as columns.
--
-- The 1.4.1.1 feed is the trap. It declares its curves with the depth last and
-- lists its values with the depth first, as two of the logs published with the
-- PDS WITSML reference server do. Read in the order of the declarations, every
-- number is under another curve's name and nothing fails.
--
-- The wells are invented and the files were written for this demo.
--
--   1. drilling_logs   external, one row per step, one column per curve
--   2. curve_values    external, one row per value, two curves chosen
--   3. mechanics       DELTA, the operations centre's table
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.realtime_ops
    COMMENT 'Realtime drilling logs: WITSML 1.3.1.1, 1.4.1.1 and 2.1 as one table';


-- ----------------------------------------------------------------------------
-- STEP 2: The curves of every feed
-- ----------------------------------------------------------------------------
-- A column for each curve any of the logs has, null for a log without it. The
-- torn row of the 1.4.1.1 feed has three values where there are five curves:
-- by default that fails the read and says which row of which log it is.
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.realtime_ops.drilling_logs
USING WITSML
LOCATION '{{data_subdir}}/landing'
OPTIONS (
    log_data = 'true',
    on_damage = 'skip',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.realtime_ops.curve_values
USING WITSML
LOCATION '{{data_subdir}}/landing'
OPTIONS (
    log_data = 'true',
    long_form = 'true',
    curves = 'ROP,GAS',
    on_damage = 'skip',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);


-- ----------------------------------------------------------------------------
-- STEP 3: The operations centre's table
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.realtime_ops.mechanics (
    wellbore     VARCHAR,
    source_file  VARCHAR,
    depth_m      DOUBLE,
    rop_m_h      DOUBLE,
    wob_tonnes   DOUBLE,
    torque_knm   DOUBLE,
    gas_percent  DOUBLE
) LOCATION '{{data_subdir}}/curated/mechanics';
