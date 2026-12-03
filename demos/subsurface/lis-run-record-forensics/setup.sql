-- ============================================================================
-- Logging Run Forensics - Setup Script
-- ============================================================================
-- A neutron log is being argued about, and the only witness is the tape. Two
-- copies of it exist: one read whole, and one from a drive that gave up in the
-- middle. What matters is not only the curves but everything the engineer put
-- on the tape around them:
--
--   9 March    the run, with its well site data, its tool string, two remarks
--              and two frame layouts: the main pass and a repeat section
--   10 March   the same tape, as far as the drive got
--
-- The tape is LIS-79, whose curves are only one kind of record. records reads
-- every other kind, layout picks which frames to read, and on_damage reads a
-- copy as far as it goes.
--
-- The files were written for this demo and the well is invented. dlisio reads
-- them, which is the check that they are LIS.
--
--   1. main_pass     external, the first frame layout of both copies
--   2. repeat_pass   external, the second frame layout
--   3. tape_records  external, everything that is not a frame
--   4. all_values    external, every value of every layout
--   5. run_evidence  DELTA, the main pass as the enquiry accepted it
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.run_forensics
    COMMENT 'LIS tape forensics: frames, records, layouts and a damaged copy';


-- ----------------------------------------------------------------------------
-- STEP 2: The frames
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.run_forensics.main_pass
USING LIS
LOCATION '{{data_subdir}}/landing'
OPTIONS (
    layout = '1',
    on_damage = 'stop',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.run_forensics.repeat_pass
USING LIS
LOCATION '{{data_subdir}}/landing/2026-03-09_norddemo4_run2.lis'
OPTIONS (
    layout = '2',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);


-- ----------------------------------------------------------------------------
-- STEP 3: Everything else on the tape, and every value
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.run_forensics.tape_records
USING LIS
LOCATION '{{data_subdir}}/landing'
OPTIONS (
    records = 'true',
    on_damage = 'stop',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.run_forensics.all_values
USING LIS
LOCATION '{{data_subdir}}/landing'
OPTIONS (
    values = 'true',
    on_damage = 'stop',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);


-- ----------------------------------------------------------------------------
-- STEP 4: What the enquiry accepted
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.run_forensics.run_evidence (
    source_file  VARCHAR,
    depth_m      DOUBLE,
    gamma        DOUBLE,
    density      DOUBLE,
    neutron      DOUBLE
) LOCATION '{{data_subdir}}/curated/run_evidence';
