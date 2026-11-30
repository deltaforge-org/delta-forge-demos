-- ============================================================================
-- Wireline Job Inventory Audit - Setup Script
-- ============================================================================
-- A logging contractor delivers a job as one DLIS file per well, and one file
-- is several: a logical file for every pass, and in each a frame for every
-- sampling rate. Two jobs arrive for the Kvitebjorn Vest wells:
--
--   5 April   34/11-A-7   three passes: main, repeat, and one after the liner
--   9 April   34/11-A-9   one pass, and the transfer stopped at two thirds of
--                         the file
--
-- Before anyone interprets a curve, the job is audited: what was delivered,
-- whether the repeat pass repeats, and how much of the cut file can be used.
--
-- Reading the first logical file of each and calling it the delivery is the
-- mistake the audit exists for. It finds 400 of 2560 frames, and no error.
--
-- The files were written with dliswriter, an independent RP66 V1 writer, for
-- wells that do not exist.
--
--   1. job_inventory   external, one row per logical file
--   2. job_metadata    external, the metadata sets, one row per value
--   3. main_pass       external, the CURVES frame of each file's first pass
--   4. repeat_pass     external, the CURVES frame of the second pass
--   5. waveforms       external, the WAVEFORM frame, an array at each depth
--   6. all_values      external, every value of every frame of every pass
--   7. job_audit       DELTA, what the audit accepted
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.wireline_jobs
    COMMENT 'Wireline job deliveries: DLIS logical files, frames and metadata';


-- ----------------------------------------------------------------------------
-- STEP 2: What was delivered
-- ----------------------------------------------------------------------------
-- A file that is cut short is an error unless somebody says otherwise.
-- on_damage = 'stop' reads what is before the cut, and the inventory says at
-- which byte that was.
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.wireline_jobs.job_inventory
USING DLIS
LOCATION '{{data_subdir}}/landing'
OPTIONS (
    inventory = 'true',
    on_damage = 'stop',
    file_metadata = '{"columns":["df_file_name"]}'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.wireline_jobs.job_metadata
USING DLIS
LOCATION '{{data_subdir}}/landing'
OPTIONS (
    sets = 'ORIGIN,PARAMETER,EQUIPMENT,COMMENT,ZONE',
    on_damage = 'stop',
    file_metadata = '{"columns":["df_file_name"]}'
);


-- ----------------------------------------------------------------------------
-- STEP 3: The passes
-- ----------------------------------------------------------------------------
-- CURVES is a frame in every logical file, so a frame name alone does not say
-- which is meant and is refused. logical_file counts from 1.
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.wireline_jobs.main_pass
USING DLIS
LOCATION '{{data_subdir}}/landing'
OPTIONS (
    frame = 'CURVES',
    logical_file = '1',
    on_damage = 'stop',
    file_metadata = '{"columns":["df_file_name"]}'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.wireline_jobs.repeat_pass
USING DLIS
LOCATION '{{data_subdir}}/landing/2026-04-05_34_11-A-7.dlis'
OPTIONS (
    frame = 'CURVES',
    logical_file = '2',
    file_metadata = '{"columns":["df_file_name"]}'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.wireline_jobs.waveforms
USING DLIS
LOCATION '{{data_subdir}}/landing'
OPTIONS (
    frame = 'WAVEFORM',
    logical_file = '1',
    on_damage = 'stop',
    file_metadata = '{"columns":["df_file_name"]}'
);


-- ----------------------------------------------------------------------------
-- STEP 4: Every value there is
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.wireline_jobs.all_values
USING DLIS
LOCATION '{{data_subdir}}/landing'
OPTIONS (
    values = 'true',
    on_damage = 'stop',
    file_metadata = '{"columns":["df_file_name"]}'
);


-- ----------------------------------------------------------------------------
-- STEP 5: What the audit accepted
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.wireline_jobs.job_audit (
    well          VARCHAR,
    source_file   VARCHAR,
    logical_file  BIGINT,
    pass          VARCHAR,
    run_number    BIGINT,
    mud_density   DOUBLE,
    frame_records BIGINT,
    is_complete   BOOLEAN
) LOCATION '{{data_subdir}}/curated/job_audit';
