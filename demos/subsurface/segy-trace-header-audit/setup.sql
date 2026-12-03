-- ============================================================================
-- Land Seismic Header Audit - Setup Script
-- ============================================================================
-- Three lines of a land vibroseis crew land on three days, as SEG-Y from the
-- field. Nobody needs the amplitudes yet. What a processing contractor needs
-- to know before accepting them is in the headers, and most of a trace header
-- is not in the twenty columns anyone puts on a map:
--
--   11 February   TS-01   20 shots of 24 channels, 480 traces
--   12 February   TS-02   20 shots, and the transfer stopped inside a trace
--   13 February   TS-03   12 shots, recorded with a 40 ms delay
--
-- The audit wants the elevations and the statics computed from them, the
-- sweep, the clock, the observer's dead channel, and whether what the reel
-- says of the line is what the traces are.
--
-- The files were written with segyio, an independent SEG-Y library, for a
-- survey that does not exist.
--
--   1. trace_headers   external, a column for every field of the trace header
--   2. reel_headers    external, the textual and binary headers, a row a value
--   3. samples         external, one row per sample, with its time
--   4. shot_qc         DELTA, one row per shot, accepted once
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.land_seismic
    COMMENT 'Land seismic field lines: every SEG-Y trace header field, audited';


-- ----------------------------------------------------------------------------
-- STEP 2: The whole trace header
-- ----------------------------------------------------------------------------
-- headers = 'all' makes a column of each of the fields the standard defines.
-- Elevations, coordinates and times have their scalars applied, so a column is
-- metres and milliseconds whatever the file was written in.
--
-- include_samples = 'false' decodes no sample: the audit reads 240 bytes a
-- trace. on_damage = 'stop' reads line TS-02 up to the trace the transfer
-- stopped in, where the default is to refuse the file and say at which byte.
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.land_seismic.trace_headers
USING SEGY
LOCATION '{{data_subdir}}/landing'
OPTIONS (
    headers = 'all',
    include_samples = 'false',
    on_damage = 'stop',
    file_metadata = '{"columns":["df_file_name","df_row_number"]}'
);


-- ----------------------------------------------------------------------------
-- STEP 3: What the reel says
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.land_seismic.reel_headers
USING SEGY
LOCATION '{{data_subdir}}/landing'
OPTIONS (
    reel = 'true',
    on_damage = 'stop',
    file_metadata = '{"columns":["df_file_name"]}',
    headers = 'common'
);


-- ----------------------------------------------------------------------------
-- STEP 4: The samples, with their times
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.land_seismic.samples
USING SEGY
LOCATION '{{data_subdir}}/landing'
OPTIONS (
    long_form = 'true',
    on_damage = 'stop',
    file_metadata = '{"columns":["df_file_name"]}',
    headers = 'common'
);


-- ----------------------------------------------------------------------------
-- STEP 5: The accepted shots
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.land_seismic.shot_qc (
    source_file     VARCHAR,
    field_record    BIGINT,
    shot_point      BIGINT,
    traces          BIGINT,
    dead_traces     BIGINT,
    shot_minute     BIGINT,
    mean_elevation  DOUBLE,
    is_complete     BOOLEAN
) LOCATION '{{data_subdir}}/curated/shot_qc';
