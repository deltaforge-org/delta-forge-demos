-- ============================================================================
-- Seismic Attribute Channel QC - Setup Script
-- ============================================================================
-- A processing contractor delivers a stack to OSDU as one VDS, and one VDS is
-- three volumes over the same geometry: the amplitudes, the fold behind every
-- one of them, and a flag for each trace that says whether there is one. A
-- reader that opens the file and reads a volume has read the first, and has
-- not been told there are two more.
--
--   2 July   the stack     24 inlines by 30 crosslines of 50 samples, three
--                          channels, with a hole where a platform stands
--   3 July   the gathers   a corner of the survey before stack, four offsets
--                          at every place
--
-- What the QC asks is whether the three channels tell one story: no fold and
-- no amplitude wherever the flag says there is no trace, and all of both
-- wherever it says there is.
--
-- The files were written with OpenVDS, the format's reference implementation,
-- for a survey that does not exist.
--
--   1. amplitudes   external, channel 0, one row per sample
--   2. fold         external, channel 1, one row per sample
--   3. live_flags   external, channel 2, one value per trace
--   4. gathers      external, the prestack volume, one row per trace
--   5. trace_qc     DELTA, one row per trace, accepted once
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.attribute_qc
    COMMENT 'OSDU stack delivery: the channels of a VDS against each other';


-- ----------------------------------------------------------------------------
-- STEP 2: The three channels
-- ----------------------------------------------------------------------------
-- channel counts from 0. The fold is eight bits where the amplitude is float,
-- and the flag is not a sample at all but one value for each trace.
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.attribute_qc.amplitudes
USING VDS
LOCATION '{{data_subdir}}/stack'
OPTIONS (
    channel = '0',
    long_form = 'true',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.attribute_qc.fold
USING VDS
LOCATION '{{data_subdir}}/stack'
OPTIONS (
    channel = '1',
    long_form = 'true',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.attribute_qc.live_flags
USING VDS
LOCATION '{{data_subdir}}/stack'
OPTIONS (
    channel = '2',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);


-- ----------------------------------------------------------------------------
-- STEP 3: The gathers
-- ----------------------------------------------------------------------------
-- A volume of four axes. The one that is neither a line nor time is axis_1.
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.attribute_qc.gathers
USING VDS
LOCATION '{{data_subdir}}/gathers'
OPTIONS (
    long_form = 'true',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);


-- ----------------------------------------------------------------------------
-- STEP 4: The accepted traces
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.attribute_qc.trace_qc (
    source_file   VARCHAR,
    inline_no     BIGINT,
    crossline_no  BIGINT,
    live_samples  BIGINT,
    mean_fold     DOUBLE,
    is_live       BOOLEAN
) LOCATION '{{data_subdir}}/curated/trace_qc';
