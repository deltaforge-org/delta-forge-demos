-- ============================================================================
-- Selective Intake of a Data Exchange - Setup Script
-- ============================================================================
-- A company that joins a licence round receives everybody's data, and takes of
-- each file what it needs:
--
--   logs        three LAS wells, one of them in a folder below the others
--   passes      a DLIS file with two passes that the recorder called PASS
--   cube        an SGZ cube with the trace headers of its SEG-Y
--   outlines    the licences, a shapefile and its table
--   properties  GRDECL with no grid in it, and an edit after the arrays
--
-- The files were written with lasio, dliswriter, seismic-zfp and pyshp, all of
-- them independent libraries, for licences that do not exist.
--
--   1. logs           external, recursive, header and parameters as columns
--   2. logs_here      external, recursive = 'false'
--   3. logs_bare      external, the curves and nothing else
--   4. first_pass     external, frame_copy = '0'
--   5. second_pass    external, frame_copy = '1'
--   6. cube           external, with the trace headers
--   7. cube_bare      external, include_headers = 'false'
--   8. licences       external, the outlines with their table
--   9. outlines       external, include_attributes = 'false'
--  10. properties     external, dimensions = '8,6,5', operations = 'ignore'
--  11. accepted_wells DELTA, a row a well, loaded once
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.data_exchange
    COMMENT 'A licence round data exchange, read in part: logs, passes, cube, outlines';


-- ----------------------------------------------------------------------------
-- STEP 2: Logs
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.data_exchange.logs
USING LAS
LOCATION '{{data_subdir}}/logs'
OPTIONS (
    recursive = 'true',
    include_parameters = 'true',
    well_prefix = 'w_',
    parameter_prefix = 'p_',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.data_exchange.logs_here
USING LAS
LOCATION '{{data_subdir}}/logs'
OPTIONS (
    recursive = 'false',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.data_exchange.logs_bare
USING LAS
LOCATION '{{data_subdir}}/logs'
OPTIONS (
    recursive = 'true',
    include_well_header = 'false',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);


-- ----------------------------------------------------------------------------
-- STEP 3: Two passes by one name
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.data_exchange.first_pass
USING DLIS
LOCATION '{{data_subdir}}/passes'
OPTIONS (
    frame = 'PASS',
    frame_copy = '0'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.data_exchange.second_pass
USING DLIS
LOCATION '{{data_subdir}}/passes'
OPTIONS (
    frame = 'PASS',
    frame_copy = '1'
);


-- ----------------------------------------------------------------------------
-- STEP 4: The cube and the outlines
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.data_exchange.cube
USING SGZ
LOCATION '{{data_subdir}}/cube'
OPTIONS (
    long_form = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.data_exchange.cube_bare
USING SGZ
LOCATION '{{data_subdir}}/cube'
OPTIONS (
    long_form = 'true',
    include_headers = 'false'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.data_exchange.licences
USING SHAPEFILE
LOCATION '{{data_subdir}}/outlines'
OPTIONS (include_deleted = 'false');

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.data_exchange.outlines
USING SHAPEFILE
LOCATION '{{data_subdir}}/outlines'
OPTIONS (
    include_attributes = 'false',
    include_deleted = 'false'
);


-- ----------------------------------------------------------------------------
-- STEP 5: Properties of a grid that is elsewhere
-- ----------------------------------------------------------------------------
-- The file multiplies the porosity after it has given it, so its arrays are not
-- the model's, and the default is to refuse it. operations = 'ignore' reads
-- them as they were written, and dimensions gives their cells an address.
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.data_exchange.properties
USING GRDECL
LOCATION '{{data_subdir}}/properties'
OPTIONS (
    dimensions = '8,6,5',
    operations = 'ignore',
    include_inactive = 'false'
);


-- ----------------------------------------------------------------------------
-- STEP 6: What the company takes
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.data_exchange.accepted_wells (
    source_file  VARCHAR,
    well         VARCHAR,
    field        VARCHAR,
    bht          DOUBLE,
    samples      BIGINT,
    with_gr      BIGINT
) LOCATION '{{data_subdir}}/curated/accepted_wells';
