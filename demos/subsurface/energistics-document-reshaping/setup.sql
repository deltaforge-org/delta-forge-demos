-- ============================================================================
-- Documents of Another Shape - Setup Script
-- ============================================================================
-- WITSML, PRODML and GeoJSON are read by profiles that know where the rows of
-- an ordinary document are. Four documents here are not ordinary:
--
--   tubulars       three bottom hole assemblies of parts, and the profile has
--                  a row an assembly
--   mudlogs        twelve intervals with up to three rocks in each
--   tests          ten well tests two levels down in a vendor's envelope
--   installations  nine features inside what a web service put around them
--
-- What a row is can be said: explode_paths makes rows of the parts of a thing,
-- row_xpath and root_path say where the things are, and opaque_paths keeps a
-- part whole, as the text it is.
--
--   1. assemblies        external, as the profile has it
--   2. parts             external, explode_paths = '//tubularComponent'
--   3. parts_alone       external, row_xpath = '//tubularComponent'
--   4. intervals         external, as the profile has it
--   5. intervals_whole   external, opaque_paths = '//lithology'
--   6. rocks             external, explode_paths = '//lithology'
--   7. well_tests        external, row_xpath = '//testResult'
--   8. installations     external, root_path = '$.payload.features'
--   9. assembly_weights  DELTA, one row per assembly, loaded once
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.document_shapes
    COMMENT 'WITSML, PRODML and GeoJSON documents read by saying where the rows are';


-- ----------------------------------------------------------------------------
-- STEP 2: Assemblies and their parts
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.document_shapes.assemblies
USING WITSML
LOCATION '{{data_subdir}}/tubulars'
OPTIONS (
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.document_shapes.parts
USING WITSML
LOCATION '{{data_subdir}}/tubulars'
OPTIONS (
    explode_paths = '//tubularComponent',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.document_shapes.parts_alone
USING WITSML
LOCATION '{{data_subdir}}/tubulars'
OPTIONS (
    row_xpath = '//tubularComponent',
    blank_undefined = 'true'
);


-- ----------------------------------------------------------------------------
-- STEP 3: A mud log and its rocks
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.document_shapes.intervals
USING WITSML
LOCATION '{{data_subdir}}/mudlogs'
OPTIONS (blank_undefined = 'true');

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.document_shapes.intervals_whole
USING WITSML
LOCATION '{{data_subdir}}/mudlogs'
OPTIONS (
    opaque_paths = '//lithology',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.document_shapes.rocks
USING WITSML
LOCATION '{{data_subdir}}/mudlogs'
OPTIONS (
    explode_paths = '//lithology',
    blank_undefined = 'true'
);


-- ----------------------------------------------------------------------------
-- STEP 4: Somebody else's envelope
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.document_shapes.well_tests
USING PRODML
LOCATION '{{data_subdir}}/tests'
OPTIONS (
    row_xpath = '//testResult'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.document_shapes.installations
USING GEOJSON
LOCATION '{{data_subdir}}/installations'
OPTIONS (
    root_path = '$.payload.features',
    explode_paths = '$.payload.features'
);


-- ----------------------------------------------------------------------------
-- STEP 5: What is kept
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.document_shapes.assembly_weights (
    source_file  VARCHAR,
    well         VARCHAR,
    parts        BIGINT,
    metres       DOUBLE,
    tonnes       DOUBLE
) LOCATION '{{data_subdir}}/curated/assembly_weights';
