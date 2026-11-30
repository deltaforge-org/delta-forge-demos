-- ============================================================================
-- Sector Model Property Handover - Setup Script
-- ============================================================================
-- A partner hands over a sector model as RESQML, and RESQML is two files: an
-- .epc that says what there is, and an HDF5 that has the numbers. The catalog
-- demo, resqml-model-handover, reads the first and lists what the second is
-- needed for. This one reads the numbers.
--
-- The model is 4 layers by 6 rows by 10 columns, with a porosity, a
-- permeability, a net to gross and a facies, and the points where the wells
-- found its top. One porosity is missing, as a NaN, which in HDF5 is a number like any
-- other until somebody averages it.
--
-- The files were written with resqpy, an independent library, for a model that
-- does not exist.
--
--   1. model_parts    external, one row per object in the package
--   2. model_arrays   external, one row per array element, out of the HDF5
--   3. cell_model     DELTA, one row per cell, accepted once
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.sector_model
    COMMENT 'Sector model handover: RESQML objects and their HDF5 arrays';


-- ----------------------------------------------------------------------------
-- STEP 2: What there is, and the numbers
-- ----------------------------------------------------------------------------
-- arrays = 'true' follows every external array of every object into the HDF5
-- beside the package and reads it an element a row, with the element's place
-- along each axis. axis_0 is the layer of a cell property, axis_1 the row and
-- axis_2 the column.
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.sector_model.model_parts
USING RESQML
LOCATION '{{data_subdir}}/handover/skarvtind_sector.epc'
OPTIONS (
    file_metadata = '{"columns":["df_file_name"]}'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.sector_model.model_arrays
USING RESQML
LOCATION '{{data_subdir}}/handover/skarvtind_sector.epc'
OPTIONS (
    arrays = 'true',
    file_metadata = '{"columns":["df_file_name"]}'
);


-- ----------------------------------------------------------------------------
-- STEP 3: The cells
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.sector_model.cell_model (
    source_file   VARCHAR,
    k             BIGINT,
    j             BIGINT,
    i             BIGINT,
    poro          DOUBLE,
    permx         DOUBLE,
    ntg           DOUBLE,
    facies        BIGINT
) LOCATION '{{data_subdir}}/curated/cell_model';
