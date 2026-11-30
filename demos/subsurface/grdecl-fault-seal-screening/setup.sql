-- ============================================================================
-- Fault Seal Screening - Setup Script
-- ============================================================================
-- A fault block has two sands with a shale between them, and whether the fault
-- leaks depends on what it has put against what. That is in the geometry of
-- the grid and nowhere else: the properties are the same on both sides.
--
--   1. cells         external, one row per cell with its eight corners
--   2. fault_pairs   DELTA, the cells the fault has put face to face
--
-- The grid is corner-point GRDECL: COORD has a line for each corner of the
-- grid seen from above, ZCORN a depth for each corner of each cell, and where
-- a cell is comes out of the two together. 12 columns by 8 rows by 3 layers of
-- 100 m, dipping to the east, with a fault after the sixth column that drops
-- what is east of it by 14 m, which is the thickness of the upper sand and the
-- shale.
--
-- The file was written with xtgeo, an independent library, for a model that
-- does not exist.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.fault_seal
    COMMENT 'Fault seal screening: corner-point geometry out of GRDECL';


-- ----------------------------------------------------------------------------
-- STEP 2: The cells and where they are
-- ----------------------------------------------------------------------------
-- corners = 'true' adds corner_x, corner_y and corner_z, of eight values each:
-- the four of the top and then the four of the bottom, I fastest and then J.
-- include_inactive keeps the cells ACTNUM switches off, because a fault does
-- not care whether a cell is active.
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.fault_seal.cells
USING GRDECL
LOCATION '{{data_subdir}}/model'
OPTIONS (
    corners = 'true',
    include_inactive = 'true',
    file_metadata = '{"columns":["df_file_name"]}'
);


-- ----------------------------------------------------------------------------
-- STEP 3: What the fault has put against what
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.fault_seal.fault_pairs (
    source_file   VARCHAR,
    row_j         BIGINT,
    west_layer    BIGINT,
    east_layer    BIGINT,
    overlap_m     DOUBLE,
    is_leak       BOOLEAN
) LOCATION '{{data_subdir}}/curated/fault_pairs';
