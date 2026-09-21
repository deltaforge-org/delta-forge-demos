-- ============================================================================
-- 3D Survey Bin Grid Audit: IOGP P6/11 - Setup Script
-- ============================================================================
-- The Hild West 3D survey is interpreted in its bin grid, and before the
-- interpretation project is built the data management team audits every copy
-- of the grid definition it holds. Three IOGP P6/11 files describe the grid:
--
--   6 July    the acquisition contractor's release     bin grid CRS first
--   20 July   the processing contractor's re-export    map CRS first, two
--                                                      nodes per record
--   21 July   a legacy copy from the 2019 archive      CRS types not stated
--
-- A P6/11 position record gives each point in two coordinate reference
-- systems at once, the bin grid (I, J) and the map (easting, northing), and
-- the standard explicitly declines to fix which comes first.
--
--   1. grid_positions  external, DISCOVER over the landing folder
--   2. bin_grid_nodes  DELTA, the curated nodes of every release
--
-- Every expected value in queries.sql was computed by compute_proofs.py, a
-- second P6/11 reader written from IOGP report 483-6 rather than from the
-- engine's.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.seismic_geodesy
    COMMENT 'Seismic bin grid definitions, read in place and curated into Delta';


-- ----------------------------------------------------------------------------
-- STEP 2: Register the landing folder with DISCOVER
-- ----------------------------------------------------------------------------
-- P6/11 shares its HC common header with P1/11 navigation; DISCOVER tells the
-- two apart by the H6 bin grid header records.
--
-- One row per POSITION. B6 bin nodes and M6 perimeter vertices share the row
-- shape, the columns that do not apply left null. Which of the two tuples in
-- a record is the bin grid is resolved from the header's CRS types, per file,
-- and `crs_resolved` records whether the file said so or the standard's
-- convention was assumed.
-- ----------------------------------------------------------------------------

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_geodesy.grid_positions;

DISCOVER {{zone_name}}.seismic_geodesy.grid_positions
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true);


-- ----------------------------------------------------------------------------
-- STEP 3: The curated bin grid nodes
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.seismic_geodesy.bin_grid_nodes (
    release       VARCHAR,
    delivered_on  VARCHAR,
    source_file   VARCHAR,
    bin_i         DOUBLE,
    bin_j         DOUBLE,
    easting       DOUBLE,
    northing      DOUBLE,
    crs_resolved  BOOLEAN
) LOCATION '{{data_subdir}}/curated/bin_grid_nodes';
