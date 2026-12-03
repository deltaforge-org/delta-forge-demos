-- ============================================================================
-- Zipped Licence Delivery - Setup Script
-- ============================================================================
-- A licensing authority publishes its map the way authorities do: one ZIP with
-- two shapefiles in a folder inside it. Nobody should have to unpack it first,
-- and four things in it decide whether a load is right:
--
--   two layers       licences and pipelines in one archive, so a layer has to
--                    be named
--   two code pages   the licences are Windows-1251 and the pipelines UTF-8, and
--                    each says so in a .cpg file of its own
--   two withdrawals  the authority marked two licences deleted in the .dbf, the
--                    way dBASE does, and their shapes are still in the .shp
--   three kinds      a plain licence, one with a producing field cut out of
--                    it, and one in two parts
--
-- The archive was written with GDAL for licences that do not exist.
--
--   1. licences         external, one row per licence in force
--   2. licence_register external, the same without the geometry
--   3. pipelines        external, the other layer
--   4. licence_map      DELTA, the map the land team keeps
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.licence_delivery
    COMMENT 'Licensing authority delivery: two shapefiles in one ZIP';


-- ----------------------------------------------------------------------------
-- STEP 2: The layers of the archive
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.licence_delivery.licences
USING SHAPEFILE
LOCATION '{{data_subdir}}/landing/2026-05-04_authority_delivery.zip'
OPTIONS (
    layer = 'licences',
    file_metadata = '{"columns":["df_file_name"]}',
    include_deleted = 'false'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.licence_delivery.licence_register
USING SHAPEFILE
LOCATION '{{data_subdir}}/landing/2026-05-04_authority_delivery.zip'
OPTIONS (
    layer = 'licences',
    include_geometry = 'false',
    include_deleted = 'false'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.licence_delivery.pipelines
USING SHAPEFILE
LOCATION '{{data_subdir}}/landing/2026-05-04_authority_delivery.zip'
OPTIONS (
    layer = 'pipelines',
    file_metadata = '{"columns":["df_file_name"]}',
    include_deleted = 'false'
);


-- ----------------------------------------------------------------------------
-- STEP 3: The land team's map
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.licence_delivery.licence_map (
    licence      VARCHAR,
    holder       VARCHAR,
    awarded      BIGINT,
    share_pct    DOUBLE,
    is_operated  BOOLEAN,
    source_file  VARCHAR
) LOCATION '{{data_subdir}}/curated/licence_map';
