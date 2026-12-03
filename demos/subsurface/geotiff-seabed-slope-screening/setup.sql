-- ============================================================================
-- Seabed Slope Screening - Setup Script
-- ============================================================================
-- An export cable is to cross a survey area, and where the seabed is steeper
-- than five degrees it cannot be laid. The bathymetry arrives as four GeoTIFF
-- tiles and a backscatter mosaic over one of them, and no two of the tiles are
-- stored the same way, because they came off two vessels and through three
-- packages:
--
--   nw   float32, deflate with the floating point predictor, 32 x 32 tiles
--   ne   int16 centimetres above a 400 m datum, LZW with the difference
--        predictor, strips
--   sw   float32, Zstandard, one 64 x 64 tile, a corner nobody surveyed
--   se   float32, uncompressed, BigTIFF
--
-- 16384 soundings of 25 m. This demo is about the values. The other GeoTIFF
-- demo, geotiff-raster-catalog, reads tag directories and no pixel.
--
-- The files were written with GDAL for a seabed that does not exist.
--
--   1. soundings     external, one row per pixel with its coordinate
--   2. backscatter   external, one row per pixel of three bands
--   3. tile_index    external, one row per image directory
--   4. steep_cells   DELTA, the cells a cable cannot cross
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.cable_route
    COMMENT 'Export cable route: bathymetry and backscatter GeoTIFF, pixel by pixel';


-- ----------------------------------------------------------------------------
-- STEP 2: The soundings
-- ----------------------------------------------------------------------------
-- pixels = 'true' reads the raster rather than its tags: a row a pixel, with
-- the coordinate of its centre worked out from the file's own tie point and
-- pixel scale. A pixel that holds the file's no-data value is a null band, in
-- float and in int16 alike.
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.cable_route.soundings
USING GEOTIFF
LOCATION '{{data_subdir}}/landing'
OPTIONS (
    pixels = 'true',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.cable_route.backscatter
USING GEOTIFF
LOCATION '{{data_subdir}}/backscatter'
OPTIONS (
    pixels = 'true',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.cable_route.tile_index
USING GEOTIFF
LOCATION '{{data_subdir}}/landing'
OPTIONS (
    file_metadata = '{"columns":["df_file_name"]}'
);


-- ----------------------------------------------------------------------------
-- STEP 3: Where the cable cannot go
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.cable_route.steep_cells (
    source_file  VARCHAR,
    easting      DOUBLE,
    northing     DOUBLE,
    depth_m      DOUBLE,
    slope_deg    DOUBLE
) LOCATION '{{data_subdir}}/curated/steep_cells';
