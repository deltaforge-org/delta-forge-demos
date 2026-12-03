-- ============================================================================
-- Compressed Map Archive - Setup Script
-- ============================================================================
-- A survey department takes over an archive of scanned maps that thirty years
-- of software has written, each of them with the compression it had:
--
--   lossless    one grey map ten times, from no compression to LERC in ZSTD
--   bounded     a depth grid, exact and with LERC at three errors
--   photograph  the grey map as JPEG
--   drawings    an ink drawing of one bit a pixel, five times, three as fax
--   sheets      three sheets of different sizes in one file
--
-- Whether they are the maps they should be is a question of every pixel: 11520
-- in each, and a join of a copy with the reference on its row and column.
--
-- The files were written with GDAL and tifffile, independent libraries, for a
-- map that does not exist.
--
--   1. images      external, one row per image, what each says of itself
--   2. lossless, bounded, photograph, drawings   external, a row a pixel
--   3. sheets      external, directory = 'all', every sheet of the file
--   4. second      external, directory = '1', one of them
--   5. audited     DELTA, what the audit found of each file, once
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.map_archive
    COMMENT 'Scanned maps in every TIFF compression, audited pixel by pixel';


-- ----------------------------------------------------------------------------
-- STEP 2: What each file says of itself
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.map_archive.images
USING GEOTIFF
LOCATION '{{data_subdir}}/lossless'
OPTIONS (
    file_metadata = '{"columns":["df_file_name"]}'
);


-- ----------------------------------------------------------------------------
-- STEP 3: The pixels
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.map_archive.lossless
USING GEOTIFF
LOCATION '{{data_subdir}}/lossless'
OPTIONS (
    pixels = 'true',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.map_archive.bounded
USING GEOTIFF
LOCATION '{{data_subdir}}/bounded'
OPTIONS (
    pixels = 'true',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.map_archive.photograph
USING GEOTIFF
LOCATION '{{data_subdir}}/photograph'
OPTIONS (
    pixels = 'true',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.map_archive.drawings
USING GEOTIFF
LOCATION '{{data_subdir}}/drawings'
OPTIONS (
    pixels = 'true',
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);


-- ----------------------------------------------------------------------------
-- STEP 4: Several sheets in a file
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.map_archive.sheets
USING GEOTIFF
LOCATION '{{data_subdir}}/sheets'
OPTIONS (
    pixels = 'true',
    directory = 'all',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.map_archive.second
USING GEOTIFF
LOCATION '{{data_subdir}}/sheets'
OPTIONS (
    pixels = 'true',
    directory = '1',
    blank_undefined = 'true'
);


-- ----------------------------------------------------------------------------
-- STEP 5: What the audit keeps
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.map_archive.audited (
    source_file  VARCHAR,
    pixels       BIGINT,
    total        BIGINT
) LOCATION '{{data_subdir}}/curated/audited';
