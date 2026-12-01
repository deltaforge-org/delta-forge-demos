-- ============================================================================
-- Compressed Map Archive - Verification
-- ============================================================================
-- 20 files of one map, and one of three sheets.
--
-- Every expected value was computed by GDAL, tifffile and DuckDB from the files
-- this demo ships (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. WHAT EACH FILE SAYS OF ITSELF
-- ============================================================================
-- The code of the compression is the standard's: 5 is LZW, 8 is Deflate, 34887
-- is LERC, whatever it is compressed with again.

ASSERT ROW_COUNT = 9
ASSERT VALUE width = 120 WHERE source_file = 'grey_deflate.tif'
ASSERT VALUE height = 96 WHERE source_file = 'grey_deflate.tif'
ASSERT VALUE compression = 8 WHERE source_file = 'grey_deflate.tif'
ASSERT VALUE tile_width IS NULL WHERE source_file = 'grey_deflate.tif'
ASSERT VALUE epsg = 25832 WHERE source_file = 'grey_deflate.tif'
ASSERT VALUE width = 120 WHERE source_file = 'grey_lerc.tif'
ASSERT VALUE height = 96 WHERE source_file = 'grey_lerc.tif'
ASSERT VALUE compression = 34887 WHERE source_file = 'grey_lerc.tif'
ASSERT VALUE tile_width IS NULL WHERE source_file = 'grey_lerc.tif'
ASSERT VALUE epsg = 25832 WHERE source_file = 'grey_lerc.tif'
ASSERT VALUE width = 120 WHERE source_file = 'grey_lerc_deflate.tif'
ASSERT VALUE height = 96 WHERE source_file = 'grey_lerc_deflate.tif'
ASSERT VALUE compression = 34887 WHERE source_file = 'grey_lerc_deflate.tif'
ASSERT VALUE tile_width IS NULL WHERE source_file = 'grey_lerc_deflate.tif'
ASSERT VALUE epsg = 25832 WHERE source_file = 'grey_lerc_deflate.tif'
ASSERT VALUE width = 120 WHERE source_file = 'grey_lerc_zstd.tif'
ASSERT VALUE height = 96 WHERE source_file = 'grey_lerc_zstd.tif'
ASSERT VALUE compression = 34887 WHERE source_file = 'grey_lerc_zstd.tif'
ASSERT VALUE tile_width IS NULL WHERE source_file = 'grey_lerc_zstd.tif'
ASSERT VALUE epsg = 25832 WHERE source_file = 'grey_lerc_zstd.tif'
ASSERT VALUE width = 120 WHERE source_file = 'grey_lzma.tif'
ASSERT VALUE height = 96 WHERE source_file = 'grey_lzma.tif'
ASSERT VALUE compression = 34925 WHERE source_file = 'grey_lzma.tif'
ASSERT VALUE tile_width IS NULL WHERE source_file = 'grey_lzma.tif'
ASSERT VALUE epsg = 25832 WHERE source_file = 'grey_lzma.tif'
ASSERT VALUE width = 120 WHERE source_file = 'grey_lzw.tif'
ASSERT VALUE height = 96 WHERE source_file = 'grey_lzw.tif'
ASSERT VALUE compression = 5 WHERE source_file = 'grey_lzw.tif'
ASSERT VALUE tile_width IS NULL WHERE source_file = 'grey_lzw.tif'
ASSERT VALUE epsg = 25832 WHERE source_file = 'grey_lzw.tif'
ASSERT VALUE width = 120 WHERE source_file = 'grey_packbits.tif'
ASSERT VALUE height = 96 WHERE source_file = 'grey_packbits.tif'
ASSERT VALUE compression = 32773 WHERE source_file = 'grey_packbits.tif'
ASSERT VALUE tile_width IS NULL WHERE source_file = 'grey_packbits.tif'
ASSERT VALUE epsg = 25832 WHERE source_file = 'grey_packbits.tif'
ASSERT VALUE width = 120 WHERE source_file = 'grey_tiled_predicted.tif'
ASSERT VALUE height = 96 WHERE source_file = 'grey_tiled_predicted.tif'
ASSERT VALUE compression = 8 WHERE source_file = 'grey_tiled_predicted.tif'
ASSERT VALUE tile_width = 32.0 WHERE source_file = 'grey_tiled_predicted.tif'
ASSERT VALUE epsg = 25832 WHERE source_file = 'grey_tiled_predicted.tif'
ASSERT VALUE width = 120 WHERE source_file = 'grey_zstd.tif'
ASSERT VALUE height = 96 WHERE source_file = 'grey_zstd.tif'
ASSERT VALUE compression = 50000 WHERE source_file = 'grey_zstd.tif'
ASSERT VALUE tile_width IS NULL WHERE source_file = 'grey_zstd.tif'
ASSERT VALUE epsg = 25832 WHERE source_file = 'grey_zstd.tif'
SELECT df_file_name                                                                     AS source_file,
       width,
       height,
       compression,
       tile_width,
       epsg
FROM {{zone_name}}.map_archive.images
WHERE df_file_name <> 'grey_none.tif'
ORDER BY df_file_name;


-- ============================================================================
-- 2. TEN COPIES OF ONE MAP
-- ============================================================================

ASSERT ROW_COUNT = 10
ASSERT VALUE pixels = 11520 WHERE source_file = 'grey_deflate.tif'
ASSERT VALUE total = 1434556 WHERE source_file = 'grey_deflate.tif'
ASSERT VALUE darkest = 50 WHERE source_file = 'grey_deflate.tif'
ASSERT VALUE brightest = 195 WHERE source_file = 'grey_deflate.tif'
ASSERT VALUE pixels = 11520 WHERE source_file = 'grey_lerc.tif'
ASSERT VALUE total = 1434556 WHERE source_file = 'grey_lerc.tif'
ASSERT VALUE darkest = 50 WHERE source_file = 'grey_lerc.tif'
ASSERT VALUE brightest = 195 WHERE source_file = 'grey_lerc.tif'
ASSERT VALUE pixels = 11520 WHERE source_file = 'grey_lerc_deflate.tif'
ASSERT VALUE total = 1434556 WHERE source_file = 'grey_lerc_deflate.tif'
ASSERT VALUE darkest = 50 WHERE source_file = 'grey_lerc_deflate.tif'
ASSERT VALUE brightest = 195 WHERE source_file = 'grey_lerc_deflate.tif'
ASSERT VALUE pixels = 11520 WHERE source_file = 'grey_lerc_zstd.tif'
ASSERT VALUE total = 1434556 WHERE source_file = 'grey_lerc_zstd.tif'
ASSERT VALUE darkest = 50 WHERE source_file = 'grey_lerc_zstd.tif'
ASSERT VALUE brightest = 195 WHERE source_file = 'grey_lerc_zstd.tif'
ASSERT VALUE pixels = 11520 WHERE source_file = 'grey_lzma.tif'
ASSERT VALUE total = 1434556 WHERE source_file = 'grey_lzma.tif'
ASSERT VALUE darkest = 50 WHERE source_file = 'grey_lzma.tif'
ASSERT VALUE brightest = 195 WHERE source_file = 'grey_lzma.tif'
ASSERT VALUE pixels = 11520 WHERE source_file = 'grey_lzw.tif'
ASSERT VALUE total = 1434556 WHERE source_file = 'grey_lzw.tif'
ASSERT VALUE darkest = 50 WHERE source_file = 'grey_lzw.tif'
ASSERT VALUE brightest = 195 WHERE source_file = 'grey_lzw.tif'
ASSERT VALUE pixels = 11520 WHERE source_file = 'grey_none.tif'
ASSERT VALUE total = 1434556 WHERE source_file = 'grey_none.tif'
ASSERT VALUE darkest = 50 WHERE source_file = 'grey_none.tif'
ASSERT VALUE brightest = 195 WHERE source_file = 'grey_none.tif'
ASSERT VALUE pixels = 11520 WHERE source_file = 'grey_packbits.tif'
ASSERT VALUE total = 1434556 WHERE source_file = 'grey_packbits.tif'
ASSERT VALUE darkest = 50 WHERE source_file = 'grey_packbits.tif'
ASSERT VALUE brightest = 195 WHERE source_file = 'grey_packbits.tif'
ASSERT VALUE pixels = 11520 WHERE source_file = 'grey_tiled_predicted.tif'
ASSERT VALUE total = 1434556 WHERE source_file = 'grey_tiled_predicted.tif'
ASSERT VALUE darkest = 50 WHERE source_file = 'grey_tiled_predicted.tif'
ASSERT VALUE brightest = 195 WHERE source_file = 'grey_tiled_predicted.tif'
ASSERT VALUE pixels = 11520 WHERE source_file = 'grey_zstd.tif'
ASSERT VALUE total = 1434556 WHERE source_file = 'grey_zstd.tif'
ASSERT VALUE darkest = 50 WHERE source_file = 'grey_zstd.tif'
ASSERT VALUE brightest = 195 WHERE source_file = 'grey_zstd.tif'
SELECT df_file_name                                                                     AS source_file,
       COUNT(*)                                                                         AS pixels,
       CAST(SUM(band_1) AS BIGINT)                                                      AS total,
       CAST(MIN(band_1) AS BIGINT)                                                      AS darkest,
       CAST(MAX(band_1) AS BIGINT)                                                      AS brightest
FROM {{zone_name}}.map_archive.lossless
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 3. EVERY PIXEL AGAINST THE ONE WITH NO COMPRESSION
-- ============================================================================
-- Nine times 11520 pixels, and not one that differs, in strips or in tiles.

ASSERT ROW_COUNT = 9
ASSERT VALUE compared = 11520 WHERE source_file = 'grey_deflate.tif'
ASSERT VALUE differing = 0 WHERE source_file = 'grey_deflate.tif'
ASSERT VALUE elsewhere = 0 WHERE source_file = 'grey_deflate.tif'
ASSERT VALUE compared = 11520 WHERE source_file = 'grey_lerc.tif'
ASSERT VALUE differing = 0 WHERE source_file = 'grey_lerc.tif'
ASSERT VALUE elsewhere = 0 WHERE source_file = 'grey_lerc.tif'
ASSERT VALUE compared = 11520 WHERE source_file = 'grey_lerc_deflate.tif'
ASSERT VALUE differing = 0 WHERE source_file = 'grey_lerc_deflate.tif'
ASSERT VALUE elsewhere = 0 WHERE source_file = 'grey_lerc_deflate.tif'
ASSERT VALUE compared = 11520 WHERE source_file = 'grey_lerc_zstd.tif'
ASSERT VALUE differing = 0 WHERE source_file = 'grey_lerc_zstd.tif'
ASSERT VALUE elsewhere = 0 WHERE source_file = 'grey_lerc_zstd.tif'
ASSERT VALUE compared = 11520 WHERE source_file = 'grey_lzma.tif'
ASSERT VALUE differing = 0 WHERE source_file = 'grey_lzma.tif'
ASSERT VALUE elsewhere = 0 WHERE source_file = 'grey_lzma.tif'
ASSERT VALUE compared = 11520 WHERE source_file = 'grey_lzw.tif'
ASSERT VALUE differing = 0 WHERE source_file = 'grey_lzw.tif'
ASSERT VALUE elsewhere = 0 WHERE source_file = 'grey_lzw.tif'
ASSERT VALUE compared = 11520 WHERE source_file = 'grey_packbits.tif'
ASSERT VALUE differing = 0 WHERE source_file = 'grey_packbits.tif'
ASSERT VALUE elsewhere = 0 WHERE source_file = 'grey_packbits.tif'
ASSERT VALUE compared = 11520 WHERE source_file = 'grey_tiled_predicted.tif'
ASSERT VALUE differing = 0 WHERE source_file = 'grey_tiled_predicted.tif'
ASSERT VALUE elsewhere = 0 WHERE source_file = 'grey_tiled_predicted.tif'
ASSERT VALUE compared = 11520 WHERE source_file = 'grey_zstd.tif'
ASSERT VALUE differing = 0 WHERE source_file = 'grey_zstd.tif'
ASSERT VALUE elsewhere = 0 WHERE source_file = 'grey_zstd.tif'
SELECT c.df_file_name                                                                   AS source_file,
       COUNT(*)                                                                         AS compared,
       COUNT(*) FILTER (WHERE c.band_1 IS DISTINCT FROM r.band_1)                       AS differing,
       COUNT(*) FILTER (WHERE (c.x IS DISTINCT FROM r.x) OR (c.y IS DISTINCT FROM r.y)) AS elsewhere
FROM {{zone_name}}.map_archive.lossless c
JOIN {{zone_name}}.map_archive.lossless r
  ON r.pixel_row = c.pixel_row
 AND r.pixel_column = c.pixel_column
 AND r.df_file_name = 'grey_none.tif'
WHERE c.df_file_name <> 'grey_none.tif'
GROUP BY c.df_file_name
ORDER BY c.df_file_name;


-- ============================================================================
-- 4. WHERE A PIXEL IS
-- ============================================================================
-- Pixels of five metres from 570000 east and 6720000 north. The place of one is
-- its middle.

ASSERT ROW_COUNT = 4
ASSERT RESULT SET INCLUDES (0, 0, 570002.5, 6719997.5, 110),
    (0, 119, 570597.5, 6719997.5, 149),
    (48, 60, 570302.5, 6719757.5, 144),
    (95, 119, 570597.5, 6719522.5, 159)
SELECT pixel_row,
       pixel_column,
       x,
       y,
       CAST(band_1 AS BIGINT)                                                           AS grey
FROM {{zone_name}}.map_archive.lossless
WHERE df_file_name = 'grey_lerc_zstd.tif'
  AND (pixel_row, pixel_column) IN ((0, 0), (0, 119), (48, 60), (95, 119))
ORDER BY pixel_row, pixel_column;


-- ============================================================================
-- 5. AN ERROR THAT HAS A BOUND
-- ============================================================================
-- LERC is told how far it may be off, and it is not farther than that.

ASSERT ROW_COUNT = 4
ASSERT VALUE compared = 11520 WHERE source_file = 'depth_exact.tif'
ASSERT VALUE worst = 0.0 WHERE source_file = 'depth_exact.tif'
ASSERT VALUE mean_error = 0.0 WHERE source_file = 'depth_exact.tif'
ASSERT VALUE mean_depth = -129.3957 WHERE source_file = 'depth_exact.tif'
ASSERT VALUE compared = 11520 WHERE source_file = 'depth_lerc_0_01.tif'
ASSERT VALUE worst = 0.01 WHERE source_file = 'depth_lerc_0_01.tif'
ASSERT VALUE mean_error = 0.00485 WHERE source_file = 'depth_lerc_0_01.tif'
ASSERT VALUE mean_depth = -129.3956 WHERE source_file = 'depth_lerc_0_01.tif'
ASSERT VALUE compared = 11520 WHERE source_file = 'depth_lerc_0_5.tif'
ASSERT VALUE worst = 0.5 WHERE source_file = 'depth_lerc_0_5.tif'
ASSERT VALUE mean_error = 0.24415 WHERE source_file = 'depth_lerc_0_5.tif'
ASSERT VALUE mean_depth = -129.3913 WHERE source_file = 'depth_lerc_0_5.tif'
ASSERT VALUE compared = 11520 WHERE source_file = 'depth_lerc_4_0.tif'
ASSERT VALUE worst = 3.9995 WHERE source_file = 'depth_lerc_4_0.tif'
ASSERT VALUE mean_error = 1.95468 WHERE source_file = 'depth_lerc_4_0.tif'
ASSERT VALUE mean_depth = -129.4283 WHERE source_file = 'depth_lerc_4_0.tif'
SELECT c.df_file_name                                                                   AS source_file,
       COUNT(*)                                                                         AS compared,
       ROUND(MAX(ABS(CAST(c.band_1 AS DOUBLE) - CAST(r.band_1 AS DOUBLE))), 4)          AS worst,
       ROUND(AVG(ABS(CAST(c.band_1 AS DOUBLE) - CAST(r.band_1 AS DOUBLE))), 5)          AS mean_error,
       ROUND(AVG(CAST(c.band_1 AS DOUBLE)), 4)                                          AS mean_depth
FROM {{zone_name}}.map_archive.bounded c
JOIN {{zone_name}}.map_archive.bounded r
  ON r.pixel_row = c.pixel_row
 AND r.pixel_column = c.pixel_column
 AND r.df_file_name = 'depth_exact.tif'
GROUP BY c.df_file_name
ORDER BY c.df_file_name;


-- ============================================================================
-- 6. A PHOTOGRAPH, WHICH HAS NO BOUND
-- ============================================================================
-- JPEG at a quality of 90, against the map it was made from.

ASSERT ROW_COUNT = 1
ASSERT VALUE compared = 11520
ASSERT VALUE off_by_more_than_4 = 0
ASSERT VALUE worst = 2
ASSERT VALUE mean_grey = 124.54
SELECT COUNT(*)                                                                         AS compared,
       COUNT(*) FILTER (WHERE ABS(CAST(p.band_1 AS INTEGER) - CAST(r.band_1 AS INTEGER)) > 4) AS off_by_more_than_4,
       MAX(ABS(CAST(p.band_1 AS INTEGER) - CAST(r.band_1 AS INTEGER)))                  AS worst,
       ROUND(AVG(CAST(p.band_1 AS DOUBLE)), 2)                                          AS mean_grey
FROM {{zone_name}}.map_archive.photograph p
JOIN {{zone_name}}.map_archive.lossless r
  ON r.pixel_row = p.pixel_row
 AND r.pixel_column = p.pixel_column
 AND r.df_file_name = 'grey_none.tif';


-- ============================================================================
-- 7. A DRAWING, AND FIVE WAYS OF SENDING IT
-- ============================================================================
-- One bit a pixel. Three of the five are what a fax machine sends.

ASSERT ROW_COUNT = 5
ASSERT VALUE pixels = 11520 WHERE source_file = 'ink_ccittfax3.tif'
ASSERT VALUE ink = 1339 WHERE source_file = 'ink_ccittfax3.tif'
ASSERT VALUE differing = 0 WHERE source_file = 'ink_ccittfax3.tif'
ASSERT VALUE pixels = 11520 WHERE source_file = 'ink_ccittfax4.tif'
ASSERT VALUE ink = 1339 WHERE source_file = 'ink_ccittfax4.tif'
ASSERT VALUE differing = 0 WHERE source_file = 'ink_ccittfax4.tif'
ASSERT VALUE pixels = 11520 WHERE source_file = 'ink_ccittrle.tif'
ASSERT VALUE ink = 1339 WHERE source_file = 'ink_ccittrle.tif'
ASSERT VALUE differing = 0 WHERE source_file = 'ink_ccittrle.tif'
ASSERT VALUE pixels = 11520 WHERE source_file = 'ink_none.tif'
ASSERT VALUE ink = 1339 WHERE source_file = 'ink_none.tif'
ASSERT VALUE differing = 0 WHERE source_file = 'ink_none.tif'
ASSERT VALUE pixels = 11520 WHERE source_file = 'ink_packbits.tif'
ASSERT VALUE ink = 1339 WHERE source_file = 'ink_packbits.tif'
ASSERT VALUE differing = 0 WHERE source_file = 'ink_packbits.tif'
SELECT d.df_file_name                                                                   AS source_file,
       COUNT(*)                                                                         AS pixels,
       CAST(SUM(d.band_1) AS BIGINT)                                                    AS ink,
       COUNT(*) FILTER (WHERE d.band_1 IS DISTINCT FROM r.band_1)                       AS differing
FROM {{zone_name}}.map_archive.drawings d
JOIN {{zone_name}}.map_archive.drawings r
  ON r.pixel_row = d.pixel_row
 AND r.pixel_column = d.pixel_column
 AND r.df_file_name = 'ink_none.tif'
GROUP BY d.df_file_name
ORDER BY d.df_file_name;


-- ============================================================================
-- 8. THE ROAD IN THE DRAWING
-- ============================================================================
-- Where it crosses four rows that have no grid line, in the group 4 fax.

ASSERT ROW_COUNT = 4
ASSERT VALUE ink = 7 WHERE pixel_row = 10
ASSERT VALUE road_from = 27 WHERE pixel_row = 10
ASSERT VALUE road_to = 29 WHERE pixel_row = 10
ASSERT VALUE ink = 7 WHERE pixel_row = 30
ASSERT VALUE road_from = 43 WHERE pixel_row = 30
ASSERT VALUE road_to = 45 WHERE pixel_row = 30
ASSERT VALUE ink = 6 WHERE pixel_row = 50
ASSERT VALUE road_from = 59 WHERE pixel_row = 50
ASSERT VALUE road_to = 61 WHERE pixel_row = 50
ASSERT VALUE ink = 7 WHERE pixel_row = 70
ASSERT VALUE road_from = 75 WHERE pixel_row = 70
ASSERT VALUE road_to = 77 WHERE pixel_row = 70
SELECT pixel_row,
       COUNT(*)                                                                         AS ink,
       MIN(pixel_column) FILTER (WHERE pixel_column % 30 <> 0)                          AS road_from,
       MAX(pixel_column) FILTER (WHERE pixel_column % 30 <> 0)                          AS road_to
FROM {{zone_name}}.map_archive.drawings
WHERE df_file_name = 'ink_ccittfax4.tif'
  AND band_1 = 1
  AND pixel_row IN (10, 30, 50, 70)
GROUP BY pixel_row
ORDER BY pixel_row;


-- ============================================================================
-- 9. THREE SHEETS IN A FILE
-- ============================================================================
-- Each of its own size, and each compressed its own way.

ASSERT ROW_COUNT = 3
ASSERT VALUE pixels = 2400 WHERE directory_index = 0
ASSERT VALUE height = 40 WHERE directory_index = 0
ASSERT VALUE width = 60 WHERE directory_index = 0
ASSERT VALUE total = 59400 WHERE directory_index = 0
ASSERT VALUE pixels = 1500 WHERE directory_index = 1
ASSERT VALUE height = 30 WHERE directory_index = 1
ASSERT VALUE width = 50 WHERE directory_index = 1
ASSERT VALUE total = 111750 WHERE directory_index = 1
ASSERT VALUE pixels = 480 WHERE directory_index = 2
ASSERT VALUE height = 20 WHERE directory_index = 2
ASSERT VALUE width = 24 WHERE directory_index = 2
ASSERT VALUE total = 60000 WHERE directory_index = 2
SELECT directory_index,
       COUNT(*)                                                                         AS pixels,
       MAX(pixel_row) + 1                                                               AS height,
       MAX(pixel_column) + 1                                                            AS width,
       CAST(SUM(band_1) AS BIGINT)                                                      AS total
FROM {{zone_name}}.map_archive.sheets
GROUP BY directory_index
ORDER BY directory_index;


-- ============================================================================
-- 10. ONE SHEET OF THEM
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE pixels = 1500
ASSERT VALUE sheet = 1
ASSERT VALUE total = 111750
ASSERT VALUE differing = 0
SELECT COUNT(*)                                                                         AS pixels,
       MIN(s.directory_index)                                                           AS sheet,
       CAST(SUM(s.band_1) AS BIGINT)                                                    AS total,
       COUNT(*) FILTER (WHERE s.band_1 IS DISTINCT FROM a.band_1)                       AS differing
FROM {{zone_name}}.map_archive.second s
JOIN {{zone_name}}.map_archive.sheets a
  ON a.directory_index = s.directory_index
 AND a.pixel_row = s.pixel_row
 AND a.pixel_column = s.pixel_column;


-- ============================================================================
-- 11. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.map_archive.audited
SELECT l.df_file_name                                                                   AS source_file,
       COUNT(*)                                                                         AS pixels,
       CAST(SUM(l.band_1) AS BIGINT)                                                    AS total
FROM {{zone_name}}.map_archive.lossless l
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.map_archive.audited a
    WHERE a.source_file = l.df_file_name
)
GROUP BY l.df_file_name;


-- ============================================================================
-- 12. LOADER: THE SAME RUN AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.map_archive.audited
SELECT l.df_file_name                                                                   AS source_file,
       COUNT(*)                                                                         AS pixels,
       CAST(SUM(l.band_1) AS BIGINT)                                                    AS total
FROM {{zone_name}}.map_archive.lossless l
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.map_archive.audited a
    WHERE a.source_file = l.df_file_name
)
GROUP BY l.df_file_name;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE files = 10
ASSERT VALUE pixels = 115200
ASSERT VALUE different_maps = 1
ASSERT VALUE total = 1434556
SELECT COUNT(*)                                                                         AS files,
       CAST(SUM(pixels) AS BIGINT)                                                      AS pixels,
       COUNT(DISTINCT total)                                                            AS different_maps,
       MAX(total)                                                                       AS total
FROM {{zone_name}}.map_archive.audited;
