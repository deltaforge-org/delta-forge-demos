-- ============================================================================
-- Seabed Slope Screening - Verification
-- ============================================================================
-- Four tiles of 64 x 64, 16384 soundings, 16320 of them live.
--
-- Every expected value was computed by GDAL and DuckDB from the files this
-- demo ships (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. FOUR WAYS OF STORING A RASTER
-- ============================================================================
-- The same 4096 pixels each, whatever they were compressed with. The corner
-- of the south west tile that nobody surveyed is 64 nulls.

ASSERT ROW_COUNT = 4
ASSERT VALUE pixels = 4096 WHERE df_file_name = '2026-05-18_seabed_nw.tif'
ASSERT VALUE live = 4096 WHERE df_file_name = '2026-05-18_seabed_nw.tif'
ASSERT VALUE lowest = -355.84 WHERE df_file_name = '2026-05-18_seabed_nw.tif'
ASSERT VALUE highest = -310.01 WHERE df_file_name = '2026-05-18_seabed_nw.tif'
ASSERT VALUE lowest = 3925 WHERE df_file_name = '2026-05-18_seabed_ne.tif'
ASSERT VALUE highest = 6760 WHERE df_file_name = '2026-05-18_seabed_ne.tif'
ASSERT VALUE live = 4032 WHERE df_file_name = '2026-05-18_seabed_sw.tif'
ASSERT VALUE lowest = -346.66 WHERE df_file_name = '2026-05-18_seabed_sw.tif'
ASSERT VALUE lowest = -382.04 WHERE df_file_name = '2026-05-18_seabed_se.tif'
ASSERT VALUE highest = -339.93 WHERE df_file_name = '2026-05-18_seabed_se.tif'
SELECT df_file_name,
       COUNT(*)                                      AS pixels,
       COUNT(band_1)                                 AS live,
       ROUND(MIN(CAST(band_1 AS DOUBLE)), 2)         AS lowest,
       ROUND(MAX(CAST(band_1 AS DOUBLE)), 2)         AS highest
FROM {{zone_name}}.cable_route.soundings
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 2. WHERE THE PIXELS ARE
-- ============================================================================
-- The centre of each pixel in UTM zone 31. Together the tiles are 128 eastings
-- by 128 northings with none twice.

ASSERT ROW_COUNT = 1
ASSERT VALUE eastings = 128
ASSERT VALUE northings = 128
ASSERT VALUE places = 16384
ASSERT VALUE west = 452012.5
ASSERT VALUE east = 455187.5
ASSERT VALUE south = 6777812.5
ASSERT VALUE north = 6780987.5
WITH cells AS (
    SELECT DISTINCT x, y
    FROM {{zone_name}}.cable_route.soundings
)
SELECT COUNT(DISTINCT x)  AS eastings,
       COUNT(DISTINCT y)  AS northings,
       COUNT(*)           AS places,
       MIN(x)             AS west,
       MAX(x)             AS east,
       MIN(y)             AS south,
       MAX(y)             AS north
FROM cells;


-- ============================================================================
-- 3. PROBES
-- ============================================================================
-- Row 40, column 17 of each tile. A predictor undone in the wrong order, or a
-- tile laid out as a strip, moves every one of them.

ASSERT ROW_COUNT = 4
ASSERT RESULT SET INCLUDES ('2026-05-18_seabed_ne.tif', 454037.5, 6779987.5, 5765), ('2026-05-18_seabed_nw.tif', 452437.5, 6779987.5, -322.49), ('2026-05-18_seabed_se.tif', 454037.5, 6778387.5, -348.75), ('2026-05-18_seabed_sw.tif', 452437.5, 6778387.5, -326.35)
ASSERT VALUE value_read = -322.49 WHERE df_file_name = '2026-05-18_seabed_nw.tif'
ASSERT VALUE x = 452437.5 WHERE df_file_name = '2026-05-18_seabed_nw.tif'
ASSERT VALUE y = 6779987.5 WHERE df_file_name = '2026-05-18_seabed_nw.tif'
ASSERT VALUE value_read = 5765 WHERE df_file_name = '2026-05-18_seabed_ne.tif'
ASSERT VALUE value_read = -326.35 WHERE df_file_name = '2026-05-18_seabed_sw.tif'
ASSERT VALUE value_read = -348.75 WHERE df_file_name = '2026-05-18_seabed_se.tif'
ASSERT VALUE y = 6778387.5 WHERE df_file_name = '2026-05-18_seabed_se.tif'
SELECT df_file_name,
       x,
       y,
       ROUND(CAST(band_1 AS DOUBLE), 2)  AS value_read
FROM {{zone_name}}.cable_route.soundings
WHERE pixel_row = 40
  AND pixel_column = 17
ORDER BY df_file_name;


-- ============================================================================
-- 4. THE SEAM BETWEEN THE TILES
-- ============================================================================
-- 128 pairs of neighbours across the line between west and east. Converted to
-- metres they differ by at most 1.67 m over 25, which is a seabed. Taken as
-- they are stored they differ by 7092, which is a datum nobody applied.

ASSERT ROW_COUNT = 1
ASSERT VALUE pairs = 128
ASSERT VALUE worst_m = 1.67
ASSERT VALUE mean_m = 0.447
ASSERT VALUE worst_as_stored = 7092.05
WITH seabed AS (
    SELECT x, y, pixel_column, CAST(band_1 AS DOUBLE) AS stored,
           CASE WHEN df_file_name LIKE '%_ne.tif' THEN CAST(band_1 AS DOUBLE) / 100.0 - 400.0
                ELSE CAST(band_1 AS DOUBLE) END AS depth
    FROM {{zone_name}}.cable_route.soundings
)
SELECT COUNT(*)                                     AS pairs,
       ROUND(MAX(ABS(e.depth - w.depth)), 2)        AS worst_m,
       ROUND(AVG(ABS(e.depth - w.depth)), 4)        AS mean_m,
       ROUND(MAX(ABS(e.stored - w.stored)), 2)      AS worst_as_stored
FROM seabed w
JOIN seabed e
  ON e.y = w.y
 AND e.x = w.x + 25
WHERE w.pixel_column = 63
  AND e.pixel_column = 0;


-- ============================================================================
-- 5. THE SLOPES
-- ============================================================================
-- The four neighbours of every cell that has them: 15876, of which 15813 have
-- all four surveyed. A thousand of them are steeper than five degrees, and
-- they are the sides of the channel.

ASSERT ROW_COUNT = 1
ASSERT VALUE cells = 15876
ASSERT VALUE live = 15813
ASSERT VALUE steepest = 6.0903
ASSERT VALUE steep = 1011
ASSERT VALUE mean_slope = 1.4482
WITH seabed AS (
    SELECT x, y,
           CASE WHEN df_file_name LIKE '%_ne.tif' THEN CAST(band_1 AS DOUBLE) / 100.0 - 400.0
                ELSE CAST(band_1 AS DOUBLE) END AS depth
    FROM {{zone_name}}.cable_route.soundings
),
slopes AS (
    SELECT a.x, a.y, a.depth,
           DEGREES(ATAN(SQRT(POWER((e.depth - w.depth) / 50.0, 2) + POWER((n.depth - s.depth) / 50.0, 2)))) AS slope
    FROM seabed a
    JOIN seabed e ON e.x = a.x + 25 AND e.y = a.y
    JOIN seabed w ON w.x = a.x - 25 AND w.y = a.y
    JOIN seabed n ON n.x = a.x AND n.y = a.y + 25
    JOIN seabed s ON s.x = a.x AND s.y = a.y - 25
)
SELECT COUNT(*)                            AS cells,
       COUNT(slope)                        AS live,
       ROUND(MAX(slope), 4)                AS steepest,
       COUNT(*) FILTER (WHERE slope > 5)   AS steep,
       ROUND(AVG(slope), 4)                AS mean_slope
FROM slopes;


-- ============================================================================
-- 6. THREE BANDS OF BACKSCATTER
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE pixels = 4096
ASSERT VALUE sum_1 = 516096
ASSERT VALUE sum_2 = 467712
ASSERT VALUE sum_3 = 482048
ASSERT VALUE highest_3 = 255
ASSERT VALUE probe_1 = 50
ASSERT VALUE probe_2 = 110
ASSERT VALUE probe_3 = 200
SELECT COUNT(*)                                                                          AS pixels,
       SUM(CAST(band_1 AS BIGINT))                                                       AS sum_1,
       SUM(CAST(band_2 AS BIGINT))                                                       AS sum_2,
       SUM(CAST(band_3 AS BIGINT))                                                       AS sum_3,
       MAX(band_3)                                                                       AS highest_3,
       MAX(CASE WHEN pixel_row = 10 AND pixel_column = 20 THEN band_1 END)               AS probe_1,
       MAX(CASE WHEN pixel_row = 10 AND pixel_column = 20 THEN band_2 END)               AS probe_2,
       MAX(CASE WHEN pixel_row = 10 AND pixel_column = 20 THEN band_3 END)               AS probe_3
FROM {{zone_name}}.cable_route.backscatter;


-- ============================================================================
-- 7. SOFT GROUND, BY COORDINATE
-- ============================================================================
-- Two rasters, two compressions and two pixel types, joined on where their
-- pixels are: 287 soundings over weak backscatter, at 315 m on average.

ASSERT ROW_COUNT = 1
ASSERT VALUE soft_cells = 287
ASSERT VALUE mean_depth = -315.2687
SELECT COUNT(*)                                     AS soft_cells,
       ROUND(AVG(CAST(t.band_1 AS DOUBLE)), 4)      AS mean_depth
FROM {{zone_name}}.cable_route.soundings t
JOIN {{zone_name}}.cable_route.backscatter b
  ON b.x = t.x
 AND b.y = t.y
WHERE b.band_1 < 40;


-- ============================================================================
-- 8. THE SAME FILES AS A CATALOG
-- ============================================================================
-- One directory per tile, read from the tags alone.

ASSERT ROW_COUNT = 4
SELECT df_file_name
FROM {{zone_name}}.cable_route.tile_index
ORDER BY df_file_name;


-- ============================================================================
-- 9. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.cable_route.steep_cells
WITH seabed AS (
    SELECT df_file_name, x, y,
           CASE WHEN df_file_name LIKE '%_ne.tif' THEN CAST(band_1 AS DOUBLE) / 100.0 - 400.0
                ELSE CAST(band_1 AS DOUBLE) END AS depth
    FROM {{zone_name}}.cable_route.soundings
),
slopes AS (
    SELECT a.df_file_name, a.x, a.y, a.depth,
           DEGREES(ATAN(SQRT(POWER((e.depth - w.depth) / 50.0, 2) + POWER((n.depth - s.depth) / 50.0, 2)))) AS slope
    FROM seabed a
    JOIN seabed e ON e.x = a.x + 25 AND e.y = a.y
    JOIN seabed w ON w.x = a.x - 25 AND w.y = a.y
    JOIN seabed n ON n.x = a.x AND n.y = a.y + 25
    JOIN seabed s ON s.x = a.x AND s.y = a.y - 25
)
SELECT g.df_file_name        AS source_file,
       g.x                   AS easting,
       g.y                   AS northing,
       ROUND(g.depth, 2)     AS depth_m,
       ROUND(g.slope, 4)     AS slope_deg
FROM slopes g
WHERE g.slope > 5
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.cable_route.steep_cells c
      WHERE c.source_file = g.df_file_name
  );


-- ============================================================================
-- 10. LOADER: THE SAME TILES AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.cable_route.steep_cells
WITH seabed AS (
    SELECT df_file_name, x, y,
           CASE WHEN df_file_name LIKE '%_ne.tif' THEN CAST(band_1 AS DOUBLE) / 100.0 - 400.0
                ELSE CAST(band_1 AS DOUBLE) END AS depth
    FROM {{zone_name}}.cable_route.soundings
),
slopes AS (
    SELECT a.df_file_name, a.x, a.y, a.depth,
           DEGREES(ATAN(SQRT(POWER((e.depth - w.depth) / 50.0, 2) + POWER((n.depth - s.depth) / 50.0, 2)))) AS slope
    FROM seabed a
    JOIN seabed e ON e.x = a.x + 25 AND e.y = a.y
    JOIN seabed w ON w.x = a.x - 25 AND w.y = a.y
    JOIN seabed n ON n.x = a.x AND n.y = a.y + 25
    JOIN seabed s ON s.x = a.x AND s.y = a.y - 25
)
SELECT g.df_file_name        AS source_file,
       g.x                   AS easting,
       g.y                   AS northing,
       ROUND(g.depth, 2)     AS depth_m,
       ROUND(g.slope, 4)     AS slope_deg
FROM slopes g
WHERE g.slope > 5
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.cable_route.steep_cells c
      WHERE c.source_file = g.df_file_name
  );


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE steep_cells = 1011
ASSERT VALUE steepest = 6.0903
ASSERT VALUE places = 1011
SELECT COUNT(*)                                        AS steep_cells,
       MAX(slope_deg)                                  AS steepest,
       COUNT(DISTINCT easting * 10000000 + northing)   AS places
FROM {{zone_name}}.cable_route.steep_cells;
