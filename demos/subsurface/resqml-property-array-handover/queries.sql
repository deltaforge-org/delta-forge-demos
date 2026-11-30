-- ============================================================================
-- Sector Model Property Handover - Verification
-- ============================================================================
-- 240 cells of four properties, read out of the HDF5.
--
-- Every expected value was computed by resqpy, HDF5 (through h5py) and DuckDB
-- from the files this demo ships (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. WHAT IS IN THE PACKAGE
-- ============================================================================
-- A grid, three continuous properties, a discrete one and a set of points.

ASSERT ROW_COUNT = 1
ASSERT VALUE grids = 1
ASSERT VALUE continuous = 3
ASSERT VALUE discrete = 1
ASSERT VALUE point_sets = 1
SELECT COUNT(*) FILTER (WHERE object_type LIKE '%IjkGridRepresentation%')   AS grids,
       COUNT(*) FILTER (WHERE object_type LIKE '%ContinuousProperty%')      AS continuous,
       COUNT(*) FILTER (WHERE object_type LIKE '%DiscreteProperty%')        AS discrete,
       COUNT(*) FILTER (WHERE object_type LIKE '%PointSetRepresentation%')  AS point_sets
FROM {{zone_name}}.sector_model.model_parts;


-- ============================================================================
-- 2. THE PROPERTIES
-- ============================================================================
-- 240 elements each, four layers by six rows by ten columns.

ASSERT ROW_COUNT = 4
ASSERT VALUE elements = 240 WHERE title = 'PORO'
ASSERT VALUE lowest = 0.105 WHERE title = 'PORO'
ASSERT VALUE highest = 0.216 WHERE title = 'PORO'
ASSERT VALUE elements = 240 WHERE title = 'PERMX'
ASSERT VALUE lowest = 139.637 WHERE title = 'PERMX'
ASSERT VALUE highest = 1393.157 WHERE title = 'PERMX'
ASSERT VALUE lowest = 0 WHERE title = 'FACIES'
ASSERT VALUE highest = 3 WHERE title = 'FACIES'
ASSERT VALUE highest = 1 WHERE title = 'NTG'
ASSERT VALUE layers = 4 WHERE title = 'NTG'
ASSERT VALUE columns_i = 10 WHERE title = 'NTG'
SELECT title,
       COUNT(*)                                                            AS elements,
       COUNT(DISTINCT axis_0)                                              AS layers,
       COUNT(DISTINCT axis_2)                                              AS columns_i,
       ROUND(MIN(CASE WHEN NOT ISNAN(value) THEN value END), 4)            AS lowest,
       ROUND(MAX(CASE WHEN NOT ISNAN(value) THEN value END), 4)            AS highest
FROM {{zone_name}}.sector_model.model_arrays
WHERE title IN ('PORO', 'PERMX', 'NTG', 'FACIES')
GROUP BY title
ORDER BY title;


-- ============================================================================
-- 3. A CELL, IN ALL FOUR
-- ============================================================================
-- Layer 2, row 3, column 7, counting from 0. Axes taken in another order give
-- another cell, and these four numbers belong to this one.

ASSERT ROW_COUNT = 4
ASSERT RESULT SET INCLUDES ('FACIES', 3), ('NTG', 1), ('PERMX', 647.143), ('PORO', 0.179)
SELECT title,
       ROUND(value, 4)  AS cell_value
FROM {{zone_name}}.sector_model.model_arrays
WHERE title IN ('PORO', 'PERMX', 'NTG', 'FACIES')
  AND axis_0 = 2
  AND axis_1 = 3
  AND axis_2 = 7
ORDER BY title;


-- ============================================================================
-- 4. THE MISSING POROSITY
-- ============================================================================
-- One cell of 240, at layer 1, row 2, column 3.

ASSERT ROW_COUNT = 1
ASSERT VALUE missing = 1
ASSERT VALUE layer = 1
ASSERT VALUE row_j = 2
ASSERT VALUE column_i = 3
SELECT COUNT(*)      AS missing,
       MIN(axis_0)   AS layer,
       MIN(axis_1)   AS row_j,
       MIN(axis_2)   AS column_i
FROM {{zone_name}}.sector_model.model_arrays
WHERE title = 'PORO'
  AND (value IS NULL OR ISNAN(value));


-- ============================================================================
-- 5. LAYER BY LAYER
-- ============================================================================

ASSERT ROW_COUNT = 4
ASSERT VALUE cells = 60 WHERE layer = 0
ASSERT VALUE mean_poro = 0.1305 WHERE layer = 0
ASSERT VALUE cells = 59 WHERE layer = 1
ASSERT VALUE mean_poro = 0.150576 WHERE layer = 1
ASSERT VALUE mean_poro = 0.1705 WHERE layer = 2
ASSERT VALUE mean_poro = 0.1905 WHERE layer = 3
SELECT axis_0                  AS layer,
       COUNT(*)                AS cells,
       ROUND(AVG(value), 6)    AS mean_poro
FROM {{zone_name}}.sector_model.model_arrays
WHERE title = 'PORO'
  AND value IS NOT NULL
  AND NOT ISNAN(value)
GROUP BY axis_0
ORDER BY axis_0;


-- ============================================================================
-- 6. FACIES AGAINST PERMEABILITY
-- ============================================================================
-- The facies are integers in the HDF5 and integers here.

ASSERT ROW_COUNT = 4
ASSERT VALUE cells = 60 WHERE facies = 0
ASSERT VALUE mean_perm = 509.644 WHERE facies = 0
ASSERT VALUE mean_perm = 502.593 WHERE facies = 1
ASSERT VALUE mean_perm = 512.27 WHERE facies = 2
ASSERT VALUE mean_perm = 502.169 WHERE facies = 3
SELECT f.integer_value           AS facies,
       COUNT(*)                  AS cells,
       ROUND(AVG(p.value), 3)    AS mean_perm
FROM {{zone_name}}.sector_model.model_arrays p
JOIN {{zone_name}}.sector_model.model_arrays f
  ON f.axis_0 = p.axis_0
 AND f.axis_1 = p.axis_1
 AND f.axis_2 = p.axis_2
WHERE p.title = 'PERMX'
  AND f.title = 'FACIES'
GROUP BY f.integer_value
ORDER BY facies;


-- ============================================================================
-- 7. THE TOP PICKS
-- ============================================================================
-- Fourteen points where the wells found the top, as one array of 14 by 3: the
-- first axis is the point and the second its coordinate.

ASSERT ROW_COUNT = 1
ASSERT VALUE coordinates = 42
ASSERT VALUE points = 14
ASSERT VALUE shallowest = 2119.5
ASSERT VALUE deepest = 2121
ASSERT VALUE easting_4 = 452125
ASSERT VALUE northing_4 = 6570070
ASSERT VALUE depth_4 = 2120.25
SELECT COUNT(*)                                                            AS coordinates,
       COUNT(DISTINCT axis_0)                                              AS points,
       MIN(CASE WHEN axis_1 = 2 THEN value END)                            AS shallowest,
       MAX(CASE WHEN axis_1 = 2 THEN value END)                            AS deepest,
       MAX(CASE WHEN axis_0 = 3 AND axis_1 = 0 THEN value END)             AS easting_4,
       MAX(CASE WHEN axis_0 = 3 AND axis_1 = 1 THEN value END)             AS northing_4,
       MAX(CASE WHEN axis_0 = 3 AND axis_1 = 2 THEN value END)             AS depth_4
FROM {{zone_name}}.sector_model.model_arrays
WHERE title = 'Top picks';


-- ============================================================================
-- 8. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.sector_model.cell_model
SELECT a.df_file_name                                                                  AS source_file,
       CAST(a.axis_0 AS BIGINT)                                                        AS k,
       CAST(a.axis_1 AS BIGINT)                                                        AS j,
       CAST(a.axis_2 AS BIGINT)                                                        AS i,
       MAX(CASE WHEN a.title = 'PORO' AND NOT ISNAN(a.value) THEN a.value END)         AS poro,
       MAX(CASE WHEN a.title = 'PERMX' THEN a.value END)                               AS permx,
       MAX(CASE WHEN a.title = 'NTG' THEN a.value END)                                 AS ntg,
       MAX(CASE WHEN a.title = 'FACIES' THEN CAST(a.integer_value AS BIGINT) END)      AS facies
FROM {{zone_name}}.sector_model.model_arrays a
WHERE a.title IN ('PORO', 'PERMX', 'NTG', 'FACIES')
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.sector_model.cell_model c
      WHERE c.source_file = a.df_file_name
  )
GROUP BY a.df_file_name, a.axis_0, a.axis_1, a.axis_2;


-- ============================================================================
-- 9. LOADER: THE SAME MODEL AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.sector_model.cell_model
SELECT a.df_file_name                                                                  AS source_file,
       CAST(a.axis_0 AS BIGINT)                                                        AS k,
       CAST(a.axis_1 AS BIGINT)                                                        AS j,
       CAST(a.axis_2 AS BIGINT)                                                        AS i,
       MAX(CASE WHEN a.title = 'PORO' AND NOT ISNAN(a.value) THEN a.value END)         AS poro,
       MAX(CASE WHEN a.title = 'PERMX' THEN a.value END)                               AS permx,
       MAX(CASE WHEN a.title = 'NTG' THEN a.value END)                                 AS ntg,
       MAX(CASE WHEN a.title = 'FACIES' THEN CAST(a.integer_value AS BIGINT) END)      AS facies
FROM {{zone_name}}.sector_model.model_arrays a
WHERE a.title IN ('PORO', 'PERMX', 'NTG', 'FACIES')
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.sector_model.cell_model c
      WHERE c.source_file = a.df_file_name
  )
GROUP BY a.df_file_name, a.axis_0, a.axis_1, a.axis_2;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================
-- The net cells have 265130 cubic metres of pores, at 10000 cubic metres of
-- rock to a cell.

ASSERT ROW_COUNT = 1
ASSERT VALUE cells = 240
ASSERT VALUE live_poro = 239
ASSERT VALUE net_cells = 150
ASSERT VALUE pore_volume = 265130
ASSERT VALUE facies_seen = 4
SELECT COUNT(*)                                                                  AS cells,
       COUNT(poro)                                                               AS live_poro,
       COUNT(*) FILTER (WHERE ntg = 1)                                           AS net_cells,
       ROUND(SUM(CASE WHEN ntg = 1 THEN poro * 10000 END), 3)                    AS pore_volume,
       COUNT(DISTINCT facies)                                                    AS facies_seen
FROM {{zone_name}}.sector_model.cell_model;
