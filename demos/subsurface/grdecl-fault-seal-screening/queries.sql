-- ============================================================================
-- Fault Seal Screening - Verification
-- ============================================================================
-- 288 cells, 280 of them active, and eight corners to each.
--
-- The reader counts columns, rows and layers from 0. The expected values are
-- counted from 1, as xtgeo and ECLIPSE count, so the queries add it.
--
-- Every expected value was computed by xtgeo and DuckDB from the file this
-- demo ships (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. THE GRID
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE cells = 288
ASSERT VALUE active = 280
ASSERT VALUE columns_i = 12
ASSERT VALUE rows_j = 8
ASSERT VALUE layers = 3
SELECT COUNT(*)              AS cells,
       SUM(actnum)           AS active,
       COUNT(DISTINCT i)     AS columns_i,
       COUNT(DISTINCT j)     AS rows_j,
       COUNT(DISTINCT k)     AS layers
FROM {{zone_name}}.fault_seal.cells;


-- ============================================================================
-- 2. WHERE THE MODEL IS
-- ============================================================================
-- 1200 m by 800 m, between 1850 and 1928 m.

ASSERT ROW_COUNT = 1
ASSERT VALUE west = 455000
ASSERT VALUE east = 456200
ASSERT VALUE south = 6602000
ASSERT VALUE north = 6602800
ASSERT VALUE shallowest = 1850
ASSERT VALUE deepest = 1928
SELECT MIN(corner_x[1])  AS west,
       MAX(corner_x[2])  AS east,
       MIN(corner_y[1])  AS south,
       MAX(corner_y[3])  AS north,
       MIN(corner_z[1])  AS shallowest,
       MAX(corner_z[8])  AS deepest
FROM {{zone_name}}.fault_seal.cells;


-- ============================================================================
-- 3. ONE CELL, CORNER BY CORNER
-- ============================================================================
-- The sixth column, fourth row, second layer. The top dips 3 m a column and
-- 1 m a row, and the shale is 6 m thick.

ASSERT ROW_COUNT = 1
ASSERT VALUE x1 = 455500
ASSERT VALUE x2 = 455600
ASSERT VALUE y1 = 6602300
ASSERT VALUE y3 = 6602400
ASSERT VALUE z1 = 1876
ASSERT VALUE z2 = 1879
ASSERT VALUE z3 = 1877
ASSERT VALUE z4 = 1880
ASSERT VALUE z5 = 1882
ASSERT VALUE z8 = 1886
SELECT corner_x[1]  AS x1,
       corner_x[2]  AS x2,
       corner_y[1]  AS y1,
       corner_y[3]  AS y3,
       corner_z[1]  AS z1,
       corner_z[2]  AS z2,
       corner_z[3]  AS z3,
       corner_z[4]  AS z4,
       corner_z[5]  AS z5,
       corner_z[8]  AS z8
FROM {{zone_name}}.fault_seal.cells
WHERE i + 1 = 6
  AND j + 1 = 4
  AND k + 1 = 2;


-- ============================================================================
-- 4. THE FAULT, FOUND
-- ============================================================================
-- Between neighbours in a row the tops meet, except after the sixth column,
-- where every one of the 24 pairs is 14 m apart.

ASSERT ROW_COUNT = 1
ASSERT VALUE faulted_column = 6
ASSERT VALUE pairs = 24
ASSERT VALUE least_throw = 14
ASSERT VALUE most_throw = 14
SELECT w.i + 1                              AS faulted_column,
       COUNT(*)                             AS pairs,
       MIN(e.corner_z[1] - w.corner_z[2])   AS least_throw,
       MAX(e.corner_z[1] - w.corner_z[2])   AS most_throw
FROM {{zone_name}}.fault_seal.cells w
JOIN {{zone_name}}.fault_seal.cells e
  ON e.i = w.i + 1
 AND e.j = w.j
 AND e.k = w.k
WHERE ABS(e.corner_z[1] - w.corner_z[2]) > 0.01
GROUP BY w.i;


-- ============================================================================
-- 5. WHAT IS AGAINST WHAT
-- ============================================================================
-- The throw is the thickness of the upper sand and the shale, so the only
-- layers face to face are the lower sand in the west and the upper in the
-- east, by 6 m. The layer numbers say nothing of this.

ASSERT ROW_COUNT = 1
ASSERT RESULT SET INCLUDES (3, 1, 8, 6)
SELECT w.k + 1                                                                       AS west_layer,
       e.k + 1                                                                       AS east_layer,
       COUNT(*)                                                                      AS pairs,
       ROUND(AVG(LEAST(w.corner_z[6], e.corner_z[5]) - GREATEST(w.corner_z[2], e.corner_z[1])), 3)
                                                                                     AS overlap_m
FROM {{zone_name}}.fault_seal.cells w
JOIN {{zone_name}}.fault_seal.cells e
  ON e.i = w.i + 1
 AND e.j = w.j
WHERE w.i + 1 = 6
  AND LEAST(w.corner_z[6], e.corner_z[5]) > GREATEST(w.corner_z[2], e.corner_z[1])
GROUP BY w.k, e.k
ORDER BY w.k, e.k;


-- ============================================================================
-- 6. THE PROPERTIES OF THE LAYERS
-- ============================================================================

ASSERT ROW_COUNT = 3
ASSERT VALUE mean_poro = 0.257 WHERE layer = 1
ASSERT VALUE mean_perm = 875.5885 WHERE layer = 1
ASSERT VALUE mean_poro = 0.087 WHERE layer = 2
ASSERT VALUE mean_perm = 4.1204 WHERE layer = 2
ASSERT VALUE mean_poro = 0.207 WHERE layer = 3
ASSERT VALUE mean_perm = 329.6333 WHERE layer = 3
SELECT k + 1                                  AS layer,
       ROUND(AVG(CAST(poro AS DOUBLE)), 6)    AS mean_poro,
       ROUND(AVG(CAST(permx AS DOUBLE)), 4)   AS mean_perm
FROM {{zone_name}}.fault_seal.cells
GROUP BY k
ORDER BY k;


-- ============================================================================
-- 7. THE VOLUME OF ROCK
-- ============================================================================
-- The cells have vertical sides, so a volume is an area by a mean thickness of
-- the four corners. xtgeo, which takes a cell apart into tetrahedra, says the
-- same.

ASSERT ROW_COUNT = 3
ASSERT VALUE rock_m3 = 7680000 WHERE layer = 1
ASSERT VALUE rock_m3 = 5760000 WHERE layer = 2
ASSERT VALUE rock_m3 = 5280000 WHERE layer = 3
ASSERT VALUE cells = 88 WHERE layer = 3
SELECT k + 1        AS layer,
       COUNT(*)     AS cells,
       ROUND(SUM((corner_x[2] - corner_x[1]) * (corner_y[3] - corner_y[1])
                 * (corner_z[5] + corner_z[6] + corner_z[7] + corner_z[8]
                    - corner_z[1] - corner_z[2] - corner_z[3] - corner_z[4]) / 4.0), 0)  AS rock_m3
FROM {{zone_name}}.fault_seal.cells
WHERE actnum = 1
GROUP BY k
ORDER BY k;


-- ============================================================================
-- 8. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.fault_seal.fault_pairs
SELECT w.df_file_name                                                              AS source_file,
       CAST(w.j + 1 AS BIGINT)                                                     AS row_j,
       CAST(w.k + 1 AS BIGINT)                                                     AS west_layer,
       CAST(e.k + 1 AS BIGINT)                                                     AS east_layer,
       LEAST(w.corner_z[6], e.corner_z[5]) - GREATEST(w.corner_z[2], e.corner_z[1]) AS overlap_m,
       w.permx > 100 AND e.permx > 100                                             AS is_leak
FROM {{zone_name}}.fault_seal.cells w
JOIN {{zone_name}}.fault_seal.cells e
  ON e.i = w.i + 1
 AND e.j = w.j
WHERE w.i + 1 = 6
  AND LEAST(w.corner_z[6], e.corner_z[5]) > GREATEST(w.corner_z[2], e.corner_z[1])
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.fault_seal.fault_pairs p
      WHERE p.source_file = w.df_file_name
  );


-- ============================================================================
-- 9. LOADER: THE SAME MODEL AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.fault_seal.fault_pairs
SELECT w.df_file_name                                                              AS source_file,
       CAST(w.j + 1 AS BIGINT)                                                     AS row_j,
       CAST(w.k + 1 AS BIGINT)                                                     AS west_layer,
       CAST(e.k + 1 AS BIGINT)                                                     AS east_layer,
       LEAST(w.corner_z[6], e.corner_z[5]) - GREATEST(w.corner_z[2], e.corner_z[1]) AS overlap_m,
       w.permx > 100 AND e.permx > 100                                             AS is_leak
FROM {{zone_name}}.fault_seal.cells w
JOIN {{zone_name}}.fault_seal.cells e
  ON e.i = w.i + 1
 AND e.j = w.j
WHERE w.i + 1 = 6
  AND LEAST(w.corner_z[6], e.corner_z[5]) > GREATEST(w.corner_z[2], e.corner_z[1])
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.fault_seal.fault_pairs p
      WHERE p.source_file = w.df_file_name
  );


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================
-- Sand against sand in all eight rows, 4800 square metres of it. The fault
-- leaks.

ASSERT ROW_COUNT = 1
ASSERT VALUE pairs = 8
ASSERT VALUE leaks = 8
ASSERT VALUE rows_j = 8
ASSERT VALUE window_m2 = 4800
SELECT COUNT(*)                               AS pairs,
       COUNT(*) FILTER (WHERE is_leak)        AS leaks,
       COUNT(DISTINCT row_j)                  AS rows_j,
       ROUND(SUM(overlap_m * 100), 1)         AS window_m2
FROM {{zone_name}}.fault_seal.fault_pairs;
