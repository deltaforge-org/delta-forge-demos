-- ============================================================================
-- Simulator Output Crosscheck - Verification
-- ============================================================================
-- 1500 cells, 4 report steps, three properties, three ways of writing them.
--
-- Every expected value was computed by resfo and DuckDB from the files this
-- demo ships (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. PRESSURE, STEP BY STEP, FROM THE BINARY FILE
-- ============================================================================

ASSERT ROW_COUNT = 4
ASSERT VALUE cells = 1500 WHERE report_step = 0
ASSERT VALUE mean_pressure = 283.7553 WHERE report_step = 0
ASSERT VALUE lowest = 283.012 WHERE report_step = 0
ASSERT VALUE highest = 284.474 WHERE report_step = 0
ASSERT VALUE mean_pressure = 281.2553 WHERE report_step = 1
ASSERT VALUE mean_pressure = 278.7553 WHERE report_step = 2
ASSERT VALUE mean_pressure = 276.2553 WHERE report_step = 3
ASSERT VALUE lowest = 275.512 WHERE report_step = 3
SELECT occurrence                                  AS report_step,
       COUNT(*)                                    AS cells,
       ROUND(AVG(CAST(value AS DOUBLE)), 4)        AS mean_pressure,
       ROUND(MIN(CAST(value AS DOUBLE)), 3)        AS lowest,
       ROUND(MAX(CAST(value AS DOUBLE)), 3)        AS highest
FROM {{zone_name}}.simulator_output.unified
WHERE keyword = 'PRESSURE'
GROUP BY occurrence
ORDER BY occurrence;


-- ============================================================================
-- 2. THE TEXT AGAINST THE BINARY
-- ============================================================================
-- 18000 elements of three properties, and not one that differs. The formatted
-- file writes a float in eight digits, which is enough to be that float again.

ASSERT ROW_COUNT = 3
ASSERT VALUE elements = 6000 WHERE keyword = 'PRESSURE'
ASSERT VALUE differing = 0 WHERE keyword = 'PRESSURE'
ASSERT VALUE elements = 6000 WHERE keyword = 'SWAT'
ASSERT VALUE differing = 0 WHERE keyword = 'SWAT'
ASSERT VALUE elements = 6000 WHERE keyword = 'SGAS'
ASSERT VALUE differing = 0 WHERE keyword = 'SGAS'
SELECT b.keyword,
       COUNT(*)                                                     AS elements,
       COUNT(*) FILTER (WHERE (f.value IS DISTINCT FROM b.value))   AS differing
FROM {{zone_name}}.simulator_output.unified b
JOIN {{zone_name}}.simulator_output.formatted f
  ON f.keyword = b.keyword
 AND f.occurrence = b.occurrence
 AND f.element_index = b.element_index
WHERE b.keyword IN ('PRESSURE', 'SWAT', 'SGAS')
GROUP BY b.keyword
ORDER BY b.keyword;


-- ============================================================================
-- 3. A FILE A STEP, IN THE OTHER BYTE ORDER
-- ============================================================================
-- In each of these every keyword is its first occurrence, and the step is the
-- number at the end of the file's name.

ASSERT ROW_COUNT = 4
ASSERT VALUE elements = 4500 WHERE source_file = 'BRAGE_A.X0000'
ASSERT VALUE differing = 0 WHERE source_file = 'BRAGE_A.X0000'
ASSERT VALUE elements = 4500 WHERE source_file = 'BRAGE_A.X0010'
ASSERT VALUE differing = 0 WHERE source_file = 'BRAGE_A.X0010'
ASSERT VALUE differing = 0 WHERE source_file = 'BRAGE_A.X0020'
ASSERT VALUE elements = 4500 WHERE source_file = 'BRAGE_A.X0030'
ASSERT VALUE differing = 0 WHERE source_file = 'BRAGE_A.X0030'
SELECT n.df_file_name                                               AS source_file,
       COUNT(*)                                                     AS elements,
       COUNT(*) FILTER (WHERE (n.value IS DISTINCT FROM b.value))   AS differing
FROM {{zone_name}}.simulator_output.numbered n
JOIN {{zone_name}}.simulator_output.unified b
  ON b.keyword = n.keyword
 AND b.element_index = n.element_index
 AND b.occurrence = CAST(RIGHT(n.df_file_name, 4) AS INT) / 10
WHERE n.keyword IN ('PRESSURE', 'SWAT', 'SGAS')
GROUP BY n.df_file_name
ORDER BY n.df_file_name;


-- ============================================================================
-- 4. ONE CELL IN ALL THREE
-- ============================================================================
-- The same cell at the last step. Its pressure is 275.8919 whichever file it
-- came from.

ASSERT ROW_COUNT = 3
ASSERT VALUE pressure = 275.8919 WHERE written = 'unified'
ASSERT VALUE pressure = 275.8919 WHERE written = 'formatted'
ASSERT VALUE pressure = 275.8919 WHERE written = 'numbered'
WITH every_way AS (
    SELECT 'unified' AS written, element_index, value
    FROM {{zone_name}}.simulator_output.unified
    WHERE keyword = 'PRESSURE' AND occurrence = 3
    UNION ALL
    SELECT 'formatted', element_index, value
    FROM {{zone_name}}.simulator_output.formatted
    WHERE keyword = 'PRESSURE' AND occurrence = 3
    UNION ALL
    SELECT 'numbered', element_index, value
    FROM {{zone_name}}.simulator_output.numbered
    WHERE keyword = 'PRESSURE' AND df_file_name = 'BRAGE_A.X0030'
),
placed AS (
    SELECT written, value,
           ROW_NUMBER() OVER (PARTITION BY written ORDER BY element_index) AS cell
    FROM every_way
)
SELECT written,
       ROUND(CAST(value AS DOUBLE), 4)  AS pressure
FROM placed
WHERE cell = 1235
ORDER BY written;


-- ============================================================================
-- 5. NAMES, DATES AND DAYS
-- ============================================================================
-- Text, integers and doubles out of the formatted file: three wells, a run
-- that ends on 1 April 2031, and 93 days to get there.

ASSERT ROW_COUNT = 1
ASSERT VALUE wells = 3
ASSERT VALUE first_well = 'GI-3'
ASSERT VALUE last_well = 'WI-2'
ASSERT VALUE last_day = 93
ASSERT VALUE flags = 10
SELECT COUNT(DISTINCT CASE WHEN keyword = 'ZWEL' THEN TRIM(text) END)            AS wells,
       MIN(CASE WHEN keyword = 'ZWEL' THEN TRIM(text) END)                       AS first_well,
       MAX(CASE WHEN keyword = 'ZWEL' THEN TRIM(text) END)                       AS last_well,
       MAX(CASE WHEN keyword = 'DOUBHEAD' THEN value END)                        AS last_day,
       SUM(CASE WHEN keyword = 'LOGIHEAD' THEN value ELSE 0 END)                 AS flags
FROM {{zone_name}}.simulator_output.formatted;


-- ============================================================================
-- 6. GAS COMING OUT OF SOLUTION
-- ============================================================================

ASSERT ROW_COUNT = 4
ASSERT RESULT SET INCLUDES (0, 0, 0), (1, 105, 5.25), (2, 210, 10.5), (3, 315, 15.75)
ASSERT VALUE gassed = 0 WHERE report_step = 0
ASSERT VALUE gassed = 105 WHERE report_step = 1
ASSERT VALUE gassed = 210 WHERE report_step = 2
ASSERT VALUE gassed = 315 WHERE report_step = 3
ASSERT VALUE total = 15.75 WHERE report_step = 3
SELECT occurrence                                     AS report_step,
       COUNT(*) FILTER (WHERE value > 0)              AS gassed,
       ROUND(SUM(CAST(value AS DOUBLE)), 4)           AS total
FROM {{zone_name}}.simulator_output.unified
WHERE keyword = 'SGAS'
GROUP BY occurrence
ORDER BY occurrence;


-- ============================================================================
-- 7. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.simulator_output.cell_state
SELECT u.df_file_name                                                         AS source_file,
       CAST(u.occurrence AS BIGINT)                                           AS report_step,
       CAST(u.element_index AS BIGINT)                                        AS cell,
       MAX(CASE WHEN u.keyword = 'PRESSURE' THEN CAST(u.value AS DOUBLE) END) AS pressure,
       MAX(CASE WHEN u.keyword = 'SWAT' THEN CAST(u.value AS DOUBLE) END)     AS swat,
       MAX(CASE WHEN u.keyword = 'SGAS' THEN CAST(u.value AS DOUBLE) END)     AS sgas
FROM {{zone_name}}.simulator_output.unified u
WHERE u.keyword IN ('PRESSURE', 'SWAT', 'SGAS')
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.simulator_output.cell_state c
      WHERE c.source_file = u.df_file_name
  )
GROUP BY u.df_file_name, u.occurrence, u.element_index;


-- ============================================================================
-- 8. LOADER: THE SAME RUN AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.simulator_output.cell_state
SELECT u.df_file_name                                                         AS source_file,
       CAST(u.occurrence AS BIGINT)                                           AS report_step,
       CAST(u.element_index AS BIGINT)                                        AS cell,
       MAX(CASE WHEN u.keyword = 'PRESSURE' THEN CAST(u.value AS DOUBLE) END) AS pressure,
       MAX(CASE WHEN u.keyword = 'SWAT' THEN CAST(u.value AS DOUBLE) END)     AS swat,
       MAX(CASE WHEN u.keyword = 'SGAS' THEN CAST(u.value AS DOUBLE) END)     AS sgas
FROM {{zone_name}}.simulator_output.unified u
WHERE u.keyword IN ('PRESSURE', 'SWAT', 'SGAS')
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.simulator_output.cell_state c
      WHERE c.source_file = u.df_file_name
  )
GROUP BY u.df_file_name, u.occurrence, u.element_index;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE rows_kept = 6000
ASSERT VALUE steps = 4
ASSERT VALUE cells = 1500
ASSERT VALUE final_pressure = 276.2553
ASSERT VALUE final_swat = 0.3199
ASSERT VALUE gassed_cells = 630
SELECT COUNT(*)                                                           AS rows_kept,
       COUNT(DISTINCT report_step)                                        AS steps,
       COUNT(DISTINCT cell)                                               AS cells,
       ROUND(AVG(CASE WHEN report_step = 3 THEN pressure END), 4)         AS final_pressure,
       ROUND(AVG(CASE WHEN report_step = 3 THEN swat END), 4)             AS final_swat,
       COUNT(*) FILTER (WHERE sgas > 0)                                   AS gassed_cells
FROM {{zone_name}}.simulator_output.cell_state;
