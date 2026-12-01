-- ============================================================================
-- Well Surveillance from Simulator Summary - Verification
-- ============================================================================
-- 40 time steps of 1213 vectors, four formation tests, and one run that was
-- still going.
--
-- Every expected value was computed by resfo and DuckDB from the files this
-- demo ships (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. WHAT THE SPECIFICATION NAMES
-- ============================================================================
-- The vectors by keyword. 1200 of the 1213 are block pressures, and a block has
-- a number where a well has a name.

ASSERT ROW_COUNT = 8
ASSERT VALUE places = 1 WHERE vector = 'TIME'
ASSERT VALUE first_place = 0 WHERE vector = 'TIME'
ASSERT VALUE highest_number = 0 WHERE vector = 'TIME'
ASSERT VALUE unit = 'DAYS' WHERE vector = 'TIME'
ASSERT VALUE places = 1 WHERE vector = 'FOPR'
ASSERT VALUE first_place = 1 WHERE vector = 'FOPR'
ASSERT VALUE highest_number = 0 WHERE vector = 'FOPR'
ASSERT VALUE unit = 'SM3/DAY' WHERE vector = 'FOPR'
ASSERT VALUE places = 1 WHERE vector = 'FWCT'
ASSERT VALUE first_place = 2 WHERE vector = 'FWCT'
ASSERT VALUE highest_number = 0 WHERE vector = 'FWCT'
ASSERT VALUE unit = 'none' WHERE vector = 'FWCT'
ASSERT VALUE places = 3 WHERE vector = 'WOPR'
ASSERT VALUE first_place = 3 WHERE vector = 'WOPR'
ASSERT VALUE highest_number = 0 WHERE vector = 'WOPR'
ASSERT VALUE unit = 'SM3/DAY' WHERE vector = 'WOPR'
ASSERT VALUE places = 3 WHERE vector = 'WWCT'
ASSERT VALUE first_place = 4 WHERE vector = 'WWCT'
ASSERT VALUE highest_number = 0 WHERE vector = 'WWCT'
ASSERT VALUE unit = 'none' WHERE vector = 'WWCT'
ASSERT VALUE places = 3 WHERE vector = 'WBHP'
ASSERT VALUE first_place = 5 WHERE vector = 'WBHP'
ASSERT VALUE highest_number = 0 WHERE vector = 'WBHP'
ASSERT VALUE unit = 'BARSA' WHERE vector = 'WBHP'
ASSERT VALUE places = 1 WHERE vector = 'WWIR'
ASSERT VALUE first_place = 12 WHERE vector = 'WWIR'
ASSERT VALUE highest_number = 0 WHERE vector = 'WWIR'
ASSERT VALUE unit = 'SM3/DAY' WHERE vector = 'WWIR'
ASSERT VALUE places = 1200 WHERE vector = 'BPR'
ASSERT VALUE first_place = 13 WHERE vector = 'BPR'
ASSERT VALUE highest_number = 1200 WHERE vector = 'BPR'
ASSERT VALUE unit = 'BARSA' WHERE vector = 'BPR'
SELECT k.text                                          AS vector,
       COUNT(*)                                        AS places,
       MIN(k.element_index)                            AS first_place,
       MAX(CAST(n.value AS BIGINT))                    AS highest_number,
       MAX(COALESCE(NULLIF(u.text, ''), 'none'))       AS unit
FROM {{zone_name}}.well_surveillance.spec k
JOIN {{zone_name}}.well_surveillance.spec n
  ON n.keyword = 'NUMS' AND n.element_index = k.element_index
JOIN {{zone_name}}.well_surveillance.spec u
  ON u.keyword = 'UNITS' AND u.element_index = k.element_index
WHERE k.keyword = 'KEYWORDS'
GROUP BY k.text
ORDER BY first_place;


-- ============================================================================
-- 2. THE FIELD AT EACH REPORT
-- ============================================================================
-- Every tenth step is a report. A number of PARAMS is called by the place it
-- has, and the name is the specification's.

ASSERT ROW_COUNT = 4
ASSERT VALUE days = 91.25 WHERE step_no = 9
ASSERT VALUE field_oil_rate = 3853.125 WHERE step_no = 9
ASSERT VALUE field_water_cut = 0.13986 WHERE step_no = 9
ASSERT VALUE days = 182.5 WHERE step_no = 19
ASSERT VALUE field_oil_rate = 2793.75 WHERE step_no = 19
ASSERT VALUE field_water_cut = 0.24374 WHERE step_no = 19
ASSERT VALUE days = 273.75 WHERE step_no = 29
ASSERT VALUE field_oil_rate = 3415.625 WHERE step_no = 29
ASSERT VALUE field_water_cut = 0.36532 WHERE step_no = 29
ASSERT VALUE days = 365.0 WHERE step_no = 39
ASSERT VALUE field_oil_rate = 3196.875 WHERE step_no = 39
ASSERT VALUE field_water_cut = 0.48246 WHERE step_no = 39
SELECT s.occurrence                                                        AS step_no,
       ROUND(MAX(CASE WHEN k.text = 'TIME' THEN s.value END), 3)           AS days,
       ROUND(MAX(CASE WHEN k.text = 'FOPR' THEN s.value END), 3)           AS field_oil_rate,
       ROUND(MAX(CASE WHEN k.text = 'FWCT' THEN s.value END), 5)           AS field_water_cut
FROM {{zone_name}}.well_surveillance.summary s
JOIN {{zone_name}}.well_surveillance.spec k
  ON k.keyword = 'KEYWORDS' AND k.element_index = s.element_index
WHERE s.keyword = 'PARAMS'
  AND s.occurrence IN (9, 19, 29, 39)
  AND k.text IN ('TIME', 'FOPR', 'FWCT')
GROUP BY s.occurrence
ORDER BY s.occurrence;


-- ============================================================================
-- 3. EACH PRODUCER OVER THE RUN
-- ============================================================================
-- A step is 9.125 days. OP-3 was shut in for four of them.

ASSERT ROW_COUNT = 3
ASSERT VALUE steps = 40 WHERE well = 'OP-1'
ASSERT VALUE oil_produced = 568031.25 WHERE well = 'OP-1'
ASSERT VALUE steps_shut_in = 0 WHERE well = 'OP-1'
ASSERT VALUE highest_bhp = 240.0 WHERE well = 'OP-1'
ASSERT VALUE highest_water_cut = 0.6 WHERE well = 'OP-1'
ASSERT VALUE steps = 40 WHERE well = 'OP-2'
ASSERT VALUE oil_produced = 448265.63 WHERE well = 'OP-2'
ASSERT VALUE steps_shut_in = 0 WHERE well = 'OP-2'
ASSERT VALUE highest_bhp = 236.0 WHERE well = 'OP-2'
ASSERT VALUE highest_water_cut = 0.40469 WHERE well = 'OP-2'
ASSERT VALUE steps = 40 WHERE well = 'OP-3'
ASSERT VALUE oil_produced = 275403.91 WHERE well = 'OP-3'
ASSERT VALUE steps_shut_in = 4 WHERE well = 'OP-3'
ASSERT VALUE highest_bhp = 251.0 WHERE well = 'OP-3'
ASSERT VALUE highest_water_cut = 0.25 WHERE well = 'OP-3'
SELECT w.text                                                              AS well,
       COUNT(*) FILTER (WHERE k.text = 'WOPR')                             AS steps,
       ROUND(SUM(CASE WHEN k.text = 'WOPR' THEN s.value END) * 9.125, 2)   AS oil_produced,
       COUNT(*) FILTER (WHERE k.text = 'WOPR' AND s.value = 0)             AS steps_shut_in,
       ROUND(MAX(CASE WHEN k.text = 'WBHP' THEN s.value END), 3)           AS highest_bhp,
       ROUND(MAX(CASE WHEN k.text = 'WWCT' THEN s.value END), 5)           AS highest_water_cut
FROM {{zone_name}}.well_surveillance.summary s
JOIN {{zone_name}}.well_surveillance.spec k
  ON k.keyword = 'KEYWORDS' AND k.element_index = s.element_index
JOIN {{zone_name}}.well_surveillance.spec w
  ON w.keyword = 'WGNAMES' AND w.element_index = s.element_index
WHERE s.keyword = 'PARAMS'
  AND k.text IN ('WOPR', 'WWCT', 'WBHP')
GROUP BY w.text
ORDER BY w.text;


-- ============================================================================
-- 4. WHEN OP-3 WAS SHUT IN
-- ============================================================================
-- The pressure at the bottom of the well rose while nothing flowed.

ASSERT ROW_COUNT = 6
ASSERT RESULT SET INCLUDES (15, 853.125, 225.25),
    (16, 0.0, 251.0),
    (17, 0.0, 251.0),
    (18, 0.0, 251.0),
    (19, 0.0, 251.0),
    (20, 837.5, 224.0)
SELECT s.occurrence                                                        AS step_no,
       ROUND(MAX(CASE WHEN k.text = 'WOPR' THEN s.value END), 3)           AS oil_rate,
       ROUND(MAX(CASE WHEN k.text = 'WBHP' THEN s.value END), 3)           AS bhp
FROM {{zone_name}}.well_surveillance.summary s
JOIN {{zone_name}}.well_surveillance.spec k
  ON k.keyword = 'KEYWORDS' AND k.element_index = s.element_index
JOIN {{zone_name}}.well_surveillance.spec w
  ON w.keyword = 'WGNAMES' AND w.element_index = s.element_index
WHERE s.keyword = 'PARAMS'
  AND w.text = 'OP-3'
  AND s.occurrence BETWEEN 15 AND 20
GROUP BY s.occurrence
ORDER BY s.occurrence;


-- ============================================================================
-- 5. BLOCK PRESSURES, WHICH GO ON IN A SECOND RECORD
-- ============================================================================
-- Places 13 to 1212. The places from 1000 on are in the second record of each
-- array.

ASSERT ROW_COUNT = 2
ASSERT VALUE numbers = 39480 WHERE part = 'first record'
ASSERT VALUE blocks = 987 WHERE part = 'first record'
ASSERT VALUE lowest = 251.24 WHERE part = 'first record'
ASSERT VALUE mean = 255.6269 WHERE part = 'first record'
ASSERT VALUE highest = 260.0 WHERE part = 'first record'
ASSERT VALUE numbers = 8520 WHERE part = 'second record'
ASSERT VALUE blocks = 213 WHERE part = 'second record'
ASSERT VALUE lowest = 251.24 WHERE part = 'second record'
ASSERT VALUE mean = 255.6396 WHERE part = 'second record'
ASSERT VALUE highest = 260.0 WHERE part = 'second record'
SELECT CASE WHEN s.element_index < 1000 THEN 'first record'
            ELSE 'second record' END                                       AS part,
       COUNT(*)                                                            AS numbers,
       COUNT(DISTINCT s.element_index)                                     AS blocks,
       ROUND(MIN(s.value), 4)                                              AS lowest,
       ROUND(AVG(s.value), 4)                                              AS mean,
       ROUND(MAX(s.value), 4)                                              AS highest
FROM {{zone_name}}.well_surveillance.summary s
JOIN {{zone_name}}.well_surveillance.spec k
  ON k.keyword = 'KEYWORDS' AND k.element_index = s.element_index
WHERE s.keyword = 'PARAMS'
  AND k.text = 'BPR'
GROUP BY CASE WHEN s.element_index < 1000 THEN 'first record' ELSE 'second record' END
ORDER BY part;


-- ============================================================================
-- 6. THE LAST STEP BY LAYER
-- ============================================================================
-- The number of a block is its place in a grid of 30 by 20 by 10, so block 601
-- is the first of the second layer.

ASSERT ROW_COUNT = 2
ASSERT VALUE blocks = 600 WHERE layer = 'layer 1'
ASSERT VALUE first_block = 1 WHERE layer = 'layer 1'
ASSERT VALUE last_block = 600 WHERE layer = 'layer 1'
ASSERT VALUE mean_pressure = 251.7318 WHERE layer = 'layer 1'
ASSERT VALUE blocks = 600 WHERE layer = 'layer 2'
ASSERT VALUE first_block = 601 WHERE layer = 'layer 2'
ASSERT VALUE last_block = 1200 WHERE layer = 'layer 2'
ASSERT VALUE mean_pressure = 251.7264 WHERE layer = 'layer 2'
SELECT CASE WHEN n.value <= 600 THEN 'layer 1' ELSE 'layer 2' END          AS layer,
       COUNT(*)                                                            AS blocks,
       CAST(MIN(n.value) AS BIGINT)                                        AS first_block,
       CAST(MAX(n.value) AS BIGINT)                                        AS last_block,
       ROUND(AVG(s.value), 4)                                              AS mean_pressure
FROM {{zone_name}}.well_surveillance.summary s
JOIN {{zone_name}}.well_surveillance.spec k
  ON k.keyword = 'KEYWORDS' AND k.element_index = s.element_index
JOIN {{zone_name}}.well_surveillance.spec n
  ON n.keyword = 'NUMS' AND n.element_index = s.element_index
WHERE s.keyword = 'PARAMS'
  AND s.occurrence = 39
  AND k.text = 'BPR'
GROUP BY CASE WHEN n.value <= 600 THEN 'layer 1' ELSE 'layer 2' END
ORDER BY layer;


-- ============================================================================
-- 7. A FILE A REPORT STEP AGAINST THE UNIFIED ONE
-- ============================================================================
-- The same 48520 numbers. In a file of its own each array is counted from its
-- first again, so the step is the report's number and the place in the file.

ASSERT ROW_COUNT = 4
ASSERT VALUE numbers = 12130 WHERE source_file = 'HAVDEMO_B.S0001'
ASSERT VALUE differing = 0 WHERE source_file = 'HAVDEMO_B.S0001'
ASSERT VALUE numbers = 12130 WHERE source_file = 'HAVDEMO_B.S0002'
ASSERT VALUE differing = 0 WHERE source_file = 'HAVDEMO_B.S0002'
ASSERT VALUE numbers = 12130 WHERE source_file = 'HAVDEMO_B.S0003'
ASSERT VALUE differing = 0 WHERE source_file = 'HAVDEMO_B.S0003'
ASSERT VALUE numbers = 12130 WHERE source_file = 'HAVDEMO_B.S0004'
ASSERT VALUE differing = 0 WHERE source_file = 'HAVDEMO_B.S0004'
SELECT r.df_file_name                                                      AS source_file,
       COUNT(*)                                                            AS numbers,
       COUNT(*) FILTER (WHERE r.value IS DISTINCT FROM s.value)            AS differing
FROM {{zone_name}}.well_surveillance.by_report r
JOIN {{zone_name}}.well_surveillance.summary s
  ON s.keyword = r.keyword
 AND s.element_index = r.element_index
 AND s.occurrence = r.occurrence + 10 * (CAST(SUBSTR(r.df_file_name, 12, 4) AS INTEGER) - 1)
WHERE r.keyword = 'PARAMS'
GROUP BY r.df_file_name
ORDER BY r.df_file_name;


-- ============================================================================
-- 8. REPORT NUMBERS ARE IN THE FILES THEMSELVES
-- ============================================================================
-- SEQHDR is the number of the report, once in each.

ASSERT ROW_COUNT = 4
ASSERT VALUE report_no = 1 WHERE source_file = 'HAVDEMO_B.S0001'
ASSERT VALUE steps = 10 WHERE source_file = 'HAVDEMO_B.S0001'
ASSERT VALUE first_step = 0 WHERE source_file = 'HAVDEMO_B.S0001'
ASSERT VALUE last_step = 9 WHERE source_file = 'HAVDEMO_B.S0001'
ASSERT VALUE report_no = 2 WHERE source_file = 'HAVDEMO_B.S0002'
ASSERT VALUE steps = 10 WHERE source_file = 'HAVDEMO_B.S0002'
ASSERT VALUE first_step = 10 WHERE source_file = 'HAVDEMO_B.S0002'
ASSERT VALUE last_step = 19 WHERE source_file = 'HAVDEMO_B.S0002'
ASSERT VALUE report_no = 3 WHERE source_file = 'HAVDEMO_B.S0003'
ASSERT VALUE steps = 10 WHERE source_file = 'HAVDEMO_B.S0003'
ASSERT VALUE first_step = 20 WHERE source_file = 'HAVDEMO_B.S0003'
ASSERT VALUE last_step = 29 WHERE source_file = 'HAVDEMO_B.S0003'
ASSERT VALUE report_no = 4 WHERE source_file = 'HAVDEMO_B.S0004'
ASSERT VALUE steps = 10 WHERE source_file = 'HAVDEMO_B.S0004'
ASSERT VALUE first_step = 30 WHERE source_file = 'HAVDEMO_B.S0004'
ASSERT VALUE last_step = 39 WHERE source_file = 'HAVDEMO_B.S0004'
SELECT df_file_name                                                        AS source_file,
       CAST(MAX(CASE WHEN keyword = 'SEQHDR' THEN value END) AS BIGINT)    AS report_no,
       COUNT(*) FILTER (WHERE keyword = 'MINISTEP')                        AS steps,
       CAST(MIN(CASE WHEN keyword = 'MINISTEP' THEN value END) AS BIGINT)  AS first_step,
       CAST(MAX(CASE WHEN keyword = 'MINISTEP' THEN value END) AS BIGINT)  AS last_step
FROM {{zone_name}}.well_surveillance.by_report
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 9. FOUR FORMATION TESTS
-- ============================================================================
-- Each array of an RFT file comes once a test, so a test is an occurrence. The
-- second place of WELLETC is the well.

ASSERT ROW_COUNT = 4
ASSERT VALUE well = 'OP-1' WHERE test_no = 0
ASSERT VALUE days = 0.0 WHERE test_no = 0
ASSERT VALUE test_year = 2031 WHERE test_no = 0
ASSERT VALUE connections = 12 WHERE test_no = 0
ASSERT VALUE lowest_pressure = 248.0 WHERE test_no = 0
ASSERT VALUE highest_pressure = 253.8 WHERE test_no = 0
ASSERT VALUE well = 'OP-2' WHERE test_no = 1
ASSERT VALUE days = 91.25 WHERE test_no = 1
ASSERT VALUE test_year = 2031 WHERE test_no = 1
ASSERT VALUE connections = 12 WHERE test_no = 1
ASSERT VALUE lowest_pressure = 245.9 WHERE test_no = 1
ASSERT VALUE highest_pressure = 252.3 WHERE test_no = 1
ASSERT VALUE well = 'OP-1' WHERE test_no = 2
ASSERT VALUE days = 182.5 WHERE test_no = 2
ASSERT VALUE test_year = 2031 WHERE test_no = 2
ASSERT VALUE connections = 12 WHERE test_no = 2
ASSERT VALUE lowest_pressure = 238.75 WHERE test_no = 2
ASSERT VALUE highest_pressure = 244.55 WHERE test_no = 2
ASSERT VALUE well = 'OP-2' WHERE test_no = 3
ASSERT VALUE days = 365.0 WHERE test_no = 3
ASSERT VALUE test_year = 2032 WHERE test_no = 3
ASSERT VALUE connections = 12 WHERE test_no = 3
ASSERT VALUE lowest_pressure = 231.4 WHERE test_no = 3
ASSERT VALUE highest_pressure = 237.8 WHERE test_no = 3
SELECT t.occurrence                                                        AS test_no,
       w.text                                                              AS well,
       ROUND(t.value, 2)                                                   AS days,
       CAST(y.value AS BIGINT)                                             AS test_year,
       COUNT(*)                                                            AS connections,
       ROUND(MIN(p.value), 3)                                              AS lowest_pressure,
       ROUND(MAX(p.value), 3)                                              AS highest_pressure
FROM {{zone_name}}.well_surveillance.rft t
JOIN {{zone_name}}.well_surveillance.rft w
  ON w.keyword = 'WELLETC' AND w.element_index = 1 AND w.occurrence = t.occurrence
JOIN {{zone_name}}.well_surveillance.rft y
  ON y.keyword = 'DATE' AND y.element_index = 2 AND y.occurrence = t.occurrence
JOIN {{zone_name}}.well_surveillance.rft p
  ON p.keyword = 'PRESSURE' AND p.occurrence = t.occurrence
WHERE t.keyword = 'TIME'
GROUP BY t.occurrence, w.text, t.value, y.value
ORDER BY t.occurrence;


-- ============================================================================
-- 10. GRADIENTS, AND WHICH FLUID THEY ARE OF
-- ============================================================================
-- 0.07 bar a metre is oil and 0.1 is water. The contact is between the deepest
-- connection with oil and the shallowest with none.

ASSERT ROW_COUNT = 8
ASSERT VALUE connections = 7 WHERE test_and_fluid = '0 oil'
ASSERT VALUE bar_per_metre = 0.07 WHERE test_and_fluid = '0 oil'
ASSERT VALUE shallowest = 2400.0 WHERE test_and_fluid = '0 oil'
ASSERT VALUE deepest = 2439.0 WHERE test_and_fluid = '0 oil'
ASSERT VALUE connections = 5 WHERE test_and_fluid = '0 water'
ASSERT VALUE bar_per_metre = 0.1 WHERE test_and_fluid = '0 water'
ASSERT VALUE shallowest = 2445.5 WHERE test_and_fluid = '0 water'
ASSERT VALUE deepest = 2471.5 WHERE test_and_fluid = '0 water'
ASSERT VALUE connections = 4 WHERE test_and_fluid = '1 oil'
ASSERT VALUE bar_per_metre = 0.07 WHERE test_and_fluid = '1 oil'
ASSERT VALUE shallowest = 2420.0 WHERE test_and_fluid = '1 oil'
ASSERT VALUE deepest = 2439.5 WHERE test_and_fluid = '1 oil'
ASSERT VALUE connections = 8 WHERE test_and_fluid = '1 water'
ASSERT VALUE bar_per_metre = 0.1 WHERE test_and_fluid = '1 water'
ASSERT VALUE shallowest = 2446.0 WHERE test_and_fluid = '1 water'
ASSERT VALUE deepest = 2491.5 WHERE test_and_fluid = '1 water'
ASSERT VALUE connections = 7 WHERE test_and_fluid = '2 oil'
ASSERT VALUE bar_per_metre = 0.07 WHERE test_and_fluid = '2 oil'
ASSERT VALUE shallowest = 2400.0 WHERE test_and_fluid = '2 oil'
ASSERT VALUE deepest = 2439.0 WHERE test_and_fluid = '2 oil'
ASSERT VALUE connections = 5 WHERE test_and_fluid = '2 water'
ASSERT VALUE bar_per_metre = 0.1 WHERE test_and_fluid = '2 water'
ASSERT VALUE shallowest = 2445.5 WHERE test_and_fluid = '2 water'
ASSERT VALUE deepest = 2471.5 WHERE test_and_fluid = '2 water'
ASSERT VALUE connections = 4 WHERE test_and_fluid = '3 oil'
ASSERT VALUE bar_per_metre = 0.07 WHERE test_and_fluid = '3 oil'
ASSERT VALUE shallowest = 2420.0 WHERE test_and_fluid = '3 oil'
ASSERT VALUE deepest = 2439.5 WHERE test_and_fluid = '3 oil'
ASSERT VALUE connections = 8 WHERE test_and_fluid = '3 water'
ASSERT VALUE bar_per_metre = 0.1 WHERE test_and_fluid = '3 water'
ASSERT VALUE shallowest = 2446.0 WHERE test_and_fluid = '3 water'
ASSERT VALUE deepest = 2491.5 WHERE test_and_fluid = '3 water'
SELECT CONCAT(CAST(p.occurrence AS VARCHAR),
              CASE WHEN s.value < 0.5 THEN ' oil' ELSE ' water' END)       AS test_and_fluid,
       COUNT(*)                                                            AS connections,
       ROUND(REGR_SLOPE(p.value, d.value), 4)                              AS bar_per_metre,
       ROUND(MIN(d.value), 2)                                              AS shallowest,
       ROUND(MAX(d.value), 2)                                              AS deepest
FROM {{zone_name}}.well_surveillance.rft p
JOIN {{zone_name}}.well_surveillance.rft d
  ON d.keyword = 'DEPTH' AND d.occurrence = p.occurrence AND d.element_index = p.element_index
JOIN {{zone_name}}.well_surveillance.rft s
  ON s.keyword = 'SWAT' AND s.occurrence = p.occurrence AND s.element_index = p.element_index
WHERE p.keyword = 'PRESSURE'
GROUP BY p.occurrence, CASE WHEN s.value < 0.5 THEN ' oil' ELSE ' water' END
ORDER BY test_and_fluid;


-- ============================================================================
-- 11. A RUN THAT WAS STILL GOING
-- ============================================================================
-- The copy has 27 MINISTEP arrays and 26 PARAMS arrays that are whole. The last
-- stops inside its first record. What is whole is what the finished run has.

ASSERT ROW_COUNT = 1
ASSERT VALUE steps_begun = 27
ASSERT VALUE steps_whole = 26
ASSERT VALUE numbers = 31538
ASSERT VALUE differing = 0
SELECT COUNT(DISTINCT CASE WHEN r.keyword = 'MINISTEP' THEN r.occurrence END)   AS steps_begun,
       COUNT(DISTINCT CASE WHEN r.keyword = 'PARAMS' AND c.numbers = 1213
                           THEN r.occurrence END)                               AS steps_whole,
       COUNT(*) FILTER (WHERE r.keyword = 'PARAMS' AND c.numbers = 1213)        AS numbers,
       COUNT(*) FILTER (WHERE r.keyword = 'PARAMS' AND c.numbers = 1213
                          AND r.value IS DISTINCT FROM s.value)                 AS differing
FROM {{zone_name}}.well_surveillance.running r
JOIN (
    SELECT keyword, occurrence, COUNT(*) AS numbers
    FROM {{zone_name}}.well_surveillance.running
    GROUP BY keyword, occurrence
) c
  ON c.keyword = r.keyword AND c.occurrence = r.occurrence
LEFT JOIN {{zone_name}}.well_surveillance.summary s
  ON s.keyword = r.keyword AND s.occurrence = r.occurrence AND s.element_index = r.element_index;


-- ============================================================================
-- 12. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.well_surveillance.well_step
SELECT s.df_file_name                                                      AS source_file,
       CAST(s.occurrence AS BIGINT)                                        AS step_no,
       MAX(t.value)                                                        AS days,
       w.text                                                              AS well,
       MAX(CASE WHEN k.text = 'WOPR' THEN s.value END)                     AS oil_rate,
       MAX(CASE WHEN k.text = 'WWCT' THEN s.value END)                     AS water_cut,
       MAX(CASE WHEN k.text = 'WBHP' THEN s.value END)                     AS bhp
FROM {{zone_name}}.well_surveillance.summary s
JOIN {{zone_name}}.well_surveillance.summary t
  ON t.keyword = 'PARAMS' AND t.occurrence = s.occurrence AND t.element_index = 0
JOIN {{zone_name}}.well_surveillance.spec k
  ON k.keyword = 'KEYWORDS' AND k.element_index = s.element_index
JOIN {{zone_name}}.well_surveillance.spec w
  ON w.keyword = 'WGNAMES' AND w.element_index = s.element_index
WHERE s.keyword = 'PARAMS'
  AND k.text IN ('WOPR', 'WWCT', 'WBHP')
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.well_surveillance.well_step x
      WHERE x.source_file = s.df_file_name
  )
GROUP BY s.df_file_name, s.occurrence, w.text;


-- ============================================================================
-- 13. LOADER: THE SAME RUN AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.well_surveillance.well_step
SELECT s.df_file_name                                                      AS source_file,
       CAST(s.occurrence AS BIGINT)                                        AS step_no,
       MAX(t.value)                                                        AS days,
       w.text                                                              AS well,
       MAX(CASE WHEN k.text = 'WOPR' THEN s.value END)                     AS oil_rate,
       MAX(CASE WHEN k.text = 'WWCT' THEN s.value END)                     AS water_cut,
       MAX(CASE WHEN k.text = 'WBHP' THEN s.value END)                     AS bhp
FROM {{zone_name}}.well_surveillance.summary s
JOIN {{zone_name}}.well_surveillance.summary t
  ON t.keyword = 'PARAMS' AND t.occurrence = s.occurrence AND t.element_index = 0
JOIN {{zone_name}}.well_surveillance.spec k
  ON k.keyword = 'KEYWORDS' AND k.element_index = s.element_index
JOIN {{zone_name}}.well_surveillance.spec w
  ON w.keyword = 'WGNAMES' AND w.element_index = s.element_index
WHERE s.keyword = 'PARAMS'
  AND k.text IN ('WOPR', 'WWCT', 'WBHP')
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.well_surveillance.well_step x
      WHERE x.source_file = s.df_file_name
  )
GROUP BY s.df_file_name, s.occurrence, w.text;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE rows_kept = 120
ASSERT VALUE wells = 3
ASSERT VALUE steps = 40
ASSERT VALUE last_day = 365.0
ASSERT VALUE oil_produced = 1291700.78
ASSERT VALUE shut_in_rows = 4
ASSERT VALUE lowest_bhp = 210.75
SELECT COUNT(*)                                                            AS rows_kept,
       COUNT(DISTINCT well)                                                AS wells,
       COUNT(DISTINCT step_no)                                             AS steps,
       ROUND(MAX(days), 3)                                                 AS last_day,
       ROUND(SUM(oil_rate) * 9.125, 2)                                     AS oil_produced,
       COUNT(*) FILTER (WHERE oil_rate = 0)                                AS shut_in_rows,
       ROUND(MIN(bhp), 3)                                                  AS lowest_bhp
FROM {{zone_name}}.well_surveillance.well_step;
