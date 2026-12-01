-- ============================================================================
-- Survey Exchange by Record Type - Verification
-- ============================================================================
-- Three formats of one family, and of each the records a question is about.
--
-- Every expected value was computed by DuckDB from the files this demo ships,
-- and the post-plot positions were checked with PROJ (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. THE FIRED SOURCES
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE shots = 40
ASSERT VALUE record_types = 1
ASSERT VALUE record_type = 'S1'
ASSERT VALUE first_shot = 1001
ASSERT VALUE last_shot = 1040
ASSERT VALUE west = 454998.34
ASSERT VALUE north = 6790844.33
ASSERT VALUE latitudes = 2449.82100429
SELECT COUNT(*)                                                            AS shots,
       COUNT(DISTINCT record_type)                                         AS record_types,
       MIN(record_type)                                                    AS record_type,
       MIN(point_number)                                                   AS first_shot,
       MAX(point_number)                                                   AS last_shot,
       ROUND(MIN(easting), 2)                                              AS west,
       ROUND(MAX(northing), 2)                                             AS north,
       ROUND(SUM(latitude), 8)                                             AS latitudes
FROM {{zone_name}}.survey_exchange.sources;


-- ============================================================================
-- 2. THE SEABED NODES, WITH EVERYTHING THE RECORD SAYS
-- ============================================================================
-- fields = 'all' adds the error ellipse and what the object is called.

ASSERT ROW_COUNT = 4
ASSERT VALUE object_name = 'NRP' WHERE shot = 1001
ASSERT VALUE object_number = '1' WHERE shot = 1001
ASSERT VALUE east = 455088.34 WHERE shot = 1001
ASSERT VALUE north = 6790155.39 WHERE shot = 1001
ASSERT VALUE error_semi_major = 2.0 WHERE shot = 1001
ASSERT VALUE error_semi_minor = 1.0 WHERE shot = 1001
ASSERT VALUE error_azimuth = 150.0 WHERE shot = 1001
ASSERT VALUE error_vertical = 1.1 WHERE shot = 1001
ASSERT VALUE object_name = 'NRP' WHERE shot = 1011
ASSERT VALUE object_number = '1' WHERE shot = 1011
ASSERT VALUE east = 455214.82 WHERE shot = 1011
ASSERT VALUE north = 6790372.27 WHERE shot = 1011
ASSERT VALUE error_semi_major = 2.0 WHERE shot = 1011
ASSERT VALUE error_semi_minor = 1.0 WHERE shot = 1011
ASSERT VALUE error_azimuth = 150.0 WHERE shot = 1011
ASSERT VALUE error_vertical = 1.1 WHERE shot = 1011
ASSERT VALUE object_name = 'NRP' WHERE shot = 1021
ASSERT VALUE object_number = '1' WHERE shot = 1021
ASSERT VALUE east = 455351.36 WHERE shot = 1021
ASSERT VALUE north = 6790580.55 WHERE shot = 1021
ASSERT VALUE error_semi_major = 2.0 WHERE shot = 1021
ASSERT VALUE error_semi_minor = 1.0 WHERE shot = 1021
ASSERT VALUE error_azimuth = 150.0 WHERE shot = 1021
ASSERT VALUE error_vertical = 1.1 WHERE shot = 1021
ASSERT VALUE object_name = 'NRP' WHERE shot = 1031
ASSERT VALUE object_number = '1' WHERE shot = 1031
ASSERT VALUE east = 455462.57 WHERE shot = 1031
ASSERT VALUE north = 6790806.45 WHERE shot = 1031
ASSERT VALUE error_semi_major = 2.0 WHERE shot = 1031
ASSERT VALUE error_semi_minor = 1.0 WHERE shot = 1031
ASSERT VALUE error_azimuth = 150.0 WHERE shot = 1031
ASSERT VALUE error_vertical = 1.1 WHERE shot = 1031
SELECT point_number                                                        AS shot,
       object_name,
       object_number,
       ROUND(easting, 2)                                                   AS east,
       ROUND(northing, 2)                                                  AS north,
       error_semi_major,
       error_semi_minor,
       error_azimuth,
       error_vertical
FROM {{zone_name}}.survey_exchange.nodes
ORDER BY point_number;


-- ============================================================================
-- 3. HOW FAR THE SHOTS ARE APART
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE intervals = 39
ASSERT VALUE shortest = 20.905
ASSERT VALUE longest = 34.591
ASSERT VALUE mean_interval = 25.3571
WITH steps AS (
    SELECT point_number, easting, northing,
           LAG(easting) OVER (ORDER BY point_number)  AS before_e,
           LAG(northing) OVER (ORDER BY point_number) AS before_n
    FROM {{zone_name}}.survey_exchange.sources
)
SELECT COUNT(before_e)                                                     AS intervals,
       ROUND(MIN(SQRT(POWER(easting - before_e, 2) + POWER(northing - before_n, 2))), 3) AS shortest,
       ROUND(MAX(SQRT(POWER(easting - before_e, 2) + POWER(northing - before_n, 2))), 3) AS longest,
       ROUND(AVG(SQRT(POWER(easting - before_e, 2) + POWER(northing - before_n, 2))), 4) AS mean_interval
FROM steps;


-- ============================================================================
-- 4. WHAT THE POST-PLOT SAYS OF ITSELF
-- ============================================================================

ASSERT ROW_COUNT = 3
ASSERT RESULT SET INCLUDES (3, 'HC,1,3,0', 'CRS Number/EPSG Code/Name/Source'),
    (4, 'HC,1,3,0', 'CRS Number/EPSG Code/Name/Source'),
    (6, 'H1,1,0,0', 'Position Record Type Definition')
SELECT line_number,
       record,
       description
FROM {{zone_name}}.survey_exchange.postplot_notes
WHERE record IN ('HC,1,3,0', 'H1,1,0,0')
ORDER BY line_number;


-- ============================================================================
-- 5. THE HEADER OF THE RAW POSITIONING
-- ============================================================================

ASSERT ROW_COUNT = 6
ASSERT VALUE fields = 5 WHERE record_tag = 'H2,0,0,1'
ASSERT VALUE numbers = 2 WHERE record_tag = 'H2,0,0,1'
ASSERT VALUE first_line = 4 WHERE record_tag = 'H2,0,0,1'
ASSERT VALUE fields = 8 WHERE record_tag = 'H2,0,5,0'
ASSERT VALUE numbers = 5 WHERE record_tag = 'H2,0,5,0'
ASSERT VALUE first_line = 6 WHERE record_tag = 'H2,0,5,0'
ASSERT VALUE fields = 3 WHERE record_tag = 'H2,1,3,0'
ASSERT VALUE numbers = 2 WHERE record_tag = 'H2,1,3,0'
ASSERT VALUE first_line = 5 WHERE record_tag = 'H2,1,3,0'
ASSERT VALUE fields = 3 WHERE record_tag = 'HC,0,0,0'
ASSERT VALUE numbers = 1 WHERE record_tag = 'HC,0,0,0'
ASSERT VALUE first_line = 1 WHERE record_tag = 'HC,0,0,0'
ASSERT VALUE fields = 8 WHERE record_tag = 'HC,1,2,0'
ASSERT VALUE numbers = 5 WHERE record_tag = 'HC,1,2,0'
ASSERT VALUE first_line = 2 WHERE record_tag = 'HC,1,2,0'
ASSERT VALUE fields = 9 WHERE record_tag = 'HC,2,1,3'
ASSERT VALUE numbers = 5 WHERE record_tag = 'HC,2,1,3'
ASSERT VALUE first_line = 3 WHERE record_tag = 'HC,2,1,3'
SELECT record_tag,
       COUNT(*)                                                            AS fields,
       COUNT(value)                                                        AS numbers,
       MIN(line)                                                           AS first_line
FROM {{zone_name}}.survey_exchange.header
GROUP BY record_tag
ORDER BY record_tag;


-- ============================================================================
-- 6. THE OBSERVATIONS WITHOUT IT
-- ============================================================================

ASSERT ROW_COUNT = 2
ASSERT VALUE records = 118 WHERE record_class = 'E2'
ASSERT VALUE kinds = 2 WHERE record_class = 'E2'
ASSERT VALUE fields = 885 WHERE record_class = 'E2'
ASSERT VALUE numbers = 590 WHERE record_class = 'E2'
ASSERT VALUE records = 6 WHERE record_class = 'T2'
ASSERT VALUE kinds = 1 WHERE record_class = 'T2'
ASSERT VALUE fields = 24 WHERE record_class = 'T2'
ASSERT VALUE numbers = 12 WHERE record_class = 'T2'
SELECT record_class,
       COUNT(DISTINCT line)                                                AS records,
       COUNT(DISTINCT record_tag)                                          AS kinds,
       COUNT(*)                                                            AS fields,
       COUNT(value)                                                        AS numbers
FROM {{zone_name}}.survey_exchange.observations
GROUP BY record_class
ORDER BY record_class;


-- ============================================================================
-- 7. THE TIDE
-- ============================================================================
-- Field 7 of T2,0,5,2 is the height.

ASSERT ROW_COUNT = 1
ASSERT VALUE readings = 6
ASSERT VALUE lowest = 0.84
ASSERT VALUE highest = 0.99
ASSERT VALUE mean_tide = 0.915
SELECT COUNT(value)                                                        AS readings,
       MIN(value)                                                          AS lowest,
       MAX(value)                                                          AS highest,
       ROUND(AVG(value), 4)                                                AS mean_tide
FROM {{zone_name}}.survey_exchange.observations
WHERE record_tag = 'T2,0,5,2'
  AND field_number = 7;


-- ============================================================================
-- 8. BIN NODES AND PERIMETER
-- ============================================================================

ASSERT ROW_COUNT = 2
ASSERT VALUE points = 99 WHERE what = 'bin nodes'
ASSERT VALUE first_i = 1000.0 WHERE what = 'bin nodes'
ASSERT VALUE last_j = 2080.0 WHERE what = 'bin nodes'
ASSERT VALUE west = 455000.0 WHERE what = 'bin nodes'
ASSERT VALUE north = 6791732.05 WHERE what = 'bin nodes'
ASSERT VALUE points = 4 WHERE what = 'perimeter'
ASSERT VALUE first_i = 1000.0 WHERE what = 'perimeter'
ASSERT VALUE last_j = 2080.0 WHERE what = 'perimeter'
ASSERT VALUE west = 455000.0 WHERE what = 'perimeter'
ASSERT VALUE north = 6791732.05 WHERE what = 'perimeter'
SELECT 'bin nodes' AS what,
       COUNT(*)                                                            AS points,
       MIN(bin_i)                                                          AS first_i,
       MAX(bin_j)                                                          AS last_j,
       ROUND(MIN(easting), 2)                                              AS west,
       ROUND(MAX(northing), 2)                                             AS north
FROM {{zone_name}}.survey_exchange.bin_nodes
UNION ALL
SELECT 'perimeter',
       COUNT(*),
       MIN(bin_i),
       MAX(bin_j),
       ROUND(MIN(easting), 2),
       ROUND(MAX(northing), 2)
FROM {{zone_name}}.survey_exchange.perimeter
ORDER BY what;


-- ============================================================================
-- 9. A CORNER OF THE PERIMETER IS A NODE
-- ============================================================================

ASSERT ROW_COUNT = 4
ASSERT VALUE nodes_there = 1 WHERE point_number = 1
ASSERT VALUE apart_e = 0.0 WHERE point_number = 1
ASSERT VALUE apart_n = 0.0 WHERE point_number = 1
ASSERT VALUE nodes_there = 1 WHERE point_number = 2
ASSERT VALUE apart_e = 0.0 WHERE point_number = 2
ASSERT VALUE apart_n = 0.0 WHERE point_number = 2
ASSERT VALUE nodes_there = 1 WHERE point_number = 3
ASSERT VALUE apart_e = 0.0 WHERE point_number = 3
ASSERT VALUE apart_n = 0.0 WHERE point_number = 3
ASSERT VALUE nodes_there = 1 WHERE point_number = 4
ASSERT VALUE apart_e = 0.0 WHERE point_number = 4
ASSERT VALUE apart_n = 0.0 WHERE point_number = 4
SELECT p.point_number,
       COUNT(*)                                                            AS nodes_there,
       ROUND(MAX(ABS(p.easting - b.easting)), 2)                           AS apart_e,
       ROUND(MAX(ABS(p.northing - b.northing)), 2)                         AS apart_n
FROM {{zone_name}}.survey_exchange.perimeter p
JOIN {{zone_name}}.survey_exchange.bin_nodes b
  ON b.bin_i = p.bin_i
 AND b.bin_j = p.bin_j
GROUP BY p.point_number
ORDER BY p.point_number;


-- ============================================================================
-- 10. A HEADER THAT CALLS THE MAP THE BIN GRID
-- ============================================================================
-- Believed, it gives bins of half a million. Which slot is the grid can be said.

ASSERT ROW_COUNT = 2
ASSERT VALUE nodes = 99 WHERE read_as = 'as declared'
ASSERT VALUE lowest_i = 455000.0 WHERE read_as = 'as declared'
ASSERT VALUE highest_i = 457082.53 WHERE read_as = 'as declared'
ASSERT VALUE lowest_e = 1000.0 WHERE read_as = 'as declared'
ASSERT VALUE nodes = 99 WHERE read_as = 'corrected'
ASSERT VALUE lowest_i = 1000.0 WHERE read_as = 'corrected'
ASSERT VALUE highest_i = 1100.0 WHERE read_as = 'corrected'
ASSERT VALUE lowest_e = 455000.0 WHERE read_as = 'corrected'
SELECT 'as declared' AS read_as,
       COUNT(*)                                                            AS nodes,
       MIN(bin_i)                                                          AS lowest_i,
       MAX(bin_i)                                                          AS highest_i,
       MIN(easting)                                                        AS lowest_e
FROM {{zone_name}}.survey_exchange.as_declared
UNION ALL
SELECT 'corrected',
       COUNT(*),
       MIN(bin_i),
       MAX(bin_i),
       MIN(easting)
FROM {{zone_name}}.survey_exchange.corrected
ORDER BY read_as;


-- ============================================================================
-- 11. THE CORRECTED GRID IS THE GRID
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE nodes = 99
ASSERT VALUE elsewhere = 0
SELECT COUNT(*)                                                            AS nodes,
       COUNT(*) FILTER (WHERE (c.easting IS DISTINCT FROM b.easting)
                           OR (c.northing IS DISTINCT FROM b.northing))    AS elsewhere
FROM {{zone_name}}.survey_exchange.corrected c
JOIN {{zone_name}}.survey_exchange.bin_nodes b
  ON b.bin_i = c.bin_i
 AND b.bin_j = c.bin_j;


-- ============================================================================
-- 12. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.survey_exchange.shot_register
SELECT s.df_file_name                                                      AS source_file,
       s.line_name                                                         AS line_name,
       CAST(s.point_number AS BIGINT)                                      AS shot,
       s.easting                                                           AS easting,
       s.northing                                                          AS northing
FROM {{zone_name}}.survey_exchange.sources s
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.survey_exchange.shot_register r
    WHERE r.source_file = s.df_file_name
);


-- ============================================================================
-- 13. LOADER: THE SAME RUN AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.survey_exchange.shot_register
SELECT s.df_file_name                                                      AS source_file,
       s.line_name                                                         AS line_name,
       CAST(s.point_number AS BIGINT)                                      AS shot,
       s.easting                                                           AS easting,
       s.northing                                                          AS northing
FROM {{zone_name}}.survey_exchange.sources s
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.survey_exchange.shot_register r
    WHERE r.source_file = s.df_file_name
);


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE shots = 40
ASSERT VALUE lines = 1
ASSERT VALUE first_shot = 1001
ASSERT VALUE last_shot = 1040
ASSERT VALUE eastings = 18209820.61
SELECT COUNT(*)                                                            AS shots,
       COUNT(DISTINCT line_name)                                           AS lines,
       MIN(shot)                                                           AS first_shot,
       MAX(shot)                                                           AS last_shot,
       ROUND(SUM(easting), 2)                                              AS eastings
FROM {{zone_name}}.survey_exchange.shot_register;
