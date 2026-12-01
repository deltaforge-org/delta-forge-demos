-- ============================================================================
-- Legacy Navigation Datum Audit - Verification
-- ============================================================================
-- 516 positions of 43 lines, real and unchanged, against PROJ.
--
-- Every expected value was computed by PROJ and DuckDB from the files this demo
-- ships (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. TWO SURVEYS
-- ============================================================================

ASSERT ROW_COUNT = 2
ASSERT VALUE positions = 349 WHERE source_file = 'a1sp1k.seg'
ASSERT VALUE lines = 10 WHERE source_file = 'a1sp1k.seg'
ASSERT VALUE first_point = 11 WHERE source_file = 'a1sp1k.seg'
ASSERT VALUE last_point = 45601 WHERE source_file = 'a1sp1k.seg'
ASSERT VALUE south = 40.525667 WHERE source_file = 'a1sp1k.seg'
ASSERT VALUE north = 40.614717 WHERE source_file = 'a1sp1k.seg'
ASSERT VALUE west = -73.505525 WHERE source_file = 'a1sp1k.seg'
ASSERT VALUE east = -73.227181 WHERE source_file = 'a1sp1k.seg'
ASSERT VALUE positions = 167 WHERE source_file = 'fire200.seg'
ASSERT VALUE lines = 33 WHERE source_file = 'fire200.seg'
ASSERT VALUE first_point = 1 WHERE source_file = 'fire200.seg'
ASSERT VALUE last_point = 1134 WHERE source_file = 'fire200.seg'
ASSERT VALUE south = 40.515678 WHERE source_file = 'fire200.seg'
ASSERT VALUE north = 40.665219 WHERE source_file = 'fire200.seg'
ASSERT VALUE west = -73.245425 WHERE source_file = 'fire200.seg'
ASSERT VALUE east = -73.028542 WHERE source_file = 'fire200.seg'
SELECT df_file_name                                                        AS source_file,
       COUNT(*)                                                            AS positions,
       COUNT(DISTINCT line_name)                                           AS lines,
       MIN(point_number)                                                   AS first_point,
       MAX(point_number)                                                   AS last_point,
       ROUND(MIN(latitude), 6)                                             AS south,
       ROUND(MAX(latitude), 6)                                             AS north,
       ROUND(MIN(longitude), 6)                                            AS west,
       ROUND(MAX(longitude), 6)                                            AS east
FROM {{zone_name}}.datum_audit.positions
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 2. SECONDS WITH BLANKS IN THEM
-- ============================================================================
-- 4033  50N is 40 degrees, 33 minutes and half a second. The columns of a
-- fixed-width format are its meaning, and some of these are blank.

ASSERT ROW_COUNT = 4
ASSERT VALUE latitude = 40.55013889 WHERE point_number = 31
ASSERT VALUE longitude = -73.50283889 WHERE point_number = 31
ASSERT VALUE easting = 626771.0 WHERE point_number = 31
ASSERT VALUE northing = 4489686.0 WHERE point_number = 31
ASSERT VALUE latitude = 40.55038056 WHERE point_number = 1001
ASSERT VALUE longitude = -73.49616944 WHERE point_number = 1001
ASSERT VALUE easting = 627336.0 WHERE point_number = 1001
ASSERT VALUE northing = 4489722.0 WHERE point_number = 1001
ASSERT VALUE latitude = 40.55068333 WHERE point_number = 2001
ASSERT VALUE longitude = -73.48921944 WHERE point_number = 2001
ASSERT VALUE easting = 627924.0 WHERE point_number = 2001
ASSERT VALUE northing = 4489766.0 WHERE point_number = 2001
ASSERT VALUE latitude = 40.55095278 WHERE point_number = 3001
ASSERT VALUE longitude = -73.48231667 WHERE point_number = 3001
ASSERT VALUE easting = 628508.0 WHERE point_number = 3001
ASSERT VALUE northing = 4489806.0 WHERE point_number = 3001
SELECT point_number,
       ROUND(latitude, 8)                                                  AS latitude,
       ROUND(longitude, 8)                                                 AS longitude,
       easting,
       northing
FROM {{zone_name}}.datum_audit.positions
WHERE line_name = 'l47f1'
  AND point_number IN (31, 1001, 2001, 3001)
ORDER BY point_number;


-- ============================================================================
-- 3. WHAT THE HEADERS SAY
-- ============================================================================
-- Both say NAD83, and the second names another spheroid in the same breath.

ASSERT ROW_COUNT = 6
ASSERT RESULT SET INCLUDES ('a1sp1k.seg', 2, 'SPHEROID: GRS 80 (NAD83)'),
    ('a1sp1k.seg', 4, 'ZONE: 18'),
    ('a1sp1k.seg', 7, 'UNITS: meters'),
    ('fire200.seg', 2, 'SPHEROID: Clarke 80 (NAD83)'),
    ('fire200.seg', 4, 'ZONE: 18'),
    ('fire200.seg', 7, 'UNITS: meters')
SELECT df_file_name                                                        AS source_file,
       line_number,
       value
FROM {{zone_name}}.datum_audit.headers
WHERE value LIKE 'SPHEROID%'
   OR value LIKE 'ZONE%'
   OR value LIKE 'UNITS%'
ORDER BY df_file_name, line_number;


-- ============================================================================
-- 4. ANGLES AGAINST THE MAP, ON THREE ELLIPSOIDS
-- ============================================================================
-- On GRS 80, which is NAD83's, every position is 211 m from where its angle is.
-- On Clarke 1866, which is NAD27's, none is farther than the rounding of a map
-- coordinate to a metre. The headers are wrong.

ASSERT ROW_COUNT = 2
ASSERT VALUE positions = 349 WHERE source_file = 'a1sp1k.seg'
ASSERT VALUE worst_clarke_1866 = 0.76 WHERE source_file = 'a1sp1k.seg'
ASSERT VALUE mean_grs_80 = 211.1 WHERE source_file = 'a1sp1k.seg'
ASSERT VALUE mean_clarke_1880 = 91.8 WHERE source_file = 'a1sp1k.seg'
ASSERT VALUE positions = 167 WHERE source_file = 'fire200.seg'
ASSERT VALUE worst_clarke_1866 = 0.71 WHERE source_file = 'fire200.seg'
ASSERT VALUE mean_grs_80 = 211.2 WHERE source_file = 'fire200.seg'
ASSERT VALUE mean_clarke_1880 = 91.9 WHERE source_file = 'fire200.seg'
SELECT p.df_file_name                                                      AS source_file,
       COUNT(*)                                                            AS positions,
       ROUND(MAX(SQRT(POWER(p.easting - CAST(r.clrk66_e AS DOUBLE), 2)
                      + POWER(p.northing - CAST(r.clrk66_n AS DOUBLE), 2))), 2)  AS worst_clarke_1866,
       ROUND(AVG(SQRT(POWER(p.easting - CAST(r.grs80_e AS DOUBLE), 2)
                      + POWER(p.northing - CAST(r.grs80_n AS DOUBLE), 2))), 1)   AS mean_grs_80,
       ROUND(AVG(SQRT(POWER(p.easting - CAST(r.clrk80_e AS DOUBLE), 2)
                      + POWER(p.northing - CAST(r.clrk80_n AS DOUBLE), 2))), 1)  AS mean_clarke_1880
FROM {{zone_name}}.datum_audit.positions p
JOIN {{zone_name}}.datum_audit.reference r
  ON r.source_file = p.df_file_name
 AND r.line_name = p.line_name
 AND CAST(r.point_number AS INTEGER) = p.point_number
 AND CAST(r.map_e AS DOUBLE) = p.easting
 AND CAST(r.map_n AS DOUBLE) = p.northing
GROUP BY p.df_file_name
ORDER BY p.df_file_name;


-- ============================================================================
-- 5. HOW MANY ARE WITHIN A METRE
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE positions = 516
ASSERT VALUE within_on_clarke_1866 = 516
ASSERT VALUE within_on_grs_80 = 0
ASSERT VALUE within_on_clarke_1880 = 0
SELECT COUNT(*)                                                            AS positions,
       COUNT(*) FILTER (WHERE SQRT(POWER(p.easting - CAST(r.clrk66_e AS DOUBLE), 2)
                                   + POWER(p.northing - CAST(r.clrk66_n AS DOUBLE), 2)) < 1) AS within_on_clarke_1866,
       COUNT(*) FILTER (WHERE SQRT(POWER(p.easting - CAST(r.grs80_e AS DOUBLE), 2)
                                   + POWER(p.northing - CAST(r.grs80_n AS DOUBLE), 2)) < 1)  AS within_on_grs_80,
       COUNT(*) FILTER (WHERE SQRT(POWER(p.easting - CAST(r.clrk80_e AS DOUBLE), 2)
                                   + POWER(p.northing - CAST(r.clrk80_n AS DOUBLE), 2)) < 1) AS within_on_clarke_1880
FROM {{zone_name}}.datum_audit.positions p
JOIN {{zone_name}}.datum_audit.reference r
  ON r.source_file = p.df_file_name
 AND r.line_name = p.line_name
 AND CAST(r.point_number AS INTEGER) = p.point_number
 AND CAST(r.map_e AS DOUBLE) = p.easting
 AND CAST(r.map_n AS DOUBLE) = p.northing;


-- ============================================================================
-- 6. THE LONGEST LINES
-- ============================================================================
-- Along the map coordinates, from point to point.

ASSERT ROW_COUNT = 4
ASSERT RESULT SET INCLUDES ('l49f1', 39, 23.38),
    ('l50f1', 47, 23.179),
    ('l52f1', 33, 22.014),
    ('l48f1', 40, 21.774)
WITH steps AS (
    SELECT df_file_name, line_name, point_number, easting, northing,
           LAG(easting) OVER (PARTITION BY df_file_name, line_name ORDER BY point_number)  AS before_e,
           LAG(northing) OVER (PARTITION BY df_file_name, line_name ORDER BY point_number) AS before_n
    FROM {{zone_name}}.datum_audit.positions
    WHERE df_file_name = 'a1sp1k.seg'
)
SELECT line_name,
       COUNT(*)                                                            AS positions,
       ROUND(SUM(SQRT(POWER(easting - before_e, 2) + POWER(northing - before_n, 2))) / 1000, 3) AS kilometres
FROM steps
GROUP BY line_name
ORDER BY kilometres DESC, line_name
LIMIT 4;


-- ============================================================================
-- 7. POSITIONS THAT ARE THERE TWICE
-- ============================================================================
-- The second survey has six shots that were recorded twice.

ASSERT ROW_COUNT = 6
ASSERT RESULT SET INCLUDES ('line41f1', 1, 2, 1),
    ('line41f1', 183, 2, 1),
    ('line41f2', 1, 2, 1),
    ('line41f2', 154, 2, 1),
    ('line46b', 1, 2, 1),
    ('line46b', 54, 2, 1)
SELECT line_name,
       point_number,
       COUNT(*)                                                            AS times,
       COUNT(DISTINCT easting)                                             AS places
FROM {{zone_name}}.datum_audit.positions
GROUP BY df_file_name, line_name, point_number
HAVING COUNT(*) > 1
ORDER BY line_name, point_number;


-- ============================================================================
-- 8. THE DIALECT, FOUND AND STATED
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE positions = 516
ASSERT VALUE lines = 43
ASSERT VALUE latitudes = 20936.559797
ASSERT VALUE eastings = 333141799.0
ASSERT VALUE latitudes_found = 20936.559797
SELECT COUNT(*)                                                            AS positions,
       COUNT(DISTINCT s.line_name)                                         AS lines,
       ROUND(SUM(s.latitude), 6)                                           AS latitudes,
       ROUND(SUM(s.easting), 0)                                            AS eastings,
       (SELECT ROUND(SUM(latitude), 6) FROM {{zone_name}}.datum_audit.positions) AS latitudes_found
FROM {{zone_name}}.datum_audit.stated s;


-- ============================================================================
-- 9. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.datum_audit.line_audit
SELECT p.df_file_name                                                      AS source_file,
       p.line_name                                                         AS line_name,
       COUNT(*)                                                            AS positions,
       CAST(MIN(p.point_number) AS BIGINT)                                 AS first_point,
       CAST(MAX(p.point_number) AS BIGINT)                                 AS last_point
FROM {{zone_name}}.datum_audit.positions p
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.datum_audit.line_audit a
    WHERE a.source_file = p.df_file_name
)
GROUP BY p.df_file_name, p.line_name;


-- ============================================================================
-- 10. LOADER: THE SAME RUN AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.datum_audit.line_audit
SELECT p.df_file_name                                                      AS source_file,
       p.line_name                                                         AS line_name,
       COUNT(*)                                                            AS positions,
       CAST(MIN(p.point_number) AS BIGINT)                                 AS first_point,
       CAST(MAX(p.point_number) AS BIGINT)                                 AS last_point
FROM {{zone_name}}.datum_audit.positions p
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.datum_audit.line_audit a
    WHERE a.source_file = p.df_file_name
)
GROUP BY p.df_file_name, p.line_name;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE lines = 43
ASSERT VALUE files = 2
ASSERT VALUE positions = 516
ASSERT VALUE most_on_a_line = 47
ASSERT VALUE highest_point = 45601
SELECT COUNT(*)                                                            AS lines,
       COUNT(DISTINCT source_file)                                         AS files,
       CAST(SUM(positions) AS BIGINT)                                      AS positions,
       MAX(positions)                                                      AS most_on_a_line,
       MAX(last_point)                                                     AS highest_point
FROM {{zone_name}}.datum_audit.line_audit;
