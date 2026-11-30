-- ============================================================================
-- Survey Fleet Track Feeds - Verification
-- ============================================================================
-- 168 reports of four vessels over two days, 164 with a fix.
--
-- Every expected value was computed by GDAL and DuckDB from the files this
-- demo ships (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. TWO KINDS OF SEQUENCE, ONE TABLE
-- ============================================================================

ASSERT ROW_COUNT = 2
ASSERT RESULT SET INCLUDES ('2026-08-11_positions.geojsonl', 84, 82, 11000, 11311), ('2026-08-12_positions.geojsonseq', 84, 82, 12000, 12311)
SELECT df_file_name,
       COUNT(*)                                        AS reports,
       COUNT(geometry)                                 AS fixes,
       MIN(CAST(properties_report AS BIGINT))          AS first_report,
       MAX(CAST(properties_report AS BIGINT))          AS last_report
FROM {{zone_name}}.fleet_tracking.positions
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 2. THE FLEET
-- ============================================================================
-- Names with an accent, a Scandinavian letter and quotation marks in them.

ASSERT ROW_COUNT = 4
ASSERT VALUE reports = 60 WHERE vessel = 'Ramform Nord'
ASSERT VALUE mean_speed = 4.5 WHERE vessel = 'Ramform Nord'
ASSERT VALUE on_line = 40 WHERE vessel = 'Ramform Nord'
ASSERT VALUE reports = 60 WHERE vessel = 'Havørn'
ASSERT VALUE mean_speed = 4.6 WHERE vessel = 'Havørn'
ASSERT VALUE reports = 24 WHERE vessel = 'Ø-Guard 3'
ASSERT VALUE speeds = 20 WHERE vessel = 'Ø-Guard 3'
ASSERT VALUE mean_speed = 4.67 WHERE vessel = 'Ø-Guard 3'
ASSERT VALUE on_line = 0 WHERE vessel = 'Ø-Guard 3'
ASSERT VALUE reports = 24 WHERE vessel = 'Tekla "T"'
ASSERT VALUE role = 'supply' WHERE vessel = 'Tekla "T"'
SELECT properties_vessel                                                          AS vessel,
       MIN(properties_role)                                                       AS role,
       COUNT(*)                                                                   AS reports,
       COUNT(properties_speed_kn)                                                 AS speeds,
       ROUND(AVG(CAST(properties_speed_kn AS DOUBLE)), 4)                         AS mean_speed,
       COUNT(*) FILTER (WHERE CAST(properties_on_line AS BOOLEAN))                AS on_line
FROM {{zone_name}}.fleet_tracking.positions
GROUP BY properties_vessel
ORDER BY properties_vessel;


-- ============================================================================
-- 3. WHERE NOBODY KNEW
-- ============================================================================
-- Four reports with no geometry, all the guard vessel's.

ASSERT ROW_COUNT = 4
ASSERT RESULT SET INCLUDES (11204, 'Ø-Guard 3'), (11205, 'Ø-Guard 3'), (12204, 'Ø-Guard 3'), (12205, 'Ø-Guard 3')
SELECT CAST(properties_report AS BIGINT)  AS report,
       properties_vessel                  AS vessel
FROM {{zone_name}}.fleet_tracking.positions
WHERE geometry IS NULL
ORDER BY report;


-- ============================================================================
-- 4. ONE REPORT
-- ============================================================================
-- The geometry is the GeoJSON it was, coordinates and all.

ASSERT ROW_COUNT = 1
ASSERT VALUE vessel = 'Havørn'
ASSERT VALUE speed_kn = 4.6
ASSERT VALUE is_point = true
ASSERT VALUE has_longitude = true
ASSERT VALUE has_latitude = true
SELECT properties_vessel                       AS vessel,
       CAST(properties_speed_kn AS DOUBLE)     AS speed_kn,
       geometry LIKE '%Point%'                 AS is_point,
       geometry LIKE '%2.34%'                  AS has_longitude,
       geometry LIKE '%61.125%'                AS has_latitude
FROM {{zone_name}}.fleet_tracking.positions
WHERE CAST(properties_report AS BIGINT) = 12107;


-- ============================================================================
-- 5. THE SAIL LINES
-- ============================================================================

ASSERT ROW_COUNT = 4
ASSERT RESULT SET INCLUDES ('SL-1101', 'Ramform Nord', 411, 'LineString'), ('SL-1102', 'Havørn', 431, 'LineString'), ('SL-1201', 'Ramform Nord', 412, 'LineString'), ('SL-1202', 'Havørn', 432, 'LineString')
SELECT properties_sail_line                 AS sail_line,
       properties_vessel                    AS vessel,
       CAST(properties_shots AS BIGINT)     AS shots,
       CASE WHEN geometry LIKE '%LineString%' THEN 'LineString' END  AS kind
FROM {{zone_name}}.fleet_tracking.sail_lines
ORDER BY sail_line;


-- ============================================================================
-- 6. REPORTS ON EACH LINE
-- ============================================================================
-- Joined on the vessel and the day, which is in the file's name.

ASSERT ROW_COUNT = 4
ASSERT VALUE reports = 20 WHERE sail_line = 'SL-1101'
ASSERT VALUE reports = 20 WHERE sail_line = 'SL-1102'
ASSERT VALUE reports = 20 WHERE sail_line = 'SL-1201'
ASSERT VALUE reports = 20 WHERE sail_line = 'SL-1202'
SELECT s.properties_sail_line  AS sail_line,
       COUNT(*)                AS reports
FROM {{zone_name}}.fleet_tracking.sail_lines s
JOIN {{zone_name}}.fleet_tracking.positions p
  ON p.properties_vessel = s.properties_vessel
 AND LEFT(p.df_file_name, 10) = LEFT(s.df_file_name, 10)
WHERE CAST(p.properties_on_line AS BOOLEAN)
GROUP BY s.properties_sail_line
ORDER BY sail_line;


-- ============================================================================
-- 7. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.fleet_tracking.fleet_log
SELECT CAST(p.properties_report AS BIGINT)       AS report_id,
       p.properties_vessel                       AS vessel,
       p.properties_role                         AS role,
       LEFT(p.df_file_name, 10)                  AS reported_on,
       CAST(p.properties_speed_kn AS DOUBLE)     AS speed_kn,
       CAST(p.properties_on_line AS BOOLEAN)     AS is_on_line,
       p.geometry IS NOT NULL                    AS has_fix
FROM {{zone_name}}.fleet_tracking.positions p
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.fleet_tracking.fleet_log l
    WHERE l.reported_on = LEFT(p.df_file_name, 10)
);


-- ============================================================================
-- 8. LOADER: THE SAME FEEDS AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.fleet_tracking.fleet_log
SELECT CAST(p.properties_report AS BIGINT)       AS report_id,
       p.properties_vessel                       AS vessel,
       p.properties_role                         AS role,
       LEFT(p.df_file_name, 10)                  AS reported_on,
       CAST(p.properties_speed_kn AS DOUBLE)     AS speed_kn,
       CAST(p.properties_on_line AS BOOLEAN)     AS is_on_line,
       p.geometry IS NOT NULL                    AS has_fix
FROM {{zone_name}}.fleet_tracking.positions p
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.fleet_tracking.fleet_log l
    WHERE l.reported_on = LEFT(p.df_file_name, 10)
);


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE reports = 168
ASSERT VALUE vessels = 4
ASSERT VALUE fixes = 164
ASSERT VALUE on_line = 80
ASSERT VALUE speed_sum = 747.4
ASSERT VALUE distinct_reports = 168
SELECT COUNT(*)                                AS reports,
       COUNT(DISTINCT vessel)                  AS vessels,
       COUNT(*) FILTER (WHERE has_fix)         AS fixes,
       COUNT(*) FILTER (WHERE is_on_line)      AS on_line,
       ROUND(SUM(speed_kn), 1)                 AS speed_sum,
       COUNT(DISTINCT report_id)               AS distinct_reports
FROM {{zone_name}}.fleet_tracking.fleet_log;
