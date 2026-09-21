-- ============================================================================
-- 4D Source Repeatability: UKOOA P1/90 Base, IOGP P1/11 Monitor - Verification
-- ============================================================================
-- Two deliveries of navigation for one preplot line:
--
--   1998-06-14  base      P1/90   40 S records, shot points 1001 to 1040
--   2026-08-03  monitor   P1/11   40 S1 source records and 4 P1 records for
--                                 the vessel's navigation reference point
--
-- Both surveys aimed at the same preplot: 25 m between shot points on a
-- bearing of 30 degrees, WGS 84 / UTM zone 31N.
--
-- Three properties decide whether a reader gets this right, and all three
-- are asserted here:
--
--   1. The dialect is decided per file. A P1/11 file read as a card image
--      returns nonsense, and a P1/90 file read as comma separated returns one
--      field per line.
--   2. P1/11 degrees are decimal and P1/90 degrees are packed. Read through
--      the packed parser, 61.24171231 becomes 61 degrees 24 minutes 17
--      seconds, eighteen kilometres north, and still looks like a place.
--   3. One schema serves both, so the two surveys join on the shot point.
--
-- Every expected value was computed by compute_proofs.py, a second reader for
-- both dialects written from the standards rather than from the engine's.
-- ============================================================================


-- ============================================================================
-- 1. WHAT DISCOVER DECIDED
-- ============================================================================
-- Both files are navigation, one fixed width and one comma separated, and
-- they agree on the format.

DISCOVER {{zone_name}}.four_d_monitoring.navigation
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true)
    PRINT;


-- ============================================================================
-- 2. TWO DIALECTS, ONE TABLE
-- ============================================================================
-- The record type is the identifier as each dialect writes it: S in the card
-- image, S1 and P1 in P1/11. The positioning object's short name exists only
-- in P1/11, SRC1 for the source and NRP for the navigation reference point;
-- the card image has no field for it, so it is NULL there rather than
-- invented.

ASSERT ROW_COUNT = 3
ASSERT VALUE positions = 40 WHERE df_file_name = '1998-06-14_hw98_base_1001.p190'
ASSERT VALUE line_name = 'HW98-1001' WHERE df_file_name = '1998-06-14_hw98_base_1001.p190'
ASSERT VALUE named_objects = 0 WHERE df_file_name = '1998-06-14_hw98_base_1001.p190'
ASSERT VALUE day_of_year = 165 WHERE df_file_name = '1998-06-14_hw98_base_1001.p190'
ASSERT VALUE positions = 40 WHERE df_file_name = '2026-08-03_hw26m_monitor_1001.p111' AND record_type = 'S1'
ASSERT VALUE object_name = 'SRC1' WHERE df_file_name = '2026-08-03_hw26m_monitor_1001.p111' AND record_type = 'S1'
ASSERT VALUE positions = 4 WHERE df_file_name = '2026-08-03_hw26m_monitor_1001.p111' AND record_type = 'P1'
ASSERT VALUE object_name = 'NRP' WHERE df_file_name = '2026-08-03_hw26m_monitor_1001.p111' AND record_type = 'P1'
ASSERT VALUE day_of_year = 215 WHERE df_file_name = '2026-08-03_hw26m_monitor_1001.p111' AND record_type = 'S1'
SELECT df_file_name,
       record_type,
       COUNT(*)              AS positions,
       MIN(line_name)        AS line_name,
       MIN(object_name)      AS object_name,
       COUNT(object_name)    AS named_objects,
       MIN(day_of_year)      AS day_of_year
FROM {{zone_name}}.four_d_monitoring.navigation
GROUP BY df_file_name, record_type
ORDER BY df_file_name, record_type;


-- ============================================================================
-- 3. DECIMAL DEGREES FROM BOTH, PACKED AND UNPACKED
-- ============================================================================
-- All 84 positions sit between 61.2417 and 61.2494 north and 2.1616 and
-- 2.1705 east: one line, about a kilometre long. The base's `611430.18N` was unpacked to
-- 61.241717; the monitor's `61.24171231` was taken as written. Had the
-- monitor been unpacked instead, its positions would sit near 61.40 north.

ASSERT ROW_COUNT = 1
ASSERT VALUE positions = 84
ASSERT VALUE min_latitude = 61.241712
ASSERT VALUE max_latitude = 61.249361
ASSERT VALUE min_longitude = 2.161564
ASSERT VALUE max_longitude = 2.170467
SELECT COUNT(*)                     AS positions,
       ROUND(MIN(latitude), 6)      AS min_latitude,
       ROUND(MAX(latitude), 6)      AS max_latitude,
       ROUND(MIN(longitude), 6)     AS min_longitude,
       ROUND(MAX(longitude), 6)     AS max_longitude
FROM {{zone_name}}.four_d_monitoring.navigation;


ASSERT ROW_COUNT = 2
ASSERT VALUE latitude = 61.241717 WHERE record_type = 'S'
ASSERT VALUE longitude = 2.161564 WHERE record_type = 'S'
ASSERT VALUE easting = 454998.4 WHERE record_type = 'S'
ASSERT VALUE latitude = 61.241712 WHERE record_type = 'S1'
ASSERT VALUE longitude = 2.161564 WHERE record_type = 'S1'
ASSERT VALUE easting = 454998.34 WHERE record_type = 'S1'
SELECT record_type,
       ROUND(latitude, 6)    AS latitude,
       ROUND(longitude, 6)   AS longitude,
       easting,
       northing
FROM {{zone_name}}.four_d_monitoring.navigation
WHERE point_number = 1001
  AND record_type IN ('S', 'S1')
ORDER BY record_type;


-- ============================================================================
-- 4. THE GRID AND THE DEGREES TELL THE SAME STORY
-- ============================================================================
-- For every shot point, the distance between the base and monitor sources
-- measured in easting and northing, and again from latitude and longitude
-- (a degree of latitude is 111.32 km here, a degree of longitude that times
-- the cosine of the latitude). The two never differ by more than 0.1 m. A
-- misread packed degree would put them hundreds of metres apart.

ASSERT ROW_COUNT = 1
ASSERT VALUE pairs = 40
ASSERT VALUE worst_disagreement_m = 0.1
WITH b AS (
    SELECT point_number, easting, northing, latitude, longitude
    FROM {{zone_name}}.four_d_monitoring.navigation
    WHERE record_type = 'S'
),
m AS (
    SELECT point_number, easting, northing, latitude, longitude
    FROM {{zone_name}}.four_d_monitoring.navigation
    WHERE record_type = 'S1'
)
SELECT COUNT(*) AS pairs,
       ROUND(MAX(ABS(
           SQRT(POWER((m.latitude - b.latitude) * 111320.0, 2)
              + POWER((m.longitude - b.longitude) * 111320.0 * COS(RADIANS(b.latitude)), 2))
         - SQRT(POWER(m.easting - b.easting, 2) + POWER(m.northing - b.northing, 2))
       )), 1) AS worst_disagreement_m
FROM b
JOIN m ON m.point_number = b.point_number;


-- ============================================================================
-- 5. LOAD THE BASE SURVEY
-- ============================================================================

INSERT INTO {{zone_name}}.four_d_monitoring.source_positions
SELECT 'base 1998'      AS survey,
       'P1/90'          AS dialect,
       n.df_file_name   AS source_file,
       n.line_name,
       n.point_number   AS shot_point,
       n.easting,
       n.northing,
       n.latitude,
       n.longitude,
       n.day_of_year
FROM {{zone_name}}.four_d_monitoring.navigation n
WHERE n.df_file_name = '1998-06-14_hw98_base_1001.p190'
  AND n.record_type = 'S'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.four_d_monitoring.source_positions s
      WHERE s.source_file = n.df_file_name
  );


-- ============================================================================
-- 6. THE BASE LANDED
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE sources = 40
SELECT COUNT(*) AS sources
FROM {{zone_name}}.four_d_monitoring.source_positions;


-- ============================================================================
-- 7. THE SAME LOAD AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.four_d_monitoring.source_positions
SELECT 'base 1998'      AS survey,
       'P1/90'          AS dialect,
       n.df_file_name   AS source_file,
       n.line_name,
       n.point_number   AS shot_point,
       n.easting,
       n.northing,
       n.latitude,
       n.longitude,
       n.day_of_year
FROM {{zone_name}}.four_d_monitoring.navigation n
WHERE n.df_file_name = '1998-06-14_hw98_base_1001.p190'
  AND n.record_type = 'S'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.four_d_monitoring.source_positions s
      WHERE s.source_file = n.df_file_name
  );


-- ============================================================================
-- 8. THE RE-RUN ADDED NOTHING
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE sources = 40
SELECT COUNT(*) AS sources
FROM {{zone_name}}.four_d_monitoring.source_positions;


-- ============================================================================
-- 9. LOAD THE MONITOR SURVEY
-- ============================================================================
-- Sources only: the S1 records. The P1 navigation reference point is where
-- the vessel was, not where the energy came from.

INSERT INTO {{zone_name}}.four_d_monitoring.source_positions
SELECT 'monitor 2026'   AS survey,
       'P1/11'          AS dialect,
       n.df_file_name   AS source_file,
       n.line_name,
       n.point_number   AS shot_point,
       n.easting,
       n.northing,
       n.latitude,
       n.longitude,
       n.day_of_year
FROM {{zone_name}}.four_d_monitoring.navigation n
WHERE n.df_file_name = '2026-08-03_hw26m_monitor_1001.p111'
  AND n.record_type = 'S1'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.four_d_monitoring.source_positions s
      WHERE s.source_file = n.df_file_name
  );


-- ============================================================================
-- 10. THE SHOTS THAT DID NOT REPEAT
-- ============================================================================
-- dS is the horizontal distance between where the base and the monitor
-- source fired at the same shot point. A 4D contract typically accepts up to
-- 10 m. Five consecutive shots exceed it, 1021 to 1025, where a crosscurrent
-- pushed the monitor source off line, worst at 1024 by 21.54 m.

ASSERT ROW_COUNT = 5
ASSERT VALUE ds_m = 12.99 WHERE shot_point = 1021
ASSERT VALUE ds_m = 14.17 WHERE shot_point = 1022
ASSERT VALUE ds_m = 17.32 WHERE shot_point = 1023
ASSERT VALUE ds_m = 21.54 WHERE shot_point = 1024
ASSERT VALUE ds_m = 19.82 WHERE shot_point = 1025
SELECT b.shot_point,
       ROUND(SQRT(POWER(m.easting - b.easting, 2) + POWER(m.northing - b.northing, 2)), 2) AS ds_m
FROM {{zone_name}}.four_d_monitoring.source_positions b
JOIN {{zone_name}}.four_d_monitoring.source_positions m
  ON m.shot_point = b.shot_point
 AND m.survey = 'monitor 2026'
WHERE b.survey = 'base 1998'
  AND SQRT(POWER(m.easting - b.easting, 2) + POWER(m.northing - b.northing, 2)) > 10.0
ORDER BY b.shot_point;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================
-- The repeatability summary for the line. 35 of 40 shots repeat within 10 m,
-- with a mean dS of 1.86 m over those; over all 40 the mean is 3.77 m. The
-- line is accepted with shot points 1021 to 1025 flagged for the 4D
-- processing to down-weight.

ASSERT ROW_COUNT = 1
ASSERT VALUE pairs = 40
ASSERT VALUE within_10m = 35
ASSERT VALUE beyond_10m = 5
ASSERT VALUE mean_ds_m = 3.77
ASSERT VALUE mean_ds_within_spec_m = 1.86
ASSERT VALUE max_ds_m = 21.54
ASSERT VALUE min_ds_m = 0.25
ASSERT VALUE base_dialect = 'P1/90'
ASSERT VALUE monitor_dialect = 'P1/11'
WITH ds AS (
    SELECT b.shot_point,
           b.dialect AS base_dialect,
           m.dialect AS monitor_dialect,
           SQRT(POWER(m.easting - b.easting, 2) + POWER(m.northing - b.northing, 2)) AS ds_m
    FROM {{zone_name}}.four_d_monitoring.source_positions b
    JOIN {{zone_name}}.four_d_monitoring.source_positions m
      ON m.shot_point = b.shot_point
     AND m.survey = 'monitor 2026'
    WHERE b.survey = 'base 1998'
)
SELECT COUNT(*)                                             AS pairs,
       COUNT(*) FILTER (WHERE ds_m <= 10.0)                 AS within_10m,
       COUNT(*) FILTER (WHERE ds_m > 10.0)                  AS beyond_10m,
       ROUND(AVG(ds_m), 2)                                  AS mean_ds_m,
       ROUND(AVG(CASE WHEN ds_m <= 10.0 THEN ds_m END), 2)  AS mean_ds_within_spec_m,
       ROUND(MAX(ds_m), 2)                                  AS max_ds_m,
       ROUND(MIN(ds_m), 2)                                  AS min_ds_m,
       MIN(base_dialect)                                    AS base_dialect,
       MIN(monitor_dialect)                                 AS monitor_dialect
FROM ds;
