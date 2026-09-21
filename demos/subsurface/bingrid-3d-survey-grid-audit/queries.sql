-- ============================================================================
-- 3D Survey Bin Grid Audit: IOGP P6/11 - Verification
-- ============================================================================
-- Three P6/11 copies of the Hild West 3D bin grid:
--
--   2026-07-06  acquisition   99 nodes, 4 perimeter vertices, bin grid first
--   2026-07-20  processing    99 nodes in 50 records, map first, one
--                             extension field per node record
--   2026-07-21  legacy 2019   the 4 corner nodes, CRS types not stated
--
-- The grid: inline 1000 to 1100 and crossline 2000 to 2080, a node every 10
-- bins, bins 12.5 m by 25 m, the inline axis on a bearing of 120 degrees.
--
-- Three properties of P6/11 decide whether a reader gets it right, and all
-- three are asserted here:
--
--   1. The order of the two coordinate systems is resolved from the header,
--      not assumed. Assumed, the processing copy puts easting 455000 in the
--      bin I column, with no error.
--   2. A record may repeat its position set, and the header's extension
--      count is what tells a trailing field apart from another position.
--   3. When the header cannot settle the order, the reader says so.
--
-- Every expected value was computed by compute_proofs.py, a second P6/11
-- reader written from IOGP report 483-6 rather than from the engine's.
-- ============================================================================


-- ============================================================================
-- 1. WHAT DISCOVER DECIDED
-- ============================================================================

DISCOVER {{zone_name}}.seismic_geodesy.grid_positions
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true)
    PRINT;


-- ============================================================================
-- 2. POSITIONS PER COPY
-- ============================================================================
-- 99 bin nodes in the acquisition and processing copies alike, even though
-- the processing copy writes them two to a record: 49 of its node rows are a
-- record's SECOND position set. Its one extension field per record, a node
-- status, is not read as the start of a third.

ASSERT ROW_COUNT = 6
ASSERT VALUE positions = 99 WHERE df_file_name = '2026-07-06_hild_west_3d_acquisition.p611' AND record_type = 'B6'
ASSERT VALUE positions = 99 WHERE df_file_name = '2026-07-20_hild_west_3d_processing.p611' AND record_type = 'B6'
ASSERT VALUE second_sets = 49 WHERE df_file_name = '2026-07-20_hild_west_3d_processing.p611' AND record_type = 'B6'
ASSERT VALUE second_sets = 0 WHERE df_file_name = '2026-07-06_hild_west_3d_acquisition.p611' AND record_type = 'B6'
ASSERT VALUE positions = 4 WHERE df_file_name = '2026-07-21_hild_west_3d_legacy_2019.p611' AND record_type = 'B6'
ASSERT VALUE positions = 4 WHERE df_file_name = '2026-07-20_hild_west_3d_processing.p611' AND record_type = 'M6'
SELECT df_file_name,
       record_type,
       COUNT(*)                                  AS positions,
       COUNT(*) FILTER (WHERE set_index = 1)     AS second_sets
FROM {{zone_name}}.seismic_geodesy.grid_positions
GROUP BY df_file_name, record_type
ORDER BY df_file_name, record_type;


-- ============================================================================
-- 3. WHO SAID WHICH SYSTEM IS WHICH
-- ============================================================================
-- The acquisition and processing copies type their CRSs in the HC,1,4,0
-- records (6 engineering, 1 projected), so the order is read from the file
-- even though they disagree on it. The legacy copy names its systems without
-- typing them, so the order is the standard's expectation and every one of
-- its rows says so.

ASSERT ROW_COUNT = 3
ASSERT VALUE crs_resolved = true WHERE df_file_name = '2026-07-06_hild_west_3d_acquisition.p611'
ASSERT VALUE crs_resolved = true WHERE df_file_name = '2026-07-20_hild_west_3d_processing.p611'
ASSERT VALUE crs_resolved = false WHERE df_file_name = '2026-07-21_hild_west_3d_legacy_2019.p611'
ASSERT VALUE positions = 8 WHERE df_file_name = '2026-07-21_hild_west_3d_legacy_2019.p611'
SELECT df_file_name,
       MIN(CAST(crs_resolved AS INT)) = 1   AS crs_resolved,
       COUNT(*)                             AS positions
FROM {{zone_name}}.seismic_geodesy.grid_positions
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 4. NO MAP COORDINATE IN A BIN COLUMN
-- ============================================================================
-- Across all 214 positions, bin I stays within 1000 to 1100 and bin J within
-- 2000 to 2080, and the map coordinates stay in the hundreds of thousands and
-- millions. Had the processing copy been read in the acquisition's order,
-- 103 rows would carry an easting as a bin index.

ASSERT ROW_COUNT = 1
ASSERT VALUE positions = 214
ASSERT VALUE min_bin_i = 1000
ASSERT VALUE max_bin_i = 1100
ASSERT VALUE min_bin_j = 2000
ASSERT VALUE max_bin_j = 2080
ASSERT VALUE min_easting = 455000
ASSERT VALUE max_easting = 457082.53
ASSERT VALUE swapped_rows = 0
SELECT COUNT(*)                                               AS positions,
       MIN(bin_i)                                             AS min_bin_i,
       MAX(bin_i)                                             AS max_bin_i,
       MIN(bin_j)                                             AS min_bin_j,
       MAX(bin_j)                                             AS max_bin_j,
       MIN(easting)                                           AS min_easting,
       MAX(easting)                                           AS max_easting,
       COUNT(*) FILTER (WHERE bin_i > 100000 OR easting < 100000)  AS swapped_rows
FROM {{zone_name}}.seismic_geodesy.grid_positions;


-- ============================================================================
-- 5. THREE COPIES, ONE GRID
-- ============================================================================
-- Every node of the processing and legacy copies, matched to the acquisition
-- node with the same bin index. All 99 and all 4 land on the same easting
-- and northing to the centimetre, whatever order each file wrote them in.

ASSERT ROW_COUNT = 2
ASSERT VALUE matched = 99 WHERE df_file_name = '2026-07-20_hild_west_3d_processing.p611'
ASSERT VALUE disagreements = 0 WHERE df_file_name = '2026-07-20_hild_west_3d_processing.p611'
ASSERT VALUE matched = 4 WHERE df_file_name = '2026-07-21_hild_west_3d_legacy_2019.p611'
ASSERT VALUE disagreements = 0 WHERE df_file_name = '2026-07-21_hild_west_3d_legacy_2019.p611'
SELECT o.df_file_name,
       COUNT(*)                                                        AS matched,
       COUNT(*) FILTER (WHERE ABS(o.easting - a.easting) > 0.001
                           OR ABS(o.northing - a.northing) > 0.001)    AS disagreements
FROM {{zone_name}}.seismic_geodesy.grid_positions o
JOIN {{zone_name}}.seismic_geodesy.grid_positions a
  ON a.bin_i = o.bin_i
 AND a.bin_j = o.bin_j
 AND a.record_type = 'B6'
 AND a.df_file_name = '2026-07-06_hild_west_3d_acquisition.p611'
WHERE o.record_type = 'B6'
  AND o.df_file_name <> '2026-07-06_hild_west_3d_acquisition.p611'
GROUP BY o.df_file_name
ORDER BY o.df_file_name;


-- ============================================================================
-- 6. THE GRID GEOMETRY, RECOVERED FROM THE NODES
-- ============================================================================
-- Ten bins along inline is 125 m and ten along crossline 250 m, for every
-- adjacent pair of nodes, and the inline axis runs on a bearing of 120
-- degrees. None of that is stated in the node records; it is what their
-- coordinates imply, and it matches the header's bin grid definition.

ASSERT ROW_COUNT = 1
ASSERT VALUE inline_pairs = 90
ASSERT VALUE crossline_pairs = 88
ASSERT VALUE min_inline_step_m = 125
ASSERT VALUE max_inline_step_m = 125
ASSERT VALUE min_crossline_step_m = 250
ASSERT VALUE max_crossline_step_m = 250
WITH nodes AS (
    SELECT bin_i, bin_j, easting, northing
    FROM {{zone_name}}.seismic_geodesy.grid_positions
    WHERE record_type = 'B6'
      AND df_file_name = '2026-07-06_hild_west_3d_acquisition.p611'
),
steps AS (
    SELECT CASE WHEN b.bin_i = a.bin_i + 10 THEN 'inline' ELSE 'crossline' END  AS axis,
           SQRT((b.easting - a.easting) * (b.easting - a.easting)
              + (b.northing - a.northing) * (b.northing - a.northing))        AS step_m
    FROM nodes a
    JOIN nodes b
      ON (b.bin_i = a.bin_i + 10 AND b.bin_j = a.bin_j)
      OR (b.bin_i = a.bin_i AND b.bin_j = a.bin_j + 10)
)
SELECT COUNT(*) FILTER (WHERE axis = 'inline')                       AS inline_pairs,
       COUNT(*) FILTER (WHERE axis = 'crossline')                    AS crossline_pairs,
       ROUND(MIN(CASE WHEN axis = 'inline' THEN step_m END), 1)      AS min_inline_step_m,
       ROUND(MAX(CASE WHEN axis = 'inline' THEN step_m END), 1)      AS max_inline_step_m,
       ROUND(MIN(CASE WHEN axis = 'crossline' THEN step_m END), 1)   AS min_crossline_step_m,
       ROUND(MAX(CASE WHEN axis = 'crossline' THEN step_m END), 1)   AS max_crossline_step_m
FROM steps;


ASSERT ROW_COUNT = 1
ASSERT VALUE inline_bearing_deg = 120
SELECT ROUND(DEGREES(ATAN2(e.easting - o.easting, e.northing - o.northing)), 2) AS inline_bearing_deg
FROM {{zone_name}}.seismic_geodesy.grid_positions o
JOIN {{zone_name}}.seismic_geodesy.grid_positions e
  ON e.df_file_name = o.df_file_name
 AND e.record_type = 'B6'
 AND e.bin_i = 1100
 AND e.bin_j = 2000
WHERE o.df_file_name = '2026-07-06_hild_west_3d_acquisition.p611'
  AND o.record_type = 'B6'
  AND o.bin_i = 1000
  AND o.bin_j = 2000;


-- ============================================================================
-- 7. THE SURVEY PERIMETER
-- ============================================================================
-- The M6 vertices, in point order, closed back to the first: a 1250 m by
-- 2000 m rectangle, 6500 m round and 2.5 square kilometres, the same in all
-- three copies. The area comes from the shoelace formula over the map
-- coordinates, so it would be nonsense if a single vertex had its tuples
-- swapped.

ASSERT ROW_COUNT = 3
ASSERT VALUE vertices = 4 WHERE df_file_name = '2026-07-06_hild_west_3d_acquisition.p611'
ASSERT VALUE area_km2 = 2.5 WHERE df_file_name = '2026-07-06_hild_west_3d_acquisition.p611'
ASSERT VALUE area_km2 = 2.5 WHERE df_file_name = '2026-07-20_hild_west_3d_processing.p611'
ASSERT VALUE area_km2 = 2.5 WHERE df_file_name = '2026-07-21_hild_west_3d_legacy_2019.p611'
ASSERT VALUE perimeter_m = 6500 WHERE df_file_name = '2026-07-20_hild_west_3d_processing.p611'
ASSERT VALUE perimeter_m = 6500 WHERE df_file_name = '2026-07-21_hild_west_3d_legacy_2019.p611'
WITH vertices AS (
    SELECT df_file_name,
           point_number,
           easting,
           northing,
           COALESCE(LEAD(easting) OVER (PARTITION BY df_file_name ORDER BY point_number),
                    FIRST_VALUE(easting) OVER (PARTITION BY df_file_name ORDER BY point_number))
                                                                     AS next_easting,
           COALESCE(LEAD(northing) OVER (PARTITION BY df_file_name ORDER BY point_number),
                    FIRST_VALUE(northing) OVER (PARTITION BY df_file_name ORDER BY point_number))
                                                                     AS next_northing
    FROM {{zone_name}}.seismic_geodesy.grid_positions
    WHERE record_type = 'M6'
)
SELECT df_file_name,
       COUNT(*)                                                                   AS vertices,
       ROUND(ABS(SUM(easting * next_northing - next_easting * northing)) / 2.0 / 1000000.0, 2)
                                                                                  AS area_km2,
       ROUND(SUM(SQRT((next_easting - easting) * (next_easting - easting)
                    + (next_northing - northing) * (next_northing - northing))))  AS perimeter_m
FROM vertices
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 8. LOAD THE ACQUISITION RELEASE
-- ============================================================================

INSERT INTO {{zone_name}}.seismic_geodesy.bin_grid_nodes
SELECT 'acquisition'   AS release,
       '2026-07-06'    AS delivered_on,
       p.df_file_name  AS source_file,
       p.bin_i,
       p.bin_j,
       p.easting,
       p.northing,
       p.crs_resolved
FROM {{zone_name}}.seismic_geodesy.grid_positions p
WHERE p.df_file_name = '2026-07-06_hild_west_3d_acquisition.p611'
  AND p.record_type = 'B6'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.seismic_geodesy.bin_grid_nodes n
      WHERE n.source_file = p.df_file_name
  );


-- ============================================================================
-- 9. THE ACQUISITION RELEASE LANDED
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE nodes = 99
SELECT COUNT(*) AS nodes
FROM {{zone_name}}.seismic_geodesy.bin_grid_nodes;


-- ============================================================================
-- 10. THE SAME LOAD AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.seismic_geodesy.bin_grid_nodes
SELECT 'acquisition'   AS release,
       '2026-07-06'    AS delivered_on,
       p.df_file_name  AS source_file,
       p.bin_i,
       p.bin_j,
       p.easting,
       p.northing,
       p.crs_resolved
FROM {{zone_name}}.seismic_geodesy.grid_positions p
WHERE p.df_file_name = '2026-07-06_hild_west_3d_acquisition.p611'
  AND p.record_type = 'B6'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.seismic_geodesy.bin_grid_nodes n
      WHERE n.source_file = p.df_file_name
  );


-- ============================================================================
-- 11. THE RE-RUN ADDED NOTHING
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE nodes = 99
SELECT COUNT(*) AS nodes
FROM {{zone_name}}.seismic_geodesy.bin_grid_nodes;


-- ============================================================================
-- 12. LOAD THE PROCESSING AND LEGACY COPIES
-- ============================================================================

INSERT INTO {{zone_name}}.seismic_geodesy.bin_grid_nodes
SELECT CASE WHEN p.df_file_name LIKE '%processing%' THEN 'processing'
            ELSE 'legacy 2019' END                               AS release,
       CASE WHEN p.df_file_name LIKE '%processing%' THEN '2026-07-20'
            ELSE '2026-07-21' END                                AS delivered_on,
       p.df_file_name                                            AS source_file,
       p.bin_i,
       p.bin_j,
       p.easting,
       p.northing,
       p.crs_resolved
FROM {{zone_name}}.seismic_geodesy.grid_positions p
WHERE p.df_file_name IN ('2026-07-20_hild_west_3d_processing.p611',
                         '2026-07-21_hild_west_3d_legacy_2019.p611')
  AND p.record_type = 'B6'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.seismic_geodesy.bin_grid_nodes n
      WHERE n.source_file = p.df_file_name
  );


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================
-- The audit as it would be signed off: per release, how many nodes, whether
-- the CRS order was read or assumed, the extent in bins and on the map, and
-- how many nodes disagree with the acquisition release. None do.

ASSERT ROW_COUNT = 3
ASSERT VALUE nodes = 99 WHERE release = 'acquisition'
ASSERT VALUE nodes = 99 WHERE release = 'processing'
ASSERT VALUE nodes = 4 WHERE release = 'legacy 2019'
ASSERT VALUE order_read_from_file = true WHERE release = 'processing'
ASSERT VALUE order_read_from_file = false WHERE release = 'legacy 2019'
ASSERT VALUE max_bin_i = 1100 WHERE release = 'processing'
ASSERT VALUE max_bin_j = 2080 WHERE release = 'legacy 2019'
ASSERT VALUE max_northing = 6791732.05 WHERE release = 'processing'
ASSERT VALUE min_northing = 6789375 WHERE release = 'legacy 2019'
ASSERT VALUE disagreements = 0 WHERE release = 'acquisition'
ASSERT VALUE disagreements = 0 WHERE release = 'processing'
ASSERT VALUE disagreements = 0 WHERE release = 'legacy 2019'
SELECT r.release,
       MIN(r.delivered_on)                                                   AS delivered_on,
       COUNT(*)                                                              AS nodes,
       MIN(CAST(r.crs_resolved AS INT)) = 1                                  AS order_read_from_file,
       MAX(r.bin_i)                                                          AS max_bin_i,
       MAX(r.bin_j)                                                          AS max_bin_j,
       MIN(r.northing)                                                       AS min_northing,
       MAX(r.northing)                                                       AS max_northing,
       COUNT(*) FILTER (WHERE ABS(r.easting - a.easting) > 0.001
                           OR ABS(r.northing - a.northing) > 0.001)          AS disagreements
FROM {{zone_name}}.seismic_geodesy.bin_grid_nodes r
JOIN {{zone_name}}.seismic_geodesy.bin_grid_nodes a
  ON a.bin_i = r.bin_i
 AND a.bin_j = r.bin_j
 AND a.release = 'acquisition'
GROUP BY r.release
ORDER BY r.release;
