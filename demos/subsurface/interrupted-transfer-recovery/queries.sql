-- ============================================================================
-- What a Broken Line Left - Verification
-- ============================================================================
-- Nine deliveries, as a broken line left them and as they were sent again.
--
-- Every expected value was computed by segyio, ObsPy, xtgeo, PROJ, python-ags4,
-- lxml, Python's JSON reader and DuckDB from the files that were sent again and
-- the number of bytes that had arrived (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. HOW MUCH OF EACH ARRIVED
-- ============================================================================
-- Rows as each table has them: traces and samples, cells, positions, fields,
-- nodes, strata, wells and features.

ASSERT ROW_COUNT = 9
ASSERT VALUE received = 70 WHERE delivery = 'bin nodes'
ASSERT VALUE resent = 99 WHERE delivery = 'bin nodes'
ASSERT VALUE received = 45 WHERE delivery = 'cells with a permeability'
ASSERT VALUE resent = 120 WHERE delivery = 'cells with a permeability'
ASSERT VALUE received = 8 WHERE delivery = 'node traces'
ASSERT VALUE resent = 12 WHERE delivery = 'node traces'
ASSERT VALUE received = 216 WHERE delivery = 'positioning fields'
ASSERT VALUE resent = 945 WHERE delivery = 'positioning fields'
ASSERT VALUE received = 3100 WHERE delivery = 'seismic samples'
ASSERT VALUE resent = 4800 WHERE delivery = 'seismic samples'
ASSERT VALUE received = 23 WHERE delivery = 'shots'
ASSERT VALUE resent = 40 WHERE delivery = 'shots'
ASSERT VALUE received = 22 WHERE delivery = 'strata'
ASSERT VALUE resent = 40 WHERE delivery = 'strata'
ASSERT VALUE received = 11 WHERE delivery = 'tracks'
ASSERT VALUE resent = 12 WHERE delivery = 'tracks'
ASSERT VALUE received = 5 WHERE delivery = 'wells'
ASSERT VALUE resent = 8 WHERE delivery = 'wells'
SELECT delivery, received, resent
FROM (
    SELECT 'seismic samples' AS delivery,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.seismic_received)                          AS received,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.seismic_resent)                            AS resent
    UNION ALL
    SELECT 'node traces',
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.nodes_received) AS received,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.nodes_resent) AS resent
    UNION ALL
    SELECT 'cells with a permeability',
           (SELECT COUNT(permx) FROM {{zone_name}}.broken_line.properties_received) AS received,
           (SELECT COUNT(permx) FROM {{zone_name}}.broken_line.properties_resent) AS resent
    UNION ALL
    SELECT 'shots',
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.postplot_received) AS received,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.postplot_resent) AS resent
    UNION ALL
    SELECT 'positioning fields',
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.positioning_received) AS received,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.positioning_resent) AS resent
    UNION ALL
    SELECT 'bin nodes',
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.bins_received) AS received,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.bins_resent) AS resent
    UNION ALL
    SELECT 'strata',
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.boreholes_received) AS received,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.boreholes_resent) AS resent
    UNION ALL
    SELECT 'wells',
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.wells_received) AS received,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.wells_resent) AS resent
    UNION ALL
    SELECT 'tracks',
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.tracks_received) AS received,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.tracks_resent) AS resent
) d
ORDER BY delivery;


-- ============================================================================
-- 2. THE TRACES THAT ARRIVED ARE THE TRACES
-- ============================================================================
-- 31 whole ones, and nothing of the 32nd.

ASSERT ROW_COUNT = 1
ASSERT VALUE samples = 3100
ASSERT VALUE traces = 31
ASSERT VALUE last_trace = 31
ASSERT VALUE the_same = 3100
ASSERT VALUE total = -3.68
ASSERT VALUE highest = 109.15
SELECT COUNT(*)                                                            AS samples,
       COUNT(DISTINCT r.trace_sequence_file)                               AS traces,
       MAX(r.trace_sequence_file)                                          AS last_trace,
       COUNT(*) FILTER (WHERE r.amplitude = s.amplitude)                   AS the_same,
       ROUND(SUM(CAST(r.amplitude AS DOUBLE)), 2)                          AS total,
       ROUND(MAX(CAST(r.amplitude AS DOUBLE)), 3)                          AS highest
FROM {{zone_name}}.broken_line.seismic_received r
JOIN {{zone_name}}.broken_line.seismic_resent s
  ON s.trace_sequence_file = r.trace_sequence_file
 AND s.sample_index = r.sample_index;


-- ============================================================================
-- 3. SEABED NODES
-- ============================================================================
-- A trace is three components of a slice of time. The third slice has two.

ASSERT ROW_COUNT = 3
ASSERT VALUE traces = 3 WHERE slice = 1
ASSERT VALUE samples = 240 WHERE slice = 1
ASSERT VALUE second_samples = 201.02 WHERE slice = 1
ASSERT VALUE last_samples = 462.97 WHERE slice = 1
ASSERT VALUE traces = 3 WHERE slice = 2
ASSERT VALUE samples = 240 WHERE slice = 2
ASSERT VALUE second_samples = 860.74 WHERE slice = 2
ASSERT VALUE last_samples = 417.78 WHERE slice = 2
ASSERT VALUE traces = 2 WHERE slice = 3
ASSERT VALUE samples = 160 WHERE slice = 3
ASSERT VALUE second_samples = 591.16 WHERE slice = 3
ASSERT VALUE last_samples = -97.39 WHERE slice = 3
SELECT trace_number                                                        AS slice,
       COUNT(*)                                                            AS traces,
       SUM(sample_count)                                                   AS samples,
       ROUND(SUM(CAST(samples[2] AS DOUBLE)), 2)                           AS second_samples,
       ROUND(SUM(CAST(samples[80] AS DOUBLE)), 2)                          AS last_samples
FROM {{zone_name}}.broken_line.nodes_received
GROUP BY trace_number
ORDER BY slice;


-- ============================================================================
-- 4. A MODEL WITH HALF A PERMEABILITY
-- ============================================================================
-- The porosity is all there. Of the permeability 45 cells are, and the 46th,
-- whose number was cut in two, is not one of them.

ASSERT ROW_COUNT = 1
ASSERT VALUE cells = 120
ASSERT VALUE with_porosity = 120
ASSERT VALUE with_permeability = 45
ASSERT VALUE last_cell = 44
ASSERT VALUE total_porosity = 25.11
ASSERT VALUE highest_permeability = 222.0
ASSERT VALUE mean_permeability = 128.5
SELECT COUNT(*)                                                            AS cells,
       COUNT(poro)                                                         AS with_porosity,
       COUNT(permx)                                                        AS with_permeability,
       MAX(CASE WHEN permx IS NOT NULL THEN cell_index END)                AS last_cell,
       ROUND(SUM(poro), 4)                                                 AS total_porosity,
       ROUND(MAX(permx), 2)                                                AS highest_permeability,
       ROUND(AVG(permx), 4)                                                AS mean_permeability
FROM {{zone_name}}.broken_line.properties_received;


-- ============================================================================
-- 5. SHOTS
-- ============================================================================
-- The 24th has an easting of 455, which is 455 km from where it was fired.

ASSERT ROW_COUNT = 1
ASSERT VALUE shots = 23
ASSERT VALUE first_shot = '1001'
ASSERT VALUE last_shot = '1023'
ASSERT VALUE west = 454998.4
ASSERT VALUE east = 455276.1
ASSERT VALUE mean_northing = 6790238.191
ASSERT VALUE far_away = 0
SELECT COUNT(*)                                                            AS shots,
       MIN(point_name)                                                     AS first_shot,
       MAX(point_name)                                                     AS last_shot,
       ROUND(MIN(easting), 1)                                              AS west,
       ROUND(MAX(easting), 1)                                              AS east,
       ROUND(AVG(northing), 3)                                             AS mean_northing,
       COUNT(*) FILTER (WHERE easting < 1000)                              AS far_away
FROM {{zone_name}}.broken_line.postplot_received;


-- ============================================================================
-- 6. THE RECORD THAT IS NOT ONE
-- ============================================================================
-- What was left out is among the records that are no positions, as it is.

ASSERT ROW_COUNT = 1
ASSERT VALUE records = 1
ASSERT VALUE last_line = 35
ASSERT VALUE its_length = 50
ASSERT VALUE shot = '1024'
ASSERT VALUE easting_so_far = '455'
SELECT COUNT(*)                                                            AS records,
       MAX(line_number)                                                    AS last_line,
       MAX(LENGTH(value))                                                  AS its_length,
       MAX(TRIM(SUBSTR(value, 20, 6)))                                     AS shot,
       MAX(SUBSTR(value, LENGTH(value) - 2))                               AS easting_so_far
FROM {{zone_name}}.broken_line.postplot_remarks
WHERE value LIKE 'SHW98%';


-- ============================================================================
-- 7. EVENTS
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE received = 30 WHERE record_tag = 'E2,1,0,0'
ASSERT VALUE resent = 59 WHERE record_tag = 'E2,1,0,0'
ASSERT VALUE fields = 180 WHERE record_tag = 'E2,1,0,0'
SELECT r.record_tag,
       COUNT(DISTINCT r.occurrence)                                        AS received,
       MAX(s.resent)                                                       AS resent,
       COUNT(*)                                                            AS fields
FROM {{zone_name}}.broken_line.positioning_received r
JOIN (
    SELECT record_tag, COUNT(DISTINCT occurrence) AS resent
    FROM {{zone_name}}.broken_line.positioning_resent
    GROUP BY record_tag
) s
  ON s.record_tag = r.record_tag
WHERE r.record_class IN ('E2', 'T2')
GROUP BY r.record_tag
ORDER BY r.record_tag;


-- ============================================================================
-- 8. BINS
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE nodes = 70
ASSERT VALUE with_a_northing = 70
ASSERT VALUE last_i = 1070.0
ASSERT VALUE west = 455000.0
ASSERT VALUE east = 456649.52
ASSERT VALUE mean_northing = 6790631.875
SELECT COUNT(*)                                                            AS nodes,
       COUNT(northing)                                                     AS with_a_northing,
       ROUND(MAX(bin_i), 1)                                                AS last_i,
       ROUND(MIN(easting), 2)                                              AS west,
       ROUND(MAX(easting), 2)                                              AS east,
       ROUND(AVG(northing), 4)                                             AS mean_northing
FROM {{zone_name}}.broken_line.bins_received;


-- ============================================================================
-- 9. STRATA
-- ============================================================================
-- The last hole has two of its four. Quotes in a description are part of it.

ASSERT ROW_COUNT = 6
ASSERT VALUE strata = 4 WHERE hole = 'CB01'
ASSERT VALUE to_depth = 8.1 WHERE hole = 'CB01'
ASSERT VALUE shelly = 1 WHERE hole = 'CB01'
ASSERT VALUE strata = 4 WHERE hole = 'CB02'
ASSERT VALUE to_depth = 8.2 WHERE hole = 'CB02'
ASSERT VALUE shelly = 1 WHERE hole = 'CB02'
ASSERT VALUE strata = 4 WHERE hole = 'CB03'
ASSERT VALUE to_depth = 8.3 WHERE hole = 'CB03'
ASSERT VALUE shelly = 1 WHERE hole = 'CB03'
ASSERT VALUE strata = 4 WHERE hole = 'CB04'
ASSERT VALUE to_depth = 8.4 WHERE hole = 'CB04'
ASSERT VALUE shelly = 1 WHERE hole = 'CB04'
ASSERT VALUE strata = 4 WHERE hole = 'CB05'
ASSERT VALUE to_depth = 8.5 WHERE hole = 'CB05'
ASSERT VALUE shelly = 1 WHERE hole = 'CB05'
ASSERT VALUE strata = 2 WHERE hole = 'CB06'
ASSERT VALUE to_depth = 4.0 WHERE hole = 'CB06'
ASSERT VALUE shelly = 1 WHERE hole = 'CB06'
SELECT loca_id                                                             AS hole,
       COUNT(*)                                                            AS strata,
       ROUND(MAX(geol_base), 2)                                            AS to_depth,
       COUNT(*) FILTER (WHERE geol_desc LIKE '%"shelly"%')                 AS shelly
FROM {{zone_name}}.broken_line.boreholes_received
GROUP BY loca_id
ORDER BY hole;


-- ============================================================================
-- 10. WELLS
-- ============================================================================
-- Five. The document says it is in ISO-8859-1, and it is.

ASSERT ROW_COUNT = 5
ASSERT VALUE uid = 'kv19-1' WHERE well = 'KV-19-1'
ASSERT VALUE operator = 'Øvre Energi & Co' WHERE well = 'KV-19-1'
ASSERT VALUE status = 'completed' WHERE well = 'KV-19-1'
ASSERT VALUE elevation = 216.0 WHERE well = 'KV-19-1'
ASSERT VALUE unit = 'm' WHERE well = 'KV-19-1'
ASSERT VALUE uid = 'kv19-2' WHERE well = 'KV-19-2'
ASSERT VALUE operator = 'Blåfjell AS' WHERE well = 'KV-19-2'
ASSERT VALUE status = 'completed' WHERE well = 'KV-19-2'
ASSERT VALUE elevation = 219.5 WHERE well = 'KV-19-2'
ASSERT VALUE unit = 'm' WHERE well = 'KV-19-2'
ASSERT VALUE uid = 'kv19-3' WHERE well = 'KV-19-3'
ASSERT VALUE operator = 'Øvre Energi & Co' WHERE well = 'KV-19-3'
ASSERT VALUE status = 'completed' WHERE well = 'KV-19-3'
ASSERT VALUE elevation = 223.0 WHERE well = 'KV-19-3'
ASSERT VALUE unit = 'm' WHERE well = 'KV-19-3'
ASSERT VALUE uid = 'kv19-4' WHERE well = 'KV-19-4'
ASSERT VALUE operator = 'Blåfjell AS' WHERE well = 'KV-19-4'
ASSERT VALUE status = 'completed' WHERE well = 'KV-19-4'
ASSERT VALUE elevation = 226.5 WHERE well = 'KV-19-4'
ASSERT VALUE unit = 'm' WHERE well = 'KV-19-4'
ASSERT VALUE uid = 'kv19-5' WHERE well = 'KV-19-5'
ASSERT VALUE operator = 'Øvre Energi & Co' WHERE well = 'KV-19-5'
ASSERT VALUE status = 'drilling' WHERE well = 'KV-19-5'
ASSERT VALUE elevation = 230.0 WHERE well = 'KV-19-5'
ASSERT VALUE unit = 'm' WHERE well = 'KV-19-5'
SELECT wells_well_name                                                     AS well,
       wells_well_attr_uid                                                 AS uid,
       wells_well_operator                                                 AS operator,
       wells_well_status_well                                              AS status,
       CAST(wells_well_wellhead_elevation AS DOUBLE)                       AS elevation,
       wells_well_wellhead_elevation_attr_uom                              AS unit
FROM {{zone_name}}.broken_line.wells_received
ORDER BY well;


-- ============================================================================
-- 11. THE TRACK THAT IS MISSING
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE resent = 12
ASSERT VALUE received = 11
ASSERT VALUE missing = 'trk-07'
ASSERT VALUE vehicle = 'Snøhare 2'
ASSERT VALUE kilometres = 319.25
SELECT COUNT(*)                                                            AS resent,
       COUNT(r.id)                                                         AS received,
       MAX(CASE WHEN r.id IS NULL THEN s.id END)                           AS missing,
       MAX(CASE WHEN r.id IS NULL THEN s.properties_vehicle END)           AS vehicle,
       ROUND(SUM(CAST(r.properties_km AS DOUBLE)), 2)                      AS kilometres
FROM {{zone_name}}.broken_line.tracks_resent s
LEFT JOIN {{zone_name}}.broken_line.tracks_received r
  ON r.id = s.id;


-- ============================================================================
-- 12. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.broken_line.recovery
SELECT d.delivery, d.received, d.resent
FROM (
    SELECT 'shots' AS delivery,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.postplot_received)   AS received,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.postplot_resent)     AS resent
    UNION ALL
    SELECT 'node traces',
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.nodes_received) AS received,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.nodes_resent) AS resent
    UNION ALL
    SELECT 'strata',
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.boreholes_received) AS received,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.boreholes_resent) AS resent
    UNION ALL
    SELECT 'wells',
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.wells_received) AS received,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.wells_resent) AS resent
) d
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.broken_line.recovery k
    WHERE k.delivery = d.delivery
);


-- ============================================================================
-- 13. LOADER: THE SAME RUN AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.broken_line.recovery
SELECT d.delivery, d.received, d.resent
FROM (
    SELECT 'shots' AS delivery,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.postplot_received)   AS received,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.postplot_resent)     AS resent
    UNION ALL
    SELECT 'node traces',
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.nodes_received) AS received,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.nodes_resent) AS resent
    UNION ALL
    SELECT 'strata',
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.boreholes_received) AS received,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.boreholes_resent) AS resent
    UNION ALL
    SELECT 'wells',
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.wells_received) AS received,
           (SELECT COUNT(*) FROM {{zone_name}}.broken_line.wells_resent) AS resent
) d
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.broken_line.recovery k
    WHERE k.delivery = d.delivery
);


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE deliveries = 4
ASSERT VALUE received = 58
ASSERT VALUE resent = 100
ASSERT VALUE percent = 58.0
ASSERT RESULT SET INCLUDES (4, 58, 100, 58.0)
SELECT COUNT(*)                                                            AS deliveries,
       CAST(SUM(received) AS BIGINT)                                       AS received,
       CAST(SUM(resent) AS BIGINT)                                         AS resent,
       ROUND(100.0 * SUM(received) / SUM(resent), 2)                       AS percent
FROM {{zone_name}}.broken_line.recovery;
