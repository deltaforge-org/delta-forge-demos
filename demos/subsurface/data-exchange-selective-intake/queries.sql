-- ============================================================================
-- Selective Intake of a Data Exchange - Verification
-- ============================================================================
-- Three wells, two passes, a cube, three licences and 240 cells.
--
-- Every expected value was computed by lasio, dlisio, seismic-zfp, pyshp, xtgeo
-- and DuckDB from the files this demo ships (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. LOGS WITH THEIR HEADERS
-- ============================================================================
-- What the header says is a column, w_ for the well and p_ for a parameter. A
-- well in a folder below is there too.

ASSERT ROW_COUNT = 3
ASSERT VALUE field = 'ISBRE' WHERE well = 'NH-21'
ASSERT VALUE company = 'NORDHAVET' WHERE well = 'NH-21'
ASSERT VALUE bht = 61.5 WHERE well = 'NH-21'
ASSERT VALUE rmf = 0.125 WHERE well = 'NH-21'
ASSERT VALUE mud = 'KCL' WHERE well = 'NH-21'
ASSERT VALUE samples = 80 WHERE well = 'NH-21'
ASSERT VALUE with_gr = 76 WHERE well = 'NH-21'
ASSERT VALUE mean_gr = 53.6629 WHERE well = 'NH-21'
ASSERT VALUE field = 'ISBRE' WHERE well = 'NH-22'
ASSERT VALUE company = 'NORDHAVET' WHERE well = 'NH-22'
ASSERT VALUE bht = 65.5 WHERE well = 'NH-22'
ASSERT VALUE rmf = 0.375 WHERE well = 'NH-22'
ASSERT VALUE mud = 'OBM' WHERE well = 'NH-22'
ASSERT VALUE samples = 100 WHERE well = 'NH-22'
ASSERT VALUE with_gr = 96 WHERE well = 'NH-22'
ASSERT VALUE mean_gr = 60.7612 WHERE well = 'NH-22'
ASSERT VALUE field = 'TORSK' WHERE well = 'NH-30'
ASSERT VALUE company = 'NORDHAVET' WHERE well = 'NH-30'
ASSERT VALUE bht = 69.5 WHERE well = 'NH-30'
ASSERT VALUE rmf = 0.625 WHERE well = 'NH-30'
ASSERT VALUE mud = 'KCL' WHERE well = 'NH-30'
ASSERT VALUE samples = 120 WHERE well = 'NH-30'
ASSERT VALUE with_gr = 116 WHERE well = 'NH-30'
ASSERT VALUE mean_gr = 62.144 WHERE well = 'NH-30'
SELECT w_well                                                              AS well,
       MAX(w_fld)                                                          AS field,
       MAX(w_comp)                                                         AS company,
       MAX(CAST(p_bht AS DOUBLE))                                          AS bht,
       MAX(CAST(p_rmf AS DOUBLE))                                          AS rmf,
       MAX(p_mud)                                                          AS mud,
       COUNT(*)                                                            AS samples,
       COUNT(gr)                                                           AS with_gr,
       ROUND(AVG(gr), 4)                                                   AS mean_gr
FROM {{zone_name}}.data_exchange.logs
GROUP BY w_well
ORDER BY w_well;


-- ============================================================================
-- 2. THIS FOLDER AND NOT THOSE BELOW
-- ============================================================================

ASSERT ROW_COUNT = 2
ASSERT VALUE samples = 80 WHERE source_file = 'NH-21.las'
ASSERT VALUE first_depth = 1500.0 WHERE source_file = 'NH-21.las'
ASSERT VALUE last_depth = 1539.5 WHERE source_file = 'NH-21.las'
ASSERT VALUE samples = 100 WHERE source_file = 'NH-22.las'
ASSERT VALUE first_depth = 1500.0 WHERE source_file = 'NH-22.las'
ASSERT VALUE last_depth = 1549.5 WHERE source_file = 'NH-22.las'
SELECT df_file_name                                                        AS source_file,
       COUNT(*)                                                            AS samples,
       MIN(dept)                                                           AS first_depth,
       MAX(dept)                                                           AS last_depth
FROM {{zone_name}}.data_exchange.logs_here
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 3. THE CURVES AND NOTHING ELSE
-- ============================================================================
-- The same readings, with no column for the header.

ASSERT ROW_COUNT = 1
ASSERT VALUE samples = 300
ASSERT VALUE gr_differs = 0
ASSERT VALUE rhob_differs = 0
ASSERT VALUE density_sum = 709.0086
SELECT COUNT(*)                                                            AS samples,
       COUNT(*) FILTER (WHERE b.gr IS DISTINCT FROM l.gr)                  AS gr_differs,
       COUNT(*) FILTER (WHERE b.rhob IS DISTINCT FROM l.rhob)              AS rhob_differs,
       ROUND(SUM(b.rhob), 4)                                               AS density_sum
FROM {{zone_name}}.data_exchange.logs_bare b
JOIN {{zone_name}}.data_exchange.logs l
  ON l.df_file_name = b.df_file_name
 AND l.dept = b.dept;


-- ============================================================================
-- 4. TWO PASSES OVER ONE INTERVAL
-- ============================================================================
-- Both are called PASS. The copy number says which, and they are 60 and 40
-- readings long.

ASSERT ROW_COUNT = 2
ASSERT VALUE readings = 60 WHERE pass = 'first'
ASSERT VALUE first_depth = 1500.0 WHERE pass = 'first'
ASSERT VALUE last_depth = 1529.5 WHERE pass = 'first'
ASSERT VALUE mean_gr = 49.3691 WHERE pass = 'first'
ASSERT VALUE readings = 40 WHERE pass = 'second'
ASSERT VALUE first_depth = 1500.0 WHERE pass = 'second'
ASSERT VALUE last_depth = 1519.5 WHERE pass = 'second'
ASSERT VALUE mean_gr = 47.7121 WHERE pass = 'second'
SELECT 'first' AS pass,
       COUNT(*)                                                            AS readings,
       MIN(tdep)                                                           AS first_depth,
       MAX(tdep)                                                           AS last_depth,
       ROUND(AVG(CAST(gr AS DOUBLE)), 4)                                   AS mean_gr
FROM {{zone_name}}.data_exchange.first_pass
UNION ALL
SELECT 'second',
       COUNT(*),
       MIN(tdep),
       MAX(tdep),
       ROUND(AVG(CAST(gr AS DOUBLE)), 4)
FROM {{zone_name}}.data_exchange.second_pass
ORDER BY pass;


-- ============================================================================
-- 5. HOW WELL THE PASSES REPEAT
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE depths = 40
ASSERT VALUE mean_shift = 2.0
ASSERT VALUE worst_after_it = 0.0
SELECT COUNT(*)                                                            AS depths,
       ROUND(AVG(CAST(s.gr AS DOUBLE) - CAST(f.gr AS DOUBLE)), 4)          AS mean_shift,
       ROUND(MAX(ABS(CAST(s.gr AS DOUBLE) - CAST(f.gr AS DOUBLE) - 2)), 3) AS worst_after_it
FROM {{zone_name}}.data_exchange.first_pass f
JOIN {{zone_name}}.data_exchange.second_pass s
  ON s.tdep = f.tdep;


-- ============================================================================
-- 6. THE LOG AGAINST THE FIRST PASS
-- ============================================================================
-- Where NH-21 was logged twice, by the LAS and by the DLIS.

ASSERT ROW_COUNT = 1
ASSERT VALUE depths = 60
ASSERT VALUE mean_difference = -4.029
ASSERT VALUE correlation = 1.0
SELECT COUNT(*)                                                            AS depths,
       ROUND(AVG(l.gr - CAST(f.gr AS DOUBLE)), 3)                          AS mean_difference,
       ROUND(CORR(l.gr, CAST(f.gr AS DOUBLE)), 4)                          AS correlation
FROM {{zone_name}}.data_exchange.logs l
JOIN {{zone_name}}.data_exchange.first_pass f
  ON f.tdep = l.dept
WHERE l.w_well = 'NH-21';


-- ============================================================================
-- 7. A CUBE WITH THE HEADERS OF ITS TRACES
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE samples = 12288
ASSERT VALUE inlines = 16
ASSERT VALUE crosslines = 12
ASSERT VALUE first_cdp_x = 4801000
ASSERT VALUE last_cdp_x = 4804750
ASSERT VALUE last_cdp_y = 67892750
ASSERT VALUE last_ms = 252.0
ASSERT VALUE highest = 29.999
SELECT COUNT(*)                                                            AS samples,
       COUNT(DISTINCT "inline")                                            AS inlines,
       COUNT(DISTINCT crossline)                                           AS crosslines,
       MIN(cdp_x)                                                          AS first_cdp_x,
       MAX(cdp_x)                                                          AS last_cdp_x,
       MAX(cdp_y)                                                          AS last_cdp_y,
       MAX(z)                                                              AS last_ms,
       ROUND(MAX(CAST(amplitude AS DOUBLE)), 3)                            AS highest
FROM {{zone_name}}.data_exchange.cube;


-- ============================================================================
-- 8. AND WITHOUT THEM
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE samples = 12288
ASSERT VALUE differing = 0
ASSERT VALUE energy = 235652.1
SELECT COUNT(*)                                                            AS samples,
       COUNT(*) FILTER (WHERE b.amplitude IS DISTINCT FROM c.amplitude)    AS differing,
       ROUND(SUM(ABS(CAST(b.amplitude AS DOUBLE))), 1)                     AS energy
FROM {{zone_name}}.data_exchange.cube_bare b
JOIN {{zone_name}}.data_exchange.cube c
  ON c."inline" = b."inline"
 AND c.crossline = b.crossline
 AND c.sample_index = b.sample_index;


-- ============================================================================
-- 9. LICENCES
-- ============================================================================

ASSERT ROW_COUNT = 3
ASSERT RESULT SET INCLUDES (0, 'PL 1201', 'NORDHAVET', 16.0),
    (1, 'PL 1202', 'FJORD ENERGI', 25.0),
    (2, 'PL 1203', 'NORDHAVET', 36.0)
SELECT record_index,
       licence,
       holder,
       CAST(area_km2 AS DOUBLE)                                            AS area
FROM {{zone_name}}.data_exchange.licences
ORDER BY record_index;


-- ============================================================================
-- 10. THEIR OUTLINES ALONE
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE outlines = 3
ASSERT VALUE differing = 0
SELECT COUNT(*)                                                            AS outlines,
       COUNT(*) FILTER (WHERE o.geometry IS DISTINCT FROM l.geometry)      AS differing
FROM {{zone_name}}.data_exchange.outlines o
JOIN {{zone_name}}.data_exchange.licences l
  ON l.record_index = o.record_index;


-- ============================================================================
-- 11. PROPERTIES, AS THEY WERE WRITTEN
-- ============================================================================
-- The multiplication after them is not done: a porosity of 0.18 is 0.18.

ASSERT ROW_COUNT = 5
ASSERT VALUE cells = 48 WHERE k = 0
ASSERT VALUE last_i = 7 WHERE k = 0
ASSERT VALUE last_j = 5 WHERE k = 0
ASSERT VALUE lowest_poro = 0.18 WHERE k = 0
ASSERT VALUE highest_poro = 0.227 WHERE k = 0
ASSERT VALUE mean_ntg = 0.66042 WHERE k = 0
ASSERT VALUE cells = 48 WHERE k = 1
ASSERT VALUE last_i = 7 WHERE k = 1
ASSERT VALUE last_j = 5 WHERE k = 1
ASSERT VALUE lowest_poro = 0.18 WHERE k = 1
ASSERT VALUE highest_poro = 0.239 WHERE k = 1
ASSERT VALUE mean_ntg = 0.72708 WHERE k = 1
ASSERT VALUE cells = 48 WHERE k = 2
ASSERT VALUE last_i = 7 WHERE k = 2
ASSERT VALUE last_j = 5 WHERE k = 2
ASSERT VALUE lowest_poro = 0.18 WHERE k = 2
ASSERT VALUE highest_poro = 0.239 WHERE k = 2
ASSERT VALUE mean_ntg = 0.66042 WHERE k = 2
ASSERT VALUE cells = 48 WHERE k = 3
ASSERT VALUE last_i = 7 WHERE k = 3
ASSERT VALUE last_j = 5 WHERE k = 3
ASSERT VALUE lowest_poro = 0.18 WHERE k = 3
ASSERT VALUE highest_poro = 0.239 WHERE k = 3
ASSERT VALUE mean_ntg = 0.72708 WHERE k = 3
ASSERT VALUE cells = 48 WHERE k = 4
ASSERT VALUE last_i = 7 WHERE k = 4
ASSERT VALUE last_j = 5 WHERE k = 4
ASSERT VALUE lowest_poro = 0.192 WHERE k = 4
ASSERT VALUE highest_poro = 0.239 WHERE k = 4
ASSERT VALUE mean_ntg = 0.66042 WHERE k = 4
SELECT k,
       COUNT(*)                                                            AS cells,
       MAX(i)                                                              AS last_i,
       MAX(j)                                                              AS last_j,
       ROUND(MIN(poro), 4)                                                 AS lowest_poro,
       ROUND(MAX(poro), 4)                                                 AS highest_poro,
       ROUND(AVG(ntg), 5)                                                  AS mean_ntg
FROM {{zone_name}}.data_exchange.properties
GROUP BY k
ORDER BY k;


-- ============================================================================
-- 12. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.data_exchange.accepted_wells
SELECT l.df_file_name                                                      AS source_file,
       l.w_well                                                            AS well,
       l.w_fld                                                             AS field,
       MAX(CAST(l.p_bht AS DOUBLE))                                        AS bht,
       COUNT(*)                                                            AS samples,
       COUNT(l.gr)                                                         AS with_gr
FROM {{zone_name}}.data_exchange.logs l
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.data_exchange.accepted_wells a
    WHERE a.source_file = l.df_file_name
)
GROUP BY l.df_file_name, l.w_well, l.w_fld;


-- ============================================================================
-- 13. LOADER: THE SAME RUN AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.data_exchange.accepted_wells
SELECT l.df_file_name                                                      AS source_file,
       l.w_well                                                            AS well,
       l.w_fld                                                             AS field,
       MAX(CAST(l.p_bht AS DOUBLE))                                        AS bht,
       COUNT(*)                                                            AS samples,
       COUNT(l.gr)                                                         AS with_gr
FROM {{zone_name}}.data_exchange.logs l
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.data_exchange.accepted_wells a
    WHERE a.source_file = l.df_file_name
)
GROUP BY l.df_file_name, l.w_well, l.w_fld;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE wells = 3
ASSERT VALUE fields = 2
ASSERT VALUE samples = 300
ASSERT VALUE with_gr = 288
ASSERT VALUE hottest = 69.5
SELECT COUNT(*)                                                            AS wells,
       COUNT(DISTINCT field)                                               AS fields,
       CAST(SUM(samples) AS BIGINT)                                        AS samples,
       CAST(SUM(with_gr) AS BIGINT)                                        AS with_gr,
       MAX(bht)                                                            AS hottest
FROM {{zone_name}}.data_exchange.accepted_wells;
