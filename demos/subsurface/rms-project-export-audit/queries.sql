-- ============================================================================
-- Reservoir Modelling Project Export Audit - Verification
-- ============================================================================
-- 3000 cells, 240 well samples and two surfaces of 720 nodes.
--
-- Every expected value was computed by roffio, xtgeo and DuckDB from the files
-- this demo ships (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. WHAT EACH ROCK IS
-- ============================================================================
-- The code and its name are both in the file. 120 cells are in no rock: the
-- corner that was never modelled.

ASSERT ROW_COUNT = 5
ASSERT VALUE cells = 724 WHERE rock = 'Channel'
ASSERT VALUE code = 0 WHERE rock = 'Channel'
ASSERT VALUE with_porosity = 724 WHERE rock = 'Channel'
ASSERT VALUE mean_porosity = 0.28862 WHERE rock = 'Channel'
ASSERT VALUE highest_permeability = 486.97 WHERE rock = 'Channel'
ASSERT VALUE cells = 721 WHERE rock = 'Coal'
ASSERT VALUE code = 3 WHERE rock = 'Coal'
ASSERT VALUE with_porosity = 721 WHERE rock = 'Coal'
ASSERT VALUE mean_porosity = 0.10861 WHERE rock = 'Coal'
ASSERT VALUE highest_permeability = 61.31 WHERE rock = 'Coal'
ASSERT VALUE cells = 719 WHERE rock = 'Levee'
ASSERT VALUE code = 1 WHERE rock = 'Levee'
ASSERT VALUE with_porosity = 719 WHERE rock = 'Levee'
ASSERT VALUE mean_porosity = 0.22856 WHERE rock = 'Levee'
ASSERT VALUE highest_permeability = 244.06 WHERE rock = 'Levee'
ASSERT VALUE cells = 716 WHERE rock = 'Shale'
ASSERT VALUE code = 2 WHERE rock = 'Shale'
ASSERT VALUE with_porosity = 716 WHERE rock = 'Shale'
ASSERT VALUE mean_porosity = 0.16855 WHERE rock = 'Shale'
ASSERT VALUE highest_permeability = 122.32 WHERE rock = 'Shale'
ASSERT VALUE cells = 120 WHERE rock = 'not modelled'
ASSERT VALUE code IS NULL WHERE rock = 'not modelled'
ASSERT VALUE with_porosity = 0 WHERE rock = 'not modelled'
ASSERT VALUE mean_porosity IS NULL WHERE rock = 'not modelled'
ASSERT VALUE highest_permeability IS NULL WHERE rock = 'not modelled'
SELECT COALESCE(facies_label, 'not modelled')                              AS rock,
       COUNT(*)                                                            AS cells,
       MIN(facies)                                                         AS code,
       COUNT(poro)                                                         AS with_porosity,
       ROUND(AVG(CAST(poro AS DOUBLE)), 5)                                 AS mean_porosity,
       ROUND(MAX(CAST(permx AS DOUBLE)), 2)                                AS highest_permeability
FROM {{zone_name}}.project_audit.parameters
GROUP BY COALESCE(facies_label, 'not modelled')
ORDER BY rock;


-- ============================================================================
-- 2. ZONES BY LAYER
-- ============================================================================

ASSERT ROW_COUNT = 3
ASSERT VALUE cells = 1200 WHERE zone_label = 'Upper'
ASSERT VALUE code = 1 WHERE zone_label = 'Upper'
ASSERT VALUE first_layer = 0 WHERE zone_label = 'Upper'
ASSERT VALUE last_layer = 3 WHERE zone_label = 'Upper'
ASSERT VALUE cells = 1200 WHERE zone_label = 'Middle'
ASSERT VALUE code = 2 WHERE zone_label = 'Middle'
ASSERT VALUE first_layer = 4 WHERE zone_label = 'Middle'
ASSERT VALUE last_layer = 7 WHERE zone_label = 'Middle'
ASSERT VALUE cells = 600 WHERE zone_label = 'Lower'
ASSERT VALUE code = 3 WHERE zone_label = 'Lower'
ASSERT VALUE first_layer = 8 WHERE zone_label = 'Lower'
ASSERT VALUE last_layer = 9 WHERE zone_label = 'Lower'
SELECT zone_label,
       COUNT(*)                                                            AS cells,
       MIN(zone)                                                           AS code,
       MIN(k)                                                              AS first_layer,
       MAX(k)                                                              AS last_layer
FROM {{zone_name}}.project_audit.parameters
GROUP BY zone_label
ORDER BY code;


-- ============================================================================
-- 3. TWO PARAMETERS OF FOUR
-- ============================================================================
-- The same cells with the same values, and no column for the rest.

ASSERT ROW_COUNT = 1
ASSERT VALUE cells = 3000
ASSERT VALUE porosity_differs = 0
ASSERT VALUE rock_differs = 0
ASSERT VALUE name_differs = 0
SELECT COUNT(*)                                                                         AS cells,
       COUNT(*) FILTER (WHERE p.poro IS DISTINCT FROM a.poro)                           AS porosity_differs,
       COUNT(*) FILTER (WHERE p.facies IS DISTINCT FROM a.facies)                       AS rock_differs,
       COUNT(*) FILTER (WHERE p.facies_label IS DISTINCT FROM a.facies_label)           AS name_differs
FROM {{zone_name}}.project_audit.porosity p
JOIN {{zone_name}}.project_audit.parameters a
  ON a.cell_index = p.cell_index;


-- ============================================================================
-- 4. UNDEFINED, AS IT IS WRITTEN
-- ============================================================================
-- Left as it is, -999 is a porosity, and an average of it is nothing.

ASSERT ROW_COUNT = 1
ASSERT VALUE undefined_porosity = 120
ASSERT VALUE undefined_permeability = 120
ASSERT VALUE undefined_rock = 120
ASSERT VALUE mean_of_everything = -39.76924
ASSERT VALUE mean_of_porosity = 0.19871
ASSERT VALUE corner_from_i = 16
ASSERT VALUE corner_to_j = 2
SELECT COUNT(*) FILTER (WHERE poro = -999)                                 AS undefined_porosity,
       COUNT(*) FILTER (WHERE permx = -999)                                AS undefined_permeability,
       COUNT(*) FILTER (WHERE facies = -999)                               AS undefined_rock,
       ROUND(AVG(CAST(poro AS DOUBLE)), 5)                                 AS mean_of_everything,
       ROUND(AVG(CASE WHEN poro <> -999 THEN CAST(poro AS DOUBLE) END), 5) AS mean_of_porosity,
       MIN(i) FILTER (WHERE poro = -999)                                   AS corner_from_i,
       MAX(j) FILTER (WHERE poro = -999)                                   AS corner_to_j
FROM {{zone_name}}.project_audit.as_written;


-- ============================================================================
-- 5. THREE WELLS
-- ============================================================================
-- A name has spaces in it and the numbers after it are the place of the head.

ASSERT ROW_COUNT = 3
ASSERT VALUE source_file = 'T-1.rmswell' WHERE well_name = 'NO 34/8-T-1 H'
ASSERT VALUE samples = 60 WHERE well_name = 'NO 34/8-T-1 H'
ASSERT VALUE head_x = 480210.5 WHERE well_name = 'NO 34/8-T-1 H'
ASSERT VALUE head_y = 6790120.25 WHERE well_name = 'NO 34/8-T-1 H'
ASSERT VALUE rkb = 31.0 WHERE well_name = 'NO 34/8-T-1 H'
ASSERT VALUE with_phit = 56 WHERE well_name = 'NO 34/8-T-1 H'
ASSERT VALUE mean_phit = 0.20594 WHERE well_name = 'NO 34/8-T-1 H'
ASSERT VALUE highest_klogh = 345.144 WHERE well_name = 'NO 34/8-T-1 H'
ASSERT VALUE source_file = 'T-2.rmswell' WHERE well_name = 'NO 34/8-T-2'
ASSERT VALUE samples = 80 WHERE well_name = 'NO 34/8-T-2'
ASSERT VALUE head_x = 480875.0 WHERE well_name = 'NO 34/8-T-2'
ASSERT VALUE head_y = 6790440.5 WHERE well_name = 'NO 34/8-T-2'
ASSERT VALUE rkb = 31.0 WHERE well_name = 'NO 34/8-T-2'
ASSERT VALUE with_phit = 75 WHERE well_name = 'NO 34/8-T-2'
ASSERT VALUE mean_phit = 0.2112 WHERE well_name = 'NO 34/8-T-2'
ASSERT VALUE highest_klogh = 405.509 WHERE well_name = 'NO 34/8-T-2'
ASSERT VALUE source_file = 'T-3.rmswell' WHERE well_name = 'NO 34/8-T-3 A'
ASSERT VALUE samples = 100 WHERE well_name = 'NO 34/8-T-3 A'
ASSERT VALUE head_x = 481320.75 WHERE well_name = 'NO 34/8-T-3 A'
ASSERT VALUE head_y = 6789655.0 WHERE well_name = 'NO 34/8-T-3 A'
ASSERT VALUE rkb = 28.5 WHERE well_name = 'NO 34/8-T-3 A'
ASSERT VALUE with_phit = 94 WHERE well_name = 'NO 34/8-T-3 A'
ASSERT VALUE mean_phit = 0.21437 WHERE well_name = 'NO 34/8-T-3 A'
ASSERT VALUE highest_klogh = 434.51 WHERE well_name = 'NO 34/8-T-3 A'
SELECT well_name,
       MAX(df_file_name)                                                   AS source_file,
       COUNT(*)                                                            AS samples,
       MAX(well_x)                                                         AS head_x,
       MAX(well_y)                                                         AS head_y,
       MAX(well_rkb)                                                       AS rkb,
       COUNT(phit)                                                         AS with_phit,
       ROUND(AVG(phit), 5)                                                 AS mean_phit,
       ROUND(MAX(klogh), 3)                                                AS highest_klogh
FROM {{zone_name}}.project_audit.wells
GROUP BY well_name
ORDER BY well_name;


-- ============================================================================
-- 6. A HEAD BY ANOTHER NAME
-- ============================================================================

ASSERT ROW_COUNT = 3
ASSERT RESULT SET INCLUDES ('NO 34/8-T-1 H', 480210.5, 31.0, 2491.3),
    ('NO 34/8-T-2', 480875.0, 31.0, 2505.3),
    ('NO 34/8-T-3 A', 481320.75, 28.5, 2519.3)
SELECT head_name                                                           AS well,
       head_x,
       head_rkb,
       ROUND(MAX(m_depth), 2)                                               AS deepest
FROM {{zone_name}}.project_audit.wells_prefixed
GROUP BY head_name, head_x, head_rkb
ORDER BY head_name;


-- ============================================================================
-- 7. TWO LOGS, NO HEAD, AND WHAT IS ABSENT LEFT IN
-- ============================================================================

ASSERT ROW_COUNT = 3
ASSERT VALUE samples = 60 WHERE source_file = 'T-1.rmswell'
ASSERT VALUE phit_absent = 4 WHERE source_file = 'T-1.rmswell'
ASSERT VALUE zone_absent = 2 WHERE source_file = 'T-1.rmswell'
ASSERT VALUE shallowest = 2310.0 WHERE source_file = 'T-1.rmswell'
ASSERT VALUE easternmost = 480299.0 WHERE source_file = 'T-1.rmswell'
ASSERT VALUE samples = 80 WHERE source_file = 'T-2.rmswell'
ASSERT VALUE phit_absent = 5 WHERE source_file = 'T-2.rmswell'
ASSERT VALUE zone_absent = 2 WHERE source_file = 'T-2.rmswell'
ASSERT VALUE shallowest = 2322.0 WHERE source_file = 'T-2.rmswell'
ASSERT VALUE easternmost = 480993.5 WHERE source_file = 'T-2.rmswell'
ASSERT VALUE samples = 100 WHERE source_file = 'T-3.rmswell'
ASSERT VALUE phit_absent = 6 WHERE source_file = 'T-3.rmswell'
ASSERT VALUE zone_absent = 2 WHERE source_file = 'T-3.rmswell'
ASSERT VALUE shallowest = 2334.0 WHERE source_file = 'T-3.rmswell'
ASSERT VALUE easternmost = 481469.25 WHERE source_file = 'T-3.rmswell'
SELECT df_file_name                                                        AS source_file,
       COUNT(*)                                                            AS samples,
       COUNT(*) FILTER (WHERE phit = -999)                                 AS phit_absent,
       COUNT(*) FILTER (WHERE zone = -999)                                 AS zone_absent,
       ROUND(MIN(z_tvdss), 3)                                              AS shallowest,
       ROUND(MAX(x_utme), 3)                                               AS easternmost
FROM {{zone_name}}.project_audit.wells_two_logs
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 8. FACIES IN THE WELLS AND IN THE MODEL
-- ============================================================================
-- The share of each rock, as a check of the one against the other.

ASSERT ROW_COUNT = 4
ASSERT VALUE samples = 60 WHERE rock = 'Channel'
ASSERT VALUE cells = 724 WHERE rock = 'Channel'
ASSERT VALUE share_of_wells = 25.0 WHERE rock = 'Channel'
ASSERT VALUE share_of_model = 25.14 WHERE rock = 'Channel'
ASSERT VALUE samples = 60 WHERE rock = 'Coal'
ASSERT VALUE cells = 721 WHERE rock = 'Coal'
ASSERT VALUE share_of_wells = 25.0 WHERE rock = 'Coal'
ASSERT VALUE share_of_model = 25.03 WHERE rock = 'Coal'
ASSERT VALUE samples = 60 WHERE rock = 'Levee'
ASSERT VALUE cells = 719 WHERE rock = 'Levee'
ASSERT VALUE share_of_wells = 25.0 WHERE rock = 'Levee'
ASSERT VALUE share_of_model = 24.97 WHERE rock = 'Levee'
ASSERT VALUE samples = 60 WHERE rock = 'Shale'
ASSERT VALUE cells = 716 WHERE rock = 'Shale'
ASSERT VALUE share_of_wells = 25.0 WHERE rock = 'Shale'
ASSERT VALUE share_of_model = 24.86 WHERE rock = 'Shale'
SELECT w.rock,
       w.samples,
       m.cells,
       ROUND(100.0 * w.samples / SUM(w.samples) OVER (), 2)                AS share_of_wells,
       ROUND(100.0 * m.cells / SUM(m.cells) OVER (), 2)                    AS share_of_model
FROM (
    SELECT facies_label AS rock, COUNT(*) AS samples
    FROM {{zone_name}}.project_audit.wells
    WHERE facies_label IS NOT NULL
    GROUP BY facies_label
) w
JOIN (
    SELECT facies_label AS rock, COUNT(*) AS cells
    FROM {{zone_name}}.project_audit.parameters
    WHERE facies_label IS NOT NULL
    GROUP BY facies_label
) m
  ON m.rock = w.rock
ORDER BY w.rock;


-- ============================================================================
-- 9. A SURFACE THAT IS NOT CALLED ONE
-- ============================================================================
-- 720 nodes turned by 20 degrees, 21 of them outside the polygon.

ASSERT ROW_COUNT = 1
ASSERT VALUE nodes = 699
ASSERT VALUE shallowest = 2302.504
ASSERT VALUE deepest = 2359.146
ASSERT VALUE mean_depth = 2323.9295
ASSERT VALUE west = 479606.68
ASSERT VALUE east = 481362.55
ASSERT VALUE south = 6789602.61
ASSERT VALUE north = 6791076.58
SELECT COUNT(*)                                                            AS nodes,
       ROUND(MIN(value), 3)                                                AS shallowest,
       ROUND(MAX(value), 3)                                                AS deepest,
       ROUND(AVG(value), 4)                                                AS mean_depth,
       ROUND(MIN(x), 2)                                                    AS west,
       ROUND(MAX(x), 2)                                                    AS east,
       ROUND(MIN(y), 2)                                                    AS south,
       ROUND(MAX(y), 2)                                                    AS north
FROM {{zone_name}}.project_audit.top;


-- ============================================================================
-- 10. WHAT ANOTHER PACKAGE CALLS UNDEFINED
-- ============================================================================
-- 30 nodes of 99999 m, until undefined_value says what they are.

ASSERT ROW_COUNT = 2
ASSERT VALUE nodes = 720 WHERE read_as = 'as it is'
ASSERT VALUE of_99999 = 30 WHERE read_as = 'as it is'
ASSERT VALUE mean_depth = 6437.084 WHERE read_as = 'as it is'
ASSERT VALUE nodes = 690 WHERE read_as = 'with an undefined value'
ASSERT VALUE of_99999 = 0 WHERE read_as = 'with an undefined value'
ASSERT VALUE mean_depth = 2369.175 WHERE read_as = 'with an undefined value'
SELECT 'as it is' AS read_as,
       COUNT(*)                                                            AS nodes,
       COUNT(*) FILTER (WHERE value > 90000)                               AS of_99999,
       ROUND(AVG(value), 3)                                                AS mean_depth
FROM {{zone_name}}.project_audit.base_as_is
UNION ALL
SELECT 'with an undefined value',
       COUNT(*),
       COUNT(*) FILTER (WHERE value > 90000),
       ROUND(AVG(value), 3)
FROM {{zone_name}}.project_audit.base
ORDER BY read_as;


-- ============================================================================
-- 11. THICKNESS WHERE THERE ARE BOTH
-- ============================================================================
-- The two surfaces are one lattice, so their nodes have the same place.

ASSERT ROW_COUNT = 1
ASSERT VALUE nodes = 669
ASSERT VALUE thinnest = 40.0
ASSERT VALUE thickest = 54.5
ASSERT VALUE mean_thickness = 47.1711
SELECT COUNT(*)                                                            AS nodes,
       ROUND(MIN(b.value - t.value), 3)                                    AS thinnest,
       ROUND(MAX(b.value - t.value), 3)                                    AS thickest,
       ROUND(AVG(b.value - t.value), 4)                                    AS mean_thickness
FROM {{zone_name}}.project_audit.top t
JOIN {{zone_name}}.project_audit.base b
  ON ROUND(b.x, 1) = ROUND(t.x, 1)
 AND ROUND(b.y, 1) = ROUND(t.y, 1);


-- ============================================================================
-- 12. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.project_audit.well_summary
SELECT w.df_file_name                                                      AS source_file,
       w.well_name                                                         AS well,
       COUNT(*)                                                            AS samples,
       COUNT(w.phit)                                                       AS with_phit,
       AVG(w.phit)                                                         AS mean_phit
FROM {{zone_name}}.project_audit.wells w
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.project_audit.well_summary s
    WHERE s.source_file = w.df_file_name
)
GROUP BY w.df_file_name, w.well_name;


-- ============================================================================
-- 13. LOADER: THE SAME RUN AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.project_audit.well_summary
SELECT w.df_file_name                                                      AS source_file,
       w.well_name                                                         AS well,
       COUNT(*)                                                            AS samples,
       COUNT(w.phit)                                                       AS with_phit,
       AVG(w.phit)                                                         AS mean_phit
FROM {{zone_name}}.project_audit.wells w
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.project_audit.well_summary s
    WHERE s.source_file = w.df_file_name
)
GROUP BY w.df_file_name, w.well_name;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE wells = 3
ASSERT VALUE samples = 240
ASSERT VALUE with_phit = 225
ASSERT VALUE poorest = 0.20594
ASSERT VALUE richest = 0.21437
SELECT COUNT(*)                                                            AS wells,
       CAST(SUM(samples) AS BIGINT)                                        AS samples,
       CAST(SUM(with_phit) AS BIGINT)                                      AS with_phit,
       ROUND(MIN(mean_phit), 5)                                            AS poorest,
       ROUND(MAX(mean_phit), 5)                                            AS richest
FROM {{zone_name}}.project_audit.well_summary;
