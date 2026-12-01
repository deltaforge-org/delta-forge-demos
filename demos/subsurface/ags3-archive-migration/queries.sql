-- ============================================================================
-- Ground Investigation Archive Migration - Verification
-- ============================================================================
-- 8 holes, 32 strata and 40 tests, twice.
--
-- Every expected value was computed by Python's CSV reader, python-ags4 and
-- DuckDB from the files this demo ships (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. THE GROUPS OF THE ARCHIVE COPY
-- ============================================================================
-- In long form every group of a file is in one table. PILE is the project's own
-- and is written with a question mark.

ASSERT ROW_COUNT = 5
ASSERT VALUE records = 32 WHERE group_name = 'GEOL'
ASSERT VALUE headings = 5 WHERE group_name = 'GEOL'
ASSERT VALUE fields = 160 WHERE group_name = 'GEOL'
ASSERT VALUE with_text = 160 WHERE group_name = 'GEOL'
ASSERT VALUE numbers = 64 WHERE group_name = 'GEOL'
ASSERT VALUE records = 8 WHERE group_name = 'HOLE'
ASSERT VALUE headings = 6 WHERE group_name = 'HOLE'
ASSERT VALUE fields = 48 WHERE group_name = 'HOLE'
ASSERT VALUE with_text = 48 WHERE group_name = 'HOLE'
ASSERT VALUE numbers = 32 WHERE group_name = 'HOLE'
ASSERT VALUE records = 40 WHERE group_name = 'ISPT'
ASSERT VALUE headings = 4 WHERE group_name = 'ISPT'
ASSERT VALUE fields = 160 WHERE group_name = 'ISPT'
ASSERT VALUE with_text = 158 WHERE group_name = 'ISPT'
ASSERT VALUE numbers = 78 WHERE group_name = 'ISPT'
ASSERT VALUE records = 3 WHERE group_name = 'PILE'
ASSERT VALUE headings = 3 WHERE group_name = 'PILE'
ASSERT VALUE fields = 9 WHERE group_name = 'PILE'
ASSERT VALUE with_text = 9 WHERE group_name = 'PILE'
ASSERT VALUE numbers = 6 WHERE group_name = 'PILE'
ASSERT VALUE records = 1 WHERE group_name = 'PROJ'
ASSERT VALUE headings = 4 WHERE group_name = 'PROJ'
ASSERT VALUE fields = 4 WHERE group_name = 'PROJ'
ASSERT VALUE with_text = 4 WHERE group_name = 'PROJ'
ASSERT VALUE numbers = 2 WHERE group_name = 'PROJ'
SELECT "group"                                                             AS group_name,
       COUNT(DISTINCT row_index)                                           AS records,
       COUNT(DISTINCT heading)                                             AS headings,
       COUNT(*)                                                            AS fields,
       COUNT(text)                                                         AS with_text,
       COUNT(value)                                                        AS numbers
FROM {{zone_name}}.ags_migration.archive
GROUP BY "group"
ORDER BY group_name;


-- ============================================================================
-- 2. HOLES
-- ============================================================================
-- The version before has no types. A column with a unit and nothing but numbers
-- is a number.

ASSERT ROW_COUNT = 1
ASSERT VALUE holes = 8
ASSERT VALUE west = 534210.5
ASSERT VALUE east = 534471.25
ASSERT VALUE lowest_ground = 3.8
ASSERT VALUE deepest = 16.0
ASSERT VALUE cable_percussion = 5
SELECT COUNT(*)                                                            AS holes,
       ROUND(MIN(hole_nate), 2)                                            AS west,
       ROUND(MAX(hole_nate), 2)                                            AS east,
       ROUND(MIN(hole_gl), 2)                                              AS lowest_ground,
       ROUND(MAX(hole_fdep), 2)                                            AS deepest,
       COUNT(*) FILTER (WHERE hole_type = 'CP')                            AS cable_percussion
FROM (
    SELECT hole_id, hole_type, CAST(hole_nate AS DOUBLE) AS hole_nate, CAST(hole_gl AS DOUBLE) AS hole_gl,
           CAST(hole_fdep AS DOUBLE) AS hole_fdep
    FROM {{zone_name}}.ags_migration.old_holes
) h;


-- ============================================================================
-- 3. A DESCRIPTION THAT GOES ON
-- ============================================================================
-- BH06 from 4.00 m has a description of two lines in the file, the second under
-- <CONT>. It is one text here, with its quotes.

ASSERT ROW_COUNT = 1
ASSERT VALUE legend = 'LC'
ASSERT VALUE characters = 274
ASSERT VALUE begins = 'Very stiff, closely fissu'
ASSERT VALUE ends = '"hard, blue, and worse than the last".'
SELECT geol_leg                                                            AS legend,
       LENGTH(geol_desc)                                                   AS characters,
       SUBSTR(geol_desc, 1, 25)                                            AS begins,
       SUBSTR(geol_desc, LENGTH(geol_desc) - 37)                           AS ends
FROM {{zone_name}}.ags_migration.old_strata
WHERE hole_id = 'BH06'
  AND CAST(geol_top AS DOUBLE) = 4;


-- ============================================================================
-- 4. THICKNESS OF EACH STRATUM
-- ============================================================================

ASSERT ROW_COUNT = 4
ASSERT VALUE strata = 8 WHERE legend = 'GTT'
ASSERT VALUE mean_thickness = 2.8 WHERE legend = 'GTT'
ASSERT VALUE deepest_base = 4.0 WHERE legend = 'GTT'
ASSERT VALUE strata = 8 WHERE legend = 'LC'
ASSERT VALUE mean_thickness = 6.85 WHERE legend = 'LC'
ASSERT VALUE deepest_base = 11.2 WHERE legend = 'LC'
ASSERT VALUE strata = 8 WHERE legend = 'MG'
ASSERT VALUE mean_thickness = 1.2 WHERE legend = 'MG'
ASSERT VALUE deepest_base = 1.2 WHERE legend = 'MG'
ASSERT VALUE strata = 8 WHERE legend = 'THS'
ASSERT VALUE mean_thickness = 3.0 WHERE legend = 'THS'
ASSERT VALUE deepest_base = 14.2 WHERE legend = 'THS'
SELECT geol_leg                                                            AS legend,
       COUNT(*)                                                            AS strata,
       ROUND(AVG(CAST(geol_base AS DOUBLE) - CAST(geol_top AS DOUBLE)), 4) AS mean_thickness,
       ROUND(MAX(CAST(geol_base AS DOUBLE)), 2)                            AS deepest_base
FROM {{zone_name}}.ags_migration.old_strata
GROUP BY geol_leg
ORDER BY geol_leg;


-- ============================================================================
-- 5. LOCATIONS, OLD AND NEW
-- ============================================================================
-- HOLE became LOCA. Every one is there and where it was.

ASSERT ROW_COUNT = 1
ASSERT VALUE locations = 8
ASSERT VALUE moved = 0
ASSERT VALUE at_another_level = 0
SELECT COUNT(*)                                                                         AS locations,
       COUNT(*) FILTER (WHERE CAST(n.loca_nate AS DOUBLE) <> CAST(o.hole_nate AS DOUBLE)
                           OR CAST(n.loca_natn AS DOUBLE) <> CAST(o.hole_natn AS DOUBLE)) AS moved,
       COUNT(*) FILTER (WHERE CAST(n.loca_gl AS DOUBLE) <> CAST(o.hole_gl AS DOUBLE))   AS at_another_level
FROM {{zone_name}}.ags_migration.old_holes o
JOIN {{zone_name}}.ags_migration.new_locations n
  ON n.loca_id = o.hole_id;


-- ============================================================================
-- 6. STRATA, OLD AND NEW
-- ============================================================================
-- A base was typed as 4.10 that was 4.00.

ASSERT ROW_COUNT = 1
ASSERT RESULT SET INCLUDES ('BH03', 1.2, 4.0, 4.1)
SELECT o.hole_id                                                           AS hole,
       CAST(o.geol_top AS DOUBLE)                                          AS top_m,
       CAST(o.geol_base AS DOUBLE)                                         AS base_1998,
       CAST(n.geol_base AS DOUBLE)                                         AS base_2026
FROM {{zone_name}}.ags_migration.old_strata o
JOIN {{zone_name}}.ags_migration.new_strata n
  ON n.loca_id = o.hole_id
 AND CAST(n.geol_top AS DOUBLE) = CAST(o.geol_top AS DOUBLE)
WHERE CAST(n.geol_base AS DOUBLE) <> CAST(o.geol_base AS DOUBLE)
   OR n.geol_desc <> o.geol_desc
   OR n.geol_leg <> o.geol_leg
ORDER BY o.hole_id;


-- ============================================================================
-- 7. DESCRIPTIONS, LETTER FOR LETTER
-- ============================================================================
-- Commas, doubled quotes and the one that goes on.

ASSERT ROW_COUNT = 1
ASSERT VALUE strata = 32
ASSERT VALUE same_description = 32
ASSERT VALUE with_quotes = 9
ASSERT VALUE characters = 1411
SELECT COUNT(*)                                                            AS strata,
       COUNT(*) FILTER (WHERE n.geol_desc = o.geol_desc)                   AS same_description,
       COUNT(*) FILTER (WHERE o.geol_desc LIKE '%"%')                      AS with_quotes,
       SUM(LENGTH(o.geol_desc))                                            AS characters
FROM {{zone_name}}.ags_migration.old_strata o
JOIN {{zone_name}}.ags_migration.new_strata n
  ON n.loca_id = o.hole_id
 AND CAST(n.geol_top AS DOUBLE) = CAST(o.geol_top AS DOUBLE);


-- ============================================================================
-- 8. TESTS, OLD AND NEW
-- ============================================================================
-- Two tests have no result in either, and one has another in the new.

ASSERT ROW_COUNT = 1
ASSERT VALUE tests = 40
ASSERT VALUE no_result_in_either = 2
ASSERT VALUE differing = 1
ASSERT VALUE which_hole = 'BH07'
ASSERT VALUE typed_as = 51.0
SELECT COUNT(*)                                                            AS tests,
       COUNT(*) FILTER (WHERE o.ispt_nval IS NULL AND n.ispt_nval IS NULL) AS no_result_in_either,
       COUNT(*) FILTER (WHERE CAST(o.ispt_nval AS DOUBLE) IS DISTINCT FROM CAST(n.ispt_nval AS DOUBLE)) AS differing,
       MAX(CASE WHEN CAST(o.ispt_nval AS DOUBLE) IS DISTINCT FROM CAST(n.ispt_nval AS DOUBLE)
                THEN o.hole_id END)                                        AS which_hole,
       MAX(CASE WHEN CAST(o.ispt_nval AS DOUBLE) IS DISTINCT FROM CAST(n.ispt_nval AS DOUBLE)
                THEN CAST(n.ispt_nval AS DOUBLE) END)                      AS typed_as
FROM {{zone_name}}.ags_migration.old_tests o
JOIN {{zone_name}}.ags_migration.new_tests n
  ON n.loca_id = o.hole_id
 AND CAST(n.ispt_top AS DOUBLE) = CAST(o.ispt_top AS DOUBLE);


-- ============================================================================
-- 9. N WITH DEPTH
-- ============================================================================

ASSERT ROW_COUNT = 5
ASSERT VALUE tests = 8 WHERE depth = 1.0
ASSERT VALUE results = 8 WHERE depth = 1.0
ASSERT VALUE mean_n = 6.5 WHERE depth = 1.0
ASSERT VALUE highest_n = 9.0 WHERE depth = 1.0
ASSERT VALUE tests = 8 WHERE depth = 3.5
ASSERT VALUE results = 8 WHERE depth = 3.5
ASSERT VALUE mean_n = 9.0 WHERE depth = 3.5
ASSERT VALUE highest_n = 12.0 WHERE depth = 3.5
ASSERT VALUE tests = 8 WHERE depth = 6.0
ASSERT VALUE results = 8 WHERE depth = 6.0
ASSERT VALUE mean_n = 12.25 WHERE depth = 6.0
ASSERT VALUE highest_n = 15.0 WHERE depth = 6.0
ASSERT VALUE tests = 8 WHERE depth = 8.5
ASSERT VALUE results = 7 WHERE depth = 8.5
ASSERT VALUE mean_n = 15.4286 WHERE depth = 8.5
ASSERT VALUE highest_n = 18.0 WHERE depth = 8.5
ASSERT VALUE tests = 8 WHERE depth = 11.0
ASSERT VALUE results = 7 WHERE depth = 11.0
ASSERT VALUE mean_n = 18.8571 WHERE depth = 11.0
ASSERT VALUE highest_n = 21.0 WHERE depth = 11.0
SELECT CAST(ispt_top AS DOUBLE)                                            AS depth,
       COUNT(*)                                                            AS tests,
       COUNT(ispt_nval)                                                    AS results,
       ROUND(AVG(CAST(ispt_nval AS DOUBLE)), 4)                            AS mean_n,
       MAX(CAST(ispt_nval AS DOUBLE))                                      AS highest_n
FROM {{zone_name}}.ags_migration.old_tests
GROUP BY CAST(ispt_top AS DOUBLE)
ORDER BY depth;


-- ============================================================================
-- 10. THE PROJECT'S OWN GROUP
-- ============================================================================

ASSERT ROW_COUNT = 3
ASSERT RESULT SET INCLUDES ('BH01', 600.0, 1850.0),
    ('BH04', 750.0, 2600.0),
    ('BH07', 750.0, 2450.0)
SELECT hole_id,
       CAST(pile_dia AS DOUBLE)                                            AS diameter_mm,
       CAST(pile_load AS DOUBLE)                                           AS load_kn
FROM {{zone_name}}.ags_migration.old_piles
ORDER BY hole_id;


-- ============================================================================
-- 11. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.ags_migration.migrated_strata
SELECT o.df_file_name                                                      AS source_file,
       o.hole_id                                                           AS hole,
       CAST(o.geol_top AS DOUBLE)                                          AS top_m,
       CAST(o.geol_base AS DOUBLE)                                         AS base_m,
       o.geol_leg                                                          AS legend,
       o.geol_desc                                                         AS description
FROM {{zone_name}}.ags_migration.old_strata o
JOIN {{zone_name}}.ags_migration.new_strata n
  ON n.loca_id = o.hole_id
 AND CAST(n.geol_top AS DOUBLE) = CAST(o.geol_top AS DOUBLE)
 AND CAST(n.geol_base AS DOUBLE) = CAST(o.geol_base AS DOUBLE)
 AND n.geol_desc = o.geol_desc
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.ags_migration.migrated_strata m
    WHERE m.source_file = o.df_file_name
);


-- ============================================================================
-- 12. LOADER: THE SAME RUN AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.ags_migration.migrated_strata
SELECT o.df_file_name                                                      AS source_file,
       o.hole_id                                                           AS hole,
       CAST(o.geol_top AS DOUBLE)                                          AS top_m,
       CAST(o.geol_base AS DOUBLE)                                         AS base_m,
       o.geol_leg                                                          AS legend,
       o.geol_desc                                                         AS description
FROM {{zone_name}}.ags_migration.old_strata o
JOIN {{zone_name}}.ags_migration.new_strata n
  ON n.loca_id = o.hole_id
 AND CAST(n.geol_top AS DOUBLE) = CAST(o.geol_top AS DOUBLE)
 AND CAST(n.geol_base AS DOUBLE) = CAST(o.geol_base AS DOUBLE)
 AND n.geol_desc = o.geol_desc
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.ags_migration.migrated_strata m
    WHERE m.source_file = o.df_file_name
);


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE strata = 31
ASSERT VALUE holes = 8
ASSERT VALUE legends = 4
ASSERT VALUE metres = 108.0
ASSERT VALUE longest_description = 274
SELECT COUNT(*)                                                            AS strata,
       COUNT(DISTINCT hole)                                                AS holes,
       COUNT(DISTINCT legend)                                              AS legends,
       ROUND(SUM(base_m - top_m), 2)                                       AS metres,
       MAX(LENGTH(description))                                            AS longest_description
FROM {{zone_name}}.ags_migration.migrated_strata;
