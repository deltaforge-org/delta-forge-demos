-- ============================================================================
-- Documents of Another Shape - Verification
-- ============================================================================
-- Three assemblies, twelve intervals, ten tests and nine installations.
--
-- Every expected value was computed by libxml2, Python's JSON reader and DuckDB
-- from the files this demo ships (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. A ROW AN ASSEMBLY
-- ============================================================================
-- The profile has nothing to explode in a tubular, so a tubular is a row, and
-- its parts are in it as a list.

ASSERT ROW_COUNT = 3
ASSERT VALUE well = 'NH-21' WHERE assembly = 'BHA 4'
ASSERT VALUE uid = 't-1' WHERE assembly = 'BHA 4'
ASSERT VALUE has_collars = 'yes' WHERE assembly = 'BHA 4'
ASSERT VALUE has_pipe = 'yes' WHERE assembly = 'BHA 4'
ASSERT VALUE well = 'NH-22' WHERE assembly = 'BHA 5'
ASSERT VALUE uid = 't-2' WHERE assembly = 'BHA 5'
ASSERT VALUE has_collars = 'yes' WHERE assembly = 'BHA 5'
ASSERT VALUE has_pipe = 'yes' WHERE assembly = 'BHA 5'
ASSERT VALUE well = 'NH-30' WHERE assembly = 'BHA 6'
ASSERT VALUE uid = 't-3' WHERE assembly = 'BHA 6'
ASSERT VALUE has_collars = 'yes' WHERE assembly = 'BHA 6'
ASSERT VALUE has_pipe = 'no' WHERE assembly = 'BHA 6'
SELECT tubulars_tubular_name                                               AS assembly,
       tubulars_tubular_name_well                                          AS well,
       tubulars_tubular_attr_uid                                           AS uid,
       CASE WHEN tubulars_tubular_tubular_component_type_tubular_comp LIKE '%drill collar%'
            THEN 'yes' ELSE 'no' END                                       AS has_collars,
       CASE WHEN tubulars_tubular_tubular_component_type_tubular_comp LIKE '%drill pipe%'
            THEN 'yes' ELSE 'no' END                                       AS has_pipe
FROM {{zone_name}}.document_shapes.assemblies
ORDER BY assembly;


-- ============================================================================
-- 2. A ROW A PART
-- ============================================================================

ASSERT ROW_COUNT = 3
ASSERT VALUE parts = 6 WHERE assembly = 'BHA 4'
ASSERT VALUE unit = 'm' WHERE assembly = 'BHA 4'
ASSERT VALUE metres = 2990.95 WHERE assembly = 'BHA 4'
ASSERT VALUE tonnes = 98.138 WHERE assembly = 'BHA 4'
ASSERT VALUE widest = 0.3112 WHERE assembly = 'BHA 4'
ASSERT VALUE parts = 5 WHERE assembly = 'BHA 5'
ASSERT VALUE unit = 'm' WHERE assembly = 'BHA 5'
ASSERT VALUE metres = 108.45 WHERE assembly = 'BHA 5'
ASSERT VALUE tonnes = 15.632 WHERE assembly = 'BHA 5'
ASSERT VALUE widest = 0.3112 WHERE assembly = 'BHA 5'
ASSERT VALUE parts = 4 WHERE assembly = 'BHA 6'
ASSERT VALUE unit = 'm' WHERE assembly = 'BHA 6'
ASSERT VALUE metres = 57.15 WHERE assembly = 'BHA 6'
ASSERT VALUE tonnes = 12.62 WHERE assembly = 'BHA 6'
ASSERT VALUE widest = 0.3112 WHERE assembly = 'BHA 6'
SELECT tubulars_tubular_name                                               AS assembly,
       COUNT(*)                                                            AS parts,
       MAX(tubulars_tubular_tubular_component_len_attr_uom)                AS unit,
       ROUND(SUM(CAST(tubulars_tubular_tubular_component_len AS DOUBLE)), 2) AS metres,
       ROUND(SUM(CAST(tubulars_tubular_tubular_component_len AS DOUBLE)
                 * CAST(tubulars_tubular_tubular_component_wt_per_len AS DOUBLE)) / 1000, 3) AS tonnes,
       MAX(CAST(tubulars_tubular_tubular_component_od AS DOUBLE))          AS widest
FROM {{zone_name}}.document_shapes.parts
GROUP BY tubulars_tubular_name
ORDER BY assembly;


-- ============================================================================
-- 3. THE PARTS BY THEMSELVES
-- ============================================================================
-- Where a part is the row, what it is a part of is not in it.

ASSERT ROW_COUNT = 6
ASSERT VALUE of_them = 3 WHERE part = 'MWD'
ASSERT VALUE metres = 32.7 WHERE part = 'MWD'
ASSERT VALUE of_them = 3 WHERE part = 'bit'
ASSERT VALUE metres = 5.25 WHERE part = 'bit'
ASSERT VALUE of_them = 3 WHERE part = 'drill collar'
ASSERT VALUE metres = 88.2 WHERE part = 'drill collar'
ASSERT VALUE of_them = 1 WHERE part = 'drill pipe'
ASSERT VALUE metres = 2890.0 WHERE part = 'drill pipe'
ASSERT VALUE of_them = 2 WHERE part = 'heavy weight drill pipe'
ASSERT VALUE metres = 113.1 WHERE part = 'heavy weight drill pipe'
ASSERT VALUE of_them = 3 WHERE part = 'rotary steerable'
ASSERT VALUE metres = 27.3 WHERE part = 'rotary steerable'
SELECT tubulars_tubular_tubular_component_type_tubular_comp                AS part,
       COUNT(*)                                                            AS of_them,
       ROUND(SUM(CAST(tubulars_tubular_tubular_component_len AS DOUBLE)), 2) AS metres
FROM {{zone_name}}.document_shapes.parts_alone
GROUP BY tubulars_tubular_tubular_component_type_tubular_comp
ORDER BY part;


-- ============================================================================
-- 4. A ROW AN INTERVAL
-- ============================================================================
-- The profile explodes geology intervals. One with several rocks has them as a
-- list.

ASSERT ROW_COUNT = 1
ASSERT VALUE intervals = 12
ASSERT VALUE top_m = 1500.0
ASSERT VALUE bottom_m = 1620.0
ASSERT VALUE of_one_rock = 4
ASSERT VALUE with_limestone = 4
SELECT COUNT(*)                                                            AS intervals,
       MIN(CAST(mud_logs_mud_log_geology_interval_md_top AS DOUBLE))       AS top_m,
       MAX(CAST(mud_logs_mud_log_geology_interval_md_bottom AS DOUBLE))    AS bottom_m,
       COUNT(*) FILTER (WHERE mud_logs_mud_log_geology_interval_lithology_type = 'claystone') AS of_one_rock,
       COUNT(*) FILTER (WHERE mud_logs_mud_log_geology_interval_lithology_type LIKE '%limestone%') AS with_limestone
FROM {{zone_name}}.document_shapes.intervals;


-- ============================================================================
-- 5. ROCKS KEPT WHOLE
-- ============================================================================
-- Each rock of an interval is there, with its own identifier, its spaces and
-- the characters XML writes as entities.

ASSERT ROW_COUNT = 1
ASSERT VALUE intervals = 12
ASSERT VALUE kept = 12
ASSERT VALUE with_claystone = 12
ASSERT VALUE with_sandstone = 8
ASSERT VALUE loose = 8
ASSERT VALUE white = 4
ASSERT VALUE one_by_its_name = 1
SELECT COUNT(*)                                                                                  AS intervals,
       COUNT(mud_logs_mud_log_geology_interval_lithology)                                        AS kept,
       COUNT(*) FILTER (WHERE mud_logs_mud_log_geology_interval_lithology LIKE '%"type":"claystone"%') AS with_claystone,
       COUNT(*) FILTER (WHERE mud_logs_mud_log_geology_interval_lithology LIKE '%"type":"sandstone"%') AS with_sandstone,
       COUNT(*) FILTER (WHERE mud_logs_mud_log_geology_interval_lithology LIKE '%& loose%')      AS loose,
       COUNT(*) FILTER (WHERE mud_logs_mud_log_geology_interval_lithology LIKE '%white < buff%') AS white,
       COUNT(*) FILTER (WHERE mud_logs_mud_log_geology_interval_lithology LIKE '%"uid":"l-05-2"%') AS one_by_its_name
FROM {{zone_name}}.document_shapes.intervals_whole;


-- ============================================================================
-- 6. A ROW A ROCK
-- ============================================================================

ASSERT ROW_COUNT = 3
ASSERT VALUE rocks = 12 WHERE rock = 'claystone'
ASSERT VALUE share = 80 WHERE rock = 'claystone'
ASSERT VALUE description = 'soft, grey' WHERE rock = 'claystone'
ASSERT VALUE rocks = 4 WHERE rock = 'limestone'
ASSERT VALUE share = 10 WHERE rock = 'limestone'
ASSERT VALUE description = 'hard, white < buff' WHERE rock = 'limestone'
ASSERT VALUE rocks = 8 WHERE rock = 'sandstone'
ASSERT VALUE share = 20 WHERE rock = 'sandstone'
ASSERT VALUE description = 'fine, "clean" & loose' WHERE rock = 'sandstone'
SELECT mud_logs_mud_log_geology_interval_lithology_type                    AS rock,
       COUNT(*)                                                            AS rocks,
       MAX(CAST(mud_logs_mud_log_geology_interval_lithology_lith_pc AS INTEGER)) AS share,
       MIN(mud_logs_mud_log_geology_interval_lithology_description)        AS description
FROM {{zone_name}}.document_shapes.rocks
GROUP BY mud_logs_mud_log_geology_interval_lithology_type
ORDER BY rock;


-- ============================================================================
-- 7. TEN TESTS IN AN ENVELOPE
-- ============================================================================

ASSERT ROW_COUNT = 3
ASSERT VALUE tests = 4 WHERE well = 'NH-21'
ASSERT VALUE widest_choke = 24.0 WHERE well = 'NH-21'
ASSERT VALUE mean_oil_rate = 418.5 WHERE well = 'NH-21'
ASSERT VALUE water_cut = 0.14982 WHERE well = 'NH-21'
ASSERT VALUE tests = 3 WHERE well = 'NH-22'
ASSERT VALUE widest_choke = 24.0 WHERE well = 'NH-22'
ASSERT VALUE mean_oil_rate = 406.5 WHERE well = 'NH-22'
ASSERT VALUE water_cut = 0.1469 WHERE well = 'NH-22'
ASSERT VALUE tests = 3 WHERE well = 'NH-23'
ASSERT VALUE widest_choke = 20.0 WHERE well = 'NH-23'
ASSERT VALUE mean_oil_rate = 430.5 WHERE well = 'NH-23'
ASSERT VALUE water_cut = 0.15256 WHERE well = 'NH-23'
SELECT export_batch_test_result_well                                       AS well,
       COUNT(*)                                                            AS tests,
       MAX(CAST(export_batch_test_result_choke AS DOUBLE))                 AS widest_choke,
       ROUND(AVG(CAST(export_batch_test_result_oil_rate AS DOUBLE)), 3)    AS mean_oil_rate,
       ROUND(SUM(CAST(export_batch_test_result_water_rate AS DOUBLE))
             / SUM(CAST(export_batch_test_result_water_rate AS DOUBLE)
                   + CAST(export_batch_test_result_oil_rate AS DOUBLE)), 5) AS water_cut
FROM {{zone_name}}.document_shapes.well_tests
GROUP BY export_batch_test_result_well
ORDER BY well;


-- ============================================================================
-- 8. NINE FEATURES IN ANOTHER
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE features = 9
ASSERT VALUE identifiers = 9
ASSERT VALUE first_name = 'Platform A'
ASSERT VALUE deepest = 134.5
ASSERT VALUE points = 9
SELECT COUNT(*)                                                            AS features,
       COUNT(DISTINCT id)                                                  AS identifiers,
       MIN(properties_name)                                                AS first_name,
       MAX(CAST(properties_depth_m AS DOUBLE))                             AS deepest,
       COUNT(*) FILTER (WHERE geometry LIKE '%Point%')                     AS points
FROM {{zone_name}}.document_shapes.installations;


-- ============================================================================
-- 9. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.document_shapes.assembly_weights
SELECT p.df_file_name                                                      AS source_file,
       p.tubulars_tubular_name_well                                        AS well,
       COUNT(*)                                                            AS parts,
       SUM(CAST(p.tubulars_tubular_tubular_component_len AS DOUBLE))       AS metres,
       SUM(CAST(p.tubulars_tubular_tubular_component_len AS DOUBLE)
           * CAST(p.tubulars_tubular_tubular_component_wt_per_len AS DOUBLE)) / 1000 AS tonnes
FROM {{zone_name}}.document_shapes.parts p
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.document_shapes.assembly_weights w
    WHERE w.source_file = p.df_file_name
)
GROUP BY p.df_file_name, p.tubulars_tubular_name_well;


-- ============================================================================
-- 10. LOADER: THE SAME RUN AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.document_shapes.assembly_weights
SELECT p.df_file_name                                                      AS source_file,
       p.tubulars_tubular_name_well                                        AS well,
       COUNT(*)                                                            AS parts,
       SUM(CAST(p.tubulars_tubular_tubular_component_len AS DOUBLE))       AS metres,
       SUM(CAST(p.tubulars_tubular_tubular_component_len AS DOUBLE)
           * CAST(p.tubulars_tubular_tubular_component_wt_per_len AS DOUBLE)) / 1000 AS tonnes
FROM {{zone_name}}.document_shapes.parts p
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.document_shapes.assembly_weights w
    WHERE w.source_file = p.df_file_name
)
GROUP BY p.df_file_name, p.tubulars_tubular_name_well;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE assemblies = 3
ASSERT VALUE parts = 15
ASSERT VALUE metres = 3156.55
ASSERT VALUE heaviest = 98.138
ASSERT RESULT SET INCLUDES (3, 15, 3156.55, 98.138)
SELECT COUNT(*)                                                            AS assemblies,
       CAST(SUM(parts) AS BIGINT)                                          AS parts,
       ROUND(SUM(metres), 2)                                               AS metres,
       ROUND(MAX(tonnes), 3)                                               AS heaviest
FROM {{zone_name}}.document_shapes.assembly_weights;
