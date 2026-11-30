-- ============================================================================
-- Damaged Log Archive Rescue - Verification
-- ============================================================================
-- Six wells, four deliveries, 1215 steps written and 1212 that can be read.
--
-- Every expected value was computed by lasio and DuckDB from the files this
-- demo ships (compute_proofs.py). lasio has no mode that reads past damage, so
-- it is given the two damaged files with the damaged steps taken out.
--
-- What a reader can get wrong here without an error:
--
--   Query 2  reads the well names. In the wrong encoding they are text too.
--   Query 4  is the damage. The step that lost its third line is the trap: a
--            reader that only counts fields takes the next step's first line
--            in its place, and every reading of the well after it is in the
--            wrong curve.
--   Query 5  proves it did not happen.
-- ============================================================================


-- ============================================================================
-- 1. EVERY STEP THAT CAN BE READ
-- ============================================================================
-- 301 + 251 + 251 + 201 + 149 + 59. Two steps of well 105 and one of well 106
-- are damaged.

ASSERT ROW_COUNT = 1212
SELECT *
FROM {{zone_name}}.log_rescue.log_rows;


-- ============================================================================
-- 2. SIX WELLS BY THEIR OWN NAMES
-- ============================================================================
-- The names, the field and the contractor are Cyrillic in one byte to a
-- character. archive_member is the file inside the ZIP, and is null for a
-- delivery that is a file itself.

ASSERT ROW_COUNT = 6
ASSERT VALUE steps = 301 WHERE well = 'Северная 101'
ASSERT VALUE member = 'severnaya_101.las' WHERE well = 'Северная 101'
ASSERT VALUE steps = 251 WHERE well = 'Северная 102'
ASSERT VALUE steps = 251 WHERE well = 'Северная 103'
ASSERT VALUE member = 'severnaya_103.LAS' WHERE well = 'Северная 103'
ASSERT VALUE source_file = '1974_severnaya.zip' WHERE well = 'Северная 103'
ASSERT VALUE steps = 201 WHERE well = 'Северная 104'
ASSERT VALUE source_file = '1983_severnaya_104.las.gz' WHERE well = 'Северная 104'
ASSERT VALUE member IS NULL WHERE well = 'Северная 104'
ASSERT VALUE steps = 149 WHERE well = 'Северная 105'
ASSERT VALUE steps = 59 WHERE well = 'Северная 106'
ASSERT VALUE field = 'Северное' WHERE well = 'Северная 106'
ASSERT VALUE contractor = 'Экспедиция 3' WHERE well = 'Северная 101'
SELECT well_well            AS well,
       MIN(well_fld)        AS field,
       MIN(well_srvc)       AS contractor,
       MIN(df_file_name)    AS source_file,
       MIN(archive_member)  AS member,
       COUNT(*)             AS steps
FROM {{zone_name}}.log_rescue.log_rows
GROUP BY well_well
ORDER BY well_well;


-- ============================================================================
-- 3. THE CURVES OF THREE GENERATIONS IN ONE TABLE
-- ============================================================================
-- Gamma is in every well, and the first three steps of each are the null the
-- header declares (-9999), so 1194 of 1212 are live. A curve a tool never ran
-- is null for the whole well: the sonic is in two of them.

ASSERT ROW_COUNT = 1
ASSERT VALUE live_gk = 1194
ASSERT VALUE live_ngk = 1212
ASSERT VALUE live_ps = 760
ASSERT VALUE live_dt = 260
ASSERT VALUE live_k9 = 59
ASSERT VALUE wells = 6
SELECT COUNT(gk)                  AS live_gk,
       COUNT(ngk)                 AS live_ngk,
       COUNT(ps)                  AS live_ps,
       COUNT(dt)                  AS live_dt,
       COUNT(k9)                  AS live_k9,
       COUNT(DISTINCT well_well)  AS wells
FROM {{zone_name}}.log_rescue.log_rows;


-- ============================================================================
-- 4. SKIP OR STOP
-- ============================================================================
-- The same files under the two answers to damage. The four sound wells are
-- identical. Well 105 gives up 2 steps of 151 to 'skip' and 111 to 'stop',
-- well 106 gives up 1 of 60 and 30.

ASSERT ROW_COUNT = 6
ASSERT RESULT SET INCLUDES ('Северная 101', 301, 301), ('Северная 102', 251, 251), ('Северная 103', 251, 251), ('Северная 104', 201, 201), ('Северная 105', 149, 40), ('Северная 106', 59, 30)
ASSERT VALUE skipping = 301 WHERE well = 'Северная 101'
ASSERT VALUE stopping = 301 WHERE well = 'Северная 101'
ASSERT VALUE stopping = 251 WHERE well = 'Северная 102'
ASSERT VALUE stopping = 251 WHERE well = 'Северная 103'
ASSERT VALUE stopping = 201 WHERE well = 'Северная 104'
ASSERT VALUE skipping = 149 WHERE well = 'Северная 105'
ASSERT VALUE stopping = 40 WHERE well = 'Северная 105'
ASSERT VALUE skipping = 59 WHERE well = 'Северная 106'
ASSERT VALUE stopping = 30 WHERE well = 'Северная 106'
WITH skipped AS (
    SELECT well_well AS well, COUNT(*) AS steps
    FROM {{zone_name}}.log_rescue.log_rows
    GROUP BY well_well
),
stopped AS (
    SELECT well_well AS well, COUNT(*) AS steps
    FROM {{zone_name}}.log_rescue.log_rows_stop
    GROUP BY well_well
)
SELECT k.well      AS well,
       k.steps     AS skipping,
       s.steps     AS stopping
FROM skipped k
JOIN stopped s ON s.well = k.well
ORDER BY k.well;


-- ============================================================================
-- 5. THE STEPS AFTER A LOST LINE ARE IN THEIR OWN CURVES
-- ============================================================================
-- Well 106 writes a step as its depth, then five readings, then four. The step
-- at 2206.0 m lost the four. What follows it is what this query is about: at
-- 2206.2 m the gamma is 8.117, K5 is 150.75 and K9 is 150.75. Read a line out
-- of place, 2206.2 would be a gamma ray.

ASSERT ROW_COUNT = 4
ASSERT VALUE gk = 9.172 WHERE depth_dm = 22056
ASSERT VALUE k9 = 189 WHERE depth_dm = 22056
ASSERT VALUE gk = 8.851 WHERE depth_dm = 22058
ASSERT VALUE gk = 8.117 WHERE depth_dm = 22062
ASSERT VALUE k5 = 150.75 WHERE depth_dm = 22062
ASSERT VALUE k9 = 150.75 WHERE depth_dm = 22062
ASSERT VALUE gk = 7.714 WHERE depth_dm = 22064
ASSERT VALUE k5 = 160.5 WHERE depth_dm = 22064
SELECT CAST(ROUND(dept * 10) AS BIGINT) AS depth_dm,
       gk,
       k5,
       k9
FROM {{zone_name}}.log_rescue.log_rows
WHERE df_file_name = '1996_severnaya_106.las'
  AND dept > 2205.5
  AND dept < 2206.5
ORDER BY dept;


-- ============================================================================
-- 6. WHERE THE GAPS ARE
-- ============================================================================
-- A step that was left out is a gap in depth, and it is the only trace it
-- leaves in the readings. Two in well 105, one in well 106, each of 0.4 m where
-- the step is 0.2, and none in a well that was not damaged.

ASSERT ROW_COUNT = 2
ASSERT VALUE gaps = 2 WHERE well = 'Северная 105'
ASSERT VALUE widest_dm = 4 WHERE well = 'Северная 105'
ASSERT VALUE gaps = 1 WHERE well = 'Северная 106'
ASSERT VALUE widest_dm = 4 WHERE well = 'Северная 106'
WITH steps AS (
    SELECT well_well AS well,
           dept - LAG(dept) OVER (PARTITION BY well_well ORDER BY dept) AS gap
    FROM {{zone_name}}.log_rescue.log_rows
)
SELECT well,
       COUNT(*)                              AS gaps,
       CAST(ROUND(MAX(gap) * 10) AS BIGINT)  AS widest_dm
FROM steps
WHERE gap > 0.25
GROUP BY well
ORDER BY well;


-- ============================================================================
-- 7. WHAT THE REMARKS SAY
-- ============================================================================
-- The ~Other section of each file, which no curve and no parameter carries.
-- Thirteen remarks over six wells, and each copy that went wrong says so.

ASSERT ROW_COUNT = 6
ASSERT VALUE remarks = 3 WHERE well = 'Северная 101'
ASSERT VALUE remarks = 2 WHERE well = 'Северная 102'
ASSERT VALUE remarks = 2 WHERE well = 'Северная 106'
ASSERT VALUE warning IS NULL WHERE well = 'Северная 101'
ASSERT VALUE warning = 'Прибор ДРСТ-1, эталонировка не найдена' WHERE well = 'Северная 103'
ASSERT VALUE warning = 'Копия с дискеты, контрольная сумма не совпала' WHERE well = 'Северная 105'
ASSERT VALUE warning = 'Копия с ленты, потеряна одна строка' WHERE well = 'Северная 106'
WITH lines AS (
    SELECT df_file_name || '/' || COALESCE(archive_member, '') AS delivered,
           section_kind, mnemonic, value, text
    FROM {{zone_name}}.log_rescue.header_lines
),
names AS (
    SELECT delivered, value AS well
    FROM lines
    WHERE section_kind = 'well' AND mnemonic = 'WELL'
)
SELECT n.well                                                          AS well,
       COUNT(*)                                                        AS remarks,
       MIN(CASE WHEN l.text LIKE '%не найдена%'
                  OR l.text LIKE '%не совпала%'
                  OR l.text LIKE '%потеряна%' THEN l.text END)         AS warning
FROM lines l
JOIN names n ON n.delivered = l.delivered
WHERE l.section_kind = 'other'
GROUP BY n.well
ORDER BY n.well;


-- ============================================================================
-- 8. THE MUD WEIGHT, OUT OF THE REMARKS
-- ============================================================================
-- Nobody wrote it as a parameter. It is the last word but one of a sentence.

ASSERT ROW_COUNT = 6
ASSERT VALUE mud = '1.18' WHERE well = 'Северная 101'
ASSERT VALUE mud = '1.21' WHERE well = 'Северная 102'
ASSERT VALUE mud = '1.18' WHERE well = 'Северная 103'
ASSERT VALUE mud = '1.24' WHERE well = 'Северная 104'
ASSERT VALUE mud = '1.16' WHERE well = 'Северная 105'
ASSERT VALUE mud = '1.19' WHERE well = 'Северная 106'
WITH lines AS (
    SELECT df_file_name || '/' || COALESCE(archive_member, '') AS delivered,
           section_kind, mnemonic, value, text
    FROM {{zone_name}}.log_rescue.header_lines
),
names AS (
    SELECT delivered, value AS well
    FROM lines
    WHERE section_kind = 'well' AND mnemonic = 'WELL'
)
SELECT n.well                                        AS well,
       SPLIT_PART(l.text, ' ', 3)                    AS mud
FROM lines l
JOIN names n ON n.delivered = l.delivered
WHERE l.text LIKE 'Буровой раствор%'
ORDER BY n.well;


-- ============================================================================
-- 9. THE CLEAN INTERVALS
-- ============================================================================
-- Steps with a gamma below 4, which is what the rescue was for: 258 of them,
-- 51.6 m of clean rock over the six wells.

ASSERT ROW_COUNT = 6
ASSERT VALUE clean_steps = 76 WHERE well = 'Северная 101'
ASSERT VALUE clean_steps = 53 WHERE well = 'Северная 102'
ASSERT VALUE clean_steps = 45 WHERE well = 'Северная 103'
ASSERT VALUE clean_steps = 28 WHERE well = 'Северная 104'
ASSERT VALUE clean_steps = 38 WHERE well = 'Северная 105'
ASSERT VALUE clean_steps = 18 WHERE well = 'Северная 106'
ASSERT VALUE mean_gk = 6.7107 WHERE well = 'Северная 101'
ASSERT VALUE mean_gk = 7.7714 WHERE well = 'Северная 104'
ASSERT VALUE mean_gk = 6.4476 WHERE well = 'Северная 105'
ASSERT VALUE mean_gk = 6.1947 WHERE well = 'Северная 106'
SELECT well_well                               AS well,
       COUNT(*) FILTER (WHERE gk < 4)          AS clean_steps,
       ROUND(AVG(gk), 4)                       AS mean_gk
FROM {{zone_name}}.log_rescue.log_rows
GROUP BY well_well
ORDER BY well_well;


-- ============================================================================
-- 10. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.log_rescue.rescued_logs
SELECT r.well_well      AS well,
       r.well_srvc      AS contractor,
       r.df_file_name   AS source_file,
       r.dept           AS depth_m,
       r.gk             AS gamma,
       r.ngk            AS neutron_gamma,
       r.ps             AS sp_mv,
       r.dt             AS sonic
FROM {{zone_name}}.log_rescue.log_rows r
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.log_rescue.rescued_logs d
    WHERE d.source_file = r.df_file_name
);


-- ============================================================================
-- 11. LOADER: THE SAME DELIVERY AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.log_rescue.rescued_logs
SELECT r.well_well      AS well,
       r.well_srvc      AS contractor,
       r.df_file_name   AS source_file,
       r.dept           AS depth_m,
       r.gk             AS gamma,
       r.ngk            AS neutron_gamma,
       r.ps             AS sp_mv,
       r.dt             AS sonic
FROM {{zone_name}}.log_rescue.log_rows r
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.log_rescue.rescued_logs d
    WHERE d.source_file = r.df_file_name
);


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================
-- The library holds each step once after two runs of the loader.

ASSERT ROW_COUNT = 1
ASSERT VALUE steps = 1212
ASSERT VALUE wells = 6
ASSERT VALUE deliveries = 4
ASSERT VALUE live_gamma = 1194
ASSERT VALUE live_sonic = 260
ASSERT VALUE clean_steps = 258
ASSERT VALUE shallowest = 1750
ASSERT VALUE deepest = 2211.8
SELECT COUNT(*)                              AS steps,
       COUNT(DISTINCT well)                  AS wells,
       COUNT(DISTINCT source_file)           AS deliveries,
       COUNT(gamma)                          AS live_gamma,
       COUNT(sonic)                          AS live_sonic,
       COUNT(*) FILTER (WHERE gamma < 4)     AS clean_steps,
       MIN(depth_m)                          AS shallowest,
       MAX(depth_m)                          AS deepest
FROM {{zone_name}}.log_rescue.rescued_logs;
