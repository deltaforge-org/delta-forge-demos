-- ============================================================================
-- Wind Farm Site Investigation: AGS4 Ground Data - Verification
-- ============================================================================
-- Two AGS4 deliveries from one ground investigation:
--
--   2026-06-02  campaign A   WTG-01 to WTG-03       317 fields
--   2026-06-16  campaign B   WTG-04, WTG-05, 0412   310 fields
--
-- Each file holds eight groups: PROJ, TRAN, LOCA, GEOL, ISPT, ABBR, TYPE and
-- UNIT. Four properties of AGS4 decide whether a reader gets it right, and
-- all four are asserted here:
--
--   1. The file is many tables. The column count and names change at every
--      GROUP row.
--   2. Every element is quoted and an embedded quote is doubled (Rule 5), so
--      a description may contain commas and inch marks.
--   3. The TYPE row says which values are numbers. LOCA_ID is TYPE ID, so
--      the borehole `0412` is text and keeps its leading zero.
--   4. The AGS null is an empty pair of quotes (Rule 12), which is not zero.
--
-- Every expected value was computed by compute_proofs.py, a second AGS4
-- reader built on Python's own csv module rather than on the engine's parser.
-- ============================================================================


-- ============================================================================
-- 1. WHAT DISCOVER DECIDED
-- ============================================================================
-- The format is recognised from the GROUP, HEADING, UNIT and TYPE rows, not
-- from the .ags extension.

DISCOVER {{zone_name}}.site_investigation.ags_fields
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true)
    PRINT;


-- ============================================================================
-- 2. EIGHT TABLES IN EACH FILE
-- ============================================================================
-- Per file and group: the DATA rows and the headings. Eight groups with
-- eight different shapes, from TYPE's two headings to LOCA's nine. A
-- single-table reader would have taken PROJ's six headings as the columns of
-- the whole file.

ASSERT ROW_COUNT = 16
ASSERT VALUE data_rows = 3 WHERE df_file_name = '2026-06-02_wtg_campaign_a.ags' AND "group" = 'LOCA'
ASSERT VALUE headings = 9 WHERE df_file_name = '2026-06-02_wtg_campaign_a.ags' AND "group" = 'LOCA'
ASSERT VALUE data_rows = 12 WHERE df_file_name = '2026-06-02_wtg_campaign_a.ags' AND "group" = 'GEOL'
ASSERT VALUE headings = 6 WHERE df_file_name = '2026-06-02_wtg_campaign_a.ags' AND "group" = 'GEOL'
ASSERT VALUE data_rows = 24 WHERE df_file_name = '2026-06-02_wtg_campaign_a.ags' AND "group" = 'ISPT'
ASSERT VALUE data_rows = 23 WHERE df_file_name = '2026-06-16_wtg_campaign_b.ags' AND "group" = 'ISPT'
ASSERT VALUE headings = 8 WHERE df_file_name = '2026-06-16_wtg_campaign_b.ags' AND "group" = 'TRAN'
ASSERT VALUE headings = 2 WHERE df_file_name = '2026-06-16_wtg_campaign_b.ags' AND "group" = 'TYPE'
SELECT df_file_name,
       "group",
       COUNT(DISTINCT row_index)  AS data_rows,
       COUNT(DISTINCT heading)    AS headings
FROM {{zone_name}}.site_investigation.ags_fields
GROUP BY df_file_name, "group"
ORDER BY df_file_name, "group";


ASSERT ROW_COUNT = 2
ASSERT VALUE fields = 317 WHERE df_file_name = '2026-06-02_wtg_campaign_a.ags'
ASSERT VALUE fields = 310 WHERE df_file_name = '2026-06-16_wtg_campaign_b.ags'
ASSERT VALUE groups = 8 WHERE df_file_name = '2026-06-02_wtg_campaign_a.ags'
ASSERT VALUE groups = 8 WHERE df_file_name = '2026-06-16_wtg_campaign_b.ags'
SELECT df_file_name,
       COUNT(*)                 AS fields,
       COUNT(DISTINCT "group")  AS groups
FROM {{zone_name}}.site_investigation.ags_fields
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 3. QUOTES, COMMAS AND INCH MARKS
-- ============================================================================
-- Every one of the 24 stratum descriptions contains a comma, because that is
-- how a geotechnical description is written: "Very dense, grey, fine to
-- medium SAND". Six contain an inch mark, written as a doubled quote in the
-- file. Split on the comma, a description becomes several columns and every
-- heading after it is shifted; the proof that none was is that all 24
-- GEOL_BASE fields still read as depths.

ASSERT ROW_COUNT = 1
ASSERT VALUE descriptions = 24
ASSERT VALUE with_comma = 24
ASSERT VALUE with_inch_mark = 6
ASSERT VALUE base_depths_read = 24
SELECT COUNT(*) FILTER (WHERE heading = 'GEOL_DESC')                           AS descriptions,
       COUNT(*) FILTER (WHERE heading = 'GEOL_DESC' AND text LIKE '%,%')       AS with_comma,
       COUNT(*) FILTER (WHERE heading = 'GEOL_DESC' AND text LIKE '%"%')       AS with_inch_mark,
       COUNT(value) FILTER (WHERE heading = 'GEOL_BASE')                       AS base_depths_read
FROM {{zone_name}}.site_investigation.ags_fields;


ASSERT ROW_COUNT = 4
ASSERT VALUE geol_desc = 'Loose to medium dense, grey, slightly silty fine SAND with shell fragments' WHERE geol_top = 0
ASSERT VALUE geol_desc = 'Very stiff, dark grey, slightly sandy CLAY with occasional 2" gravel lenses' WHERE geol_top = 1.8
ASSERT VALUE geol_geol = 'EGMOND GROUND FORMATION' WHERE geol_top = 9.5
ASSERT VALUE geol_base = 34.5 WHERE geol_top = 22
ASSERT VALUE geol_leg = '202' WHERE geol_top = 22
SELECT geol_top,
       geol_base,
       geol_desc,
       geol_leg,
       geol_geol
FROM {{zone_name}}.site_investigation.strata
WHERE loca_id = 'WTG-01'
ORDER BY geol_top;


-- ============================================================================
-- 4. THE TYPE ROW DECIDES WHAT IS A NUMBER
-- ============================================================================
-- 307 fields sit under a numeric TYPE (2DP or 0DP) and 303 of them carry a
-- value. The four that do not are SPT N values left empty because the test
-- refused. The 47 null texts are those four plus 43 empty ISPT_REP remarks:
-- the AGS null is "", and it arrives as NULL rather than as an empty string.
-- LOCA_ID is TYPE ID, so none of the six borehole names is read as a number,
-- including 0412, which is all digits.

ASSERT ROW_COUNT = 1
ASSERT VALUE numeric_typed = 307
ASSERT VALUE with_value = 303
ASSERT VALUE null_text = 47
ASSERT VALUE null_nval = 4
ASSERT VALUE null_remark = 43
ASSERT VALUE loca_ids_read_as_numbers = 0
SELECT COUNT(*) FILTER (WHERE data_type IN ('2DP', '0DP'))                       AS numeric_typed,
       COUNT(value)                                                              AS with_value,
       COUNT(*) FILTER (WHERE text IS NULL)                                      AS null_text,
       COUNT(*) FILTER (WHERE heading = 'ISPT_NVAL' AND text IS NULL)            AS null_nval,
       COUNT(*) FILTER (WHERE heading = 'ISPT_REP' AND text IS NULL)             AS null_remark,
       COUNT(value) FILTER (WHERE heading = 'LOCA_ID')                           AS loca_ids_read_as_numbers
FROM {{zone_name}}.site_investigation.ags_fields;


-- The UNIT and TYPE rows are metadata about the columns, so they ride on each
-- field rather than arriving as rows of their own.

ASSERT ROW_COUNT = 1
ASSERT VALUE unit = 'm'
ASSERT VALUE data_type = '2DP'
ASSERT VALUE fields = 6
SELECT MIN(unit)       AS unit,
       MIN(data_type)  AS data_type,
       COUNT(*)        AS fields
FROM {{zone_name}}.site_investigation.ags_fields
WHERE heading = 'LOCA_GL';


-- ============================================================================
-- 5. THE BOREHOLES, READ WIDE
-- ============================================================================
-- LOCA pivoted into one row per borehole. The legacy hole is `0412`, not 412.
-- Seabed levels are to LAT and negative; final depths are below seabed.

ASSERT ROW_COUNT = 6
ASSERT VALUE loca_gl = -24.6 WHERE loca_id = 'WTG-01'
ASSERT VALUE loca_fdep = 37.8 WHERE loca_id = 'WTG-05'
ASSERT VALUE loca_gl = -26.95 WHERE loca_id = 'WTG-05'
ASSERT VALUE loca_fdep = 30.5 WHERE loca_id = '0412'
ASSERT VALUE loca_nate = 413020 WHERE loca_id = '0412'
ASSERT VALUE df_file_name = '2026-06-16_wtg_campaign_b.ags' WHERE loca_id = '0412'
SELECT loca_id,
       loca_type,
       loca_nate,
       loca_natn,
       loca_gl,
       loca_fdep,
       df_file_name
FROM {{zone_name}}.site_investigation.locations
ORDER BY loca_id;


-- ============================================================================
-- 6. THE SPT TESTS THAT REFUSED
-- ============================================================================
-- In the very dense Egmond Ground sand, four tests reached 50 blows before the
-- full 300 mm. They have no N value, which the file writes as the AGS null,
-- and the refusal is recorded as a remark. Reading the null as zero would put
-- the densest sand on the site down as the loosest.

ASSERT ROW_COUNT = 4
ASSERT VALUE ispt_rep = '50 blows for 75 mm' WHERE loca_id = 'WTG-01'
ASSERT VALUE ispt_top = 21 WHERE loca_id = 'WTG-01'
ASSERT VALUE ispt_npen = 105 WHERE loca_id = 'WTG-03'
ASSERT VALUE ispt_top = 16.5 WHERE loca_id = '0412'
ASSERT VALUE ispt_main = 50 WHERE loca_id = 'WTG-04'
SELECT loca_id,
       ispt_top,
       ispt_main,
       ispt_npen,
       ispt_nval,
       ispt_rep
FROM {{zone_name}}.site_investigation.spt_tests
WHERE ispt_nval IS NULL
ORDER BY loca_id;


-- ============================================================================
-- 7. LOAD CAMPAIGN A INTO THE GROUND MODEL
-- ============================================================================
-- Each stratum is joined to the SPT tests that fall inside it, from the same
-- delivery, and summarised: tests, refusals, and the N range.

INSERT INTO {{zone_name}}.site_investigation.ground_model
SELECT 'A'                                        AS campaign,
       g.df_file_name                             AS source_file,
       g.loca_id                                  AS location_id,
       g.geol_top                                 AS top_m,
       g.geol_base                                AS base_m,
       ROUND(g.geol_base - g.geol_top, 2)         AS thickness_m,
       g.geol_geol                                AS geology,
       g.geol_desc                                AS description,
       COUNT(s.loca_id)                           AS spt_tests,
       COUNT(s.loca_id) - COUNT(s.ispt_nval)      AS spt_refusals,
       MIN(s.ispt_nval)                           AS min_n,
       MAX(s.ispt_nval)                           AS max_n
FROM {{zone_name}}.site_investigation.strata g
LEFT JOIN {{zone_name}}.site_investigation.spt_tests s
  ON s.df_file_name = g.df_file_name
 AND s.loca_id = g.loca_id
 AND s.ispt_top >= g.geol_top
 AND s.ispt_top < g.geol_base
WHERE g.df_file_name = '2026-06-02_wtg_campaign_a.ags'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.site_investigation.ground_model m
      WHERE m.source_file = g.df_file_name
  )
GROUP BY g.df_file_name, g.loca_id, g.geol_top, g.geol_base, g.geol_geol, g.geol_desc;


-- ============================================================================
-- 8. CAMPAIGN A LANDED
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE strata = 12
ASSERT VALUE boreholes = 3
ASSERT VALUE spt_tests = 24
SELECT COUNT(*)                     AS strata,
       COUNT(DISTINCT location_id)  AS boreholes,
       SUM(spt_tests)               AS spt_tests
FROM {{zone_name}}.site_investigation.ground_model;


-- ============================================================================
-- 9. THE SAME LOAD AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.site_investigation.ground_model
SELECT 'A'                                        AS campaign,
       g.df_file_name                             AS source_file,
       g.loca_id                                  AS location_id,
       g.geol_top                                 AS top_m,
       g.geol_base                                AS base_m,
       ROUND(g.geol_base - g.geol_top, 2)         AS thickness_m,
       g.geol_geol                                AS geology,
       g.geol_desc                                AS description,
       COUNT(s.loca_id)                           AS spt_tests,
       COUNT(s.loca_id) - COUNT(s.ispt_nval)      AS spt_refusals,
       MIN(s.ispt_nval)                           AS min_n,
       MAX(s.ispt_nval)                           AS max_n
FROM {{zone_name}}.site_investigation.strata g
LEFT JOIN {{zone_name}}.site_investigation.spt_tests s
  ON s.df_file_name = g.df_file_name
 AND s.loca_id = g.loca_id
 AND s.ispt_top >= g.geol_top
 AND s.ispt_top < g.geol_base
WHERE g.df_file_name = '2026-06-02_wtg_campaign_a.ags'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.site_investigation.ground_model m
      WHERE m.source_file = g.df_file_name
  )
GROUP BY g.df_file_name, g.loca_id, g.geol_top, g.geol_base, g.geol_geol, g.geol_desc;


-- ============================================================================
-- 10. THE RE-RUN ADDED NOTHING
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE strata = 12
SELECT COUNT(*) AS strata
FROM {{zone_name}}.site_investigation.ground_model;


-- ============================================================================
-- 11. LOAD CAMPAIGN B
-- ============================================================================

INSERT INTO {{zone_name}}.site_investigation.ground_model
SELECT 'B'                                        AS campaign,
       g.df_file_name                             AS source_file,
       g.loca_id                                  AS location_id,
       g.geol_top                                 AS top_m,
       g.geol_base                                AS base_m,
       ROUND(g.geol_base - g.geol_top, 2)         AS thickness_m,
       g.geol_geol                                AS geology,
       g.geol_desc                                AS description,
       COUNT(s.loca_id)                           AS spt_tests,
       COUNT(s.loca_id) - COUNT(s.ispt_nval)      AS spt_refusals,
       MIN(s.ispt_nval)                           AS min_n,
       MAX(s.ispt_nval)                           AS max_n
FROM {{zone_name}}.site_investigation.strata g
LEFT JOIN {{zone_name}}.site_investigation.spt_tests s
  ON s.df_file_name = g.df_file_name
 AND s.loca_id = g.loca_id
 AND s.ispt_top >= g.geol_top
 AND s.ispt_top < g.geol_base
WHERE g.df_file_name = '2026-06-16_wtg_campaign_b.ags'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.site_investigation.ground_model m
      WHERE m.source_file = g.df_file_name
  )
GROUP BY g.df_file_name, g.loca_id, g.geol_top, g.geol_base, g.geol_geol, g.geol_desc;


-- ============================================================================
-- 12. THE GROUND MODEL, UNIT BY UNIT
-- ============================================================================
-- Four formations in every borehole. The Egmond Ground sand is the bearing
-- layer the monopiles are designed into: 80.7 m of it across six holes, N of
-- 45 to 50 where the test completed, and every refusal on the site is in it.
-- The strata tile each borehole exactly, so the four thicknesses sum to the
-- 207.4 m drilled.

ASSERT ROW_COUNT = 4
ASSERT VALUE strata = 6 WHERE geology = 'EGMOND GROUND FORMATION'
ASSERT VALUE total_thickness_m = 80.7 WHERE geology = 'EGMOND GROUND FORMATION'
ASSERT VALUE spt_tests = 18 WHERE geology = 'EGMOND GROUND FORMATION'
ASSERT VALUE spt_refusals = 4 WHERE geology = 'EGMOND GROUND FORMATION'
ASSERT VALUE min_n = 45 WHERE geology = 'EGMOND GROUND FORMATION'
ASSERT VALUE max_n = 50 WHERE geology = 'EGMOND GROUND FORMATION'
ASSERT VALUE total_thickness_m = 47.9 WHERE geology = 'BOLDERS BANK FORMATION'
ASSERT VALUE min_n = 22 WHERE geology = 'BOLDERS BANK FORMATION'
ASSERT VALUE total_thickness_m = 11 WHERE geology = 'HOLOCENE'
ASSERT VALUE max_n = 12 WHERE geology = 'HOLOCENE'
ASSERT VALUE total_thickness_m = 67.8 WHERE geology = 'SWARTE BANK FORMATION'
ASSERT VALUE spt_refusals = 0 WHERE geology = 'SWARTE BANK FORMATION'
SELECT geology,
       COUNT(*)                         AS strata,
       ROUND(SUM(thickness_m), 2)       AS total_thickness_m,
       SUM(spt_tests)                   AS spt_tests,
       SUM(spt_refusals)                AS spt_refusals,
       MIN(min_n)                       AS min_n,
       MAX(max_n)                       AS max_n
FROM {{zone_name}}.site_investigation.ground_model
GROUP BY geology
ORDER BY geology;


ASSERT ROW_COUNT = 1
ASSERT VALUE total_thickness_m = 207.4
ASSERT VALUE drilled_m = 207.4
WITH drilled AS (
    SELECT ROUND(SUM(loca_fdep), 2) AS drilled_m
    FROM {{zone_name}}.site_investigation.locations
)
SELECT ROUND(SUM(m.thickness_m), 2)  AS total_thickness_m,
       MIN(d.drilled_m)              AS drilled_m
FROM {{zone_name}}.site_investigation.ground_model m
CROSS JOIN drilled d;


-- ============================================================================
-- 13. MEAN SPT N PER FORMATION
-- ============================================================================
-- Over the tests that completed. The refusals are left out, not counted as
-- zero, which is exactly why they had to arrive as NULL: AVG ignores a NULL
-- and would average a zero in.

ASSERT ROW_COUNT = 4
ASSERT VALUE completed_tests = 14 WHERE geology = 'EGMOND GROUND FORMATION'
ASSERT VALUE mean_n = 47.7 WHERE geology = 'EGMOND GROUND FORMATION'
ASSERT VALUE mean_n = 24.7 WHERE geology = 'BOLDERS BANK FORMATION'
ASSERT VALUE mean_n = 9.7 WHERE geology = 'HOLOCENE'
ASSERT VALUE mean_n = 42.2 WHERE geology = 'SWARTE BANK FORMATION'
SELECT g.geol_geol                  AS geology,
       COUNT(s.ispt_nval)           AS completed_tests,
       ROUND(AVG(s.ispt_nval), 1)   AS mean_n
FROM {{zone_name}}.site_investigation.spt_tests s
JOIN {{zone_name}}.site_investigation.strata g
  ON g.df_file_name = s.df_file_name
 AND g.loca_id = s.loca_id
 AND s.ispt_top >= g.geol_top
 AND s.ispt_top < g.geol_base
GROUP BY g.geol_geol
ORDER BY g.geol_geol;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================
-- The borehole summary a foundation designer signs off: per location, the
-- campaign, the clay thickness a pile has to drive through, the depth to the
-- top of the bearing sand and its thickness, and the SPT tests.

ASSERT ROW_COUNT = 6
ASSERT VALUE campaign = 'A' WHERE location_id = 'WTG-01'
ASSERT VALUE campaign = 'B' WHERE location_id = '0412'
ASSERT VALUE clay_m = 20.2 WHERE location_id = 'WTG-01'
ASSERT VALUE clay_m = 17.2 WHERE location_id = 'WTG-02'
ASSERT VALUE clay_m = 22.7 WHERE location_id = 'WTG-05'
ASSERT VALUE clay_m = 15.2 WHERE location_id = '0412'
ASSERT VALUE bearing_sand_top_m = 9.5 WHERE location_id = 'WTG-01'
ASSERT VALUE bearing_sand_top_m = 11.6 WHERE location_id = 'WTG-05'
ASSERT VALUE bearing_sand_m = 16.4 WHERE location_id = 'WTG-02'
ASSERT VALUE bearing_sand_m = 10.6 WHERE location_id = 'WTG-03'
ASSERT VALUE spt_tests = 8 WHERE location_id = 'WTG-01'
ASSERT VALUE spt_tests = 7 WHERE location_id = '0412'
ASSERT VALUE spt_refusals = 1 WHERE location_id = 'WTG-04'
ASSERT VALUE spt_refusals = 0 WHERE location_id = 'WTG-05'
SELECT location_id,
       MIN(campaign)                                                              AS campaign,
       COUNT(*)                                                                   AS strata,
       ROUND(SUM(CASE WHEN description LIKE '%CLAY%' THEN thickness_m END), 2)    AS clay_m,
       MIN(CASE WHEN geology = 'EGMOND GROUND FORMATION' THEN top_m END)          AS bearing_sand_top_m,
       MIN(CASE WHEN geology = 'EGMOND GROUND FORMATION' THEN thickness_m END)    AS bearing_sand_m,
       SUM(spt_tests)                                                             AS spt_tests,
       SUM(spt_refusals)                                                          AS spt_refusals
FROM {{zone_name}}.site_investigation.ground_model
GROUP BY location_id
ORDER BY location_id;
