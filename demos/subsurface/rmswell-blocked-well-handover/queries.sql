-- ============================================================================
-- Blocked Well Handover: RMS Wells from Two Projects - Verification
-- ============================================================================
-- Three blocked wells out of two RMS projects:
--
--   2026-05-11  Hugin geomodel v7   NO 15/9-F-11 T2   120 samples
--                                   NO 15/9-F-12      100 samples
--   2026-05-12  2019 legacy model   NO 15/9-F-14       90 samples
--
-- Four properties of the RMS well format decide whether a reader gets it
-- right, and all four are asserted here:
--
--   1. The well head line is `<name> <x> <y> [<rkb>]` and the name contains
--      spaces and a slash. It is parsed from the RIGHT.
--   2. The kelly bushing height is optional; the legacy project omitted it.
--   3. A coded log's code table belongs to the FILE. The two projects number
--      their facies differently, so the label is the only thing that means
--      the same across wells.
--   4. -999.0 is undefined for a measured and a coded log alike.
--
-- Every expected value was computed by compute_proofs.py, a second RMS well
-- reader written from the format as xtgeo reads it rather than from the
-- engine's.
-- ============================================================================


-- ============================================================================
-- 1. WHAT DISCOVER DECIDED
-- ============================================================================
-- The `.w` extension says nothing on its own; the verdict comes from the
-- first four lines of the file.

DISCOVER {{zone_name}}.geomodel_wells.well_logs
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true)
    PRINT;


-- ============================================================================
-- 2. THREE WELLS, AND WHERE EACH ONE STANDS
-- ============================================================================
-- `NO 15/9-F-11 T2 435050.21 6478572.18 54.9` is a name of four tokens and
-- three numbers. Read left to right, the well would be called `NO` and its
-- easting would be `15/9-F-11`, which is not a number at all. Read from the
-- right, the three trailing numbers are the position and the kelly bushing,
-- and everything before them is the name.
--
-- F-14's head line ends in two numbers, because the 2019 project wrote no
-- kelly bushing. Its RKB reads as zero, which is what the reference reader
-- substitutes, and it is NOT mistaken for a well called `NO 15/9-F-14
-- 434880.05` standing at a northing of 6478805.62 and an RKB of nothing.

ASSERT ROW_COUNT = 3
ASSERT VALUE samples = 120 WHERE well_name = 'NO 15/9-F-11 T2'
ASSERT VALUE samples = 100 WHERE well_name = 'NO 15/9-F-12'
ASSERT VALUE samples = 90 WHERE well_name = 'NO 15/9-F-14'
ASSERT VALUE well_x = 435050.21 WHERE well_name = 'NO 15/9-F-11 T2'
ASSERT VALUE well_y = 6478572.18 WHERE well_name = 'NO 15/9-F-11 T2'
ASSERT VALUE well_rkb = 54.9 WHERE well_name = 'NO 15/9-F-11 T2'
ASSERT VALUE well_x = 434880.05 WHERE well_name = 'NO 15/9-F-14'
ASSERT VALUE well_y = 6478805.62 WHERE well_name = 'NO 15/9-F-14'
ASSERT VALUE well_rkb = 0 WHERE well_name = 'NO 15/9-F-14'
SELECT well_name,
       MIN(df_file_name)  AS source_file,
       COUNT(*)           AS samples,
       MIN(well_x)        AS well_x,
       MIN(well_y)        AS well_y,
       MIN(well_rkb)      AS well_rkb
FROM {{zone_name}}.geomodel_wells.well_logs
GROUP BY well_name
ORDER BY well_name;


-- ============================================================================
-- 3. A CODE MEANS WHAT ITS OWN FILE SAYS IT MEANS
-- ============================================================================
-- `Facies DISC 0 Shale 1 Channel 2 Shoreface 3 Coal` in the current project,
-- `Facies DISC 0 Channel 1 Shale 2 Shoreface` in the legacy one. The same
-- code is a different rock depending on which file it came from, so codes 0
-- and 1 each carry two labels across the table. Only Shoreface kept its
-- number, and only the current project has a coal class at all.

ASSERT ROW_COUNT = 6
ASSERT VALUE samples = 82 WHERE facies = 0 AND facies_label = 'Shale'
ASSERT VALUE samples = 35 WHERE facies = 0 AND facies_label = 'Channel'
ASSERT VALUE samples = 83 WHERE facies = 1 AND facies_label = 'Channel'
ASSERT VALUE samples = 33 WHERE facies = 1 AND facies_label = 'Shale'
ASSERT VALUE samples = 74 WHERE facies = 2 AND facies_label = 'Shoreface'
ASSERT VALUE samples = 3 WHERE facies = 3 AND facies_label = 'Coal'
SELECT facies,
       facies_label,
       COUNT(*) AS samples
FROM {{zone_name}}.geomodel_wells.well_logs
GROUP BY facies, facies_label
ORDER BY facies, facies_label;


-- The consequence, in the number this handover exists to produce. Net pay is
-- Channel or Shoreface with at least 12 percent porosity. Counted by the
-- current project's codes, 1 and 2, the Hugin in F-14 is 27.3 percent net,
-- because its channels are code 0 and its code 1 is shale. Counted by label
-- it is 72.7 percent, in line with the other two wells. For the wells the
-- current project numbered, the two methods agree, which is exactly why the
-- mistake survives a check on them.

ASSERT ROW_COUNT = 3
ASSERT VALUE ntg_by_label_pct = 73.8 WHERE well_name = 'NO 15/9-F-11 T2'
ASSERT VALUE ntg_by_code_pct = 73.8 WHERE well_name = 'NO 15/9-F-11 T2'
ASSERT VALUE ntg_by_label_pct = 72.2 WHERE well_name = 'NO 15/9-F-12'
ASSERT VALUE ntg_by_code_pct = 72.2 WHERE well_name = 'NO 15/9-F-12'
ASSERT VALUE ntg_by_label_pct = 72.7 WHERE well_name = 'NO 15/9-F-14'
ASSERT VALUE ntg_by_code_pct = 27.3 WHERE well_name = 'NO 15/9-F-14'
SELECT well_name,
       COUNT(*) AS hugin_samples,
       ROUND(100.0 * COUNT(*) FILTER (WHERE phit >= 0.12
                                        AND facies_label IN ('Channel', 'Shoreface'))
             / COUNT(*), 1)                                     AS ntg_by_label_pct,
       ROUND(100.0 * COUNT(*) FILTER (WHERE phit >= 0.12
                                        AND facies IN (1, 2))
             / COUNT(*), 1)                                     AS ntg_by_code_pct
FROM {{zone_name}}.geomodel_wells.well_logs
WHERE zone_label IN ('Hugin_Upper', 'Hugin_Lower')
GROUP BY well_name
ORDER BY well_name;


-- ============================================================================
-- 4. -999.0 IS UNDEFINED, MEASURED OR CODED
-- ============================================================================
-- The porosity log starts four samples below the top of every well: 12 null
-- porosities. F-12's zonation stops five samples above its last sample: 5
-- null zones, and a null label beside each rather than a zone called -999.
-- KLOGH is null 98 times, the 8 undefined samples of the two current wells
-- plus all 90 samples of F-14, which has no permeability log to read.

ASSERT ROW_COUNT = 1
ASSERT VALUE null_phit = 12
ASSERT VALUE null_zone = 5
ASSERT VALUE null_zone_label = 5
ASSERT VALUE null_klogh = 98
ASSERT VALUE f14_klogh_values = 0
ASSERT VALUE sentinel_survivors = 0
SELECT COUNT(*) FILTER (WHERE phit IS NULL)                             AS null_phit,
       COUNT(*) FILTER (WHERE zone IS NULL)                             AS null_zone,
       COUNT(*) FILTER (WHERE zone_label IS NULL)                       AS null_zone_label,
       COUNT(*) FILTER (WHERE klogh IS NULL)                            AS null_klogh,
       COUNT(klogh) FILTER (WHERE well_name = 'NO 15/9-F-14')           AS f14_klogh_values,
       COUNT(*) FILTER (WHERE phit = -999 OR klogh = -999
                           OR zone = -999 OR facies = -999)             AS sentinel_survivors
FROM {{zone_name}}.geomodel_wells.well_logs;


-- ============================================================================
-- 5. THE SAMPLES ARE POINTS, NOT DEPTHS
-- ============================================================================
-- An RMS well stores each sample as an x, y, z point on the well path rather
-- than as a depth down a log, because a blocked well is a deviated path
-- through a grid. The TVDSS runs half a metre per sample in all three wells.

ASSERT ROW_COUNT = 3
ASSERT VALUE top_tvdss = 2560 WHERE well_name = 'NO 15/9-F-11 T2'
ASSERT VALUE base_tvdss = 2619.5 WHERE well_name = 'NO 15/9-F-11 T2'
ASSERT VALUE top_tvdss = 2571 WHERE well_name = 'NO 15/9-F-12'
ASSERT VALUE base_tvdss = 2620.5 WHERE well_name = 'NO 15/9-F-12'
ASSERT VALUE top_tvdss = 2549 WHERE well_name = 'NO 15/9-F-14'
ASSERT VALUE base_tvdss = 2593.5 WHERE well_name = 'NO 15/9-F-14'
SELECT well_name,
       MIN(z_tvdss) AS top_tvdss,
       MAX(z_tvdss) AS base_tvdss
FROM {{zone_name}}.geomodel_wells.well_logs
GROUP BY well_name
ORDER BY well_name;


-- ============================================================================
-- 6. LOAD THE CURRENT PROJECT'S WELLS
-- ============================================================================

INSERT INTO {{zone_name}}.geomodel_wells.blocked_wells
SELECT w.well_name,
       'Hugin geomodel v7'  AS project,
       '2026-05-11'         AS delivered_on,
       w.df_file_name       AS source_file,
       w.well_rkb           AS rkb_m,
       w.x_utme,
       w.y_utmn,
       w.z_tvdss,
       w.zone_label         AS zone,
       w.facies_label       AS facies,
       w.phit,
       w.klogh              AS klogh_md
FROM {{zone_name}}.geomodel_wells.well_logs w
WHERE w.df_file_name LIKE '2026-05-11%'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.geomodel_wells.blocked_wells b
      WHERE b.source_file = w.df_file_name
  );


-- ============================================================================
-- 7. THE CURRENT PROJECT LANDED
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE samples = 220
ASSERT VALUE wells = 2
SELECT COUNT(*)                   AS samples,
       COUNT(DISTINCT well_name)  AS wells
FROM {{zone_name}}.geomodel_wells.blocked_wells;


-- ============================================================================
-- 8. THE SAME LOAD AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.geomodel_wells.blocked_wells
SELECT w.well_name,
       'Hugin geomodel v7'  AS project,
       '2026-05-11'         AS delivered_on,
       w.df_file_name       AS source_file,
       w.well_rkb           AS rkb_m,
       w.x_utme,
       w.y_utmn,
       w.z_tvdss,
       w.zone_label         AS zone,
       w.facies_label       AS facies,
       w.phit,
       w.klogh              AS klogh_md
FROM {{zone_name}}.geomodel_wells.well_logs w
WHERE w.df_file_name LIKE '2026-05-11%'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.geomodel_wells.blocked_wells b
      WHERE b.source_file = w.df_file_name
  );


-- ============================================================================
-- 9. THE RE-RUN ADDED NOTHING
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE samples = 220
SELECT COUNT(*) AS samples
FROM {{zone_name}}.geomodel_wells.blocked_wells;


-- ============================================================================
-- 10. LOAD THE LEGACY PROJECT'S WELL
-- ============================================================================

INSERT INTO {{zone_name}}.geomodel_wells.blocked_wells
SELECT w.well_name,
       '2019 legacy model'  AS project,
       '2026-05-12'         AS delivered_on,
       w.df_file_name       AS source_file,
       w.well_rkb           AS rkb_m,
       w.x_utme,
       w.y_utmn,
       w.z_tvdss,
       w.zone_label         AS zone,
       w.facies_label       AS facies,
       w.phit,
       w.klogh              AS klogh_md
FROM {{zone_name}}.geomodel_wells.well_logs w
WHERE w.df_file_name LIKE '2026-05-12%'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.geomodel_wells.blocked_wells b
      WHERE b.source_file = w.df_file_name
  );


-- ============================================================================
-- 11. NET TO GROSS, ZONE BY ZONE
-- ============================================================================
-- From the curated table, where facies is a label and a mixed-project GROUP BY
-- is safe. The Draupne shale is zero net in every well, as a seal should be;
-- F-12's five unzoned samples are left out rather than reported as a zone.

ASSERT ROW_COUNT = 12
ASSERT VALUE samples = 46 WHERE well_name = 'NO 15/9-F-11 T2' AND zone = 'Hugin_Upper'
ASSERT VALUE net_samples = 34 WHERE well_name = 'NO 15/9-F-11 T2' AND zone = 'Hugin_Upper'
ASSERT VALUE ntg_pct = 73.9 WHERE well_name = 'NO 15/9-F-11 T2' AND zone = 'Hugin_Upper'
ASSERT VALUE ntg_pct = 73.7 WHERE well_name = 'NO 15/9-F-11 T2' AND zone = 'Hugin_Lower'
ASSERT VALUE ntg_pct = 61.1 WHERE well_name = 'NO 15/9-F-11 T2' AND zone = 'Sleipner'
ASSERT VALUE ntg_pct = 0 WHERE well_name = 'NO 15/9-F-12' AND zone = 'Draupne'
ASSERT VALUE samples = 11 WHERE well_name = 'NO 15/9-F-12' AND zone = 'Sleipner'
ASSERT VALUE ntg_pct = 63.6 WHERE well_name = 'NO 15/9-F-12' AND zone = 'Sleipner'
ASSERT VALUE ntg_pct = 75 WHERE well_name = 'NO 15/9-F-14' AND zone = 'Hugin_Upper'
ASSERT VALUE ntg_pct = 70 WHERE well_name = 'NO 15/9-F-14' AND zone = 'Hugin_Lower'
SELECT well_name,
       zone,
       COUNT(*)                                                     AS samples,
       COUNT(*) FILTER (WHERE phit >= 0.12
                          AND facies IN ('Channel', 'Shoreface'))   AS net_samples,
       ROUND(100.0 * COUNT(*) FILTER (WHERE phit >= 0.12
                                        AND facies IN ('Channel', 'Shoreface'))
             / COUNT(*), 1)                                         AS ntg_pct
FROM {{zone_name}}.geomodel_wells.blocked_wells
WHERE zone IS NOT NULL
GROUP BY well_name, zone
ORDER BY well_name, zone;


-- ============================================================================
-- 12. PERMEABILITY ONLY WHERE A PROJECT MEASURED IT
-- ============================================================================
-- Of the 162 net Hugin samples across the three wells, 114 carry a
-- permeability, all from the current project. The mean over those is 67 mD;
-- the legacy well contributes nothing to it rather than a zero.

ASSERT ROW_COUNT = 1
ASSERT VALUE net_samples = 162
ASSERT VALUE with_permeability = 114
ASSERT VALUE mean_klogh_md = 67
SELECT COUNT(*)                                AS net_samples,
       COUNT(klogh_md)                         AS with_permeability,
       CAST(ROUND(AVG(klogh_md)) AS BIGINT)    AS mean_klogh_md
FROM {{zone_name}}.geomodel_wells.blocked_wells
WHERE zone IN ('Hugin_Upper', 'Hugin_Lower')
  AND phit >= 0.12
  AND facies IN ('Channel', 'Shoreface');


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================
-- The review as petrophysics would sign it off: per well, the project it came
-- from, its kelly bushing, its samples, and the Hugin net pay. Each sample is
-- half a metre of TVD, so net thickness is half the net sample count.

ASSERT ROW_COUNT = 3
ASSERT VALUE project = 'Hugin geomodel v7' WHERE well_name = 'NO 15/9-F-11 T2'
ASSERT VALUE project = '2019 legacy model' WHERE well_name = 'NO 15/9-F-14'
ASSERT VALUE rkb_m = 54.9 WHERE well_name = 'NO 15/9-F-12'
ASSERT VALUE rkb_m = 0 WHERE well_name = 'NO 15/9-F-14'
ASSERT VALUE samples = 120 WHERE well_name = 'NO 15/9-F-11 T2'
ASSERT VALUE samples = 100 WHERE well_name = 'NO 15/9-F-12'
ASSERT VALUE samples = 90 WHERE well_name = 'NO 15/9-F-14'
ASSERT VALUE hugin_net_m = 31 WHERE well_name = 'NO 15/9-F-11 T2'
ASSERT VALUE hugin_net_m = 26 WHERE well_name = 'NO 15/9-F-12'
ASSERT VALUE hugin_net_m = 24 WHERE well_name = 'NO 15/9-F-14'
ASSERT VALUE hugin_ntg_pct = 73.8 WHERE well_name = 'NO 15/9-F-11 T2'
ASSERT VALUE hugin_ntg_pct = 72.2 WHERE well_name = 'NO 15/9-F-12'
ASSERT VALUE hugin_ntg_pct = 72.7 WHERE well_name = 'NO 15/9-F-14'
ASSERT VALUE net_phit = 0.214 WHERE well_name = 'NO 15/9-F-11 T2'
ASSERT VALUE net_phit = 0.202 WHERE well_name = 'NO 15/9-F-12'
ASSERT VALUE net_phit = 0.216 WHERE well_name = 'NO 15/9-F-14'
SELECT well_name,
       MIN(project)                                                        AS project,
       MIN(rkb_m)                                                          AS rkb_m,
       COUNT(*)                                                            AS samples,
       0.5 * COUNT(*) FILTER (WHERE zone IN ('Hugin_Upper', 'Hugin_Lower')
                                AND phit >= 0.12
                                AND facies IN ('Channel', 'Shoreface'))    AS hugin_net_m,
       ROUND(100.0 * COUNT(*) FILTER (WHERE zone IN ('Hugin_Upper', 'Hugin_Lower')
                                        AND phit >= 0.12
                                        AND facies IN ('Channel', 'Shoreface'))
             / COUNT(*) FILTER (WHERE zone IN ('Hugin_Upper', 'Hugin_Lower')), 1)
                                                                           AS hugin_ntg_pct,
       ROUND(AVG(CASE WHEN zone IN ('Hugin_Upper', 'Hugin_Lower')
                       AND phit >= 0.12
                       AND facies IN ('Channel', 'Shoreface')
                      THEN phit END), 3)                                   AS net_phit
FROM {{zone_name}}.geomodel_wells.blocked_wells
GROUP BY well_name
ORDER BY well_name;
