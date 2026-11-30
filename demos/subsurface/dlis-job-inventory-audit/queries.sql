-- ============================================================================
-- Wireline Job Inventory Audit - Verification
-- ============================================================================
-- Two jobs, four logical files, eight frames of two kinds, 3407 frame records
-- that can be read.
--
-- Every expected value was computed by dlisio and DuckDB from the files this
-- demo ships (compute_proofs.py). For the file that is cut short dlisio was
-- told to index up to the damage, which is its own way of doing what
-- on_damage = 'stop' does.
-- ============================================================================


-- ============================================================================
-- 1. WHAT WAS DELIVERED
-- ============================================================================
-- Four logical files in two physical ones, two frames and seven channels in
-- each. frame_records counts both frames: 400 depths and 1200 waveforms make
-- the 1600 of the main pass.

ASSERT ROW_COUNT = 4
ASSERT RESULT SET INCLUDES ('2026-04-05_34_11-A-7.dlis', 1, 'MAIN PASS', 2, 7, 1600), ('2026-04-05_34_11-A-7.dlis', 2, 'REPEAT PASS', 2, 7, 600), ('2026-04-05_34_11-A-7.dlis', 3, 'CASED HOLE', 2, 7, 360), ('2026-04-09_34_11-A-9.dlis', 1, 'MAIN PASS', 2, 7, 847)
SELECT df_file_name,
       logical_file,
       TRIM(file_header_id) AS file_header_id,
       frame_count,
       channel_count,
       frame_records
FROM {{zone_name}}.wireline_jobs.job_inventory
ORDER BY df_file_name, logical_file;


-- ============================================================================
-- 2. WHICH FILE IS DAMAGED
-- ============================================================================
-- The transfer of 34/11-A-9 stopped. The other file has no offset because it
-- has no damage.

ASSERT ROW_COUNT = 2
ASSERT VALUE damaged = 0 WHERE df_file_name = '2026-04-05_34_11-A-7.dlis'
ASSERT VALUE logical_files = 3 WHERE df_file_name = '2026-04-05_34_11-A-7.dlis'
ASSERT VALUE records = 2560 WHERE df_file_name = '2026-04-05_34_11-A-7.dlis'
ASSERT VALUE damaged = 1 WHERE df_file_name = '2026-04-09_34_11-A-9.dlis'
ASSERT VALUE records = 847 WHERE df_file_name = '2026-04-09_34_11-A-9.dlis'
SELECT df_file_name,
       COUNT(*)            AS logical_files,
       COUNT(damaged_at)   AS damaged,
       SUM(frame_records)  AS records
FROM {{zone_name}}.wireline_jobs.job_inventory
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 3. WHO, WHERE AND WITH WHAT
-- ============================================================================
-- The metadata sets, one row per value, pivoted here to a line per pass. The
-- numbers are in value and the text in text.

ASSERT ROW_COUNT = 4
ASSERT VALUE well = '34/11-A-7' WHERE remark = 'Repeat pass over the reservoir'
ASSERT VALUE run_number = 2 WHERE remark = 'Repeat pass over the reservoir'
ASSERT VALUE mud_density = 1.26 WHERE remark = 'Repeat pass over the reservoir'
ASSERT VALUE serial = 'HB-7742' WHERE remark = 'Repeat pass over the reservoir'
ASSERT VALUE field = 'KVITEBJORN VEST' WHERE remark = 'After the 7 inch liner'
ASSERT VALUE run_number = 3 WHERE remark = 'After the 7 inch liner'
ASSERT VALUE mud_density = 1.28 WHERE remark = 'After the 7 inch liner'
ASSERT VALUE zone_top = 2800 WHERE remark = 'After the 7 inch liner'
ASSERT VALUE zone_base = 2820 WHERE remark = 'After the 7 inch liner'
SELECT MAX(CASE WHEN set_type = 'ORIGIN' AND attribute = 'WELL-NAME' THEN text END)      AS well,
       MAX(CASE WHEN set_type = 'ORIGIN' AND attribute = 'FIELD-NAME' THEN text END)     AS field,
       MAX(CASE WHEN set_type = 'ORIGIN' AND attribute = 'RUN-NUMBER' THEN value END)    AS run_number,
       MAX(CASE WHEN object_name = 'MUD-DENSITY' AND attribute = 'VALUES' THEN ROUND(value, 2) END)
                                                                                         AS mud_density,
       MAX(CASE WHEN set_type = 'EQUIPMENT' AND attribute = 'SERIAL-NUMBER' THEN text END)
                                                                                         AS serial,
       MAX(CASE WHEN set_type = 'ZONE' AND attribute = 'MINIMUM' THEN value END)         AS zone_top,
       MAX(CASE WHEN set_type = 'ZONE' AND attribute = 'MAXIMUM' THEN value END)         AS zone_base,
       MAX(CASE WHEN set_type = 'COMMENT' AND attribute = 'TEXT' THEN text END)          AS remark
FROM {{zone_name}}.wireline_jobs.job_metadata
GROUP BY df_file_name, logical_file
ORDER BY df_file_name, logical_file;


-- ============================================================================
-- 4. THE MAIN PASS OF EACH WELL
-- ============================================================================
-- 34/11-A-9 has all 320 depths of its curves: the transfer stopped in the
-- waveforms, which the file writes after them.

ASSERT ROW_COUNT = 2
ASSERT VALUE depths = 400 WHERE df_file_name = '2026-04-05_34_11-A-7.dlis'
ASSERT VALUE top_m = 2810 WHERE df_file_name = '2026-04-05_34_11-A-7.dlis'
ASSERT VALUE base_m = 2870.8076 WHERE df_file_name = '2026-04-05_34_11-A-7.dlis'
ASSERT VALUE mean_gr = 60.0945 WHERE df_file_name = '2026-04-05_34_11-A-7.dlis'
ASSERT VALUE mean_rhob = 2.34187 WHERE df_file_name = '2026-04-05_34_11-A-7.dlis'
ASSERT VALUE depths = 320 WHERE df_file_name = '2026-04-09_34_11-A-9.dlis'
ASSERT VALUE base_m = 2998.6156 WHERE df_file_name = '2026-04-09_34_11-A-9.dlis'
ASSERT VALUE mean_gr = 59.9364 WHERE df_file_name = '2026-04-09_34_11-A-9.dlis'
ASSERT VALUE mean_rhob = 2.34982 WHERE df_file_name = '2026-04-09_34_11-A-9.dlis'
SELECT df_file_name,
       COUNT(*)              AS depths,
       ROUND(MIN(tdep), 4)   AS top_m,
       ROUND(MAX(tdep), 4)   AS base_m,
       ROUND(AVG(gr), 4)     AS mean_gr,
       ROUND(AVG(rhob), 5)   AS mean_rhob
FROM {{zone_name}}.wireline_jobs.main_pass
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 5. DOES THE REPEAT REPEAT
-- ============================================================================
-- All 150 depths of the repeat pass are depths of the main pass. The gamma ray
-- reads the same to the last digit. The density does not: it is more than
-- 0.025 g/cm3 away, which is the tool's specification, at 143 of them, and by
-- as much as 0.2665. A gamma that repeats says the depths are right, so it is
-- the density tool and not the cable.

ASSERT ROW_COUNT = 1
ASSERT VALUE pairs = 150
ASSERT VALUE worst_gr = 0
ASSERT VALUE density_out = 143
ASSERT VALUE worst_rhob = 0.2665
SELECT COUNT(*)                                                     AS pairs,
       ROUND(MAX(ABS(r.gr - m.gr)), 3)                              AS worst_gr,
       COUNT(*) FILTER (WHERE ABS(r.rhob - m.rhob) > 0.025)         AS density_out,
       ROUND(MAX(ABS(r.rhob - m.rhob)), 4)                          AS worst_rhob
FROM {{zone_name}}.wireline_jobs.repeat_pass r
JOIN {{zone_name}}.wireline_jobs.main_pass m
  ON m.df_file_name = r.df_file_name
 AND CAST(ROUND(m.tdep * 10000) AS BIGINT) = CAST(ROUND(r.tdep * 10000) AS BIGINT);


-- ============================================================================
-- 6. THE WAVEFORMS
-- ============================================================================
-- Sixteen samples at each of three depths for every one of the curves. 1200 of
-- them in the sound file and 527 of 960 in the one that is cut, down to
-- 2976.7208 m.

ASSERT ROW_COUNT = 2
ASSERT VALUE frames = 1200 WHERE df_file_name = '2026-04-05_34_11-A-7.dlis'
ASSERT VALUE deepest_m = 2870.9092 WHERE df_file_name = '2026-04-05_34_11-A-7.dlis'
ASSERT VALUE frames = 527 WHERE df_file_name = '2026-04-09_34_11-A-9.dlis'
ASSERT VALUE deepest_m = 2976.7208 WHERE df_file_name = '2026-04-09_34_11-A-9.dlis'
SELECT df_file_name,
       COUNT(*)              AS frames,
       ROUND(MAX(wdep), 4)   AS deepest_m
FROM {{zone_name}}.wireline_jobs.waveforms
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 7. ONE WAVEFORM, SAMPLE BY SAMPLE
-- ============================================================================
-- Frame 100 of 34/11-A-7. The array stays an array, so a sample is an index.

ASSERT ROW_COUNT = 1
ASSERT VALUE s1 = 974
ASSERT VALUE s2 = 362
ASSERT VALUE s3 = -317
ASSERT VALUE s4 = -593
ASSERT VALUE s6 = 7
ASSERT VALUE s11 = -185
ASSERT VALUE s16 = 33
SELECT wf1[1]   AS s1,
       wf1[2]   AS s2,
       wf1[3]   AS s3,
       wf1[4]   AS s4,
       wf1[6]   AS s6,
       wf1[11]  AS s11,
       wf1[16]  AS s16
FROM {{zone_name}}.wireline_jobs.waveforms
WHERE df_file_name = '2026-04-05_34_11-A-7.dlis'
  AND frame_number = 100;


-- ============================================================================
-- 8. EVERY VALUE, WITHOUT CHOOSING A FRAME
-- ============================================================================
-- Five curves at each depth and seventeen values at each waveform, over every
-- pass: 35840 in one file and 10559 in the other.

ASSERT ROW_COUNT = 2
ASSERT VALUE values_read = 35840 WHERE df_file_name = '2026-04-05_34_11-A-7.dlis'
ASSERT VALUE passes = 3 WHERE df_file_name = '2026-04-05_34_11-A-7.dlis'
ASSERT VALUE values_read = 10559 WHERE df_file_name = '2026-04-09_34_11-A-9.dlis'
ASSERT VALUE passes = 1 WHERE df_file_name = '2026-04-09_34_11-A-9.dlis'
SELECT df_file_name,
       COUNT(*)                       AS values_read,
       COUNT(DISTINCT logical_file)   AS passes
FROM {{zone_name}}.wireline_jobs.all_values
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 9. THE CASED HOLE PASS, FROM THE SAME TABLE
-- ============================================================================
-- Nobody registered a table for the third logical file. Its curves are here.

ASSERT ROW_COUNT = 1
ASSERT VALUE depths = 90
ASSERT VALUE top_m = 2790
ASSERT VALUE base_m = 2803.5636
ASSERT VALUE mean_gr = 62.4855
ASSERT VALUE mean_rhob = 2.3254
SELECT COUNT(*) FILTER (WHERE channel = 'TDEP')                          AS depths,
       ROUND(MIN(CASE WHEN channel = 'TDEP' THEN value END), 4)          AS top_m,
       ROUND(MAX(CASE WHEN channel = 'TDEP' THEN value END), 4)          AS base_m,
       ROUND(AVG(CASE WHEN channel = 'GR' THEN value END), 4)            AS mean_gr,
       ROUND(AVG(CASE WHEN channel = 'RHOB' THEN value END), 4)          AS mean_rhob
FROM {{zone_name}}.wireline_jobs.all_values
WHERE df_file_name = '2026-04-05_34_11-A-7.dlis'
  AND logical_file = 3
  AND frame = 'CURVES';


-- ============================================================================
-- 10. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.wireline_jobs.job_audit
SELECT m.well                              AS well,
       i.df_file_name                      AS source_file,
       CAST(i.logical_file AS BIGINT)      AS logical_file,
       TRIM(i.file_header_id)              AS pass,
       CAST(m.run_number AS BIGINT)        AS run_number,
       m.mud_density                       AS mud_density,
       i.frame_records                     AS frame_records,
       i.damaged_at IS NULL                AS is_complete
FROM {{zone_name}}.wireline_jobs.job_inventory i
JOIN (
    SELECT df_file_name,
           logical_file,
           MAX(CASE WHEN set_type = 'ORIGIN' AND attribute = 'WELL-NAME' THEN text END)    AS well,
           MAX(CASE WHEN set_type = 'ORIGIN' AND attribute = 'RUN-NUMBER' THEN value END)  AS run_number,
           MAX(CASE WHEN object_name = 'MUD-DENSITY' AND attribute = 'VALUES' THEN ROUND(value, 2) END)
                                                                                           AS mud_density
    FROM {{zone_name}}.wireline_jobs.job_metadata
    GROUP BY df_file_name, logical_file
) m
  ON m.df_file_name = i.df_file_name
 AND m.logical_file = i.logical_file
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.wireline_jobs.job_audit a
    WHERE a.source_file = i.df_file_name
);


-- ============================================================================
-- 11. LOADER: THE SAME DELIVERIES AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.wireline_jobs.job_audit
SELECT m.well                              AS well,
       i.df_file_name                      AS source_file,
       CAST(i.logical_file AS BIGINT)      AS logical_file,
       TRIM(i.file_header_id)              AS pass,
       CAST(m.run_number AS BIGINT)        AS run_number,
       m.mud_density                       AS mud_density,
       i.frame_records                     AS frame_records,
       i.damaged_at IS NULL                AS is_complete
FROM {{zone_name}}.wireline_jobs.job_inventory i
JOIN (
    SELECT df_file_name,
           logical_file,
           MAX(CASE WHEN set_type = 'ORIGIN' AND attribute = 'WELL-NAME' THEN text END)    AS well,
           MAX(CASE WHEN set_type = 'ORIGIN' AND attribute = 'RUN-NUMBER' THEN value END)  AS run_number,
           MAX(CASE WHEN object_name = 'MUD-DENSITY' AND attribute = 'VALUES' THEN ROUND(value, 2) END)
                                                                                           AS mud_density
    FROM {{zone_name}}.wireline_jobs.job_metadata
    GROUP BY df_file_name, logical_file
) m
  ON m.df_file_name = i.df_file_name
 AND m.logical_file = i.logical_file
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.wireline_jobs.job_audit a
    WHERE a.source_file = i.df_file_name
);


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================
-- Four passes once each after two runs, three of them complete.

ASSERT ROW_COUNT = 1
ASSERT VALUE passes = 4
ASSERT VALUE wells = 2
ASSERT VALUE complete = 3
ASSERT VALUE incomplete = 1
ASSERT VALUE frame_records = 3407
ASSERT VALUE heaviest_mud = 1.28
SELECT COUNT(*)                                     AS passes,
       COUNT(DISTINCT well)                         AS wells,
       COUNT(*) FILTER (WHERE is_complete)          AS complete,
       COUNT(*) FILTER (WHERE NOT is_complete)      AS incomplete,
       SUM(frame_records)                           AS frame_records,
       MAX(mud_density)                             AS heaviest_mud
FROM {{zone_name}}.wireline_jobs.job_audit;
