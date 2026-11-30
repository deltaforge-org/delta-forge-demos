-- ============================================================================
-- Logging Run Forensics - Verification
-- ============================================================================
-- Two copies of one tape: 180 frames of the main pass and 120 of them.
--
-- Every expected value was computed by dlisio and DuckDB from the files this
-- demo ships (compute_proofs.py). For the copy that is cut short dlisio was
-- told to read up to the damage.
-- ============================================================================


-- ============================================================================
-- 1. HOW MUCH OF THE TAPE EACH COPY HAS
-- ============================================================================

ASSERT ROW_COUNT = 2
ASSERT RESULT SET INCLUDES ('2026-03-09_norddemo4_run2.lis', 180, 2400, 2310.5, 176), ('2026-03-10_norddemo4_run2_copy.lis', 120, 2400, 2340.5, 116)
SELECT df_file_name,
       COUNT(*)      AS frames,
       MAX(dept)     AS deepest,
       MIN(dept)     AS shallowest,
       COUNT(nphi)   AS live_neutron
FROM {{zone_name}}.run_forensics.main_pass
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 2. THE CURVES
-- ============================================================================
-- Floating point of representation code 68, positive here and -999.25 where
-- the neutron was absent.

ASSERT ROW_COUNT = 1
ASSERT VALUE lowest_gr = 55
ASSERT VALUE highest_gr = 64.75
ASSERT VALUE mean_gr = 59.5972
ASSERT VALUE mean_rhob = 2.345
ASSERT VALUE lowest_nphi = 0.18
ASSERT VALUE highest_nphi = 0.228
ASSERT VALUE mean_nphi = 0.2035
SELECT ROUND(MIN(gr), 4)     AS lowest_gr,
       ROUND(MAX(gr), 4)     AS highest_gr,
       ROUND(AVG(gr), 4)     AS mean_gr,
       ROUND(AVG(rhob), 4)   AS mean_rhob,
       ROUND(MIN(nphi), 4)   AS lowest_nphi,
       ROUND(MAX(nphi), 4)   AS highest_nphi,
       ROUND(AVG(nphi), 4)   AS mean_nphi
FROM {{zone_name}}.run_forensics.main_pass
WHERE df_file_name = '2026-03-09_norddemo4_run2.lis';


-- ============================================================================
-- 3. THE DAMAGED COPY AGREES AS FAR AS IT GOES
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE frames = 120
ASSERT VALUE differing = 0
SELECT COUNT(*)                                                       AS frames,
       COUNT(*) FILTER (WHERE (a.gr IS DISTINCT FROM b.gr)
                          OR (a.rhob IS DISTINCT FROM b.rhob)
                          OR (a.nphi IS DISTINCT FROM b.nphi))        AS differing
FROM {{zone_name}}.run_forensics.main_pass a
JOIN {{zone_name}}.run_forensics.main_pass b
  ON b.frame_number = a.frame_number
 AND b.dept = a.dept
WHERE a.df_file_name = '2026-03-09_norddemo4_run2.lis'
  AND b.df_file_name = '2026-03-10_norddemo4_run2_copy.lis';


-- ============================================================================
-- 4. WHAT THE ENGINEER WROTE DOWN
-- ============================================================================
-- The well site data is a table of mnemonics and values, numbers and text in
-- one column on the tape and in two here.

ASSERT ROW_COUNT = 1
ASSERT VALUE well = 'NORDDEMO 4'
ASSERT VALUE run_no = '2'
ASSERT VALUE total_depth = 2415.5
ASSERT VALUE bottom_hole_temp = 88.5
WITH cons AS (
    SELECT row_number,
           MAX(CASE WHEN name = 'MNEM' THEN TRIM(text_value) END)  AS mnemonic,
           MAX(CASE WHEN name = 'VALU' THEN TRIM(text_value) END)  AS text_value,
           MAX(CASE WHEN name = 'VALU' THEN value END)             AS number_value
    FROM {{zone_name}}.run_forensics.tape_records
    WHERE df_file_name = '2026-03-09_norddemo4_run2.lis'
      AND TRIM(table_name) = 'CONS'
      AND name IN ('MNEM', 'VALU')
    GROUP BY row_number
)
SELECT MAX(CASE WHEN mnemonic = 'WN' THEN text_value END)      AS well,
       MAX(CASE WHEN mnemonic = 'RUN' THEN text_value END)     AS run_no,
       MAX(CASE WHEN mnemonic = 'TD' THEN number_value END)    AS total_depth,
       MAX(CASE WHEN mnemonic = 'BHT' THEN number_value END)   AS bottom_hole_temp
FROM cons;


-- ============================================================================
-- 5. THE TOOL THAT WAS SWITCHED OFF
-- ============================================================================
-- The tool string table gives each tool a status. The neutron tool says DISA,
-- and the pass has a neutron curve on it all the same. That is the evidence.

ASSERT ROW_COUNT = 3
ASSERT VALUE status = 'ALLO' WHERE tool = 'GR'
ASSERT VALUE status = 'ALLO' WHERE tool = 'FDC'
ASSERT VALUE status = 'DISA' WHERE tool = 'CNL'
SELECT MAX(CASE WHEN name = 'MNEM' THEN TRIM(text_value) END)  AS tool,
       MAX(CASE WHEN name = 'STAT' THEN TRIM(text_value) END)  AS status
FROM {{zone_name}}.run_forensics.tape_records
WHERE df_file_name = '2026-03-09_norddemo4_run2.lis'
  AND TRIM(table_name) = 'TOOL'
  AND name IN ('MNEM', 'STAT')
GROUP BY row_number
ORDER BY tool;


-- ============================================================================
-- 6. WHERE THE NEUTRON IS MISSING
-- ============================================================================
-- Four frames between 2395 and 2393.5 m, where the remark says the pad stuck.

ASSERT ROW_COUNT = 1
ASSERT VALUE frames = 4
ASSERT VALUE deepest = 2395
ASSERT VALUE shallowest = 2393.5
SELECT COUNT(*)    AS frames,
       MAX(dept)   AS deepest,
       MIN(dept)   AS shallowest
FROM {{zone_name}}.run_forensics.main_pass
WHERE df_file_name = '2026-03-09_norddemo4_run2.lis'
  AND nphi IS NULL;


-- ============================================================================
-- 7. THE REPEAT SECTION
-- ============================================================================
-- The second layout: 60 frames of two curves. Its gamma is 0.5 API above the
-- main pass at every depth they share, which is a calibration and not noise.

ASSERT ROW_COUNT = 1
ASSERT VALUE pairs = 60
ASSERT VALUE least = 0.5
ASSERT VALUE most = 0.5
SELECT COUNT(*)                        AS pairs,
       ROUND(MIN(r.grre - m.gr), 4)    AS least,
       ROUND(MAX(r.grre - m.gr), 4)    AS most
FROM {{zone_name}}.run_forensics.repeat_pass r
JOIN {{zone_name}}.run_forensics.main_pass m
  ON m.dept = r.dept
 AND m.df_file_name = r.df_file_name;


-- ============================================================================
-- 8. EVERY VALUE OF EVERY LAYOUT
-- ============================================================================

ASSERT ROW_COUNT = 3
ASSERT RESULT SET INCLUDES ('2026-03-09_norddemo4_run2.lis', 1, 180, 716), ('2026-03-09_norddemo4_run2.lis', 2, 60, 120), ('2026-03-10_norddemo4_run2_copy.lis', 1, 120, 476)
SELECT df_file_name,
       layout,
       COUNT(DISTINCT frame_number)  AS frames,
       COUNT(value)                  AS live
FROM {{zone_name}}.run_forensics.all_values
GROUP BY df_file_name, layout
ORDER BY df_file_name, layout;


-- ============================================================================
-- 9. LOADER: FIRST RUN
-- ============================================================================
-- The whole copy only. A copy that stops short of another adds nothing to it.

INSERT INTO {{zone_name}}.run_forensics.run_evidence
SELECT m.df_file_name  AS source_file,
       m.dept          AS depth_m,
       m.gr            AS gamma,
       m.rhob          AS density,
       m.nphi          AS neutron
FROM {{zone_name}}.run_forensics.main_pass m
WHERE m.df_file_name = '2026-03-09_norddemo4_run2.lis'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.run_forensics.run_evidence e
      WHERE e.source_file = m.df_file_name
  );


-- ============================================================================
-- 10. LOADER: THE SAME TAPE AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.run_forensics.run_evidence
SELECT m.df_file_name  AS source_file,
       m.dept          AS depth_m,
       m.gr            AS gamma,
       m.rhob          AS density,
       m.nphi          AS neutron
FROM {{zone_name}}.run_forensics.main_pass m
WHERE m.df_file_name = '2026-03-09_norddemo4_run2.lis'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.run_forensics.run_evidence e
      WHERE e.source_file = m.df_file_name
  );


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE frames = 180
ASSERT VALUE live_neutron = 176
ASSERT VALUE mean_gamma = 59.5972
ASSERT VALUE deepest = 2400
ASSERT VALUE shallowest = 2310.5
SELECT COUNT(*)                 AS frames,
       COUNT(neutron)           AS live_neutron,
       ROUND(AVG(gamma), 4)     AS mean_gamma,
       MAX(depth_m)             AS deepest,
       MIN(depth_m)             AS shallowest
FROM {{zone_name}}.run_forensics.run_evidence;
