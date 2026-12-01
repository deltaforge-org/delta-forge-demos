-- ============================================================================
-- Wavelet Tolerance Ladder - Verification
-- ============================================================================
-- 40 inlines by 36 crosslines by 64 samples, seven times.
--
-- Every expected value was computed by OpenVDS and DuckDB from the files this
-- demo ships (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. THE SEVEN COPIES
-- ============================================================================
-- All of one size. What a wavelet takes away is a little of the energy.

ASSERT ROW_COUNT = 7
ASSERT VALUE samples = 92160 WHERE copy_name = 'tampen_lossless.vds'
ASSERT VALUE lowest = -49.0 WHERE copy_name = 'tampen_lossless.vds'
ASSERT VALUE highest = 53.446 WHERE copy_name = 'tampen_lossless.vds'
ASSERT VALUE energy = 44153.03 WHERE copy_name = 'tampen_lossless.vds'
ASSERT VALUE samples = 92160 WHERE copy_name = 'tampen_none.vds'
ASSERT VALUE lowest = -49.0 WHERE copy_name = 'tampen_none.vds'
ASSERT VALUE highest = 53.446 WHERE copy_name = 'tampen_none.vds'
ASSERT VALUE energy = 44153.03 WHERE copy_name = 'tampen_none.vds'
ASSERT VALUE samples = 92160 WHERE copy_name = 'tampen_normalized_04.vds'
ASSERT VALUE lowest = -47.695 WHERE copy_name = 'tampen_normalized_04.vds'
ASSERT VALUE highest = 48.481 WHERE copy_name = 'tampen_normalized_04.vds'
ASSERT VALUE energy = 43729.64 WHERE copy_name = 'tampen_normalized_04.vds'
ASSERT VALUE samples = 92160 WHERE copy_name = 'tampen_normalized_lossless.vds'
ASSERT VALUE lowest = -49.0 WHERE copy_name = 'tampen_normalized_lossless.vds'
ASSERT VALUE highest = 53.446 WHERE copy_name = 'tampen_normalized_lossless.vds'
ASSERT VALUE energy = 44153.03 WHERE copy_name = 'tampen_normalized_lossless.vds'
ASSERT VALUE samples = 92160 WHERE copy_name = 'tampen_wavelet_01.vds'
ASSERT VALUE lowest = -49.143 WHERE copy_name = 'tampen_wavelet_01.vds'
ASSERT VALUE highest = 53.406 WHERE copy_name = 'tampen_wavelet_01.vds'
ASSERT VALUE energy = 44156.27 WHERE copy_name = 'tampen_wavelet_01.vds'
ASSERT VALUE samples = 92160 WHERE copy_name = 'tampen_wavelet_04.vds'
ASSERT VALUE lowest = -49.75 WHERE copy_name = 'tampen_wavelet_04.vds'
ASSERT VALUE highest = 53.769 WHERE copy_name = 'tampen_wavelet_04.vds'
ASSERT VALUE energy = 44175.73 WHERE copy_name = 'tampen_wavelet_04.vds'
ASSERT VALUE samples = 92160 WHERE copy_name = 'tampen_wavelet_16.vds'
ASSERT VALUE lowest = -47.417 WHERE copy_name = 'tampen_wavelet_16.vds'
ASSERT VALUE highest = 53.423 WHERE copy_name = 'tampen_wavelet_16.vds'
ASSERT VALUE energy = 43963.52 WHERE copy_name = 'tampen_wavelet_16.vds'
SELECT df_file_name                                                                     AS copy_name,
       COUNT(*)                                                                         AS samples,
       ROUND(MIN(CAST(amplitude AS DOUBLE)), 3)                                         AS lowest,
       ROUND(MAX(CAST(amplitude AS DOUBLE)), 3)                                         AS highest,
       ROUND(SUM(CAST(amplitude AS DOUBLE) * CAST(amplitude AS DOUBLE)) / 1000, 2)      AS energy
FROM {{zone_name}}.tolerance_ladder.cube
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 2. HOW FAR EACH IS FROM THE REFERENCE
-- ============================================================================
-- The lossless ones are the reference, every sample. The error of the others
-- grows with the tolerance.

ASSERT ROW_COUNT = 6
ASSERT VALUE samples = 92160 WHERE copy_name = 'tampen_lossless.vds'
ASSERT VALUE differing = 0 WHERE copy_name = 'tampen_lossless.vds'
ASSERT VALUE worst = 0.0 WHERE copy_name = 'tampen_lossless.vds'
ASSERT VALUE rms_error = 0.0 WHERE copy_name = 'tampen_lossless.vds'
ASSERT VALUE samples = 92160 WHERE copy_name = 'tampen_normalized_04.vds'
ASSERT VALUE differing = 92160 WHERE copy_name = 'tampen_normalized_04.vds'
ASSERT VALUE worst = 25.9188 WHERE copy_name = 'tampen_normalized_04.vds'
ASSERT VALUE rms_error = 3.07577 WHERE copy_name = 'tampen_normalized_04.vds'
ASSERT VALUE samples = 92160 WHERE copy_name = 'tampen_normalized_lossless.vds'
ASSERT VALUE differing = 0 WHERE copy_name = 'tampen_normalized_lossless.vds'
ASSERT VALUE worst = 0.0 WHERE copy_name = 'tampen_normalized_lossless.vds'
ASSERT VALUE rms_error = 0.0 WHERE copy_name = 'tampen_normalized_lossless.vds'
ASSERT VALUE samples = 92160 WHERE copy_name = 'tampen_wavelet_01.vds'
ASSERT VALUE differing = 92159 WHERE copy_name = 'tampen_wavelet_01.vds'
ASSERT VALUE worst = 0.8427 WHERE copy_name = 'tampen_wavelet_01.vds'
ASSERT VALUE rms_error = 0.14003 WHERE copy_name = 'tampen_wavelet_01.vds'
ASSERT VALUE samples = 92160 WHERE copy_name = 'tampen_wavelet_04.vds'
ASSERT VALUE differing = 92160 WHERE copy_name = 'tampen_wavelet_04.vds'
ASSERT VALUE worst = 3.5222 WHERE copy_name = 'tampen_wavelet_04.vds'
ASSERT VALUE rms_error = 0.6348 WHERE copy_name = 'tampen_wavelet_04.vds'
ASSERT VALUE samples = 92160 WHERE copy_name = 'tampen_wavelet_16.vds'
ASSERT VALUE differing = 92160 WHERE copy_name = 'tampen_wavelet_16.vds'
ASSERT VALUE worst = 9.6115 WHERE copy_name = 'tampen_wavelet_16.vds'
ASSERT VALUE rms_error = 1.63986 WHERE copy_name = 'tampen_wavelet_16.vds'
SELECT c.df_file_name                                                                   AS copy_name,
       COUNT(*)                                                                         AS samples,
       COUNT(*) FILTER (WHERE c.amplitude IS DISTINCT FROM r.amplitude)                 AS differing,
       ROUND(MAX(ABS(CAST(c.amplitude AS DOUBLE) - CAST(r.amplitude AS DOUBLE))), 4)    AS worst,
       ROUND(SQRT(AVG(POWER(CAST(c.amplitude AS DOUBLE) - CAST(r.amplitude AS DOUBLE), 2))), 5) AS rms_error
FROM {{zone_name}}.tolerance_ladder.cube c
JOIN {{zone_name}}.tolerance_ladder.cube r
  ON r."inline" = c."inline"
 AND r.crossline = c.crossline
 AND r.sample_index = c.sample_index
 AND r.df_file_name = 'tampen_none.vds'
WHERE c.df_file_name <> 'tampen_none.vds'
GROUP BY c.df_file_name
ORDER BY c.df_file_name;


-- ============================================================================
-- 3. WHETHER A TOLERANCE IS KEPT
-- ============================================================================
-- The range is 200, so a tolerance of one is 200 / 255. It is a target and not
-- a bound: of 92160 samples one is beyond it at the lowest tolerance, by 7 %,
-- and two at the next, and at the highest none uses more than 77 % of it.

ASSERT ROW_COUNT = 3
ASSERT VALUE tolerance = 1 WHERE copy_name = 'tampen_wavelet_01.vds'
ASSERT VALUE beyond = 1 WHERE copy_name = 'tampen_wavelet_01.vds'
ASSERT VALUE share_used = 1.074 WHERE copy_name = 'tampen_wavelet_01.vds'
ASSERT VALUE tolerance = 4 WHERE copy_name = 'tampen_wavelet_04.vds'
ASSERT VALUE beyond = 2 WHERE copy_name = 'tampen_wavelet_04.vds'
ASSERT VALUE share_used = 1.123 WHERE copy_name = 'tampen_wavelet_04.vds'
ASSERT VALUE tolerance = 16 WHERE copy_name = 'tampen_wavelet_16.vds'
ASSERT VALUE beyond = 0 WHERE copy_name = 'tampen_wavelet_16.vds'
ASSERT VALUE share_used = 0.766 WHERE copy_name = 'tampen_wavelet_16.vds'
SELECT c.df_file_name                                                                   AS copy_name,
       CAST(SUBSTR(c.df_file_name, 16, 2) AS INTEGER)                                   AS tolerance,
       COUNT(*) FILTER (WHERE ABS(CAST(c.amplitude AS DOUBLE) - CAST(r.amplitude AS DOUBLE))
                              > CAST(SUBSTR(c.df_file_name, 16, 2) AS DOUBLE) * 200 / 255) AS beyond,
       ROUND(MAX(ABS(CAST(c.amplitude AS DOUBLE) - CAST(r.amplitude AS DOUBLE)))
             / (CAST(SUBSTR(c.df_file_name, 16, 2) AS DOUBLE) * 200 / 255), 3)          AS share_used
FROM {{zone_name}}.tolerance_ladder.cube c
JOIN {{zone_name}}.tolerance_ladder.cube r
  ON r."inline" = c."inline"
 AND r.crossline = c.crossline
 AND r.sample_index = c.sample_index
 AND r.df_file_name = 'tampen_none.vds'
WHERE c.df_file_name LIKE 'tampen_wavelet%'
GROUP BY c.df_file_name
ORDER BY c.df_file_name;


-- ============================================================================
-- 4. THE BRIGHT SPOT
-- ============================================================================
-- The sample an interpreter would pick, in each copy.

ASSERT ROW_COUNT = 7
ASSERT RESULT SET INCLUDES ('tampen_lossless.vds', 50.971),
    ('tampen_none.vds', 50.971),
    ('tampen_normalized_04.vds', 37.987),
    ('tampen_normalized_lossless.vds', 50.971),
    ('tampen_wavelet_01.vds', 50.741),
    ('tampen_wavelet_04.vds', 50.618),
    ('tampen_wavelet_16.vds', 51.203)
SELECT df_file_name                                                                     AS copy_name,
       ROUND(CAST(amplitude AS DOUBLE), 3)                                              AS at_the_spot
FROM {{zone_name}}.tolerance_ladder.cube
WHERE "inline" = 522
  AND crossline = 3030
  AND sample_index = 34
ORDER BY df_file_name;


-- ============================================================================
-- 5. ONE TRACE, FOUR TIMES
-- ============================================================================
-- Annotated axes: the last inline and crossline, from 2000 ms.

ASSERT ROW_COUNT = 4
ASSERT VALUE reference = 14.772 WHERE z = 2000.0
ASSERT VALUE wavelet_4 = 14.943 WHERE z = 2000.0
ASSERT VALUE normalized_4 = 21.819 WHERE z = 2000.0
ASSERT VALUE wavelet_16 = 21.939 WHERE z = 2000.0
ASSERT VALUE reference = 3.901 WHERE z = 2084.0
ASSERT VALUE wavelet_4 = 4.33 WHERE z = 2084.0
ASSERT VALUE normalized_4 = 4.034 WHERE z = 2084.0
ASSERT VALUE wavelet_16 = 4.239 WHERE z = 2084.0
ASSERT VALUE reference = -3.459 WHERE z = 2168.0
ASSERT VALUE wavelet_4 = -4.124 WHERE z = 2168.0
ASSERT VALUE normalized_4 = -3.131 WHERE z = 2168.0
ASSERT VALUE wavelet_16 = -3.574 WHERE z = 2168.0
ASSERT VALUE reference = -3.845 WHERE z = 2252.0
ASSERT VALUE wavelet_4 = -3.474 WHERE z = 2252.0
ASSERT VALUE normalized_4 = -17.79 WHERE z = 2252.0
ASSERT VALUE wavelet_16 = -9.654 WHERE z = 2252.0
SELECT z,
       ROUND(MAX(CASE WHEN df_file_name = 'tampen_none.vds' THEN CAST(amplitude AS DOUBLE) END), 3)          AS reference,
       ROUND(MAX(CASE WHEN df_file_name = 'tampen_wavelet_04.vds' THEN CAST(amplitude AS DOUBLE) END), 3)    AS wavelet_4,
       ROUND(MAX(CASE WHEN df_file_name = 'tampen_normalized_04.vds' THEN CAST(amplitude AS DOUBLE) END), 3) AS normalized_4,
       ROUND(MAX(CASE WHEN df_file_name = 'tampen_wavelet_16.vds' THEN CAST(amplitude AS DOUBLE) END), 3)    AS wavelet_16
FROM {{zone_name}}.tolerance_ladder.cube
WHERE "inline" = 539
  AND crossline = 3070
  AND sample_index IN (0, 21, 42, 63)
GROUP BY z
ORDER BY z;


-- ============================================================================
-- 6. A ROW A TRACE, AND THE SAMPLES IN IT
-- ============================================================================

ASSERT ROW_COUNT = 7
ASSERT VALUE traces = 1440 WHERE copy_name = 'tampen_lossless.vds'
ASSERT VALUE inlines = 40 WHERE copy_name = 'tampen_lossless.vds'
ASSERT VALUE crosslines = 36 WHERE copy_name = 'tampen_lossless.vds'
ASSERT VALUE first_samples = -4709.455 WHERE copy_name = 'tampen_lossless.vds'
ASSERT VALUE last_samples = 6096.694 WHERE copy_name = 'tampen_lossless.vds'
ASSERT VALUE traces = 1440 WHERE copy_name = 'tampen_none.vds'
ASSERT VALUE inlines = 40 WHERE copy_name = 'tampen_none.vds'
ASSERT VALUE crosslines = 36 WHERE copy_name = 'tampen_none.vds'
ASSERT VALUE first_samples = -4709.455 WHERE copy_name = 'tampen_none.vds'
ASSERT VALUE last_samples = 6096.694 WHERE copy_name = 'tampen_none.vds'
ASSERT VALUE traces = 1440 WHERE copy_name = 'tampen_normalized_04.vds'
ASSERT VALUE inlines = 40 WHERE copy_name = 'tampen_normalized_04.vds'
ASSERT VALUE crosslines = 36 WHERE copy_name = 'tampen_normalized_04.vds'
ASSERT VALUE first_samples = -6719.326 WHERE copy_name = 'tampen_normalized_04.vds'
ASSERT VALUE last_samples = 10396.504 WHERE copy_name = 'tampen_normalized_04.vds'
ASSERT VALUE traces = 1440 WHERE copy_name = 'tampen_normalized_lossless.vds'
ASSERT VALUE inlines = 40 WHERE copy_name = 'tampen_normalized_lossless.vds'
ASSERT VALUE crosslines = 36 WHERE copy_name = 'tampen_normalized_lossless.vds'
ASSERT VALUE first_samples = -4709.455 WHERE copy_name = 'tampen_normalized_lossless.vds'
ASSERT VALUE last_samples = 6096.694 WHERE copy_name = 'tampen_normalized_lossless.vds'
ASSERT VALUE traces = 1440 WHERE copy_name = 'tampen_wavelet_01.vds'
ASSERT VALUE inlines = 40 WHERE copy_name = 'tampen_wavelet_01.vds'
ASSERT VALUE crosslines = 36 WHERE copy_name = 'tampen_wavelet_01.vds'
ASSERT VALUE first_samples = -4711.668 WHERE copy_name = 'tampen_wavelet_01.vds'
ASSERT VALUE last_samples = 6090.489 WHERE copy_name = 'tampen_wavelet_01.vds'
ASSERT VALUE traces = 1440 WHERE copy_name = 'tampen_wavelet_04.vds'
ASSERT VALUE inlines = 40 WHERE copy_name = 'tampen_wavelet_04.vds'
ASSERT VALUE crosslines = 36 WHERE copy_name = 'tampen_wavelet_04.vds'
ASSERT VALUE first_samples = -4738.303 WHERE copy_name = 'tampen_wavelet_04.vds'
ASSERT VALUE last_samples = 6044.547 WHERE copy_name = 'tampen_wavelet_04.vds'
ASSERT VALUE traces = 1440 WHERE copy_name = 'tampen_wavelet_16.vds'
ASSERT VALUE inlines = 40 WHERE copy_name = 'tampen_wavelet_16.vds'
ASSERT VALUE crosslines = 36 WHERE copy_name = 'tampen_wavelet_16.vds'
ASSERT VALUE first_samples = -5077.894 WHERE copy_name = 'tampen_wavelet_16.vds'
ASSERT VALUE last_samples = 7102.664 WHERE copy_name = 'tampen_wavelet_16.vds'
SELECT df_file_name                                                                     AS copy_name,
       COUNT(*)                                                                         AS traces,
       COUNT(DISTINCT "inline")                                                         AS inlines,
       COUNT(DISTINCT crossline)                                                        AS crosslines,
       ROUND(SUM(CAST(samples[1] AS DOUBLE)), 3)                                        AS first_samples,
       ROUND(SUM(CAST(samples[64] AS DOUBLE)), 3)                                       AS last_samples
FROM {{zone_name}}.tolerance_ladder.traces
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 7. INTEGERS, WITH A LOSSLESS WAVELET AND WITHOUT
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE compared = 92160
ASSERT VALUE differing = 0
ASSERT VALUE lowest = 300
ASSERT VALUE highest = 587
ASSERT VALUE total = 40904320
SELECT COUNT(*)                                                                         AS compared,
       COUNT(*) FILTER (WHERE w.amplitude IS DISTINCT FROM r.amplitude)                 AS differing,
       CAST(MIN(w.amplitude) AS BIGINT)                                                 AS lowest,
       CAST(MAX(w.amplitude) AS BIGINT)                                                 AS highest,
       CAST(SUM(CAST(w.amplitude AS DOUBLE)) AS BIGINT)                                 AS total
FROM {{zone_name}}.tolerance_ladder.fold w
JOIN {{zone_name}}.tolerance_ladder.fold r
  ON r."inline" = w."inline"
 AND r.crossline = w.crossline
 AND r.sample_index = w.sample_index
 AND r.df_file_name = 'tampen_fold_zip.vds'
WHERE w.df_file_name = 'tampen_fold_lossless.vds';


-- ============================================================================
-- 8. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.tolerance_ladder.trace_fidelity
SELECT c.df_file_name                                                                   AS copy_name,
       CAST(c."inline" AS BIGINT)                                                       AS il,
       CAST(c.crossline AS BIGINT)                                                      AS xl,
       COUNT(*)                                                                         AS samples,
       MAX(ABS(CAST(c.amplitude AS DOUBLE) - CAST(r.amplitude AS DOUBLE)))              AS worst,
       SUM(POWER(CAST(c.amplitude AS DOUBLE) - CAST(r.amplitude AS DOUBLE), 2))         AS squares
FROM {{zone_name}}.tolerance_ladder.cube c
JOIN {{zone_name}}.tolerance_ladder.cube r
  ON r."inline" = c."inline"
 AND r.crossline = c.crossline
 AND r.sample_index = c.sample_index
 AND r.df_file_name = 'tampen_none.vds'
WHERE c.df_file_name LIKE 'tampen_wavelet%'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.tolerance_ladder.trace_fidelity t
      WHERE t.copy_name = c.df_file_name
  )
GROUP BY c.df_file_name, c."inline", c.crossline;


-- ============================================================================
-- 9. LOADER: THE SAME RUN AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.tolerance_ladder.trace_fidelity
SELECT c.df_file_name                                                                   AS copy_name,
       CAST(c."inline" AS BIGINT)                                                       AS il,
       CAST(c.crossline AS BIGINT)                                                      AS xl,
       COUNT(*)                                                                         AS samples,
       MAX(ABS(CAST(c.amplitude AS DOUBLE) - CAST(r.amplitude AS DOUBLE)))              AS worst,
       SUM(POWER(CAST(c.amplitude AS DOUBLE) - CAST(r.amplitude AS DOUBLE), 2))         AS squares
FROM {{zone_name}}.tolerance_ladder.cube c
JOIN {{zone_name}}.tolerance_ladder.cube r
  ON r."inline" = c."inline"
 AND r.crossline = c.crossline
 AND r.sample_index = c.sample_index
 AND r.df_file_name = 'tampen_none.vds'
WHERE c.df_file_name LIKE 'tampen_wavelet%'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.tolerance_ladder.trace_fidelity t
      WHERE t.copy_name = c.df_file_name
  )
GROUP BY c.df_file_name, c."inline", c.crossline;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE rows_kept = 4320
ASSERT VALUE copies = 3
ASSERT VALUE samples = 276480
ASSERT VALUE worst = 9.6115
ASSERT VALUE rms_of_16 = 1.63986
ASSERT VALUE traces_beyond_1 = 1
SELECT COUNT(*)                                                                         AS rows_kept,
       COUNT(DISTINCT copy_name)                                                        AS copies,
       CAST(SUM(samples) AS BIGINT)                                                     AS samples,
       ROUND(MAX(worst), 4)                                                             AS worst,
       ROUND(SQRT(SUM(CASE WHEN copy_name = 'tampen_wavelet_16.vds' THEN squares END)
                  / SUM(CASE WHEN copy_name = 'tampen_wavelet_16.vds' THEN samples END)), 5) AS rms_of_16,
       COUNT(*) FILTER (WHERE copy_name = 'tampen_wavelet_01.vds' AND worst > 0.784314) AS traces_beyond_1
FROM {{zone_name}}.tolerance_ladder.trace_fidelity;
