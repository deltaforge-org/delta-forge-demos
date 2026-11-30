-- ============================================================================
-- Seismic Attribute Channel QC - Verification
-- ============================================================================
-- One VDS of three channels and one of four axes.
--
-- Every expected value was computed by OpenVDS and DuckDB from the files this
-- demo ships (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. THE AMPLITUDES
-- ============================================================================
-- Channel 0. 36000 samples, of which 2400 are the channel's no-value over the
-- 48 traces under the platform.

ASSERT ROW_COUNT = 1
ASSERT VALUE samples = 36000
ASSERT VALUE live = 33600
ASSERT VALUE lowest = -39.991
ASSERT VALUE highest = 36.103
ASSERT VALUE energy = 586534.48
ASSERT VALUE first_ms = 1600
ASSERT VALUE last_ms = 1796
SELECT COUNT(*)                                          AS samples,
       COUNT(amplitude)                                  AS live,
       ROUND(MIN(CAST(amplitude AS DOUBLE)), 3)          AS lowest,
       ROUND(MAX(CAST(amplitude AS DOUBLE)), 3)          AS highest,
       ROUND(SUM(ABS(CAST(amplitude AS DOUBLE))), 2)     AS energy,
       MIN(z)                                            AS first_ms,
       MAX(z)                                            AS last_ms
FROM {{zone_name}}.attribute_qc.amplitudes;


-- ============================================================================
-- 2. THE FOLD
-- ============================================================================
-- Channel 1, over the same geometry and in eight bits. It has no no-value, so
-- every sample is a number and the hole is zeros.

ASSERT ROW_COUNT = 1
ASSERT VALUE samples = 36000
ASSERT VALUE live = 36000
ASSERT VALUE lowest = 0
ASSERT VALUE highest = 25
ASSERT VALUE total = 625150
SELECT COUNT(*)                          AS samples,
       COUNT(amplitude)                  AS live,
       MIN(amplitude)                    AS lowest,
       MAX(amplitude)                    AS highest,
       SUM(CAST(amplitude AS DOUBLE))    AS total
FROM {{zone_name}}.attribute_qc.fold;


-- ============================================================================
-- 3. THE FLAG
-- ============================================================================
-- Channel 2 has one value for each trace. 48 of 720 are not live, in a
-- rectangle of six inlines by eight crosslines.

ASSERT ROW_COUNT = 2
ASSERT VALUE traces = 48 WHERE live = 0
ASSERT VALUE first_inline = 1110 WHERE live = 0
ASSERT VALUE last_inline = 1115 WHERE live = 0
ASSERT VALUE first_crossline = 2024 WHERE live = 0
ASSERT VALUE last_crossline = 2038 WHERE live = 0
ASSERT VALUE traces = 672 WHERE live = 1
SELECT samples[1]        AS live,
       COUNT(*)          AS traces,
       MIN("inline")     AS first_inline,
       MAX("inline")     AS last_inline,
       MIN(crossline)    AS first_crossline,
       MAX(crossline)    AS last_crossline
FROM {{zone_name}}.attribute_qc.live_flags
GROUP BY samples[1]
ORDER BY live;


-- ============================================================================
-- 4. DO THE CHANNELS TELL ONE STORY
-- ============================================================================
-- Where the flag is 0 there is no amplitude and no fold, at any sample of any
-- trace. Where it is 1 there are 33600 amplitudes and all the fold there is.

ASSERT ROW_COUNT = 2
ASSERT VALUE fold_sum = 0 WHERE live = 0
ASSERT VALUE amplitudes = 0 WHERE live = 0
ASSERT VALUE fold_sum = 625150 WHERE live = 1
ASSERT VALUE amplitudes = 33600 WHERE live = 1
WITH per_trace AS (
    SELECT a."inline", a.crossline,
           COUNT(a.amplitude)                   AS amplitudes,
           SUM(CAST(f.amplitude AS DOUBLE))     AS fold_sum
    FROM {{zone_name}}.attribute_qc.amplitudes a
    JOIN {{zone_name}}.attribute_qc.fold f
      ON f."inline" = a."inline"
     AND f.crossline = a.crossline
     AND f.sample_index = a.sample_index
    GROUP BY a."inline", a.crossline
)
SELECT l.samples[1]        AS live,
       SUM(p.fold_sum)     AS fold_sum,
       SUM(p.amplitudes)   AS amplitudes
FROM {{zone_name}}.attribute_qc.live_flags l
JOIN per_trace p
  ON p."inline" = l."inline"
 AND p.crossline = l.crossline
GROUP BY l.samples[1]
ORDER BY live;


-- ============================================================================
-- 5. PROBES
-- ============================================================================
-- Inline 1105, crossline 2014, at four depths in both channels. The fold goes
-- up by one half way down, where the outer offsets come in.

ASSERT ROW_COUNT = 4
ASSERT VALUE amplitude = -30.051 WHERE sample_index = 0
ASSERT VALUE fold = 24 WHERE sample_index = 0
ASSERT VALUE amplitude = -24.286 WHERE sample_index = 24
ASSERT VALUE fold = 24 WHERE sample_index = 24
ASSERT VALUE amplitude = -20.378 WHERE sample_index = 25
ASSERT VALUE fold = 25 WHERE sample_index = 25
ASSERT VALUE amplitude = -16.25 WHERE sample_index = 49
ASSERT VALUE fold = 25 WHERE sample_index = 49
SELECT a.sample_index,
       ROUND(CAST(a.amplitude AS DOUBLE), 3)  AS amplitude,
       f.amplitude                            AS fold
FROM {{zone_name}}.attribute_qc.amplitudes a
JOIN {{zone_name}}.attribute_qc.fold f
  ON f."inline" = a."inline"
 AND f.crossline = a.crossline
 AND f.sample_index = a.sample_index
WHERE a."inline" = 1105
  AND a.crossline = 2014
  AND a.sample_index IN (0, 24, 25, 49)
ORDER BY a.sample_index;


-- ============================================================================
-- 6. THE GATHERS
-- ============================================================================
-- Four axes: ten inlines by eight crosslines by four offsets of forty samples.
-- A VDS may have up to six, so those beyond the lines are numbered: axis_1 is
-- the offset here.

ASSERT ROW_COUNT = 4
ASSERT VALUE samples = 3200 WHERE offset_m = 200
ASSERT VALUE rms = 21.5271 WHERE offset_m = 200
ASSERT VALUE highest = 30 WHERE offset_m = 200
ASSERT VALUE rms = 18.73 WHERE offset_m = 500
ASSERT VALUE rms = 15.9701 WHERE offset_m = 800
ASSERT VALUE samples = 3200 WHERE offset_m = 1100
ASSERT VALUE rms = 13.3183 WHERE offset_m = 1100
ASSERT VALUE highest = 19.2 WHERE offset_m = 1100
SELECT axis_1                                                                          AS offset_m,
       COUNT(*)                                                                        AS samples,
       ROUND(SQRT(AVG(CAST(amplitude AS DOUBLE) * CAST(amplitude AS DOUBLE))), 4)      AS rms,
       ROUND(MAX(CAST(amplitude AS DOUBLE)), 3)                                        AS highest
FROM {{zone_name}}.attribute_qc.gathers
GROUP BY axis_1
ORDER BY axis_1;


-- ============================================================================
-- 7. ONE GATHER
-- ============================================================================
-- Inline 1104, crossline 2006, sample 20: the event is moving out and losing
-- amplitude with offset, which is what a gather is for.

ASSERT ROW_COUNT = 4
ASSERT RESULT SET INCLUDES (200, 29.585), (500, 23.579), (800, 16.424), (1100, 9.277)
ASSERT VALUE amplitude = 29.585 WHERE offset_m = 200
ASSERT VALUE amplitude = 23.579 WHERE offset_m = 500
ASSERT VALUE amplitude = 16.424 WHERE offset_m = 800
ASSERT VALUE amplitude = 9.277 WHERE offset_m = 1100
SELECT axis_1                                AS offset_m,
       ROUND(CAST(amplitude AS DOUBLE), 3)  AS amplitude
FROM {{zone_name}}.attribute_qc.gathers
WHERE "inline" = 1104
  AND crossline = 2006
  AND sample_index = 20
ORDER BY axis_1;


-- ============================================================================
-- 8. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.attribute_qc.trace_qc
SELECT a.df_file_name                                  AS source_file,
       CAST(a."inline" AS BIGINT)                      AS inline_no,
       CAST(a.crossline AS BIGINT)                     AS crossline_no,
       COUNT(a.amplitude)                              AS live_samples,
       ROUND(AVG(CAST(f.amplitude AS DOUBLE)), 4)      AS mean_fold,
       COUNT(a.amplitude) > 0                          AS is_live
FROM {{zone_name}}.attribute_qc.amplitudes a
JOIN {{zone_name}}.attribute_qc.fold f
  ON f."inline" = a."inline"
 AND f.crossline = a.crossline
 AND f.sample_index = a.sample_index
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.attribute_qc.trace_qc q
    WHERE q.source_file = a.df_file_name
)
GROUP BY a.df_file_name, a."inline", a.crossline;


-- ============================================================================
-- 9. LOADER: THE SAME STACK AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.attribute_qc.trace_qc
SELECT a.df_file_name                                  AS source_file,
       CAST(a."inline" AS BIGINT)                      AS inline_no,
       CAST(a.crossline AS BIGINT)                     AS crossline_no,
       COUNT(a.amplitude)                              AS live_samples,
       ROUND(AVG(CAST(f.amplitude AS DOUBLE)), 4)      AS mean_fold,
       COUNT(a.amplitude) > 0                          AS is_live
FROM {{zone_name}}.attribute_qc.amplitudes a
JOIN {{zone_name}}.attribute_qc.fold f
  ON f."inline" = a."inline"
 AND f.crossline = a.crossline
 AND f.sample_index = a.sample_index
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.attribute_qc.trace_qc q
    WHERE q.source_file = a.df_file_name
)
GROUP BY a.df_file_name, a."inline", a.crossline;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE traces = 720
ASSERT VALUE live = 672
ASSERT VALUE hole = 48
ASSERT VALUE live_samples = 33600
ASSERT VALUE mean_fold = 18.6057
ASSERT VALUE fold_in_hole = 0
SELECT COUNT(*)                                                       AS traces,
       COUNT(*) FILTER (WHERE is_live)                                AS live,
       COUNT(*) FILTER (WHERE NOT is_live)                            AS hole,
       SUM(live_samples)                                              AS live_samples,
       ROUND(AVG(CASE WHEN is_live THEN mean_fold END), 4)            AS mean_fold,
       MAX(CASE WHEN NOT is_live THEN mean_fold END)                  AS fold_in_hole
FROM {{zone_name}}.attribute_qc.trace_qc;
