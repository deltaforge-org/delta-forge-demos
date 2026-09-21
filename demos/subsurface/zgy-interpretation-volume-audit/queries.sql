-- ============================================================================
-- Interpretation Volume Audit: ZGY Bricked Seismic - Verification
-- ============================================================================
-- Two ZGY copies of one cube, 40 x 30 x 70 in 32-sample bricks:
--
--   int16     quantised to a (-8, 8) coding range, 512 KB
--   float32   the master, 1 MB
--
-- Four properties of ZGY decide whether a reader gets it right, and all four
-- are asserted here:
--
--   1. The brick lookup table runs coarsest level of detail first, and inside
--      a brick K varies fastest. Either mistake reads a cube of the right
--      shape and the wrong values.
--   2. A lookup entry is a status as well as an address: 0x80 marks a
--      constant brick whose value sits in the entry itself, and 0 a brick
--      that was never written.
--   3. A never-written brick reads as whatever storage zero scales to, which
--      on an int16 file is 0.000122 and not 0.
--   4. An integral copy is only as good as its coding range. Amplitudes
--      beyond it clip, and a bright spot is exactly where they are.
--
-- Every expected value was computed by compute_proofs.py, a second ZGY
-- decoder that parses the bytes on disk rather than the engine.
-- ============================================================================


-- ============================================================================
-- 1. WHAT DISCOVER DECIDED
-- ============================================================================

DISCOVER {{zone_name}}.seismic_interpretation.volumes
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true)
    PRINT;


-- ============================================================================
-- 2. THE GEOMETRY OF BOTH COPIES
-- ============================================================================
-- 1200 traces of 70 samples each, inline 1000 to 1039 and crossline 2000 to
-- 2029. The copies agree on every trace's coordinate, which comes from the
-- four control points in the info header, read 9 bytes into the file because
-- the offset header still takes one byte on disk.

ASSERT ROW_COUNT = 2
ASSERT VALUE traces = 1200 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE traces = 1200 WHERE df_file_name = '2026-09-01_hild_west_fullstack_float32.zgy'
ASSERT VALUE samples_per_trace = 70 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE first_inline = 1000 WHERE df_file_name = '2026-09-01_hild_west_fullstack_float32.zgy'
ASSERT VALUE last_inline = 1039 WHERE df_file_name = '2026-09-01_hild_west_fullstack_float32.zgy'
ASSERT VALUE first_crossline = 2000 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE last_crossline = 2029 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
SELECT df_file_name,
       COUNT(*)            AS traces,
       MIN(sample_count)   AS samples_per_trace,
       MIN("inline")       AS first_inline,
       MAX("inline")       AS last_inline,
       MIN(crossline)      AS first_crossline,
       MAX(crossline)      AS last_crossline
FROM {{zone_name}}.seismic_interpretation.volumes
GROUP BY df_file_name
ORDER BY df_file_name;


ASSERT ROW_COUNT = 4
ASSERT VALUE x = 455000 WHERE "inline" = 1000 AND crossline = 2000
ASSERT VALUE y = 6790000 WHERE "inline" = 1000 AND crossline = 2000
ASSERT VALUE x = 455422.19 WHERE "inline" = 1039 AND crossline = 2000
ASSERT VALUE y = 6789756.25 WHERE "inline" = 1039 AND crossline = 2000
ASSERT VALUE x = 455362.5 WHERE "inline" = 1000 AND crossline = 2029
ASSERT VALUE y = 6790627.87 WHERE "inline" = 1000 AND crossline = 2029
ASSERT VALUE x = 455784.69 WHERE "inline" = 1039 AND crossline = 2029
ASSERT VALUE y = 6790384.12 WHERE "inline" = 1039 AND crossline = 2029
SELECT "inline",
       crossline,
       ROUND(x, 2) AS x,
       ROUND(y, 2) AS y
FROM {{zone_name}}.seismic_interpretation.volumes
WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
  AND "inline" IN (1000, 1039)
  AND crossline IN (2000, 2029)
ORDER BY crossline, "inline";


-- ============================================================================
-- 3. A MUTED BRICK AND A BRICK NEVER WRITTEN
-- ============================================================================
-- The water column above the east block, inlines 1032 to 1039 above 1628 ms,
-- is one constant brick carried entirely in its lookup entry. The deepest
-- corner of the east block, below 1756 ms, was never written at all. In the
-- float master both read as 0. In the int16 copy both read as 0.000122,
-- because a symmetric (-8, 8) range has no code for exactly zero: storage
-- zero scales to 16 / 65535 / 2 above it. Across the whole int16 copy not
-- one sample is exactly zero, and 9121 read 0.000122: the 9120 in those two
-- bricks and one live amplitude that quantised to storage zero.

ASSERT ROW_COUNT = 2
ASSERT VALUE water_column_samples = 7680 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE never_written_samples = 1440 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE water_column_value = 0.000122 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE never_written_value = 0.000122 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE water_column_value = 0 WHERE df_file_name = '2026-09-01_hild_west_fullstack_float32.zgy'
ASSERT VALUE never_written_value = 0 WHERE df_file_name = '2026-09-01_hild_west_fullstack_float32.zgy'
ASSERT VALUE at_0_000122 = 9121 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE exactly_zero = 0 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE at_0_000122 = 0 WHERE df_file_name = '2026-09-01_hild_west_fullstack_float32.zgy'
ASSERT VALUE exactly_zero = 9120 WHERE df_file_name = '2026-09-01_hild_west_fullstack_float32.zgy'
SELECT df_file_name,
       COUNT(*) FILTER (WHERE "inline" >= 1032 AND z < 1628)                          AS water_column_samples,
       COUNT(*) FILTER (WHERE "inline" >= 1032 AND z >= 1756)                         AS never_written_samples,
       ROUND(MAX(CASE WHEN "inline" >= 1032 AND z < 1628
                      THEN CAST(amplitude AS DOUBLE) END), 6)                         AS water_column_value,
       ROUND(MAX(CASE WHEN "inline" >= 1032 AND z >= 1756
                      THEN CAST(amplitude AS DOUBLE) END), 6)                         AS never_written_value,
       COUNT(*) FILTER (WHERE ROUND(CAST(amplitude AS DOUBLE), 6) = 0.000122)         AS at_0_000122,
       COUNT(*) FILTER (WHERE CAST(amplitude AS DOUBLE) = 0)                          AS exactly_zero
FROM {{zone_name}}.seismic_interpretation.samples
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 4. WHAT THE CODING RANGE COST
-- ============================================================================
-- The master's amplitudes run from -10.719 to 10.973. The int16 copy can
-- only hold -8 to 8: 2744 of its samples sit on the limit, 1648 at +8 and
-- 1096 at -8. Everywhere else the copy is exact to half a quantisation step.

ASSERT ROW_COUNT = 2
ASSERT VALUE min_amplitude = -10.719 WHERE df_file_name = '2026-09-01_hild_west_fullstack_float32.zgy'
ASSERT VALUE max_amplitude = 10.973 WHERE df_file_name = '2026-09-01_hild_west_fullstack_float32.zgy'
ASSERT VALUE min_amplitude = -8 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE max_amplitude = 8 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE at_plus_8 = 1648 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE at_minus_8 = 1096 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE beyond_8 = 2743 WHERE df_file_name = '2026-09-01_hild_west_fullstack_float32.zgy'
ASSERT VALUE samples = 84000 WHERE df_file_name = '2026-09-01_hild_west_fullstack_float32.zgy'
SELECT df_file_name,
       COUNT(*)                                                          AS samples,
       ROUND(MIN(CAST(amplitude AS DOUBLE)), 3)                          AS min_amplitude,
       ROUND(MAX(CAST(amplitude AS DOUBLE)), 3)                          AS max_amplitude,
       COUNT(*) FILTER (WHERE CAST(amplitude AS DOUBLE) = 8)             AS at_plus_8,
       COUNT(*) FILTER (WHERE CAST(amplitude AS DOUBLE) = -8)            AS at_minus_8,
       COUNT(*) FILTER (WHERE ABS(CAST(amplitude AS DOUBLE)) > 8)        AS beyond_8
FROM {{zone_name}}.seismic_interpretation.samples
GROUP BY df_file_name
ORDER BY df_file_name;


-- Sample for sample, the two copies side by side. Of the 74880 live samples
-- (outside the muted and never-written bricks), 72137 are inside the coding
-- range and none of those differs by more than half a step, 0.000122. The
-- other 2743 are clipped, by up to 2.973.

ASSERT ROW_COUNT = 1
ASSERT VALUE live_samples = 74880
ASSERT VALUE in_range = 72137
ASSERT VALUE in_range_beyond_half_step = 0
ASSERT VALUE clipped = 2743
ASSERT VALUE worst_clip = 2.973
WITH q AS (
    SELECT "inline", crossline, z, CAST(amplitude AS DOUBLE) AS a
    FROM {{zone_name}}.seismic_interpretation.samples
    WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
),
f AS (
    SELECT "inline", crossline, z, CAST(amplitude AS DOUBLE) AS a
    FROM {{zone_name}}.seismic_interpretation.samples
    WHERE df_file_name = '2026-09-01_hild_west_fullstack_float32.zgy'
)
SELECT COUNT(*)                                                              AS live_samples,
       COUNT(*) FILTER (WHERE ABS(f.a) <= 8)                                 AS in_range,
       COUNT(*) FILTER (WHERE ABS(f.a) <= 8 AND ABS(q.a - f.a) > 0.000123)   AS in_range_beyond_half_step,
       COUNT(*) FILTER (WHERE ABS(f.a) > 8)                                  AS clipped,
       ROUND(MAX(ABS(q.a - f.a)), 3)                                         AS worst_clip
FROM q
JOIN f ON f."inline" = q."inline" AND f.crossline = q.crossline AND f.z = q.z
WHERE NOT (q."inline" >= 1032 AND (q.z < 1628 OR q.z >= 1756));


-- ============================================================================
-- 5. THE PYRAMID
-- ============================================================================
-- Level of detail 1 is its own set of bricks, found at lookup entry 1 because
-- the table runs coarsest level first: 300 traces of 35 samples, inline and
-- crossline stepping by 2, samples every 8 ms. These files decimate by taking
-- every second sample, so each level-1 sample equals the full-resolution
-- sample at the same inline, crossline and time, in both copies, all 21000.

ASSERT ROW_COUNT = 2
ASSERT VALUE traces = 300 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE samples = 10500 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE last_inline = 1038 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE last_crossline = 2028 WHERE df_file_name = '2026-09-01_hild_west_fullstack_float32.zgy'
ASSERT VALUE last_z = 1772 WHERE df_file_name = '2026-09-01_hild_west_fullstack_float32.zgy'
ASSERT VALUE matched = 10500 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE matched = 10500 WHERE df_file_name = '2026-09-01_hild_west_fullstack_float32.zgy'
ASSERT VALUE mismatched = 0 WHERE df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
ASSERT VALUE mismatched = 0 WHERE df_file_name = '2026-09-01_hild_west_fullstack_float32.zgy'
SELECT o.df_file_name,
       COUNT(DISTINCT o."inline" * 10000 + o.crossline)                AS traces,
       COUNT(*)                                                        AS samples,
       MAX(o."inline")                                                 AS last_inline,
       MAX(o.crossline)                                                AS last_crossline,
       MAX(o.z)                                                        AS last_z,
       COUNT(s.amplitude)                                              AS matched,
       COUNT(*) FILTER (WHERE s.amplitude IS DISTINCT FROM o.amplitude) AS mismatched
FROM {{zone_name}}.seismic_interpretation.overview o
LEFT JOIN {{zone_name}}.seismic_interpretation.samples s
  ON s.df_file_name = o.df_file_name
 AND s."inline" = o."inline"
 AND s.crossline = o.crossline
 AND s.z = o.z
GROUP BY o.df_file_name
ORDER BY o.df_file_name;


-- ============================================================================
-- 6. SUMMARISE THE INT16 COPY INTO TRACE ATTRIBUTES
-- ============================================================================

INSERT INTO {{zone_name}}.seismic_interpretation.trace_attributes
SELECT 'int16'                                                        AS volume_copy,
       s.df_file_name                                                 AS source_file,
       s."inline"                                                     AS inline_no,
       s.crossline                                                    AS crossline_no,
       MIN(s.x)                                                       AS x,
       MIN(s.y)                                                       AS y,
       SQRT(AVG(CAST(s.amplitude AS DOUBLE) * CAST(s.amplitude AS DOUBLE))) AS rms_amplitude,
       MAX(ABS(CAST(s.amplitude AS DOUBLE)))                          AS peak_amplitude,
       COUNT(*) FILTER (WHERE ABS(CAST(s.amplitude AS DOUBLE)) >= 8)  AS samples_at_limit
FROM {{zone_name}}.seismic_interpretation.samples s
WHERE s.df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.seismic_interpretation.trace_attributes t
      WHERE t.source_file = s.df_file_name
  )
GROUP BY s.df_file_name, s."inline", s.crossline;


-- ============================================================================
-- 7. THE INT16 COPY LANDED
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE traces = 1200
ASSERT VALUE samples_at_limit = 2744
SELECT COUNT(*)               AS traces,
       SUM(samples_at_limit)  AS samples_at_limit
FROM {{zone_name}}.seismic_interpretation.trace_attributes;


-- ============================================================================
-- 8. THE SAME SUMMARY AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.seismic_interpretation.trace_attributes
SELECT 'int16'                                                        AS volume_copy,
       s.df_file_name                                                 AS source_file,
       s."inline"                                                     AS inline_no,
       s.crossline                                                    AS crossline_no,
       MIN(s.x)                                                       AS x,
       MIN(s.y)                                                       AS y,
       SQRT(AVG(CAST(s.amplitude AS DOUBLE) * CAST(s.amplitude AS DOUBLE))) AS rms_amplitude,
       MAX(ABS(CAST(s.amplitude AS DOUBLE)))                          AS peak_amplitude,
       COUNT(*) FILTER (WHERE ABS(CAST(s.amplitude AS DOUBLE)) >= 8)  AS samples_at_limit
FROM {{zone_name}}.seismic_interpretation.samples s
WHERE s.df_file_name = '2026-09-01_hild_west_fullstack_int16.zgy'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.seismic_interpretation.trace_attributes t
      WHERE t.source_file = s.df_file_name
  )
GROUP BY s.df_file_name, s."inline", s.crossline;


-- ============================================================================
-- 9. THE RE-RUN ADDED NOTHING
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE traces = 1200
SELECT COUNT(*) AS traces
FROM {{zone_name}}.seismic_interpretation.trace_attributes;


-- ============================================================================
-- 10. SUMMARISE THE FLOAT32 MASTER
-- ============================================================================

INSERT INTO {{zone_name}}.seismic_interpretation.trace_attributes
SELECT 'float32'                                                      AS volume_copy,
       s.df_file_name                                                 AS source_file,
       s."inline"                                                     AS inline_no,
       s.crossline                                                    AS crossline_no,
       MIN(s.x)                                                       AS x,
       MIN(s.y)                                                       AS y,
       SQRT(AVG(CAST(s.amplitude AS DOUBLE) * CAST(s.amplitude AS DOUBLE))) AS rms_amplitude,
       MAX(ABS(CAST(s.amplitude AS DOUBLE)))                          AS peak_amplitude,
       COUNT(*) FILTER (WHERE ABS(CAST(s.amplitude AS DOUBLE)) >= 8)  AS samples_at_limit
FROM {{zone_name}}.seismic_interpretation.samples s
WHERE s.df_file_name = '2026-09-01_hild_west_fullstack_float32.zgy'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.seismic_interpretation.trace_attributes t
      WHERE t.source_file = s.df_file_name
  )
GROUP BY s.df_file_name, s."inline", s.crossline;


-- ============================================================================
-- 11. THE BRIGHT SPOT MOVED
-- ============================================================================
-- The brightest trace by RMS amplitude, per copy. In the master it is inline
-- 1024, crossline 2014, over the structural high. In the int16 copy it is
-- 1025 / 2016, because the brightest amplitudes are exactly the ones the
-- coding range clipped. An amplitude map made from the int16 copy would put
-- the anomaly in the wrong bin.

ASSERT ROW_COUNT = 2
ASSERT VALUE inline_no = 1024 WHERE volume_copy = 'float32'
ASSERT VALUE crossline_no = 2014 WHERE volume_copy = 'float32'
ASSERT VALUE rms_amplitude = 5.275 WHERE volume_copy = 'float32'
ASSERT VALUE inline_no = 1025 WHERE volume_copy = 'int16'
ASSERT VALUE crossline_no = 2016 WHERE volume_copy = 'int16'
ASSERT VALUE rms_amplitude = 4.955 WHERE volume_copy = 'int16'
WITH ranked AS (
    SELECT volume_copy,
           inline_no,
           crossline_no,
           rms_amplitude,
           ROW_NUMBER() OVER (PARTITION BY volume_copy ORDER BY rms_amplitude DESC) AS rank_in_copy
    FROM {{zone_name}}.seismic_interpretation.trace_attributes
)
SELECT volume_copy,
       inline_no,
       crossline_no,
       ROUND(rms_amplitude, 3) AS rms_amplitude
FROM ranked
WHERE rank_in_copy = 1
ORDER BY volume_copy;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================
-- The audit as it would be signed off: per copy, the traces, the mean RMS,
-- the peak and the samples at the int16 limit, and how many traces of the
-- int16 copy have an RMS more than 0.01 away from the master's. 421 of 1200
-- do, by up to 0.435. The int16 copy is fine for structural interpretation
-- and must not be used for amplitude work.

ASSERT ROW_COUNT = 2
ASSERT VALUE traces = 1200 WHERE volume_copy = 'int16'
ASSERT VALUE traces = 1200 WHERE volume_copy = 'float32'
ASSERT VALUE mean_rms = 3.713 WHERE volume_copy = 'int16'
ASSERT VALUE mean_rms = 3.77 WHERE volume_copy = 'float32'
ASSERT VALUE peak = 8 WHERE volume_copy = 'int16'
ASSERT VALUE peak = 10.973 WHERE volume_copy = 'float32'
ASSERT VALUE samples_at_limit = 2744 WHERE volume_copy = 'int16'
ASSERT VALUE samples_at_limit = 2743 WHERE volume_copy = 'float32'
ASSERT VALUE traces_off_master = 421 WHERE volume_copy = 'int16'
ASSERT VALUE traces_off_master = 0 WHERE volume_copy = 'float32'
ASSERT VALUE worst_rms_error = 0.435 WHERE volume_copy = 'int16'
SELECT t.volume_copy,
       COUNT(*)                                                           AS traces,
       ROUND(AVG(t.rms_amplitude), 3)                                     AS mean_rms,
       ROUND(MAX(t.peak_amplitude), 3)                                    AS peak,
       SUM(t.samples_at_limit)                                            AS samples_at_limit,
       COUNT(*) FILTER (WHERE ABS(t.rms_amplitude - m.rms_amplitude) > 0.01) AS traces_off_master,
       ROUND(MAX(ABS(t.rms_amplitude - m.rms_amplitude)), 3)              AS worst_rms_error
FROM {{zone_name}}.seismic_interpretation.trace_attributes t
JOIN {{zone_name}}.seismic_interpretation.trace_attributes m
  ON m.inline_no = t.inline_no
 AND m.crossline_no = t.crossline_no
 AND m.volume_copy = 'float32'
GROUP BY t.volume_copy
ORDER BY t.volume_copy;
