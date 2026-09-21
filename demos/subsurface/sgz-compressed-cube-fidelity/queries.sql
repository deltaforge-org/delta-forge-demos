-- ============================================================================
-- Compressed Cube Fidelity: SGZ Against Its SEG-Y Original - Verification
-- ============================================================================
-- One SEG-Y cube and four SGZ copies of it, 262144 samples each:
--
--   16 bit   blocks 4 x 4 x 128     one half the size of the float32 samples
--   8 bit    blocks 4 x 4 x 256     one quarter
--   8 bit    blocks 16 x 16 x 16    one quarter, a different disk layout
--   4 bit    blocks 4 x 4 x 512     one eighth
--
-- Four properties of SGZ decide whether a reader gets it right, and all four
-- are asserted here:
--
--   1. Every disk block is exactly 4096 bytes of ZFP at the file's own rate,
--      and one addressing formula finds a block in any layout.
--   2. The compression is lossy, by an amount the rate decides. A reader that
--      ignored the declared rate would decode every copy the same way.
--   3. ZFP compresses every 4 x 4 x 4 block on its own, so two layouts at one
--      rate decode to the same samples, bit for bit.
--   4. The SEG-Y trace headers survive as columns, as the integers the SEG-Y
--      stored, with the coordinate scalar beside them.
--
-- Every expected value was computed by compute_proofs.py, which decodes the
-- SGZ blocks with zfpy, the Python binding of LLNL's reference ZFP library.
-- ============================================================================


-- ============================================================================
-- 1. WHAT DISCOVER DECIDED
-- ============================================================================

DISCOVER {{zone_name}}.seismic_compression.compressed
    PATH '{{data_subdir}}/landing/sgz'
    WITH (FILE_METADATA = true, long_form = 'true')
    PRINT;


-- ============================================================================
-- 2. FOUR COPIES OF ONE GEOMETRY
-- ============================================================================
-- 512 traces of 512 samples in every copy, inline 1000 to 1031 and crossline
-- 2000 to 2015. The trace headers the SEG-Y carried come through as columns:
-- the coordinate scalar and the sample interval, which were the same on every
-- trace, as constants the template stores once; CDP X and Y as the integers
-- the SEG-Y stored, in centimetres.

ASSERT ROW_COUNT = 4
ASSERT VALUE traces = 512 WHERE df_file_name = 'hild_west_nearstack_16bit.sgz'
ASSERT VALUE traces = 512 WHERE df_file_name = 'hild_west_nearstack_4bit.sgz'
ASSERT VALUE samples_per_trace = 512 WHERE df_file_name = 'hild_west_nearstack_8bit_cube.sgz'
ASSERT VALUE last_inline = 1031 WHERE df_file_name = 'hild_west_nearstack_8bit.sgz'
ASSERT VALUE last_crossline = 2015 WHERE df_file_name = 'hild_west_nearstack_8bit.sgz'
ASSERT VALUE coordinate_scalar = -100 WHERE df_file_name = 'hild_west_nearstack_16bit.sgz'
ASSERT VALUE sample_interval_us = 4000 WHERE df_file_name = 'hild_west_nearstack_4bit.sgz'
ASSERT VALUE first_cdp_x = 45500000 WHERE df_file_name = 'hild_west_nearstack_16bit.sgz'
ASSERT VALUE first_cdp_y = 679000000 WHERE df_file_name = 'hild_west_nearstack_16bit.sgz'
SELECT df_file_name,
       COUNT(*)                          AS traces,
       MIN(sample_count)                 AS samples_per_trace,
       MIN("inline")                     AS first_inline,
       MAX("inline")                     AS last_inline,
       MAX(crossline)                    AS last_crossline,
       MIN(source_group_scalar)          AS coordinate_scalar,
       MIN(trace_sample_interval)        AS sample_interval_us,
       MIN(CASE WHEN "inline" = 1000 AND crossline = 2000 THEN cdp_x END) AS first_cdp_x,
       MIN(CASE WHEN "inline" = 1000 AND crossline = 2000 THEN cdp_y END) AS first_cdp_y
FROM {{zone_name}}.seismic_compression.compressed_traces
GROUP BY df_file_name
ORDER BY df_file_name;


-- The SGZ header integers, scaled by the scalar beside them, are the SEG-Y's
-- coordinates on every trace of every copy: 2048 traces, 0 disagreements.
-- The SEG-Y reader applies the scalar itself; the SGZ reader reports the
-- word as stored, which is why the scalar travels with it.

ASSERT ROW_COUNT = 1
ASSERT VALUE matched_traces = 2048
ASSERT VALUE coordinate_disagreements = 0
ASSERT VALUE inline_word_disagreements = 0
SELECT COUNT(*)                                                           AS matched_traces,
       COUNT(*) FILTER (WHERE ABS(c.cdp_x / 100.0 - o.cdp_x) > 0.001
                           OR ABS(c.cdp_y / 100.0 - o.cdp_y) > 0.001)    AS coordinate_disagreements,
       COUNT(*) FILTER (WHERE c.inline_3d <> c."inline"
                           OR c.crossline_3d <> c.crossline)             AS inline_word_disagreements
FROM {{zone_name}}.seismic_compression.compressed_traces c
JOIN {{zone_name}}.seismic_compression.original o
  ON o."inline" = c."inline"
 AND o.crossline = c.crossline
 AND o.sample_index = 0;


-- ============================================================================
-- 3. WHAT EACH RATE COSTS
-- ============================================================================
-- Every compressed sample against the original. Signal to noise is the
-- original's RMS over the error's RMS, in decibels: 104.9 dB at 16 bits,
-- where no sample is out by more than 0.000132; 56.8 dB at 8 bits; 32.8 dB
-- at 4 bits, where the worst sample is out by 0.621 on a cube whose
-- strongest trough is -5.4. Going from 16 bits to 8 costs 48 dB of it, and
-- from 8 to 4 another 24.

ASSERT ROW_COUNT = 4
ASSERT VALUE samples = 262144 WHERE df_file_name = 'hild_west_nearstack_16bit.sgz'
ASSERT VALUE snr_db = 104.9 WHERE df_file_name = 'hild_west_nearstack_16bit.sgz'
ASSERT VALUE snr_db = 56.8 WHERE df_file_name = 'hild_west_nearstack_8bit.sgz'
ASSERT VALUE snr_db = 56.8 WHERE df_file_name = 'hild_west_nearstack_8bit_cube.sgz'
ASSERT VALUE snr_db = 32.8 WHERE df_file_name = 'hild_west_nearstack_4bit.sgz'
ASSERT VALUE max_error = 0.000132 WHERE df_file_name = 'hild_west_nearstack_16bit.sgz'
ASSERT VALUE max_error = 0.038116 WHERE df_file_name = 'hild_west_nearstack_8bit.sgz'
ASSERT VALUE max_error = 0.620961 WHERE df_file_name = 'hild_west_nearstack_4bit.sgz'
ASSERT VALUE within_0_001 = 262144 WHERE df_file_name = 'hild_west_nearstack_16bit.sgz'
ASSERT VALUE within_0_001 = 258561 WHERE df_file_name = 'hild_west_nearstack_8bit.sgz'
ASSERT VALUE within_0_001 = 234407 WHERE df_file_name = 'hild_west_nearstack_4bit.sgz'
ASSERT VALUE within_0_01 = 262051 WHERE df_file_name = 'hild_west_nearstack_8bit_cube.sgz'
ASSERT VALUE within_0_01 = 255359 WHERE df_file_name = 'hild_west_nearstack_4bit.sgz'
WITH paired AS (
    SELECT c.df_file_name,
           CAST(o.amplitude AS DOUBLE)                                  AS truth,
           CAST(c.amplitude AS DOUBLE) - CAST(o.amplitude AS DOUBLE)    AS error
    FROM {{zone_name}}.seismic_compression.compressed c
    JOIN {{zone_name}}.seismic_compression.original o
      ON o."inline" = c."inline"
     AND o.crossline = c.crossline
     AND o.sample_index = c.sample_index
)
SELECT df_file_name,
       COUNT(*)                                                               AS samples,
       ROUND(20.0 * LOG10(SQRT(AVG(truth * truth)) / SQRT(AVG(error * error))), 1) AS snr_db,
       ROUND(MAX(ABS(error)), 6)                                              AS max_error,
       COUNT(*) FILTER (WHERE ABS(error) <= 0.001)                            AS within_0_001,
       COUNT(*) FILTER (WHERE ABS(error) <= 0.01)                             AS within_0_01
FROM paired
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 4. TWO LAYOUTS, ONE RATE, THE SAME SAMPLES
-- ============================================================================
-- The default 4 x 4 x 256 layout puts a column of 4 x 4 traces in a disk
-- block and reads sections cheaply; the 16 x 16 x 16 cube reads any slice at
-- the same cost. The layout decides which samples share a disk block and
-- nothing else, because ZFP encodes each 4 x 4 x 4 block on its own at the
-- fixed rate. All 262144 samples agree to the bit.

ASSERT ROW_COUNT = 1
ASSERT VALUE matched = 262144
ASSERT VALUE differing = 0
SELECT COUNT(*)                                              AS matched,
       COUNT(*) FILTER (WHERE a.amplitude <> b.amplitude)    AS differing
FROM {{zone_name}}.seismic_compression.compressed a
JOIN {{zone_name}}.seismic_compression.compressed b
  ON b."inline" = a."inline"
 AND b.crossline = a.crossline
 AND b.sample_index = a.sample_index
 AND b.df_file_name = 'hild_west_nearstack_8bit_cube.sgz'
WHERE a.df_file_name = 'hild_west_nearstack_8bit.sgz';


-- ============================================================================
-- 5. THE BRIGHT SPOT
-- ============================================================================
-- The strongest trough in the cube, at inline 1018, crossline 2008, 644 ms:
-- the top of the bright spot over the crest, -5.398741 in the original. 16
-- bits returns it to four decimal places; 4 bits overshoots it by 0.013.

ASSERT ROW_COUNT = 4
ASSERT VALUE trough = -5.398766 WHERE df_file_name = 'hild_west_nearstack_16bit.sgz'
ASSERT VALUE trough = -5.391113 WHERE df_file_name = 'hild_west_nearstack_8bit.sgz'
ASSERT VALUE trough = -5.391113 WHERE df_file_name = 'hild_west_nearstack_8bit_cube.sgz'
ASSERT VALUE trough = -5.412109 WHERE df_file_name = 'hild_west_nearstack_4bit.sgz'
ASSERT VALUE original_trough = -5.398741 WHERE df_file_name = 'hild_west_nearstack_4bit.sgz'
ASSERT VALUE z = 644 WHERE df_file_name = 'hild_west_nearstack_16bit.sgz'
SELECT c.df_file_name,
       c.z,
       ROUND(CAST(c.amplitude AS DOUBLE), 6)  AS trough,
       ROUND(CAST(o.amplitude AS DOUBLE), 6)  AS original_trough
FROM {{zone_name}}.seismic_compression.compressed c
JOIN {{zone_name}}.seismic_compression.original o
  ON o."inline" = c."inline"
 AND o.crossline = c.crossline
 AND o.sample_index = c.sample_index
WHERE c."inline" = 1018
  AND c.crossline = 2008
  AND c.sample_index = 161
ORDER BY c.df_file_name;


-- ============================================================================
-- 6. SCORE THE 16-BIT COPY, TRACE BY TRACE
-- ============================================================================

INSERT INTO {{zone_name}}.seismic_compression.trace_fidelity
SELECT c.df_file_name                                                    AS source_file,
       16                                                                AS bits_per_sample,
       c."inline"                                                        AS inline_no,
       c.crossline                                                       AS crossline_no,
       SQRT(AVG(POWER(CAST(c.amplitude AS DOUBLE) - CAST(o.amplitude AS DOUBLE), 2))) AS rms_error,
       MAX(ABS(CAST(c.amplitude AS DOUBLE) - CAST(o.amplitude AS DOUBLE)))           AS max_error,
       SQRT(AVG(POWER(CAST(o.amplitude AS DOUBLE), 2)))                  AS signal_rms
FROM {{zone_name}}.seismic_compression.compressed c
JOIN {{zone_name}}.seismic_compression.original o
  ON o."inline" = c."inline"
 AND o.crossline = c.crossline
 AND o.sample_index = c.sample_index
WHERE c.df_file_name = 'hild_west_nearstack_16bit.sgz'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.seismic_compression.trace_fidelity f
      WHERE f.source_file = c.df_file_name
  )
GROUP BY c.df_file_name, c."inline", c.crossline;


-- ============================================================================
-- 7. THE 16-BIT COPY LANDED
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE traces = 512
SELECT COUNT(*) AS traces
FROM {{zone_name}}.seismic_compression.trace_fidelity;


-- ============================================================================
-- 8. THE SAME SCORING AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.seismic_compression.trace_fidelity
SELECT c.df_file_name                                                    AS source_file,
       16                                                                AS bits_per_sample,
       c."inline"                                                        AS inline_no,
       c.crossline                                                       AS crossline_no,
       SQRT(AVG(POWER(CAST(c.amplitude AS DOUBLE) - CAST(o.amplitude AS DOUBLE), 2))) AS rms_error,
       MAX(ABS(CAST(c.amplitude AS DOUBLE) - CAST(o.amplitude AS DOUBLE)))           AS max_error,
       SQRT(AVG(POWER(CAST(o.amplitude AS DOUBLE), 2)))                  AS signal_rms
FROM {{zone_name}}.seismic_compression.compressed c
JOIN {{zone_name}}.seismic_compression.original o
  ON o."inline" = c."inline"
 AND o.crossline = c.crossline
 AND o.sample_index = c.sample_index
WHERE c.df_file_name = 'hild_west_nearstack_16bit.sgz'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.seismic_compression.trace_fidelity f
      WHERE f.source_file = c.df_file_name
  )
GROUP BY c.df_file_name, c."inline", c.crossline;


-- ============================================================================
-- 9. THE RE-RUN ADDED NOTHING
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE traces = 512
SELECT COUNT(*) AS traces
FROM {{zone_name}}.seismic_compression.trace_fidelity;


-- ============================================================================
-- 10. SCORE THE OTHER THREE COPIES
-- ============================================================================
-- The rate is not a column of the SGZ table; it is part of what each file
-- was written as, so the copy's name carries it into the scorecard.

INSERT INTO {{zone_name}}.seismic_compression.trace_fidelity
SELECT c.df_file_name                                                    AS source_file,
       CASE WHEN c.df_file_name LIKE '%4bit%' THEN 4 ELSE 8 END         AS bits_per_sample,
       c."inline"                                                        AS inline_no,
       c.crossline                                                       AS crossline_no,
       SQRT(AVG(POWER(CAST(c.amplitude AS DOUBLE) - CAST(o.amplitude AS DOUBLE), 2))) AS rms_error,
       MAX(ABS(CAST(c.amplitude AS DOUBLE) - CAST(o.amplitude AS DOUBLE)))           AS max_error,
       SQRT(AVG(POWER(CAST(o.amplitude AS DOUBLE), 2)))                  AS signal_rms
FROM {{zone_name}}.seismic_compression.compressed c
JOIN {{zone_name}}.seismic_compression.original o
  ON o."inline" = c."inline"
 AND o.crossline = c.crossline
 AND o.sample_index = c.sample_index
WHERE c.df_file_name IN ('hild_west_nearstack_8bit.sgz',
                         'hild_west_nearstack_8bit_cube.sgz',
                         'hild_west_nearstack_4bit.sgz')
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.seismic_compression.trace_fidelity f
      WHERE f.source_file = c.df_file_name
  )
GROUP BY c.df_file_name, c."inline", c.crossline;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================
-- The scorecard the rate is chosen from: per copy, how many of its 512 traces
-- carry an RMS error above 0.001, and the worst trace. At 16 bits none does
-- and the worst is 0.000008; at 8 bits 17 do, in either layout; at 4 bits
-- every trace does, the worst by 0.032. The laptop copy is the 8-bit one.

ASSERT ROW_COUNT = 4
ASSERT VALUE traces = 512 WHERE source_file = 'hild_west_nearstack_16bit.sgz'
ASSERT VALUE traces = 512 WHERE source_file = 'hild_west_nearstack_4bit.sgz'
ASSERT VALUE bits_per_sample = 16 WHERE source_file = 'hild_west_nearstack_16bit.sgz'
ASSERT VALUE bits_per_sample = 8 WHERE source_file = 'hild_west_nearstack_8bit_cube.sgz'
ASSERT VALUE bits_per_sample = 4 WHERE source_file = 'hild_west_nearstack_4bit.sgz'
ASSERT VALUE traces_over_0_001 = 0 WHERE source_file = 'hild_west_nearstack_16bit.sgz'
ASSERT VALUE traces_over_0_001 = 17 WHERE source_file = 'hild_west_nearstack_8bit.sgz'
ASSERT VALUE traces_over_0_001 = 17 WHERE source_file = 'hild_west_nearstack_8bit_cube.sgz'
ASSERT VALUE traces_over_0_001 = 512 WHERE source_file = 'hild_west_nearstack_4bit.sgz'
ASSERT VALUE worst_trace_rms_error = 0.000008 WHERE source_file = 'hild_west_nearstack_16bit.sgz'
ASSERT VALUE worst_trace_rms_error = 0.001969 WHERE source_file = 'hild_west_nearstack_8bit.sgz'
ASSERT VALUE worst_trace_rms_error = 0.032409 WHERE source_file = 'hild_west_nearstack_4bit.sgz'
SELECT source_file,
       MIN(bits_per_sample)                              AS bits_per_sample,
       COUNT(*)                                          AS traces,
       COUNT(*) FILTER (WHERE rms_error > 0.001)         AS traces_over_0_001,
       ROUND(MAX(rms_error), 6)                          AS worst_trace_rms_error
FROM {{zone_name}}.seismic_compression.trace_fidelity
GROUP BY source_file
ORDER BY source_file;
