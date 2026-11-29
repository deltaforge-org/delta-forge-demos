-- ============================================================================
-- Velocity Model Ingest Audit: VDS in OSDU - Verification
-- ============================================================================
-- Three VDS copies of one interval velocity model, 72 x 40 x 36 in 32-sample
-- bricks: twelve chunks, clipped at every far edge.
--
-- Four properties of VDS decide whether a reader gets it right, and all four
-- are asserted here:
--
--   1. DIM0 is the sample axis and the FASTEST, inside a chunk and in the
--      chunk index alike. Read the other way, every value decodes and lands
--      on the wrong sample.
--   2. A chunk is clipped to the volume, not padded to the brick.
--   3. A chunk with no bytes on disk is not necessarily empty. Its metadata
--      may carry its whole contents: a constant, or the channel's no-value.
--      A chunk that was genuinely never written reads as the no-value too,
--      which OpenVDS returns for it and this reader returns as NULL. Zero is
--      what it reads as only in a channel that declares no no-value.
--   4. Compression belongs to the layer, and a lossless method must decode
--      to exactly what the uncompressed copy holds.
--
-- Every expected value was computed by compute_proofs.py, a second VDS
-- decoder that parses the bytes on disk rather than the engine.
-- ============================================================================


-- ============================================================================
-- 1. WHAT DISCOVER DECIDED
-- ============================================================================

DISCOVER {{zone_name}}.velocity_models.models
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true)
    PRINT;


-- ============================================================================
-- 2. THE GEOMETRY, FROM THE JSON DESCRIPTOR
-- ============================================================================
-- 1440 traces of 72 samples in every copy: inline 1000 to 1035 and crossline
-- 2000 to 2039, straight from the descriptor's axis coordinates.

ASSERT ROW_COUNT = 3
ASSERT VALUE traces = 1440 WHERE df_file_name = 'hild_west_vint_none.vds'
ASSERT VALUE traces = 1440 WHERE df_file_name = 'hild_west_vint_rle.vds'
ASSERT VALUE traces = 1440 WHERE df_file_name = 'hild_west_vint_zip.vds'
ASSERT VALUE samples_per_trace = 72 WHERE df_file_name = 'hild_west_vint_zip.vds'
ASSERT VALUE first_inline = 1000 WHERE df_file_name = 'hild_west_vint_rle.vds'
ASSERT VALUE last_inline = 1035 WHERE df_file_name = 'hild_west_vint_rle.vds'
ASSERT VALUE first_crossline = 2000 WHERE df_file_name = 'hild_west_vint_none.vds'
ASSERT VALUE last_crossline = 2039 WHERE df_file_name = 'hild_west_vint_none.vds'
SELECT df_file_name,
       COUNT(*)            AS traces,
       MIN(sample_count)   AS samples_per_trace,
       MIN("inline")       AS first_inline,
       MAX("inline")       AS last_inline,
       MIN(crossline)      AS first_crossline,
       MAX(crossline)      AS last_crossline
FROM {{zone_name}}.velocity_models.models
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 3. THREE COMPRESSION METHODS, ONE MODEL
-- ============================================================================
-- Every sample of the RLE and the Zip copy against the uncompressed one:
-- 103680 samples each, not one differing. The storage is another matter.
-- A NULL against a velocity counts as a difference. RLE encodes runs along
-- the fastest axis, which here is depth, and a
-- velocity model changes at every depth sample: the RLE copy is 100 bytes
-- LARGER than the uncompressed one. Zip is ten times smaller.

ASSERT ROW_COUNT = 2
ASSERT VALUE matched = 103680 WHERE df_file_name = 'hild_west_vint_rle.vds'
ASSERT VALUE differing = 0 WHERE df_file_name = 'hild_west_vint_rle.vds'
ASSERT VALUE matched = 103680 WHERE df_file_name = 'hild_west_vint_zip.vds'
ASSERT VALUE differing = 0 WHERE df_file_name = 'hild_west_vint_zip.vds'
SELECT c.df_file_name,
       COUNT(*)                                                          AS matched,
       COUNT(*) FILTER (WHERE (c.amplitude IS DISTINCT FROM n.amplitude)) AS differing
FROM {{zone_name}}.velocity_models.velocities c
JOIN {{zone_name}}.velocity_models.velocities n
  ON n."inline" = c."inline"
 AND n.crossline = c.crossline
 AND n.sample_index = c.sample_index
 AND n.df_file_name = 'hild_west_vint_none.vds'
WHERE c.df_file_name <> 'hild_west_vint_none.vds'
GROUP BY c.df_file_name
ORDER BY c.df_file_name;


-- ============================================================================
-- 4. WHAT THE CHUNKS WITH NO BYTES HOLD
-- ============================================================================
-- Of 103680 samples per copy:
--
--   32768 are 4480 m/s: the salt body, flooded to one velocity. That is one
--         chunk, a 32 x 32 x 32 brick, carried entirely in its metadata.
--    2304 are NULL because the model says so: three chunks outside its
--         aperture, inlines 1032 and up under crosslines 2032 and up, which
--         hold the channel's declared no-value, -999.25. Zero-filled, they
--         would be a plausible layer of very slow rock.
--    2048 are NULL because nobody wrote them: the chunk an ingestion worker
--         failed on, clipped to 8 x 8 x 32. It reads as the no-value too, so
--         a value cannot tell the two apart. A trace can: outside the
--         aperture it is NULL from top to bottom, and here it stops short at
--         2575 m. This is the defect the audit exists to catch.
--
-- The rest is sediment, 1545 to 2750 m/s.

ASSERT ROW_COUNT = 3
ASSERT VALUE samples = 103680 WHERE df_file_name = 'hild_west_vint_none.vds'
ASSERT VALUE salt = 32768 WHERE df_file_name = 'hild_west_vint_none.vds'
ASSERT VALUE absent = 4352 WHERE df_file_name = 'hild_west_vint_none.vds'
ASSERT VALUE outside_aperture = 2304 WHERE df_file_name = 'hild_west_vint_rle.vds'
ASSERT VALUE never_written = 2048 WHERE df_file_name = 'hild_west_vint_zip.vds'
ASSERT VALUE zero = 0 WHERE df_file_name = 'hild_west_vint_zip.vds'
ASSERT VALUE sediment = 66560 WHERE df_file_name = 'hild_west_vint_zip.vds'
ASSERT VALUE slowest_sediment = 1545 WHERE df_file_name = 'hild_west_vint_none.vds'
ASSERT VALUE fastest_sediment = 2750 WHERE df_file_name = 'hild_west_vint_none.vds'
ASSERT VALUE mean_sediment = 2101.5 WHERE df_file_name = 'hild_west_vint_rle.vds'
SELECT df_file_name,
       COUNT(*)                                                              AS samples,
       COUNT(*) FILTER (WHERE amplitude = 4480)                              AS salt,
       COUNT(*) FILTER (WHERE amplitude IS NULL)                             AS absent,
       COUNT(*) FILTER (WHERE amplitude IS NULL
                          AND "inline" >= 1032 AND crossline >= 2032)        AS outside_aperture,
       COUNT(*) FILTER (WHERE amplitude IS NULL
                          AND NOT ("inline" >= 1032 AND crossline >= 2032))  AS never_written,
       COUNT(*) FILTER (WHERE amplitude = 0)                                 AS zero,
       COUNT(*) FILTER (WHERE amplitude <> 4480)                             AS sediment,
       MIN(CASE WHEN amplitude <> 4480 THEN amplitude END)                   AS slowest_sediment,
       MAX(CASE WHEN amplitude <> 4480 THEN amplitude END)                   AS fastest_sediment,
       ROUND(AVG(CASE WHEN amplitude <> 4480
                      THEN CAST(amplitude AS DOUBLE) END), 1)                AS mean_sediment
FROM {{zone_name}}.velocity_models.velocities
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 5. DEPTH IS THE FASTEST AXIS
-- ============================================================================
-- One trace through the salt, inline 1020 crossline 2010, and one past the
-- far corner, inline 1010 crossline 2035. Depth comes from the descriptor's
-- first axis: sample 20 is 1500 m, sample 31 is 1775 m, sample 40 is 2000 m.
-- The sand at 1500 m is faster than the shale below it; at 2000 m the first
-- trace is in salt; at 2775 m the second is in the chunk nobody wrote. Read
-- with the axes the wrong way round, these would be samples of other traces.

ASSERT ROW_COUNT = 6
ASSERT VALUE amplitude = 2085 WHERE crossline = 2010 AND z = 1500
ASSERT VALUE amplitude = 2056 WHERE crossline = 2010 AND z = 1775
ASSERT VALUE amplitude = 4480 WHERE crossline = 2010 AND z = 2000
ASSERT VALUE amplitude = 2215 WHERE crossline = 2035 AND z = 1500
ASSERT VALUE amplitude = 2310 WHERE crossline = 2035 AND z = 2000
ASSERT VALUE amplitude IS NULL WHERE crossline = 2035 AND z = 2775
SELECT "inline",
       crossline,
       sample_index,
       z,
       amplitude
FROM {{zone_name}}.velocity_models.velocities
WHERE df_file_name = 'hild_west_vint_zip.vds'
  AND (("inline" = 1020 AND crossline = 2010) OR ("inline" = 1010 AND crossline = 2035))
  AND z IN (1500, 1775, 2000, 2775)
  AND NOT ("inline" = 1020 AND z = 2775)
  AND NOT ("inline" = 1010 AND z = 1775)
ORDER BY crossline, z;


-- ============================================================================
-- 6. QC THE UNCOMPRESSED COPY, TRACE BY TRACE
-- ============================================================================

INSERT INTO {{zone_name}}.velocity_models.trace_qc
SELECT v.df_file_name                                                           AS source_file,
       v."inline"                                                               AS inline_no,
       v.crossline                                                              AS crossline_no,
       COUNT(*)                                                                 AS samples,
       COUNT(*) FILTER (WHERE v.amplitude = 4480)                               AS salt_samples,
       COUNT(*) FILTER (WHERE v.amplitude IS NULL)                              AS no_value_samples,
       MIN(CAST(v.amplitude AS DOUBLE))                                         AS min_velocity,
       MAX(CAST(v.amplitude AS DOUBLE))                                         AS max_velocity
FROM {{zone_name}}.velocity_models.velocities v
WHERE v.df_file_name = 'hild_west_vint_none.vds'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.velocity_models.trace_qc q
      WHERE q.source_file = v.df_file_name
  )
GROUP BY v.df_file_name, v."inline", v.crossline;


-- ============================================================================
-- 7. THE UNCOMPRESSED COPY LANDED
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE traces = 1440
SELECT COUNT(*) AS traces
FROM {{zone_name}}.velocity_models.trace_qc;


-- ============================================================================
-- 8. THE SAME QC AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.velocity_models.trace_qc
SELECT v.df_file_name                                                           AS source_file,
       v."inline"                                                               AS inline_no,
       v.crossline                                                              AS crossline_no,
       COUNT(*)                                                                 AS samples,
       COUNT(*) FILTER (WHERE v.amplitude = 4480)                               AS salt_samples,
       COUNT(*) FILTER (WHERE v.amplitude IS NULL)                              AS no_value_samples,
       MIN(CAST(v.amplitude AS DOUBLE))                                         AS min_velocity,
       MAX(CAST(v.amplitude AS DOUBLE))                                         AS max_velocity
FROM {{zone_name}}.velocity_models.velocities v
WHERE v.df_file_name = 'hild_west_vint_none.vds'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.velocity_models.trace_qc q
      WHERE q.source_file = v.df_file_name
  )
GROUP BY v.df_file_name, v."inline", v.crossline;


-- ============================================================================
-- 9. THE RE-RUN ADDED NOTHING
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE traces = 1440
SELECT COUNT(*) AS traces
FROM {{zone_name}}.velocity_models.trace_qc;


-- ============================================================================
-- 10. QC THE RLE AND ZIP COPIES
-- ============================================================================

INSERT INTO {{zone_name}}.velocity_models.trace_qc
SELECT v.df_file_name                                                           AS source_file,
       v."inline"                                                               AS inline_no,
       v.crossline                                                              AS crossline_no,
       COUNT(*)                                                                 AS samples,
       COUNT(*) FILTER (WHERE v.amplitude = 4480)                               AS salt_samples,
       COUNT(*) FILTER (WHERE v.amplitude IS NULL)                              AS no_value_samples,
       MIN(CAST(v.amplitude AS DOUBLE))                                         AS min_velocity,
       MAX(CAST(v.amplitude AS DOUBLE))                                         AS max_velocity
FROM {{zone_name}}.velocity_models.velocities v
WHERE v.df_file_name IN ('hild_west_vint_rle.vds', 'hild_west_vint_zip.vds')
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.velocity_models.trace_qc q
      WHERE q.source_file = v.df_file_name
  )
GROUP BY v.df_file_name, v."inline", v.crossline;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================
-- The release decision, per copy. 1440 traces: 1152 clean (1024 of them
-- through the salt), 32 without a sample because they are outside the
-- aperture, and 256 that stop short because of the chunk nobody wrote. The
-- three copies agree trace for trace, so the defect is in the ingest, not in
-- any one compression method: the model goes back for chunk 5 to be
-- re-ingested, and the Zip copy is the one to keep.

ASSERT ROW_COUNT = 3
ASSERT VALUE traces = 1440 WHERE source_file = 'hild_west_vint_none.vds'
ASSERT VALUE clean_traces = 1152 WHERE source_file = 'hild_west_vint_none.vds'
ASSERT VALUE clean_traces = 1152 WHERE source_file = 'hild_west_vint_rle.vds'
ASSERT VALUE clean_traces = 1152 WHERE source_file = 'hild_west_vint_zip.vds'
ASSERT VALUE salt_traces = 1024 WHERE source_file = 'hild_west_vint_zip.vds'
ASSERT VALUE outside_aperture = 32 WHERE source_file = 'hild_west_vint_rle.vds'
ASSERT VALUE incomplete_traces = 256 WHERE source_file = 'hild_west_vint_zip.vds'
ASSERT VALUE incomplete_traces = 256 WHERE source_file = 'hild_west_vint_none.vds'
ASSERT VALUE disagreeing_with_none = 0 WHERE source_file = 'hild_west_vint_rle.vds'
ASSERT VALUE disagreeing_with_none = 0 WHERE source_file = 'hild_west_vint_zip.vds'
SELECT q.source_file,
       COUNT(*)                                                                   AS traces,
       COUNT(*) FILTER (WHERE q.no_value_samples = 0)                             AS clean_traces,
       COUNT(*) FILTER (WHERE q.salt_samples > 0)                                 AS salt_traces,
       COUNT(*) FILTER (WHERE q.no_value_samples = q.samples)                     AS outside_aperture,
       COUNT(*) FILTER (WHERE q.no_value_samples > 0
                          AND q.no_value_samples < q.samples)                     AS incomplete_traces,
       COUNT(*) FILTER (WHERE q.salt_samples <> n.salt_samples
                           OR q.no_value_samples <> n.no_value_samples
                           OR (q.min_velocity IS DISTINCT FROM n.min_velocity)
                           OR (q.max_velocity IS DISTINCT FROM n.max_velocity))     AS disagreeing_with_none
FROM {{zone_name}}.velocity_models.trace_qc q
JOIN {{zone_name}}.velocity_models.trace_qc n
  ON n.inline_no = q.inline_no
 AND n.crossline_no = q.crossline_no
 AND n.source_file = 'hild_west_vint_none.vds'
GROUP BY q.source_file
ORDER BY q.source_file;
