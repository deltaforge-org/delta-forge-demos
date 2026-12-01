-- ============================================================================
-- Seismic Line Exchange in Every Encoding - Verification
-- ============================================================================
-- 60 traces of 200 samples, ten SEG-Y encodings, two byte orders of Seismic
-- Unix, a wrong label and a name that says nothing.
--
-- Every expected value was computed by segyio, ObsPy and DuckDB from the files
-- this demo ships (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. TEN ENCODINGS
-- ============================================================================
-- The unsigned ones hold every sample with 128 added, which is the whole of
-- the difference between their totals and the others'.

ASSERT ROW_COUNT = 10
ASSERT VALUE samples = 12000 WHERE encoding = 'code 01 ibm'
ASSERT VALUE lowest = -70 WHERE encoding = 'code 01 ibm'
ASSERT VALUE highest = 90 WHERE encoding = 'code 01 ibm'
ASSERT VALUE total = -60 WHERE encoding = 'code 01 ibm'
ASSERT VALUE samples = 12000 WHERE encoding = 'code 02 int32'
ASSERT VALUE lowest = -70 WHERE encoding = 'code 02 int32'
ASSERT VALUE highest = 90 WHERE encoding = 'code 02 int32'
ASSERT VALUE total = -60 WHERE encoding = 'code 02 int32'
ASSERT VALUE samples = 12000 WHERE encoding = 'code 03 int16'
ASSERT VALUE lowest = -70 WHERE encoding = 'code 03 int16'
ASSERT VALUE highest = 90 WHERE encoding = 'code 03 int16'
ASSERT VALUE total = -60 WHERE encoding = 'code 03 int16'
ASSERT VALUE samples = 12000 WHERE encoding = 'code 05 ieee32'
ASSERT VALUE lowest = -70 WHERE encoding = 'code 05 ieee32'
ASSERT VALUE highest = 90 WHERE encoding = 'code 05 ieee32'
ASSERT VALUE total = -60 WHERE encoding = 'code 05 ieee32'
ASSERT VALUE samples = 12000 WHERE encoding = 'code 06 ieee64'
ASSERT VALUE lowest = -70 WHERE encoding = 'code 06 ieee64'
ASSERT VALUE highest = 90 WHERE encoding = 'code 06 ieee64'
ASSERT VALUE total = -60 WHERE encoding = 'code 06 ieee64'
ASSERT VALUE samples = 12000 WHERE encoding = 'code 08 int8'
ASSERT VALUE lowest = -70 WHERE encoding = 'code 08 int8'
ASSERT VALUE highest = 90 WHERE encoding = 'code 08 int8'
ASSERT VALUE total = -60 WHERE encoding = 'code 08 int8'
ASSERT VALUE samples = 12000 WHERE encoding = 'code 10 uint32'
ASSERT VALUE lowest = 58 WHERE encoding = 'code 10 uint32'
ASSERT VALUE highest = 218 WHERE encoding = 'code 10 uint32'
ASSERT VALUE total = 1535940 WHERE encoding = 'code 10 uint32'
ASSERT VALUE samples = 12000 WHERE encoding = 'code 11 uint16'
ASSERT VALUE lowest = 58 WHERE encoding = 'code 11 uint16'
ASSERT VALUE highest = 218 WHERE encoding = 'code 11 uint16'
ASSERT VALUE total = 1535940 WHERE encoding = 'code 11 uint16'
ASSERT VALUE samples = 12000 WHERE encoding = 'code 12 uint64'
ASSERT VALUE lowest = 58 WHERE encoding = 'code 12 uint64'
ASSERT VALUE highest = 218 WHERE encoding = 'code 12 uint64'
ASSERT VALUE total = 1535940 WHERE encoding = 'code 12 uint64'
ASSERT VALUE samples = 12000 WHERE encoding = 'code 16 uint8'
ASSERT VALUE lowest = 58 WHERE encoding = 'code 16 uint8'
ASSERT VALUE highest = 218 WHERE encoding = 'code 16 uint8'
ASSERT VALUE total = 1535940 WHERE encoding = 'code 16 uint8'
SELECT 'code 01 ibm' AS encoding, COUNT(*) AS samples, CAST(MIN(amplitude) AS BIGINT) AS lowest,
       CAST(MAX(amplitude) AS BIGINT) AS highest, CAST(SUM(amplitude) AS BIGINT) AS total
FROM {{zone_name}}.line_exchange.enc_ibm
UNION ALL
SELECT 'code 02 int32', COUNT(*), CAST(MIN(amplitude) AS BIGINT), CAST(MAX(amplitude) AS BIGINT), CAST(SUM(amplitude) AS BIGINT)
FROM {{zone_name}}.line_exchange.enc_int32
UNION ALL
SELECT 'code 03 int16', COUNT(*), CAST(MIN(amplitude) AS BIGINT), CAST(MAX(amplitude) AS BIGINT), CAST(SUM(amplitude) AS BIGINT)
FROM {{zone_name}}.line_exchange.enc_int16
UNION ALL
SELECT 'code 05 ieee32', COUNT(*), CAST(MIN(amplitude) AS BIGINT), CAST(MAX(amplitude) AS BIGINT), CAST(SUM(amplitude) AS BIGINT)
FROM {{zone_name}}.line_exchange.enc_ieee32
UNION ALL
SELECT 'code 06 ieee64', COUNT(*), CAST(MIN(amplitude) AS BIGINT), CAST(MAX(amplitude) AS BIGINT), CAST(SUM(amplitude) AS BIGINT)
FROM {{zone_name}}.line_exchange.enc_ieee64
UNION ALL
SELECT 'code 08 int8', COUNT(*), CAST(MIN(amplitude) AS BIGINT), CAST(MAX(amplitude) AS BIGINT), CAST(SUM(amplitude) AS BIGINT)
FROM {{zone_name}}.line_exchange.enc_int8
UNION ALL
SELECT 'code 10 uint32', COUNT(*), CAST(MIN(amplitude) AS BIGINT), CAST(MAX(amplitude) AS BIGINT), CAST(SUM(amplitude) AS BIGINT)
FROM {{zone_name}}.line_exchange.enc_uint32
UNION ALL
SELECT 'code 11 uint16', COUNT(*), CAST(MIN(amplitude) AS BIGINT), CAST(MAX(amplitude) AS BIGINT), CAST(SUM(amplitude) AS BIGINT)
FROM {{zone_name}}.line_exchange.enc_uint16
UNION ALL
SELECT 'code 12 uint64', COUNT(*), CAST(MIN(amplitude) AS BIGINT), CAST(MAX(amplitude) AS BIGINT), CAST(SUM(amplitude) AS BIGINT)
FROM {{zone_name}}.line_exchange.enc_uint64
UNION ALL
SELECT 'code 16 uint8', COUNT(*), CAST(MIN(amplitude) AS BIGINT), CAST(MAX(amplitude) AS BIGINT), CAST(SUM(amplitude) AS BIGINT)
FROM {{zone_name}}.line_exchange.enc_uint8
ORDER BY encoding;


-- ============================================================================
-- 2. EVERY SAMPLE OF EACH AGAINST THE IEEE FLOATS
-- ============================================================================
-- 12000 samples in each of nine pairs, and not one that differs.

ASSERT ROW_COUNT = 9
ASSERT VALUE compared = 12000 WHERE encoding = 'ibm'
ASSERT VALUE differing = 0 WHERE encoding = 'ibm'
ASSERT VALUE compared = 12000 WHERE encoding = 'ieee64'
ASSERT VALUE differing = 0 WHERE encoding = 'ieee64'
ASSERT VALUE compared = 12000 WHERE encoding = 'int16'
ASSERT VALUE differing = 0 WHERE encoding = 'int16'
ASSERT VALUE compared = 12000 WHERE encoding = 'int32'
ASSERT VALUE differing = 0 WHERE encoding = 'int32'
ASSERT VALUE compared = 12000 WHERE encoding = 'int8'
ASSERT VALUE differing = 0 WHERE encoding = 'int8'
ASSERT VALUE compared = 12000 WHERE encoding = 'uint16'
ASSERT VALUE differing = 0 WHERE encoding = 'uint16'
ASSERT VALUE compared = 12000 WHERE encoding = 'uint32'
ASSERT VALUE differing = 0 WHERE encoding = 'uint32'
ASSERT VALUE compared = 12000 WHERE encoding = 'uint64'
ASSERT VALUE differing = 0 WHERE encoding = 'uint64'
ASSERT VALUE compared = 12000 WHERE encoding = 'uint8'
ASSERT VALUE differing = 0 WHERE encoding = 'uint8'
WITH samples AS (
    SELECT 'ibm' AS encoding, trace_sequence_line, sample_index, CAST(amplitude AS DOUBLE) AS amplitude
    FROM {{zone_name}}.line_exchange.enc_ibm
    UNION ALL
    SELECT 'int32', trace_sequence_line, sample_index, CAST(amplitude AS DOUBLE)
    FROM {{zone_name}}.line_exchange.enc_int32
    UNION ALL
    SELECT 'int16', trace_sequence_line, sample_index, CAST(amplitude AS DOUBLE)
    FROM {{zone_name}}.line_exchange.enc_int16
    UNION ALL
    SELECT 'ieee64', trace_sequence_line, sample_index, CAST(amplitude AS DOUBLE)
    FROM {{zone_name}}.line_exchange.enc_ieee64
    UNION ALL
    SELECT 'int8', trace_sequence_line, sample_index, CAST(amplitude AS DOUBLE)
    FROM {{zone_name}}.line_exchange.enc_int8
    UNION ALL
    SELECT 'uint32', trace_sequence_line, sample_index, CAST(amplitude AS DOUBLE) - 128
    FROM {{zone_name}}.line_exchange.enc_uint32
    UNION ALL
    SELECT 'uint16', trace_sequence_line, sample_index, CAST(amplitude AS DOUBLE) - 128
    FROM {{zone_name}}.line_exchange.enc_uint16
    UNION ALL
    SELECT 'uint64', trace_sequence_line, sample_index, CAST(amplitude AS DOUBLE) - 128
    FROM {{zone_name}}.line_exchange.enc_uint64
    UNION ALL
    SELECT 'uint8', trace_sequence_line, sample_index, CAST(amplitude AS DOUBLE) - 128
    FROM {{zone_name}}.line_exchange.enc_uint8
)
SELECT s.encoding,
       COUNT(*)                                                                         AS compared,
       COUNT(*) FILTER (WHERE s.amplitude IS DISTINCT FROM CAST(r.amplitude AS DOUBLE)) AS differing
FROM samples s
JOIN {{zone_name}}.line_exchange.enc_ieee32 r
  ON r.trace_sequence_line = s.trace_sequence_line
 AND r.sample_index = s.sample_index
GROUP BY s.encoding
ORDER BY s.encoding;


-- ============================================================================
-- 3. SEISMIC UNIX AGAINST SEG-Y, IN BOTH BYTE ORDERS
-- ============================================================================
-- The times agree too: each begins at the recording delay of 100 ms.

ASSERT ROW_COUNT = 2
ASSERT VALUE compared = 12000 WHERE source_file = 'HX-07_big_endian.su'
ASSERT VALUE differing = 0 WHERE source_file = 'HX-07_big_endian.su'
ASSERT VALUE at_another_time = 0 WHERE source_file = 'HX-07_big_endian.su'
ASSERT VALUE first_ms = 100.0 WHERE source_file = 'HX-07_big_endian.su'
ASSERT VALUE last_ms = 498.0 WHERE source_file = 'HX-07_big_endian.su'
ASSERT VALUE compared = 12000 WHERE source_file = 'HX-07_little_endian.su'
ASSERT VALUE differing = 0 WHERE source_file = 'HX-07_little_endian.su'
ASSERT VALUE at_another_time = 0 WHERE source_file = 'HX-07_little_endian.su'
ASSERT VALUE first_ms = 100.0 WHERE source_file = 'HX-07_little_endian.su'
ASSERT VALUE last_ms = 498.0 WHERE source_file = 'HX-07_little_endian.su'
SELECT u.df_file_name                                                                   AS source_file,
       COUNT(*)                                                                         AS compared,
       COUNT(*) FILTER (WHERE u.amplitude IS DISTINCT FROM r.amplitude)                 AS differing,
       COUNT(*) FILTER (WHERE u.time_ms IS DISTINCT FROM r.time_ms)                     AS at_another_time,
       MIN(u.time_ms)                                                                   AS first_ms,
       MAX(u.time_ms)                                                                   AS last_ms
FROM {{zone_name}}.line_exchange.unix_samples u
JOIN {{zone_name}}.line_exchange.enc_ieee32 r
  ON r.trace_sequence_line = u.trace_sequence_line
 AND r.sample_index = u.sample_index
GROUP BY u.df_file_name
ORDER BY u.df_file_name;


-- ============================================================================
-- 4. THE HEADERS OF THE SEISMIC UNIX FILES
-- ============================================================================
-- Coordinates are metres: the scalar of -10 has been applied.

ASSERT ROW_COUNT = 2
ASSERT VALUE traces = 60 WHERE source_file = 'HX-07_big_endian.su'
ASSERT VALUE records = 5 WHERE source_file = 'HX-07_big_endian.su'
ASSERT VALUE first_cdp = 2001 WHERE source_file = 'HX-07_big_endian.su'
ASSERT VALUE last_cdp = 2060 WHERE source_file = 'HX-07_big_endian.su'
ASSERT VALUE nearest = -150 WHERE source_file = 'HX-07_big_endian.su'
ASSERT VALUE farthest = 125 WHERE source_file = 'HX-07_big_endian.su'
ASSERT VALUE first_source_x = 451200.5 WHERE source_file = 'HX-07_big_endian.su'
ASSERT VALUE last_group_x = 451968.0 WHERE source_file = 'HX-07_big_endian.su'
ASSERT VALUE group_y = 6789012.5 WHERE source_file = 'HX-07_big_endian.su'
ASSERT VALUE samples = 200 WHERE source_file = 'HX-07_big_endian.su'
ASSERT VALUE interval_us = 2000 WHERE source_file = 'HX-07_big_endian.su'
ASSERT VALUE delay = 100 WHERE source_file = 'HX-07_big_endian.su'
ASSERT VALUE traces = 60 WHERE source_file = 'HX-07_little_endian.su'
ASSERT VALUE records = 5 WHERE source_file = 'HX-07_little_endian.su'
ASSERT VALUE first_cdp = 2001 WHERE source_file = 'HX-07_little_endian.su'
ASSERT VALUE last_cdp = 2060 WHERE source_file = 'HX-07_little_endian.su'
ASSERT VALUE nearest = -150 WHERE source_file = 'HX-07_little_endian.su'
ASSERT VALUE farthest = 125 WHERE source_file = 'HX-07_little_endian.su'
ASSERT VALUE first_source_x = 451200.5 WHERE source_file = 'HX-07_little_endian.su'
ASSERT VALUE last_group_x = 451968.0 WHERE source_file = 'HX-07_little_endian.su'
ASSERT VALUE group_y = 6789012.5 WHERE source_file = 'HX-07_little_endian.su'
ASSERT VALUE samples = 200 WHERE source_file = 'HX-07_little_endian.su'
ASSERT VALUE interval_us = 2000 WHERE source_file = 'HX-07_little_endian.su'
ASSERT VALUE delay = 100 WHERE source_file = 'HX-07_little_endian.su'
SELECT df_file_name                                                                     AS source_file,
       COUNT(*)                                                                         AS traces,
       COUNT(DISTINCT field_record)                                                     AS records,
       MIN(ensemble)                                                                    AS first_cdp,
       MAX(ensemble)                                                                    AS last_cdp,
       MIN("offset")                                                                    AS nearest,
       MAX("offset")                                                                    AS farthest,
       ROUND(MIN(source_x), 2)                                                          AS first_source_x,
       ROUND(MAX(group_x), 2)                                                           AS last_group_x,
       ROUND(MAX(group_y), 2)                                                           AS group_y,
       MAX(sample_count)                                                                AS samples,
       CAST(MAX(sample_interval_us) AS BIGINT)                                          AS interval_us,
       CAST(MAX(delay_ms) AS BIGINT)                                                    AS delay
FROM {{zone_name}}.line_exchange.unix_traces
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 5. A NAME THAT DOES NOT SAY WHAT IT IS
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE compared = 12000
ASSERT VALUE traces = 60
ASSERT VALUE differing = 0
SELECT COUNT(*)                                                                         AS compared,
       COUNT(DISTINCT u.trace_sequence_line)                                            AS traces,
       COUNT(*) FILTER (WHERE u.amplitude IS DISTINCT FROM r.amplitude)                 AS differing
FROM {{zone_name}}.line_exchange.unix_renamed u
JOIN {{zone_name}}.line_exchange.enc_ieee32 r
  ON r.trace_sequence_line = u.trace_sequence_line
 AND r.sample_index = u.sample_index;


-- ============================================================================
-- 6. A HEADER THAT IS WRONG
-- ============================================================================
-- Read as the header says, the floats are hexadecimal ones, which is a number
-- for each of them and the wrong number wherever it is not zero.

ASSERT ROW_COUNT = 2
ASSERT VALUE compared = 12000 WHERE read_as = 'as labelled'
ASSERT VALUE differing = 3045 WHERE read_as = 'as labelled'
ASSERT VALUE zero_in_both = 8955 WHERE read_as = 'as labelled'
ASSERT VALUE compared = 12000 WHERE read_as = 'relabelled'
ASSERT VALUE differing = 0 WHERE read_as = 'relabelled'
ASSERT VALUE zero_in_both = 8955 WHERE read_as = 'relabelled'
SELECT 'as labelled' AS read_as,
       COUNT(*)                                                                         AS compared,
       COUNT(*) FILTER (WHERE m.amplitude IS DISTINCT FROM r.amplitude)                 AS differing,
       COUNT(*) FILTER (WHERE m.amplitude = 0 AND r.amplitude = 0)                      AS zero_in_both
FROM {{zone_name}}.line_exchange.as_labelled m
JOIN {{zone_name}}.line_exchange.enc_ieee32 r
  ON r.trace_sequence_line = m.trace_sequence_line AND r.sample_index = m.sample_index
UNION ALL
SELECT 'relabelled',
       COUNT(*),
       COUNT(*) FILTER (WHERE m.amplitude IS DISTINCT FROM r.amplitude),
       COUNT(*) FILTER (WHERE m.amplitude = 0 AND r.amplitude = 0)
FROM {{zone_name}}.line_exchange.relabelled m
JOIN {{zone_name}}.line_exchange.enc_ieee32 r
  ON r.trace_sequence_line = m.trace_sequence_line AND r.sample_index = m.sample_index
ORDER BY read_as;


-- ============================================================================
-- 7. WHAT A HEXADECIMAL FLOAT LOSES
-- ============================================================================
-- Samples of a thousandth and less. The hexadecimal float has as few as 21 of
-- the 24 bits a binary one has, so some samples come back a little off, and
-- none by more than a part in a million.

ASSERT ROW_COUNT = 1
ASSERT VALUE compared = 12000
ASSERT VALUE differing = 7851
ASSERT VALUE off_by_a_millionth = 0
ASSERT VALUE highest_ieee = 1.0
ASSERT VALUE highest_ibm = 1.0
SELECT COUNT(*)                                                                         AS compared,
       COUNT(*) FILTER (WHERE i.amplitude IS DISTINCT FROM f.amplitude)                 AS differing,
       COUNT(*) FILTER (WHERE ABS(CAST(i.amplitude AS DOUBLE) - CAST(f.amplitude AS DOUBLE))
                              > 1e-6 * ABS(CAST(f.amplitude AS DOUBLE)))                AS off_by_a_millionth,
       ROUND(MAX(CAST(f.amplitude AS DOUBLE)) * 1000, 6)                                AS highest_ieee,
       ROUND(MAX(CAST(i.amplitude AS DOUBLE)) * 1000, 6)                                AS highest_ibm
FROM {{zone_name}}.line_exchange.fine_ibm i
JOIN {{zone_name}}.line_exchange.fine_ieee32 f
  ON f.trace_sequence_line = i.trace_sequence_line
 AND f.sample_index = i.sample_index;


-- ============================================================================
-- 8. IN PIECES OF FOUR KILOBYTES
-- ============================================================================
-- Every sample once, and the same one.

ASSERT ROW_COUNT = 1
ASSERT VALUE samples = 12000
ASSERT VALUE places = 12000
ASSERT VALUE differing = 0
SELECT COUNT(*)                                                                         AS samples,
       COUNT(DISTINCT p.trace_sequence_line * 1000 + p.sample_index)                    AS places,
       COUNT(*) FILTER (WHERE p.amplitude IS DISTINCT FROM r.amplitude)                 AS differing
FROM {{zone_name}}.line_exchange.in_pieces p
JOIN {{zone_name}}.line_exchange.enc_ieee32 r
  ON r.trace_sequence_line = p.trace_sequence_line
 AND r.sample_index = p.sample_index;


-- ============================================================================
-- 9. THE BEGINNING OF A FILE
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE traces = 25
ASSERT VALUE first_trace = 1
ASSERT VALUE last_trace = 25
SELECT COUNT(*)                                                                         AS traces,
       MIN(trace_sequence_line)                                                         AS first_trace,
       MAX(trace_sequence_line)                                                         AS last_trace
FROM {{zone_name}}.line_exchange.preview;


-- ============================================================================
-- 10. WHERE THE ENERGY IS
-- ============================================================================
-- The middle reflector dips, a sample for every four traces. At the first and
-- the last trace the strongest trough is this far down.

ASSERT ROW_COUNT = 4
ASSERT RESULT SET INCLUDES (1, 280.0),
    (21, 290.0),
    (41, 300.0),
    (60, 310.0)
SELECT r.trace_sequence_line                                                            AS trace_no,
       MIN(r.time_ms)                                                                   AS trough_ms
FROM {{zone_name}}.line_exchange.enc_ieee32 r
JOIN (
    SELECT trace_sequence_line, MIN(amplitude) AS deepest
    FROM {{zone_name}}.line_exchange.enc_ieee32
    GROUP BY trace_sequence_line
) d
  ON d.trace_sequence_line = r.trace_sequence_line AND d.deepest = r.amplitude
WHERE r.trace_sequence_line IN (1, 21, 41, 60)
GROUP BY r.trace_sequence_line
ORDER BY r.trace_sequence_line;


-- ============================================================================
-- 11. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.line_exchange.trace_energy
SELECT u.df_file_name                                                                   AS source_file,
       CAST(u.trace_sequence_line AS BIGINT)                                            AS trace_no,
       COUNT(*)                                                                         AS samples,
       SUM(CAST(u.amplitude AS DOUBLE) * CAST(u.amplitude AS DOUBLE))                   AS energy
FROM {{zone_name}}.line_exchange.unix_samples u
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.line_exchange.trace_energy t
    WHERE t.source_file = u.df_file_name
)
GROUP BY u.df_file_name, u.trace_sequence_line;


-- ============================================================================
-- 12. LOADER: THE SAME RUN AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.line_exchange.trace_energy
SELECT u.df_file_name                                                                   AS source_file,
       CAST(u.trace_sequence_line AS BIGINT)                                            AS trace_no,
       COUNT(*)                                                                         AS samples,
       SUM(CAST(u.amplitude AS DOUBLE) * CAST(u.amplitude AS DOUBLE))                   AS energy
FROM {{zone_name}}.line_exchange.unix_samples u
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.line_exchange.trace_energy t
    WHERE t.source_file = u.df_file_name
)
GROUP BY u.df_file_name, u.trace_sequence_line;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE rows_kept = 120
ASSERT VALUE files = 2
ASSERT VALUE traces = 60
ASSERT VALUE samples = 24000
ASSERT VALUE energy = 5433060
ASSERT VALUE least = 45185
ASSERT VALUE most = 45306
SELECT COUNT(*)                                                                         AS rows_kept,
       COUNT(DISTINCT source_file)                                                      AS files,
       COUNT(DISTINCT trace_no)                                                         AS traces,
       SUM(samples)                                                                     AS samples,
       CAST(SUM(energy) AS BIGINT)                                                      AS energy,
       CAST(MIN(energy) AS BIGINT)                                                      AS least,
       CAST(MAX(energy) AS BIGINT)                                                      AS most
FROM {{zone_name}}.line_exchange.trace_energy;
