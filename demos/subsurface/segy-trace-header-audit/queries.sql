-- ============================================================================
-- Land Seismic Header Audit - Verification
-- ============================================================================
-- Three lines, 1068 whole traces, every field of every trace header.
--
-- Every expected value was computed by segyio and DuckDB from the files this
-- demo ships (compute_proofs.py). segyio does not open a file that is cut
-- inside a trace, so it is given line TS-02 cut back to its last whole one.
-- ============================================================================


-- ============================================================================
-- 1. THE TRACES THAT ARRIVED WHOLE
-- ============================================================================
-- 480 + 300 + 288. Line TS-02 was sent with 480 and stopped inside its 301st.

ASSERT ROW_COUNT = 3
ASSERT RESULT SET INCLUDES ('2026-02-11_TS-01.sgy', 480, 20, 42), ('2026-02-12_TS-02.sgy', 300, 13, 43), ('2026-02-13_TS-03.sgy', 288, 12, 44)
ASSERT VALUE traces = 480 WHERE df_file_name = '2026-02-11_TS-01.sgy'
ASSERT VALUE shots = 20 WHERE df_file_name = '2026-02-11_TS-01.sgy'
ASSERT VALUE traces = 300 WHERE df_file_name = '2026-02-12_TS-02.sgy'
ASSERT VALUE shots = 13 WHERE df_file_name = '2026-02-12_TS-02.sgy'
ASSERT VALUE traces = 288 WHERE df_file_name = '2026-02-13_TS-03.sgy'
ASSERT VALUE shots = 12 WHERE df_file_name = '2026-02-13_TS-03.sgy'
ASSERT VALUE recorded_on = 43 WHERE df_file_name = '2026-02-12_TS-02.sgy'
SELECT df_file_name,
       COUNT(*)                      AS traces,
       COUNT(DISTINCT field_record)  AS shots,
       MIN(day_of_year)              AS recorded_on
FROM {{zone_name}}.land_seismic.trace_headers
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 2. THE REEL AGAINST THE TRACES
-- ============================================================================
-- The binary header says each line has 24 traces to a shot, 120 samples of
-- 4 ms and was recorded at 2 ms. It says the same of the line that is short.

ASSERT ROW_COUNT = 3
ASSERT VALUE line_no = 1 WHERE df_file_name = '2026-02-11_TS-01.sgy'
ASSERT VALUE reel_no = 901 WHERE df_file_name = '2026-02-11_TS-01.sgy'
ASSERT VALUE job = 5214 WHERE df_file_name = '2026-02-12_TS-02.sgy'
ASSERT VALUE per_shot = 24 WHERE df_file_name = '2026-02-12_TS-02.sgy'
ASSERT VALUE interval_us = 4000 WHERE df_file_name = '2026-02-12_TS-02.sgy'
ASSERT VALUE recorded_us = 2000 WHERE df_file_name = '2026-02-12_TS-02.sgy'
ASSERT VALUE samples = 120 WHERE df_file_name = '2026-02-13_TS-03.sgy'
ASSERT VALUE sweep_ms = 12000 WHERE df_file_name = '2026-02-13_TS-03.sgy'
ASSERT VALUE reel_no = 903 WHERE df_file_name = '2026-02-13_TS-03.sgy'
SELECT df_file_name,
       MAX(CASE WHEN name = 'job_id' THEN value END)                       AS job,
       MAX(CASE WHEN name = 'line_number' THEN value END)                  AS line_no,
       MAX(CASE WHEN name = 'reel_number' THEN value END)                  AS reel_no,
       MAX(CASE WHEN name = 'traces_per_ensemble' THEN value END)          AS per_shot,
       MAX(CASE WHEN name = 'sample_interval_us' THEN value END)           AS interval_us,
       MAX(CASE WHEN name = 'original_sample_interval_us' THEN value END)  AS recorded_us,
       MAX(CASE WHEN name = 'samples_per_trace' THEN value END)            AS samples,
       MAX(CASE WHEN name = 'sweep_length_ms' THEN value END)              AS sweep_ms
FROM {{zone_name}}.land_seismic.reel_headers
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 3. WHAT THE OBSERVER TYPED
-- ============================================================================
-- The textual header is forty lines of eighty characters, in EBCDIC, with
-- nothing to end one. The datum and the replacement velocity are only here.

ASSERT ROW_COUNT = 3
ASSERT VALUE datum_line = 'C 3 DATUM 420 M   REPLACEMENT VELOCITY 1900 M/S' WHERE df_file_name = '2026-02-11_TS-01.sgy'
ASSERT VALUE date_line = 'C 5 SHOT DATE 2026 DAY 43' WHERE df_file_name = '2026-02-12_TS-02.sgy'
ASSERT VALUE date_line = 'C 5 SHOT DATE 2026 DAY 44' WHERE df_file_name = '2026-02-13_TS-03.sgy'
SELECT df_file_name,
       MAX(CASE WHEN text_value LIKE '%DATUM%' THEN TRIM(text_value) END)      AS datum_line,
       MAX(CASE WHEN text_value LIKE '%SHOT DATE%' THEN TRIM(text_value) END)  AS date_line
FROM {{zone_name}}.land_seismic.reel_headers
WHERE section = 'textual header'
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 4. WHERE THE SPREAD WAS
-- ============================================================================
-- Coordinates were written in decimetres with a scalar of -10, and these are
-- metres. The spread is 24 channels each side of the source, 50 m apart.

ASSERT ROW_COUNT = 3
ASSERT VALUE first_source = 471000 WHERE df_file_name = '2026-02-11_TS-01.sgy'
ASSERT VALUE last_source = 472900 WHERE df_file_name = '2026-02-11_TS-01.sgy'
ASSERT VALUE first_group = 470400 WHERE df_file_name = '2026-02-11_TS-01.sgy'
ASSERT VALUE last_group = 473500 WHERE df_file_name = '2026-02-11_TS-01.sgy'
ASSERT VALUE last_source = 472200 WHERE df_file_name = '2026-02-12_TS-02.sgy'
ASSERT VALUE northing = 6822000 WHERE df_file_name = '2026-02-12_TS-02.sgy'
ASSERT VALUE northing = 6822500 WHERE df_file_name = '2026-02-13_TS-03.sgy'
ASSERT VALUE furthest = 600 WHERE df_file_name = '2026-02-13_TS-03.sgy'
SELECT df_file_name,
       MIN(source_x)      AS first_source,
       MAX(source_x)      AS last_source,
       MIN(group_x)       AS first_group,
       MAX(group_x)       AS last_group,
       MIN(group_y)       AS northing,
       MAX(ABS("offset")) AS furthest
FROM {{zone_name}}.land_seismic.trace_headers
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 5. ELEVATIONS AND THE STATICS MADE FROM THEM
-- ============================================================================
-- Elevations were written in centimetres with a scalar of -100. Unscaled, the
-- receivers would be at 43 km.

ASSERT ROW_COUNT = 3
ASSERT VALUE lowest = 430 WHERE df_file_name = '2026-02-11_TS-01.sgy'
ASSERT VALUE highest = 444.75 WHERE df_file_name = '2026-02-11_TS-01.sgy'
ASSERT VALUE datum = 420 WHERE df_file_name = '2026-02-11_TS-01.sgy'
ASSERT VALUE mean_elevation = 437.375 WHERE df_file_name = '2026-02-11_TS-01.sgy'
ASSERT VALUE statics_ms = -9633 WHERE df_file_name = '2026-02-11_TS-01.sgy'
ASSERT VALUE mean_elevation = 437.425 WHERE df_file_name = '2026-02-12_TS-02.sgy'
ASSERT VALUE statics_ms = -6035 WHERE df_file_name = '2026-02-12_TS-02.sgy'
ASSERT VALUE mean_elevation = 437.4271 WHERE df_file_name = '2026-02-13_TS-03.sgy'
ASSERT VALUE statics_ms = -5795 WHERE df_file_name = '2026-02-13_TS-03.sgy'
SELECT df_file_name,
       MIN(receiver_elevation)                        AS lowest,
       MAX(receiver_elevation)                        AS highest,
       MIN(receiver_datum_elevation)                  AS datum,
       ROUND(AVG(receiver_elevation), 4)              AS mean_elevation,
       SUM(source_static_ms + receiver_static_ms)     AS statics_ms
FROM {{zone_name}}.land_seismic.trace_headers
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 6. ONE TRACE, FIELD BY FIELD
-- ============================================================================
-- The tenth channel of the second shot of TS-01.

ASSERT ROW_COUNT = 1
ASSERT VALUE energy_source_point = 1002
ASSERT VALUE ensemble = 5011
ASSERT VALUE trace_id = 1
ASSERT VALUE trace_offset = -150
ASSERT VALUE receiver_elevation = 431.25
ASSERT VALUE source_elevation = 432.75
ASSERT VALUE source_x = 471100
ASSERT VALUE group_x = 470950
ASSERT VALUE weathering_velocity = 820
ASSERT VALUE source_static_ms = -7
ASSERT VALUE receiver_static_ms = -6
ASSERT VALUE minute = 15
ASSERT VALUE low_cut_hz = 6
SELECT energy_source_point,
       ensemble,
       trace_id,
       "offset"              AS trace_offset,
       receiver_elevation,
       source_elevation,
       source_x,
       group_x,
       weathering_velocity,
       source_static_ms,
       receiver_static_ms,
       "minute",
       low_cut_hz
FROM {{zone_name}}.land_seismic.trace_headers
WHERE df_file_name = '2026-02-11_TS-01.sgy'
  AND field_record = 101
  AND trace_number = 10;


-- ============================================================================
-- 7. THE DEAD CHANNEL
-- ============================================================================
-- Trace identification code 2 is a dead trace: channel 8 of every shot. The
-- amplitudes agree, to the last sample. 45 traces, 5400 samples, and not one of
-- them is anything but zero.

ASSERT ROW_COUNT = 2
ASSERT VALUE samples = 122760 WHERE trace_id = 1
ASSERT VALUE energy = 29138.344 WHERE trace_id = 1
ASSERT VALUE samples = 5400 WHERE trace_id = 2
ASSERT VALUE energy = 0 WHERE trace_id = 2
SELECT trace_id,
       COUNT(*)                                          AS samples,
       ROUND(SUM(ABS(CAST(amplitude AS DOUBLE))), 3)     AS energy
FROM {{zone_name}}.land_seismic.samples
GROUP BY trace_id
ORDER BY trace_id;


-- ============================================================================
-- 8. A DELAY THAT MOVES THE CLOCK
-- ============================================================================
-- Line TS-03 started recording 40 ms after the sweep, and its first sample is
-- at 40 ms. Taken for zero, every reflection of the line would be 40 ms shallow.

ASSERT ROW_COUNT = 3
ASSERT VALUE first_ms = 0 WHERE df_file_name = '2026-02-11_TS-01.sgy'
ASSERT VALUE last_ms = 476 WHERE df_file_name = '2026-02-11_TS-01.sgy'
ASSERT VALUE first_ms = 0 WHERE df_file_name = '2026-02-12_TS-02.sgy'
ASSERT VALUE first_ms = 40 WHERE df_file_name = '2026-02-13_TS-03.sgy'
ASSERT VALUE last_ms = 516 WHERE df_file_name = '2026-02-13_TS-03.sgy'
ASSERT VALUE samples = 34560 WHERE df_file_name = '2026-02-13_TS-03.sgy'
ASSERT VALUE highest = 1.2679 WHERE df_file_name = '2026-02-13_TS-03.sgy'
ASSERT VALUE lowest = -1.3 WHERE df_file_name = '2026-02-12_TS-02.sgy'
SELECT df_file_name,
       MIN(time_ms)                                   AS first_ms,
       MAX(time_ms)                                   AS last_ms,
       COUNT(*)                                       AS samples,
       ROUND(MAX(CAST(amplitude AS DOUBLE)), 4)       AS highest,
       ROUND(MIN(CAST(amplitude AS DOUBLE)), 4)       AS lowest
FROM {{zone_name}}.land_seismic.samples
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 9. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.land_seismic.shot_qc
SELECT h.df_file_name                                          AS source_file,
       CAST(h.field_record AS BIGINT)                          AS field_record,
       CAST(MIN(h.energy_source_point) AS BIGINT)              AS shot_point,
       COUNT(*)                                                AS traces,
       COUNT(*) FILTER (WHERE h.trace_id = 2)                  AS dead_traces,
       CAST(MIN(h."hour") * 60 + MIN(h."minute") AS BIGINT)    AS shot_minute,
       ROUND(AVG(h.receiver_elevation), 4)                     AS mean_elevation,
       COUNT(*) = 24                                           AS is_complete
FROM {{zone_name}}.land_seismic.trace_headers h
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.land_seismic.shot_qc q
    WHERE q.source_file = h.df_file_name
)
GROUP BY h.df_file_name, h.field_record;


-- ============================================================================
-- 10. LOADER: THE SAME LINES AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.land_seismic.shot_qc
SELECT h.df_file_name                                          AS source_file,
       CAST(h.field_record AS BIGINT)                          AS field_record,
       CAST(MIN(h.energy_source_point) AS BIGINT)              AS shot_point,
       COUNT(*)                                                AS traces,
       COUNT(*) FILTER (WHERE h.trace_id = 2)                  AS dead_traces,
       CAST(MIN(h."hour") * 60 + MIN(h."minute") AS BIGINT)    AS shot_minute,
       ROUND(AVG(h.receiver_elevation), 4)                     AS mean_elevation,
       COUNT(*) = 24                                           AS is_complete
FROM {{zone_name}}.land_seismic.trace_headers h
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.land_seismic.shot_qc q
    WHERE q.source_file = h.df_file_name
)
GROUP BY h.df_file_name, h.field_record;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================
-- 45 shots once each. One is short, the last of TS-02, with 12 of 24 traces.
-- Every shot has its dead channel, the short one too: channel 8 came before
-- the transfer stopped.

ASSERT ROW_COUNT = 1
ASSERT VALUE shots = 45
ASSERT VALUE traces = 1068
ASSERT VALUE dead = 45
ASSERT VALUE complete = 44
ASSERT VALUE short_traces = 12
ASSERT VALUE first_minute = 360
ASSERT VALUE last_minute = 645
SELECT COUNT(*)                                              AS shots,
       SUM(traces)                                           AS traces,
       SUM(dead_traces)                                      AS dead,
       COUNT(*) FILTER (WHERE is_complete)                   AS complete,
       MIN(CASE WHEN NOT is_complete THEN traces END)        AS short_traces,
       MIN(shot_minute)                                      AS first_minute,
       MAX(shot_minute)                                      AS last_minute
FROM {{zone_name}}.land_seismic.shot_qc;
