-- ============================================================================
-- Raw Positioning QC: IOGP P2/11 Sail Lines - Verification
-- ============================================================================
-- Two sail lines of raw positioning:
--
--   2026-08-03  HW26M-1001   shot points 1001 to 1060, 945 fields
--   2026-08-04  HW26M-1002   shot points 2001 to 2050, 806 fields
--
-- The records, as IOGP report 483-2 defines them:
--
--   E2,1,0,0  general event: 7 acquisition point number, 9 time
--   E2,1,0,1  event attributes: 7 acquisition point number, 10 time,
--             13 an Additional Field List of network unit variance, degrees
--             of freedom and misclosure, semicolon separated in ONE field
--   T2,0,5,2  realtime tidal correction: 5 port, 6 time, 7 correction
--
-- Three properties of P2/11 decide whether a reader gets it right, and all
-- three are asserted here:
--
--   1. The header is data: it defines the line, the time system and the
--      record layouts, and comes back beside the observations.
--   2. The field number is the specification's own, so a pivot can be
--      written straight from the document.
--   3. An Additional Field List is ONE field. Split by the reader, every
--      field number after it would stop matching the document.
--
-- Every expected value was computed by compute_proofs.py, a second P2/11
-- reader written from IOGP report 483-2 rather than from the engine's.
-- ============================================================================


-- ============================================================================
-- 1. WHAT DISCOVER DECIDED
-- ============================================================================
-- P2/11 shares its HC common header with P1/11 and P6/11; the H2 records are
-- what identify it.

DISCOVER {{zone_name}}.survey_positioning.positioning
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true)
    PRINT;


-- ============================================================================
-- 2. RECORDS PER TAG, PER LINE
-- ============================================================================
-- Nine record types per file. Line 1001 has 59 events for its 60 shot
-- points; line 1002 has all 50. Each event carries one E2,1,0,1 quality
-- record, and the tide is logged every ten shots.

ASSERT ROW_COUNT = 18
ASSERT VALUE records = 59 WHERE df_file_name = '2026-08-03_hw26m_1001.p211' AND record_tag = 'E2,1,0,0'
ASSERT VALUE records = 59 WHERE df_file_name = '2026-08-03_hw26m_1001.p211' AND record_tag = 'E2,1,0,1'
ASSERT VALUE records = 6 WHERE df_file_name = '2026-08-03_hw26m_1001.p211' AND record_tag = 'T2,0,5,2'
ASSERT VALUE records = 50 WHERE df_file_name = '2026-08-04_hw26m_1002.p211' AND record_tag = 'E2,1,0,0'
ASSERT VALUE records = 5 WHERE df_file_name = '2026-08-04_hw26m_1002.p211' AND record_tag = 'T2,0,5,2'
ASSERT VALUE fields_per_record = 9 WHERE df_file_name = '2026-08-04_hw26m_1002.p211' AND record_tag = 'E2,1,0,1'
ASSERT VALUE fields_per_record = 6 WHERE df_file_name = '2026-08-04_hw26m_1002.p211' AND record_tag = 'E2,1,0,0'
ASSERT VALUE record_class = 'H2' WHERE df_file_name = '2026-08-03_hw26m_1001.p211' AND record_tag = 'H2,0,5,0'
SELECT df_file_name,
       record_class,
       record_tag,
       COUNT(DISTINCT occurrence)                          AS records,
       COUNT(*) / COUNT(DISTINCT occurrence)               AS fields_per_record
FROM {{zone_name}}.survey_positioning.positioning
GROUP BY df_file_name, record_class, record_tag
ORDER BY df_file_name, record_tag;


-- The header half and the observation half of each file. 36 header fields
-- define the line, the time system, the attribute layout and the tide port;
-- everything else is what the vessel measured.

ASSERT ROW_COUNT = 2
ASSERT VALUE fields = 945 WHERE df_file_name = '2026-08-03_hw26m_1001.p211'
ASSERT VALUE fields = 806 WHERE df_file_name = '2026-08-04_hw26m_1002.p211'
ASSERT VALUE header_fields = 36 WHERE df_file_name = '2026-08-03_hw26m_1001.p211'
ASSERT VALUE header_fields = 36 WHERE df_file_name = '2026-08-04_hw26m_1002.p211'
ASSERT VALUE observation_fields = 909 WHERE df_file_name = '2026-08-03_hw26m_1001.p211'
ASSERT VALUE observation_fields = 770 WHERE df_file_name = '2026-08-04_hw26m_1002.p211'
SELECT df_file_name,
       COUNT(*)                                                     AS fields,
       COUNT(*) FILTER (WHERE record_class IN ('HC', 'H2'))         AS header_fields,
       COUNT(*) FILTER (WHERE record_class IN ('E2', 'T2'))         AS observation_fields
FROM {{zone_name}}.survey_positioning.positioning
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 3. AN ADDITIONAL FIELD LIST IS ONE FIELD
-- ============================================================================
-- `1.08;3444;3.29` is field 13 of an E2,1,0,1 record, whole. It has no
-- numeric value, because it is three numbers and not one. The header that
-- DEFINES those three items carries semicolon lists of its own, in fields 11
-- to 13 of HC,2,1,3.

ASSERT ROW_COUNT = 1
ASSERT VALUE semicolon_fields = 115
ASSERT VALUE quality_lists = 109
ASSERT VALUE quality_lists_with_a_value = 0
ASSERT VALUE last_attribute_field = 13
ASSERT VALUE header_definitions = 6
SELECT COUNT(*) FILTER (WHERE text LIKE '%;%')                                     AS semicolon_fields,
       COUNT(*) FILTER (WHERE record_tag = 'E2,1,0,1' AND field_number = 13)       AS quality_lists,
       COUNT(value) FILTER (WHERE record_tag = 'E2,1,0,1' AND field_number = 13)   AS quality_lists_with_a_value,
       MAX(CASE WHEN record_tag = 'E2,1,0,1' THEN field_number END)                AS last_attribute_field,
       COUNT(*) FILTER (WHERE record_tag = 'HC,2,1,3' AND field_number >= 11)      AS header_definitions
FROM {{zone_name}}.survey_positioning.positioning;


ASSERT ROW_COUNT = 3
ASSERT VALUE text = '2;1;Network Unit Variance;4' WHERE field_number = 11
ASSERT VALUE text = '4;1;Network Degrees of Freedom;4' WHERE field_number = 12
ASSERT VALUE text = '7;1;Misclosure;1' WHERE field_number = 13
SELECT field_number,
       text
FROM {{zone_name}}.survey_positioning.positioning
WHERE df_file_name = '2026-08-03_hw26m_1001.p211'
  AND record_tag = 'HC,2,1,3'
  AND field_number >= 11
ORDER BY field_number;


-- ============================================================================
-- 4. THE SHOT EVENTS, AND THE ONE THAT DID NOT HAPPEN
-- ============================================================================
-- E2,1,0,0 pivoted into shots: field 7 is the acquisition point number and
-- field 9 the time. Line 1001 jumps from 1036 to 1038, and the clock agrees:
-- that interval is 12.5 seconds where every other is 6.25. The gun
-- controller skipped shot point 1037.

ASSERT ROW_COUNT = 1
ASSERT VALUE after_shot_point = 1036
ASSERT VALUE next_shot_point = 1038
ASSERT VALUE interval_s = 12.5
ASSERT VALUE df_file_name = '2026-08-03_hw26m_1001.p211'
WITH shots AS (
    SELECT df_file_name,
           occurrence,
           CAST(MAX(CASE WHEN field_number = 7 THEN value END) AS BIGINT)  AS shot_point,
           MAX(CASE WHEN field_number = 9 THEN text END)                   AS shot_time
    FROM {{zone_name}}.survey_positioning.positioning
    WHERE record_tag = 'E2,1,0,0'
    GROUP BY df_file_name, occurrence
),
timed AS (
    SELECT df_file_name,
           shot_point,
           CAST(SUBSTR(shot_time, 12, 2) AS INT) * 3600
             + CAST(SUBSTR(shot_time, 15, 2) AS INT) * 60
             + CAST(SUBSTR(shot_time, 18) AS DOUBLE)                        AS seconds_of_day
    FROM shots
),
stepped AS (
    SELECT df_file_name,
           shot_point,
           LEAD(shot_point) OVER (PARTITION BY df_file_name ORDER BY shot_point)       AS next_shot_point,
           LEAD(seconds_of_day) OVER (PARTITION BY df_file_name ORDER BY shot_point)
             - seconds_of_day                                                          AS interval_s
    FROM timed
)
SELECT df_file_name,
       shot_point        AS after_shot_point,
       next_shot_point,
       interval_s
FROM stepped
WHERE next_shot_point - shot_point <> 1;


ASSERT ROW_COUNT = 2
ASSERT VALUE shots = 59 WHERE df_file_name = '2026-08-03_hw26m_1001.p211'
ASSERT VALUE shots = 50 WHERE df_file_name = '2026-08-04_hw26m_1002.p211'
ASSERT VALUE first_shot_point = 1001 WHERE df_file_name = '2026-08-03_hw26m_1001.p211'
ASSERT VALUE last_shot_point = 2050 WHERE df_file_name = '2026-08-04_hw26m_1002.p211'
ASSERT VALUE first_time = '2026:08:03:14:05:00.00' WHERE df_file_name = '2026-08-03_hw26m_1001.p211'
ASSERT VALUE last_time = '2026:08:04:09:45:06.25' WHERE df_file_name = '2026-08-04_hw26m_1002.p211'
ASSERT VALUE blank_additional_fields = 59 WHERE df_file_name = '2026-08-03_hw26m_1001.p211'
SELECT df_file_name,
       COUNT(DISTINCT occurrence)                                                  AS shots,
       CAST(MIN(CASE WHEN field_number = 7 THEN value END) AS BIGINT)              AS first_shot_point,
       CAST(MAX(CASE WHEN field_number = 7 THEN value END) AS BIGINT)              AS last_shot_point,
       MIN(CASE WHEN field_number = 9 THEN text END)                               AS first_time,
       MAX(CASE WHEN field_number = 9 THEN text END)                               AS last_time,
       COUNT(*) FILTER (WHERE field_number = 10 AND text IS NULL)                  AS blank_additional_fields
FROM {{zone_name}}.survey_positioning.positioning
WHERE record_tag = 'E2,1,0,0'
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 5. THE NARROWED TABLE JOINS BACK ON OCCURRENCE
-- ============================================================================
-- network_qc holds only E2,1,0,1. An occurrence is counted per tag across the
-- whole file, so it means the same record in both tables and the two join on
-- it field for field: 109 quality records, 981 fields, not one mismatch.
-- Shot point 1040 is occurrence 38 on line 1001, one less than its position
-- in the line would suggest, because 1037 was never shot.

ASSERT ROW_COUNT = 1
ASSERT VALUE narrowed_fields = 981
ASSERT VALUE other_tags = 0
ASSERT VALUE matched_fields = 981
ASSERT VALUE mismatched_fields = 0
SELECT COUNT(*)                                                         AS narrowed_fields,
       COUNT(*) FILTER (WHERE n.record_tag <> 'E2,1,0,1')               AS other_tags,
       COUNT(p.record_tag)                                              AS matched_fields,
       COUNT(*) FILTER (WHERE p.text IS DISTINCT FROM n.text)           AS mismatched_fields
FROM {{zone_name}}.survey_positioning.network_qc n
LEFT JOIN {{zone_name}}.survey_positioning.positioning p
  ON p.df_file_name = n.df_file_name
 AND p.record_tag = n.record_tag
 AND p.occurrence = n.occurrence
 AND p.field_number = n.field_number;


ASSERT ROW_COUNT = 1
ASSERT VALUE occurrence = 38
SELECT occurrence
FROM {{zone_name}}.survey_positioning.network_qc
WHERE df_file_name = '2026-08-03_hw26m_1001.p211'
  AND field_number = 7
  AND value = 1040;


-- ============================================================================
-- 6. LOAD LINE HW26M-1001 INTO THE SHOT QC TABLE
-- ============================================================================
-- One row per E2,1,0,1 record. The sail line name is read from the file's
-- own H2,0,0,1 Acquisition Line Details record, field 7, and the quality
-- list is split here, in SQL, where the field number no longer matters.

INSERT INTO {{zone_name}}.survey_positioning.shot_qc
WITH line_names AS (
    SELECT df_file_name, text AS sail_line
    FROM {{zone_name}}.survey_positioning.positioning
    WHERE record_tag = 'H2,0,0,1' AND field_number = 7
),
records AS (
    SELECT df_file_name,
           occurrence,
           CAST(MAX(CASE WHEN field_number = 7 THEN value END) AS BIGINT)  AS shot_point,
           MAX(CASE WHEN field_number = 10 THEN text END)                  AS shot_time,
           MAX(CASE WHEN field_number = 13 THEN text END)                  AS quality
    FROM {{zone_name}}.survey_positioning.network_qc
    WHERE df_file_name = '2026-08-03_hw26m_1001.p211'
    GROUP BY df_file_name, occurrence
)
SELECT l.sail_line,
       '2026-08-03'                                                AS delivered_on,
       r.df_file_name                                              AS source_file,
       r.shot_point,
       r.shot_time,
       CAST(split_part(r.quality, ';', 1) AS DOUBLE)               AS unit_variance,
       CAST(split_part(r.quality, ';', 2) AS BIGINT)               AS degrees_of_freedom,
       CAST(split_part(r.quality, ';', 3) AS DOUBLE)               AS misclosure_m,
       CAST(split_part(r.quality, ';', 1) AS DOUBLE) > 2.0         AS flagged
FROM records r
JOIN line_names l ON l.df_file_name = r.df_file_name
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.survey_positioning.shot_qc s
    WHERE s.source_file = r.df_file_name
);


-- ============================================================================
-- 7. LINE HW26M-1001 LANDED
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE shots = 59
ASSERT VALUE sail_line = 'HW26M-1001'
SELECT COUNT(*)         AS shots,
       MIN(sail_line)   AS sail_line
FROM {{zone_name}}.survey_positioning.shot_qc;


-- ============================================================================
-- 8. THE SAME LOAD AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.survey_positioning.shot_qc
WITH line_names AS (
    SELECT df_file_name, text AS sail_line
    FROM {{zone_name}}.survey_positioning.positioning
    WHERE record_tag = 'H2,0,0,1' AND field_number = 7
),
records AS (
    SELECT df_file_name,
           occurrence,
           CAST(MAX(CASE WHEN field_number = 7 THEN value END) AS BIGINT)  AS shot_point,
           MAX(CASE WHEN field_number = 10 THEN text END)                  AS shot_time,
           MAX(CASE WHEN field_number = 13 THEN text END)                  AS quality
    FROM {{zone_name}}.survey_positioning.network_qc
    WHERE df_file_name = '2026-08-03_hw26m_1001.p211'
    GROUP BY df_file_name, occurrence
)
SELECT l.sail_line,
       '2026-08-03'                                                AS delivered_on,
       r.df_file_name                                              AS source_file,
       r.shot_point,
       r.shot_time,
       CAST(split_part(r.quality, ';', 1) AS DOUBLE)               AS unit_variance,
       CAST(split_part(r.quality, ';', 2) AS BIGINT)               AS degrees_of_freedom,
       CAST(split_part(r.quality, ';', 3) AS DOUBLE)               AS misclosure_m,
       CAST(split_part(r.quality, ';', 1) AS DOUBLE) > 2.0         AS flagged
FROM records r
JOIN line_names l ON l.df_file_name = r.df_file_name
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.survey_positioning.shot_qc s
    WHERE s.source_file = r.df_file_name
);


-- ============================================================================
-- 9. THE RE-RUN ADDED NOTHING
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE shots = 59
SELECT COUNT(*) AS shots
FROM {{zone_name}}.survey_positioning.shot_qc;


-- ============================================================================
-- 10. LOAD LINE HW26M-1002
-- ============================================================================

INSERT INTO {{zone_name}}.survey_positioning.shot_qc
WITH line_names AS (
    SELECT df_file_name, text AS sail_line
    FROM {{zone_name}}.survey_positioning.positioning
    WHERE record_tag = 'H2,0,0,1' AND field_number = 7
),
records AS (
    SELECT df_file_name,
           occurrence,
           CAST(MAX(CASE WHEN field_number = 7 THEN value END) AS BIGINT)  AS shot_point,
           MAX(CASE WHEN field_number = 10 THEN text END)                  AS shot_time,
           MAX(CASE WHEN field_number = 13 THEN text END)                  AS quality
    FROM {{zone_name}}.survey_positioning.network_qc
    WHERE df_file_name = '2026-08-04_hw26m_1002.p211'
    GROUP BY df_file_name, occurrence
)
SELECT l.sail_line,
       '2026-08-04'                                                AS delivered_on,
       r.df_file_name                                              AS source_file,
       r.shot_point,
       r.shot_time,
       CAST(split_part(r.quality, ';', 1) AS DOUBLE)               AS unit_variance,
       CAST(split_part(r.quality, ';', 2) AS BIGINT)               AS degrees_of_freedom,
       CAST(split_part(r.quality, ';', 3) AS DOUBLE)               AS misclosure_m,
       CAST(split_part(r.quality, ';', 1) AS DOUBLE) > 2.0         AS flagged
FROM records r
JOIN line_names l ON l.df_file_name = r.df_file_name
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.survey_positioning.shot_qc s
    WHERE s.source_file = r.df_file_name
);


-- ============================================================================
-- 11. THE SHOTS THAT FAIL QC
-- ============================================================================
-- A network unit variance above 2 says the adjusted position does not fit
-- its observations. Six consecutive shots on line 1002, 2031 to 2036, while
-- a tail buoy's positioning was out: the misclosure climbs from 6.4 to 8.15 m
-- and the degrees of freedom drop, because the buoy's observations are
-- missing from the network.

ASSERT ROW_COUNT = 6
ASSERT VALUE unit_variance = 2.1 WHERE shot_point = 2031
ASSERT VALUE unit_variance = 2.45 WHERE shot_point = 2036
ASSERT VALUE misclosure_m = 6.4 WHERE shot_point = 2031
ASSERT VALUE misclosure_m = 8.15 WHERE shot_point = 2036
ASSERT VALUE degrees_of_freedom = 3399 WHERE shot_point = 2031
ASSERT VALUE sail_line = 'HW26M-1002' WHERE shot_point = 2033
SELECT sail_line,
       shot_point,
       shot_time,
       unit_variance,
       degrees_of_freedom,
       misclosure_m
FROM {{zone_name}}.survey_positioning.shot_qc
WHERE flagged
ORDER BY shot_point;


-- ============================================================================
-- 12. THE TIDE
-- ============================================================================
-- T2,0,5,2 field 7 is the realtime tidal correction at the port named in the
-- H2,0,5,0 header: Stavanger, port 1.

ASSERT ROW_COUNT = 2
ASSERT VALUE readings = 6 WHERE df_file_name = '2026-08-03_hw26m_1001.p211'
ASSERT VALUE min_correction_m = 0.84 WHERE df_file_name = '2026-08-03_hw26m_1001.p211'
ASSERT VALUE max_correction_m = 0.99 WHERE df_file_name = '2026-08-03_hw26m_1001.p211'
ASSERT VALUE readings = 5 WHERE df_file_name = '2026-08-04_hw26m_1002.p211'
ASSERT VALUE max_correction_m = 1.24 WHERE df_file_name = '2026-08-04_hw26m_1002.p211'
ASSERT VALUE port = 'Stavanger' WHERE df_file_name = '2026-08-04_hw26m_1002.p211'
WITH ports AS (
    SELECT df_file_name, text AS port
    FROM {{zone_name}}.survey_positioning.positioning
    WHERE record_tag = 'H2,0,5,0' AND field_number = 7
)
SELECT t.df_file_name,
       MIN(p.port)                                                  AS port,
       COUNT(DISTINCT t.occurrence)                                 AS readings,
       MIN(CASE WHEN t.field_number = 7 THEN t.value END)           AS min_correction_m,
       MAX(CASE WHEN t.field_number = 7 THEN t.value END)           AS max_correction_m
FROM {{zone_name}}.survey_positioning.positioning t
JOIN ports p ON p.df_file_name = t.df_file_name
WHERE t.record_tag = 'T2,0,5,2'
GROUP BY t.df_file_name
ORDER BY t.df_file_name;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================
-- The line acceptance sheet: per sail line, the shots, the shot points the
-- line spans and how many of them were never shot, the shots that fail QC,
-- and the worst and average network quality. Line 1001 is accepted with one
-- missed shot; line 1002 goes back for a reshoot of 2031 to 2036.

ASSERT ROW_COUNT = 2
ASSERT VALUE shots = 59 WHERE sail_line = 'HW26M-1001'
ASSERT VALUE shots = 50 WHERE sail_line = 'HW26M-1002'
ASSERT VALUE missed_shot_points = 1 WHERE sail_line = 'HW26M-1001'
ASSERT VALUE missed_shot_points = 0 WHERE sail_line = 'HW26M-1002'
ASSERT VALUE failed_qc = 0 WHERE sail_line = 'HW26M-1001'
ASSERT VALUE failed_qc = 6 WHERE sail_line = 'HW26M-1002'
ASSERT VALUE worst_unit_variance = 1.22 WHERE sail_line = 'HW26M-1001'
ASSERT VALUE worst_unit_variance = 2.45 WHERE sail_line = 'HW26M-1002'
ASSERT VALUE worst_misclosure_m = 3.7 WHERE sail_line = 'HW26M-1001'
ASSERT VALUE worst_misclosure_m = 8.15 WHERE sail_line = 'HW26M-1002'
ASSERT VALUE fewest_degrees_of_freedom = 3440 WHERE sail_line = 'HW26M-1001'
ASSERT VALUE fewest_degrees_of_freedom = 3398 WHERE sail_line = 'HW26M-1002'
ASSERT VALUE mean_unit_variance = 1.11 WHERE sail_line = 'HW26M-1001'
ASSERT VALUE mean_unit_variance = 1.25 WHERE sail_line = 'HW26M-1002'
SELECT sail_line,
       MIN(delivered_on)                                             AS delivered_on,
       COUNT(*)                                                      AS shots,
       MAX(shot_point) - MIN(shot_point) + 1 - COUNT(*)              AS missed_shot_points,
       COUNT(*) FILTER (WHERE flagged)                               AS failed_qc,
       MAX(unit_variance)                                            AS worst_unit_variance,
       MAX(misclosure_m)                                             AS worst_misclosure_m,
       MIN(degrees_of_freedom)                                       AS fewest_degrees_of_freedom,
       ROUND(AVG(unit_variance), 2)                                  AS mean_unit_variance
FROM {{zone_name}}.survey_positioning.shot_qc
GROUP BY sail_line
ORDER BY sail_line;
