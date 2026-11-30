-- ============================================================================
-- Realtime Drilling Log Feeds - Verification
-- ============================================================================
-- Three versions of WITSML, 419 steps that arrived whole of 420.
--
-- Every expected value was computed by libxml2 (through lxml) and DuckDB from
-- the files this demo ships (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. THREE FEEDS, ONE TABLE
-- ============================================================================

ASSERT ROW_COUNT = 3
ASSERT VALUE steps = 160 WHERE wellbore = 'A-12 HT2'
ASSERT VALUE top_m = 1500 WHERE wellbore = 'A-12 HT2'
ASSERT VALUE base_m = 1579.5 WHERE wellbore = 'A-12 HT2'
ASSERT VALUE steps = 139 WHERE wellbore = 'B-4 A'
ASSERT VALUE top_m = 2100 WHERE wellbore = 'B-4 A'
ASSERT VALUE base_m = 2169.5 WHERE wellbore = 'B-4 A'
ASSERT VALUE steps = 120 WHERE wellbore = 'C-9 AY1'
ASSERT VALUE top_m = 2800 WHERE wellbore = 'C-9 AY1'
ASSERT VALUE base_m = 2859.5 WHERE wellbore = 'C-9 AY1'
SELECT wellbore_name  AS wellbore,
       COUNT(*)       AS steps,
       MIN(dept)      AS top_m,
       MAX(dept)      AS base_m
FROM {{zone_name}}.realtime_ops.drilling_logs
GROUP BY wellbore_name
ORDER BY wellbore_name;


-- ============================================================================
-- 2. EVERY VALUE UNDER ITS OWN CURVE
-- ============================================================================
-- B-4 A at 2128.0 m, whose values are listed in another order than its curves
-- are declared: 9.1 m/h, 12.9 tonnes, 17.72 kN.m and 1.9 percent.

ASSERT ROW_COUNT = 4
ASSERT VALUE rop = 23.85 WHERE dept = 1520
ASSERT VALUE wob = 12 WHERE dept = 1520
ASSERT VALUE tq IS NULL WHERE dept = 1520
ASSERT VALUE gas = 2.05 WHERE dept = 1520
ASSERT VALUE rop = 9.1 WHERE dept = 2128
ASSERT VALUE wob = 12.9 WHERE dept = 2128
ASSERT VALUE tq = 17.72 WHERE dept = 2128
ASSERT VALUE gas = 1.9 WHERE dept = 2128
ASSERT VALUE rop = 9.84 WHERE dept = 2129
ASSERT VALUE rop = 9.1 WHERE dept = 2805.5
ASSERT VALUE wob IS NULL WHERE dept = 2805.5
ASSERT VALUE tq = 9.03 WHERE dept = 2805.5
SELECT dept, rop, wob, tq, gas
FROM {{zone_name}}.realtime_ops.drilling_logs
WHERE (wellbore_name = 'A-12 HT2' AND dept = 1520)
   OR (wellbore_name = 'B-4 A' AND dept IN (2128, 2129))
   OR (wellbore_name = 'C-9 AY1' AND dept = 2805.5)
ORDER BY dept;


-- ============================================================================
-- 3. WHAT IS MISSING AND WHY
-- ============================================================================
-- Four kinds of absence, all null. A-12 has no torque curve. Its gas trap was
-- bypassed for ten steps, which the log writes as its null value. B-4 A has a
-- null of its own for the torque, -1, which as a torque would be a number. C-9
-- leaves a JSON null where the weight on bit was not measured.

ASSERT ROW_COUNT = 3
ASSERT VALUE live_tq = 0 WHERE wellbore = 'A-12 HT2'
ASSERT VALUE live_gas = 150 WHERE wellbore = 'A-12 HT2'
ASSERT VALUE live_tq = 133 WHERE wellbore = 'B-4 A'
ASSERT VALUE live_wob = 139 WHERE wellbore = 'B-4 A'
ASSERT VALUE live_gas = 139 WHERE wellbore = 'B-4 A'
ASSERT VALUE live_wob = 114 WHERE wellbore = 'C-9 AY1'
ASSERT VALUE live_tq = 120 WHERE wellbore = 'C-9 AY1'
SELECT wellbore_name  AS wellbore,
       COUNT(rop)     AS live_rop,
       COUNT(wob)     AS live_wob,
       COUNT(tq)      AS live_tq,
       COUNT(gas)     AS live_gas
FROM {{zone_name}}.realtime_ops.drilling_logs
GROUP BY wellbore_name
ORDER BY wellbore_name;


-- ============================================================================
-- 4. THE TORN ROW
-- ============================================================================
-- The step at 2128.5 m had three values. It is left out, and the steps on both
-- sides of it are there.

ASSERT ROW_COUNT = 1
ASSERT VALUE torn_step = 0
ASSERT VALUE before_it = 1
ASSERT VALUE after_it = 1
SELECT COUNT(*) FILTER (WHERE dept = 2128.5)  AS torn_step,
       COUNT(*) FILTER (WHERE dept = 2128)    AS before_it,
       COUNT(*) FILTER (WHERE dept = 2129)    AS after_it
FROM {{zone_name}}.realtime_ops.drilling_logs
WHERE wellbore_name = 'B-4 A';


-- ============================================================================
-- 5. THE FEEDS COMPARED
-- ============================================================================

ASSERT ROW_COUNT = 3
ASSERT VALUE mean_rop = 17.3024 WHERE wellbore = 'A-12 HT2'
ASSERT VALUE mean_gas = 1.525 WHERE wellbore = 'A-12 HT2'
ASSERT VALUE mean_rop = 17.8223 WHERE wellbore = 'B-4 A'
ASSERT VALUE mean_tq = 13.8074 WHERE wellbore = 'B-4 A'
ASSERT VALUE mean_gas = 1.5291 WHERE wellbore = 'B-4 A'
ASSERT VALUE mean_wob = 11.5 WHERE wellbore = 'C-9 AY1'
ASSERT VALUE mean_tq = 13.7792 WHERE wellbore = 'C-9 AY1'
ASSERT VALUE wob_per_rop = 0.76315 WHERE wellbore = 'A-12 HT2'
ASSERT VALUE wob_per_rop = 0.73572 WHERE wellbore = 'B-4 A'
ASSERT VALUE wob_per_rop = 0.75984 WHERE wellbore = 'C-9 AY1'
SELECT wellbore_name             AS wellbore,
       ROUND(AVG(rop), 4)        AS mean_rop,
       ROUND(AVG(wob), 4)        AS mean_wob,
       ROUND(AVG(tq), 4)         AS mean_tq,
       ROUND(AVG(gas), 4)        AS mean_gas,
       ROUND(AVG(wob / rop), 5)  AS wob_per_rop
FROM {{zone_name}}.realtime_ops.drilling_logs
GROUP BY wellbore_name
ORDER BY wellbore_name;


-- ============================================================================
-- 6. GAS SHOWS
-- ============================================================================

ASSERT ROW_COUNT = 3
ASSERT RESULT SET INCLUDES ('A-12 HT2', 25, 1501), ('B-4 A', 23, 2101), ('C-9 AY1', 20, 2801)
ASSERT VALUE shows = 25 WHERE wellbore = 'A-12 HT2'
ASSERT VALUE first_m = 1501 WHERE wellbore = 'A-12 HT2'
ASSERT VALUE shows = 23 WHERE wellbore = 'B-4 A'
ASSERT VALUE first_m = 2101 WHERE wellbore = 'B-4 A'
ASSERT VALUE shows = 20 WHERE wellbore = 'C-9 AY1'
ASSERT VALUE first_m = 2801 WHERE wellbore = 'C-9 AY1'
SELECT wellbore_name  AS wellbore,
       COUNT(*)       AS shows,
       MIN(dept)      AS first_m
FROM {{zone_name}}.realtime_ops.drilling_logs
WHERE gas > 2
GROUP BY wellbore_name
ORDER BY wellbore_name;


-- ============================================================================
-- 7. ONE ROW PER VALUE
-- ============================================================================
-- Two curves of the five, for a trend display: 419 rates and 409 gas readings
-- that are not null.

ASSERT ROW_COUNT = 2
ASSERT VALUE live = 419 WHERE curve_name = 'ROP'
ASSERT VALUE live = 409 WHERE curve_name = 'GAS'
SELECT mnemonic      AS curve_name,
       COUNT(value)  AS live
FROM {{zone_name}}.realtime_ops.curve_values
GROUP BY mnemonic
ORDER BY mnemonic;


-- ============================================================================
-- 8. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.realtime_ops.mechanics
SELECT l.wellbore_name  AS wellbore,
       l.df_file_name   AS source_file,
       l.dept           AS depth_m,
       l.rop            AS rop_m_h,
       l.wob            AS wob_tonnes,
       l.tq             AS torque_knm,
       l.gas            AS gas_percent
FROM {{zone_name}}.realtime_ops.drilling_logs l
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.realtime_ops.mechanics m
    WHERE m.source_file = l.df_file_name
);


-- ============================================================================
-- 9. LOADER: THE SAME FEEDS AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.realtime_ops.mechanics
SELECT l.wellbore_name  AS wellbore,
       l.df_file_name   AS source_file,
       l.dept           AS depth_m,
       l.rop            AS rop_m_h,
       l.wob            AS wob_tonnes,
       l.tq             AS torque_knm,
       l.gas            AS gas_percent
FROM {{zone_name}}.realtime_ops.drilling_logs l
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.realtime_ops.mechanics m
    WHERE m.source_file = l.df_file_name
);


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE steps = 419
ASSERT VALUE wellbores = 3
ASSERT VALUE shallowest = 1500
ASSERT VALUE deepest = 2859.5
ASSERT VALUE live_torque = 253
ASSERT VALUE live_values = 1494
SELECT COUNT(*)                                                                AS steps,
       COUNT(DISTINCT wellbore)                                                AS wellbores,
       MIN(depth_m)                                                            AS shallowest,
       MAX(depth_m)                                                            AS deepest,
       COUNT(torque_knm)                                                       AS live_torque,
       COUNT(rop_m_h) + COUNT(wob_tonnes) + COUNT(torque_knm) + COUNT(gas_percent)
                                                                               AS live_values
FROM {{zone_name}}.realtime_ops.mechanics;
