-- ============================================================================
-- Zipped Licence Delivery - Verification
-- ============================================================================
-- 24 shapes in the .shp, 22 licences in force.
--
-- Every expected value was computed by GDAL, GEOS and DuckDB from the archive
-- this demo ships (compute_proofs.py).
-- ============================================================================


-- ============================================================================
-- 1. THE LICENCES IN FORCE
-- ============================================================================
-- L-107 and L-119 are marked deleted in the attribute table. Their shapes are
-- still there, and are nobody's. A dBASE attribute is text on disk and text
-- here, so the numbers are cast.

ASSERT ROW_COUNT = 1
ASSERT VALUE licences = 22
ASSERT VALUE withdrawn = 0
ASSERT VALUE first_award = 1996
ASSERT VALUE last_award = 2019
ASSERT VALUE total_share = 1887.5
ASSERT VALUE operated = 14
SELECT COUNT(*)                                                         AS licences,
       COUNT(*) FILTER (WHERE licence IN ('L-107', 'L-119'))            AS withdrawn,
       MIN(CAST(awarded AS BIGINT))                                     AS first_award,
       MAX(CAST(awarded AS BIGINT))                                     AS last_award,
       SUM(CAST(share_pct AS DOUBLE))                                   AS total_share,
       SUM(CAST(operated AS BIGINT))                                    AS operated
FROM {{zone_name}}.licence_delivery.licences;


-- ============================================================================
-- 2. WHO HOLDS THEM
-- ============================================================================
-- Two of the four holders are Cyrillic, in Windows-1251, because licences.cpg
-- says so.

ASSERT ROW_COUNT = 4
ASSERT RESULT SET INCLUDES ('Нордхавет Петролеум', 6, 525), ('Печора Газ', 6, 517.5), ('Oresund Energi', 6, 510), ('Tundra Oil', 4, 335)
ASSERT VALUE licences = 6 WHERE holder = 'Нордхавет Петролеум'
ASSERT VALUE share = 525 WHERE holder = 'Нордхавет Петролеум'
ASSERT VALUE licences = 6 WHERE holder = 'Печора Газ'
ASSERT VALUE share = 517.5 WHERE holder = 'Печора Газ'
ASSERT VALUE licences = 6 WHERE holder = 'Oresund Energi'
ASSERT VALUE share = 510 WHERE holder = 'Oresund Energi'
ASSERT VALUE licences = 4 WHERE holder = 'Tundra Oil'
ASSERT VALUE share = 335 WHERE holder = 'Tundra Oil'
SELECT holder,
       COUNT(*)                                   AS licences,
       ROUND(SUM(CAST(share_pct AS DOUBLE)), 2)   AS share
FROM {{zone_name}}.licence_delivery.licences
GROUP BY holder
ORDER BY holder;


-- ============================================================================
-- 3. A HOLE IS NOT A PART
-- ============================================================================
-- The .shp has one type for all of these and leaves it to the direction of the
-- rings. L-105 has a field cut out of it: one polygon of two rings, 177 bytes of
-- well-known binary. L-102 is in two places: a multipolygon of 195. Read the
-- other way round, a hole is a second licence on top of the first.

ASSERT ROW_COUNT = 3
ASSERT VALUE wkb_bytes = 177 WHERE licence = 'L-105'
ASSERT VALUE wkb_bytes = 195 WHERE licence = 'L-102'
ASSERT VALUE wkb_bytes = 93 WHERE licence = 'L-100'
ASSERT VALUE holder = 'Печора Газ' WHERE licence = 'L-105'
ASSERT VALUE share_pct = 97.5 WHERE licence = 'L-102'
SELECT licence,
       holder,
       CAST(share_pct AS DOUBLE)              AS share_pct,
       LENGTH(ENCODE(geometry, 'hex')) / 2    AS wkb_bytes
FROM {{zone_name}}.licence_delivery.licences
WHERE licence IN ('L-100', 'L-102', 'L-105')
ORDER BY licence;


-- ============================================================================
-- 4. THE REGISTER WITHOUT THE MAP
-- ============================================================================
-- include_geometry = 'false' reads the attributes of the same 22.

ASSERT ROW_COUNT = 1
ASSERT VALUE licences = 22
ASSERT VALUE share_of_l105 = 93.75
ASSERT VALUE award_of_l123 = 2019
SELECT COUNT(*)                                                AS licences,
       MAX(CASE WHEN licence = 'L-105' THEN CAST(share_pct AS DOUBLE) END)     AS share_of_l105,
       MAX(CASE WHEN licence = 'L-123' THEN CAST(awarded AS BIGINT) END)       AS award_of_l123
FROM {{zone_name}}.licence_delivery.licence_register;


-- ============================================================================
-- 5. THE OTHER LAYER
-- ============================================================================
-- Nine pipelines, in UTF-8, out of the same archive.

ASSERT ROW_COUNT = 3
ASSERT VALUE pipelines = 3 WHERE diam_mm = 508
ASSERT VALUE pressure = 232.5 WHERE diam_mm = 508
ASSERT VALUE pressure = 240 WHERE diam_mm = 610
ASSERT VALUE pressure = 247.5 WHERE diam_mm = 712
ASSERT VALUE first_name = 'Труба 1' WHERE diam_mm = 508
ASSERT VALUE first_name = 'Труба 2' WHERE diam_mm = 610
ASSERT VALUE first_name = 'Труба 3' WHERE diam_mm = 712
SELECT CAST(diam_mm AS BIGINT)            AS diam_mm,
       COUNT(*)                           AS pipelines,
       SUM(CAST(press_bar AS DOUBLE))     AS pressure,
       MIN(name)                          AS first_name
FROM {{zone_name}}.licence_delivery.pipelines
GROUP BY diam_mm
ORDER BY diam_mm;


-- ============================================================================
-- 6. ONE PIPELINE
-- ============================================================================
-- Its three points, to the bit. A line of a shapefile may have parts, so it is a
-- multi line string here even where it has one, and a column has one type.

ASSERT ROW_COUNT = 1
ASSERT VALUE diam_mm = 610
ASSERT VALUE press_bar = 80
ASSERT VALUE coordinates = '00000000e04b20410000000074925c41000000005063204100000000c0af5c4100000000b053204100000000d0d65c41'
ASSERT VALUE source_file = '2026-05-04_authority_delivery.zip'
SELECT CAST(diam_mm AS BIGINT)                AS diam_mm,
       CAST(press_bar AS DOUBLE)              AS press_bar,
       RIGHT(ENCODE(geometry, 'hex'), 96)     AS coordinates,
       df_file_name                           AS source_file
FROM {{zone_name}}.licence_delivery.pipelines
WHERE name = 'Труба 5';


-- ============================================================================
-- 7. LOADER: FIRST RUN
-- ============================================================================

INSERT INTO {{zone_name}}.licence_delivery.licence_map
SELECT l.licence                       AS licence,
       l.holder                        AS holder,
       CAST(l.awarded AS BIGINT)       AS awarded,
       CAST(l.share_pct AS DOUBLE)     AS share_pct,
       CAST(l.operated AS BIGINT) = 1  AS is_operated,
       l.df_file_name                  AS source_file
FROM {{zone_name}}.licence_delivery.licences l
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.licence_delivery.licence_map m
    WHERE m.licence = l.licence
);


-- ============================================================================
-- 8. LOADER: THE SAME DELIVERY AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.licence_delivery.licence_map
SELECT l.licence                       AS licence,
       l.holder                        AS holder,
       CAST(l.awarded AS BIGINT)       AS awarded,
       CAST(l.share_pct AS DOUBLE)     AS share_pct,
       CAST(l.operated AS BIGINT) = 1  AS is_operated,
       l.df_file_name                  AS source_file
FROM {{zone_name}}.licence_delivery.licences l
WHERE NOT EXISTS (
    SELECT 1
    FROM {{zone_name}}.licence_delivery.licence_map m
    WHERE m.licence = l.licence
);


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE licences = 22
ASSERT VALUE holders = 4
ASSERT VALUE operated = 14
ASSERT VALUE total_share = 1887.5
ASSERT VALUE withdrawn = 0
SELECT COUNT(*)                                                         AS licences,
       COUNT(DISTINCT holder)                                           AS holders,
       COUNT(*) FILTER (WHERE is_operated)                              AS operated,
       SUM(share_pct)                                                   AS total_share,
       COUNT(*) FILTER (WHERE licence IN ('L-107', 'L-119'))            AS withdrawn
FROM {{zone_name}}.licence_delivery.licence_map;
