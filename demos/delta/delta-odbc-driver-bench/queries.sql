-- ============================================================================
-- Demo: ACME Heat Pumps: Tracing a Bad Compressor Lot (ODBC Wire Benchmark)
-- ============================================================================
-- It is the end of 2025. The head of service at ACME asks one question: was
-- last winter just a cold winter, or did we ship something that was wrong?
--
-- Queries 1 to 3 describe the business. Queries 4 to 8 follow the trail from
-- the fault code to the plant, the compressor lot, the factory test and the
-- readings from the field. Queries 9 to 12 say what it has cost, which units
-- are still out there and whom to call, in their own language. Queries 13 to
-- 17 use the wide, nested, binary and very long cells the way an application
-- would. Queries 18 to 21 prove that the model is connected and complete.
--
-- Every asserted value was computed outside DeltaForge by compute_proofs.py,
-- which rebuilds the fourteen tables in DuckDB from its own copy of the
-- simulation kernels. No value was copied from a DeltaForge result.

-- ============================================================================
-- Query 1: What does ACME sell?
-- ============================================================================
-- 500,000 orders for 2,000,000 heat pumps in just under three years.

ASSERT ROW_COUNT = 3
ASSERT VALUE orders = 139493 WHERE sales_year = 2022
ASSERT VALUE revenue_usd = 3700004184.00 WHERE sales_year = 2022
ASSERT VALUE units = 726319 WHERE sales_year = 2023
ASSERT VALUE revenue_usd = 4820809822.80 WHERE sales_year = 2023
ASSERT VALUE customers = 19951 WHERE sales_year = 2024
ASSERT VALUE revenue_usd = 4753064126.00 WHERE sales_year = 2024
SELECT
    year(order_date)            AS sales_year,
    COUNT(*)                    AS orders,
    SUM(quantity)               AS units,
    SUM(total_amount_usd)       AS revenue_usd,
    COUNT(DISTINCT customer_id) AS customers
FROM {{zone_name}}.acme.sales_orders
GROUP BY year(order_date)
ORDER BY sales_year;

-- ============================================================================
-- Query 2: Where do the customers live?
-- ============================================================================
-- Orders, customers and countries joined on their keys. Germany leads, and the
-- design temperature shows which markets ask the most of a heat pump.

ASSERT ROW_COUNT = 16
ASSERT VALUE country_name = 'Germany'
ASSERT VALUE revenue_usd = 2137738714.40 WHERE country_name = 'Germany'
ASSERT VALUE customers = 3242 WHERE country_name = 'Germany'
ASSERT VALUE revenue_usd = 647771937.20 WHERE country_name = 'Finland'
ASSERT VALUE units = 97366 WHERE country_name = 'Finland'
ASSERT VALUE revenue_usd = 453275532.80 WHERE country_name = 'South Korea'
SELECT
    k.country_name,
    k.region,
    k.design_outdoor_temp_c,
    COUNT(DISTINCT c.customer_id) AS customers,
    SUM(o.quantity)               AS units,
    SUM(o.total_amount_usd)       AS revenue_usd
FROM {{zone_name}}.acme.sales_orders o
JOIN {{zone_name}}.acme.customers c ON c.customer_id = o.customer_id
JOIN {{zone_name}}.acme.countries k ON k.country_code = c.country_code
GROUP BY k.country_name, k.region, k.design_outdoor_temp_c
ORDER BY revenue_usd DESC;

-- ============================================================================
-- Query 3: Was it a normal winter?
-- ============================================================================
-- The service desk had far more cases in January to March 2025 than a year
-- earlier. But there were also far more units in the field. Per 1,000 units
-- the winter looks normal, and a monthly report would stop here.

ASSERT ROW_COUNT = 2
ASSERT VALUE cases = 496050 WHERE winter = 2024
ASSERT VALUE cases = 779963 WHERE winter = 2025
ASSERT VALUE units_in_field = 1237167 WHERE winter = 2024
ASSERT VALUE units_in_field = 2000000 WHERE winter = 2025
ASSERT VALUE cases_per_1000_units = 401.0 WHERE winter = 2024
ASSERT VALUE cases_per_1000_units = 390.0 WHERE winter = 2025
SELECT
    c.winter,
    c.cases,
    f.units_in_field,
    ROUND(c.cases * 1000.0 / f.units_in_field, 1) AS cases_per_1000_units
FROM (
    SELECT year(opened_date) AS winter, COUNT(*) AS cases
    FROM {{zone_name}}.acme.service_cases
    WHERE opened_date BETWEEN DATE '2024-01-01' AND DATE '2024-03-31'
       OR opened_date BETWEEN DATE '2025-01-01' AND DATE '2025-03-31'
    GROUP BY year(opened_date)
) c
JOIN (
    SELECT 2024 AS winter, COUNT(*) AS units_in_field FROM {{zone_name}}.acme.manufactured_units WHERE ship_date < DATE '2024-01-01'
    UNION ALL
    SELECT 2025 AS winter, COUNT(*) AS units_in_field FROM {{zone_name}}.acme.manufactured_units WHERE ship_date < DATE '2025-01-01'
) f ON f.winter = c.winter
ORDER BY c.winter;

-- ============================================================================
-- Query 4: Which fault code does not fit?
-- ============================================================================
-- The same two winters, one row per fault code. Eleven codes grow at the same
-- pace as the fleet. E41, compressor discharge pressure low, does not.

ASSERT ROW_COUNT = 12
ASSERT VALUE fault_code = 41
ASSERT VALUE growth = 2.32 WHERE fault_code = 41
ASSERT VALUE winter_2024 = 7987 WHERE fault_code = 41
ASSERT VALUE winter_2025 = 18568 WHERE fault_code = 41
ASSERT VALUE growth = 1.6 WHERE fault_code = 42
ASSERT VALUE growth = 1.54 WHERE fault_code = 11
ASSERT VALUE growth = 1.55 WHERE fault_code = 22
SELECT
    f.fault_code,
    f.fault_name,
    f.component,
    SUM(CASE WHEN year(c.opened_date) = 2024 THEN 1 ELSE 0 END) AS winter_2024,
    SUM(CASE WHEN year(c.opened_date) = 2025 THEN 1 ELSE 0 END) AS winter_2025,
    ROUND(SUM(CASE WHEN year(c.opened_date) = 2025 THEN 1.0 ELSE 0.0 END) / SUM(CASE WHEN year(c.opened_date) = 2024 THEN 1.0 ELSE 0.0 END), 2) AS growth
FROM {{zone_name}}.acme.service_cases c
JOIN {{zone_name}}.acme.fault_codes f ON f.fault_code = c.fault_code
WHERE c.opened_date BETWEEN DATE '2024-01-01' AND DATE '2024-03-31'
   OR c.opened_date BETWEEN DATE '2025-01-01' AND DATE '2025-03-31'
GROUP BY f.fault_code, f.fault_name, f.component
ORDER BY growth DESC, f.fault_code;

-- ============================================================================
-- Query 5: Which plant built the units with E41?
-- ============================================================================
-- Every case leads to a unit and every unit to the plant that built it.
-- Ostrava has four times as many E41 cases per 1,000 units as the others.

ASSERT ROW_COUNT = 6
ASSERT VALUE plant_name = 'Ostrava'
ASSERT VALUE e41_cases = 8196 WHERE plant_name = 'Ostrava'
ASSERT VALUE units_built = 307686 WHERE plant_name = 'Ostrava'
ASSERT VALUE e41_per_1000_units = 26.6 WHERE plant_name = 'Ostrava'
ASSERT VALUE e41_per_1000_units = 6.0 WHERE plant_name = 'Tampere'
ASSERT VALUE e41_per_1000_units = 6.1 WHERE plant_name = 'Columbus'
SELECT
    p.plant_name,
    b.units_built,
    e.e41_cases,
    ROUND(e.e41_cases * 1000.0 / b.units_built, 1) AS e41_per_1000_units
FROM {{zone_name}}.acme.plants p
JOIN (
    SELECT plant_id, COUNT(*) AS units_built
    FROM {{zone_name}}.acme.manufactured_units
    GROUP BY plant_id
) b ON b.plant_id = p.plant_id
JOIN (
    SELECT u.plant_id, COUNT(*) AS e41_cases
    FROM {{zone_name}}.acme.service_cases c
    JOIN {{zone_name}}.acme.manufactured_units u ON u.unit_id = c.unit_id
    WHERE c.fault_code = 41 AND c.opened_date BETWEEN DATE '2025-01-01' AND DATE '2025-03-31'
    GROUP BY u.plant_id
) e ON e.plant_id = p.plant_id
ORDER BY e41_per_1000_units DESC;

-- ============================================================================
-- Query 6: Was it all of Ostrava, or one compressor lot?
-- ============================================================================
-- Each plant fits a new compressor lot every five weeks. One lot stands out:
-- 3024, fitted from 22 April to 24 May 2024. The lots before and after are fine.

ASSERT ROW_COUNT = 31
ASSERT VALUE compressor_lot = 3024
ASSERT VALUE units_built = 9445 WHERE compressor_lot = 3024
ASSERT VALUE e41_cases = 6359 WHERE compressor_lot = 3024
ASSERT VALUE e41_per_1000_units = 673.3 WHERE compressor_lot = 3024
ASSERT VALUE e41_per_1000_units = 6.3 WHERE compressor_lot = 3023
ASSERT VALUE e41_per_1000_units = 6.0 WHERE compressor_lot = 3025
ASSERT VALUE first_build = '2024-04-22' WHERE compressor_lot = 3024
ASSERT VALUE last_build = '2024-05-24' WHERE compressor_lot = 3024
SELECT
    u.compressor_lot,
    MIN(u.build_date)                                  AS first_build,
    MAX(u.build_date)                                  AS last_build,
    COUNT(*)                                           AS units_built,
    SUM(COALESCE(e.e41_cases, 0))                      AS e41_cases,
    ROUND(SUM(COALESCE(e.e41_cases, 0)) * 1000.0 / COUNT(*), 1) AS e41_per_1000_units
FROM {{zone_name}}.acme.manufactured_units u
LEFT JOIN (
    SELECT unit_id, COUNT(*) AS e41_cases
    FROM {{zone_name}}.acme.service_cases
    WHERE fault_code = 41 AND opened_date BETWEEN DATE '2025-01-01' AND DATE '2025-03-31'
    GROUP BY unit_id
) e ON e.unit_id = u.unit_id
WHERE u.plant_id = 3
GROUP BY u.compressor_lot
ORDER BY e41_per_1000_units DESC;

-- ============================================================================
-- Query 7: Did the factory test see it?
-- ============================================================================
-- Yes and no. Every unit of lot 3024 was inside the limits (discharge pressure
-- 20 to 30 bar, vibration up to 3.5 mm/s), so all of them were shipped. But the
-- whole lot had moved towards the edge on both measurements at the same time.

ASSERT ROW_COUNT = 3
ASSERT VALUE outside_limits = 0 WHERE compressor_lot = 3024
ASSERT VALUE avg_discharge_bar = 25.39 WHERE compressor_lot = 3023
ASSERT VALUE avg_discharge_bar = 22.21 WHERE compressor_lot = 3024
ASSERT VALUE avg_discharge_bar = 25.4 WHERE compressor_lot = 3025
ASSERT VALUE avg_vibration_mm_s = 1.7 WHERE compressor_lot = 3023
ASSERT VALUE avg_vibration_mm_s = 2.8 WHERE compressor_lot = 3024
ASSERT VALUE avg_cop = 4.39 WHERE compressor_lot = 3024
SELECT
    compressor_lot,
    COUNT(*)                                             AS units_tested,
    SUM(CASE WHEN discharge_pressure_bar BETWEEN 20 AND 30 AND vibration_mm_s <= 3.5 THEN 0 ELSE 1 END) AS outside_limits,
    ROUND(AVG(CAST(discharge_pressure_bar AS DOUBLE)), 2) AS avg_discharge_bar,
    ROUND(AVG(CAST(vibration_mm_s AS DOUBLE)), 2)        AS avg_vibration_mm_s,
    ROUND(AVG(cop_tested), 2)                            AS avg_cop
FROM {{zone_name}}.acme.manufactured_units
WHERE compressor_lot IN (3023, 3024, 3025)
GROUP BY compressor_lot
ORDER BY compressor_lot;

-- ============================================================================
-- Query 8: Do the readings from the field agree?
-- ============================================================================
-- 100 million weekly readings joined to the factory record, for the first week
-- of the year and the cold week of 13 January. All three lots start the year
-- alike. One cold week later lot 3024 gives about a quarter less heat per kWh.

ASSERT ROW_COUNT = 3
ASSERT VALUE cop_6_january = 4.17 WHERE compressor_lot = 3023
ASSERT VALUE cop_6_january = 4.02 WHERE compressor_lot = 3024
ASSERT VALUE cop_13_january = 3.99 WHERE compressor_lot = 3023
ASSERT VALUE cop_13_january = 3.02 WHERE compressor_lot = 3024
ASSERT VALUE cop_13_january = 3.97 WHERE compressor_lot = 3025
ASSERT VALUE e41_readings = 4201 WHERE compressor_lot = 3024
ASSERT VALUE e41_readings = 0 WHERE compressor_lot = 3023
SELECT
    u.compressor_lot,
    ROUND(AVG(CASE WHEN t.reading_date_key = 20250106 THEN t.cop END), 2) AS cop_6_january,
    ROUND(AVG(CASE WHEN t.reading_date_key = 20250113 THEN t.cop END), 2) AS cop_13_january,
    SUM(CASE WHEN t.fault_code = 41 THEN 1 ELSE 0 END)                    AS e41_readings
FROM {{zone_name}}.acme.telemetry_readings t
JOIN {{zone_name}}.acme.manufactured_units u ON u.unit_id = t.unit_id
WHERE u.compressor_lot IN (3023, 3024, 3025)
  AND t.reading_date_key IN (20250106, 20250113)
GROUP BY u.compressor_lot
ORDER BY u.compressor_lot;

-- ============================================================================
-- Query 9: What has lot 3024 cost so far?
-- ============================================================================
-- Case, visit, unit and the spare part that was fitted. Every E41 visit to this
-- lot replaced the compressor, and all of it is warranty.

ASSERT ROW_COUNT = 1
ASSERT VALUE part_replaced = 'Compressor'
ASSERT VALUE visits = 6556
ASSERT VALUE units_repaired = 6378
ASSERT VALUE parts_usd = 4970374.4000
ASSERT VALUE labour_usd = 1212142.0000
ASSERT VALUE travel_usd = 388903.6800
ASSERT VALUE warranty_usd = 6571420.0800
SELECT
    f.component                AS part_replaced,
    COUNT(*)                   AS visits,
    COUNT(DISTINCT c.unit_id)  AS units_repaired,
    SUM(v.parts_cost_usd)      AS parts_usd,
    SUM(v.labour_cost_usd)     AS labour_usd,
    SUM(v.travel_cost_usd)     AS travel_usd,
    SUM(v.warranty_claim_usd)  AS warranty_usd
FROM {{zone_name}}.acme.case_visit_reports v
JOIN {{zone_name}}.acme.service_cases c      ON c.case_id = v.case_id
JOIN {{zone_name}}.acme.manufactured_units u ON u.unit_id = c.unit_id
JOIN {{zone_name}}.acme.product_catalog p    ON p.product_id = v.replaced_product_id
JOIN {{zone_name}}.acme.fault_codes f        ON f.part_group = p.part_group
WHERE u.compressor_lot = 3024 AND v.fault_code_found = 41
GROUP BY f.component;

-- ============================================================================
-- Query 10: Are all of them repaired?
-- ============================================================================
-- No. A third of the lot has never had a visit for E41. Nobody has complained,
-- but the readings of 15 December show that these units still run badly, while
-- the repaired ones are back to normal.

ASSERT ROW_COUNT = 2
ASSERT VALUE units = 3067 WHERE unit_state = 'not repaired'
ASSERT VALUE units = 6378 WHERE unit_state = 'repaired'
ASSERT VALUE cop_15_december = 3.21 WHERE unit_state = 'not repaired'
ASSERT VALUE cop_15_december = 4.11 WHERE unit_state = 'repaired'
SELECT
    CASE WHEN r.unit_id IS NULL THEN 'not repaired' ELSE 'repaired' END AS unit_state,
    COUNT(*)                                                            AS units,
    ROUND(AVG(t.cop), 2)                                                AS cop_15_december
FROM {{zone_name}}.acme.manufactured_units u
JOIN {{zone_name}}.acme.telemetry_readings t ON t.unit_id = u.unit_id AND t.reading_date_key = 20251215
LEFT JOIN (
    SELECT DISTINCT c.unit_id
    FROM {{zone_name}}.acme.case_visit_reports v
    JOIN {{zone_name}}.acme.service_cases c ON c.case_id = v.case_id
    WHERE v.fault_code_found = 41
) r ON r.unit_id = u.unit_id
WHERE u.compressor_lot = 3024
GROUP BY CASE WHEN r.unit_id IS NULL THEN 'not repaired' ELSE 'repaired' END
ORDER BY unit_state;

-- ============================================================================
-- Query 11: Whom do we call first?
-- ============================================================================
-- The ten customers with the most unrepaired units, with the person to ask for.
-- This is the list that goes to the country offices before the next cold week.

ASSERT ROW_COUNT = 10
ASSERT VALUE customer_id = 7920
ASSERT VALUE company_name = 'Martin & Perrin Génie Climatique Lille SARL'
ASSERT VALUE contact_name = 'Antoine Martin'
ASSERT VALUE units_to_repair = 15
ASSERT VALUE country_name = 'France'
SELECT
    c.customer_id,
    c.company_name,
    c.contact_name,
    c.phone,
    k.country_name,
    k.language_code,
    COUNT(*) AS units_to_repair
FROM {{zone_name}}.acme.manufactured_units u
JOIN {{zone_name}}.acme.sales_orders o ON o.order_id = u.order_id
JOIN {{zone_name}}.acme.customers c    ON c.customer_id = o.customer_id
JOIN {{zone_name}}.acme.countries k    ON k.country_code = c.country_code
LEFT JOIN (
    SELECT DISTINCT c2.unit_id
    FROM {{zone_name}}.acme.case_visit_reports v
    JOIN {{zone_name}}.acme.service_cases c2 ON c2.case_id = v.case_id
    WHERE v.fault_code_found = 41
) r ON r.unit_id = u.unit_id
WHERE u.compressor_lot = 3024 AND r.unit_id IS NULL
GROUP BY c.customer_id, c.company_name, c.contact_name, c.phone, k.country_name, k.language_code
ORDER BY units_to_repair DESC, c.customer_id
LIMIT 10;

-- ============================================================================
-- Query 12: What do we order, and what do we call it in their language?
-- ============================================================================
-- For the first unrepaired unit in each country: the model, and the compressor
-- that fits its build week, named in the language of the customer. The catalogue
-- has 40 languages. A name that is not translated yet falls back to English.

ASSERT ROW_COUNT = 16
ASSERT VALUE unit_id = 1443177 WHERE country_name = 'Germany'
ASSERT VALUE model_name = 'Wärmepumpe Fjord 12 kW' WHERE country_name = 'Germany'
ASSERT VALUE compressor_name = 'Kompressor Fjord 12 kW (2024-04-22)' WHERE country_name = 'Germany'
ASSERT VALUE model_name = 'ヒートポンプ Metro 20 kW' WHERE country_name = 'Japan'
ASSERT VALUE compressor_name = 'コンプレッサー Metro 20 kW (2024-04-22)' WHERE country_name = 'Japan'
ASSERT VALUE model_name = '히트펌프 Nordic 12 kW' WHERE country_name = 'South Korea'
ASSERT VALUE compressor_name = 'Sprężarka Alpine 12 kW (2024-04-22)' WHERE country_name = 'Poland'
ASSERT VALUE compressor_name = 'Kompressori Nordic 6 kW (2024-04-22)' WHERE country_name = 'Finland'
ASSERT VALUE compressor_sku = 'SP-02-0978685' WHERE country_name = 'Germany'
WITH waiting AS (
    SELECT
        k.country_name, k.language_code, u.unit_id, u.product_id, u.build_date,
        row_number() OVER (PARTITION BY k.country_code ORDER BY u.unit_id) AS place_in_queue
    FROM {{zone_name}}.acme.manufactured_units u
    JOIN {{zone_name}}.acme.sales_orders o ON o.order_id = u.order_id
    JOIN {{zone_name}}.acme.customers c    ON c.customer_id = o.customer_id
    JOIN {{zone_name}}.acme.countries k    ON k.country_code = c.country_code
    LEFT JOIN (
        SELECT DISTINCT c2.unit_id
        FROM {{zone_name}}.acme.case_visit_reports v
        JOIN {{zone_name}}.acme.service_cases c2 ON c2.case_id = v.case_id
        WHERE v.fault_code_found = 41
    ) r ON r.unit_id = u.unit_id
    WHERE u.compressor_lot = 3024 AND r.unit_id IS NULL
)
SELECT
    w.country_name,
    w.unit_id,
    CASE w.language_code
        WHEN 'de' THEN m.display_name_de WHEN 'fr' THEN m.display_name_fr WHEN 'pl' THEN m.display_name_pl WHEN 'sv' THEN m.display_name_sv
        WHEN 'no' THEN m.display_name_no WHEN 'it' THEN m.display_name_it WHEN 'nl' THEN m.display_name_nl WHEN 'fi' THEN m.display_name_fi
        WHEN 'da' THEN m.display_name_da WHEN 'cs' THEN m.display_name_cs WHEN 'es' THEN m.display_name_es WHEN 'ja' THEN m.display_name_ja
        WHEN 'ko' THEN m.display_name_ko WHEN 'tr' THEN m.display_name_tr ELSE m.display_name_en END AS model_name,
    COALESCE(CASE w.language_code
        WHEN 'de' THEN p.display_name_de WHEN 'fr' THEN p.display_name_fr WHEN 'pl' THEN p.display_name_pl WHEN 'sv' THEN p.display_name_sv
        WHEN 'no' THEN p.display_name_no WHEN 'it' THEN p.display_name_it WHEN 'nl' THEN p.display_name_nl WHEN 'fi' THEN p.display_name_fi
        WHEN 'da' THEN p.display_name_da WHEN 'cs' THEN p.display_name_cs WHEN 'es' THEN p.display_name_es WHEN 'ja' THEN p.display_name_ja
        WHEN 'ko' THEN p.display_name_ko WHEN 'tr' THEN p.display_name_tr END, p.display_name_en) AS compressor_name,
    p.sku AS compressor_sku
FROM waiting w
JOIN {{zone_name}}.acme.product_catalog m ON m.product_id = w.product_id
JOIN {{zone_name}}.acme.product_catalog p
    ON p.fits_model_id = w.product_id AND p.part_group = 2
   AND w.build_date >= p.fits_build_week AND w.build_date < p.fits_build_week + 7
WHERE w.place_in_queue = 1
ORDER BY w.country_name;

-- ============================================================================
-- Query 13: Is there a repair guide?
-- ============================================================================
-- The newest service bulletin on E41 for one model. Each of its four text cells
-- holds 6 to 8 KB, more than an ODBC client normally reads in one piece.

ASSERT ROW_COUNT = 1
ASSERT VALUE article_id = 99500
ASSERT VALUE title = 'SB-099500 E41 Compressor discharge pressure low: Arctic 12 kW'
ASSERT VALUE published_date = '2025-11-30'
ASSERT VALUE abstract_chars = 7422
ASSERT VALUE body_chars = 7821
ASSERT VALUE metadata_chars = 6060
ASSERT VALUE legal_chars = 6552
SELECT
    a.article_id,
    a.title,
    a.published_date,
    LENGTH(a.abstract_text)    AS abstract_chars,
    LENGTH(a.body_markdown)    AS body_chars,
    LENGTH(a.metadata_blob)    AS metadata_chars,
    LENGTH(a.legal_disclaimer) AS legal_chars,
    a.body_markdown
FROM {{zone_name}}.acme.knowledge_articles a
JOIN {{zone_name}}.acme.product_catalog m ON m.product_id = a.product_id
WHERE a.fault_code = 41 AND m.series = 'Arctic' AND m.capacity_kw = 12 AND m.product_type = 'Heat pump'
ORDER BY a.article_id DESC
LIMIT 1;

-- ============================================================================
-- Query 14: Did the owners see it before we did?
-- ============================================================================
-- E41 threads in the owner forum, per quarter. One post in 200 carries a pasted
-- controller log of 100,000 characters plus one line of text.

ASSERT ROW_COUNT = 5
ASSERT VALUE e41_threads = 969 WHERE quarter = '2024-Q1'
ASSERT VALUE e41_threads = 1045 WHERE quarter = '2024-Q4'
ASSERT VALUE e41_threads = 2863 WHERE quarter = '2025-Q1'
ASSERT VALUE pasted_logs = 825 WHERE quarter = '2025-Q1'
ASSERT VALUE longest_post = 100032 WHERE quarter = '2025-Q1'
SELECT
    concat(CAST(year(posted_on) AS STRING), '-Q', CAST((month(posted_on) + 2) / 3 AS STRING)) AS quarter,
    COUNT(DISTINCT CASE WHEN fault_code = 41 THEN thread_id END) AS e41_threads,
    COUNT(DISTINCT thread_id)                                    AS all_threads,
    SUM(CASE WHEN LENGTH(body) > 100000 THEN 1 ELSE 0 END)       AS pasted_logs,
    MAX(LENGTH(body))                                            AS longest_post
FROM {{zone_name}}.acme.community_posts
WHERE posted_on BETWEEN DATE '2024-01-01' AND DATE '2025-03-31'
GROUP BY concat(CAST(year(posted_on) AS STRING), '-Q', CAST((month(posted_on) + 2) / 3 AS STRING))
ORDER BY quarter;

-- ============================================================================
-- Query 15: Is the paperwork complete?
-- ============================================================================
-- Every tenth order has a delivery note on file: a PNG thumbnail, a PDF and the
-- commissioning log. The first bytes say whether each cell is what it claims to
-- be. hex() gives two characters per byte, so half its length is the size.

ASSERT ROW_COUNT = 1
ASSERT VALUE documents = 50000
ASSERT VALUE valid_png = 50000
ASSERT VALUE valid_pdf = 50000
ASSERT VALUE smallest_log_bytes = 256
ASSERT VALUE largest_log_bytes = 32768
ASSERT VALUE smallest_pdf_bytes = 770
ASSERT VALUE largest_pdf_bytes = 1249
ASSERT VALUE lot_3024_documents = 237
SELECT
    COUNT(*)                                                                              AS documents,
    SUM(CASE WHEN substr(hex(d.thumbnail_png), 1, 16) = '89504E470D0A1A0A' THEN 1 ELSE 0 END)     AS valid_png,
    SUM(CASE WHEN substr(hex(d.preview_pdf_first_page), 1, 10) = '255044462D' THEN 1 ELSE 0 END)  AS valid_pdf,
    MIN(LENGTH(hex(d.archived_attachment)) / 2)                                           AS smallest_log_bytes,
    MAX(LENGTH(hex(d.archived_attachment)) / 2)                                           AS largest_log_bytes,
    MIN(LENGTH(hex(d.preview_pdf_first_page)) / 2)                                        AS smallest_pdf_bytes,
    MAX(LENGTH(hex(d.preview_pdf_first_page)) / 2)                                        AS largest_pdf_bytes,
    SUM(CASE WHEN u.compressor_lot = 3024 THEN 1 ELSE 0 END)                              AS lot_3024_documents
FROM {{zone_name}}.acme.document_archive d
JOIN {{zone_name}}.acme.manufactured_units u ON u.unit_id = d.unit_id;

-- ============================================================================
-- Query 16: Has the money arrived?
-- ============================================================================
-- Five million instalments against 500,000 orders. The ten instalments of each
-- order must add up to its total exactly, to the ninth decimal.

ASSERT ROW_COUNT = 1
ASSERT VALUE orders = 500000
ASSERT VALUE orders_that_do_not_add_up = 0
ASSERT VALUE instalments = 5000000
ASSERT VALUE ordered_usd = 13273878132.80
ASSERT VALUE paid_usd = 13273878132.800000000
ASSERT VALUE paid_late = 1431327
SELECT
    COUNT(*)                                                      AS orders,
    SUM(CASE WHEN p.paid = o.total_amount_usd THEN 0 ELSE 1 END)  AS orders_that_do_not_add_up,
    SUM(p.instalments)                                            AS instalments,
    SUM(o.total_amount_usd)                                       AS ordered_usd,
    SUM(p.paid)                                                   AS paid_usd,
    SUM(p.late)                                                   AS paid_late
FROM {{zone_name}}.acme.sales_orders o
LEFT JOIN (
    SELECT order_id, SUM(amount_usd) AS paid, COUNT(*) AS instalments, SUM(CASE WHEN value_date > due_date THEN 1 ELSE 0 END) AS late
    FROM {{zone_name}}.acme.payments
    GROUP BY order_id
) p ON p.order_id = o.order_id;

-- ============================================================================
-- Query 17: One order from start to end
-- ============================================================================
-- The first order in the archive with units from lot 3024. The customer, the
-- address, the payment plan and the units are nested in the order itself, and
-- they agree with the customer table and with the units that were built.

ASSERT ROW_COUNT = 1
ASSERT VALUE order_id = 360480
ASSERT VALUE customer_in_order = 'Novotný & Procházka Energie s.r.o.'
ASSERT VALUE customer_in_table = 'Novotný & Procházka Energie s.r.o.'
ASSERT VALUE city = 'Plzeň'
ASSERT VALUE instalments = 10
ASSERT VALUE units_in_array = 11
ASSERT VALUE units_built = 11
ASSERT VALUE days_to_delivery = 29
ASSERT VALUE total_amount_usd = 52852.80
SELECT
    o.order_id,
    o.order_date,
    o.customer['name']                       AS customer_in_order,
    c.company_name                           AS customer_in_table,
    o.delivery_address['city']               AS city,
    o.billing['plan']['instalments']         AS instalments,
    array_length(o.unit_ids)                 AS units_in_array,
    b.units_built,
    element_at(o.milestone_days, 3)          AS days_to_delivery,
    o.total_amount_usd
FROM {{zone_name}}.acme.sales_orders o
JOIN {{zone_name}}.acme.customers c ON c.customer_id = o.customer_id
JOIN (
    SELECT order_id, COUNT(*) AS units_built
    FROM {{zone_name}}.acme.manufactured_units
    WHERE compressor_lot = 3024
    GROUP BY order_id
) b ON b.order_id = o.order_id
JOIN {{zone_name}}.acme.document_archive d ON d.order_id = o.order_id
ORDER BY o.order_id
LIMIT 1;

-- ============================================================================
-- Query 18: Is everything connected?
-- ============================================================================
-- One row for each of the 25 foreign keys in the model: how many rows use it,
-- and how many of those point at nothing. The worst relationship is listed
-- first, so the first assertion covers all 25.

ASSERT ROW_COUNT = 25
ASSERT VALUE orphans = 0
ASSERT VALUE child_rows = 100000000 WHERE relationship = 'telemetry_readings.unit_id -> manufactured_units'
ASSERT VALUE child_rows = 5000000 WHERE relationship = 'service_cases.unit_id -> manufactured_units'
ASSERT VALUE child_rows = 1752787 WHERE relationship = 'service_cases.fault_code -> fault_codes'
ASSERT VALUE child_rows = 254100 WHERE relationship = 'case_visit_reports.replaced_product_id -> product_catalog'
ASSERT VALUE child_rows = 2000000 WHERE relationship = 'community_posts.customer_id -> customers'
SELECT 'plants.country_code -> countries' AS relationship, COUNT(*) AS child_rows, SUM(CASE WHEN p.country_code IS NULL THEN 1 ELSE 0 END) AS orphans
FROM {{zone_name}}.acme.plants c LEFT JOIN {{zone_name}}.acme.countries p ON p.country_code = c.country_code WHERE c.country_code IS NOT NULL
UNION ALL
SELECT 'customers.country_code -> countries', COUNT(*), SUM(CASE WHEN p.country_code IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.customers c LEFT JOIN {{zone_name}}.acme.countries p ON p.country_code = c.country_code WHERE c.country_code IS NOT NULL
UNION ALL
SELECT 'product_catalog.fits_model_id -> product_catalog', COUNT(*), SUM(CASE WHEN p.product_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.product_catalog c LEFT JOIN {{zone_name}}.acme.product_catalog p ON p.product_id = c.fits_model_id WHERE c.fits_model_id IS NOT NULL
UNION ALL
SELECT 'sales_orders.customer_id -> customers', COUNT(*), SUM(CASE WHEN p.customer_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.sales_orders c LEFT JOIN {{zone_name}}.acme.customers p ON p.customer_id = c.customer_id WHERE c.customer_id IS NOT NULL
UNION ALL
SELECT 'sales_orders.product_id -> product_catalog', COUNT(*), SUM(CASE WHEN p.product_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.sales_orders c LEFT JOIN {{zone_name}}.acme.product_catalog p ON p.product_id = c.product_id WHERE c.product_id IS NOT NULL
UNION ALL
SELECT 'payments.order_id -> sales_orders', COUNT(*), SUM(CASE WHEN p.order_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.payments c LEFT JOIN {{zone_name}}.acme.sales_orders p ON p.order_id = c.order_id WHERE c.order_id IS NOT NULL
UNION ALL
SELECT 'manufactured_units.order_id -> sales_orders', COUNT(*), SUM(CASE WHEN p.order_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.manufactured_units c LEFT JOIN {{zone_name}}.acme.sales_orders p ON p.order_id = c.order_id WHERE c.order_id IS NOT NULL
UNION ALL
SELECT 'manufactured_units.product_id -> product_catalog', COUNT(*), SUM(CASE WHEN p.product_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.manufactured_units c LEFT JOIN {{zone_name}}.acme.product_catalog p ON p.product_id = c.product_id WHERE c.product_id IS NOT NULL
UNION ALL
SELECT 'manufactured_units.plant_id -> plants', COUNT(*), SUM(CASE WHEN p.plant_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.manufactured_units c LEFT JOIN {{zone_name}}.acme.plants p ON p.plant_id = c.plant_id WHERE c.plant_id IS NOT NULL
UNION ALL
SELECT 'service_cases.unit_id -> manufactured_units', COUNT(*), SUM(CASE WHEN p.unit_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.service_cases c LEFT JOIN {{zone_name}}.acme.manufactured_units p ON p.unit_id = c.unit_id WHERE c.unit_id IS NOT NULL
UNION ALL
SELECT 'service_cases.customer_id -> customers', COUNT(*), SUM(CASE WHEN p.customer_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.service_cases c LEFT JOIN {{zone_name}}.acme.customers p ON p.customer_id = c.customer_id WHERE c.customer_id IS NOT NULL
UNION ALL
SELECT 'service_cases.product_id -> product_catalog', COUNT(*), SUM(CASE WHEN p.product_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.service_cases c LEFT JOIN {{zone_name}}.acme.product_catalog p ON p.product_id = c.product_id WHERE c.product_id IS NOT NULL
UNION ALL
SELECT 'service_cases.fault_code -> fault_codes', COUNT(*), SUM(CASE WHEN p.fault_code IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.service_cases c LEFT JOIN {{zone_name}}.acme.fault_codes p ON p.fault_code = c.fault_code WHERE c.fault_code IS NOT NULL
UNION ALL
SELECT 'case_visit_reports.case_id -> service_cases', COUNT(*), SUM(CASE WHEN p.case_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.case_visit_reports c LEFT JOIN {{zone_name}}.acme.service_cases p ON p.case_id = c.case_id WHERE c.case_id IS NOT NULL
UNION ALL
SELECT 'case_visit_reports.replaced_product_id -> product_catalog', COUNT(*), SUM(CASE WHEN p.product_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.case_visit_reports c LEFT JOIN {{zone_name}}.acme.product_catalog p ON p.product_id = c.replaced_product_id WHERE c.replaced_product_id IS NOT NULL
UNION ALL
SELECT 'case_visit_reports.fault_code_found -> fault_codes', COUNT(*), SUM(CASE WHEN p.fault_code IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.case_visit_reports c LEFT JOIN {{zone_name}}.acme.fault_codes p ON p.fault_code = c.fault_code_found WHERE c.fault_code_found IS NOT NULL
UNION ALL
SELECT 'telemetry_readings.unit_id -> manufactured_units', COUNT(*), SUM(CASE WHEN p.unit_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.telemetry_readings c LEFT JOIN {{zone_name}}.acme.manufactured_units p ON p.unit_id = c.unit_id WHERE c.unit_id IS NOT NULL
UNION ALL
SELECT 'telemetry_readings.fault_code -> fault_codes', COUNT(*), SUM(CASE WHEN p.fault_code IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.telemetry_readings c LEFT JOIN {{zone_name}}.acme.fault_codes p ON p.fault_code = c.fault_code WHERE c.fault_code IS NOT NULL
UNION ALL
SELECT 'knowledge_articles.product_id -> product_catalog', COUNT(*), SUM(CASE WHEN p.product_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.knowledge_articles c LEFT JOIN {{zone_name}}.acme.product_catalog p ON p.product_id = c.product_id WHERE c.product_id IS NOT NULL
UNION ALL
SELECT 'knowledge_articles.fault_code -> fault_codes', COUNT(*), SUM(CASE WHEN p.fault_code IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.knowledge_articles c LEFT JOIN {{zone_name}}.acme.fault_codes p ON p.fault_code = c.fault_code WHERE c.fault_code IS NOT NULL
UNION ALL
SELECT 'document_archive.order_id -> sales_orders', COUNT(*), SUM(CASE WHEN p.order_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.document_archive c LEFT JOIN {{zone_name}}.acme.sales_orders p ON p.order_id = c.order_id WHERE c.order_id IS NOT NULL
UNION ALL
SELECT 'document_archive.unit_id -> manufactured_units', COUNT(*), SUM(CASE WHEN p.unit_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.document_archive c LEFT JOIN {{zone_name}}.acme.manufactured_units p ON p.unit_id = c.unit_id WHERE c.unit_id IS NOT NULL
UNION ALL
SELECT 'community_posts.customer_id -> customers', COUNT(*), SUM(CASE WHEN p.customer_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.community_posts c LEFT JOIN {{zone_name}}.acme.customers p ON p.customer_id = c.customer_id WHERE c.customer_id IS NOT NULL
UNION ALL
SELECT 'community_posts.product_id -> product_catalog', COUNT(*), SUM(CASE WHEN p.product_id IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.community_posts c LEFT JOIN {{zone_name}}.acme.product_catalog p ON p.product_id = c.product_id WHERE c.product_id IS NOT NULL
UNION ALL
SELECT 'community_posts.fault_code -> fault_codes', COUNT(*), SUM(CASE WHEN p.fault_code IS NULL THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.community_posts c LEFT JOIN {{zone_name}}.acme.fault_codes p ON p.fault_code = c.fault_code WHERE c.fault_code IS NOT NULL
ORDER BY orphans DESC, relationship;

-- ============================================================================
-- Query 19: Do the tables tell the same story?
-- ============================================================================
-- A key can be valid and still point at the wrong row. These checks compare
-- facts that are stored in more than one table, or that must come in order.
-- The worst rule is listed first, so the first assertion covers all of them.

ASSERT ROW_COUNT = 10
ASSERT VALUE violations = 0
SELECT 'a case is opened after the unit was delivered' AS business_rule,
       SUM(CASE WHEN c.opened_date < o.delivered_date THEN 1 ELSE 0 END) AS violations
FROM {{zone_name}}.acme.service_cases c
JOIN {{zone_name}}.acme.manufactured_units u ON u.unit_id = c.unit_id
JOIN {{zone_name}}.acme.sales_orders o ON o.order_id = u.order_id
UNION ALL
SELECT 'the case names the customer who bought the unit',
       SUM(CASE WHEN c.customer_id <> o.customer_id THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.service_cases c
JOIN {{zone_name}}.acme.manufactured_units u ON u.unit_id = c.unit_id
JOIN {{zone_name}}.acme.sales_orders o ON o.order_id = u.order_id
UNION ALL
SELECT 'the case names the model of the unit',
       SUM(CASE WHEN c.product_id <> u.product_id THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.service_cases c
JOIN {{zone_name}}.acme.manufactured_units u ON u.unit_id = c.unit_id
UNION ALL
SELECT 'the unit is the model that was ordered',
       SUM(CASE WHEN u.product_id <> o.product_id THEN 1 ELSE 0 END)
FROM {{zone_name}}.acme.manufactured_units u
JOIN {{zone_name}}.acme.sales_orders o ON o.order_id = u.order_id
UNION ALL
SELECT 'a unit is ordered, built, shipped and delivered in that order',
       SUM(CASE WHEN o.order_date < u.build_date AND u.build_date < u.ship_date AND u.ship_date < o.delivered_date THEN 0 ELSE 1 END)
FROM {{zone_name}}.acme.manufactured_units u
JOIN {{zone_name}}.acme.sales_orders o ON o.order_id = u.order_id
UNION ALL
SELECT 'as many units were built as were ordered',
       SUM(CASE WHEN o.quantity = b.units THEN 0 ELSE 1 END)
FROM {{zone_name}}.acme.sales_orders o
LEFT JOIN (SELECT order_id, COUNT(*) AS units FROM {{zone_name}}.acme.manufactured_units GROUP BY order_id) b ON b.order_id = o.order_id
UNION ALL
SELECT 'the replaced part fits the model and the build week',
       SUM(CASE WHEN p.fits_model_id = u.product_id AND u.build_date >= p.fits_build_week AND u.build_date < p.fits_build_week + 7 THEN 0 ELSE 1 END)
FROM {{zone_name}}.acme.case_visit_reports v
JOIN {{zone_name}}.acme.service_cases c ON c.case_id = v.case_id
JOIN {{zone_name}}.acme.manufactured_units u ON u.unit_id = c.unit_id
JOIN {{zone_name}}.acme.product_catalog p ON p.product_id = v.replaced_product_id
UNION ALL
SELECT 'the replaced part belongs to the fault that was found',
       SUM(CASE WHEN p.part_group = f.part_group AND v.fault_code_found = c.fault_code THEN 0 ELSE 1 END)
FROM {{zone_name}}.acme.case_visit_reports v
JOIN {{zone_name}}.acme.service_cases c ON c.case_id = v.case_id
JOIN {{zone_name}}.acme.product_catalog p ON p.product_id = v.replaced_product_id
JOIN {{zone_name}}.acme.fault_codes f ON f.fault_code = v.fault_code_found
UNION ALL
SELECT 'a visit comes after the case was opened',
       SUM(CASE WHEN v.visit_date > c.opened_date THEN 0 ELSE 1 END)
FROM {{zone_name}}.acme.case_visit_reports v
JOIN {{zone_name}}.acme.service_cases c ON c.case_id = v.case_id
WHERE v.visit_date IS NOT NULL
UNION ALL
SELECT 'the delivery note shows a unit of its own order',
       SUM(CASE WHEN u.order_id = d.order_id THEN 0 ELSE 1 END)
FROM {{zone_name}}.acme.document_archive d
JOIN {{zone_name}}.acme.manufactured_units u ON u.unit_id = d.unit_id
ORDER BY violations DESC, business_rule;

-- ============================================================================
-- Query 20: Wire shape, how many cells are NULL?
-- ============================================================================
-- The NULL share decides how much of an ODBC fetch is indicators instead of
-- data. Case texts are about 30% NULL, translations 5% and visit columns 95%.

ASSERT ROW_COUNT = 4
ASSERT VALUE null_cells = 1500000 WHERE column_name = 'service_cases.description'
ASSERT VALUE null_cells = 1539912 WHERE column_name = 'service_cases.customer_feedback'
ASSERT VALUE null_cells = 49997 WHERE column_name = 'product_catalog.display_name_ha'
ASSERT VALUE null_cells = 4745900 WHERE column_name = 'case_visit_reports.visit_date'
SELECT 'service_cases.description' AS column_name, COUNT(*) AS cells, COUNT(*) - COUNT(description) AS null_cells, MAX(LENGTH(description)) AS longest
FROM {{zone_name}}.acme.service_cases
UNION ALL
SELECT 'service_cases.customer_feedback', COUNT(*), COUNT(*) - COUNT(customer_feedback), MAX(LENGTH(customer_feedback))
FROM {{zone_name}}.acme.service_cases
UNION ALL
SELECT 'product_catalog.display_name_ha', COUNT(*), COUNT(*) - COUNT(display_name_ha), MAX(LENGTH(display_name_ha))
FROM {{zone_name}}.acme.product_catalog
UNION ALL
SELECT 'case_visit_reports.visit_date', COUNT(*), COUNT(*) - COUNT(visit_date), 10
FROM {{zone_name}}.acme.case_visit_reports
ORDER BY column_name;

-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================
-- One row per table. The keys run from 1 to n without a gap, so each sum is
-- n * (n + 1) / 2 and can be checked with a pocket calculator. Three reference
-- tables use other keys, and their sums are simply the sums of those keys.

ASSERT ROW_COUNT = 14
ASSERT RESULT SET INCLUDES
    ('telemetry_readings',   100000000, 5000000050000000),
    ('payments',               5000000,   12500002500000),
    ('service_cases',          5000000,   12500002500000),
    ('case_visit_reports',     5000000,   12500002500000),
    ('manufactured_units',     2000000,    2000001000000),
    ('community_posts',        2000000,    2000001000000),
    ('product_catalog',        1000000,     500000500000),
    ('sales_orders',            500000,     125000250000),
    ('knowledge_articles',      100000,       5000050000),
    ('document_archive',         50000,       1250025000),
    ('customers',                20000,        200010000),
    ('countries',                   16,              136),
    ('fault_codes',                 13,              361),
    ('plants',                       6,               21)
SELECT 'telemetry_readings' AS table_name, COUNT(*) AS row_count, SUM(reading_id) AS key_sum FROM {{zone_name}}.acme.telemetry_readings
UNION ALL SELECT 'payments',            COUNT(*), SUM(payment_id)   FROM {{zone_name}}.acme.payments
UNION ALL SELECT 'service_cases',       COUNT(*), SUM(case_id)      FROM {{zone_name}}.acme.service_cases
UNION ALL SELECT 'case_visit_reports',  COUNT(*), SUM(case_id)      FROM {{zone_name}}.acme.case_visit_reports
UNION ALL SELECT 'manufactured_units',  COUNT(*), SUM(unit_id)      FROM {{zone_name}}.acme.manufactured_units
UNION ALL SELECT 'community_posts',     COUNT(*), SUM(post_id)      FROM {{zone_name}}.acme.community_posts
UNION ALL SELECT 'product_catalog',     COUNT(*), SUM(product_id)   FROM {{zone_name}}.acme.product_catalog
UNION ALL SELECT 'sales_orders',        COUNT(*), SUM(order_id)     FROM {{zone_name}}.acme.sales_orders
UNION ALL SELECT 'knowledge_articles',  COUNT(*), SUM(article_id)   FROM {{zone_name}}.acme.knowledge_articles
UNION ALL SELECT 'document_archive',    COUNT(*), SUM(document_id)  FROM {{zone_name}}.acme.document_archive
UNION ALL SELECT 'customers',           COUNT(*), SUM(customer_id)  FROM {{zone_name}}.acme.customers
UNION ALL SELECT 'countries',           COUNT(*), SUM(market_rank)  FROM {{zone_name}}.acme.countries
UNION ALL SELECT 'fault_codes',         COUNT(*), SUM(fault_code)   FROM {{zone_name}}.acme.fault_codes
UNION ALL SELECT 'plants',              COUNT(*), SUM(plant_id)     FROM {{zone_name}}.acme.plants;
