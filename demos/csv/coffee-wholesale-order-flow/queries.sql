-- ============================================================================
-- Coffee Wholesale: Daily ERP Order Exports Kept by a Flow - Queries
-- ============================================================================
-- One FLOW, run once a day for a working week. Each run:
--
--   * reads only the files it has not loaded yet (incremental),
--   * applies their rows by order_id: a new order is inserted, an order whose
--     values changed is updated, an order sent again unchanged is left alone,
--   * lets the table's columns follow the files (dynamic schema evolution):
--     a new column is added, and a column whose values turn into words moves
--     to text by a rewrite, with every change kept in the catalog
--     (flow_changes),
--   * holds a file whose declared column has a value that is not one, so
--     nothing of a broken file reaches the table.
--
-- The files are all in the landing folder from the start, so FILE_PATTERN
-- stands in for what has arrived by each day. In production the flow has no
-- FILE_PATTERN: a PIPELINE runs it on a schedule, and each run finds what the
-- ERP wrote since (see the end of this script).
--
-- bags is declared BIGINT in COLUMNS: the warehouse plans in whole bags, so
-- a value that is not a whole number must stop its file. Every other column
-- is typed from its values and follows the files.
--
-- Every expected value was computed by compute_proofs.py.
-- ============================================================================


-- ============================================================================
-- MONDAY: the first export
-- ============================================================================
-- The first run makes the table from the file: order_id, cafe_code and bags
-- read as BIGINT, order_date as DATE, unit_price as DECIMAL(38,2). KEYS makes
-- it a keyed table, and SYSTEM_COLUMNS adds df_inserted_at, df_updated_at and
-- df_row_status ('I' inserted, 'U' updated).

FLOW wholesale_orders
    TYPE csv
    SOURCE {{zone_name}} PATH '{{data_subdir}}/landing'
    INTO {{zone_name}}.wholesale.orders
    COLUMNS (bags BIGINT)
    KEYS (order_id)
    WITH (
        SYSTEM_COLUMNS = 'inserted, updated, status',
        FILE_PATTERN   = 'orders_2026-12-01.csv'
    );


-- ----------------------------------------------------------------------------
-- 1. Monday's orders
-- ----------------------------------------------------------------------------

ASSERT ROW_COUNT = 8
ASSERT VALUE df_row_status = 'I' WHERE order_id = 1005
ASSERT VALUE unit_price = 19.90 WHERE order_id = 1005
ASSERT VALUE status = 'open' WHERE order_id = 1003
ASSERT VALUE bags = 12 WHERE order_id = 1006
SELECT order_id, order_date, cafe_code, product_sku, bags, unit_price, status, df_row_status
FROM {{zone_name}}.wholesale.orders
ORDER BY order_id;


-- ----------------------------------------------------------------------------
-- 2. The types the flow read the text as
-- ----------------------------------------------------------------------------
-- A CSV file is text. The flow typed each column by its values; cafe_code
-- holds numbers only so far, so it is a BIGINT for now.

ASSERT ROW_COUNT = 1
ASSERT VALUE order_date_type = 'Date32'
ASSERT VALUE cafe_code_type = 'Int64'
ASSERT VALUE bags_type = 'Int64'
ASSERT VALUE unit_price_type = 'Decimal128(38, 2)'
SELECT arrow_typeof(order_date) AS order_date_type,
       arrow_typeof(cafe_code)  AS cafe_code_type,
       arrow_typeof(bags)       AS bags_type,
       arrow_typeof(unit_price) AS unit_price_type
FROM {{zone_name}}.wholesale.orders
WHERE order_id = 1001;


-- ----------------------------------------------------------------------------
-- 3. The files the flow has seen
-- ----------------------------------------------------------------------------
-- The flow keeps a row per file in the catalog: its state, its rows, its
-- SHA-256. flow_files reads it. This is what lets the next run skip a file it
-- has already loaded; it is metadata, so it is no table beside the orders.

ASSERT ROW_COUNT = 1
ASSERT VALUE state = 'loaded' WHERE file_name = 'orders_2026-12-01.csv'
ASSERT VALUE loaded_rows = 8 WHERE file_name = 'orders_2026-12-01.csv'
SELECT regexp_replace(replace(file_path, chr(92), '/'), '^.*/', '') AS file_name,
       state,
       loaded_rows
FROM flow_files('{{zone_name}}.wholesale.orders')
ORDER BY file_name;


-- ============================================================================
-- TUESDAY: a new column, a change, and an order sent again
-- ============================================================================
-- Tuesday's export brings a column Monday's did not have, discount_pct. It
-- also carries order 1003 again, now shipped, and order 1005 again, exactly
-- as it was. Monday's file is still in the folder.

FLOW wholesale_orders
    TYPE csv
    SOURCE {{zone_name}} PATH '{{data_subdir}}/landing'
    INTO {{zone_name}}.wholesale.orders
    COLUMNS (bags BIGINT)
    KEYS (order_id)
    WITH (
        SYSTEM_COLUMNS = 'inserted, updated, status',
        FILE_PATTERN   = 'orders_2026-12-01.csv, orders_2026-12-02.csv'
    );


-- ----------------------------------------------------------------------------
-- 4. Applied by key: one update, one left alone
-- ----------------------------------------------------------------------------
-- 1003 changed, so its row was updated and now comes from Tuesday's file.
-- 1005 came again unchanged, so its row was not touched: it is still the row
-- Monday's file inserted. The new column is NULL where no file gave it.

ASSERT ROW_COUNT = 3
ASSERT VALUE status = 'shipped' WHERE order_id = 1003
ASSERT VALUE df_row_status = 'U' WHERE order_id = 1003
ASSERT VALUE from_file = 'orders_2026-12-02.csv' WHERE order_id = 1003
ASSERT VALUE discount_pct IS NULL WHERE order_id = 1003
ASSERT VALUE df_row_status = 'I' WHERE order_id = 1005
ASSERT VALUE from_file = 'orders_2026-12-01.csv' WHERE order_id = 1005
ASSERT VALUE discount_pct = 5 WHERE order_id = 1009
SELECT order_id,
       status,
       discount_pct,
       df_row_status,
       regexp_replace(replace(df_file_path, chr(92), '/'), '^.*/', '') AS from_file
FROM {{zone_name}}.wholesale.orders
WHERE order_id IN (1003, 1005, 1009)
ORDER BY order_id;


-- ----------------------------------------------------------------------------
-- 5. Thirteen orders, Monday's file not read again
-- ----------------------------------------------------------------------------

ASSERT ROW_COUNT = 1
ASSERT VALUE orders = 13
ASSERT VALUE inserted = 12
ASSERT VALUE updated = 1
ASSERT VALUE without_discount = 8
SELECT COUNT(*)                                                AS orders,
       SUM(CASE WHEN df_row_status = 'I' THEN 1 ELSE 0 END)    AS inserted,
       SUM(CASE WHEN df_row_status = 'U' THEN 1 ELSE 0 END)    AS updated,
       SUM(CASE WHEN discount_pct IS NULL THEN 1 ELSE 0 END)   AS without_discount
FROM {{zone_name}}.wholesale.orders;


-- ----------------------------------------------------------------------------
-- 6. The column the table gained
-- ----------------------------------------------------------------------------
-- flow_changes reads each change a run made to a column, and how, from the
-- catalog.

ASSERT ROW_COUNT = 1
ASSERT VALUE how = 'added' WHERE column_name = 'discount_pct'
ASSERT VALUE to_type = 'BIGINT' WHERE column_name = 'discount_pct'
ASSERT VALUE from_type IS NULL WHERE column_name = 'discount_pct'
ASSERT VALUE status = 'applied' WHERE column_name = 'discount_pct'
SELECT column_name, from_type, to_type, how, status
FROM flow_changes('{{zone_name}}.wholesale.orders')
ORDER BY run, column_name;


-- ============================================================================
-- WEDNESDAY, FIRST A DRY RUN: what would the new export do?
-- ============================================================================
-- Wednesday's export has orders from a distributor whose cafés have codes
-- that are words: OSL-7, OSL-9, BGO-2. cafe_code is a BIGINT. DRY_RUN = true
-- plans the run, the column change included, and writes nothing.

FLOW wholesale_orders
    TYPE csv
    SOURCE {{zone_name}} PATH '{{data_subdir}}/landing'
    INTO {{zone_name}}.wholesale.orders
    COLUMNS (bags BIGINT)
    KEYS (order_id)
    WITH (
        SYSTEM_COLUMNS = 'inserted, updated, status',
        FILE_PATTERN   = 'orders_2026-12-01.csv, orders_2026-12-02.csv, orders_2026-12-03.csv',
        DRY_RUN        = true
    );


-- ----------------------------------------------------------------------------
-- 7. Nothing was written
-- ----------------------------------------------------------------------------

ASSERT ROW_COUNT = 1
ASSERT VALUE orders = 13
ASSERT VALUE cafe_code_type = 'Int64'
ASSERT VALUE files = 2
ASSERT VALUE changes = 1
SELECT (SELECT COUNT(*) FROM {{zone_name}}.wholesale.orders)                        AS orders,
       (SELECT arrow_typeof(cafe_code) FROM {{zone_name}}.wholesale.orders
         WHERE order_id = 1001)                                                     AS cafe_code_type,
       (SELECT COUNT(*) FROM flow_files('{{zone_name}}.wholesale.orders'))                AS files,
       (SELECT COUNT(*) FROM flow_changes('{{zone_name}}.wholesale.orders'))              AS changes;


-- ============================================================================
-- WEDNESDAY: the column follows its values
-- ============================================================================
-- The same run for real. Text holds both the numbers stored and the words
-- that came, so cafe_code moves from BIGINT to STRING by a rewrite of the
-- rows already there, in one commit; '101' is still Monday's café.

FLOW wholesale_orders
    TYPE csv
    SOURCE {{zone_name}} PATH '{{data_subdir}}/landing'
    INTO {{zone_name}}.wholesale.orders
    COLUMNS (bags BIGINT)
    KEYS (order_id)
    WITH (
        SYSTEM_COLUMNS = 'inserted, updated, status',
        FILE_PATTERN   = 'orders_2026-12-01.csv, orders_2026-12-02.csv, orders_2026-12-03.csv'
    );


-- ----------------------------------------------------------------------------
-- 8. Old and new codes in one text column
-- ----------------------------------------------------------------------------
-- 1009 was shipped on Wednesday, so its row now comes from that file.

ASSERT ROW_COUNT = 3
ASSERT VALUE cafe_code = '101' WHERE order_id = 1001
ASSERT VALUE cafe_code_kind = 'text' WHERE order_id = 1001
ASSERT VALUE cafe_code = 'OSL-7' WHERE order_id = 1014
ASSERT VALUE status = 'shipped' WHERE order_id = 1009
ASSERT VALUE df_row_status = 'U' WHERE order_id = 1009
ASSERT VALUE from_file = 'orders_2026-12-03.csv' WHERE order_id = 1009
SELECT order_id,
       cafe_code,
       CASE WHEN arrow_typeof(cafe_code) IN ('Utf8', 'Utf8View', 'LargeUtf8') THEN 'text'
            ELSE arrow_typeof(cafe_code) END                                AS cafe_code_kind,
       status,
       df_row_status,
       regexp_replace(replace(df_file_path, chr(92), '/'), '^.*/', '')     AS from_file
FROM {{zone_name}}.wholesale.orders
WHERE order_id IN (1001, 1009, 1014)
ORDER BY order_id;


-- ----------------------------------------------------------------------------
-- 9. The rewrite, as the catalog keeps it
-- ----------------------------------------------------------------------------
-- 13 rows were there to rewrite: Monday's 8 and Tuesday's 5 new orders.

ASSERT ROW_COUNT = 2
ASSERT VALUE how = 'rewrite' WHERE column_name = 'cafe_code'
ASSERT VALUE from_type = 'BIGINT' WHERE column_name = 'cafe_code'
ASSERT VALUE to_type = 'STRING' WHERE column_name = 'cafe_code'
ASSERT VALUE status = 'applied' WHERE column_name = 'cafe_code'
ASSERT VALUE rows_rewritten = 13 WHERE column_name = 'cafe_code'
SELECT column_name, from_type, to_type, how, status, row_count AS rows_rewritten
FROM flow_changes('{{zone_name}}.wholesale.orders')
ORDER BY run, column_name;


-- ----------------------------------------------------------------------------
-- 10. Eighteen orders
-- ----------------------------------------------------------------------------

ASSERT ROW_COUNT = 1
ASSERT VALUE orders = 18
ASSERT VALUE inserted = 16
ASSERT VALUE updated = 2
ASSERT VALUE word_codes = 4
SELECT COUNT(*)                                                AS orders,
       SUM(CASE WHEN df_row_status = 'I' THEN 1 ELSE 0 END)    AS inserted,
       SUM(CASE WHEN df_row_status = 'U' THEN 1 ELSE 0 END)    AS updated,
       SUM(CASE WHEN cafe_code LIKE '%-%' THEN 1 ELSE 0 END)   AS word_codes
FROM {{zone_name}}.wholesale.orders;


-- ============================================================================
-- WEDNESDAY AGAIN: a run with nothing new
-- ============================================================================
-- A schedule that fires twice, or a person who runs the flow again: every
-- file is the one already loaded, by its SHA-256, so the run loads nothing
-- and changes nothing.

FLOW wholesale_orders
    TYPE csv
    SOURCE {{zone_name}} PATH '{{data_subdir}}/landing'
    INTO {{zone_name}}.wholesale.orders
    COLUMNS (bags BIGINT)
    KEYS (order_id)
    WITH (
        SYSTEM_COLUMNS = 'inserted, updated, status',
        FILE_PATTERN   = 'orders_2026-12-01.csv, orders_2026-12-02.csv, orders_2026-12-03.csv'
    );


-- ----------------------------------------------------------------------------
-- 11. The same table as before
-- ----------------------------------------------------------------------------

ASSERT ROW_COUNT = 1
ASSERT VALUE orders = 18
ASSERT VALUE updated = 2
ASSERT VALUE files_loaded = 3
ASSERT VALUE changes = 2
SELECT (SELECT COUNT(*) FROM {{zone_name}}.wholesale.orders)                        AS orders,
       (SELECT COUNT(*) FROM {{zone_name}}.wholesale.orders
         WHERE df_row_status = 'U')                                                 AS updated,
       (SELECT COUNT(*) FROM flow_files('{{zone_name}}.wholesale.orders')
         WHERE state = 'loaded')                                                    AS files_loaded,
       (SELECT COUNT(*) FROM flow_changes('{{zone_name}}.wholesale.orders'))              AS changes;


-- ============================================================================
-- THURSDAY: a value that is not a whole number
-- ============================================================================
-- Someone typed 'ten' for order 1019's bags. bags is declared BIGINT, so the
-- flow holds the whole file: none of Thursday's four orders reach the table,
-- and its row in flow_files says why.

FLOW wholesale_orders
    TYPE csv
    SOURCE {{zone_name}} PATH '{{data_subdir}}/landing'
    INTO {{zone_name}}.wholesale.orders
    COLUMNS (bags BIGINT)
    KEYS (order_id)
    WITH (
        SYSTEM_COLUMNS = 'inserted, updated, status',
        FILE_PATTERN   = 'orders_2026-12-01.csv, orders_2026-12-02.csv, orders_2026-12-03.csv, orders_2026-12-04.csv'
    );


-- ----------------------------------------------------------------------------
-- 12. Held, with the column and the value named
-- ----------------------------------------------------------------------------

ASSERT ROW_COUNT = 4
ASSERT VALUE state = 'held' WHERE file_name = 'orders_2026-12-04.csv'
ASSERT VALUE loaded_rows IS NULL WHERE file_name = 'orders_2026-12-04.csv'
ASSERT VALUE names_the_column = true WHERE file_name = 'orders_2026-12-04.csv'
ASSERT VALUE names_the_value = true WHERE file_name = 'orders_2026-12-04.csv'
ASSERT VALUE state = 'loaded' WHERE file_name = 'orders_2026-12-03.csv'
SELECT regexp_replace(replace(file_path, chr(92), '/'), '^.*/', '') AS file_name,
       state,
       loaded_rows,
       reason LIKE '%''bags''%' AS names_the_column,
       reason LIKE '%''ten''%'  AS names_the_value,
       reason
FROM flow_files('{{zone_name}}.wholesale.orders')
ORDER BY file_name;


-- ----------------------------------------------------------------------------
-- 13. None of Thursday's orders are in the table
-- ----------------------------------------------------------------------------

ASSERT ROW_COUNT = 1
ASSERT VALUE orders = 18
ASSERT VALUE thursday_orders = 0
SELECT COUNT(*)                                                         AS orders,
       SUM(CASE WHEN order_id BETWEEN 1019 AND 1022 THEN 1 ELSE 0 END)  AS thursday_orders
FROM {{zone_name}}.wholesale.orders;


-- ============================================================================
-- FRIDAY: the corrected Thursday export
-- ============================================================================
-- The ERP sends Thursday's export again, corrected, as a file of its own.
-- The held file stays held; the corrected one loads.

FLOW wholesale_orders
    TYPE csv
    SOURCE {{zone_name}} PATH '{{data_subdir}}/landing'
    INTO {{zone_name}}.wholesale.orders
    COLUMNS (bags BIGINT)
    KEYS (order_id)
    WITH (
        SYSTEM_COLUMNS = 'inserted, updated, status',
        FILE_PATTERN   = 'orders_2026-12-01.csv, orders_2026-12-02.csv, orders_2026-12-03.csv, orders_2026-12-04.csv, orders_2026-12-04_resend.csv'
    );


-- ----------------------------------------------------------------------------
-- 14. Thursday's orders, from the corrected file
-- ----------------------------------------------------------------------------

ASSERT ROW_COUNT = 4
ASSERT VALUE bags = 10 WHERE order_id = 1019
ASSERT VALUE from_file = 'orders_2026-12-04_resend.csv' WHERE order_id = 1019
ASSERT VALUE cafe_code = 'BGO-2' WHERE order_id = 1022
ASSERT VALUE df_row_status = 'I' WHERE order_id = 1020
SELECT order_id,
       cafe_code,
       bags,
       df_row_status,
       regexp_replace(replace(df_file_path, chr(92), '/'), '^.*/', '') AS from_file
FROM {{zone_name}}.wholesale.orders
WHERE order_id >= 1019
ORDER BY order_id;


-- ----------------------------------------------------------------------------
-- 15. Five files: four loaded, one held
-- ----------------------------------------------------------------------------

ASSERT ROW_COUNT = 2
ASSERT VALUE files = 4 WHERE state = 'loaded'
ASSERT VALUE files = 1 WHERE state = 'held'
SELECT state, COUNT(*) AS files
FROM flow_files('{{zone_name}}.wholesale.orders')
GROUP BY state
ORDER BY state;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================
-- The week in one row: 22 orders from 12 cafés, each order once, two of them
-- updated, the gross value of the bags and the value after each order's
-- discount.

ASSERT ROW_COUNT = 1
ASSERT VALUE orders = 22
ASSERT VALUE distinct_orders = 22
ASSERT VALUE cafes = 12
ASSERT VALUE word_codes = 6
ASSERT VALUE open_orders = 20
ASSERT VALUE shipped_orders = 2
ASSERT VALUE inserted = 20
ASSERT VALUE updated = 2
ASSERT VALUE total_bags = 153
ASSERT VALUE gross_value = 2585.50
ASSERT VALUE net_value = 2462.26
SELECT COUNT(*)                                                         AS orders,
       COUNT(DISTINCT order_id)                                         AS distinct_orders,
       COUNT(DISTINCT cafe_code)                                        AS cafes,
       SUM(CASE WHEN cafe_code LIKE '%-%' THEN 1 ELSE 0 END)            AS word_codes,
       SUM(CASE WHEN status = 'open' THEN 1 ELSE 0 END)                 AS open_orders,
       SUM(CASE WHEN status = 'shipped' THEN 1 ELSE 0 END)              AS shipped_orders,
       SUM(CASE WHEN df_row_status = 'I' THEN 1 ELSE 0 END)             AS inserted,
       SUM(CASE WHEN df_row_status = 'U' THEN 1 ELSE 0 END)             AS updated,
       SUM(bags)                                                        AS total_bags,
       SUM(bags * unit_price)                                           AS gross_value,
       ROUND(SUM(bags * unit_price * (100 - COALESCE(discount_pct, 0)) / 100), 2) AS net_value
FROM {{zone_name}}.wholesale.orders;


-- ============================================================================
-- IN PRODUCTION
-- ============================================================================
-- The same flow without FILE_PATTERN, in a pipeline that runs it at 21:00
-- every evening, after the ERP's export:
--
--   PIPELINE wholesale_orders_load
--     DESCRIPTION 'Wholesale orders from the ERP'
--     SCHEDULE '0 21 * * *';
--
--   FLOW wholesale_orders
--     TYPE csv
--     SOURCE <zone> PATH 'erp/orders'
--     INTO <zone>.wholesale.orders
--     COLUMNS (bags BIGINT)
--     KEYS (order_id)
--     WITH (SYSTEM_COLUMNS = 'inserted, updated, status');
--
-- Each run's statements, the tables it read and wrote, and its ASSERT
-- results are on the run's page; the lineage page draws the folder, the flow
-- and the table it keeps.
