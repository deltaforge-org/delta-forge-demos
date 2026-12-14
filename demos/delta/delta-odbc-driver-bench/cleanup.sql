-- Cleanup: ACME Heat Pumps: Tracing a Bad Compressor Lot (ODBC Wire Benchmark)
-- Drop order: tables that point at others first, reference tables last, then
-- the schema. WITH FILES removes the _delta_log and Parquet files too.

DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.community_posts       WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.document_archive      WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.knowledge_articles    WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.telemetry_readings    WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.case_visit_reports    WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.service_cases         WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.manufactured_units    WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.payments              WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.sales_orders          WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.product_catalog       WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.customers             WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.fault_codes           WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.plants                WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.countries             WITH FILES;

-- Tables of version 2 of this demo, which version 3 replaced. They are
-- dropped here so that an environment that still holds them ends up clean.
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.market_ticks          WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.manufacturing_runs    WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.support_tickets       WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.banking_transactions  WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.shipment_orders       WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.patient_records       WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.acme.forum_posts           WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.acme;

-- Tables of version 1, which used a schema named bench. The schema itself
-- stays, because extras/huge_fixed_narrow_200m.sql creates a table in it.
DROP DELTA TABLE IF EXISTS {{zone_name}}.bench.fixed_narrow      WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.bench.fixed_wide        WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.bench.string_narrow     WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.bench.string_wide_kv    WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.bench.string_long       WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.bench.binary_blobs      WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.bench.decimal_temporal  WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.bench.nested_json       WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.bench.null_heavy        WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.bench.skewed_strings    WITH FILES;
