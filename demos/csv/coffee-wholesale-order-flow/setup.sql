-- ============================================================================
-- Coffee Wholesale: Daily ERP Order Exports Kept by a Flow - Setup Script
-- ============================================================================
-- A coffee roaster sells beans by the bag to cafés. Its ERP writes the day's
-- wholesale orders to one CSV file each evening, and the files land in one
-- folder:
--
--   orders_2026-12-01.csv          Monday     8 orders
--   orders_2026-12-02.csv          Tuesday    5 new orders, a status change,
--                                             a re-sent order, and a new
--                                             column: discount_pct
--   orders_2026-12-03.csv          Wednesday  a distributor's cafés with codes
--                                             that are words (OSL-7, BGO-2)
--   orders_2026-12-04.csv          Thursday   'ten' typed where bags is a count
--   orders_2026-12-04_resend.csv   Friday     the corrected Thursday export
--
-- One FLOW keeps the folder in a Delta table. queries.sql runs it once per
-- day, and each run reads only the files that are new; the table's columns
-- follow the files as they change. Every expected value in queries.sql was
-- computed by compute_proofs.py, a second model of the flow written on
-- Python's csv module rather than on the engine.
--
-- This script makes the zone and the schema. The flow makes the orders table
-- on its first run, and nothing beside it: what it keeps of itself (a row per
-- file it looked at, each change it made to a column) is metadata, kept in
-- the catalog and read with flow_files and flow_changes. Every file's rows are
-- proven before they are committed; the record of it, orders_metadata and
-- orders_proof, is kept only WITH (PROOF_TABLES = true), which this demo does
-- not set.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.wholesale
    COMMENT 'Wholesale orders from the ERP, kept by a flow';


-- ----------------------------------------------------------------------------
-- STEP 2: Start from nothing
-- ----------------------------------------------------------------------------
-- A flow remembers every file it has loaded. Dropping its table with its
-- files forgets that, so an earlier run of this demo cannot make Monday's run find nothing
-- new.
-- ----------------------------------------------------------------------------

DROP DELTA TABLE IF EXISTS {{zone_name}}.wholesale.orders WITH FILES;
-- An earlier version of the engine kept the flow's ledger and its column
-- changes as tables beside the orders; a run would move them into the
-- catalog, so any left behind go too.
DROP DELTA TABLE IF EXISTS {{zone_name}}.wholesale.orders_files WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.wholesale.orders_changes WITH FILES;
-- Kept only WITH (PROOF_TABLES = true): dropped if a run left them.
DROP DELTA TABLE IF EXISTS {{zone_name}}.wholesale.orders_metadata WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.wholesale.orders_proof WITH FILES;
