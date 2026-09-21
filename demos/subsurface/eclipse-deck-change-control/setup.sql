-- ============================================================================
-- Simulation Deck Change Control: ECLIPSE .DATA Revisions - Setup Script
-- ============================================================================
-- A reservoir engineering team keeps its simulation input under change
-- control. Every revision of the history-match deck is archived into the lake
-- as it is issued, so "which wells did revision B add, and which rate limits
-- did it change" is a query over the archive rather than a diff over a dozen
-- text files.
--
--   2 March    NORDLAND rev A   two producers, one injector, a one year run
--   9 March    NORDLAND rev B   an infill producer from its own file, a rate
--                               cut, a second forecast year
--
-- A deck is not one file. Both revisions pull their grid, their fluid
-- properties and their well schedule in with INCLUDE, and revision B's
-- schedule includes a further file of its own:
--
--   landing/
--     2026-03-02_nordland_rev_a.DATA
--     2026-03-09_nordland_rev_b.DATA
--     include/grid.inc  props.inc  schedule_r1.inc  schedule_r2.inc
--     include/wells/infill.inc
--
--   1. decks          external, DISCOVER over the landing folder
--   2. deck_archive   DELTA, every item of every issued revision
--
-- Every expected value in queries.sql was computed by compute_proofs.py, a
-- second deck reader written from the ECLIPSE input grammar rather than from
-- the engine's.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.reservoir_simulation
    COMMENT 'ECLIPSE input decks under change control, read in place and archived into Delta';


-- ----------------------------------------------------------------------------
-- STEP 2: Register the landing folder with DISCOVER
-- ----------------------------------------------------------------------------
-- DISCOVER recognises the deck from its RUNSPEC section, not from the .DATA
-- extension. Only the two .DATA files become part of the table: the include
-- files are followed from the deck that names them, each resolved beside the
-- file that wrote the INCLUDE, so revision B's `wells/infill.inc` is found
-- under include/ rather than under landing/.
--
-- One row per ITEM, in long form. DIMENS, a WELSPECS well table and a
-- property array have nothing structurally in common, so the reader reports
-- the deck as written and SQL pivots it into whatever the question needs.
-- ----------------------------------------------------------------------------

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.reservoir_simulation.decks;

DISCOVER {{zone_name}}.reservoir_simulation.decks
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true);


-- ----------------------------------------------------------------------------
-- STEP 3: The deck archive
-- ----------------------------------------------------------------------------
-- Every item of every issued revision, tagged with the revision and the day
-- it was issued. `defined_in` is the file an item was written in, which is
-- what change control asks when a revision touches an include rather than the
-- deck itself. Columns are renamed away from `section`, `text`, `value`,
-- `repeat` and `line`, so the archive can be queried without quoting.
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.reservoir_simulation.deck_archive (
    revision      VARCHAR,
    issued_on     VARCHAR,
    source_deck   VARCHAR,
    deck_section  VARCHAR,
    keyword       VARCHAR,
    occurrence    INTEGER,
    record_index  INTEGER,
    item_index    INTEGER,
    item_text     VARCHAR,
    item_value    DOUBLE,
    repeat_count  INTEGER,
    is_default    BOOLEAN,
    defined_in    VARCHAR
) LOCATION '{{data_subdir}}/curated/deck_archive';
