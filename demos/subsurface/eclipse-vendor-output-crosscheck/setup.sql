-- ============================================================================
-- Simulator Output Crosscheck - Setup Script
-- ============================================================================
-- A reservoir team changes simulators and runs the same model on the old one
-- and the new one, and through a converter for the partner who has neither.
-- The restart output arrives three ways:
--
--   unified     BRAGE_A.UNRST    one binary file, big-endian, a SEQNUM a step
--   formatted   BRAGE_A.FUNRST   the same as text
--   numbered    BRAGE_A.X0000..  a file a step, little-endian, no SEQNUM
--
-- They should be one answer, and the crosscheck is whether they are: 1500
-- cells by 4 report steps by three properties.
--
-- A file a step has no SEQNUM to say which step it is. The step is in the name,
-- so df_file_name is a key here and not a curiosity.
--
-- The binary and the text were written with resfo, an independent library, for
-- a model that does not exist. The little-endian files are its big-endian ones
-- with the bytes of their words turned, which is what a simulator on such a
-- machine writes.
--
--   1. unified     external, one row per array element
--   2. formatted   external, the same from text
--   3. numbered    external, the same from a file a step
--   4. cell_state  DELTA, one row per cell per step, accepted once
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.simulator_output
    COMMENT 'ECLIPSE restart output: binary, formatted and little-endian compared';


-- ----------------------------------------------------------------------------
-- STEP 2: The same model three ways
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.simulator_output.unified
USING ECLIPSE
LOCATION '{{data_subdir}}/unified'
OPTIONS (
    file_metadata = '{"columns":["df_file_name"]}'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.simulator_output.formatted
USING ECLIPSE
LOCATION '{{data_subdir}}/formatted'
OPTIONS (
    file_metadata = '{"columns":["df_file_name"]}'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.simulator_output.numbered
USING ECLIPSE
LOCATION '{{data_subdir}}/numbered'
OPTIONS (
    keywords = 'PRESSURE,SWAT,SGAS,ZWEL',
    file_metadata = '{"columns":["df_file_name"]}'
);


-- ----------------------------------------------------------------------------
-- STEP 3: What the team keeps
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.simulator_output.cell_state (
    source_file  VARCHAR,
    report_step  BIGINT,
    cell         BIGINT,
    pressure     DOUBLE,
    swat         DOUBLE,
    sgas         DOUBLE
) LOCATION '{{data_subdir}}/curated/cell_state';
