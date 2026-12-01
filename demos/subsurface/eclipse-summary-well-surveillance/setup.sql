-- ============================================================================
-- Well Surveillance from Simulator Summary - Setup Script
-- ============================================================================
-- A simulator writes what its wells did as two files that mean nothing apart:
--
--   HAVDEMO_B.SMSPEC   what the places of a step are: keyword, well, unit
--   HAVDEMO_B.UNSMRY   the steps, each a PARAMS array of 1213 numbers
--
-- The name of a number is its place, so the two are joined on element_index.
-- The places past the thousandth are in a second record of the same array,
-- because the format writes a thousand numbers at a time.
--
-- Beside them are the same summary as a file a report step (.S0001 and on),
-- the RFT file with the formation pressures four tests measured, and a copy of
-- the summary taken while the run was still going, which ends inside an array.
--
-- The files were written with resfo, an independent library, for a field that
-- does not exist.
--
--   1. spec       external, the specification
--   2. summary    external, PARAMS and MINISTEP of the unified file
--   3. by_report  external, the same from a file a report step
--   4. rft        external, formation tests
--   5. running    external, the copy that ends too soon, on_damage = 'stop'
--   6. well_step  DELTA, one row per well per time step, loaded once
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.well_surveillance
    COMMENT 'ECLIPSE summary and RFT output: vectors named by a specification';


-- ----------------------------------------------------------------------------
-- STEP 2: The specification and the steps
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.well_surveillance.spec
USING ECLIPSE
LOCATION '{{data_subdir}}/spec';

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.well_surveillance.summary
USING ECLIPSE
LOCATION '{{data_subdir}}/unified'
OPTIONS (
    keywords = 'PARAMS,MINISTEP',
    file_metadata = '{"columns":["df_file_name"]}'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.well_surveillance.by_report
USING ECLIPSE
LOCATION '{{data_subdir}}/steps'
OPTIONS (
    file_metadata = '{"columns":["df_file_name"]}'
);


-- ----------------------------------------------------------------------------
-- STEP 3: Formation tests, and a run that was still going
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.well_surveillance.rft
USING ECLIPSE
LOCATION '{{data_subdir}}/rft';

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.well_surveillance.running
USING ECLIPSE
LOCATION '{{data_subdir}}/running'
OPTIONS (
    on_damage = 'stop'
);


-- ----------------------------------------------------------------------------
-- STEP 4: What surveillance keeps
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.well_surveillance.well_step (
    source_file  VARCHAR,
    step_no      BIGINT,
    days         DOUBLE,
    well         VARCHAR,
    oil_rate     DOUBLE,
    water_cut    DOUBLE,
    bhp          DOUBLE
) LOCATION '{{data_subdir}}/curated/well_step';
