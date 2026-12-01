-- ============================================================================
-- Survey Exchange by Record Type - Setup Script
-- ============================================================================
-- A survey hands over three files of the IOGP family, and each has several
-- kinds of record in it, of which a question is about one:
--
--   postplot      P1/11   40 fired sources and 4 seabed nodes
--   raw           P2/11   118 event and network records, 6 tides, the header
--   grid          P6/11   99 bin nodes and the 4 corners of the perimeter
--   wrong_header  P6/11   the same grid, issued with its two coordinate
--                         systems called each other
--
-- The files are those of three other demos here, for a survey that does not
-- exist. The last was made by exchanging two words of the header.
--
--   1. sources         external, record_types = 'S1'
--   2. nodes           external, record_types = 'P1', fields = 'all'
--   3. postplot_notes  external, records = 'true'
--   4. header          external, record_classes = 'HC,H2'
--   5. observations    external, record_classes = 'E2,T2'
--   6. bin_nodes       external, record_types = 'B6'
--   7. perimeter       external, record_types = 'M6'
--   8. as_declared     external, the wrong header believed
--   9. corrected       external, bin_grid_slot = '1'
--  10. shot_register   DELTA, one row per shot, loaded once
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.survey_exchange
    COMMENT 'IOGP P1/11, P2/11 and P6/11 read by the kind of record';


-- ----------------------------------------------------------------------------
-- STEP 2: The post-plot
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.survey_exchange.sources
USING UKOOA
LOCATION '{{data_subdir}}/postplot'
OPTIONS (
    record_types = 'S1',
    file_metadata = '{"columns":["df_file_name"]}'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.survey_exchange.nodes
USING UKOOA
LOCATION '{{data_subdir}}/postplot'
OPTIONS (
    record_types = 'P1',
    fields = 'all'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.survey_exchange.postplot_notes
USING UKOOA
LOCATION '{{data_subdir}}/postplot'
OPTIONS (
    records = 'true'
);


-- ----------------------------------------------------------------------------
-- STEP 3: Raw positioning
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.survey_exchange.header
USING P2NAV
LOCATION '{{data_subdir}}/raw'
OPTIONS (
    record_classes = 'HC,H2'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.survey_exchange.observations
USING P2NAV
LOCATION '{{data_subdir}}/raw'
OPTIONS (
    record_classes = 'E2,T2'
);


-- ----------------------------------------------------------------------------
-- STEP 4: The bin grid
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.survey_exchange.bin_nodes
USING BINGRID
LOCATION '{{data_subdir}}/grid'
OPTIONS (
    record_types = 'B6'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.survey_exchange.perimeter
USING BINGRID
LOCATION '{{data_subdir}}/grid'
OPTIONS (
    record_types = 'M6'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.survey_exchange.as_declared
USING BINGRID
LOCATION '{{data_subdir}}/wrong_header'
OPTIONS (
    record_types = 'B6'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.survey_exchange.corrected
USING BINGRID
LOCATION '{{data_subdir}}/wrong_header'
OPTIONS (
    record_types = 'B6',
    bin_grid_slot = '1'
);


-- ----------------------------------------------------------------------------
-- STEP 5: What is kept
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.survey_exchange.shot_register (
    source_file  VARCHAR,
    line_name    VARCHAR,
    shot         BIGINT,
    easting      DOUBLE,
    northing     DOUBLE
) LOCATION '{{data_subdir}}/curated/shot_register';
