-- ============================================================================
-- Ground Investigation Archive Migration - Setup Script
-- ============================================================================
-- A river wall was investigated in 1998 and delivered in AGS3. The client has
-- since had it issued again in AGS4, by hand. Before the archive copy is
-- retired the two are held against each other, row by row:
--
--   1998_pier_4.ags   AGS3: "**GEOL" opens a group, nothing says a type
--   2026_pier_4.ags   AGS4: GROUP, HEADING, UNIT, TYPE and DATA rows
--
-- The old one has a description that goes on under <CONT>, quotes inside a
-- quoted text, a group of the project's own, and tests with no result. The new
-- one has two mistakes of whoever typed it.
--
-- The AGS3 was written with Python's CSV writer and the AGS4 with python-ags4,
-- the library of the AGS Data Format Working Group, for a site that does not
-- exist.
--
--   1. archive          external, every field of the AGS3 file, in long form
--   2. old_holes, old_strata, old_tests, old_piles   external, a group each
--   3. new_locations, new_strata, new_tests          external, a group each
--   4. migrated_strata  DELTA, the strata that agree, loaded once
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.ags_migration
    COMMENT 'A ground investigation in AGS3 held against its AGS4 issue';


-- ----------------------------------------------------------------------------
-- STEP 2: The archive copy
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.ags_migration.archive
USING AGS4
LOCATION '{{data_subdir}}/ags3';

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.ags_migration.old_holes
USING AGS4
LOCATION '{{data_subdir}}/ags3'
OPTIONS (
    'group' = 'HOLE'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.ags_migration.old_strata
USING AGS4
LOCATION '{{data_subdir}}/ags3'
OPTIONS (
    'group' = 'GEOL',
    file_metadata = '{"columns":["df_file_name"]}'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.ags_migration.old_tests
USING AGS4
LOCATION '{{data_subdir}}/ags3'
OPTIONS (
    'group' = 'ISPT'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.ags_migration.old_piles
USING AGS4
LOCATION '{{data_subdir}}/ags3'
OPTIONS (
    'group' = 'PILE'
);


-- ----------------------------------------------------------------------------
-- STEP 3: The issue that replaces it
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.ags_migration.new_locations
USING AGS4
LOCATION '{{data_subdir}}/ags4'
OPTIONS (
    'group' = 'LOCA'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.ags_migration.new_strata
USING AGS4
LOCATION '{{data_subdir}}/ags4'
OPTIONS (
    'group' = 'GEOL'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.ags_migration.new_tests
USING AGS4
LOCATION '{{data_subdir}}/ags4'
OPTIONS (
    'group' = 'ISPT'
);


-- ----------------------------------------------------------------------------
-- STEP 4: What is migrated
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.ags_migration.migrated_strata (
    source_file  VARCHAR,
    hole         VARCHAR,
    top_m        DOUBLE,
    base_m       DOUBLE,
    legend       VARCHAR,
    description  VARCHAR
) LOCATION '{{data_subdir}}/curated/migrated_strata';
