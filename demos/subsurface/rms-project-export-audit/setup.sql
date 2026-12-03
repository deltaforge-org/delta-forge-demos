-- ============================================================================
-- Reservoir Modelling Project Export Audit - Setup Script
-- ============================================================================
-- A partner exports a modelling project and the operator audits it before it
-- is loaded. Three formats of one package, and of each a part is wanted or a
-- habit of the one that wrote it is in the way:
--
--   parameters  2026-06-01_project.roff    four parameters of 3000 cells
--   wells       T-1, T-2 and T-3.rmswell   five logs, undefined where absent
--   renamed     top_reservoir.map          an Irap binary surface, not called so
--   foreign     base_reservoir.irap        99999 where there is no surface
--
-- The parameters were written with roffio and the rest with xtgeo, both
-- Equinor's libraries, for a project that does not exist.
--
--   1. parameters      external, every parameter, undefined is NULL
--   2. porosity        external, parameters = 'PORO,FACIES'
--   3. as_written      external, blank_undefined = 'false', undefined is -999
--   4. wells           external, with the head of the well in each row
--   5. wells_prefixed  external, well_prefix = 'head_'
--   6. wells_two_logs  external, two logs, no head, and -999 left as it is
--   7. top             external, variant = 'binary', by the bytes and not the name
--   8. base_as_is      external, 99999 is a depth
--   9. base            external, undefined_value = '99999'
--  10. well_summary    DELTA, a row a well, loaded once
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.project_audit
    COMMENT 'A reservoir modelling project export: parameters, wells and surfaces';


-- ----------------------------------------------------------------------------
-- STEP 2: Parameters of the grid
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.project_audit.parameters
USING ROFF
LOCATION '{{data_subdir}}/parameters'
OPTIONS (blank_undefined = 'true', include_inactive = 'false');

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.project_audit.porosity
USING ROFF
LOCATION '{{data_subdir}}/parameters'
OPTIONS (
    parameters = 'PORO,FACIES',
    blank_undefined = 'true',
    include_inactive = 'false'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.project_audit.as_written
USING ROFF
LOCATION '{{data_subdir}}/parameters'
OPTIONS (
    blank_undefined = 'false',
    include_inactive = 'false'
);


-- ----------------------------------------------------------------------------
-- STEP 3: Wells
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.project_audit.wells
USING RMSWELL
LOCATION '{{data_subdir}}/wells'
OPTIONS (
    file_metadata = '{"columns":["df_file_name"]}',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.project_audit.wells_prefixed
USING RMSWELL
LOCATION '{{data_subdir}}/wells'
OPTIONS (
    well_prefix = 'head_',
    logs = 'MDepth',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.project_audit.wells_two_logs
USING RMSWELL
LOCATION '{{data_subdir}}/wells'
OPTIONS (
    include_well_header = 'false',
    logs = 'PHIT,Zone',
    blank_undefined = 'false',
    file_metadata = '{"columns":["df_file_name"]}'
);


-- ----------------------------------------------------------------------------
-- STEP 4: Surfaces
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.project_audit.top
USING IRAP
LOCATION '{{data_subdir}}/renamed'
OPTIONS (
    variant = 'binary',
    file_extension = 'map',
    include_undefined_nodes = 'false',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.project_audit.base_as_is
USING IRAP
LOCATION '{{data_subdir}}/foreign'
OPTIONS (include_undefined_nodes = 'false', blank_undefined = 'true');

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.project_audit.base
USING IRAP
LOCATION '{{data_subdir}}/foreign'
OPTIONS (
    undefined_value = '99999',
    include_undefined_nodes = 'false',
    blank_undefined = 'true'
);


-- ----------------------------------------------------------------------------
-- STEP 5: What the operator loads
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.project_audit.well_summary (
    source_file  VARCHAR,
    well         VARCHAR,
    samples      BIGINT,
    with_phit    BIGINT,
    mean_phit    DOUBLE
) LOCATION '{{data_subdir}}/curated/well_summary';
