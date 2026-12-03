-- ============================================================================
-- Blocked Well Handover: RMS Wells from Two Projects - Setup Script
-- ============================================================================
-- A geomodelling team hands its blocked wells to petrophysics for a
-- net-to-gross review of the Hugin reservoir. The wells come out of RMS in
-- its own ASCII well format: what a LAS log becomes once it has been loaded
-- into a project, blocked, zoned and given facies.
--
--   11 May   Hugin geomodel v7      NO 15/9-F-11 T2, NO 15/9-F-12
--   12 May   the 2019 legacy model  NO 15/9-F-14, for comparison
--
-- The legacy project wrote no kelly bushing height, never computed
-- permeability, and numbered its facies differently: code 1 is Channel in
-- the current project and Shale in the legacy one.
--
--   1. well_logs      external, DISCOVER over the landing folder
--   2. blocked_wells  DELTA, the curated samples, labelled rather than coded
--
-- Every expected value in queries.sql was computed by compute_proofs.py, a
-- second RMS well reader written from the format as xtgeo reads it rather
-- than from the engine's.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.geomodel_wells
    COMMENT 'Blocked wells exported from RMS, read in place and curated into Delta';


-- ----------------------------------------------------------------------------
-- STEP 2: Register the landing folder with DISCOVER
-- ----------------------------------------------------------------------------
-- The files carry RMS's own `.w` extension, which says nothing about the
-- format on its own. DISCOVER recognises the well from the shape of its first
-- four lines: a version number, a description, a well head that ends in two
-- or three numbers, and a log count.
--
-- One row per sample, the LAS shape: the well head rides on every row, then
-- the three coordinates of the sample, then one column per log. A coded log
-- gets a `<name>_label` column beside it, decoded through the code table the
-- file itself declares. One table over the three wells is the union of their
-- logs, so F-14's missing permeability is a NULL, not a failed read.
-- ----------------------------------------------------------------------------

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.geomodel_wells.well_logs;

DISCOVER {{zone_name}}.geomodel_wells.well_logs
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true, blank_undefined = 'true');


-- ----------------------------------------------------------------------------
-- STEP 3: The curated Delta samples
-- ----------------------------------------------------------------------------
-- Zone and facies are stored by LABEL only. The codes are each project's own
-- numbering and mean nothing outside the file that declared them, so keeping
-- them in a table that mixes projects is an invitation to group by them.
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.geomodel_wells.blocked_wells (
    well_name     VARCHAR,
    project       VARCHAR,
    delivered_on  VARCHAR,
    source_file   VARCHAR,
    rkb_m         DOUBLE,
    x_utme        DOUBLE,
    y_utmn        DOUBLE,
    z_tvdss       DOUBLE,
    zone          VARCHAR,
    facies        VARCHAR,
    phit          DOUBLE,
    klogh_md      DOUBLE
) LOCATION '{{data_subdir}}/curated/blocked_wells';
