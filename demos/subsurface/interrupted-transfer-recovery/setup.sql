-- ============================================================================
-- What a Broken Line Left - Setup Script
-- ============================================================================
-- A camp sends nine deliveries home over a satellite line, and the line breaks
-- in every one of them. Two days later they come again, whole. What can be told
-- in between, and was it right?
--
--   seismic      SEG-Y      48 traces, broken in the 32nd
--   nodes        SEG-D      12 traces, broken in the 9th
--   properties   GRDECL     2 arrays of 120 cells, broken in a number of the 2nd
--   postplot     P1/90      40 shots, broken in the easting of the 24th
--   positioning  P2/11      40 events and more, broken in the 31st event
--   bins         P6/11      99 nodes, broken in the northing of the 71st
--   boreholes    AGS4       40 strata, broken in the description of the 23rd
--   wells        WITSML     8 wells in ISO-8859-1, broken in the 6th
--   tracks       GeoJSON    12 lines, with a piece of the 7th missing
--
-- Read as they are the files in received are errors, which say where they end:
-- part of an easting is another easting. on_damage = 'stop' reads what is whole
-- before that, and 'skip' leaves out the record that is not.
--
-- The SEG-Y was written with segyio, the AGS4 with python-ags4, the WITSML with
-- lxml, the rest from their layouts. No place in them exists.
--
--   1.  seismic_received     2.  seismic_resent
--   3.  nodes_received       4.  nodes_resent
--   5.  properties_received  6.  properties_resent
--   7.  postplot_received    8.  postplot_resent     9. postplot_remarks
--   10. positioning_received 11. positioning_resent
--   12. bins_received        13. bins_resent
--   14. boreholes_received   15. boreholes_resent
--   16. wells_received       17. wells_resent
--   18. tracks_received      19. tracks_resent       all external
--   20. recovery             DELTA, one row per delivery, loaded once
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.broken_line
    COMMENT 'Nine deliveries a broken line cut short, beside the ones that were sent again';


-- ----------------------------------------------------------------------------
-- STEP 2: Seismic
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.seismic_received
USING SEGY
LOCATION '{{data_subdir}}/received/seismic'
OPTIONS (
    long_form = 'true',
    on_damage = 'stop',
    headers = 'common'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.seismic_resent
USING SEGY
LOCATION '{{data_subdir}}/resent/seismic'
OPTIONS (
    long_form = 'true',
    headers = 'common'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.nodes_received
USING SEGD
LOCATION '{{data_subdir}}/received/nodes'
OPTIONS (
    on_damage = 'stop'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.nodes_resent
USING SEGD
LOCATION '{{data_subdir}}/resent/nodes';


-- ----------------------------------------------------------------------------
-- STEP 3: The model
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.properties_received
USING GRDECL
LOCATION '{{data_subdir}}/received/properties'
OPTIONS (
    dimensions = '6,5,4',
    on_damage = 'stop',
    include_inactive = 'false'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.properties_resent
USING GRDECL
LOCATION '{{data_subdir}}/resent/properties'
OPTIONS (
    dimensions = '6,5,4',
    include_inactive = 'false'
);


-- ----------------------------------------------------------------------------
-- STEP 4: Navigation
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.postplot_received
USING UKOOA
LOCATION '{{data_subdir}}/received/postplot'
OPTIONS (
    on_damage = 'skip'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.postplot_resent
USING UKOOA
LOCATION '{{data_subdir}}/resent/postplot';

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.postplot_remarks
USING UKOOA
LOCATION '{{data_subdir}}/received/postplot'
OPTIONS (
    records = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.positioning_received
USING P2NAV
LOCATION '{{data_subdir}}/received/positioning'
OPTIONS (
    on_damage = 'stop'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.positioning_resent
USING P2NAV
LOCATION '{{data_subdir}}/resent/positioning';

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.bins_received
USING BINGRID
LOCATION '{{data_subdir}}/received/bins'
OPTIONS (
    record_types = 'B6',
    on_damage = 'stop'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.bins_resent
USING BINGRID
LOCATION '{{data_subdir}}/resent/bins'
OPTIONS (
    record_types = 'B6'
);


-- ----------------------------------------------------------------------------
-- STEP 5: Documents
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.boreholes_received
USING AGS4
LOCATION '{{data_subdir}}/received/boreholes'
OPTIONS (
    'group' = 'GEOL',
    on_damage = 'stop'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.boreholes_resent
USING AGS4
LOCATION '{{data_subdir}}/resent/boreholes'
OPTIONS (
    'group' = 'GEOL'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.wells_received
USING WITSML
LOCATION '{{data_subdir}}/received/wells'
OPTIONS (
    on_damage = 'stop',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.wells_resent
USING WITSML
LOCATION '{{data_subdir}}/resent/wells'
OPTIONS (blank_undefined = 'true');

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.tracks_received
USING GEOJSON
LOCATION '{{data_subdir}}/received/tracks'
OPTIONS (
    on_damage = 'skip'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.broken_line.tracks_resent
USING GEOJSON
LOCATION '{{data_subdir}}/resent/tracks';


-- ----------------------------------------------------------------------------
-- STEP 6: What is kept
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.broken_line.recovery (
    delivery   VARCHAR,
    received   BIGINT,
    resent     BIGINT
) LOCATION '{{data_subdir}}/curated/recovery';
