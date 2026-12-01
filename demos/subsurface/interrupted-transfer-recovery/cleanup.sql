-- Cleanup: What a Broken Line Left

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.seismic_received WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.seismic_resent WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.nodes_received WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.nodes_resent WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.properties_received WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.properties_resent WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.postplot_received WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.postplot_resent WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.postplot_remarks WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.positioning_received WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.positioning_resent WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.bins_received WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.bins_resent WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.boreholes_received WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.boreholes_resent WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.wells_received WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.wells_resent WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.tracks_received WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.broken_line.tracks_resent WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.broken_line.recovery WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.broken_line;
