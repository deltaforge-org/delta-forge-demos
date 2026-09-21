-- Cleanup: Blocked Well Handover, RMS Wells from Two Projects

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.geomodel_wells.well_logs WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.geomodel_wells.blocked_wells WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.geomodel_wells;
