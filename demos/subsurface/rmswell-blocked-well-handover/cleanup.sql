-- Cleanup: Blocked Well Handover, RMS Wells from Two Projects

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.geomodel_wells.well_logs WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.geomodel_wells.blocked_wells WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'rmswell-blocked-well-handover' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.geomodel_wells;
