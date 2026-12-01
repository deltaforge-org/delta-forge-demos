-- Cleanup: Survey Fleet Track Feeds

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.fleet_tracking.positions WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.fleet_tracking.sail_lines WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.fleet_tracking.fleet_log WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'geojson-vessel-track-sequences' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.fleet_tracking;
