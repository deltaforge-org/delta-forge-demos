-- Cleanup: Realtime Drilling Log Feeds

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.realtime_ops.drilling_logs WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.realtime_ops.curve_values WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.realtime_ops.mechanics WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'witsml-realtime-log-curves' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.realtime_ops;
