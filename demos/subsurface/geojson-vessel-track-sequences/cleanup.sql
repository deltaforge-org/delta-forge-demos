-- Cleanup: Survey Fleet Track Feeds

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.fleet_tracking.positions WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.fleet_tracking.sail_lines WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.fleet_tracking.fleet_log WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.fleet_tracking;
