-- Cleanup: Realtime Drilling Log Feeds

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.realtime_ops.drilling_logs WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.realtime_ops.curve_values WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.realtime_ops.mechanics WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.realtime_ops;
