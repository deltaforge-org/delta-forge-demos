-- Cleanup: Damaged Log Archive Rescue

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.log_rescue.log_rows WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.log_rescue.log_rows_stop WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.log_rescue.header_lines WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.log_rescue.rescued_logs WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.log_rescue;
