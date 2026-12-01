-- Cleanup: Damaged Log Archive Rescue

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.log_rescue.log_rows WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.log_rescue.log_rows_stop WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.log_rescue.header_lines WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.log_rescue.rescued_logs WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'las-damaged-archive-rescue' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.log_rescue;
