-- Cleanup: Logging Run Forensics

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.run_forensics.main_pass WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.run_forensics.repeat_pass WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.run_forensics.tape_records WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.run_forensics.all_values WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.run_forensics.run_evidence WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.run_forensics;
