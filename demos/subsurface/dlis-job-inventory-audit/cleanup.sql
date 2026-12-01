-- Cleanup: Wireline Job Inventory Audit

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.wireline_jobs.job_inventory WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.wireline_jobs.job_metadata WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.wireline_jobs.main_pass WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.wireline_jobs.repeat_pass WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.wireline_jobs.waveforms WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.wireline_jobs.all_values WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.wireline_jobs.job_audit WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'dlis-job-inventory-audit' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.wireline_jobs;
