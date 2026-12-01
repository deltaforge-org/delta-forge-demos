-- Cleanup: LIS Tape Archive Recovery

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.log_archive.volve_composite WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.log_archive.reprocessed_composite WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.log_archive.tape_archive WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'lis-tape-archive-recovery' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.log_archive;
