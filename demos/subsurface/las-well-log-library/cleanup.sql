-- Cleanup: Well Log Library Consolidation

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.log_library.log_files WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.log_library.log_library WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'las-well-log-library' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.log_library;
