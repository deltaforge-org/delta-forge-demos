-- Cleanup: 4D Source Repeatability, UKOOA P1/90 Base and IOGP P1/11 Monitor

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.four_d_monitoring.navigation WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.four_d_monitoring.source_positions WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'p111-4d-source-repeatability' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.four_d_monitoring;
