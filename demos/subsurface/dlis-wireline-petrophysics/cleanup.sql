-- Cleanup: Volve Composite Log Ingestion

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.petrophysics.lwd_composite WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.petrophysics.wireline_composite WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.petrophysics.lwd_reissue_v2 WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.petrophysics.well_logs WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'dlis-wireline-petrophysics' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.petrophysics;
