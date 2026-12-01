-- Cleanup: Drilling Survey Anti-Collision

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.drilling.survey_documents WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.drilling.survey_stations WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'witsml-drilling-operations' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.drilling;
