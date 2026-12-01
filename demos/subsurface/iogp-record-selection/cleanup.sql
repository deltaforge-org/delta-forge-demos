-- Cleanup: Survey Exchange by Record Type

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.survey_exchange.sources WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.survey_exchange.nodes WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.survey_exchange.postplot_notes WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.survey_exchange.header WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.survey_exchange.observations WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.survey_exchange.bin_nodes WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.survey_exchange.perimeter WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.survey_exchange.as_declared WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.survey_exchange.corrected WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.survey_exchange.shot_register WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'iogp-record-selection' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.survey_exchange;
