-- Cleanup: Selective Intake of a Data Exchange

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.data_exchange.logs WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.data_exchange.logs_here WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.data_exchange.logs_bare WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.data_exchange.first_pass WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.data_exchange.second_pass WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.data_exchange.cube WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.data_exchange.cube_bare WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.data_exchange.licences WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.data_exchange.outlines WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.data_exchange.properties WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.data_exchange.accepted_wells WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'data-exchange-selective-intake' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.data_exchange;
