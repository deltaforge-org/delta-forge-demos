-- Cleanup: Monthly Production Allocation

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.production.production_reports WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.production.production_history WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'prodml-production-allocation' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.production;
