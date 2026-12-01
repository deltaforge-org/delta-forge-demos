-- Cleanup: Static Model Deck Ingestion

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.static_modelling.norne WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.static_modelling.norne_all WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.static_modelling.sector WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.static_modelling.static_model WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'grdecl-static-model' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.static_modelling;
