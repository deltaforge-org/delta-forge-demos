-- Cleanup: Reservoir Model Handover Audit

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.model_handover.model_packages WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.model_handover.model_inventory WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'resqml-model-handover' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.model_handover;
