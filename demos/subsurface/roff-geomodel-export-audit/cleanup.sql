-- Cleanup: Geomodel Export Audit

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.handover.model WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.handover.model_all WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.handover.model_ascii WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.handover.grid_export WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.handover.grid_export_all WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.handover.top_reservoir WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.handover.audited_model WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'roff-geomodel-export-audit' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.handover;
