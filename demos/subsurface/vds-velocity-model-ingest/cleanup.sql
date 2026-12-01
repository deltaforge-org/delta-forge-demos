-- Cleanup: Velocity Model Ingest Audit, VDS in OSDU

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.velocity_models.models WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.velocity_models.velocities WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.velocity_models.trace_qc WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'vds-velocity-model-ingest' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.velocity_models;
