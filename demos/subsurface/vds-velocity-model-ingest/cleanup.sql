-- Cleanup: Velocity Model Ingest Audit, VDS in OSDU

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.velocity_models.models WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.velocity_models.velocities WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.velocity_models.trace_qc WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.velocity_models;
