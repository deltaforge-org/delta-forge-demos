-- Cleanup: Sector Model Property Handover

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.sector_model.model_parts WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.sector_model.model_arrays WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.sector_model.cell_model WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.sector_model;
