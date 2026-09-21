-- Cleanup: Interpretation Volume Audit, ZGY Bricked Seismic

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_interpretation.volumes WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_interpretation.samples WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_interpretation.overview WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.seismic_interpretation.trace_attributes WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.seismic_interpretation;
