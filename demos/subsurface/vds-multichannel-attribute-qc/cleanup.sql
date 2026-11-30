-- Cleanup: Seismic Attribute Channel QC

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.attribute_qc.amplitudes WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.attribute_qc.fold WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.attribute_qc.live_flags WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.attribute_qc.gathers WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.attribute_qc.trace_qc WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.attribute_qc;
