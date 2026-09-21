-- Cleanup: Compressed Cube Fidelity, SGZ Against Its SEG-Y Original

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_compression.original WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_compression.compressed WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_compression.compressed_traces WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.seismic_compression.trace_fidelity WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.seismic_compression;
