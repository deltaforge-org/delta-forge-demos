-- Cleanup: Compressed Cube Fidelity, SGZ Against Its SEG-Y Original

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_compression.original WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_compression.compressed WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_compression.compressed_traces WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.seismic_compression.trace_fidelity WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'sgz-compressed-cube-fidelity' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.seismic_compression;
