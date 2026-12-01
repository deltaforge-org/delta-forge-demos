-- Cleanup: Seismic Attribute Channel QC

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.attribute_qc.amplitudes WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.attribute_qc.fold WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.attribute_qc.live_flags WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.attribute_qc.gathers WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.attribute_qc.trace_qc WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'vds-multichannel-attribute-qc' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.attribute_qc;
