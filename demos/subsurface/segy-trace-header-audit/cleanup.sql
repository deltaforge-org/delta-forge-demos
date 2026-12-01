-- Cleanup: Land Seismic Header Audit

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.land_seismic.trace_headers WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.land_seismic.reel_headers WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.land_seismic.samples WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.land_seismic.shot_qc WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'segy-trace-header-audit' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.land_seismic;
