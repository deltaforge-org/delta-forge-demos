-- Cleanup: Land Seismic Header Audit

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.land_seismic.trace_headers WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.land_seismic.reel_headers WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.land_seismic.samples WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.land_seismic.shot_qc WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.land_seismic;
