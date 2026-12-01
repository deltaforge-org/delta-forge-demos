-- Cleanup: RMS Horizon Handover, Irap Surfaces in Both Containers

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.geomodel.horizons WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.geomodel.all_nodes WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.geomodel.surfaces WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'irap-rms-horizon-handover' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.geomodel;
