-- Cleanup: Induced Seismicity Monitoring

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismicity.seismic_feed WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.seismicity.seismic_register WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'geojson-induced-seismicity' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.seismicity;
