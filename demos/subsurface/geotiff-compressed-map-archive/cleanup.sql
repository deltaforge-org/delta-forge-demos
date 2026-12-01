-- Cleanup: Compressed Map Archive

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.map_archive.images WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.map_archive.lossless WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.map_archive.bounded WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.map_archive.photograph WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.map_archive.drawings WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.map_archive.sheets WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.map_archive.second WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.map_archive.audited WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'geotiff-compressed-map-archive' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.map_archive;
