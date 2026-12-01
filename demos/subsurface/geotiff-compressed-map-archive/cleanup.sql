-- Cleanup: Compressed Map Archive

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.map_archive.images WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.map_archive.lossless WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.map_archive.bounded WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.map_archive.photograph WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.map_archive.drawings WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.map_archive.sheets WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.map_archive.second WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.map_archive.audited WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.map_archive;
