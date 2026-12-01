-- Cleanup: Aerial Survey Raster Catalogue

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.raster_survey.raster_tiles WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.raster_survey.raster_catalog WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'geotiff-raster-catalog' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.raster_survey;
