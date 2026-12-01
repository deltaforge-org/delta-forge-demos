-- Cleanup: Zipped Licence Delivery

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.licence_delivery.licences WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.licence_delivery.licence_register WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.licence_delivery.pipelines WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.licence_delivery.licence_map WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'shapefile-zipped-licence-delivery' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.licence_delivery;
