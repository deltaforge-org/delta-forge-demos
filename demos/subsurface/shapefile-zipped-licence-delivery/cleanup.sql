-- Cleanup: Zipped Licence Delivery

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.licence_delivery.licences WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.licence_delivery.licence_register WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.licence_delivery.pipelines WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.licence_delivery.licence_map WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.licence_delivery;
