-- Cleanup: Well Surveillance from Simulator Summary

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.well_surveillance.spec WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.well_surveillance.summary WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.well_surveillance.by_report WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.well_surveillance.rft WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.well_surveillance.running WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.well_surveillance.well_step WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.well_surveillance;
