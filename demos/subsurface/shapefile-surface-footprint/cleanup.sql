-- Cleanup: Offshore Lease Footprint

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.surface_land.leases WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.surface_land.blocks WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.surface_land.lease_register WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'shapefile-surface-footprint' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.surface_land;
