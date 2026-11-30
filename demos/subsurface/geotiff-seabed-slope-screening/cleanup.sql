-- Cleanup: Seabed Slope Screening

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.cable_route.soundings WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.cable_route.backscatter WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.cable_route.tile_index WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.cable_route.steep_cells WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.cable_route;
