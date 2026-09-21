-- Cleanup: 3D Survey Bin Grid Audit, IOGP P6/11

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_geodesy.grid_positions WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.seismic_geodesy.bin_grid_nodes WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.seismic_geodesy;
