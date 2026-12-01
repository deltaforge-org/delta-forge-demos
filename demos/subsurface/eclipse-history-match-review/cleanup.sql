-- Cleanup: Reservoir Simulation History Match Review

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.simulation.sim_arrays WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.simulation.cell_pressure WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'eclipse-history-match-review' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.simulation;
