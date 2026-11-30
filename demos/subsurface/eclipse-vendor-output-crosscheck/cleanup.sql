-- Cleanup: Simulator Output Crosscheck

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.simulator_output.unified WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.simulator_output.formatted WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.simulator_output.numbered WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.simulator_output.cell_state WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.simulator_output;
