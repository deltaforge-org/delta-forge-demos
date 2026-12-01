-- Cleanup: Simulator Output Crosscheck

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.simulator_output.unified WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.simulator_output.formatted WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.simulator_output.numbered WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.simulator_output.cell_state WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'eclipse-vendor-output-crosscheck' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.simulator_output;
