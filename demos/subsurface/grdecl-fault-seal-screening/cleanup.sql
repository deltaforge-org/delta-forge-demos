-- Cleanup: Fault Seal Screening

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.fault_seal.cells WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.fault_seal.fault_pairs WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'grdecl-fault-seal-screening' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.fault_seal;
