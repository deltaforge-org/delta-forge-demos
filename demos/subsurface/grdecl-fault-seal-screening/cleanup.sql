-- Cleanup: Fault Seal Screening

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.fault_seal.cells WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.fault_seal.fault_pairs WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.fault_seal;
