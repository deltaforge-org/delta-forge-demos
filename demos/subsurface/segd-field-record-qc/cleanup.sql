-- ============================================================================
-- Cleanup: SEG-D Field Record QC
-- ============================================================================
-- record_1043 and record_1048 go first because each points at one file
-- inside the landing folder that field_records covers as a whole.
-- ============================================================================

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_acquisition.record_1043 WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_acquisition.record_1048 WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_acquisition.field_records WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.seismic_acquisition.trace_inventory WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'segd-field-record-qc' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.seismic_acquisition;
