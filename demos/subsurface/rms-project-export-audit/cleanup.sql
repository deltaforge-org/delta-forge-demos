-- Cleanup: Reservoir Modelling Project Export Audit

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.project_audit.parameters WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.project_audit.porosity WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.project_audit.as_written WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.project_audit.wells WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.project_audit.wells_prefixed WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.project_audit.wells_two_logs WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.project_audit.top WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.project_audit.base_as_is WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.project_audit.base WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.project_audit.well_summary WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'rms-project-export-audit' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.project_audit;
