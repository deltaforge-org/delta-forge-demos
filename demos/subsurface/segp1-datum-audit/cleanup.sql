-- Cleanup: Legacy Navigation Datum Audit

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.datum_audit.positions WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.datum_audit.stated WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.datum_audit.headers WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.datum_audit.reference WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.datum_audit.line_audit WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.datum_audit;
