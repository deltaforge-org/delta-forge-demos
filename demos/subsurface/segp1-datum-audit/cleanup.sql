-- Cleanup: Legacy Navigation Datum Audit

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.datum_audit.positions WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.datum_audit.stated WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.datum_audit.headers WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.datum_audit.reference WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.datum_audit.line_audit WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'segp1-datum-audit' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.datum_audit;
