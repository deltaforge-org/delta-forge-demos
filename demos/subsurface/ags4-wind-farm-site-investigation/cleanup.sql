-- Cleanup: Wind Farm Site Investigation, AGS4 Ground Data

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.site_investigation.ags_fields WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.site_investigation.locations WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.site_investigation.strata WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.site_investigation.spt_tests WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.site_investigation.ground_model WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'ags4-wind-farm-site-investigation' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.site_investigation;
