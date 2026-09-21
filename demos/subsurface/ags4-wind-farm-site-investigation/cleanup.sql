-- Cleanup: Wind Farm Site Investigation, AGS4 Ground Data

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.site_investigation.ags_fields WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.site_investigation.locations WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.site_investigation.strata WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.site_investigation.spt_tests WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.site_investigation.ground_model WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.site_investigation;
