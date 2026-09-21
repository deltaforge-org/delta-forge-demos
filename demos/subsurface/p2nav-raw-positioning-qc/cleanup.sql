-- Cleanup: Raw Positioning QC, IOGP P2/11 Sail Lines

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.survey_positioning.positioning WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.survey_positioning.network_qc WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.survey_positioning.shot_qc WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.survey_positioning;
