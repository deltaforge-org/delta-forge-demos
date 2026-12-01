-- Cleanup: Raw Positioning QC, IOGP P2/11 Sail Lines

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.survey_positioning.positioning WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.survey_positioning.network_qc WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.survey_positioning.shot_qc WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'p2nav-raw-positioning-qc' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.survey_positioning;
