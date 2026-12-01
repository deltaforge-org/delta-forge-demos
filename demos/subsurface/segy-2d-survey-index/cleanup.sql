-- Cleanup: 2D Survey CDP Index

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_survey.survey_lines WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.seismic_survey.cdp_index WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'segy-2d-survey-index' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.seismic_survey;
