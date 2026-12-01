-- Cleanup: Survey Navigation Database

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.survey_navigation.navigation_lines WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.survey_navigation.shot_point_index WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'ukooa-survey-navigation' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.survey_navigation;
