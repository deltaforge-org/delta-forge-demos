-- Cleanup: Sector Model Property Handover

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.sector_model.model_parts WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.sector_model.model_arrays WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.sector_model.cell_model WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'resqml-property-array-handover' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.sector_model;
