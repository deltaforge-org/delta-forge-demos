-- Cleanup: Documents of Another Shape

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.document_shapes.assemblies WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.document_shapes.parts WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.document_shapes.parts_alone WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.document_shapes.intervals WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.document_shapes.intervals_whole WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.document_shapes.rocks WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.document_shapes.well_tests WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.document_shapes.installations WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.document_shapes.assembly_weights WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'energistics-document-reshaping' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.document_shapes;
