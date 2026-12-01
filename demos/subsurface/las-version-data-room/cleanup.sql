-- Cleanup: Licence Divestment Data Room

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.data_room.log_files WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.data_room.room_audit WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'las-version-data-room' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.data_room;
