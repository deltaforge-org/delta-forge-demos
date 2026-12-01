-- Cleanup: Simulation Deck Change Control, ECLIPSE .DATA Revisions

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.reservoir_simulation.decks WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.reservoir_simulation.deck_archive WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'eclipse-deck-change-control' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.reservoir_simulation;
