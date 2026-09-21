-- Cleanup: Simulation Deck Change Control, ECLIPSE .DATA Revisions

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.reservoir_simulation.decks WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.reservoir_simulation.deck_archive WITH FILES;

DROP SCHEMA IF EXISTS {{zone_name}}.reservoir_simulation;
