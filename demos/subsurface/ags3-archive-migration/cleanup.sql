-- Cleanup: Ground Investigation Archive Migration

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.ags_migration.archive WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.ags_migration.old_holes WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.ags_migration.old_strata WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.ags_migration.old_tests WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.ags_migration.old_piles WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.ags_migration.new_locations WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.ags_migration.new_strata WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.ags_migration.new_tests WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.ags_migration.migrated_strata WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'ags3-archive-migration' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.ags_migration;
