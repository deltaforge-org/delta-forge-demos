-- Cleanup: Wavelet Tolerance Ladder

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.tolerance_ladder.cube WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.tolerance_ladder.traces WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.tolerance_ladder.fold WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.tolerance_ladder.trace_fidelity WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'vds-wavelet-tolerance-ladder' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.tolerance_ladder;
