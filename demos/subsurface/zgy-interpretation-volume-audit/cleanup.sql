-- Cleanup: Interpretation Volume Audit, ZGY Bricked Seismic

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_interpretation.volumes WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_interpretation.samples WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.seismic_interpretation.overview WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.seismic_interpretation.trace_attributes WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'zgy-interpretation-volume-audit' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.seismic_interpretation;
