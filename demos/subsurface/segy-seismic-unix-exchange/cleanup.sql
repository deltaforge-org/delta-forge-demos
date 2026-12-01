-- Cleanup: Seismic Line Exchange in Every Encoding

DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.enc_ibm WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.enc_int32 WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.enc_int16 WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.enc_ieee32 WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.enc_ieee64 WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.enc_int8 WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.enc_uint32 WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.enc_uint16 WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.enc_uint64 WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.enc_uint8 WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.unix_samples WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.unix_traces WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.unix_renamed WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.as_labelled WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.relabelled WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.fine_ieee32 WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.fine_ibm WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.in_pieces WITH FILES;
DROP EXTERNAL TABLE IF EXISTS {{zone_name}}.line_exchange.preview WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.line_exchange.trace_energy WITH FILES;

-- The demo's own folder, with the files that lie beside the ones its tables read
DROP FOLDER 'segy-seismic-unix-exchange' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.line_exchange;
