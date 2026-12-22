-- Cleanup: Coffee Wholesale, Daily ERP Order Exports Kept by a Flow

-- The table the flow keeps, and the tables it keeps of itself beside it
DROP DELTA TABLE IF EXISTS {{zone_name}}.wholesale.orders WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.wholesale.orders_files WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.wholesale.orders_changes WITH FILES;
-- Kept only WITH (PROOF_TABLES = true): dropped if a run left them.
DROP DELTA TABLE IF EXISTS {{zone_name}}.wholesale.orders_metadata WITH FILES;
DROP DELTA TABLE IF EXISTS {{zone_name}}.wholesale.orders_proof WITH FILES;

-- The demo's own folder, with the landing files the flow read
DROP FOLDER 'coffee-wholesale-order-flow' IF EXISTS IN ZONE {{zone_name}};

DROP SCHEMA IF EXISTS {{zone_name}}.wholesale;
