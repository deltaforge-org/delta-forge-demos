-- ==========================================================================
-- Demo: ACME Heat Pumps: Tracing a Bad Compressor Lot (ODBC Wire Benchmark)
-- ==========================================================================
-- THE BUSINESS CASE
--
-- ACME builds heat pumps in six plants and sells them to 20,000 installers,
-- wholesalers and housing associations in sixteen countries. In the winter of
-- 2025 the service desk is busy, as it is every winter. Is this a normal
-- winter, or did ACME build something wrong? To answer, the order, the
-- factory test, the readings from the field, the service cases, the repair
-- costs and the customer have to be read together. This warehouse holds all
-- of them, joined on keys.
--
-- What really happened is in the data: one compressor lot (3024), fitted by
-- one plant (Ostrava) in five weeks of spring 2024, passed the factory test
-- close to the limits and loses efficiency in cold weather. Two thirds of
-- those units broke down and were repaired. One third still run badly and
-- nobody has called about them. queries.sql follows the trail.
--
-- THE MODEL
--
--   countries <- plants                fault_codes <- telemetry_readings
--   countries <- customers                         <- service_cases
--   customers <- sales_orders                      <- knowledge_articles
--   sales_orders <- payments                       <- community_posts
--   sales_orders <- manufactured_units -> plants
--   manufactured_units <- telemetry_readings
--   manufactured_units <- service_cases <- case_visit_reports
--   manufactured_units <- document_archive -> sales_orders
--   product_catalog <- sales_orders, manufactured_units, service_cases,
--                      knowledge_articles, community_posts, and the spare
--                      part that each visit replaced
--
-- Primary and foreign keys are declared in the DDL. They are informational
-- (Delta does not enforce them), BI tools read them from information_schema,
-- and queries.sql proves that every one of them holds.
--
-- THE SIMULATION
--
-- Rows come from df_generate_table, the engine's data simulator: each column
-- is a kernel (row_index, zipf_int, weighted_choice, exponential_distribution,
-- fake) that is a pure function of (seed, row number). Two runs give the same
-- bytes. zipf_int with an alpha close to zero is used for evenly spread
-- integers, and with a larger alpha for skew (a few large customers, a few
-- popular models). SQL on top turns the draws into business values, and later
-- tables read the earlier ones, so a service case always names the customer
-- who bought the unit. Joins start at the small table and end at the generator,
-- so the engine keeps the small side in memory and streams the large one.
-- compute_proofs.py rebuilds all of it outside DeltaForge.
--
-- THE WIRE BENCHMARK
--
-- Each large table still isolates one ODBC wire shape:
--   telemetry_readings   100M rows   8 BIGINT / DOUBLE columns, no nulls
--   manufactured_units     2M rows   61 fixed-width columns
--   service_cases          5M rows   text with 30% NULL
--   product_catalog        1M rows   40 languages, all scripts, 5% NULL
--   knowledge_articles   100K rows   4 text cells of 6 to 8 KB per row
--   document_archive      50K rows   real PNG, PDF and CSV files as BINARY
--   payments               5M rows   DECIMAL(38,9), DATE, TIMESTAMP, TIME
--   sales_orders         500K rows   STRUCT, ARRAY and MAP
--   case_visit_reports     5M rows   30 columns that are about 95% NULL
--   community_posts        2M rows   short posts and 0.5% pasted 100 KB logs
--
-- All people, companies and cases are invented. Addresses end in .example.
-- ==========================================================================

-- --------------------------------------------------------------------------
-- Zone & Schema
-- --------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE DELTA
    COMMENT 'ACME Corporation production data warehouse';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.acme
    COMMENT 'ACME heat pumps: sales, factory, field readings and service in one model';

-- ==========================================================================
-- TABLES
-- ==========================================================================

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.acme.countries (
    country_code          STRING NOT NULL,
    country_name          STRING NOT NULL,
    region                STRING NOT NULL,
    market_rank           INT NOT NULL,
    language_code         STRING NOT NULL,
    currency_code         STRING NOT NULL,
    plan_rate_per_usd     DECIMAL(12,4) NOT NULL,
    calling_code          STRING NOT NULL,
    design_outdoor_temp_c DOUBLE NOT NULL,
    PRIMARY KEY (country_code)
)
LOCATION '{{data_path}}/acme/countries'
COMMENT 'Markets ACME sells to, with language, currency and climate';

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.acme.plants (
    plant_id         BIGINT NOT NULL,
    plant_name       STRING NOT NULL,
    country_code     STRING NOT NULL,
    opened_on        DATE NOT NULL,
    production_lines INT NOT NULL,
    PRIMARY KEY (plant_id),
    FOREIGN KEY (country_code) REFERENCES countries (country_code)
)
LOCATION '{{data_path}}/acme/plants'
COMMENT 'The six factories';

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.acme.fault_codes (
    fault_code         INT NOT NULL,
    fault_name         STRING NOT NULL,
    part_group         INT NOT NULL,
    component          STRING NOT NULL,
    severity           STRING NOT NULL,
    symptom            STRING NOT NULL,
    likely_cause       STRING NOT NULL,
    recommended_action STRING NOT NULL,
    PRIMARY KEY (fault_code)
)
LOCATION '{{data_path}}/acme/fault_codes'
COMMENT 'Controller fault codes, with cause and recommended repair';

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.acme.customers (
    customer_id      BIGINT NOT NULL,
    company_name     STRING NOT NULL,
    contact_name     STRING NOT NULL,
    email            STRING NOT NULL,
    phone            STRING NOT NULL,
    community_handle STRING NOT NULL,
    segment          STRING NOT NULL,
    street_address   STRING NOT NULL,
    postal_code      STRING NOT NULL,
    city             STRING NOT NULL,
    country_code     STRING NOT NULL,
    latitude         DOUBLE NOT NULL,
    longitude        DOUBLE NOT NULL,
    credit_score     INT NOT NULL,
    customer_since   DATE NOT NULL,
    PRIMARY KEY (customer_id),
    FOREIGN KEY (country_code) REFERENCES countries (country_code)
)
LOCATION '{{data_path}}/acme/customers'
COMMENT 'Installers, wholesalers, housing associations and developers';

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.acme.product_catalog (
    product_id         BIGINT NOT NULL,
    sku                STRING NOT NULL,
    product_type       STRING NOT NULL,
    part_group         INT NOT NULL,
    series             STRING NOT NULL,
    capacity_kw        INT NOT NULL,
    fits_model_id      BIGINT NOT NULL,
    fits_build_week    DATE,
    list_price_usd     DECIMAL(10,2) NOT NULL,
    display_name_en    STRING NOT NULL,
    display_name_fr    STRING,
    display_name_de    STRING,
    display_name_es    STRING,
    display_name_it    STRING,
    display_name_pt    STRING,
    display_name_ja    STRING,
    display_name_zh_cn STRING,
    display_name_zh_tw STRING,
    display_name_ko    STRING,
    display_name_ar    STRING,
    display_name_he    STRING,
    display_name_nl    STRING,
    display_name_sv    STRING,
    display_name_no    STRING,
    display_name_fi    STRING,
    display_name_da    STRING,
    display_name_pl    STRING,
    display_name_cs    STRING,
    display_name_ru    STRING,
    display_name_uk    STRING,
    display_name_tr    STRING,
    display_name_el    STRING,
    display_name_th    STRING,
    display_name_vi    STRING,
    display_name_id    STRING,
    display_name_ms    STRING,
    display_name_hi    STRING,
    display_name_bn    STRING,
    display_name_ta    STRING,
    display_name_te    STRING,
    display_name_ml    STRING,
    display_name_kn    STRING,
    display_name_mr    STRING,
    display_name_pa    STRING,
    display_name_ur    STRING,
    display_name_fa    STRING,
    display_name_sw    STRING,
    display_name_zu    STRING,
    display_name_ha    STRING,
    PRIMARY KEY (product_id),
    FOREIGN KEY (fits_model_id) REFERENCES product_catalog (product_id)
)
LOCATION '{{data_path}}/acme/product_catalog'
TBLPROPERTIES ('delta.targetFileSize' = '134217728')
COMMENT '48 heat pump models and their spare parts, named in 40 languages (wire shape: many text columns, 5% NULL)';

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.acme.sales_orders (
    order_id         BIGINT NOT NULL,
    customer_id      BIGINT NOT NULL,
    product_id       BIGINT NOT NULL,
    order_date       DATE NOT NULL,
    delivered_date   DATE NOT NULL,
    sales_channel    STRING NOT NULL,
    quantity         INT NOT NULL,
    list_price_usd   DECIMAL(10,2) NOT NULL,
    discount_pct     INT NOT NULL,
    total_amount_usd DECIMAL(18,2) NOT NULL,
    first_unit_id    BIGINT NOT NULL,
    customer         STRUCT<id: BIGINT, name: STRING, score: DOUBLE>,
    delivery_address STRUCT<street: STRING, city: STRING, country: STRING, lat: DOUBLE, lng: DOUBLE>,
    billing          STRUCT<plan: STRUCT<instalments: BIGINT, method: STRING>, currency: STRING>,
    unit_ids         ARRAY<BIGINT>,
    milestone_days   ARRAY<INT>,
    shipment         MAP<STRING, STRING>,
    audit_tags       MAP<STRING, STRING>,
    PRIMARY KEY (order_id),
    FOREIGN KEY (customer_id) REFERENCES customers (customer_id),
    FOREIGN KEY (product_id) REFERENCES product_catalog (product_id)
)
LOCATION '{{data_path}}/acme/sales_orders'
TBLPROPERTIES ('delta.targetFileSize' = '134217728')
COMMENT 'One order: one model, one or more units (wire shape: STRUCT, ARRAY, MAP)';

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.acme.payments (
    payment_id            BIGINT NOT NULL,
    order_id              BIGINT NOT NULL,
    instalment_no         INT NOT NULL,
    currency_code         STRING NOT NULL,
    amount_usd            DECIMAL(38,9) NOT NULL,
    amount_local          DECIMAL(38,9) NOT NULL,
    exchange_rate         DECIMAL(38,9) NOT NULL,
    bank_fee_usd          DECIMAL(38,9) NOT NULL,
    due_date              DATE NOT NULL,
    value_date            DATE NOT NULL,
    captured_at           TIMESTAMP,
    posted_at             TIMESTAMP,
    clearing_window_start TIME,
    clearing_window_end   TIME,
    PRIMARY KEY (payment_id),
    FOREIGN KEY (order_id) REFERENCES sales_orders (order_id)
)
LOCATION '{{data_path}}/acme/payments'
TBLPROPERTIES ('delta.targetFileSize' = '134217728')
COMMENT 'Ten monthly instalments per order (wire shape: DECIMAL(38,9) and temporal types)';

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.acme.manufactured_units (
    unit_id                    BIGINT NOT NULL,
    order_id                   BIGINT NOT NULL,
    product_id                 BIGINT NOT NULL,
    plant_id                   BIGINT NOT NULL,
    compressor_serial          BIGINT NOT NULL,
    fan_motor_serial           BIGINT NOT NULL,
    control_board_serial       BIGINT NOT NULL,
    evaporator_serial          BIGINT NOT NULL,
    condenser_serial           BIGINT NOT NULL,
    inverter_serial            BIGINT NOT NULL,
    expansion_valve_serial     BIGINT NOT NULL,
    water_pump_serial          BIGINT NOT NULL,
    test_started_epoch         BIGINT NOT NULL,
    test_duration_s            INT NOT NULL,
    compressor_starts          INT NOT NULL,
    compressor_speed_rpm       INT NOT NULL,
    fan_speed_rpm              INT NOT NULL,
    water_flow_l_h             INT NOT NULL,
    heating_output_w           INT NOT NULL,
    power_input_w              INT NOT NULL,
    firmware_build             INT NOT NULL,
    refrigerant_charge_g       INT NOT NULL,
    leak_rate_ppm              INT NOT NULL,
    insulation_resistance_kohm INT NOT NULL,
    packed_weight_g            INT NOT NULL,
    compressor_lot             SMALLINT NOT NULL,
    order_position             SMALLINT NOT NULL,
    supply_voltage_v           SMALLINT NOT NULL,
    earth_resistance_mohm      SMALLINT NOT NULL,
    defrost_time_s             SMALLINT NOT NULL,
    standby_power_mw           SMALLINT NOT NULL,
    operator_no                SMALLINT NOT NULL,
    pallet_no                  SMALLINT NOT NULL,
    production_line            TINYINT NOT NULL,
    shift_no                   TINYINT NOT NULL,
    test_bench_no              TINYINT NOT NULL,
    rework_count               TINYINT NOT NULL,
    weld_grade                 TINYINT NOT NULL,
    paint_grade                TINYINT NOT NULL,
    torque_checks_passed       TINYINT NOT NULL,
    leak_tests_run             TINYINT NOT NULL,
    cop_tested                 DOUBLE NOT NULL,
    supply_temp_c              DOUBLE NOT NULL,
    return_temp_c              DOUBLE NOT NULL,
    source_temp_c              DOUBLE NOT NULL,
    suction_temp_c             DOUBLE NOT NULL,
    discharge_temp_c           DOUBLE NOT NULL,
    oil_temp_c                 DOUBLE NOT NULL,
    design_outdoor_temp_c      DOUBLE NOT NULL,
    suction_pressure_bar       FLOAT NOT NULL,
    discharge_pressure_bar     FLOAT NOT NULL,
    oil_pressure_bar           FLOAT NOT NULL,
    water_pressure_bar         FLOAT NOT NULL,
    vibration_mm_s             FLOAT NOT NULL,
    sound_level_dba            FLOAT NOT NULL,
    run_current_a              FLOAT NOT NULL,
    superheat_k                FLOAT NOT NULL,
    passed_first_time          BOOLEAN NOT NULL,
    is_export                  BOOLEAN NOT NULL,
    build_date                 DATE NOT NULL,
    ship_date                  DATE NOT NULL,
    PRIMARY KEY (unit_id),
    FOREIGN KEY (order_id) REFERENCES sales_orders (order_id),
    FOREIGN KEY (product_id) REFERENCES product_catalog (product_id),
    FOREIGN KEY (plant_id) REFERENCES plants (plant_id)
)
LOCATION '{{data_path}}/acme/manufactured_units'
TBLPROPERTIES ('delta.targetFileSize' = '134217728')
COMMENT 'Every unit built, with its end-of-line test record (wire shape: 61 fixed-width columns)';

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.acme.service_cases (
    case_id           BIGINT NOT NULL,
    case_number       STRING NOT NULL,
    unit_id           BIGINT NOT NULL,
    customer_id       BIGINT NOT NULL,
    product_id        BIGINT NOT NULL,
    fault_code        INT,
    opened_date       DATE NOT NULL,
    closed_date       DATE,
    channel           STRING NOT NULL,
    category          STRING NOT NULL,
    priority          STRING NOT NULL,
    status            STRING NOT NULL,
    summary           STRING NOT NULL,
    description       STRING,
    resolution_notes  STRING,
    internal_comment  STRING,
    customer_feedback STRING,
    PRIMARY KEY (case_id),
    FOREIGN KEY (unit_id) REFERENCES manufactured_units (unit_id),
    FOREIGN KEY (customer_id) REFERENCES customers (customer_id),
    FOREIGN KEY (product_id) REFERENCES product_catalog (product_id),
    FOREIGN KEY (fault_code) REFERENCES fault_codes (fault_code)
)
LOCATION '{{data_path}}/acme/service_cases'
TBLPROPERTIES ('delta.targetFileSize' = '134217728')
COMMENT 'One row per contact with the service desk (wire shape: text with 30% NULL)';

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.acme.case_visit_reports (
    case_id                       BIGINT NOT NULL,
    technician_id                 BIGINT,
    visit_order_no                BIGINT,
    energy_meter_wh               BIGINT,
    compressor_runtime_s          BIGINT,
    replaced_product_id           BIGINT,
    fault_code_found              INT,
    error_count                   INT,
    starts_last_24h               INT,
    travel_km                     INT,
    minutes_on_site               INT,
    technician_name               STRING,
    findings                      STRING,
    action_taken                  STRING,
    site_access_note              STRING,
    customer_remark               STRING,
    supply_temp_before_c          DOUBLE,
    supply_temp_after_c           DOUBLE,
    discharge_pressure_before_bar DOUBLE,
    discharge_pressure_after_bar  DOUBLE,
    cop_after                     DOUBLE,
    labour_cost_usd               DECIMAL(18,4),
    parts_cost_usd                DECIMAL(18,4),
    travel_cost_usd               DECIMAL(18,4),
    warranty_claim_usd            DECIMAL(18,4),
    visit_date                    DATE,
    parts_ordered_date            DATE,
    follow_up_date                DATE,
    arrived_at                    TIMESTAMP,
    left_at                       TIMESTAMP,
    is_warranty_claim             BOOLEAN,
    PRIMARY KEY (case_id),
    FOREIGN KEY (case_id) REFERENCES service_cases (case_id),
    FOREIGN KEY (replaced_product_id) REFERENCES product_catalog (product_id),
    FOREIGN KEY (fault_code_found) REFERENCES fault_codes (fault_code)
)
LOCATION '{{data_path}}/acme/case_visit_reports'
TBLPROPERTIES ('delta.targetFileSize' = '134217728')
COMMENT 'One row per case. The visit columns are filled when a technician went on site, about 5 in 100 (wire shape: 95% NULL)';

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.acme.telemetry_readings (
    reading_id       BIGINT NOT NULL,
    unit_id          BIGINT NOT NULL,
    reading_date_key BIGINT NOT NULL,
    fault_code       BIGINT NOT NULL,
    outdoor_temp_c   DOUBLE NOT NULL,
    supply_temp_c    DOUBLE NOT NULL,
    power_kw         DOUBLE NOT NULL,
    cop              DOUBLE NOT NULL,
    PRIMARY KEY (reading_id),
    FOREIGN KEY (unit_id) REFERENCES manufactured_units (unit_id),
    FOREIGN KEY (fault_code) REFERENCES fault_codes (fault_code)
)
LOCATION '{{data_path}}/acme/telemetry_readings'
TBLPROPERTIES ('delta.targetFileSize' = '134217728')
COMMENT 'Weekly reading per unit, 50 weeks of 2025 (wire shape: 8 BIGINT / DOUBLE columns, no nulls)';

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.acme.knowledge_articles (
    article_id       BIGINT NOT NULL,
    product_id       BIGINT NOT NULL,
    fault_code       INT NOT NULL,
    title            STRING NOT NULL,
    published_date   DATE NOT NULL,
    abstract_text    STRING NOT NULL,
    body_markdown    STRING NOT NULL,
    metadata_blob    STRING NOT NULL,
    legal_disclaimer STRING NOT NULL,
    PRIMARY KEY (article_id),
    FOREIGN KEY (product_id) REFERENCES product_catalog (product_id),
    FOREIGN KEY (fault_code) REFERENCES fault_codes (fault_code)
)
LOCATION '{{data_path}}/acme/knowledge_articles'
TBLPROPERTIES ('delta.targetFileSize' = '134217728')
COMMENT 'Service bulletins per model and fault code (wire shape: 4 text cells of 6 to 8 KB)';

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.acme.document_archive (
    document_id            BIGINT NOT NULL,
    order_id               BIGINT NOT NULL,
    unit_id                BIGINT NOT NULL,
    file_name              STRING NOT NULL,
    archived_on            DATE NOT NULL,
    thumbnail_png          BINARY NOT NULL,
    preview_pdf_first_page BINARY NOT NULL,
    archived_attachment    BINARY NOT NULL,
    PRIMARY KEY (document_id),
    FOREIGN KEY (order_id) REFERENCES sales_orders (order_id),
    FOREIGN KEY (unit_id) REFERENCES manufactured_units (unit_id)
)
LOCATION '{{data_path}}/acme/document_archive'
TBLPROPERTIES ('delta.targetFileSize' = '134217728')
COMMENT 'Delivery note and commissioning log of every tenth order (wire shape: BINARY)';

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.acme.community_posts (
    post_id         BIGINT NOT NULL,
    thread_id       BIGINT NOT NULL,
    customer_id     BIGINT NOT NULL,
    product_id      BIGINT NOT NULL,
    fault_code      INT NOT NULL,
    posted_on       DATE NOT NULL,
    author_handle   STRING NOT NULL,
    post_title      STRING NOT NULL,
    thread_category STRING NOT NULL,
    tag_list_csv    STRING NOT NULL,
    content_hash    STRING NOT NULL,
    body            STRING NOT NULL,
    PRIMARY KEY (post_id),
    FOREIGN KEY (customer_id) REFERENCES customers (customer_id),
    FOREIGN KEY (product_id) REFERENCES product_catalog (product_id),
    FOREIGN KEY (fault_code) REFERENCES fault_codes (fault_code)
)
LOCATION '{{data_path}}/acme/community_posts'
TBLPROPERTIES ('delta.targetFileSize' = '134217728')
COMMENT 'Owner forum, eight posts per thread (wire shape: short text with 0.5% very long cells)';

-- ==========================================================================
-- REFERENCE DATA
-- ==========================================================================

INSERT INTO {{zone_name}}.acme.countries VALUES
    ('DE', 'Germany', 'Central Europe', 1, 'de', 'EUR', 0.9200, '49', -12.0),
    ('FR', 'France', 'Western Europe', 2, 'fr', 'EUR', 0.9200, '33', -7.0),
    ('PL', 'Poland', 'Central Europe', 3, 'pl', 'PLN', 3.9500, '48', -18.0),
    ('GB', 'United Kingdom', 'Western Europe', 4, 'en', 'GBP', 0.7900, '44', -4.0),
    ('SE', 'Sweden', 'Nordics', 5, 'sv', 'SEK', 10.4000, '46', -19.0),
    ('NO', 'Norway', 'Nordics', 6, 'no', 'NOK', 10.8000, '47', -20.0),
    ('US', 'United States', 'Overseas', 7, 'en', 'USD', 1.0000, '1', -17.0),
    ('IT', 'Italy', 'Southern Europe', 8, 'it', 'EUR', 0.9200, '39', -3.0),
    ('NL', 'Netherlands', 'Western Europe', 9, 'nl', 'EUR', 0.9200, '31', -8.0),
    ('FI', 'Finland', 'Nordics', 10, 'fi', 'EUR', 0.9200, '358', -26.0),
    ('DK', 'Denmark', 'Nordics', 11, 'da', 'DKK', 6.8600, '45', -12.0),
    ('CZ', 'Czechia', 'Central Europe', 12, 'cs', 'CZK', 23.1000, '420', -13.0),
    ('ES', 'Spain', 'Southern Europe', 13, 'es', 'EUR', 0.9200, '34', -2.0),
    ('JP', 'Japan', 'Overseas', 14, 'ja', 'JPY', 151.0000, '81', -1.0),
    ('KR', 'South Korea', 'Overseas', 15, 'ko', 'KRW', 1370.0000, '82', -11.0),
    ('TR', 'Turkey', 'Southern Europe', 16, 'tr', 'TRY', 34.0000, '90', -5.0);

INSERT INTO {{zone_name}}.acme.plants VALUES
    (1, 'Tampere',    'FI', DATE '1991-09-30', 4),
    (2, 'Eindhoven',  'NL', DATE '1998-04-06', 4),
    (3, 'Ostrava',    'CZ', DATE '2007-08-20', 3),
    (4, 'Trondheim',  'NO', DATE '2012-01-09', 2),
    (5, 'Bursa',      'TR', DATE '2016-05-02', 3),
    (6, 'Columbus',   'US', DATE '2019-10-14', 2);

INSERT INTO {{zone_name}}.acme.fault_codes VALUES
    (0, 'Normal operation', 1, 'Heat pump', 'None', 'No fault reported by the controller.',
     'None.', 'No action needed.'),
    (11, 'Supply temperature too low', 7, 'Thermostat', 'Medium', 'The radiators stay lukewarm and the house does not reach the set temperature.',
     'Thermostat reads high, so the controller stops heating too early.', 'Replace the thermostat and set the heating curve again.'),
    (12, 'Temperature sensor out of range', 8, 'Temperature sensor', 'Low', 'The display shows an impossible outdoor temperature and the pump runs at full power all day.',
     'Broken sensor wire or moisture in the sensor pocket.', 'Replace the outdoor temperature sensor and seal the cable entry.'),
    (14, 'Water flow too low', 4, 'Water pump', 'Medium', 'There is a humming sound from the indoor unit and only the nearest radiators get warm.',
     'Worn circulation pump or air in the heating circuit.', 'Vent the circuit and replace the water pump.'),
    (21, 'Fan speed deviation', 3, 'Fan', 'Medium', 'The outdoor unit rattles and stops after a few minutes.',
     'Damaged fan blade or worn bearing.', 'Replace the fan and check the mounting bolts.'),
    (22, 'Defrost cycle too frequent', 6, 'Valve', 'Medium', 'Thick ice builds up on the outdoor unit and steam comes out several times an hour.',
     'Four-way valve does not switch fully, so the coil is never clear of ice.', 'Replace the four-way valve and run two manual defrost cycles.'),
    (23, 'Filter blocked', 5, 'Filter', 'Low', 'Heating is weaker than last winter and the service lamp is on.',
     'Magnetite and dirt from the old pipes collect in the filter.', 'Replace the filter and flush the circuit.'),
    (31, 'Communication lost', 11, 'Cable', 'Low', 'The app shows the pump as offline although the house is warm.',
     'Damaged bus cable between the indoor and outdoor unit.', 'Replace the bus cable and pair the controller again.'),
    (32, 'Display not responding', 10, 'Control panel', 'Low', 'The control panel is black and does not react to touch.',
     'Failed display after a power cut.', 'Replace the control panel and restore the settings from the service app.'),
    (41, 'Compressor discharge pressure low', 2, 'Compressor', 'High', 'The pump runs without pause, the electricity bill has doubled and the house is still cold.',
     'The compressor loses pressure internally when it has to work hard in cold weather.', 'Replace the compressor, evacuate the circuit and refill the refrigerant.'),
    (42, 'Compressor overload trip', 13, 'Motor', 'High', 'The main fuse trips each time the pump starts.',
     'Compressor motor winding draws too much current.', 'Replace the motor and check the supply voltage under load.'),
    (51, 'Refrigerant charge low', 12, 'Pipe', 'High', 'There is an oily stain under the outdoor unit and the heating output keeps falling.',
     'Leak at a brazed joint on the refrigerant pipe.', 'Repair the pipe, pressure test the circuit and refill the refrigerant.'),
    (61, 'Hot water temperature low', 9, 'Water tank', 'Medium', 'The shower turns cold after two minutes.',
     'Scale in the tank coil slows the heat transfer.', 'Descale or replace the water tank and raise the hygiene temperature.');

-- --------------------------------------------------------------------------
-- customers (20,000 rows)
-- Germany is the largest market and each following one is smaller (zipf_int on
-- the market rank). Names, streets and company forms belong to the country.
-- --------------------------------------------------------------------------

INSERT INTO {{zone_name}}.acme.customers
WITH markets(country_code, number_first, legal_form, first_names, last_names, trades, streets, towns, postal_codes, lats, lngs) AS (VALUES
    ('DE', 0, 'GmbH',
     array('Anna', 'Lukas', 'Julia', 'Felix', 'Sophie', 'Jonas', 'Katharina', 'Tobias', 'Lena', 'Stefan'),
     array('Müller', 'Schmidt', 'Weber', 'Fischer', 'Wagner', 'Becker', 'Hoffmann', 'Koch', 'Bauer', 'Richter', 'Klein', 'Wolf', 'Neumann', 'Krüger'),
     array('Heizungsbau', 'Wärmetechnik', 'Haustechnik', 'Energiesysteme'),
     array('Hauptstraße', 'Bahnhofstraße', 'Gartenweg', 'Lindenallee'),
     array('Berlin', 'Hamburg', 'München', 'Stuttgart'), array('10115', '20095', '80331', '70173'),
     array(52.52, 53.55, 48.14, 48.78), array(13.40, 9.99, 11.58, 9.18)),
    ('FR', 1, 'SARL',
     array('Camille', 'Hugo', 'Chloé', 'Louis', 'Manon', 'Antoine', 'Élise', 'Nicolas', 'Inès', 'Julien'),
     array('Martin', 'Bernard', 'Dubois', 'Moreau', 'Laurent', 'Lefebvre', 'Michel', 'Garnier', 'Roux', 'Fontaine', 'Chevalier', 'Blanc', 'Guérin', 'Perrin'),
     array('Chauffage', 'Génie Climatique', 'Thermique', 'Énergies'),
     array('Rue de la Gare', 'Avenue Victor Hugo', 'Rue des Écoles', 'Boulevard Pasteur'),
     array('Paris', 'Lyon', 'Lille', 'Nantes'), array('75011', '69003', '59000', '44000'),
     array(48.86, 45.76, 50.63, 47.22), array(2.35, 4.84, 3.06, -1.55)),
    ('PL', 0, 'Sp. z o.o.',
     array('Agnieszka', 'Piotr', 'Katarzyna', 'Tomasz', 'Magdalena', 'Marcin', 'Joanna', 'Paweł', 'Ewa', 'Krzysztof'),
     array('Nowak', 'Wójcik', 'Woźniak', 'Mazur', 'Krawczyk', 'Kaczmarek', 'Zając', 'Król', 'Wieczorek', 'Wróbel', 'Dudek', 'Stępień', 'Pawlak', 'Walczak'),
     array('Instalacje', 'Ogrzewanie', 'Technika Grzewcza', 'Klimatyzacja'),
     array('ul. Długa', 'ul. Polna', 'ul. Lipowa', 'ul. Ogrodowa'),
     array('Warszawa', 'Kraków', 'Gdańsk', 'Wrocław'), array('00-001', '30-001', '80-001', '50-001'),
     array(52.23, 50.06, 54.35, 51.11), array(21.01, 19.94, 18.65, 17.04)),
    ('GB', 1, 'Ltd',
     array('Emily', 'James', 'Charlotte', 'Oliver', 'Amelia', 'Thomas', 'Grace', 'Harry', 'Lucy', 'Daniel'),
     array('Taylor', 'Davies', 'Evans', 'Walker', 'Wright', 'Robinson', 'Hughes', 'Edwards', 'Green', 'Hall', 'Clarke', 'Turner', 'Cooper', 'Ward'),
     array('Heating', 'Plumbing and Heating', 'Renewables', 'Building Services'),
     array('High Street', 'Station Road', 'Church Lane', 'Mill Road'),
     array('London', 'Manchester', 'Leeds', 'Bristol'), array('EC1A 1BB', 'M1 1AE', 'LS1 4AP', 'BS1 5TR'),
     array(51.51, 53.48, 53.80, 51.45), array(-0.13, -2.24, -1.55, -2.59)),
    ('SE', 0, 'AB',
     array('Elin', 'Erik', 'Sara', 'Oskar', 'Maja', 'Johan', 'Linnea', 'Anders', 'Emma', 'Fredrik'),
     array('Andersson', 'Johansson', 'Karlsson', 'Nilsson', 'Eriksson', 'Larsson', 'Olsson', 'Persson', 'Svensson', 'Lindberg', 'Bergström', 'Lundqvist', 'Sandström', 'Holm'),
     array('Värme', 'Rör och Värme', 'Energiteknik', 'VVS'),
     array('Storgatan', 'Kungsgatan', 'Skolgatan', 'Parkvägen'),
     array('Stockholm', 'Göteborg', 'Uppsala', 'Umeå'), array('111 20', '411 03', '753 10', '903 26'),
     array(59.33, 57.71, 59.86, 63.83), array(18.07, 11.97, 17.64, 20.26)),
    ('NO', 0, 'AS',
     array('Ingrid', 'Lars', 'Kari', 'Magnus', 'Silje', 'Henrik', 'Marit', 'Ola', 'Nora', 'Sindre'),
     array('Hansen', 'Johansen', 'Olsen', 'Larsen', 'Andersen', 'Pedersen', 'Nilsen', 'Berg', 'Haugen', 'Solberg', 'Bakken', 'Moen', 'Strand', 'Lien'),
     array('Varme', 'Rørservice', 'Energi', 'VVS'),
     array('Storgata', 'Kirkegata', 'Skoleveien', 'Fjordveien'),
     array('Oslo', 'Bergen', 'Trondheim', 'Tromsø'), array('0155', '5003', '7011', '9008'),
     array(59.91, 60.39, 63.43, 69.65), array(10.75, 5.32, 10.40, 18.96)),
    ('US', 1, 'Inc.',
     array('Emma', 'Michael', 'Ashley', 'David', 'Jessica', 'Robert', 'Megan', 'William', 'Sarah', 'Kevin'),
     array('Johnson', 'Williams', 'Brown', 'Miller', 'Anderson', 'Peterson', 'Nelson', 'Carlson', 'Thompson', 'Martinez', 'Murphy', 'Sullivan', 'Reed', 'Foster'),
     array('Heating and Cooling', 'Mechanical', 'HVAC Services', 'Home Comfort'),
     array('Main Street', 'Oak Avenue', 'Maple Drive', 'Washington Street'),
     array('Minneapolis', 'Chicago', 'Boston', 'Denver'), array('55401', '60601', '02108', '80202'),
     array(44.98, 41.88, 42.36, 39.74), array(-93.27, -87.63, -71.06, -104.99)),
    ('IT', 0, 'S.r.l.',
     array('Giulia', 'Marco', 'Francesca', 'Alessandro', 'Chiara', 'Luca', 'Martina', 'Matteo', 'Elena', 'Davide'),
     array('Rossi', 'Russo', 'Ferrari', 'Esposito', 'Bianchi', 'Romano', 'Colombo', 'Ricci', 'Marino', 'Greco', 'Bruno', 'Gallo', 'Conti', 'Moretti'),
     array('Climatizzazione', 'Impianti', 'Termoidraulica', 'Energia'),
     array('Via Roma', 'Via Garibaldi', 'Via Verdi', 'Corso Italia'),
     array('Milano', 'Torino', 'Bologna', 'Verona'), array('20121', '10121', '40121', '37121'),
     array(45.46, 45.07, 44.49, 45.44), array(9.19, 7.69, 11.34, 10.99)),
    ('NL', 0, 'B.V.',
     array('Sanne', 'Daan', 'Lotte', 'Sem', 'Fleur', 'Bram', 'Eva', 'Thijs', 'Anouk', 'Jeroen'),
     array('de Jong', 'Jansen', 'de Vries', 'van den Berg', 'Bakker', 'Visser', 'Smit', 'Meijer', 'de Boer', 'Mulder', 'Bos', 'Vos', 'Peters', 'Hendriks'),
     array('Warmte', 'Installatietechniek', 'Klimaattechniek', 'Verwarming'),
     array('Dorpsstraat', 'Kerkstraat', 'Molenweg', 'Stationsweg'),
     array('Amsterdam', 'Utrecht', 'Eindhoven', 'Groningen'), array('1012 AB', '3511 AA', '5611 AA', '9711 AA'),
     array(52.37, 52.09, 51.44, 53.22), array(4.90, 5.12, 5.47, 6.57)),
    ('FI', 0, 'Oy',
     array('Aino', 'Mikko', 'Laura', 'Juha', 'Sanna', 'Antti', 'Hanna', 'Ville', 'Emilia', 'Petri'),
     array('Korhonen', 'Virtanen', 'Mäkinen', 'Nieminen', 'Mäkelä', 'Hämäläinen', 'Laine', 'Heikkinen', 'Koskinen', 'Järvinen', 'Lehtonen', 'Saarinen', 'Salminen', 'Niemi'),
     array('Lämpö', 'Lämpötekniikka', 'LVI-Palvelu', 'Energia'),
     array('Koulukatu', 'Rantatie', 'Asemakatu', 'Puistotie'),
     array('Helsinki', 'Tampere', 'Oulu', 'Turku'), array('00100', '33100', '90100', '20100'),
     array(60.17, 61.50, 65.01, 60.45), array(24.94, 23.76, 25.47, 22.27)),
    ('DK', 0, 'ApS',
     array('Freja', 'Mads', 'Ida', 'Rasmus', 'Sofie', 'Mikkel', 'Mette', 'Jakob', 'Camilla', 'Søren'),
     array('Nielsen', 'Jensen', 'Hansen', 'Pedersen', 'Andersen', 'Christensen', 'Larsen', 'Rasmussen', 'Jørgensen', 'Madsen', 'Kristensen', 'Olsen', 'Thomsen', 'Poulsen'),
     array('Varmeteknik', 'VVS', 'Energi', 'Blik og Rør'),
     array('Hovedgaden', 'Skovvej', 'Nørregade', 'Vestergade'),
     array('København', 'Aarhus', 'Odense', 'Aalborg'), array('1050', '8000', '5000', '9000'),
     array(55.68, 56.16, 55.40, 57.05), array(12.57, 10.20, 10.40, 9.92)),
    ('CZ', 0, 's.r.o.',
     array('Jan', 'Petr', 'Martin', 'Jakub', 'Ondřej', 'Tomáš', 'Pavel', 'Lukáš', 'Marek', 'Vojtěch'),
     array('Novák', 'Svoboda', 'Novotný', 'Dvořák', 'Černý', 'Procházka', 'Kučera', 'Veselý', 'Horák', 'Němec', 'Pokorný', 'Marek', 'Beneš', 'Fiala'),
     array('Topení', 'Tepelná Technika', 'Instalace', 'Energie'),
     array('Nádražní', 'Školní', 'Zahradní', 'Husova'),
     array('Praha', 'Brno', 'Ostrava', 'Plzeň'), array('110 00', '602 00', '702 00', '301 00'),
     array(50.08, 49.20, 49.82, 49.75), array(14.44, 16.61, 18.26, 13.38)),
    ('ES', 0, 'S.L.',
     array('Lucía', 'Pablo', 'María', 'Javier', 'Carmen', 'Sergio', 'Paula', 'Diego', 'Laura', 'Álvaro'),
     array('García', 'Fernández', 'González', 'López', 'Sánchez', 'Pérez', 'Martín', 'Ruiz', 'Jiménez', 'Moreno', 'Álvarez', 'Romero', 'Navarro', 'Torres'),
     array('Climatización', 'Calefacción', 'Instalaciones', 'Energía'),
     array('Calle Mayor', 'Calle Real', 'Avenida de la Paz', 'Calle Nueva'),
     array('Madrid', 'Zaragoza', 'Valladolid', 'Bilbao'), array('28001', '50001', '47001', '48001'),
     array(40.42, 41.65, 41.65, 43.26), array(-3.70, -0.89, -4.72, -2.93)),
    ('JP', 0, 'K.K.',
     array('Yui', 'Haruto', 'Sakura', 'Ren', 'Aoi', 'Daiki', 'Misaki', 'Takumi', 'Hana', 'Kenji'),
     array('Sato', 'Suzuki', 'Takahashi', 'Tanaka', 'Watanabe', 'Ito', 'Yamamoto', 'Nakamura', 'Kobayashi', 'Kato', 'Yoshida', 'Yamada', 'Sasaki', 'Matsumoto'),
     array('Setsubi', 'Kucho', 'Denki', 'Juken'),
     array('Chuo-dori', 'Sakura-dori', 'Ekimae-dori', 'Honcho'),
     array('Sapporo', 'Sendai', 'Nagano', 'Osaka'), array('060-0001', '980-0011', '380-0823', '530-0001'),
     array(43.06, 38.27, 36.65, 34.69), array(141.35, 140.87, 138.18, 135.50)),
    ('KR', 0, 'Co. Ltd.',
     array('Seoyeon', 'Minjun', 'Jiwoo', 'Dohyun', 'Hayoon', 'Jisoo', 'Sumin', 'Hyunwoo', 'Yuna', 'Taeyang'),
     array('Kim', 'Lee', 'Park', 'Choi', 'Jung', 'Kang', 'Cho', 'Yoon', 'Jang', 'Lim', 'Han', 'Oh', 'Seo', 'Shin'),
     array('Heating', 'Engineering', 'Energy', 'Home Systems'),
     array('Sejong-daero', 'Jungang-ro', 'Hanbat-daero', 'Dongseong-ro'),
     array('Seoul', 'Daejeon', 'Daegu', 'Chuncheon'), array('04524', '34186', '41911', '24266'),
     array(37.57, 36.35, 35.87, 37.88), array(126.98, 127.38, 128.60, 127.73)),
    ('TR', 0, 'Ltd. Şti.',
     array('Elif', 'Mehmet', 'Zeynep', 'Emre', 'Ayşe', 'Mustafa', 'Merve', 'Burak', 'Selin', 'Can'),
     array('Yılmaz', 'Kaya', 'Demir', 'Çelik', 'Şahin', 'Yıldız', 'Aydın', 'Öztürk', 'Arslan', 'Doğan', 'Kılıç', 'Aslan', 'Çetin', 'Kara'),
     array('Isı', 'Isıtma', 'Tesisat', 'Enerji'),
     array('Atatürk Caddesi', 'Cumhuriyet Caddesi', 'Bahçe Sokak', 'Okul Sokak'),
     array('Istanbul', 'Ankara', 'Erzurum', 'Bursa'), array('34000', '06000', '25000', '16000'),
     array(41.01, 39.93, 39.90, 40.19), array(28.98, 32.86, 41.27, 29.06))
), people AS (
    SELECT
        g.customer_id, g.segment, g.credit_draw, g.building_no, g.phone_no, g.since_day, g.handle,
        k.calling_code, k.country_code, m.number_first,
        element_at(m.first_names, g.first_n)  AS first_name,
        element_at(m.last_names, g.contact_n) AS last_name,
        CASE g.style_n
            WHEN 1 THEN concat(element_at(m.last_names, g.contact_n), ' ', element_at(m.trades, g.trade_n), ' ', element_at(m.towns, g.town_n))
            WHEN 2 THEN concat(element_at(m.last_names, g.contact_n), ' & ', element_at(m.last_names, g.partner_n), ' ', element_at(m.trades, g.trade_n))
            ELSE concat(element_at(m.last_names, g.contact_n), ' & ', element_at(m.last_names, g.partner_n), ' ', element_at(m.trades, g.trade_n), ' ', element_at(m.towns, g.town_n))
        END AS trading_name,
        m.legal_form,
        element_at(m.streets, g.street_n)     AS street,
        element_at(m.postal_codes, g.town_n)  AS postal_code,
        element_at(m.towns, g.town_n)         AS city,
        element_at(m.lats, g.town_n)          AS lat,
        element_at(m.lngs, g.town_n)          AS lng
    FROM df_generate_table(20000, '[
    {"type": "row_index", "name": "customer_id", "start": 1},
    {"type": "zipf_int", "name": "market_rank", "n": 16, "alpha": 0.55, "seed": 2101},
    {"type": "zipf_int", "name": "town_n", "n": 4, "alpha": 1e-06, "seed": 2102},
    {"type": "zipf_int", "name": "first_n", "n": 10, "alpha": 1e-06, "seed": 2103},
    {"type": "zipf_int", "name": "contact_n", "n": 14, "alpha": 1e-06, "seed": 2104},
    {"type": "zipf_int", "name": "partner_n", "n": 14, "alpha": 1e-06, "seed": 2105},
    {"type": "zipf_int", "name": "trade_n", "n": 4, "alpha": 1e-06, "seed": 2106},
    {"type": "zipf_int", "name": "style_n", "n": 3, "alpha": 1e-06, "seed": 2107},
    {"type": "zipf_int", "name": "street_n", "n": 4, "alpha": 1e-06, "seed": 2108},
    {"type": "zipf_int", "name": "building_no", "n": 180, "alpha": 1e-06, "seed": 2109},
    {"type": "zipf_int", "name": "phone_no", "n": 999999, "alpha": 1e-06, "seed": 2110},
    {"type": "zipf_int", "name": "credit_draw", "n": 400, "alpha": 1e-06, "seed": 2111},
    {"type": "zipf_int", "name": "since_day", "n": 3600, "alpha": 1e-06, "seed": 2112},
    {"type": "weighted_choice", "name": "segment", "values": ["Installer", "Installer", "Installer", "Installer", "Installer", "Wholesaler", "Wholesaler", "Housing association", "Housing association", "Property developer"], "seed": 2113},
    {"type": "fake", "name": "handle", "kind": "username", "seed": 2114}
]') g
    JOIN {{zone_name}}.acme.countries k ON k.market_rank = g.market_rank
    JOIN markets m ON m.country_code = k.country_code
)
SELECT
    customer_id,
    concat(trading_name, ' ', legal_form)                                  AS company_name,
    concat(first_name, ' ', last_name)                                     AS contact_name,
    concat(translate(lower(concat(first_name, '.', last_name)), 'åäæâàáąöøóôüúůéèêëęěíîïıłñńňčçćšşśžźżřýğß ', 'aaaaaaaoooouuueeeeeeiiiilnnncccssszzzrygs-'), '@',
           translate(lower(replace(trading_name, ' & ', ' ')), 'åäæâàáąöøóôüúůéèêëęěíîïıłñńňčçćšşśžźżřýğß ', 'aaaaaaaoooouuueeeeeeiiiilnnncccssszzzrygs-'), '.example') AS email,
    concat('+', calling_code, ' 555 ', lpad(CAST(phone_no AS STRING), 6, '0')) AS phone,
    concat(handle, CAST(customer_id AS STRING))                            AS community_handle,
    segment,
    CASE WHEN number_first = 1 THEN concat(CAST(building_no AS STRING), ' ', street)
         ELSE concat(street, ' ', CAST(building_no AS STRING)) END         AS street_address,
    postal_code,
    city,
    country_code,
    lat,
    lng,
    CAST(450 + credit_draw AS INT)                                         AS credit_score,
    DATE '2012-01-02' + CAST(since_day AS INT)                             AS customer_since
FROM people;

-- --------------------------------------------------------------------------
-- product_catalog (1,000,000 rows)
-- Products 1 to 48 are the heat pumps: six series in eight sizes. The rest are
-- spare parts: twelve part groups for each model, one article per build week
-- since the first plant opened on 1991-09-30. A part is named after what it
-- fits, so the name and the fits_* columns always agree. About 5% of the part
-- names are not translated yet, at different rows in each language.
-- --------------------------------------------------------------------------

INSERT INTO {{zone_name}}.acme.product_catalog
WITH terms(part_group, en, fr, de, es, it, pt, ja, zh_cn, zh_tw, ko, ar, he, nl, sv, no, fi, da, pl, cs, ru, uk, tr, el, th, vi, id, ms, hi, bn, ta, te, ml, kn, mr, pa, ur, fa, sw, zu, ha) AS (VALUES
    (1, 'Heat pump', 'Pompe à chaleur', 'Wärmepumpe', 'Bomba de calor', 'Pompa di calore', 'Bomba de calor', 'ヒートポンプ', '热泵', '熱泵', '히트펌프', 'مضخة حرارية', 'משאבת חום', 'Warmtepomp', 'Värmepump', 'Varmepumpe', 'Lämpöpumppu', 'Varmepumpe', 'Pompa ciepła', 'Tepelné čerpadlo', 'Тепловой насос', 'Тепловий насос', 'Isı pompası', 'Αντλία θερμότητας', 'ปั๊มความร้อน', 'Bơm nhiệt', 'Pompa panas', 'Pam haba', 'हीट पंप', 'হিট পাম্প', 'வெப்ப பம்ப்', 'హీట్ పంప్', 'ഹീറ്റ് പമ്പ്', 'ಹೀಟ್ ಪಂಪ್', 'हीट पंप', 'ਹੀਟ ਪੰਪ', 'ہیٹ پمپ', 'پمپ حرارتی', 'Pampu ya joto', 'Iphampu yokushisa', 'Famfon zafi'),
    (2, 'Compressor', 'Compresseur', 'Kompressor', 'Compresor', 'Compressore', 'Compressor', 'コンプレッサー', '压缩机', '壓縮機', '압축기', 'ضاغط', 'מדחס', 'Compressor', 'Kompressor', 'Kompressor', 'Kompressori', 'Kompressor', 'Sprężarka', 'Kompresor', 'Компрессор', 'Компресор', 'Kompresör', 'Συμπιεστής', 'คอมเพรสเซอร์', 'Máy nén', 'Kompresor', 'Pemampat', 'कंप्रेसर', 'কম্প্রেসর', 'கம்ப்ரசர்', 'కంప్రెసర్', 'കംപ്രസർ', 'ಕಂಪ್ರೆಸರ್', 'कॉम्प्रेसर', 'ਕੰਪ੍ਰੈਸਰ', 'کمپریسر', 'کمپرسور', 'Kompresa', 'Ikhompresa', 'Kwampreso'),
    (3, 'Fan', 'Ventilateur', 'Ventilator', 'Ventilador', 'Ventilatore', 'Ventilador', 'ファン', '风扇', '風扇', '팬', 'مروحة', 'מאוורר', 'Ventilator', 'Fläkt', 'Vifte', 'Tuuletin', 'Ventilator', 'Wentylator', 'Ventilátor', 'Вентилятор', 'Вентилятор', 'Fan', 'Ανεμιστήρας', 'พัดลม', 'Quạt', 'Kipas', 'Kipas', 'पंखा', 'ফ্যান', 'மின்விசிறி', 'ఫ్యాన్', 'ഫാൻ', 'ಫ್ಯಾನ್', 'पंखा', 'ਪੱਖਾ', 'پنکھا', 'فن', 'Feni', 'Ifeni', 'Fanka'),
    (4, 'Water pump', 'Pompe à eau', 'Wasserpumpe', 'Bomba de agua', 'Pompa acqua', 'Bomba de água', 'ウォーターポンプ', '水泵', '水泵', '워터펌프', 'مضخة مياه', 'משאבת מים', 'Waterpomp', 'Vattenpump', 'Vannpumpe', 'Vesipumppu', 'Vandpumpe', 'Pompa wody', 'Vodní čerpadlo', 'Водяной насос', 'Водяний насос', 'Su pompası', 'Αντλία νερού', 'ปั๊มน้ำ', 'Bơm nước', 'Pompa air', 'Pam air', 'वॉटर पंप', 'পানির পাম্প', 'தண்ணீர் பம்ப்', 'నీటి పంపు', 'വാട്ടർ പമ്പ്', 'ನೀರಿನ ಪಂಪ್', 'पाण्याचा पंप', 'ਪਾਣੀ ਦਾ ਪੰਪ', 'پانی کا پمپ', 'پمپ آب', 'Pampu ya maji', 'Iphampu yamanzi', 'Famfon ruwa'),
    (5, 'Filter', 'Filtre', 'Filter', 'Filtro', 'Filtro', 'Filtro', 'フィルター', '过滤器', '過濾器', '필터', 'مرشح', 'מסנן', 'Filter', 'Filter', 'Filter', 'Suodatin', 'Filter', 'Filtr', 'Filtr', 'Фильтр', 'Фільтр', 'Filtre', 'Φίλτρο', 'ตัวกรอง', 'Bộ lọc', 'Filter', 'Penapis', 'फ़िल्टर', 'ফিল্টার', 'வடிகட்டி', 'ఫిల్టర్', 'ഫിൽട്ടർ', 'ಫಿಲ್ಟರ್', 'फिल्टर', 'ਫਿਲਟਰ', 'فلٹر', 'فیلتر', 'Kichujio', 'Isihlungi', 'Matata'),
    (6, 'Valve', 'Vanne', 'Ventil', 'Válvula', 'Valvola', 'Válvula', 'バルブ', '阀门', '閥門', '밸브', 'صمام', 'שסתום', 'Klep', 'Ventil', 'Ventil', 'Venttiili', 'Ventil', 'Zawór', 'Ventil', 'Клапан', 'Клапан', 'Vana', 'Βαλβίδα', 'วาล์ว', 'Van', 'Katup', 'Injap', 'वाल्व', 'ভালভ', 'வால்வு', 'వాల్వ్', 'വാൽവ്', 'ವಾಲ್ವ್', 'व्हॉल्व्ह', 'ਵਾਲਵ', 'والو', 'شیر', 'Vali', 'Ivalvu', 'Bawul'),
    (7, 'Thermostat', 'Thermostat', 'Thermostat', 'Termostato', 'Termostato', 'Termostato', 'サーモスタット', '温控器', '溫控器', '온도조절기', 'منظم الحرارة', 'תרמוסטט', 'Thermostaat', 'Termostat', 'Termostat', 'Termostaatti', 'Termostat', 'Termostat', 'Termostat', 'Термостат', 'Термостат', 'Termostat', 'Θερμοστάτης', 'เทอร์โมสตัท', 'Bộ điều nhiệt', 'Termostat', 'Termostat', 'थर्मोस्टेट', 'থার্মোস্ট্যাট', 'தெர்மோஸ்டாட்', 'థర్మోస్టాట్', 'തെർമോസ്റ്റാറ്റ്', 'ಥರ್ಮೋಸ್ಟಾಟ್', 'थर्मोस्टॅट', 'ਥਰਮੋਸਟੈਟ', 'تھرموسٹیٹ', 'ترموستات', 'Thermostati', 'Ithemostathi', 'Tamostat'),
    (8, 'Temperature sensor', 'Capteur de température', 'Temperatursensor', 'Sensor de temperatura', 'Sensore di temperatura', 'Sensor de temperatura', '温度センサー', '温度传感器', '溫度感測器', '온도 센서', 'مستشعر الحرارة', 'חיישן טמפרטורה', 'Temperatuursensor', 'Temperatursensor', 'Temperaturføler', 'Lämpötila-anturi', 'Temperaturføler', 'Czujnik temperatury', 'Teplotní čidlo', 'Датчик температуры', 'Датчик температури', 'Sıcaklık sensörü', 'Αισθητήρας θερμοκρασίας', 'เซ็นเซอร์อุณหภูมิ', 'Cảm biến nhiệt độ', 'Sensor suhu', 'Penderia suhu', 'तापमान सेंसर', 'তাপমাত্রা সেন্সর', 'வெப்பநிலை சென்சார்', 'ఉష్ణోగ్రత సెన్సార్', 'താപനില സെൻസർ', 'ತಾಪಮಾನ ಸಂವೇದಕ', 'तापमान सेन्सर', 'ਤਾਪਮਾਨ ਸੈਂਸਰ', 'درجہ حرارت سینسر', 'حسگر دما', 'Kihisi joto', 'Inzwa yokushisa', 'Firikwensin zafi'),
    (9, 'Water tank', 'Réservoir à eau', 'Wassertank', 'Depósito de agua', 'Serbatoio acqua', 'Reservatório de água', '水タンク', '水箱', '水箱', '물탱크', 'خزان مياه', 'מיכל מים', 'Watertank', 'Vattentank', 'Vanntank', 'Vesisäiliö', 'Vandtank', 'Zbiornik wody', 'Nádrž na vodu', 'Бак для воды', 'Бак для води', 'Su tankı', 'Δεξαμενή νερού', 'ถังน้ำ', 'Bình nước', 'Tangki air', 'Tangki air', 'पानी की टंकी', 'পানির ট্যাংক', 'தண்ணீர் தொட்டி', 'నీటి ట్యాంక్', 'വാട്ടർ ടാങ്ക്', 'ನೀರಿನ ಟ್ಯಾಂಕ್', 'पाण्याची टाकी', 'ਪਾਣੀ ਦੀ ਟੈਂਕੀ', 'پانی کی ٹنکی', 'مخزن آب', 'Tangi la maji', 'Ithangi lamanzi', 'Tankin ruwa'),
    (10, 'Control panel', 'Panneau de commande', 'Bedienfeld', 'Panel de control', 'Pannello di controllo', 'Painel de controle', '操作パネル', '控制面板', '控制面板', '제어판', 'لوحة التحكم', 'לוח בקרה', 'Bedieningspaneel', 'Kontrollpanel', 'Kontrollpanel', 'Ohjauspaneeli', 'Kontrolpanel', 'Panel sterowania', 'Ovládací panel', 'Панель управления', 'Панель керування', 'Kontrol paneli', 'Πίνακας ελέγχου', 'แผงควบคุม', 'Bảng điều khiển', 'Panel kontrol', 'Panel kawalan', 'नियंत्रण पैनल', 'নিয়ন্ত্রণ প্যানেল', 'கட்டுப்பாட்டு பலகம்', 'నియంత్రణ ప్యానెల్', 'നിയന്ത്രണ പാനൽ', 'ನಿಯಂತ್ರಣ ಫಲಕ', 'नियंत्रण पॅनेल', 'ਕੰਟਰੋਲ ਪੈਨਲ', 'کنٹرول پینل', 'پنل کنترل', 'Paneli ya kudhibiti', 'Iphaneli yokulawula', 'Allon sarrafawa'),
    (11, 'Cable', 'Câble', 'Kabel', 'Cable', 'Cavo', 'Cabo', 'ケーブル', '电缆', '電纜', '케이블', 'كابل', 'כבל', 'Kabel', 'Kabel', 'Kabel', 'Kaapeli', 'Kabel', 'Kabel', 'Kabel', 'Кабель', 'Кабель', 'Kablo', 'Καλώδιο', 'สายเคเบิล', 'Cáp', 'Kabel', 'Kabel', 'केबल', 'ক্যাবল', 'கேபிள்', 'కేబుల్', 'കേബിൾ', 'ಕೇಬಲ್', 'केबल', 'ਕੇਬਲ', 'کیبل', 'کابل', 'Kebo', 'Ikhebula', 'Kebul'),
    (12, 'Pipe', 'Tuyau', 'Rohr', 'Tubo', 'Tubo', 'Tubo', 'パイプ', '管道', '管道', '파이프', 'أنبوب', 'צינור', 'Buis', 'Rör', 'Rør', 'Putki', 'Rør', 'Rura', 'Trubka', 'Труба', 'Труба', 'Boru', 'Σωλήνας', 'ท่อ', 'Ống', 'Pipa', 'Paip', 'पाइप', 'পাইপ', 'குழாய்', 'పైపు', 'പൈപ്പ്', 'ಪೈಪ್', 'पाईप', 'ਪਾਈਪ', 'پائپ', 'لوله', 'Bomba', 'Ipayipi', 'Bututu'),
    (13, 'Motor', 'Moteur', 'Motor', 'Motor', 'Motore', 'Motor', 'モーター', '电机', '馬達', '모터', 'محرك', 'מנוע', 'Motor', 'Motor', 'Motor', 'Moottori', 'Motor', 'Silnik', 'Motor', 'Двигатель', 'Двигун', 'Motor', 'Κινητήρας', 'มอเตอร์', 'Động cơ', 'Motor', 'Motor', 'मोटर', 'মোটর', 'மோட்டார்', 'మోటార్', 'മോട്ടോർ', 'ಮೋಟಾರ್', 'मोटर', 'ਮੋਟਰ', 'موٹر', 'موتور', 'Mota', 'Imotho', 'Injin')
), parts AS (
    SELECT
        product_id,
        CASE WHEN product_id <= 48 THEN product_id ELSE (product_id - 49) % 48 + 1 END                 AS model_id,
        CASE WHEN product_id <= 48 THEN 1 ELSE ((product_id - 49) / 48) % 12 + 2 END                   AS part_group,
        CASE WHEN product_id > 48 THEN DATE '1991-09-30' + CAST((product_id - 49) / 576 * 7 AS INT) END AS fits_build_week
    FROM df_generate_table(1000000, '[
    {"type": "row_index", "name": "product_id", "start": 1}
]') g
), named AS (
    SELECT
        product_id, model_id, part_group, fits_build_week,
        element_at(array('Arctic','Fjord','Alpine','Metro','Nordic','Terra'), (model_id - 1) / 8 + 1) AS series,
        element_at(array(4, 6, 8, 10, 12, 16, 20, 25), (model_id - 1) % 8 + 1)                        AS capacity_kw,
        element_at(array(900, 600, 400, 0, 1200, 2100), (model_id - 1) / 8 + 1)                       AS series_premium,
        element_at(array(0, 640, 120, 180, 24, 58, 75, 18, 520, 210, 12, 16, 230), part_group)        AS part_base
    FROM parts
), labelled AS (
    SELECT n.*,
        concat(' ', series, ' ', CAST(capacity_kw AS STRING), ' kW',
               CASE WHEN fits_build_week IS NULL THEN '' ELSE concat(' (', CAST(fits_build_week AS STRING), ')') END) AS label
    FROM named n
)
SELECT
    l.product_id,
    concat(CASE WHEN l.product_id <= 48 THEN 'HP-' ELSE 'SP-' END, lpad(CAST(l.part_group AS STRING), 2, '0'), '-', lpad(CAST(l.product_id AS STRING), 7, '0')) AS sku,
    CASE WHEN l.product_id <= 48 THEN 'Heat pump' ELSE 'Spare part' END AS product_type,
    CAST(l.part_group AS INT)   AS part_group,
    l.series,
    CAST(l.capacity_kw AS INT)  AS capacity_kw,
    l.model_id                  AS fits_model_id,
    l.fits_build_week,
    CASE WHEN l.product_id <= 48
         THEN CAST(2400 + 310 * l.capacity_kw + l.series_premium AS DECIMAL(10,2))
         ELSE CAST(l.part_base * (80 + 3 * l.capacity_kw) / 100.0 AS DECIMAL(10,2)) END AS list_price_usd,
    concat(t.en, l.label) AS display_name_en,
    CASE WHEN l.product_id > 48 AND (l.product_id + 7) % 20 = 0 THEN NULL ELSE concat(t.fr, l.label) END AS display_name_fr,
    CASE WHEN l.product_id > 48 AND (l.product_id + 14) % 20 = 0 THEN NULL ELSE concat(t.de, l.label) END AS display_name_de,
    CASE WHEN l.product_id > 48 AND (l.product_id + 21) % 20 = 0 THEN NULL ELSE concat(t.es, l.label) END AS display_name_es,
    CASE WHEN l.product_id > 48 AND (l.product_id + 28) % 20 = 0 THEN NULL ELSE concat(t.it, l.label) END AS display_name_it,
    CASE WHEN l.product_id > 48 AND (l.product_id + 35) % 20 = 0 THEN NULL ELSE concat(t.pt, l.label) END AS display_name_pt,
    CASE WHEN l.product_id > 48 AND (l.product_id + 42) % 20 = 0 THEN NULL ELSE concat(t.ja, l.label) END AS display_name_ja,
    CASE WHEN l.product_id > 48 AND (l.product_id + 49) % 20 = 0 THEN NULL ELSE concat(t.zh_cn, l.label) END AS display_name_zh_cn,
    CASE WHEN l.product_id > 48 AND (l.product_id + 56) % 20 = 0 THEN NULL ELSE concat(t.zh_tw, l.label) END AS display_name_zh_tw,
    CASE WHEN l.product_id > 48 AND (l.product_id + 63) % 20 = 0 THEN NULL ELSE concat(t.ko, l.label) END AS display_name_ko,
    CASE WHEN l.product_id > 48 AND (l.product_id + 70) % 20 = 0 THEN NULL ELSE concat(t.ar, l.label) END AS display_name_ar,
    CASE WHEN l.product_id > 48 AND (l.product_id + 77) % 20 = 0 THEN NULL ELSE concat(t.he, l.label) END AS display_name_he,
    CASE WHEN l.product_id > 48 AND (l.product_id + 84) % 20 = 0 THEN NULL ELSE concat(t.nl, l.label) END AS display_name_nl,
    CASE WHEN l.product_id > 48 AND (l.product_id + 91) % 20 = 0 THEN NULL ELSE concat(t.sv, l.label) END AS display_name_sv,
    CASE WHEN l.product_id > 48 AND (l.product_id + 98) % 20 = 0 THEN NULL ELSE concat(t.no, l.label) END AS display_name_no,
    CASE WHEN l.product_id > 48 AND (l.product_id + 105) % 20 = 0 THEN NULL ELSE concat(t.fi, l.label) END AS display_name_fi,
    CASE WHEN l.product_id > 48 AND (l.product_id + 112) % 20 = 0 THEN NULL ELSE concat(t.da, l.label) END AS display_name_da,
    CASE WHEN l.product_id > 48 AND (l.product_id + 119) % 20 = 0 THEN NULL ELSE concat(t.pl, l.label) END AS display_name_pl,
    CASE WHEN l.product_id > 48 AND (l.product_id + 126) % 20 = 0 THEN NULL ELSE concat(t.cs, l.label) END AS display_name_cs,
    CASE WHEN l.product_id > 48 AND (l.product_id + 133) % 20 = 0 THEN NULL ELSE concat(t.ru, l.label) END AS display_name_ru,
    CASE WHEN l.product_id > 48 AND (l.product_id + 140) % 20 = 0 THEN NULL ELSE concat(t.uk, l.label) END AS display_name_uk,
    CASE WHEN l.product_id > 48 AND (l.product_id + 147) % 20 = 0 THEN NULL ELSE concat(t.tr, l.label) END AS display_name_tr,
    CASE WHEN l.product_id > 48 AND (l.product_id + 154) % 20 = 0 THEN NULL ELSE concat(t.el, l.label) END AS display_name_el,
    CASE WHEN l.product_id > 48 AND (l.product_id + 161) % 20 = 0 THEN NULL ELSE concat(t.th, l.label) END AS display_name_th,
    CASE WHEN l.product_id > 48 AND (l.product_id + 168) % 20 = 0 THEN NULL ELSE concat(t.vi, l.label) END AS display_name_vi,
    CASE WHEN l.product_id > 48 AND (l.product_id + 175) % 20 = 0 THEN NULL ELSE concat(t.id, l.label) END AS display_name_id,
    CASE WHEN l.product_id > 48 AND (l.product_id + 182) % 20 = 0 THEN NULL ELSE concat(t.ms, l.label) END AS display_name_ms,
    CASE WHEN l.product_id > 48 AND (l.product_id + 189) % 20 = 0 THEN NULL ELSE concat(t.hi, l.label) END AS display_name_hi,
    CASE WHEN l.product_id > 48 AND (l.product_id + 196) % 20 = 0 THEN NULL ELSE concat(t.bn, l.label) END AS display_name_bn,
    CASE WHEN l.product_id > 48 AND (l.product_id + 203) % 20 = 0 THEN NULL ELSE concat(t.ta, l.label) END AS display_name_ta,
    CASE WHEN l.product_id > 48 AND (l.product_id + 210) % 20 = 0 THEN NULL ELSE concat(t.te, l.label) END AS display_name_te,
    CASE WHEN l.product_id > 48 AND (l.product_id + 217) % 20 = 0 THEN NULL ELSE concat(t.ml, l.label) END AS display_name_ml,
    CASE WHEN l.product_id > 48 AND (l.product_id + 224) % 20 = 0 THEN NULL ELSE concat(t.kn, l.label) END AS display_name_kn,
    CASE WHEN l.product_id > 48 AND (l.product_id + 231) % 20 = 0 THEN NULL ELSE concat(t.mr, l.label) END AS display_name_mr,
    CASE WHEN l.product_id > 48 AND (l.product_id + 238) % 20 = 0 THEN NULL ELSE concat(t.pa, l.label) END AS display_name_pa,
    CASE WHEN l.product_id > 48 AND (l.product_id + 245) % 20 = 0 THEN NULL ELSE concat(t.ur, l.label) END AS display_name_ur,
    CASE WHEN l.product_id > 48 AND (l.product_id + 252) % 20 = 0 THEN NULL ELSE concat(t.fa, l.label) END AS display_name_fa,
    CASE WHEN l.product_id > 48 AND (l.product_id + 259) % 20 = 0 THEN NULL ELSE concat(t.sw, l.label) END AS display_name_sw,
    CASE WHEN l.product_id > 48 AND (l.product_id + 266) % 20 = 0 THEN NULL ELSE concat(t.zu, l.label) END AS display_name_zu,
    CASE WHEN l.product_id > 48 AND (l.product_id + 273) % 20 = 0 THEN NULL ELSE concat(t.ha, l.label) END AS display_name_ha
FROM labelled l
JOIN terms t ON t.part_group = l.part_group;

-- --------------------------------------------------------------------------
-- sales_orders (500,000 rows, 2,000,000 units)
-- Sales grow through the period and peak each autumn, on weekdays only. A few
-- customers buy a lot and a few models sell best. Order sizes repeat a pattern
-- of twenty orders with 80 units, so the units of an order are known without a
-- lookup. Larger orders get a discount: 4% from 3 units, 8% from 6, 12% from 10.
-- milestone_days holds the days from order to built, shipped and delivered.
-- --------------------------------------------------------------------------

INSERT INTO {{zone_name}}.acme.sales_orders
WITH draws AS (
    SELECT
        g.*,
        (g.cust_rank * 7919) % 20000 + 1  AS customer_id,
        (g.model_rank * 11) % 48 + 1      AS product_id,
        732.0 * (sqrt(1.0 + 3.0 * (g.order_id - 0.5) / 500000.0) - 1.0) AS trend_day
    FROM df_generate_table(500000, '[
    {"type": "row_index", "name": "order_id", "start": 1},
    {"type": "zipf_int", "name": "cust_rank", "n": 20000, "alpha": 0.5, "seed": 2201},
    {"type": "zipf_int", "name": "model_rank", "n": 48, "alpha": 0.6, "seed": 2202},
    {"type": "weighted_choice", "name": "sales_channel", "values": ["Installer portal", "Installer portal", "Installer portal", "Installer portal", "Installer portal", "Key account", "Key account", "Distributor", "Distributor", "Public tender"], "seed": 2203},
    {"type": "weighted_choice", "name": "carrier", "values": ["Nordfrakt", "EuroCargo", "BlueLine", "RailDirect"], "seed": 2204},
    {"type": "weighted_choice", "name": "method", "values": ["Bank transfer", "Bank transfer", "Bank transfer", "Direct debit", "Direct debit", "Card"], "seed": 2205}
]') g
), days AS (
    SELECT
        d.*,
        CAST(floor(d.trend_day + 14.5 * (sin(d.trend_day * 6.283185307179586 / 261.0 - 1.19) - sin(-1.19))) AS BIGINT) AS order_day,
        element_at(array(1,2,1,4,1,8,2,1,3,1,16,2,1,4,1,2,6,1,12,11), (d.order_id - 1) % 20 + 1)  AS quantity,
        (d.order_id - 1) / 20 * 80 + element_at(array(0,1,3,4,8,9,17,19,20,23,24,40,42,43,47,48,50,56,57,69), (d.order_id - 1) % 20 + 1) + 1 AS first_unit_id
    FROM draws d
), plan AS (
    SELECT
        y.*,
        y.order_day + 8 + y.order_id % 11                        AS build_day,
        y.order_day + 8 + y.order_id % 11 + 2 + y.order_id % 3   AS ship_day,
        CASE WHEN y.quantity >= 10 THEN 12 WHEN y.quantity >= 6 THEN 8 WHEN y.quantity >= 3 THEN 4 ELSE 0 END AS discount_pct
    FROM days y
), calendar AS (
    SELECT
        p.*,
        p.order_day / 5 * 7 + p.order_day % 5                                      AS order_offset,
        (p.build_day / 5 * 7 + p.build_day % 5) - (p.order_day / 5 * 7 + p.order_day % 5) AS built_after,
        (p.ship_day / 5 * 7 + p.ship_day % 5) - (p.order_day / 5 * 7 + p.order_day % 5)   AS shipped_after
    FROM plan p
)
SELECT
    o.order_id,
    o.customer_id,
    o.product_id,
    DATE '2022-01-03' + CAST(o.order_offset AS INT)                                          AS order_date,
    DATE '2022-01-03' + CAST(o.order_offset + o.shipped_after + 1 + o.order_id % 5 AS INT)   AS delivered_date,
    o.sales_channel,
    CAST(o.quantity AS INT)                                                                  AS quantity,
    m.list_price_usd,
    CAST(o.discount_pct AS INT)                                                              AS discount_pct,
    CAST(o.quantity * m.list_price_usd * (100 - o.discount_pct) / 100 AS DECIMAL(18,2))      AS total_amount_usd,
    o.first_unit_id,
    named_struct('id', c.customer_id, 'name', c.company_name, 'score', CAST(c.credit_score AS DOUBLE)) AS customer,
    named_struct('street', c.street_address, 'city', c.city, 'country', c.country_code, 'lat', c.latitude, 'lng', c.longitude) AS delivery_address,
    named_struct('plan', named_struct('instalments', CAST(10 AS BIGINT), 'method', o.method), 'currency', k.currency_code) AS billing,
    range(o.first_unit_id, o.first_unit_id + o.quantity)                                     AS unit_ids,
    array(CAST(o.built_after AS INT), CAST(o.shipped_after AS INT), CAST(o.shipped_after + 1 + o.order_id % 5 AS INT)) AS milestone_days,
    map('carrier', o.carrier, 'tracking_number', concat(upper(substr(o.carrier, 1, 2)), lpad(CAST(o.order_id * 7907 AS STRING), 12, '0'))) AS shipment,
    map('entered_by', o.sales_channel, 'checksum', md5(concat('order-', CAST(o.order_id AS STRING)))) AS audit_tags
FROM {{zone_name}}.acme.countries k
JOIN {{zone_name}}.acme.customers c ON c.country_code = k.country_code
JOIN calendar o ON o.customer_id = c.customer_id
JOIN {{zone_name}}.acme.product_catalog m ON m.product_id = o.product_id;

-- --------------------------------------------------------------------------
-- payments (5,000,000 rows)
-- Every order is paid in ten equal monthly instalments, so the instalments of an
-- order add up to its total to the last decimal. About seven in ten arrive on the
-- due date and the rest a few days later. The bank clears four times a day.
-- --------------------------------------------------------------------------

INSERT INTO {{zone_name}}.acme.payments
WITH due AS (
    SELECT
        g.payment_id,
        o.order_id,
        (g.payment_id - 1) % 10 + 1                                            AS instalment_no,
        k.currency_code,
        CAST(o.total_amount_usd / 10 AS DECIMAL(18,3))                         AS amount,
        k.plan_rate_per_usd                                                    AS rate,
        o.order_date + CAST(((g.payment_id - 1) % 10 + 1) * 30 AS INT)         AS due_date,
        CAST(LEAST(GREATEST(floor(g.delay) - 4.0, 0.0), 45.0) AS INT)          AS days_late,
        g.window_no,
        g.window_second - 1                                                    AS s
    FROM {{zone_name}}.acme.countries k
    JOIN {{zone_name}}.acme.customers c ON c.country_code = k.country_code
    JOIN {{zone_name}}.acme.sales_orders o ON o.customer_id = c.customer_id
    JOIN df_generate_table(5000000, '[
    {"type": "row_index", "name": "payment_id", "start": 1},
    {"type": "exponential_distribution", "name": "delay", "lambda": 0.25, "seed": 2301},
    {"type": "zipf_int", "name": "window_no", "n": 4, "alpha": 1e-06, "seed": 2302},
    {"type": "zipf_int", "name": "window_second", "n": 10800, "alpha": 1e-06, "seed": 2303}
]') g
        ON (g.payment_id - 1) / 10 + 1 = o.order_id
), dated AS (
    SELECT d.*, d.due_date + d.days_late AS value_date, 4 + 3 * d.window_no AS window_hour FROM due d
)
SELECT
    payment_id,
    order_id,
    CAST(instalment_no AS INT)                              AS instalment_no,
    currency_code,
    CAST(amount AS DECIMAL(38,9))                           AS amount_usd,
    CAST(amount * rate AS DECIMAL(38,9))                    AS amount_local,
    CAST(rate AS DECIMAL(38,9))                             AS exchange_rate,
    CAST(0.35 + amount * 0.001 AS DECIMAL(38,9))            AS bank_fee_usd,
    due_date,
    value_date,
    make_timestamp(CAST(year(value_date) AS INT), CAST(month(value_date) AS INT), CAST(day(value_date) AS INT),
                   CAST(window_hour + s / 3600 AS INT), CAST(s % 3600 / 60 AS INT), CAST(s % 60 AS DOUBLE)) AS captured_at,
    make_timestamp(CAST(year(value_date) AS INT), CAST(month(value_date) AS INT), CAST(day(value_date) AS INT),
                   CAST(window_hour + 3 AS INT), 20, CAST(0 AS DOUBLE))                                     AS posted_at,
    make_time(CAST(window_hour AS INT), 0, CAST(0 AS DOUBLE))     AS clearing_window_start,
    make_time(CAST(window_hour + 3 AS INT), 0, CAST(0 AS DOUBLE)) AS clearing_window_end
FROM dated;

-- --------------------------------------------------------------------------
-- manufactured_units (2,000,000 rows)
-- One row per heat pump with its end-of-line test. The order decides the model,
-- the plant and the dates. Each plant fits a new compressor lot every 35 days:
-- lot = plant * 1000 + period. Lot 3024 is the weak one: lower discharge
-- pressure, more vibration and a slightly lower COP. It stays inside the test
-- limits (20 to 30 bar, 3.5 mm/s), and that is why these units were shipped.
-- --------------------------------------------------------------------------

INSERT INTO {{zone_name}}.acme.manufactured_units
WITH draws AS (
    SELECT
        g.*,
        (g.unit_id - 1) / 80 * 20 + element_at(array(1,2,2,3,4,4,4,4,5,6,6,6,6,6,6,6,6,7,7,8,9,9,9,10,11,11,11,11,11,11,11,11,11,11,11,11,11,11,11,11,12,12,13,14,14,14,14,15,16,16,17,17,17,17,17,17,18,19,19,19,19,19,19,19,19,19,19,19,19,20,20,20,20,20,20,20,20,20,20,20), (g.unit_id - 1) % 80 + 1) AS order_id,
        (g.n1 - 501) / 500.0 AS a, (g.n2 - 501) / 500.0 AS b, (g.n3 - 501) / 500.0 AS c,
        (g.n4 - 501) / 500.0 AS d, (g.n5 - 501) / 500.0 AS e, (g.n6 - 501) / 500.0 AS f
    FROM df_generate_table(2000000, '[
    {"type": "row_index", "name": "unit_id", "start": 1},
    {"type": "zipf_int", "name": "n1", "n": 1001, "alpha": 1e-06, "seed": 2501},
    {"type": "zipf_int", "name": "n2", "n": 1001, "alpha": 1e-06, "seed": 2502},
    {"type": "zipf_int", "name": "n3", "n": 1001, "alpha": 1e-06, "seed": 2503},
    {"type": "zipf_int", "name": "n4", "n": 1001, "alpha": 1e-06, "seed": 2504},
    {"type": "zipf_int", "name": "n5", "n": 1001, "alpha": 1e-06, "seed": 2505},
    {"type": "zipf_int", "name": "n6", "n": 1001, "alpha": 1e-06, "seed": 2506},
    {"type": "zipf_int", "name": "first_pass_draw", "n": 100, "alpha": 1e-06, "seed": 2507},
    {"type": "zipf_int", "name": "operator_no", "n": 240, "alpha": 1e-06, "seed": 2508},
    {"type": "zipf_int", "name": "shift_no", "n": 3, "alpha": 1e-06, "seed": 2509},
    {"type": "zipf_int", "name": "test_second", "n": 25200, "alpha": 1e-06, "seed": 2510}
]') g
), built AS (
    SELECT
        r.*,
        o.product_id,
        o.first_unit_id,
        element_at(array(1, 1, 2, 3, 1, 4, 2, 5, 1, 3, 6, 2, 1), r.order_id % 13 + 1) AS plant_id,
        o.order_date + element_at(o.milestone_days, 1)                                AS build_date,
        o.order_date + element_at(o.milestone_days, 2)                                AS ship_date,
        m.capacity_kw                                                                 AS kw,
        element_at(array(4.3, 4.5, 4.4, 4.1, 4.7, 5.0), (o.product_id - 1) / 8 + 1)   AS series_cop,
        k.country_code,
        k.design_outdoor_temp_c
    FROM {{zone_name}}.acme.countries k
    JOIN {{zone_name}}.acme.customers c ON c.country_code = k.country_code
    JOIN {{zone_name}}.acme.sales_orders o ON o.customer_id = c.customer_id
    JOIN {{zone_name}}.acme.product_catalog m ON m.product_id = o.product_id
    JOIN draws r ON r.order_id = o.order_id
), lots AS (
    SELECT
        u.*,
        p.country_code AS plant_country,
        p.production_lines,
        u.plant_id * 1000 + (u.build_date - DATE '2022-01-03') / 35                   AS lot
    FROM {{zone_name}}.acme.plants p
    JOIN built u ON u.plant_id = p.plant_id
), tested AS (
    SELECT
        l.*,
        CASE WHEN l.lot = 3024 THEN 1 ELSE 0 END                                      AS weak,
        ROUND(l.kw * 1000 * (1.0 + 0.03 * l.a), 0)                                    AS output_w,
        ROUND(l.series_cop + 0.12 * l.a + 0.08 * l.b - CASE WHEN l.lot = 3024 THEN 0.12 ELSE 0.0 END, 2) AS cop
    FROM lots l
)
SELECT
    unit_id,
    order_id,
    product_id,
    CAST(plant_id AS BIGINT)                                         AS plant_id,
    lot * 10000000 + unit_id                                         AS compressor_serial,
    310000000000 + unit_id * 3                                       AS fan_motor_serial,
    420000000000 + unit_id * 7                                       AS control_board_serial,
    530000000000 + unit_id * 2 + 1                                   AS evaporator_serial,
    540000000000 + unit_id * 2                                       AS condenser_serial,
    650000000000 + unit_id * 5                                       AS inverter_serial,
    760000000000 + unit_id * 4                                       AS expansion_valve_serial,
    870000000000 + unit_id * 3                                       AS water_pump_serial,
    1641168000 + (build_date - DATE '2022-01-03') * 86400 + 21600 + test_second AS test_started_epoch,
    CAST(ROUND(1500 + 120 * b, 0) AS INT)                            AS test_duration_s,
    CAST(6 + ROUND(2 * c, 0) AS INT)                                 AS compressor_starts,
    CAST(ROUND(3000 + 60 * kw + 150 * b, 0) AS INT)                  AS compressor_speed_rpm,
    CAST(ROUND(720 + 8 * kw + 25 * d, 0) AS INT)                     AS fan_speed_rpm,
    CAST(ROUND(output_w / 5.8 + 20 * e, 0) AS INT)                   AS water_flow_l_h,
    CAST(output_w AS INT)                                            AS heating_output_w,
    CAST(ROUND(output_w / cop, 0) AS INT)                            AS power_input_w,
    CAST(year(build_date) * 100 + month(build_date) AS INT)          AS firmware_build,
    CAST(ROUND(700 + 95 * kw + 12 * d, 0) AS INT)                    AS refrigerant_charge_g,
    CAST(ROUND(3 + 2 * e, 0) AS INT)                                 AS leak_rate_ppm,
    CAST(ROUND(48000 + 9000 * f, 0) AS INT)                          AS insulation_resistance_kohm,
    CAST(ROUND(62000 + 4100 * kw + 300 * c, 0) AS INT)               AS packed_weight_g,
    CAST(lot AS SMALLINT)                                            AS compressor_lot,
    CAST(unit_id - first_unit_id + 1 AS SMALLINT)                    AS order_position,
    CAST(CASE WHEN kw >= 10 THEN 400 ELSE 230 END + ROUND(4 * f, 0) AS SMALLINT) AS supply_voltage_v,
    CAST(ROUND(85 + 20 * a, 0) AS SMALLINT)                          AS earth_resistance_mohm,
    CAST(ROUND(310 + 45 * b, 0) AS SMALLINT)                         AS defrost_time_s,
    CAST(ROUND(7200 + 600 * c, 0) AS SMALLINT)                       AS standby_power_mw,
    CAST(operator_no AS SMALLINT)                                    AS operator_no,
    CAST((unit_id - 1) / 4 % 30000 + 1 AS SMALLINT)                  AS pallet_no,
    CAST(unit_id % production_lines + 1 AS TINYINT)                  AS production_line,
    CAST(shift_no AS TINYINT)                                        AS shift_no,
    CAST(unit_id % 12 + 1 AS TINYINT)                                AS test_bench_no,
    CAST(CASE WHEN first_pass_draw > 98 THEN 2 WHEN first_pass_draw > 94 THEN 1 ELSE 0 END AS TINYINT) AS rework_count,
    CAST(5 - ROUND(abs(d) * 1.4, 0) AS TINYINT)                      AS weld_grade,
    CAST(5 - ROUND(abs(e) * 1.2, 0) AS TINYINT)                      AS paint_grade,
    CAST(24 AS TINYINT)                                              AS torque_checks_passed,
    CAST(CASE WHEN first_pass_draw > 94 THEN 2 ELSE 1 END AS TINYINT) AS leak_tests_run,
    CAST(cop AS DOUBLE)                                              AS cop_tested,
    ROUND(35.0 + 0.4 * c, 1)                                         AS supply_temp_c,
    ROUND(30.0 + 0.4 * d, 1)                                         AS return_temp_c,
    ROUND(7.0 + 0.2 * e, 1)                                          AS source_temp_c,
    ROUND(4.5 + 0.8 * b, 1)                                          AS suction_temp_c,
    ROUND(68.0 + 3.5 * c - 4.0 * weak, 1)                            AS discharge_temp_c,
    ROUND(52.0 + 2.5 * f, 1)                                         AS oil_temp_c,
    CAST(design_outdoor_temp_c AS DOUBLE)                            AS design_outdoor_temp_c,
    CAST(ROUND(7.6 + 0.5 * b, 2) AS FLOAT)                           AS suction_pressure_bar,
    CAST(ROUND(25.4 + 0.9 * c + 0.6 * d - 3.2 * weak, 2) AS FLOAT)   AS discharge_pressure_bar,
    CAST(ROUND(3.2 + 0.3 * f, 2) AS FLOAT)                           AS oil_pressure_bar,
    CAST(ROUND(1.8 + 0.2 * e, 2) AS FLOAT)                           AS water_pressure_bar,
    CAST(ROUND(1.7 + 0.35 * d + 0.15 * a + 1.1 * weak, 2) AS FLOAT)  AS vibration_mm_s,
    CAST(ROUND(46.0 + 0.3 * kw + 1.5 * e + 1.2 * weak, 1) AS FLOAT)  AS sound_level_dba,
    CAST(ROUND(output_w / cop / CASE WHEN kw >= 10 THEN 690.0 ELSE 230.0 END, 2) AS FLOAT) AS run_current_a,
    CAST(ROUND(6.0 + 0.9 * a, 1) AS FLOAT)                           AS superheat_k,
    first_pass_draw <= 94                                            AS passed_first_time,
    plant_country <> country_code                                    AS is_export,
    build_date,
    ship_date
FROM tested;

-- --------------------------------------------------------------------------
-- service_cases (5,000,000 rows)
-- Cases grow with the number of units in the field and peak in January. Each case
-- belongs to a unit that had already been delivered when the case was opened, and
-- the customer and the model are read from that unit's order.
-- The hidden signal: every 95th case from 2,611,435 on belongs to one unit of
-- lot 3024, until two thirds of the lot have broken down once. The last third
-- (unit_id divisible by 3) never calls.
-- --------------------------------------------------------------------------

INSERT INTO {{zone_name}}.acme.service_cases
WITH draws AS (
    SELECT
        g.*,
        100.0 + 916.0 * sqrt((g.case_id - 0.5) / 5000000.0) AS trend_day
    FROM df_generate_table(5000000, '[
    {"type": "row_index", "name": "case_id", "start": 1},
    {"type": "exponential_distribution", "name": "unit_draw", "lambda": 1.0, "seed": 2601},
    {"type": "weighted_choice", "name": "category", "values": ["Fault", "Fault", "Fault", "Fault", "Fault", "Fault", "Fault", "Annual maintenance", "Annual maintenance", "Annual maintenance", "Annual maintenance", "Annual maintenance", "Annual maintenance", "Commissioning", "Commissioning", "Spare part order", "Spare part order", "Billing", "Billing", "Advice"], "seed": 2602},
    {"type": "weighted_choice", "name": "fault", "values": ["11", "11", "12", "12", "14", "14", "21", "21", "22", "22", "22", "23", "23", "23", "31", "31", "32", "41", "42", "51", "61", "61"], "seed": 2603},
    {"type": "weighted_choice", "name": "channel", "values": ["Phone", "Phone", "Phone", "Phone", "Service portal", "Service portal", "Service portal", "Email", "Email", "Chat"], "seed": 2604},
    {"type": "zipf_int", "name": "v1", "n": 8, "alpha": 1e-06, "seed": 2605},
    {"type": "zipf_int", "name": "v2", "n": 8, "alpha": 1e-06, "seed": 2606},
    {"type": "zipf_int", "name": "v3", "n": 8, "alpha": 1e-06, "seed": 2607},
    {"type": "zipf_int", "name": "v4", "n": 8, "alpha": 1e-06, "seed": 2608},
    {"type": "zipf_int", "name": "agent_no", "n": 60, "alpha": 1e-06, "seed": 2609}
]') g
), days AS (
    SELECT
        d.*,
        CAST(floor(d.trend_day + 16.6 * (sin(d.trend_day * 6.283185307179586 / 261.0 + 2.9009) - sin(100.0 * 6.283185307179586 / 261.0 + 2.9009))) AS BIGINT) AS open_day
    FROM draws d
), fleet AS (
    -- The order curve read backwards: how many units had surely been delivered 62 working days earlier.
    SELECT
        y.*,
        LEAST(CAST(floor(2000000.0 * (power(1.0 + (y.open_day - 62) / 732.0, 2) - 1.0) / 3.0) AS BIGINT), 2000000) AS units_in_field
    FROM days y
), breakdowns AS (
    SELECT unit_id, row_number() OVER (ORDER BY unit_id) AS breakdown_no
    FROM {{zone_name}}.acme.manufactured_units
    WHERE compressor_lot = 3024 AND unit_id % 3 <> 0
), assigned AS (
    SELECT
        f.*,
        COALESCE(b.unit_id, 1 + CAST(floor((1.0 - exp(0.0 - f.unit_draw)) * f.units_in_field) AS BIGINT)) AS unit_id,
        CASE WHEN b.unit_id IS NOT NULL THEN 'Fault' ELSE f.category END                                  AS drawn_category,
        CASE WHEN b.unit_id IS NOT NULL THEN 41 WHEN f.category = 'Fault' THEN CAST(f.fault AS INT) END   AS case_fault,
        DATE '2022-01-03' + CAST(f.open_day / 5 * 7 + f.open_day % 5 AS INT)                              AS opened_date
    FROM fleet f
    LEFT JOIN breakdowns b
        ON b.breakdown_no = CASE WHEN f.case_id >= 2611435 AND (f.case_id - 2611435) % 95 = 0 THEN (f.case_id - 2611435) / 95 + 1 END
), placed AS (
    -- New units are commissioned, the invoice is a question while it is being paid, and service comes once a year.
    SELECT
        a.*,
        u.order_id, u.ship_date, u.compressor_lot,
        CASE WHEN a.drawn_category = 'Annual maintenance' AND a.opened_date - u.ship_date <= 60  THEN 'Commissioning'
             WHEN a.drawn_category = 'Annual maintenance' AND a.opened_date - u.ship_date <= 270 THEN 'Advice'
             WHEN a.drawn_category = 'Commissioning' AND a.opened_date - u.ship_date > 60        THEN 'Annual maintenance'
             WHEN a.drawn_category = 'Billing' AND a.opened_date - u.ship_date > 300             THEN 'Spare part order'
             ELSE a.drawn_category END AS case_category
    FROM {{zone_name}}.acme.manufactured_units u
    JOIN assigned a ON a.unit_id = u.unit_id
), described AS (
    SELECT
        a.*,
        o.customer_id, o.product_id,
        c.contact_name, c.company_name, c.city,
        concat(m.series, ' ', CAST(m.capacity_kw AS STRING), ' kW') AS model,
        x.fault_name, x.symptom, x.likely_cause, x.recommended_action, x.severity,
        a.opened_date + CAST(CASE WHEN a.case_category = 'Fault' THEN 9 + a.case_id % 9 ELSE a.case_id % 4 END AS INT) AS done_date
    FROM {{zone_name}}.acme.customers c
    JOIN {{zone_name}}.acme.sales_orders o ON o.customer_id = c.customer_id
    JOIN {{zone_name}}.acme.product_catalog m ON m.product_id = o.product_id
    JOIN placed a ON a.order_id = o.order_id
    LEFT JOIN {{zone_name}}.acme.fault_codes x ON x.fault_code = a.case_fault
)
SELECT
    case_id,
    concat('SC-', CAST(year(opened_date) AS STRING), '-', lpad(CAST(case_id AS STRING), 8, '0')) AS case_number,
    unit_id,
    customer_id,
    product_id,
    CAST(case_fault AS INT)                                                 AS fault_code,
    opened_date,
    CASE WHEN done_date <= DATE '2025-12-31' THEN done_date END             AS closed_date,
    channel,
    case_category                                                           AS category,
    CASE WHEN case_category = 'Fault' THEN severity ELSE 'Low' END          AS priority,
    CASE WHEN done_date <= DATE '2025-12-31' THEN 'Closed' ELSE 'Open' END  AS status,
    CASE case_category
        WHEN 'Fault'              THEN concat('E', CAST(case_fault AS STRING), ' on ', model, ': ', lower(fault_name))
        WHEN 'Annual maintenance' THEN concat('Annual maintenance for ', model)
        WHEN 'Commissioning'      THEN concat('Commissioning of new ', model)
        WHEN 'Spare part order'   THEN concat('Spare part for ', model)
        WHEN 'Billing'            THEN concat('Question about the invoice for order ', CAST(order_id AS STRING))
        ELSE concat('Advice on settings for ', model)
    END                                                                     AS summary,
    CASE WHEN (case_id * 7 + 1) % 10 < 3 THEN NULL ELSE concat(
        contact_name, ' at ', company_name, ', ', city, ', contacts us about unit ', CAST(unit_id AS STRING), ' (', model, ', shipped ', CAST(ship_date AS STRING), '). ',
        CASE case_category
            WHEN 'Fault' THEN concat(symptom, ' ')
            WHEN 'Annual maintenance' THEN 'The yearly service is due and the owner wants a date. '
            WHEN 'Commissioning' THEN 'The unit is mounted and needs to be started and registered. '
            WHEN 'Spare part order' THEN 'A part is worn and the installer will replace it without a visit. '
            WHEN 'Billing' THEN concat('The instalment for order ', CAST(order_id AS STRING), ' does not match the delivery note. ')
            ELSE 'The house feels warm enough but the owner wants to lower the power use. ' END,
        CASE WHEN case_category = 'Fault' THEN element_at(array(
            'It started after the last cold night.',
            'There is an infant in the house and the owner asks for a quick answer.',
            'The neighbour has the same model without any trouble.',
            'A restart from the app helped for one day only.',
            'The customer has sent two photos of the type plate.',
            'The tenant is at home after four in the afternoon.',
            'This is the second time this season.',
            'The building has nine more units of the same model.'), v1)
        ELSE element_at(array(
            'An answer by email is fine.',
            'The customer can be reached before nine in the morning.',
            'There is no hurry.',
            'The question came up during a visit to another unit.',
            'The customer asks for an answer this week.',
            'The caretaker has the key to the boiler room.',
            'The customer has used the portal for the first time.',
            'Please copy the housing board on the answer.'), v1) END) END AS description,
    CASE WHEN (case_id * 7 + 4) % 10 < 3 OR done_date > DATE '2025-12-31' THEN NULL ELSE concat(
        CASE case_category
            WHEN 'Fault' THEN concat('Cause: ', likely_cause, ' ', recommended_action, ' ')
            WHEN 'Annual maintenance' THEN 'Service done: filter rinsed, pressures read, drain cleaned. '
            WHEN 'Commissioning' THEN 'Started, vented and registered. The owner has been shown the control panel. '
            WHEN 'Spare part order' THEN 'Part sent from the warehouse. The build week was checked against the type plate. '
            WHEN 'Billing' THEN 'The invoice was correct. The discount is shown on the first page. '
            ELSE 'Heating curve lowered by one step. The owner will report back after two weeks. ' END,
        CASE WHEN case_category = 'Fault' THEN element_at(array(
            'Tested for thirty minutes at full power.',
            'The customer confirmed by phone that the unit works again.',
            'Photos and readings are attached to the case.',
            'The log book has been updated.',
            'The unit has run without a fault since then.',
            'A follow-up call is planned in four weeks.',
            'The owner was advised to keep snow away from the unit.',
            'The old part has been sent back to the factory.'), v2)
        ELSE element_at(array(
            'The customer is satisfied.',
            'Confirmed by email.',
            'The log book has been updated.',
            'No further action is needed.',
            'A reminder is set for next year.',
            'The answer was also sent to the installer.',
            'The customer was shown where to find it in the portal.',
            'Closed after one call.'), v2) END) END AS resolution_notes,
    CASE WHEN (case_id * 7 + 6) % 10 < 3 THEN NULL ELSE concat(
        'Agent ', lpad(CAST(agent_no AS STRING), 3, '0'), ': ',
        element_at(array(
            'checked the warranty date before answering.',
            'customer had the type plate at hand.',
            'asked for the readings of the last two weeks.',
            'explained the waiting time, accepted by the customer.',
            'offered a portable heater, declined.',
            'linked this case to an earlier one on the same order.',
            'translation was needed for the call.',
            'passed on to the technical team for a second look.'), v3),
        ' Compressor lot ', CAST(compressor_lot AS STRING), '.') END AS internal_comment,
    CASE WHEN (case_id * 7 + 9) % 10 < 3 OR done_date > DATE '2025-12-31' THEN NULL
         WHEN case_category = 'Fault' THEN element_at(array(
            '5/5. Quick answer and good advice.',
            '5/5. The house was warm again the same evening.',
            '4/5. Good help, but I had to wait on the phone.',
            '4/5. Everything was explained clearly.',
            '3/5. It took two calls before anyone understood the problem.',
            '3/5. Solved, but I never got the date confirmed.',
            '2/5. Too many days without proper heating.',
            '1/5. I had to explain the same thing to three people.'), v4)
         ELSE element_at(array(
            '5/5. Got the answer within the hour.',
            '5/5. Friendly and to the point.',
            '4/5. Good help, but I had to wait on the phone.',
            '4/5. Clear answer.',
            '4/5. The portal was easy to use.',
            '3/5. I had to send the same form twice.',
            '3/5. Fine in the end, but slow.',
            '2/5. I was transferred three times.'), v4) END AS customer_feedback
FROM described;

-- --------------------------------------------------------------------------
-- case_visit_reports (5,000,000 rows, one per case)
-- Most cases are solved by phone, and then all visit columns are NULL. One fault
-- in seven needs a technician on site, and so does every breakdown in lot 3024.
-- The part that was replaced is the catalogue article for the unit's own model
-- and build week. Work within 24 months of shipping is a warranty claim.
-- --------------------------------------------------------------------------

INSERT INTO {{zone_name}}.acme.case_visit_reports
WITH visits AS (
    SELECT
        c.case_id, c.fault_code, c.unit_id, c.opened_date,
        u.compressor_lot, u.cop_tested, u.ship_date, u.discharge_pressure_bar,
        f.fault_name, f.recommended_action,
        c.opened_date + CAST(2 + c.case_id % 6 AS INT)                       AS visit_date,
        48 + c.product_id + 48 * (f.part_group - 2) + 576 * ((u.build_date - DATE '1991-09-30') / 7) AS part_id,
        45 + (c.case_id * 7919) % 166                                        AS minutes_on_site,
        8 + (c.case_id * 1009) % 180                                         AS travel_km,
        480 + (c.case_id * 101) % 480                                        AS start_minute,
        1 + (c.case_id * 7907) % 600                                         AS technician_id
    FROM {{zone_name}}.acme.service_cases c
    JOIN {{zone_name}}.acme.manufactured_units u ON u.unit_id = c.unit_id
    JOIN {{zone_name}}.acme.fault_codes f ON f.fault_code = c.fault_code
    WHERE (c.case_id % 7 = 3 OR (c.fault_code = 41 AND u.compressor_lot = 3024))
      AND c.opened_date + CAST(2 + c.case_id % 6 AS INT) <= DATE '2025-12-31'
), priced AS (
    SELECT
        v.*,
        p.list_price_usd                                                     AS parts_cost,
        CAST(v.minutes_on_site * 1.45 AS DECIMAL(18,4))                      AS labour_cost,
        CAST(v.travel_km * 0.62 AS DECIMAL(18,4))                            AS travel_cost,
        (v.visit_date - v.ship_date) <= 730 OR v.compressor_lot = 3024       AS under_warranty
    FROM visits v
    JOIN {{zone_name}}.acme.product_catalog p ON p.product_id = v.part_id
)
SELECT
    c.case_id,
    v.technician_id,
    700000000 + v.case_id                                                    AS visit_order_no,
    (v.visit_date - v.ship_date) * 14500 + v.case_id % 14000                 AS energy_meter_wh,
    (v.visit_date - v.ship_date) * 31000 + v.case_id % 30000                 AS compressor_runtime_s,
    v.part_id                                                                AS replaced_product_id,
    v.fault_code                                                             AS fault_code_found,
    CAST(1 + v.case_id % 40 AS INT)                                          AS error_count,
    CAST(6 + v.case_id % 50 AS INT)                                          AS starts_last_24h,
    CAST(v.travel_km AS INT)                                                 AS travel_km,
    CAST(v.minutes_on_site AS INT)                                           AS minutes_on_site,
    concat(element_at(array('Anna','Marek','Lars','Sofia','Pierre','Giulia','Jan','Emre','Katrin','Tom','Elin','Mateusz'), v.technician_id % 12 + 1), ' ',
           element_at(array('Berg','Novak','Keller','Rossi','Dubois','Visser','Larsen','Kaya','Virtanen','Walker'), v.technician_id % 10 + 1)) AS technician_name,
    concat('Confirmed E', CAST(v.fault_code AS STRING), ' (', lower(v.fault_name), '). Factory test value was ', CAST(CAST(v.cop_tested AS DECIMAL(4,2)) AS STRING), ' COP.') AS findings,
    v.recommended_action                                                     AS action_taken,
    element_at(array('Key at the neighbour.','Call 30 minutes before arrival.','Outdoor unit on the roof, bring a ladder.','Dog in the garden.','Parking behind the building.'), v.case_id % 5 + 1) AS site_access_note,
    element_at(array('Glad that it was solved in one visit.','Asked how to read the energy use.','Wanted to know if more units are affected.','Not happy with the waiting time.'), v.case_id % 4 + 1) AS customer_remark,
    CAST(24 + v.case_id % 9 AS DOUBLE)                                       AS supply_temp_before_c,
    CAST(38 + v.case_id % 8 AS DOUBLE)                                       AS supply_temp_after_c,
    CASE WHEN v.fault_code = 41 THEN ROUND(14.0 + (v.case_id % 30) / 10.0, 1) ELSE ROUND(CAST(v.discharge_pressure_bar AS DOUBLE), 1) END AS discharge_pressure_before_bar,
    ROUND(24.5 + (v.case_id % 18) / 10.0, 1)                                 AS discharge_pressure_after_bar,
    ROUND(v.cop_tested * 0.97, 2)                                            AS cop_after,
    v.labour_cost                                                            AS labour_cost_usd,
    CAST(v.parts_cost AS DECIMAL(18,4))                                      AS parts_cost_usd,
    v.travel_cost                                                            AS travel_cost_usd,
    CASE WHEN v.case_id IS NULL THEN NULL
         WHEN v.under_warranty THEN CAST(v.labour_cost + v.parts_cost + v.travel_cost AS DECIMAL(18,4))
         ELSE CAST(0 AS DECIMAL(18,4)) END                                   AS warranty_claim_usd,
    v.visit_date,
    v.opened_date + 1                                                        AS parts_ordered_date,
    v.visit_date + 28                                                        AS follow_up_date,
    make_timestamp(CAST(year(v.visit_date) AS INT), CAST(month(v.visit_date) AS INT), CAST(day(v.visit_date) AS INT),
                   CAST(v.start_minute / 60 AS INT), CAST(v.start_minute % 60 AS INT), CAST(0 AS DOUBLE)) AS arrived_at,
    make_timestamp(CAST(year(v.visit_date) AS INT), CAST(month(v.visit_date) AS INT), CAST(day(v.visit_date) AS INT),
                   CAST((v.start_minute + v.minutes_on_site) / 60 AS INT), CAST((v.start_minute + v.minutes_on_site) % 60 AS INT), CAST(0 AS DOUBLE)) AS left_at,
    v.under_warranty                                                         AS is_warranty_claim
FROM {{zone_name}}.acme.service_cases c
LEFT JOIN priced v ON v.case_id = c.case_id;

-- --------------------------------------------------------------------------
-- telemetry_readings (100,000,000 rows: 2,000,000 units, 50 weeks)
-- One reading per unit and week from Monday 2025-01-06. The outdoor temperature
-- follows the season and the climate of the country, and the efficiency (COP)
-- follows the outdoor temperature and the unit's own factory test. Units of lot
-- 3024 lose 22% from the second week on, until the day their compressor is
-- replaced. Fault code 0 means normal operation.
-- --------------------------------------------------------------------------

INSERT INTO {{zone_name}}.acme.telemetry_readings
WITH repairs AS (
    SELECT c.unit_id, MIN(v.visit_date) AS repaired_on
    FROM {{zone_name}}.acme.case_visit_reports v
    JOIN {{zone_name}}.acme.service_cases c ON c.case_id = v.case_id
    WHERE v.fault_code_found = 41
    GROUP BY c.unit_id
), fleet AS (
    SELECT
        u.unit_id, u.cop_tested, u.heating_output_w, u.design_outdoor_temp_c AS design_c,
        u.compressor_lot = 3024                              AS weak,
        COALESCE(r.repaired_on, DATE '2099-12-31')           AS repaired_on
    FROM {{zone_name}}.acme.manufactured_units u
    LEFT JOIN repairs r ON r.unit_id = u.unit_id
), weather AS (
    SELECT
        g.reading_id,
        f.unit_id, f.cop_tested, f.heating_output_w, f.design_c,
        DATE '2025-01-06' + CAST((g.reading_id - 1) / 2000000 * 7 AS INT) AS reading_date,
        f.weak AND (g.reading_id - 1) / 2000000 >= 1
               AND DATE '2025-01-06' + CAST((g.reading_id - 1) / 2000000 * 7 AS INT) <= f.repaired_on AS degraded,
        g.fault_draw,
        (g.n2 - 501) / 500.0 AS noise,
        ROUND(17.0 + 0.55 * f.design_c - 10.5 * cos(6.283185307179586 * ((g.reading_id - 1) / 2000000 - 2) / 52.18)
              + 3.2 * ((g.n1 - 501) / 500.0)
              - CASE WHEN (g.reading_id - 1) / 2000000 BETWEEN 1 AND 5 THEN 3.0 ELSE 0.0 END, 1) AS outdoor_c
    FROM fleet f
    JOIN df_generate_table(100000000, '[
    {"type": "row_index", "name": "reading_id", "start": 1},
    {"type": "zipf_int", "name": "n1", "n": 1001, "alpha": 1e-06, "seed": 2701},
    {"type": "zipf_int", "name": "n2", "n": 1001, "alpha": 1e-06, "seed": 2702},
    {"type": "zipf_int", "name": "fault_draw", "n": 1000, "alpha": 1e-06, "seed": 2703}
]') g
        ON (g.reading_id - 1) % 2000000 + 1 = f.unit_id
), performance AS (
    SELECT
        w.*,
        ROUND(LEAST(GREATEST(w.cop_tested + 0.055 * (w.outdoor_c - 7.0), 1.6), 6.5)
              * CASE WHEN w.degraded THEN 0.78 ELSE 1.0 END * (1.0 + 0.03 * w.noise), 2) AS cop_now
    FROM weather w
)
SELECT
    reading_id,
    unit_id,
    CAST(year(reading_date) * 10000 + month(reading_date) * 100 + day(reading_date) AS BIGINT) AS reading_date_key,
    CAST(CASE WHEN degraded AND fault_draw <= 450 THEN 41
              WHEN fault_draw > 996 THEN element_at(array(11, 12, 14, 21, 22, 23, 31, 32, 42, 51, 61), reading_id % 11 + 1)
              ELSE 0 END AS BIGINT)                                                            AS fault_code,
    outdoor_c                                                                                  AS outdoor_temp_c,
    ROUND(LEAST(GREATEST(36.0 + 0.45 * (15.0 - outdoor_c), 30.0), 58.0), 1)                    AS supply_temp_c,
    ROUND(heating_output_w / 1000.0 * LEAST(GREATEST((18.0 - outdoor_c) / (18.0 - design_c), 0.04), 1.0) / cop_now, 3) AS power_kw,
    cop_now                                                                                    AS cop
FROM performance;

-- --------------------------------------------------------------------------
-- knowledge_articles (100,000 rows)
-- Service bulletins: every model and fault code has its own series. The abstract
-- tells what was seen in the field, the body is the repair guide in markdown, the
-- metadata is the parameter set of the controller as JSON, and the last cell is
-- the legal text. The sections start at a different place in each article.
-- --------------------------------------------------------------------------

INSERT INTO {{zone_name}}.acme.knowledge_articles
WITH checks(n, heading, txt) AS (VALUES
    (1, 'Make the unit safe', 'Switch the unit off at the control panel and wait until the fan has stopped. Open the main isolator and lock it. Measure between all phases and earth to confirm that the unit is dead. The frequency converter keeps a charge, so wait at least five minutes before you open the electrical box. Tell the customer that the house will cool slowly while the work is going on, and place portable heaters if there are infants or elderly people at home.'),
    (2, 'Read the controller log', 'Connect the service tool and save the controller log before you change anything. The log holds the last 5,000 readings of supply temperature, return temperature and power. Look for the first reading that differs from the same weather the week before. A slow change points to wear or a leak, and a sudden change points to a broken part or a setting that somebody has changed. Attach the log to the service case so that the factory can compare it with other units.'),
    (3, 'Check the air flow', 'Remove leaves, snow and loose objects within one metre of the outdoor unit. Turn the fan by hand and listen for scraping. Check that the blades are whole and that the grille is not bent towards them. Measure the air temperature on both sides of the coil after ten minutes at full speed. A drop of less than three degrees means that too much air passes, and a drop of more than nine degrees means that the coil is dirty or the fan is too slow.'),
    (4, 'Check the water flow', 'Read the water flow in the service menu and compare it with the plate on the unit. Open all radiator valves fully before you measure. Bleed the highest radiator until water comes without air. If the flow is still low, close the shut-off valves and clean the strainer. A heating circuit from before 1990 often holds sludge, and it should be flushed before a new circulation pump is fitted, because the old dirt will wear out the new pump within one season.'),
    (5, 'Check the pressures', 'Connect the gauges and let the unit run for fifteen minutes before you read them. At seven degrees outdoors the discharge pressure should be between 20 and 30 bar and the suction pressure between 6 and 9 bar. Write down the outdoor temperature together with the pressures, since the numbers mean nothing without it. A discharge pressure that is low while the compressor runs at full speed points to internal leakage in the compressor, also when the refrigerant charge is correct.'),
    (6, 'Check the refrigerant charge', 'Compare the superheat and the subcooling with the table in the installation manual. High superheat together with low subcooling means that refrigerant is missing. Search for the leak with an electronic detector before you add anything, and start at the brazed joints and the service valves. Never top up a unit that leaks. Weigh the refrigerant in and out, write both weights in the log book and hand used refrigerant to an approved collection point.'),
    (7, 'Check the electrical supply', 'Measure the supply voltage with the compressor at full load. It must stay within ten percent of the rated value. Tighten the terminals with a torque screwdriver and look for discoloured insulation. Measure the insulation resistance of the compressor windings to earth with the supply disconnected. If the fuse trips at start, measure the start current with a clamp meter before you replace parts, because an undersized fuse gives exactly the same symptom as a worn motor.'),
    (8, 'Check the sensors', 'Place a reference thermometer next to each sensor and compare the readings after five minutes. Replace a sensor that differs by more than one degree. Press the sensor fully into its pocket, use heat paste and fasten the cable so that it cannot pull the sensor out. Water in the outdoor sensor is the most common error in the first winter. Seal the cable entry from below, never from above, so that water that gets in can also get out.'),
    (9, 'Check the defrost function', 'Start a manual defrost from the service menu. The four-way valve should click within ten seconds and the suction pipe should become hot within one minute. Ice on the coil should be gone after six minutes at the most. Check that the melt water can run away and does not freeze in the drip tray. More than one defrost each hour in dry weather means that the valve does not switch fully or that the coil sensor sits in the wrong place.'),
    (10, 'Check the filter', 'Close the two valves at the filter and open the cover slowly. Hold a tray under it. Rinse the mesh from the outside in and wipe the magnet clean. Black sludge is magnetite from steel pipes, and brown sludge is rust, which means that fresh oxygen is getting into the circuit. Find the reason before you close the cover. Replace the mesh if it has been torn or if it cannot be rinsed clean, and write the date on the label.'),
    (11, 'Check the hot water tank', 'Measure the temperature at the top of the tank and compare it with the display. Feel the coil connections: the inlet should be clearly hotter than the outlet. In areas with hard water the coil collects scale, and two millimetres of scale halve the heat transfer. Check the anode at the same time and replace it when less than half remains. Set the hygiene cycle to sixty degrees once a week, and make sure that the mixing valve protects against scalding.'),
    (12, 'Check the heating curve', 'Ask the customer which rooms are too cold and at what time of day. Compare the heating curve with the type of heating: floor heating needs a flat curve and old radiators need a steep one. Change one step at a time and wait two days between the changes. A curve that is too high does not harm the unit, but each extra degree of supply temperature costs the customer about two and a half percent more electricity through the whole winter.'),
    (13, 'Check the noise and vibration', 'Put your hand on the casing near the compressor and compare with a unit that you know is healthy. Read the vibration value in the service menu. Up to 3.5 millimetres per second is allowed, but a value above 2.8 on a unit that is less than two years old should be reported to the factory together with the compressor serial number. Check that the rubber feet are in place and that no pipe touches the wall, since a pipe will carry the sound into the house.'),
    (14, 'Replace the part', 'Use original parts and check that the part fits the build week that is printed on the type plate. Parts from another build week may look identical and still have a different connection. Photograph the old part in place before you remove it. Fit new gaskets each time. Scan the code on the new part with the service tool, since the factory needs the new serial number to follow the unit, and send the old part back when the case is marked for return.'),
    (15, 'Test the repair', 'Let the unit run for thirty minutes at full power. Read the pressures, the temperatures and the power again, and compare them with the values from before the repair. The efficiency should be at least 90 percent of the value in the factory test record. Clear the fault in the controller and check that it does not come back. Do not leave the site while the unit is still in start-up mode, because most returning faults appear within the first half hour.'),
    (16, 'Close the case', 'Write in the case what you measured before and after, which part you replaced and why it had failed. Ask the customer to look at the control panel with you, and explain what you have done in plain words. Show how to read the daily energy use. If the unit belongs to a production lot that the factory is following, mark the case for follow-up so that the customer is contacted again after four weeks, also when everything seems to work.')
), observations(n, txt) AS (VALUES
    (1, 'The first reports came from installers who looked after several units on the same street. They noticed that one unit used far more electricity than its neighbours although the houses were built in the same year and had the same heating system. The difference was small in the autumn and grew quickly once the outdoor temperature fell below minus five degrees. None of the units had reported a fault code at that point, so the customers had no reason to call.'),
    (2, 'We compared two hundred field units with their factory test records. All of them had passed the test. The units that later failed were not outside the limits, but they were closer to the edge than the rest, and they were close on the same two measurements. One measurement near the limit is normal and happens in every batch. Two measurements near the limit on the same unit should have been noticed, and the test report has since been changed to show it.'),
    (3, 'Customers describe the problem in very different words. Some say that the house is cold, others that the pump is loud, and many only that the electricity bill is too high. In the case list this looks like three separate problems. Once the cases are grouped by fault code and by production lot they turn out to be one. Support staff should therefore always ask for the number on the type plate, also when the question seems to be about the invoice.'),
    (4, 'The outdoor temperature explains most of the variation between countries. A unit in a mild coastal climate can run for years with a weak part, since it is almost never asked for full power. The same unit in an inland valley is found out during the first cold week. When failure rates are compared between countries they must therefore be compared at the same outdoor temperature, otherwise the coldest market will always appear to have the worst quality.'),
    (5, 'A remote reading can show the fault before the customer feels it. The efficiency falls first, then the running time goes up, and only after that does the indoor temperature drop. In the units that we followed there were on average three weeks between the first sign in the readings and the first call from the customer. Those three weeks are enough to order a part and plan a visit in normal working hours instead of an emergency visit at the weekend.'),
    (6, 'Replacing the part solved the problem in all units where the rest of the circuit was clean. In a few units the same fault came back within a month. Each time there were metal particles left in the oil from the first failure. The instruction now says that the filter drier must always be replaced together with the part, and that the circuit must be flushed if the oil is darker than the reference card. No unit that was repaired in this way has failed again.'),
    (7, 'The cost of one visit is much higher than the cost of the part. Travel and labour make up more than half of the total, and a second visit doubles it. It therefore pays to send the right part the first time. The build week on the type plate decides which part fits. A technician who has the unit number can look up the part before leaving the workshop, and the share of repairs that were finished in one visit rose clearly when this became a routine.'),
    (8, 'Some owners never report anything. They assume that a high bill is normal in a cold winter, or they rent the house and do not see the bill at all. Units like these do not appear in the case statistics, so the true number of affected units is always higher than the number of cases. The only way to find them is to compare the production list with the readings from the field and then to call the owner before the next heating season starts.'),
    (9, 'Housing associations are the first to see a pattern, because they own many units that were delivered at the same time. One of them sent us a simple spreadsheet with the daily energy use of forty units. Six of the units stood out at once, and all six had been built within two weeks of each other. This spreadsheet was the reason why the factory started to look at the production lots, and it shows how valuable it is to listen to large customers.'),
    (10, 'Installers sometimes try to solve the problem by raising the heating curve. The house becomes warm again for a while and the customer is satisfied, but the unit now works even harder and the part wears out faster. In the readings this is visible as a sudden step in the supply temperature without any change in the weather. If you see such a step, ask who has been at the site, and set the curve back before you start to look for the real reason.'),
    (11, 'A noisy unit is not always a broken unit. In one third of the noise cases the reason was the mounting: a missing rubber foot, a pipe against the wall or a loose cover. These are solved in ten minutes without parts. A grinding sound that follows the speed of the compressor is different and should be taken seriously. Record the sound with a telephone and attach the file to the case, since our specialists can often name the part from the recording alone.'),
    (12, 'Water quality plays a larger role than most people believe. In districts with hard water the heat exchanger loses a tenth of its capacity within three years if the water is not treated. The fault code is the same as for a worn part, and many good parts have been replaced for no reason. Measure the hardness with a test strip before you order anything. The strip costs almost nothing and gives the answer in one minute, and the result belongs in the case.'),
    (13, 'Software updates changed the picture twice. After the first update the controller reported the fault earlier, and the number of cases rose although the units were not worse than before. After the second update the units protected themselves by lowering the power, and the number of cases fell although nothing had been repaired. When trends are compared over several years, the firmware build should therefore be shown next to the number of cases.'),
    (14, 'The spare part stock was planned from the failure rate of earlier years. When one lot failed, the stock for that model was empty after eight days while other warehouses held parts that fitted other build weeks. The planning now uses the number of units in the field for each build week. It is a simple change, but it means that production data, sales data and service data have to be read together instead of in three separate systems.'),
    (15, 'Clear information to the customer reduced the number of follow-up calls by more than half. The message said what was wrong, which units were affected, what it would cost and when the technician would come. It was sent in the language of the customer. Customers who got this message gave better scores than customers who had never had a fault at all. Silence, on the other hand, led to posts in the community forum, where other owners started to guess.'),
    (16, 'The lesson for production is to look at measurements over time and not only at pass or fail. A limit tells you whether one unit can be shipped. It does not tell you that the average of a whole week has moved. The test station now draws a line for each compressor lot and stops when three lots in a row lie on the same side of the long-term average. With this rule the weak lot would have been stopped on the second day of production.')
), clauses(n, txt) AS (VALUES
    (1, 'Who this document is for. This service bulletin is written for trained heating technicians who hold the national certificate for work on refrigerant circuits. Owners of a heat pump may read it, but they may not carry out the work that it describes. Opening the refrigerant circuit or the electrical box without the right certificate is against the law in most countries and ends the manufacturer warranty.'),
    (2, 'Safety first. Work on live electrical parts can kill. Refrigerant under pressure can cause frostbite and blindness, and it can displace the air in a closed room. Wear gloves and eye protection, open the windows and keep other people away. Stop the work if you are in doubt, and call the technical support line before you continue. No repair is so urgent that it justifies a risk to a person.'),
    (3, 'Warranty. The manufacturer warranty covers material and production faults for twenty-four months from the date of delivery. It covers the part, the labour and the travel. It does not cover normal wear, frost damage in a unit without power, or faults that are caused by water that does not meet the requirements in the installation manual. A repair under warranty does not extend the original warranty period.'),
    (4, 'Extended campaign. When the factory has confirmed a fault in a production lot, all units from that lot are repaired free of charge, also after the normal warranty has ended. The campaign follows the unit and not the owner, so it stays valid if the house has been sold. The unit number on the type plate decides whether a unit belongs to the campaign. A technician can check the number in the service portal.'),
    (5, 'Spare parts. Only original spare parts may be used for a repair under warranty. Each part is made for a range of build weeks. The number on the part must be registered in the service case, since the factory uses it to follow the quality of the parts over time. Parts that are marked for return must be sent back within fourteen days in the box in which the new part was delivered.'),
    (6, 'Refrigerant. Anyone who handles refrigerant must keep a record of the amounts that are added and removed. The record must be kept for five years and shown to the authorities on request. Used refrigerant must never be released into the air. Hand it in at an approved collection point and keep the receipt together with the service case. A unit that has lost refrigerant must be checked again within one month.'),
    (7, 'Personal data. The service case holds the name, address and telephone number of the customer. Use them only to carry out the visit. Photographs must not show people, letters or other private things. Readings from the unit show when people are at home, so they are treated as personal data too. They are kept for as long as the unit is in use, and the owner may ask for a copy at any time.'),
    (8, 'Measured values. All limits in this bulletin apply to units with the original firmware at sea level. Above one thousand metres the pressures are lower, and the table in the installation manual must be used instead. Measuring instruments must have been calibrated within the last twelve months. Values that were read with a telephone app or with an instrument that has not been calibrated cannot be used in a warranty claim.'),
    (9, 'Liability. The manufacturer is responsible for damage that is caused by a fault in the product, as laid down in the product liability law of the country where the unit was sold. The manufacturer is not responsible for damage that is caused by work that was not carried out as this bulletin describes, or by parts that were not supplied by the manufacturer. Nothing in this text limits the rights that a consumer has by law.'),
    (10, 'Environment. A heat pump contains copper, steel, electronics and oil that can be used again. At the end of its life the unit must be taken to a recycling centre for electrical equipment. The refrigerant and the oil must be removed first by a certified technician. The customer must not be charged by the recycling centre. The packing material is made of cardboard and wood and can be sorted as normal household waste.'),
    (11, 'Noise rules. In many towns there is a limit for the sound level at the border to the neighbour, and it is often lower at night. Check the local rule before a unit is moved or replaced by a larger one. The sound level in the data sheet is measured at a distance of one metre. At five metres it is about fourteen decibels lower, provided that there is no wall close to the unit that reflects the sound.'),
    (12, 'Insurance. Damage that is caused by water from the heating circuit is normally covered by the house insurance of the owner and not by the warranty of the unit. Take photographs and stop the leak before you do anything else. Ask the owner to contact the insurance company on the same day. The service case can be shared with the insurance company when the owner has given permission in writing.'),
    (13, 'Language. This bulletin is published in English. Translations are provided to help the reader. If a translation differs from the English text, the English text applies. Product names and part names are translated in the product catalogue, where they can be found in forty languages. Please report an unclear translation to the documentation department, since a misunderstood instruction is a safety risk.'),
    (14, 'Changes. The manufacturer may change this bulletin when new knowledge becomes available. The newest version is always the one in the knowledge base. Printed copies are not updated. Check the date of publication before you start the work. An older version must not be used, also when it is stored on the computer of the technician, because limits and part numbers may have been corrected since it was saved.'),
    (15, 'Contact. Technical support for certified technicians is open on weekdays from seven to seventeen and at weekends from November to March. Have the unit number, the fault code and the pressures at hand when you call. Questions from owners are answered by the customer service in each country. Emergencies that concern gas, fire or electric shock must always be reported to the public emergency number first.'),
    (16, 'Copyright. The text and the drawings in this bulletin belong to ACME Corporation. Certified partners may copy the bulletin for use in their own company. It may not be sold or published on other web pages. The names of the product series are trademarks. All companies, people and cases in this bulletin are invented and were generated for demonstration purposes, and any likeness to real companies or people is a coincidence.')
), legal AS (
    SELECT string_agg(concat(CAST(n AS STRING), '. ', txt), ' ' ORDER BY n) AS legal_text FROM clauses
), parameter_sets AS (
    SELECT
        m.product_id,
        string_agg(concat('{"id":"P', lpad(CAST(s.n AS STRING), 3, '0'), '","name":"',
            element_at(array('supply_max_c','supply_min_c','curve_slope','curve_offset','defrost_start_c','defrost_stop_c','pump_speed_pct','fan_speed_pct'), (s.n - 1) % 8 + 1),
            '","zone":', CAST((s.n - 1) / 8 + 1 AS STRING), ',"default":', CAST(20 + (s.n * 7 + m.product_id) % 40 AS STRING), ',"max":', CAST(65 + s.n % 10 AS STRING), '}'), ',' ORDER BY s.n) AS parameters
    FROM {{zone_name}}.acme.product_catalog m
    CROSS JOIN generate_series(1, 88) AS s(n)
    WHERE m.product_id <= 48
    GROUP BY m.product_id
), articles AS (
    SELECT
        g.article_id,
        (g.article_id * 11) % 48 + 1                                                                         AS product_id,
        element_at(array(11, 12, 14, 21, 22, 23, 31, 32, 41, 42, 51, 61), g.article_id / 48 % 12 + 1)        AS fault_code,
        g.first_section,
        DATE '2022-02-07' + CAST((g.article_id - 1) * 1400 / 100000 AS INT)                                  AS published_date
    FROM df_generate_table(100000, '[
    {"type": "row_index", "name": "article_id", "start": 1},
    {"type": "zipf_int", "name": "first_section", "n": 16, "alpha": 1e-06, "seed": 2801}
]') g
), bodies AS (
    -- The sections can start at 16 places, so there are only 16 long texts to put together.
    SELECT
        r.first_section,
        string_agg(concat(chr(10), chr(10), '## ', CAST(s.n AS STRING), '. ', c.heading, chr(10), chr(10), c.txt), '' ORDER BY s.n) AS body,
        string_agg(concat(' ', o.txt), '' ORDER BY s.n)                                                                            AS abstract
    FROM generate_series(1, 16) AS r(first_section)
    CROSS JOIN generate_series(1, 16) AS s(n)
    JOIN checks c ON c.n = (r.first_section + s.n) % 16 + 1
    JOIN observations o ON o.n = (r.first_section + s.n) % 16 + 1
    GROUP BY r.first_section
)
SELECT
    a.article_id,
    a.product_id,
    CAST(a.fault_code AS INT)                                                                                AS fault_code,
    concat('SB-', lpad(CAST(a.article_id AS STRING), 6, '0'), ' E', CAST(a.fault_code AS STRING), ' ', f.fault_name, ': ', m.series, ' ', CAST(m.capacity_kw AS STRING), ' kW') AS title,
    a.published_date,
    concat(m.series, ' ', CAST(m.capacity_kw AS STRING), ' kW, E', CAST(a.fault_code AS STRING), ' ', lower(f.fault_name), '. ', f.symptom, ' ', f.likely_cause, b.abstract) AS abstract_text,
    concat('# E', CAST(a.fault_code AS STRING), ' ', f.fault_name, chr(10), chr(10), 'Model: ', m.series, ' ', CAST(m.capacity_kw AS STRING), ' kW. Part: ', f.component, '. ', f.recommended_action, b.body) AS body_markdown,
    concat('{"article":', CAST(a.article_id AS STRING), ',"model":"', m.series, ' ', CAST(m.capacity_kw AS STRING), ' kW","fault_code":', CAST(a.fault_code AS STRING), ',"parameters":[', p.parameters, ']}') AS metadata_blob,
    l.legal_text                                                                                             AS legal_disclaimer
FROM articles a
JOIN bodies b ON b.first_section = a.first_section
JOIN {{zone_name}}.acme.fault_codes f ON f.fault_code = a.fault_code
JOIN {{zone_name}}.acme.product_catalog m ON m.product_id = a.product_id
JOIN parameter_sets p ON p.product_id = a.product_id
CROSS JOIN legal l;

-- --------------------------------------------------------------------------
-- document_archive (50,000 rows)
-- Every tenth order has its delivery note on file. The thumbnail is a real PNG,
-- the preview is a one-page PDF that opens in any reader and lists the serial
-- numbers of the order, and the attachment is the commissioning log as CSV, from
-- 256 bytes to 32 KB (one line of 32 bytes per reading).
-- --------------------------------------------------------------------------

INSERT INTO {{zone_name}}.acme.document_archive
WITH thumbnails(n, png) AS (VALUES
    (0, x'89504e470d0a1a0a0000000d494844520000003c000000540203000000a335bcd60000000c504c5445ffffff0e749094a3b8cbd5e128927dfa000000e84944415478dac594314a04411045ffb408322c8c473094be441f4113170553cf61b3e15cc20193e11b998951c39a6dbe18c91ea1179745a19d6f2488984c2de2cf8ae255d5af8202765385b3efe19dfb91ffef78bc1f020086f3bfa9ff4bbfe7632cafb1f938b96f2a437dcefa46899d6754b2f06d174a5050a9c9d17c05e22a6333c162856534f05a3fae8ede0e06876d1ba7e3e7570eaac9e0d99bee43324873a9f868e1fb9a8e41497b4ab0eceffdf2f501db9ba782f5a1851f66f1a260f1e280a9c57fcd2e24b2f79def0cbc943de9d8b291697ffe56d9b3917290c1ff97f64f2dff67577d02666e622c82d80aed0000000049454e44ae426082'),
    (1, x'89504e470d0a1a0a0000000d494844520000003c000000540203000000a335bcd60000000c504c5445ffffffbe123c94a3b8cbd5e1f679ad41000000ef4944415478dac554314a044110acd9bd0399445f20c623f801837d8297b86c606a6e6a3668e6072e5d30695ab8370cf781cb0eccee03c25e7228cc4d1909a2d1f621565634d55dd50d0d1c0687ebeff4a5fa51ff6f3e3e8f02004af737fd7f439f997ddf90ab15f3e8fe0e8a526da677fb053a413bde1f99c9a0e2550cf91cf4fd68f714d149992767d80f93d6cccdd070a9bd613e81f3dbcb743a4f930c377ebef664f61a827a15837fd59a891c5482c13f400ee191cc41a4194cf9b75709b5a054ade57edc1eef2fe23a948788d672ffcd1962c4ebfd02a5b3e8771eeb808f1b9cbc4d0cfa2f4c6796ff73283e01fb416113489ecd490000000049454e44ae426082'),
    (2, x'89504e470d0a1a0a0000000d494844520000003c000000540203000000a335bcd60000000c504c5445ffffff15803d94a3b8cbd5e15b5a0948000000e04944415478dac554b14a4341109c7b41904b71bf607d3f71f9041b25b5df91e2193fc04aecf461756cc06fb8de3e902eb5d56120a4d8dc5809a2d5db204e372c33b3b3c502a7c1e1ea3b5d753fe6ffcdc7f71100409bff8dff6f903571f72139b15afcd5df51bdc8842c16bd487c91214acc5efad17a07415bf6edb14c075c5bf2a9a926552fe2251bf3378ab7ed3a62dd8fd7f388d7c3f91617d82ce02cf71b9246c98189c5d2bf92ec24500361eb7ff3d461ff5ca6439b5bf60f54725745120dfbe7440dac72cf60e8efc0d9ed7beb8087825971e3f55f38bbb4fc9f53f10915e567f0ef6820ca0000000049454e44ae426082'),
    (3, x'89504e470d0a1a0a0000000d494844520000003c000000540203000000a335bcd60000000c504c5445ffffffb4530994a3b8cbd5e17c3b6f59000000e84944415478dac554b16a0251101ccf04c23527e42faef00b84777f90341e57a7b1f5130ed2d9075bc941082b58a7119e5e3e2055fa1401cb35014971be491510ad5c914c372cb33b33c502a7a185fe2e9d467bf3ffe6c7e711004028ceb3ff10642c09bddc93deb29ff45447a615f5787d0bf2e0f1dac3f7cbcf15de4bc3fd9a54c726964a6dfe99a8231d1bd8f44aaa23dbb6fcdc76f31461a0170dd61dc37d758df3fc928a34f51f2294e5e730f3db1972831e9b519e86f19b2edc2233f85fcaa3a4124b24cf26ffd8c4e16e1206da7e2a2cfd637d33bffe48ea55882cf9ff70796bf93fa7e217a7936cf8de3bf8c80000000049454e44ae426082'),
    (4, x'89504e470d0a1a0a0000000d494844520000003c000000540203000000a335bcd60000000c504c5445ffffff4338ca94a3b8cbd5e1fed8f8f1000000d04944415478dac594314e03510c44677fa071b3d7407b049a7f051a205d38093294b9001ddaf26bb8040a77e01c9f662b27438584a08a23c4749635969f6d19384d03aebf872fe547febfe3e379080038acffa6fe6f495d5aa986d133f55515a376a44755c24fd23887d198e01b402c06dc3ddf627f96f22f06f8fdd34305860cbf5ea518a5893352fc85cd3c6ccb969abf22c6372946f58c3f8cae30369b274ff5df6a99d5ebaa27f63fa0152c1b7c5c3adc7193e08faa3e3d926d62fa7e0e65d9ae2ff0eec7fbbf747e95f93fa7ea13284e5d314a0a48430000000049454e44ae426082'),
    (5, x'89504e470d0a1a0a0000000d494844520000003c000000540203000000a335bcd60000000c504c5445ffffff0f766e94a3b8cbd5e1498d2f40000000dd4944415478dac554b16a0251109cf3cee608be7c4590fb89f70b36c157d8a7f5130ed2e5076caf3c366d2a2bc50ff02b6c0281b511027b6f5205442b5742a61b9699d9816581fb50e0f99cbe8f2ee6ffcd6fef2300809cfec6ff1a8cd63422c1443a8fbf485fb7a4922a72b3be00517dad91571f0f4389c291ff4a6ad3075249c7fe2c59529b8edc38f40524f5c8239cdedac3d2b33fa9d1a232eca9f0e423cf874987efc550b9f46d9ae2b0c4f633275f3edaf4f4a2950de5f1d1d1dfa48f16c8da777fb448ab45ea4ea27af4dc9116c80dcdd3ff17e399e7ffdc8b1f5c1169dd4c28ccfb0000000049454e44ae426082'),
    (6, x'89504e470d0a1a0a0000000d494844520000003c000000540203000000a335bcd60000000c504c5445ffffff9d174d94a3b8cbd5e14ffac6dc000000ee4944415478dac594b16a02411445efee46906926901fb03604f201c27c8269025b58d858e60ff20f96692d8727a4b61c57fba40ad8a50984542382288c7b530542b0d92792db3d1e7766ce7dc3034e5386fbdfe534ffd3ffefba398f0000eaf23ce71fbbefbdb37a5cdef4c3b2872c6fec273633941e5b83ba44aee11d452c3eb16b633b6cce475a26c7c0e448453ede4c1c13b96110af79ffeac1cebfb06bbf7515fc0093258d743da99aaf1464b264242354f9ef0778bd3d5c45641a3fe70e17098767ec07eb4bcdffb9fe888547fd149069f8452c1d59c99841e337e28d4cdc0b2bafe1ff51eb4eb37f4ed5370db863ffb738afe20000000049454e44ae426082'),
    (7, x'89504e470d0a1a0a0000000d494844520000003c000000540203000000a335bcd60000000c504c5445ffffff37415194a3b8cbd5e10d47c255000000db4944415478dac554bb4a0351149c6cb0d98857f027c2fd8354eb27d818d64abf22ad97e44716d25c46f01b22496563b7df2056b7b2babb9342043155ce1232dde130731e7338c0308c70ff377c29fee5cf1d1f3f0f01007d7d1afd433056ca4e4a8c06fd11083c35ad47bf0c684361a85f324a721acb525fb71bbc7d01a19eb6c1b01f25369554922b6d4cf33fa4eef2266d3f31b7f843aef38f0363c9d2bfe4a393dec90013bf209d92b2944dfceca40fa54af6fb41fbbc9b5d357d6df0ff3a4d16fefb11dd2b30b7ec3f7a968cd993c1d0ff2f2eee2cff6728f621686710e7fce4630000000049454e44ae426082')
), log_pages AS (
    -- 143 pages of 8 lines. One line is 32 characters: time, supply, return, power, state.
    SELECT
        (n - 1) / 8 + 1 AS page_no,
        string_agg(concat(
            lpad(CAST(n * 30 / 3600 AS STRING), 2, '0'), ':', lpad(CAST(n * 30 % 3600 / 60 AS STRING), 2, '0'), ':', lpad(CAST(n * 30 % 60 AS STRING), 2, '0'),
            ',S+', CAST(300 + n * 37 % 250 AS STRING), ',R+', CAST(250 + n * 29 % 200 AS STRING), ',P', lpad(CAST(800 + n * 53 % 4000 AS STRING), 6, '0'),
            ',OK', chr(10)), '' ORDER BY n) AS page
    FROM generate_series(1, 1144) AS t(n)
    GROUP BY (n - 1) / 8 + 1
), logs AS (
    -- A log starts at one of 16 pages and is 1 to 128 pages long: 2,048 different files.
    SELECT f.first_page, c.page_count, string_agg(p.page, '' ORDER BY p.page_no) AS log_csv
    FROM generate_series(1, 16) AS f(first_page)
    CROSS JOIN generate_series(1, 128) AS c(page_count)
    JOIN log_pages p ON p.page_no >= f.first_page AND p.page_no < f.first_page + c.page_count
    GROUP BY f.first_page, c.page_count
), documents AS (
    SELECT
        g.document_id, g.page_count,
        1 + (g.document_id * 7919) % 16 AS first_page,
        o.order_id, o.customer_id, o.first_unit_id, o.quantity, o.order_date, o.delivered_date,
        concat(m.series, ' ', CAST(m.capacity_kw AS STRING), ' kW') AS model
    FROM df_generate_table(50000, '[
    {"type": "row_index", "name": "document_id", "start": 1},
    {"type": "zipf_int", "name": "page_count", "n": 128, "alpha": 1e-06, "seed": 2901}
]') g
    JOIN {{zone_name}}.acme.sales_orders o ON o.order_id = g.document_id * 10
    JOIN {{zone_name}}.acme.product_catalog m ON m.product_id = o.product_id
), unit_lines AS (
    SELECT u.order_id, string_agg(concat('(Unit ', lpad(CAST(u.unit_id AS STRING), 8, '0'), '   compressor ', CAST(u.compressor_serial AS STRING), ') Tj T* '), '' ORDER BY u.unit_id) AS unit_text
    FROM {{zone_name}}.acme.manufactured_units u
    WHERE u.order_id % 10 = 0
    GROUP BY u.order_id
), pages AS (
    SELECT
        d.*,
        concat('BT /F1 16 Tf 56 780 Td 18 TL (ACME Heat Pumps: delivery note) Tj T* T* /F1 10 Tf ',
               '(Order ', CAST(d.order_id AS STRING), ' of ', CAST(d.order_date AS STRING), ', customer ', CAST(d.customer_id AS STRING), ') Tj T* ',
               '(Delivered ', CAST(d.delivered_date AS STRING), ': ', CAST(d.quantity AS STRING), ' x ', d.model, ') Tj T* T* ', l.unit_text, 'ET') AS content
    FROM documents d
    JOIN unit_lines l ON l.order_id = d.order_id
)
SELECT
    d.document_id,
    d.order_id,
    d.first_unit_id                                                         AS unit_id,
    concat('delivery-note-', lpad(CAST(d.order_id AS STRING), 8, '0'), '.pdf') AS file_name,
    d.delivered_date                                                        AS archived_on,
    t.png                                                                   AS thumbnail_png,
    CAST(concat_ws(chr(10),
        '%PDF-1.4',
        '1 0 obj',
        '<< /Type /Catalog /Pages 2 0 R >>',
        'endobj',
        '2 0 obj',
        '<< /Type /Pages /Kids [3 0 R] /Count 1 >>',
        'endobj',
        '3 0 obj',
        '<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>',
        'endobj',
        '4 0 obj',
        '<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>',
        'endobj',
        '5 0 obj',
        concat('<< /Length ', lpad(CAST(length(d.content) AS STRING), 5, '0'), ' >>'),
        'stream',
        d.content,
        'endstream',
        'endobj',
        'xref',
        '0 6',
        '0000000000 65535 f ',
        '0000000009 00000 n ',
        '0000000058 00000 n ',
        '0000000115 00000 n ',
        '0000000241 00000 n ',
        '0000000311 00000 n ',
        'trailer',
        '<< /Size 6 /Root 1 0 R >>',
        'startxref',
        CAST(364 + length(d.content) AS STRING),
        '%%EOF') AS BINARY)                                                 AS preview_pdf_first_page,
    CAST(g.log_csv AS BINARY)                                               AS archived_attachment
FROM pages d
JOIN logs g ON g.first_page = d.first_page AND g.page_count = d.page_count
JOIN thumbnails t ON t.n = d.document_id % 8;

-- --------------------------------------------------------------------------
-- community_posts (2,000,000 rows)
-- Eight posts per thread about one model and one fault. One post in 200 carries
-- a controller log of 100,000 characters that the owner pasted into the forum.
-- In the winter of 2025 one thread in eight is about E41: the owners noticed the
-- weak compressors at the same time as the service desk.
-- --------------------------------------------------------------------------

INSERT INTO {{zone_name}}.acme.community_posts
WITH log_pages AS (
    -- 40 pages of 125 lines, 4,000 characters each. A pasted log is 25 pages in a row.
    SELECT
        (n - 1) / 125 + 1 AS page_no,
        string_agg(concat(
            lpad(CAST(n * 15 / 3600 AS STRING), 2, '0'), ':', lpad(CAST(n * 15 % 3600 / 60 AS STRING), 2, '0'), ':', lpad(CAST(n * 15 % 60 AS STRING), 2, '0'),
            ',S+', CAST(300 + n * 37 % 250 AS STRING), ',R+', CAST(250 + n * 29 % 200 AS STRING), ',P', lpad(CAST(800 + n * 53 % 4000 AS STRING), 6, '0'),
            ',OK', chr(10)), '' ORDER BY n) AS page
    FROM generate_series(1, 5000) AS t(n)
    GROUP BY (n - 1) / 125 + 1
), pasted_logs AS (
    SELECT s.first_page, string_agg(p.page, '' ORDER BY p.page_no) AS log_text
    FROM generate_series(1, 16) AS s(first_page)
    JOIN log_pages p ON p.page_no >= s.first_page AND p.page_no < s.first_page + 25
    GROUP BY s.first_page
), posts AS (
    SELECT
        g.post_id, g.variant,
        (g.post_id - 1) / 8 * 8 + 1                                             AS thread_id,
        (g.post_id - 1) % 8 + 1                                                 AS position_in_thread,
        -- Posts 1, 3, 7 and 8 are written by the owner who opened the thread.
        (CASE WHEN (g.post_id - 1) % 8 IN (0, 2, 6, 7) THEN t.owner_rank ELSE g.member_rank END * 7919) % 20000 + 1 AS customer_id,
        (t.model_rank * 11) % 48 + 1                                            AS product_id,
        DATE '2023-01-02' + CAST((g.post_id - 1) / 8 * 8 * 1090 / 2000000 + (g.post_id - 1) % 8 / 2 AS INT) AS posted_on,
        CASE WHEN t.winter_draw = 1
              AND DATE '2023-01-02' + CAST((g.post_id - 1) / 8 * 8 * 1090 / 2000000 AS INT) BETWEEN DATE '2025-01-10' AND DATE '2025-03-20'
             THEN 41 ELSE CAST(t.fault AS INT) END                              AS fault_code
    FROM df_generate_table(250000, '[
    {"type": "row_index", "name": "thread_no", "start": 1},
    {"type": "zipf_int", "name": "owner_rank", "n": 20000, "alpha": 0.5, "seed": 3006},
    {"type": "zipf_int", "name": "model_rank", "n": 48, "alpha": 0.6, "seed": 3003},
    {"type": "weighted_choice", "name": "fault", "values": ["11", "11", "12", "12", "14", "14", "21", "21", "22", "22", "22", "23", "23", "23", "31", "31", "32", "41", "42", "51", "61", "61"], "seed": 3004},
    {"type": "zipf_int", "name": "winter_draw", "n": 8, "alpha": 1e-06, "seed": 3005}
]') t
    JOIN df_generate_table(2000000, '[
    {"type": "row_index", "name": "post_id", "start": 1},
    {"type": "zipf_int", "name": "variant", "n": 4, "alpha": 1e-06, "seed": 3001},
    {"type": "zipf_int", "name": "member_rank", "n": 20000, "alpha": 0.5, "seed": 3002}
]') g
        ON (g.post_id - 1) / 8 + 1 = t.thread_no
), labelled AS (
    SELECT
        s.*,
        c.community_handle,
        m.series, m.capacity_kw,
        concat(m.series, ' ', CAST(m.capacity_kw AS STRING), ' kW')             AS model,
        f.fault_name, f.component, f.symptom, f.likely_cause, f.recommended_action
    FROM {{zone_name}}.acme.customers c
    JOIN posts s ON s.customer_id = c.customer_id
    JOIN {{zone_name}}.acme.product_catalog m ON m.product_id = s.product_id
    JOIN {{zone_name}}.acme.fault_codes f ON f.fault_code = s.fault_code
), written AS (
    SELECT
        p.*,
        CASE WHEN p.post_id % 200 = 3 THEN concat('Here is my log from last night:', chr(10), l.log_text)
        ELSE CASE p.position_in_thread * 10 + p.variant
            WHEN 11 THEN concat('Our ', p.model, ' is three winters old and something is wrong. ', p.symptom, ' Has anyone seen this?')
            WHEN 12 THEN concat('New here. ', p.symptom, ' It is a ', p.model, '. Where do I start?')
            WHEN 13 THEN concat(p.symptom, ' The installer is booked for two weeks, can I do anything myself? Model ', p.model, '.')
            WHEN 14 THEN concat('Question about our ', p.model, '. ', p.symptom)
            WHEN 21 THEN 'Which code does the display show?'
            WHEN 22 THEN 'Can you post the controller log? It helps a lot.'
            WHEN 23 THEN 'How cold was it when it started?'
            WHEN 24 THEN 'What does the type plate say? The build week matters.'
            WHEN 31 THEN concat('It shows ', concat('E', CAST(p.fault_code AS STRING)), ' and comes back after a restart.')
            WHEN 32 THEN concat(concat('E', CAST(p.fault_code AS STRING)), '. It was minus eight that night.')
            WHEN 33 THEN concat('The panel says ', concat('E', CAST(p.fault_code AS STRING)), ', about four times a day.')
            WHEN 34 THEN concat('Code ', concat('E', CAST(p.fault_code AS STRING)), '. The log looks normal to me apart from that.')
            WHEN 41 THEN 'Same here, same model.'
            WHEN 42 THEN 'Mine did that too.'
            WHEN 43 THEN 'We have ten of these in our building and two behave like this.'
            WHEN 44 THEN concat('Not seen it on our ', p.model, ', and it runs all day.')
            WHEN 51 THEN p.likely_cause
            WHEN 52 THEN concat('In our case: ', p.likely_cause)
            WHEN 53 THEN concat('My installer said the same thing. ', p.likely_cause)
            WHEN 54 THEN concat(p.likely_cause, ' That was it for us.')
            WHEN 61 THEN p.recommended_action
            WHEN 62 THEN concat('The service bulletin says: ', p.recommended_action)
            WHEN 63 THEN concat('Do not wait with it. ', p.recommended_action)
            WHEN 64 THEN concat(p.recommended_action, ' It took two hours.')
            WHEN 71 THEN 'Thank you, I have opened a case.'
            WHEN 72 THEN 'Called them, they come on Thursday.'
            WHEN 73 THEN 'That makes sense. Thanks!'
            WHEN 74 THEN 'Good to know that it is not only us.'
            WHEN 81 THEN 'Update: fixed, and the house is warm again.'
            WHEN 82 THEN 'Solved. Under warranty.'
            WHEN 83 THEN 'Update: they replaced the part and it works again.'
            WHEN 84 THEN 'Still waiting, will write when I know more.'
        END END AS body
    FROM labelled p
    LEFT JOIN pasted_logs l ON l.first_page = CASE WHEN p.post_id % 200 = 3 THEN p.post_id / 200 % 16 + 1 END
)
SELECT
    post_id,
    thread_id,
    customer_id,
    product_id,
    fault_code,
    posted_on,
    community_handle                                                            AS author_handle,
    concat(CASE WHEN position_in_thread = 1 THEN '' ELSE 'Re: ' END, model, ': ', lower(fault_name)) AS post_title,
    component                                                                   AS thread_category,
    concat(lower(series), ',', CAST(capacity_kw AS STRING), 'kw,e', CAST(fault_code AS STRING)) AS tag_list_csv,
    md5(concat(CAST(post_id AS STRING), ':', body))                             AS content_hash,
    body
FROM written;
