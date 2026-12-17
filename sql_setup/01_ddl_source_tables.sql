-- Cold Chain 360 source schema
CREATE SCHEMA IF NOT EXISTS main.coldchain360_source
COMMENT 'Transactional source tables for the cold-chain lakehouse';

CREATE TABLE IF NOT EXISTS main.coldchain360_source.shipment (
  shipment_id STRING NOT NULL,
  origin_location STRING,
  destination_location STRING,
  carrier STRING,
  min_temperature_c DECIMAL(5,2),
  max_temperature_c DECIMAL(5,2),
  departure_ts TIMESTAMP,
  expected_arrival_ts TIMESTAMP,
  status STRING,
  updated_ts TIMESTAMP,
  operation STRING
) USING DELTA
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');

CREATE TABLE IF NOT EXISTS main.coldchain360_source.package (
  package_id STRING NOT NULL,
  shipment_id STRING,
  product_name STRING,
  lot_number STRING,
  sensor_id STRING,
  payload_value DOUBLE,
  payload_unit STRING,
  updated_ts TIMESTAMP,
  operation STRING
) USING DELTA
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');

CREATE TABLE IF NOT EXISTS main.coldchain360_source.location (
  location_id STRING NOT NULL,
  location_name STRING,
  city STRING,
  country STRING,
  location_type STRING,
  updated_ts TIMESTAMP,
  operation STRING
) USING DELTA
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');

CREATE TABLE IF NOT EXISTS main.coldchain360_source.telemetry (
  telemetry_id STRING NOT NULL,
  sensor_id STRING,
  shipment_id STRING,
  event_ts TIMESTAMP,
  temperature_c DOUBLE,
  humidity_pct DOUBLE,
  battery_pct DOUBLE,
  latitude DOUBLE,
  longitude DOUBLE,
  ingestion_ts TIMESTAMP
) USING DELTA;
