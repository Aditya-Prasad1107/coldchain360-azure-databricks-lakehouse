INSERT OVERWRITE main.coldchain360_source.location
SELECT * FROM VALUES
  ('LOC-001', 'Mumbai Distribution Hub', 'Mumbai', 'India', 'HUB', timestamp'2026-01-01 08:00:00', 'insert'),
  ('LOC-002', 'Berlin Cold Store', 'Berlin', 'Germany', 'WAREHOUSE', timestamp'2026-01-01 08:00:00', 'insert')
AS s(location_id, location_name, city, country, location_type, updated_ts, operation);

INSERT OVERWRITE main.coldchain360_source.shipment
SELECT * FROM VALUES
  ('SHP-1001', 'LOC-001', 'LOC-002', 'ColdMove', 2.0, 8.0,
   timestamp'2026-01-02 06:00:00', timestamp'2026-01-03 18:00:00',
   'IN_TRANSIT', timestamp'2026-01-02 06:00:00', 'insert')
AS s(shipment_id, origin_location, destination_location, carrier, min_temperature_c,
     max_temperature_c, departure_ts, expected_arrival_ts, status, updated_ts, operation);

INSERT OVERWRITE main.coldchain360_source.package
SELECT * FROM VALUES
  ('PKG-2001', 'SHP-1001', 'Insulin', 'LOT-A12', 'SNS-3001', 2.0, 'C', timestamp'2026-01-02 06:00:00', 'insert')
AS s(package_id, shipment_id, product_name, lot_number, sensor_id, payload_value, payload_unit, updated_ts, operation);

INSERT OVERWRITE main.coldchain360_source.telemetry
SELECT * FROM VALUES
  ('TEL-0001', 'SNS-3001', 'SHP-1001', timestamp'2026-01-02 06:05:00', 5.2, 42.1, 98.0, 19.0760, 72.8777, current_timestamp()),
  ('TEL-0002', 'SNS-3001', 'SHP-1001', timestamp'2026-01-02 06:10:00', 9.1, 43.2, 97.5, 19.0750, 72.8765, current_timestamp()),
  ('TEL-0003', 'SNS-3001', 'SHP-1001', timestamp'2026-01-02 06:15:00', 9.4, 44.0, 97.0, 19.0740, 72.8750, current_timestamp()),
  ('TEL-0004', 'SNS-3001', 'SHP-1001', timestamp'2026-01-02 06:20:00', 7.8, 41.8, 96.8, 19.0730, 72.8740, current_timestamp())
AS s(telemetry_id, sensor_id, shipment_id, event_ts, temperature_c, humidity_pct,
     battery_pct, latitude, longitude, ingestion_ts);
