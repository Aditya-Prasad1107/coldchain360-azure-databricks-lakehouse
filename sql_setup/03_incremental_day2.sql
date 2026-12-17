-- Incremental CDC demonstration
MERGE INTO main.coldchain360_source.shipment AS target
USING (
  SELECT * FROM VALUES
    ('SHP-1001', 'LOC-001', 'LOC-002', 'ColdMove', 2.0, 8.0,
     timestamp'2026-01-02 06:00:00', timestamp'2026-01-03 18:00:00',
     'DELIVERED', timestamp'2026-01-03 18:05:00', 'update')
) AS source(shipment_id, origin_location, destination_location, carrier, min_temperature_c,
            max_temperature_c, departure_ts, expected_arrival_ts, status, updated_ts, operation)
ON target.shipment_id = source.shipment_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

INSERT INTO main.coldchain360_source.telemetry
SELECT * FROM VALUES
  ('TEL-0005', 'SNS-3001', 'SHP-1001', timestamp'2026-01-02 07:00:00', 6.2, 40.1, 95.0, 19.0200, 72.8200, current_timestamp()),
  ('TEL-0006', 'SNS-3001', 'SHP-1001', timestamp'2026-01-02 07:05:00', 10.2, 45.2, 94.5, 19.0100, 72.8100, current_timestamp())
AS s(telemetry_id, sensor_id, shipment_id, event_ts, temperature_c, humidity_pct,
     battery_pct, latitude, longitude, ingestion_ts);
