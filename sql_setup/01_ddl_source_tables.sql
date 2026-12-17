
CREATE SCHEMA cc;
GO
CREATE TABLE cc.products(sku VARCHAR(20) PRIMARY KEY, product_name VARCHAR(100), category VARCHAR(30),
  min_temp_c DECIMAL(5,1), max_temp_c DECIMAL(5,1), unit_cost_inr DECIMAL(12,2), max_excursion_min INT,
  updated_at DATETIME2 NOT NULL);
CREATE TABLE cc.facilities(facility_id VARCHAR(10) PRIMARY KEY, facility_name VARCHAR(100), facility_type VARCHAR(20),
  city VARCHAR(50), lat DECIMAL(9,5), lon DECIMAL(9,5), storage_capacity_units INT, manager_name VARCHAR(80),
  updated_at DATETIME2 NOT NULL);           -- SCD2 candidate (capacity, manager change)
CREATE TABLE cc.vehicles(vehicle_id VARCHAR(10) PRIMARY KEY, reg_no VARCHAR(20), carrier_name VARCHAR(60),
  reefer_model VARCHAR(40), sensor_id VARCHAR(20), last_calibration_date DATE, status VARCHAR(15),
  updated_at DATETIME2 NOT NULL);           -- SCD2 candidate (sensor swap, calibration)
CREATE TABLE cc.shipments(shipment_id VARCHAR(20) PRIMARY KEY, origin_facility_id VARCHAR(10), dest_facility_id VARCHAR(10),
  vehicle_id VARCHAR(10), sku VARCHAR(20), quantity_units INT, planned_departure DATETIME2, planned_arrival DATETIME2,
  status VARCHAR(20), created_at DATETIME2, updated_at DATETIME2 NOT NULL);   -- incremental via updated_at watermark
