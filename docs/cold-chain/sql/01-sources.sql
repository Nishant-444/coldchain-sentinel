-- ColdChain Sentinel: source tables. `uv run coldchain-sim` produces to all three.

-- One reading every 2 seconds from each refrigerated truck's telematics unit.
CREATE TABLE IF NOT EXISTS `reefer_telemetry` (
  `truck_id` STRING COMMENT 'Refrigerated truck identifier',
  `shipment_id` STRING COMMENT 'Shipment the truck is carrying',
  `cargo_temp_c` DOUBLE COMMENT 'Cargo hold temperature in Celsius',
  `ambient_temp_c` DOUBLE COMMENT 'Outside air temperature in Celsius',
  `compressor_amps` DOUBLE COMMENT 'Refrigeration compressor current draw in amps (0 = compressor off)',
  `door_open` BOOLEAN COMMENT 'Cargo door open sensor',
  `latitude` DOUBLE COMMENT 'GPS latitude',
  `longitude` DOUBLE COMMENT 'GPS longitude',
  `speed_kph` DOUBLE COMMENT 'Truck speed in km/h',
  `km_to_destination` DOUBLE COMMENT 'Road distance left to the destination in km',
  `nearest_hub_id` STRING COMMENT 'Nearest partner cold-storage hub, from the routing service',
  `km_to_nearest_hub` DOUBLE COMMENT 'Road distance to the nearest hub in km',
  `event_time` TIMESTAMP(3) COMMENT 'Sensor reading timestamp',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'kafka.cleanup-policy' = 'delete',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);

-- The shipment manifest from the order system: what is on each truck, what it is worth, and its safe range.
CREATE TABLE IF NOT EXISTS `shipments` (
  `shipment_id` STRING COMMENT 'Shipment identifier',
  `truck_id` STRING COMMENT 'Truck carrying the shipment',
  `customer` STRING COMMENT 'Receiving customer',
  `cargo_type` STRING COMMENT 'What is being carried',
  `cargo_value_usd` DOUBLE COMMENT 'Insured value of the cargo in US dollars',
  `temp_min_c` DOUBLE COMMENT 'Lowest safe cargo temperature',
  `temp_max_c` DOUBLE COMMENT 'Highest safe cargo temperature',
  `excursion_allowance_min` INT COMMENT 'Minutes the cargo may spend out of range before it must be quarantined',
  `origin` STRING COMMENT 'Origin city',
  `destination` STRING COMMENT 'Destination city',
  `event_time` TIMESTAMP(3) COMMENT 'Manifest update time',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND,
  PRIMARY KEY (`shipment_id`) NOT ENFORCED
) DISTRIBUTED BY (`shipment_id`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);

-- Partner cold-storage hubs and their live capacity (Lightning Table: the agent and dashboard read it).
CREATE TABLE IF NOT EXISTS `cold_hubs` (
  `hub_id` STRING COMMENT 'Hub identifier',
  `hub_name` STRING COMMENT 'Hub name',
  `city` STRING COMMENT 'Hub city',
  `latitude` DOUBLE COMMENT 'Hub latitude',
  `longitude` DOUBLE COMMENT 'Hub longitude',
  `free_pallets` INT COMMENT 'Free refrigerated pallet positions right now',
  `backup_trucks` INT COMMENT 'Standby refrigerated trucks at the hub',
  `event_time` TIMESTAMP(3) COMMENT 'Capacity update time',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND,
  PRIMARY KEY (`hub_id`) NOT ENFORCED
) DISTRIBUTED BY (`hub_id`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);
