-- ColdChain Sentinel, Job 1: enrichment + anomaly detection.
-- Input:  reefer_telemetry (stream), shipments and cold_hubs (versioned tables)
-- Output: shipment_health, one row per shipment per 20-second window.
--
-- Temporal joins come first, on the raw event_time, so the rowtime survives into the
-- window and the OVER aggregations (same rule as the F1 lab's car_state).
-- ML_DETECT_ANOMALIES learns each shipment's own temperature curve, so a failing
-- compressor is flagged while the cargo is still inside its safe range: minutes of
-- warning before the breach, instead of a spoilage report at delivery.

CREATE TABLE `shipment_health`
DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted')
AS
WITH enriched AS (
  SELECT
    t.truck_id, t.shipment_id, t.event_time,
    t.cargo_temp_c, t.ambient_temp_c, t.compressor_amps, t.door_open,
    t.latitude, t.longitude, t.speed_kph, t.km_to_destination,
    t.nearest_hub_id, t.km_to_nearest_hub,
    s.customer, s.cargo_type, s.cargo_value_inr, s.temp_min_c, s.temp_max_c,
    s.excursion_allowance_min, s.origin, s.destination,
    h.hub_name, h.city AS hub_city, h.free_pallets AS hub_free_pallets, h.backup_trucks AS hub_backup_trucks
  FROM `reefer_telemetry` t
  JOIN `shipments` FOR SYSTEM_TIME AS OF t.event_time AS s ON t.shipment_id = s.shipment_id
  JOIN `cold_hubs` FOR SYSTEM_TIME AS OF t.event_time AS h ON t.nearest_hub_id = h.hub_id
),
windowed AS (
  SELECT
    window_start, window_end, window_time, shipment_id,
    MAX(truck_id) AS truck_id,
    AVG(cargo_temp_c) AS cargo_temp_c,
    MAX(cargo_temp_c) AS cargo_temp_max_c,
    AVG(ambient_temp_c) AS ambient_temp_c,
    AVG(compressor_amps) AS compressor_amps,
    SUM(CASE WHEN door_open THEN 2 ELSE 0 END) AS door_open_seconds,
    LAST_VALUE(latitude) AS latitude, LAST_VALUE(longitude) AS longitude,
    AVG(speed_kph) AS speed_kph,
    MIN(km_to_destination) AS km_to_destination,
    LAST_VALUE(nearest_hub_id) AS nearest_hub_id, LAST_VALUE(hub_name) AS hub_name, LAST_VALUE(hub_city) AS hub_city,
    MIN(km_to_nearest_hub) AS km_to_nearest_hub,
    LAST_VALUE(hub_free_pallets) AS hub_free_pallets, LAST_VALUE(hub_backup_trucks) AS hub_backup_trucks,
    MAX(customer) AS customer, MAX(cargo_type) AS cargo_type, MAX(cargo_value_inr) AS cargo_value_inr,
    MAX(temp_min_c) AS temp_min_c, MAX(temp_max_c) AS temp_max_c,
    MAX(excursion_allowance_min) AS excursion_allowance_min,
    MAX(origin) AS origin, MAX(destination) AS destination
  FROM TABLE(TUMBLE(TABLE enriched, DESCRIPTOR(event_time), INTERVAL '20' SECOND))
  GROUP BY window_start, window_end, window_time, shipment_id
),
scored AS (
  SELECT *,
    ML_DETECT_ANOMALIES(cargo_temp_c, window_time,
      JSON_OBJECT('minTrainingSize' VALUE 12, 'maxTrainingSize' VALUE 60,
                  'confidencePercentage' VALUE 99.9, 'enableStl' VALUE FALSE))
      OVER (PARTITION BY shipment_id ORDER BY window_time
            RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS temp_anomaly,
    SUM(CASE WHEN cargo_temp_max_c > temp_max_c OR cargo_temp_c < temp_min_c THEN 20 ELSE 0 END)
      OVER (PARTITION BY shipment_id ORDER BY window_time
            RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS seconds_out_of_range
  FROM windowed
)
SELECT
  shipment_id, truck_id, window_end AS reading_time,
  customer, cargo_type, cargo_value_inr, origin, destination,
  ROUND(cargo_temp_c, 2) AS cargo_temp_c, ROUND(cargo_temp_max_c, 2) AS cargo_temp_max_c,
  temp_min_c, temp_max_c,
  ROUND(ambient_temp_c, 1) AS ambient_temp_c, ROUND(compressor_amps, 2) AS compressor_amps,
  door_open_seconds,
  latitude, longitude, ROUND(speed_kph, 1) AS speed_kph, ROUND(km_to_destination, 1) AS km_to_destination,
  nearest_hub_id, hub_name, hub_city, ROUND(km_to_nearest_hub, 1) AS km_to_nearest_hub,
  hub_free_pallets, hub_backup_trucks,
  -- An early warning: the detector says the temperature has left its learned curve on the warm side.
  CASE WHEN temp_anomaly.is_anomaly AND temp_anomaly.actual_value > temp_anomaly.upper_bound
       THEN TRUE ELSE FALSE END AS temp_anomaly,
  ROUND(temp_anomaly.upper_bound, 2) AS expected_temp_upper_c,
  -- A compressor drawing no current is a refrigeration failure, however the temperature curve looks.
  -- ARIMA adapts to a steady warming trend after a few windows; this keeps the warning up until it is fixed.
  (compressor_amps < 1.0) AS refrigeration_failed,
  (cargo_temp_max_c > temp_max_c OR cargo_temp_c < temp_min_c) AS out_of_range,
  CAST(seconds_out_of_range / 60 AS INT) AS minutes_out_of_range,
  excursion_allowance_min,
  CASE
    WHEN seconds_out_of_range / 60.0 >= excursion_allowance_min THEN 'COMPROMISED'
    WHEN cargo_temp_max_c > temp_max_c OR cargo_temp_c < temp_min_c THEN 'BREACH'
    WHEN temp_anomaly.is_anomaly AND temp_anomaly.actual_value > temp_anomaly.upper_bound THEN 'EARLY_WARNING'
    WHEN compressor_amps < 1.0 THEN 'EARLY_WARNING'
    WHEN door_open_seconds >= 10 THEN 'DOOR_OPEN'
    ELSE 'HEALTHY'
  END AS health_status
FROM scored;
