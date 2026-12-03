-- ColdChain Sentinel, Job 2b: run the Cold Chain Guardian on every window that needs attention.
-- Input:  shipment_health (append-only, which AI_RUN_AGENT requires)
-- Output: guardian_actions, one decision per unhealthy 20-second window.
-- Healthy windows never reach the model, so model cost scales with incidents, not with fleet size.
CREATE TABLE `guardian_actions`
DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted')
AS
SELECT
  h.shipment_id, h.truck_id, h.reading_time, h.health_status,
  h.cargo_type, h.customer, h.cargo_value_inr, h.cargo_temp_c, h.compressor_amps,
  h.minutes_out_of_range, h.nearest_hub_id, h.hub_name,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Action:\*{0,2}\s*([^\n]+)', 1)) AS action,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Risk Level:\*{0,2}\s*([^\n]+)', 1)) AS risk_level,
  NULLIF(TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Target Hub:\*{0,2}\s*([^\n]+)', 1)), 'N/A') AS target_hub,
  TRY_CAST(REGEXP_REPLACE(TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Value At Risk INR:\*{0,2}\s*([^\n]+)', 1)), '[^0-9]', '') AS BIGINT) AS value_at_risk_inr,
  TRY_CAST(REGEXP_REPLACE(TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Minutes To Breach:\*{0,2}\s*([^\n]+)', 1)), '[^0-9]', '') AS INT) AS minutes_to_breach,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Driver Instruction:\*{0,2}\s*([^\n]+)', 1)) AS driver_instruction,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Reasoning:\*{0,2}\s*([\s\S]+?)$', 1)) AS reasoning,
  CAST(response AS STRING) AS raw_response
FROM (
  SELECT * FROM `shipment_health` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
  WHERE health_status <> 'HEALTHY'
) h,
LATERAL TABLE(AI_RUN_AGENT(
  `cold_chain_guardian`,
  CONCAT(
    'SHIPMENT ', h.shipment_id, ' on truck ', h.truck_id, ' | ', h.origin, ' -> ', h.destination, '\n',
    'Customer: ', h.customer, ' | Cargo: ', h.cargo_type,
    ' | Value: INR ', CAST(CAST(h.cargo_value_inr AS BIGINT) AS STRING), '\n',
    'HEALTH STATUS: ', h.health_status, '\n',
    'Cargo temp (20s avg / max): ', CAST(h.cargo_temp_c AS STRING), 'C / ', CAST(h.cargo_temp_max_c AS STRING),
    'C | Safe range: ', CAST(h.temp_min_c AS STRING), 'C to ', CAST(h.temp_max_c AS STRING), 'C\n',
    'Anomaly detector expected at most: ', COALESCE(CAST(h.expected_temp_upper_c AS STRING), 'still learning'), 'C',
    ' | Anomaly flagged: ', CAST(h.temp_anomaly AS STRING), '\n',
    'Compressor current: ', CAST(h.compressor_amps AS STRING), ' A (normal 6-9 A, 0 = failed) | Refrigeration failed: ', CAST(h.refrigeration_failed AS STRING),
    ' | Door open this window: ', CAST(h.door_open_seconds AS STRING), ' s | Ambient: ', CAST(h.ambient_temp_c AS STRING), 'C\n',
    'Minutes out of range so far: ', CAST(h.minutes_out_of_range AS STRING),
    ' of ', CAST(h.excursion_allowance_min AS STRING), ' allowed\n',
    'Speed: ', CAST(h.speed_kph AS STRING), ' km/h | Distance to destination: ', CAST(h.km_to_destination AS STRING), ' km\n',
    'Nearest hub: ', h.hub_name, ' (', h.hub_city, '), ', CAST(h.km_to_nearest_hub AS STRING), ' km away, ',
    CAST(h.hub_free_pallets AS STRING), ' free pallets, ', CAST(h.hub_backup_trucks AS STRING), ' backup trucks'
  ),
  MAP['debug', 'true']
));
