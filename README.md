# ❄ ColdChain Sentinel

**Real-time cold-chain protection for vaccines, medicines and frozen food, built on Confluent Cloud: Kafka, Flink SQL, `ML_DETECT_ANOMALIES`, Streaming Agents and Lightning Tables.**

A refrigerated truck's compressor fails on the Pune–Mumbai expressway with ₹1.8 crore of vaccines on board. Today, most fleets find out at delivery, when a data logger is downloaded and the whole load is written off. ColdChain Sentinel catches the failure **while the cargo is still inside its safe range**. Its streaming agent decides what to do, using the cargo's value, how much out-of-range time the cargo is allowed, the distance to the destination, and the live capacity of nearby partner cold hubs. Then it tells the driver.

![ColdChain Sentinel architecture](docs/cold-chain/architecture.svg)

## What happens, end to end

| Step | Where | What |
|---|---|---|
| 1 | Kafka: `reefer_telemetry` | Every truck sends hold temperature, compressor current, door sensor, GPS, distance to destination and nearest hub, every 2 s |
| 2 | Kafka: `shipments`, `cold_hubs` | The shipment manifest (cargo, value, safe range, excursion allowance) and the live free pallets and backup trucks at partner hubs |
| 3 | Flink: `shipment_health` | Temporal joins enrich each reading with the version of its manifest and hub that applied at that moment. 20-second tumbling windows feed **`ML_DETECT_ANOMALIES`** (ARIMA), which learns each shipment's own temperature curve and flags drift **before** the limit is crossed. A running total of minutes out of range is checked against the excursion allowance. Each window is labelled `HEALTHY`, `DOOR_OPEN`, `EARLY_WARNING`, `BREACH` or `COMPROMISED` |
| 4 | Flink: **Streaming Agent** `cold_chain_guardian` | `CREATE AGENT` on Claude hosted in Confluent. `AI_RUN_AGENT` runs only on unhealthy windows, so model cost scales with incidents, not fleet size. It decides one of `MONITOR`, `EXPEDITE_DELIVERY`, `REROUTE_TO_HUB`, `DISPATCH_BACKUP_TRUCK` or `QUARANTINE_CARGO`, plus value at risk, minutes to breach, target hub and a driver instruction |
| 5 | **Lightning Tables** + RTCE | `guardian_actions`, `cold_hubs`, `shipment_health` and `shipments` are served for low-latency queries, and to any MCP agent (Claude Code, Codex) through the Real-Time Context Engine |
| 6 | Control tower | `uv run coldchain-dashboard`: live map, per-truck temperature against the anomaly detector's expected upper bound, agent decision feed, hub capacity, and rupees protected or quarantined |

### The scripted incident

* **TRK-104**, Covid-19 and measles vaccines (2–8 °C, ₹1.8 Cr): the compressor fails at minute 6. Flink flags `EARLY_WARNING` within about a minute, at roughly 6 °C, which is minutes before the 8 °C breach. The Guardian reroutes the truck to Lonavala Cold Hub.
* **Lonavala fills up** mid-incident (live hub capacity). The Guardian's next decision changes to dispatching a backup truck.
* If the excursion allowance runs out, the shipment becomes `COMPROMISED` and the Guardian orders `QUARANTINE_CARGO`, so spoiled vaccine is never administered.
* **TRK-221**, frozen shrimp: a 90-second door-open at a stop. The status is `DOOR_OPEN`, the decision is `MONITOR`, and the driver is told to close the door. No false alarm.

## Run it

Prerequisites: a Confluent Cloud account with a payment method, plus `git`, `uv`, Terraform and the Confluent CLI (`confluent login`).

```bash
uv run deploy --lab agentic-pit-decisions   # environment, cluster, Flink pool, keys, Claude model (about 10 min)
uv run coldchain-setup                      # the four ColdChain Flink jobs (docs/cold-chain/sql/01-04)
uv run coldchain-sim                        # the 8-truck fleet (--fail-after-min, --seed, --minutes)
uv run coldchain-setup --lightning          # Lightning Tables + RTCE on the lab's topics
uv run coldchain-dashboard                  # http://127.0.0.1:8002
```

Query the agent's decisions from Flink:

```sql
SELECT truck_id, health_status, action, risk_level, target_hub, value_at_risk_inr, driver_instruction
FROM guardian_actions;
```

## Files

| Path | What |
|---|---|
| [`docs/cold-chain/sql/01-sources.sql`](docs/cold-chain/sql/01-sources.sql) | Schemas: `reefer_telemetry`, `shipments`, `cold_hubs` |
| [`docs/cold-chain/sql/02-shipment-health.sql`](docs/cold-chain/sql/02-shipment-health.sql) | Enrichment, windows, `ML_DETECT_ANOMALIES`, health status |
| [`docs/cold-chain/sql/03-agent.sql`](docs/cold-chain/sql/03-agent.sql) | The `cold_chain_guardian` Streaming Agent |
| [`docs/cold-chain/sql/04-guardian-actions.sql`](docs/cold-chain/sql/04-guardian-actions.sql) | `AI_RUN_AGENT` → `guardian_actions` |
| [`scripts/cold_chain/simulator.py`](scripts/cold_chain/simulator.py) | Fleet simulator (seeded, controllable incident clock) |
| [`scripts/cold_chain/dashboard.py`](scripts/cold_chain/dashboard.py) | Control tower: Kafka + Lightning Tables |
| [`scripts/cold_chain/setup.py`](scripts/cold_chain/setup.py) | Creates the Flink pipeline and enables Lightning Tables |

## Built on

The deployment tooling (Terraform for the environment, cluster, Flink pool, keys and hosted model; the Flink statement runner; the Lightning and RTCE helpers) comes from Confluent's [quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse) (Apache-2.0). Its original README is in [docs/quickstart-readme.md](docs/quickstart-readme.md). All data is synthetic.
