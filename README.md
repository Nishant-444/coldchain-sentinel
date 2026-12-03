# ColdChain Sentinel

**Real-time cold-chain protection for vaccines, medicines and frozen food, built on Confluent Cloud: Kafka, Flink SQL, `ML_DETECT_ANOMALIES`, Streaming Agents and Lightning Tables.**

A refrigerated truck's compressor fails on the Pune–Mumbai expressway with $220,000 of vaccines on board. Today, most fleets find out at delivery, when a data logger is downloaded and the whole load is written off. ColdChain Sentinel catches the failure **while the cargo is still inside its safe range**. Its streaming agent decides what to do, using the cargo's value, how much out-of-range time the cargo is allowed, the distance to the destination, and the live capacity of nearby partner cold hubs. Then it tells the driver.

![ColdChain Sentinel architecture](docs/cold-chain/architecture.svg)

## What happens, end to end

| Step | Where | What |
|---|---|---|
| 1 | Kafka: `reefer_telemetry` | Every truck sends hold temperature, compressor current, door sensor, GPS, distance to destination and nearest hub, every 2 s |
| 2 | Kafka: `shipments`, `cold_hubs` | The shipment manifest (cargo, value, safe range, excursion allowance) and the live free pallets and backup trucks at partner hubs |
| 3 | Flink: `shipment_health` | Temporal joins enrich each reading with the version of its manifest and hub that applied at that moment. 20-second tumbling windows feed **`ML_DETECT_ANOMALIES`** (ARIMA), which learns each shipment's own temperature curve and flags drift **before** the limit is crossed. A running total of minutes out of range is checked against the excursion allowance. Each window is labelled `HEALTHY`, `DOOR_OPEN`, `EARLY_WARNING`, `BREACH` or `COMPROMISED` |
| 4 | Flink: **Streaming Agent** `cold_chain_guardian` | `CREATE AGENT` on Claude hosted in Confluent. `AI_RUN_AGENT` runs only on unhealthy windows, so model cost scales with incidents, not fleet size. It decides one of `MONITOR`, `EXPEDITE_DELIVERY`, `REROUTE_TO_HUB`, `DISPATCH_BACKUP_TRUCK` or `QUARANTINE_CARGO`, plus value at risk, minutes to breach, target hub and a driver instruction |
| 5 | **Lightning Tables** + RTCE | `guardian_actions`, `cold_hubs`, `shipment_health` and `shipments` are served for low-latency queries, and to any MCP agent (Claude Code, Codex) through the Real-Time Context Engine |
| 6 | Control tower | `uv run coldchain-dashboard`: live map, per-truck temperature against the anomaly detector's expected upper bound, agent decision feed, hub capacity, and dollars protected or quarantined |

### The scripted incident

* **TRK-104**, Covid-19 and measles vaccines (2–8 °C, $220K): the compressor fails at minute 6. Flink flags `EARLY_WARNING` within about a minute, at roughly 6 °C, which is minutes before the 8 °C breach. The Guardian reroutes the truck to Lonavala Cold Hub.
* **Lonavala fills up** mid-incident (live hub capacity). The Guardian's next decision changes to dispatching a backup truck.
* If the excursion allowance runs out, the shipment becomes `COMPROMISED` and the Guardian orders `QUARANTINE_CARGO`, so spoiled vaccine is never administered.
* **TRK-221**, frozen shrimp: a 90-second door-open at a stop. The status is `DOOR_OPEN`, the decision is `MONITOR`, and the driver is told to close the door. No false alarm.

## What it looks like in Confluent Cloud

Screenshots from a live run: [`docs/images/cold-chain/`](docs/images/cold-chain/).

**The environment.** One Kafka cluster, Schema Registry with the Advanced governance package, and a Flink compute pool.

![Environment overview](docs/images/cold-chain/01-environment-overview.jpg)

**Steps 1–2: data in.** Every truck reading lands in `reefer_telemetry`, and each topic has an Avro schema in Schema Registry.

![Live messages in reefer_telemetry](docs/images/cold-chain/02-reefer-telemetry-live-messages.jpg)
![Avro schema for reefer_telemetry](docs/images/cold-chain/03-reefer-telemetry-avro-schema.jpg)

**Steps 3–4: Flink and the agent.** Two long-running Flink statements: `shipment_health` (enrichment, windows, anomaly detection) and `guardian_actions` (`AI_RUN_AGENT`).

![Flink statements running](docs/images/cold-chain/06-flink-statements-running.jpg)
![The agent statement's live metrics and SQL](docs/images/cold-chain/07-flink-agent-statement-detail.jpg)

**The pipeline end to end**, as drawn by Stream Lineage:

![Stream Lineage: source topics into the first Flink job](docs/images/cold-chain/04-stream-lineage-inputs.jpg)
![Stream Lineage: shipment_health through the agent to guardian_actions and the dashboard](docs/images/cold-chain/05-stream-lineage-agent-output.jpg)

**The agent's decisions.** Each message in `guardian_actions` holds the action, the risk, the value at risk, the driver instruction and the agent's reasoning.

![guardian_actions messages](docs/images/cold-chain/08-guardian-actions-messages.jpg)
![A decision's fields](docs/images/cold-chain/09-guardian-actions-decision-fields.jpg)
![The agent's driver instruction and reasoning](docs/images/cold-chain/10-guardian-actions-agent-reasoning.jpg)

**Step 5: Lightning Tables and MCP.** Four topics are served as Lightning Tables. The dashboard queries them over SQL, and AI assistants query them through the MCP endpoint.

![Lightning Tables active](docs/images/cold-chain/11-lightning-tables-active.jpg)
![Querying a Lightning Table](docs/images/cold-chain/12-lightning-table-sql-preview.jpg)
![The MCP endpoint for a Lightning Table](docs/images/cold-chain/13-lightning-table-mcp-endpoint.jpg)

**Ad hoc questions** in the Flink SQL workspace:

![Querying guardian_actions in the SQL workspace](docs/images/cold-chain/14-flink-sql-workspace-query.jpg)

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
SELECT truck_id, health_status, action, risk_level, target_hub, value_at_risk_usd, driver_instruction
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
