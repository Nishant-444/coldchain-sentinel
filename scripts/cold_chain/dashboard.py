"""``uv run coldchain-dashboard``: the ColdChain Sentinel control tower on http://127.0.0.1:8002.

Live truck positions and temperatures come from Kafka (``reefer_telemetry``, ``shipment_health``).
The Guardian's decisions and hub capacity are read through Lightning Tables when they are
enabled (``guardian_actions``, ``cold_hubs``; the RTCE key from ``uv run setup-rtce``), and from
Kafka otherwise. The page shows which source served them.
"""

from __future__ import annotations

import argparse
import datetime as dt
import threading
import time
import uuid
from collections import deque
from pathlib import Path

import requests
import uvicorn
from confluent_kafka import OFFSET_BEGINNING, Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from scripts.pit_decisions.card import load_card

STATIC = Path(__file__).parent / "static"
IMAGES = Path(__file__).resolve().parents[2] / "docs" / "images" / "cold-chain"  # Console screenshots for the guide
TOPICS = ["reefer_telemetry", "shipments", "cold_hubs", "shipment_health", "guardian_actions"]
SEVERE = {"HIGH", "CRITICAL"}
KEY_COLUMN = {"shipments": "shipment_id", "cold_hubs": "hub_id"}


def _plain(value):
    if isinstance(value, dt.datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=dt.timezone.utc)
        return value.isoformat()
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    return value


class State:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.telemetry: dict[str, dict] = {}        # truck_id -> latest reading
        self.shipments: dict[str, dict] = {}        # shipment_id -> manifest
        self.hubs: dict[str, dict] = {}             # hub_id -> latest capacity
        self.health: dict[str, dict] = {}           # shipment_id -> latest health window
        self.history: dict[str, deque] = {}         # shipment_id -> recent windows for the chart
        self.first_seen: dict[tuple[str, str], str] = {}  # (shipment, status) -> first window time
        self.actions: deque = deque(maxlen=300)
        self.lightning_actions: list[dict] | None = None
        self.lightning_hubs: list[dict] | None = None
        self.lightning_error = ""
        self.errors: list[str] = []

    def on(self, topic: str, row: dict) -> None:
        row = _plain(row)
        with self.lock:
            if topic == "reefer_telemetry":
                self.telemetry[row["truck_id"]] = row
            elif topic == "shipments":
                self.shipments[row["shipment_id"]] = row
            elif topic == "cold_hubs":
                self.hubs[row["hub_id"]] = row
            elif topic == "shipment_health":
                sid = row["shipment_id"]
                self.health[sid] = row
                self.history.setdefault(sid, deque(maxlen=90)).append(
                    {"t": row["reading_time"], "temp": row["cargo_temp_c"], "upper": row.get("expected_temp_upper_c"),
                     "status": row["health_status"]})
                self.first_seen.setdefault((sid, row["health_status"]), row["reading_time"])
            elif topic == "guardian_actions":
                self.actions.appendleft(row)

    def snapshot(self) -> dict:
        with self.lock:
            current = {t["shipment_id"] for t in self.telemetry.values()}
            trucks = []
            for _truck_id, reading in sorted(self.telemetry.items()):
                sid = reading["shipment_id"]
                trucks.append({
                    **reading,
                    "manifest": self.shipments.get(sid, {}),
                    "health": self.health.get(sid),
                    "history": list(self.history.get(sid, [])),
                })
            from_lightning = self.lightning_actions is not None
            actions = self.lightning_actions if from_lightning else list(self.actions)
            actions = [a for a in actions if a.get("shipment_id") in current] or actions
            actions = sorted(actions, key=lambda a: a.get("reading_time") or "", reverse=True)[:60]
            hubs = self.lightning_hubs if self.lightning_hubs is not None else list(self.hubs.values())
            kpis = self._kpis(current, actions)
            return {
                "trucks": trucks, "actions": actions, "hubs": hubs, "kpis": kpis,
                "sources": {
                    "actions": "Lightning Table guardian_actions" if from_lightning else "Kafka topic guardian_actions",
                    "hubs": "Lightning Table cold_hubs" if self.lightning_hubs is not None else "Kafka topic cold_hubs",
                    "lightning_error": self.lightning_error,
                },
                "errors": self.errors[-3:],
            }

    def _kpis(self, current: set[str], actions: list[dict]) -> dict:
        protected, quarantined, lead_minutes = 0.0, 0.0, []
        severe_shipments: dict[str, dict] = {}
        for a in actions:
            if a.get("risk_level") in SEVERE:
                severe_shipments.setdefault(a["shipment_id"], a)
        for a in severe_shipments.values():
            value = float(a.get("cargo_value_usd") or 0)
            if a.get("action") == "QUARANTINE_CARGO":
                quarantined += value
            else:
                protected += value
        for sid in current:
            warn = self.first_seen.get((sid, "EARLY_WARNING"))
            breach = self.first_seen.get((sid, "BREACH"))
            if warn and breach:
                lead = (dt.datetime.fromisoformat(breach) - dt.datetime.fromisoformat(warn)).total_seconds() / 60
                if lead > 0:
                    lead_minutes.append(lead)
        fleet_value = sum(float(self.shipments.get(s, {}).get("cargo_value_usd") or 0) for s in current)
        return {
            "trucks": len(current),
            "fleet_value_usd": fleet_value,
            "incidents": len({a["shipment_id"] for a in actions}),
            "agent_decisions": len(actions),
            "value_protected_usd": protected,
            "value_quarantined_usd": quarantined,
            "early_warning_minutes": round(max(lead_minutes), 1) if lead_minutes else None,
        }


def run_consumer(card: dict[str, str], state: State, stop: threading.Event) -> None:
    consumer = Consumer({
        "bootstrap.servers": card["F1_KAFKA_BOOTSTRAP"].split("://", 1)[-1],
        "security.protocol": "SASL_SSL", "sasl.mechanisms": "PLAIN",
        "sasl.username": card["F1_KAFKA_API_KEY"], "sasl.password": card["F1_KAFKA_API_SECRET"],
        "group.id": f"coldchain-dashboard-{uuid.uuid4().hex[:8]}",
        "auto.offset.reset": "earliest", "enable.auto.commit": False,
    })
    sr = SchemaRegistryClient({"url": card["F1_SCHEMA_REGISTRY_URL"],
                               "basic.auth.user.info": f"{card['F1_SR_API_KEY']}:{card['F1_SR_API_SECRET']}"})
    deser = AvroDeserializer(sr)
    start_ms = int((time.time() - 3 * 3600) * 1000)  # the last three hours: one demo run and its history

    def on_assign(c, partitions):
        offsets = c.offsets_for_times([type(p)(p.topic, p.partition, start_ms) for p in partitions], timeout=10)
        for p in offsets:
            if p.offset < 0:
                p.offset = OFFSET_BEGINNING
        c.assign(offsets)

    consumer.subscribe(TOPICS, on_assign=on_assign)
    while not stop.is_set():
        msg = consumer.poll(0.5)
        if msg is None:
            continue
        if msg.error():
            if "UNKNOWN_TOPIC" not in msg.error().name():
                state.errors.append(str(msg.error()))
            continue
        topic = msg.topic()
        try:
            row = deser(msg.value(), SerializationContext(topic, MessageField.VALUE))
            if row and topic in KEY_COLUMN:
                # Upsert tables keep their primary key in the Kafka key, not in the value.
                key = deser(msg.key(), SerializationContext(topic, MessageField.KEY))
                row[KEY_COLUMN[topic]] = key.get(KEY_COLUMN[topic]) if isinstance(key, dict) else key
            if row:
                state.on(topic, row)
        except Exception as exc:
            state.errors = [*state.errors[-20:], f"{topic}: {exc}"]
    consumer.close()


def run_lightning(state: State, stop: threading.Event) -> None:
    """Poll the Lightning Tables every 5 s; on any failure the page keeps the Kafka copy."""
    try:
        from scripts import setup_rtce as rtce

        creds_file = rtce._find_credentials_file()
        creds = rtce._load_env_file(creds_file)
        infra = rtce._get_infra(creds_file)
        key, secret = creds.get(rtce._CRED_KEY, ""), creds.get(rtce._CRED_SECRET, "")
    except Exception as exc:
        state.lightning_error = f"Lightning not configured: {exc}"
        return
    if not key:
        state.lightning_error = "No RTCE key yet: run `uv run setup-rtce` and enable Lightning on the topics."
        return
    url = f"https://sql.{infra['region']}.{infra.get('cloud', 'aws').lower()}.confluent.cloud/query/v1alpha1"

    def query(topic: str, order_by: tuple[str, str]) -> list[dict] | None:
        sql = rtce._build_lightning_query(topic, limit=200, order_by=order_by)
        resp = requests.post(url, auth=(key, secret), timeout=15, json={
            "catalog_name": infra["env_id"], "database_name": infra["cluster_id"], "query": sql})
        if resp.status_code != 200:
            state.lightning_error = f"{topic}: HTTP {resp.status_code} {resp.text[:160]}"
            return None
        body = resp.json().get("result", {})
        cols = [c["name"].lower() for c in body.get("schema", {}).get("columns", [])]
        return [_plain(dict(zip(cols, r, strict=False))) for r in body.get("data", [])]

    while not stop.is_set():
        try:
            actions = query("guardian_actions", ("reading_time", "DESC"))
            hubs = query("cold_hubs", ("event_time", "DESC"))
            with state.lock:
                state.lightning_actions = actions or None
                if hubs:  # Lightning keeps every version of an upsert row: keep the newest per hub
                    newest: dict[str, dict] = {}
                    for h in hubs:
                        newest.setdefault(h["hub_id"], h)
                    state.lightning_hubs = list(newest.values())
                if actions and hubs:
                    state.lightning_error = ""
        except Exception as exc:
            state.lightning_error = f"Lightning request failed: {exc}"
        stop.wait(5)


def build_app(state: State) -> FastAPI:
    app = FastAPI(title="ColdChain Sentinel")
    app.mount("/static", StaticFiles(directory=STATIC), name="static")
    if IMAGES.is_dir():
        app.mount("/images", StaticFiles(directory=IMAGES), name="images")

    @app.get("/")
    def index():
        return FileResponse(STATIC / "index.html")

    @app.get("/api/state")
    def api_state():
        return JSONResponse(state.snapshot())

    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="ColdChain Sentinel control tower")
    parser.add_argument("--creds", help="Credential card (default: the one `uv run deploy` wrote)")
    parser.add_argument("--port", type=int, default=8002)
    args = parser.parse_args()
    _, card = load_card(args.creds)
    state, stop = State(), threading.Event()
    threading.Thread(target=run_consumer, args=(card, state, stop), daemon=True).start()
    threading.Thread(target=run_lightning, args=(state, stop), daemon=True).start()
    print(f"ColdChain Sentinel control tower: http://127.0.0.1:{args.port}")
    try:
        uvicorn.run(build_app(state), host="127.0.0.1", port=args.port, log_level="warning")
    finally:
        stop.set()


if __name__ == "__main__":
    main()
