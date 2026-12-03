"""``uv run coldchain-sim``: a refrigerated fleet streaming to Confluent Cloud.

Eight trucks carry vaccines, insulin, biologics, seafood, ice cream and dairy on Indian
routes. Every truck sends a reading every 2 seconds to ``reefer_telemetry``; the
shipment manifest (``shipments``) and partner hub capacity (``cold_hubs``) are
republished every few seconds so Flink's temporal joins always have a current version.

The scripted incidents (``--fail-after-min`` sets the clock):
  * TRK-104 (Covid and measles vaccines, Pune -> Mumbai): the compressor dies, the hold warms.
    ML_DETECT_ANOMALIES flags it while it is still inside 2-8 C; the agent reroutes it.
  * TRK-221 (frozen shrimp): a 90-second door-open at a stop, then recovery.
  * Lonavala hub fills up mid-run, so the agent has to switch from reroute to a backup truck.

Reads the credential card ``uv run deploy`` wrote (``tmp/agentic-pit-decisions-card.env``).
"""

from __future__ import annotations

import argparse
import math
import random
import sys
import time
from dataclasses import dataclass, field

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from scripts.pit_decisions.card import load_card

TELEMETRY = "reefer_telemetry"
SHIPMENTS = "shipments"
HUBS = "cold_hubs"
READING_SECONDS = 2
HEARTBEAT_SECONDS = 4
ROAD_FACTOR = 1.25  # road km per straight-line km

CITIES = {
    "Pune": (18.5204, 73.8567), "Mumbai": (19.0760, 72.8777), "Hyderabad": (17.3850, 78.4867),
    "Bengaluru": (12.9716, 77.5946), "Ahmedabad": (23.0225, 72.5714), "Jaipur": (26.9124, 75.7873),
    "Visakhapatnam": (17.6868, 83.2185), "Chennai": (13.0827, 80.2707), "Kochi": (9.9312, 76.2673),
    "Delhi": (28.6139, 77.2090), "Lucknow": (26.8467, 80.9462), "Kolkata": (22.5726, 88.3639),
    "Bhubaneswar": (20.2961, 85.8245), "Indore": (22.7196, 75.8577), "Nagpur": (21.1458, 79.0882),
}


@dataclass
class Hub:
    hub_id: str
    hub_name: str
    city: str
    latitude: float
    longitude: float
    free_pallets: int
    backup_trucks: int


HUB_LIST = [
    Hub("HUB-LNV", "Lonavala Cold Hub", "Lonavala", 18.7546, 73.4062, 14, 1),
    Hub("HUB-PNV", "Panvel Pharma Cold Store", "Panvel", 18.9894, 73.1175, 6, 2),
    Hub("HUB-KNL", "Kurnool Reefer Point", "Kurnool", 15.8281, 78.0373, 20, 1),
    Hub("HUB-ATP", "Anantapur Cold Hub", "Anantapur", 14.6819, 77.6006, 9, 0),
    Hub("HUB-UDR", "Udaipur Cold Store", "Udaipur", 24.5854, 73.7125, 11, 1),
    Hub("HUB-VJA", "Vijayawada Cold Hub", "Vijayawada", 16.5062, 80.6480, 16, 1),
    Hub("HUB-NLR", "Nellore Seafood Freezers", "Nellore", 14.4426, 79.9865, 25, 2),
    Hub("HUB-SLM", "Salem Cold Hub", "Salem", 11.6643, 78.1460, 8, 1),
    Hub("HUB-AGR", "Agra Dairy Cold Store", "Agra", 27.1767, 78.0081, 30, 1),
    Hub("HUB-BLS", "Balasore Cold Hub", "Balasore", 21.4934, 86.9135, 12, 0),
    Hub("HUB-BTL", "Betul Pharma Cold Store", "Betul", 21.9050, 77.8960, 7, 1),
]


@dataclass
class Truck:
    truck_id: str
    origin: str
    destination: str
    customer: str
    cargo_type: str
    cargo_value_inr: float
    temp_min_c: float
    temp_max_c: float
    excursion_allowance_min: int
    setpoint_c: float
    progress: float  # 0..1 along the route
    speed_kph: float
    shipment_id: str = ""
    cargo_temp_c: float = 0.0
    door_open: bool = False
    compressor_ok: bool = True
    phase: float = field(default_factory=lambda: random.uniform(0, 6.28))


def fleet() -> list[Truck]:
    return [
        Truck("TRK-104", "Pune", "Mumbai", "Mumbai Municipal Immunisation Programme",
              "Covid-19 and measles vaccines (2-8 C)", 18_000_000, 2.0, 8.0, 5, 5.0, 0.42, 52),
        Truck("TRK-118", "Hyderabad", "Bengaluru", "Bengaluru Hospital Pharmacy Network",
              "Insulin pens (2-8 C)", 9_500_000, 2.0, 8.0, 10, 4.8, 0.35, 58),
        Truck("TRK-131", "Ahmedabad", "Jaipur", "Jaipur Oncology Centre",
              "Monoclonal antibody biologics (2-8 C)", 32_000_000, 2.0, 8.0, 10, 5.2, 0.55, 55),
        Truck("TRK-221", "Visakhapatnam", "Chennai", "Chennai Seafood Exports",
              "Frozen shrimp for export (-25 to -15 C)", 6_200_000, -25.0, -15.0, 20, -20.0, 0.48, 50),
        Truck("TRK-236", "Chennai", "Kochi", "Kochi Quick Commerce Dark Stores",
              "Ice cream (-25 to -18 C)", 1_400_000, -25.0, -18.0, 15, -22.0, 0.30, 54),
        Truck("TRK-305", "Delhi", "Lucknow", "Lucknow Dairy Retail",
              "Fresh milk and paneer (1-6 C)", 850_000, 1.0, 6.0, 30, 3.5, 0.25, 60),
        Truck("TRK-312", "Kolkata", "Bhubaneswar", "Bhubaneswar Fish Market",
              "Frozen fish (-22 to -15 C)", 2_300_000, -22.0, -15.0, 20, -18.5, 0.60, 48),
        Truck("TRK-340", "Indore", "Nagpur", "Nagpur District Health Office",
              "Rotavirus vaccines (2-8 C)", 7_800_000, 2.0, 8.0, 10, 5.0, 0.40, 53),
    ]


def haversine_km(a: tuple[float, float], b: tuple[float, float]) -> float:
    lat1, lon1, lat2, lon2 = map(math.radians, (*a, *b))
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 6371 * 2 * math.asin(math.sqrt(h))


def position(t: Truck) -> tuple[float, float]:
    (la1, lo1), (la2, lo2) = CITIES[t.origin], CITIES[t.destination]
    return la1 + (la2 - la1) * t.progress, lo1 + (lo2 - lo1) * t.progress


def route_km(t: Truck) -> float:
    return haversine_km(CITIES[t.origin], CITIES[t.destination]) * ROAD_FACTOR


def nearest_hub(pos: tuple[float, float]) -> tuple[Hub, float]:
    hub = min(HUB_LIST, key=lambda h: haversine_km(pos, (h.latitude, h.longitude)))
    return hub, haversine_km(pos, (hub.latitude, hub.longitude)) * ROAD_FACTOR


class Fleet:
    """The simulation itself, separate from Kafka so it runs deterministically from a seed."""

    def __init__(self, run_id: str, fail_after_min: float, ambient_c: float = 32.0):
        self.trucks = fleet()
        for n, t in enumerate(self.trucks, 1):
            t.shipment_id = f"SHP-{run_id}-{n:02d}"
            t.cargo_temp_c = t.setpoint_c
        self.fail_at = fail_after_min * 60
        self.door_at = (fail_after_min + 3) * 60
        self.lonavala_full_at = (fail_after_min + 4) * 60
        self.ambient_c = ambient_c

    def step(self, elapsed: float) -> list[dict]:
        if elapsed >= self.lonavala_full_at:
            HUB_LIST[0].free_pallets = 2  # Lonavala fills with other drop-offs: the agent must adapt
        readings = []
        for t in self.trucks:
            failing = t.truck_id == "TRK-104" and elapsed >= self.fail_at
            t.compressor_ok = not failing
            t.door_open = t.truck_id == "TRK-221" and self.door_at <= elapsed < self.door_at + 90
            ambient = self.ambient_c + random.gauss(0, 0.6)
            if failing:
                # The hold drifts toward the outside air: roughly +0.8 C a minute at first.
                t.cargo_temp_c += 0.03 * (ambient - t.cargo_temp_c) * READING_SECONDS / 60 + random.gauss(0, 0.02)
            elif t.door_open:
                t.cargo_temp_c += 0.5 * READING_SECONDS / 60 + random.gauss(0, 0.02)
            else:
                # Thermostat pulls back to setpoint with a small defrost-cycle wave.
                target = t.setpoint_c + 0.15 * math.sin(t.phase + elapsed / 90)
                t.cargo_temp_c += (target - t.cargo_temp_c) * 0.08 + random.gauss(0, 0.05)
            speed = max(0.0, 0.0 if t.door_open else t.speed_kph + random.gauss(0, 2.5))
            t.progress = min(0.98, t.progress + speed * READING_SECONDS / 3600 / route_km(t))
            pos = position(t)
            hub, hub_km = nearest_hub(pos)
            amps = 0.0 if failing else (7.6 + random.gauss(0, 0.35)) * (1.15 if t.door_open else 1.0)
            readings.append({
                "truck_id": t.truck_id, "shipment_id": t.shipment_id,
                "cargo_temp_c": round(t.cargo_temp_c, 3), "ambient_temp_c": round(ambient, 2),
                "compressor_amps": round(amps, 2), "door_open": t.door_open,
                "latitude": round(pos[0], 5), "longitude": round(pos[1], 5), "speed_kph": round(speed, 1),
                "km_to_destination": round(route_km(t) * (1 - t.progress), 1),
                "nearest_hub_id": hub.hub_id, "km_to_nearest_hub": round(hub_km, 1),
            })
        return readings

    def manifests(self) -> list[dict]:
        return [{
            "shipment_id": t.shipment_id, "truck_id": t.truck_id, "customer": t.customer,
            "cargo_type": t.cargo_type, "cargo_value_inr": t.cargo_value_inr,
            "temp_min_c": t.temp_min_c, "temp_max_c": t.temp_max_c,
            "excursion_allowance_min": t.excursion_allowance_min,
            "origin": t.origin, "destination": t.destination,
        } for t in self.trucks]

    @staticmethod
    def hubs() -> list[dict]:
        return [h.__dict__.copy() for h in HUB_LIST]


class KafkaSink:
    def __init__(self, card: dict[str, str]):
        def need(key: str) -> str:
            if not card.get(key):
                sys.exit(f"Credential card is missing {key}. Run `uv run deploy` first.")
            return card[key]

        bootstrap = need("F1_KAFKA_BOOTSTRAP").split("://", 1)[-1]
        self.sr = SchemaRegistryClient({
            "url": need("F1_SCHEMA_REGISTRY_URL"),
            "basic.auth.user.info": f"{need('F1_SR_API_KEY')}:{need('F1_SR_API_SECRET')}",
        })
        self.ser = AvroSerializer(self.sr, schema_str=None,
                                  conf={"auto.register.schemas": False, "use.latest.version": True})
        self.producer = Producer({
            "bootstrap.servers": bootstrap, "security.protocol": "SASL_SSL", "sasl.mechanisms": "PLAIN",
            "sasl.username": need("F1_KAFKA_API_KEY"), "sasl.password": need("F1_KAFKA_API_SECRET"),
            "linger.ms": 20,
        })
        self._key_shape: dict[str, str | None] = {}

    def _key(self, topic: str, value: str) -> bytes:
        """Encode an upsert key the way Flink registered it: a bare string or a one-field record."""
        if topic not in self._key_shape:
            import json

            parsed = json.loads(self.sr.get_latest_version(f"{topic}-key").schema.schema_str)
            is_record = isinstance(parsed, dict) and parsed.get("type") == "record"
            self._key_shape[topic] = parsed["fields"][0]["name"] if is_record else None
        name = self._key_shape[topic]
        return self.ser({name: value} if name else value, SerializationContext(topic, MessageField.KEY))

    def send(self, topic: str, row: dict, key: str, upsert: bool = False) -> None:
        self.producer.produce(
            topic,
            key=self._key(topic, key) if upsert else key.encode("utf-8"),
            value=self.ser(row, SerializationContext(topic, MessageField.VALUE)),
        )

    def flush(self) -> None:
        self.producer.poll(0)


def main() -> None:
    parser = argparse.ArgumentParser(description="Stream the ColdChain Sentinel refrigerated fleet to Confluent Cloud")
    parser.add_argument("--creds", help="Credential card (default: the one `uv run deploy` wrote)")
    parser.add_argument("--seed", type=int, default=7, help="Random seed (default 7)")
    parser.add_argument("--minutes", type=float, default=30, help="How long to run (default 30)")
    parser.add_argument("--fail-after-min", type=float, default=6,
                        help="Minutes until TRK-104's compressor fails (default 6; the detector needs ~4 to learn)")
    parser.add_argument("--run-id", help="Shipment id prefix (default: from the clock, so each run is fresh)")
    args = parser.parse_args()

    random.seed(args.seed)
    run_id = args.run_id or time.strftime("%H%M")
    path, card = load_card(args.creds)
    print(f"Credential card: {path}")
    sim = Fleet(run_id, args.fail_after_min)
    sink = KafkaSink(card)

    start = time.time()
    last_heartbeat = -HEARTBEAT_SECONDS
    tick = 0
    print(f"Run {run_id}: 8 trucks, compressor failure on TRK-104 at minute {args.fail_after_min:g}. Ctrl-C stops.")
    try:
        while (elapsed := time.time() - start) < args.minutes * 60:
            now_ms = int(time.time() * 1000)
            if elapsed - last_heartbeat >= HEARTBEAT_SECONDS:
                for m in sim.manifests():
                    sink.send(SHIPMENTS, {**m, "event_time": now_ms}, m["shipment_id"], upsert=True)
                for h in sim.hubs():
                    sink.send(HUBS, {**h, "event_time": now_ms}, h["hub_id"], upsert=True)
                last_heartbeat = elapsed
            for r in sim.step(elapsed):
                sink.send(TELEMETRY, {**r, "event_time": now_ms}, r["truck_id"])
            sink.flush()
            if tick % 15 == 0:
                t104 = next(t for t in sim.trucks if t.truck_id == "TRK-104")
                print(f"  t+{elapsed / 60:4.1f} min  TRK-104 hold {t104.cargo_temp_c:5.2f} C  "
                      f"compressor {'OK' if t104.compressor_ok else 'FAILED'}", flush=True)
            tick += 1
            time.sleep(max(0.0, start + tick * READING_SECONDS - time.time()))
    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        sink.producer.flush(10)


if __name__ == "__main__":
    main()
