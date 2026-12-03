"""``uv run coldchain-setup``: create the ColdChain Sentinel pipeline in Confluent Cloud for Apache Flink.

Runs docs/cold-chain/sql/01-04 in order with the keys on the credential card:
  01  source tables  reefer_telemetry, shipments, cold_hubs
  02  shipment_health   (temporal joins + 20 s windows + ML_DETECT_ANOMALIES)
  03  cold_chain_guardian  (CREATE AGENT on Claude hosted in Confluent)
  04  guardian_actions  (AI_RUN_AGENT on every unhealthy window)

  uv run coldchain-setup            # everything
  uv run coldchain-setup --only 01  # one step
  uv run coldchain-setup --lightning  # serve the lab's topics as Lightning Tables (and to agents over RTCE/MCP)
  uv run coldchain-setup --reset    # stop the lab's Flink jobs, drop its tables and agent, then recreate
"""

from __future__ import annotations

import argparse
from pathlib import Path

import requests

from scripts.pit_decisions.card import load_card
from scripts.pit_decisions.sql_shell import FlinkSession, run_file, run_statement

SQL_DIR = Path(__file__).resolve().parents[2] / "docs" / "cold-chain" / "sql"
STEPS = ["01-sources.sql", "02-shipment-health.sql", "03-agent.sql", "04-guardian-actions.sql"]
DROPS = [
    "DROP TABLE IF EXISTS `guardian_actions`",
    "DROP AGENT IF EXISTS `cold_chain_guardian`",
    "DROP TABLE IF EXISTS `shipment_health`",
    "DROP TABLE IF EXISTS `shipments`",  # recreated by 01; the simulator republishes every manifest
]
# Statement names in the Console: coldchain-<step>-<time>-<n>
STEP_NAMES = {"01": "coldchain-sources", "02": "coldchain-shipment-health", "03": "coldchain-agent",
              "04": "coldchain-guardian-actions"}
LAB_SINKS = ("CREATE TABLE `shipment_health`", "CREATE TABLE `guardian_actions`")


def stop_lab_statements(session: FlinkSession) -> None:
    """Delete this lab's running Flink jobs so its tables can be dropped. Other labs' jobs are left alone."""
    url = f"{session.base}?page_size=100"
    while url:
        body = requests.get(url, auth=session.auth, timeout=30).json()
        for st in body.get("data", []):
            phase = st.get("status", {}).get("phase")
            sql = st.get("spec", {}).get("statement", "")
            if phase in ("RUNNING", "PENDING") and any(sink in sql for sink in LAB_SINKS):
                print(f"  stopping {st['name']}")
                session.stop(st["name"])
        url = body.get("metadata", {}).get("next") or ""


LIGHTNING_TOPICS = {
    "guardian_actions": "Cold Chain Guardian decisions: one action per unhealthy shipment window",
    "cold_hubs": "Partner cold-storage hubs with live free pallets and backup trucks",
    "shipment_health": "20-second shipment health windows with anomaly flags and time out of range",
    "shipments": "Shipment manifests: cargo, value, safe temperature range",
}


def enable_lightning() -> None:
    from scripts import setup_rtce as rtce

    creds_file = rtce._find_credentials_file()
    creds = rtce._load_env_file(creds_file)
    rtce.ensure_global_key(creds_file, creds)
    key, secret = creds.get(rtce._CRED_KEY, ""), creds.get(rtce._CRED_SECRET, "")
    infra = rtce._get_infra(creds_file)
    for topic, description in LIGHTNING_TOPICS.items():
        ok = rtce._enable_rtce_topic(key, secret, infra, topic, description)
        print(f"  {'OK ' if ok else 'FAILED'} Lightning Table + RTCE on {topic}")
    print("Phases:", rtce.rtce_topic_phases(key, secret, infra))


def main() -> None:
    parser = argparse.ArgumentParser(description="Create the ColdChain Sentinel Flink pipeline")
    parser.add_argument("--creds", help="Credential card (default: the one `uv run deploy` wrote)")
    parser.add_argument("--only", help="Run one step: 01, 02, 03 or 04")
    parser.add_argument("--lightning", action="store_true", help="Enable Lightning Tables on the lab's topics")
    parser.add_argument("--reset", action="store_true", help="Stop the lab's jobs and drop its tables and agent first")
    args = parser.parse_args()

    if args.lightning:
        enable_lightning()
        return
    _, card = load_card(args.creds)
    session = FlinkSession(card)
    if args.reset:
        stop_lab_statements(session)
        session.name_prefix = "coldchain-reset"
        for sql in DROPS:
            run_statement(session, sql)
    steps = [s for s in STEPS if not args.only or s.startswith(args.only)]
    for step in steps:
        print(f"\n== {step}")
        session.name_prefix = STEP_NAMES[step[:2]]
        code = run_file(session, SQL_DIR / step)
        if code:
            raise SystemExit(code)
    print("\nPipeline created. Start the fleet with `uv run coldchain-sim` and the control tower with "
          "`uv run coldchain-dashboard`.")


if __name__ == "__main__":
    main()
