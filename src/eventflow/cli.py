"""Reproducible local commands and explicit, opt-in interruption injection."""

import argparse
import asyncio
import json
import logging
import os
import time
from datetime import UTC, datetime
from pathlib import Path

from eventflow.contracts import parse_timestamp
from eventflow.engine import CrashAfterCommit, FaultPlan, Settings, drain, process_once, produce
from eventflow.reporting import export_evidence, report
from eventflow.storage import initialize, replay
from eventflow.synthetic import SCENARIOS, build_scenario

REFERENCE = datetime(2026, 12, 27, 12, tzinfo=UTC)
DEMO_SETTINGS = Settings(base_delay=0.01, max_delay=0.04, lease_seconds=0.05)


async def demonstrate(workspace: Path) -> dict:
    if workspace.exists():
        raise FileExistsError("Demo workspace must be new")
    workspace.mkdir(parents=True)
    reports = {}
    for name in SCENARIOS:
        database = workspace / f"{name}.sqlite"
        events = build_scenario(name, REFERENCE)
        (workspace / f"{name}.json").write_text(
            json.dumps(events, indent=2) + "\n", encoding="utf-8"
        )
        ids = await produce(database, events)
        faults = FaultPlan()
        payment = next((e for e in events if e["event_type"] == "payment.approved"), None)
        if name == "temporary_failure":
            faults.transient_attempts[payment["event_id"]] = 2
        if name == "replay":
            faults.permanent_events.add(payment["event_id"])
        if name == "recovery":
            try:
                process_once(database, DEMO_SETTINGS, crash_after_commit=True)
            except CrashAfterCommit:
                pass
        await drain(database, DEMO_SETTINGS, faults)
        if name == "replay":
            before = report(database)
            rejected = next(d for d in before["dlq"] if d["reason"] == "injected_permanent_failure")
            replay(database, rejected["delivery_id"], rejected["reason"], time.time())
            # Downstream gaps were exhausted while the payment was dead-lettered.
            for letter in before["dlq"]:
                if letter["delivery_id"] != rejected["delivery_id"]:
                    replay(database, letter["delivery_id"], letter["reason"], time.time())
            await drain(database, DEMO_SETTINGS)
            # Publish all immutable events again: effects remain single despite repeated delivery.
            await produce(database, events)
            await drain(database, DEMO_SETTINGS)
        reports[name] = report(database)
        if not ids or reports[name]["reconciliation"]["unsettled_deliveries"]:
            raise RuntimeError("Demonstration did not settle")
    export_evidence(reports, workspace / "public")
    (workspace / "results.json").write_text(json.dumps(reports, indent=2) + "\n", encoding="utf-8")
    return reports


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(description="Durable local commerce event processing")
    sub = parser.add_subparsers(dest="command", required=True)
    demo = sub.add_parser("demo")
    demo.add_argument("--workspace", type=Path, required=True)
    gen = sub.add_parser("generate")
    gen.add_argument("--scenario", choices=SCENARIOS, default="normal")
    gen.add_argument("--output", type=Path, required=True)
    gen.add_argument("--reference", type=parse_timestamp, default=REFERENCE)
    for command in ("produce", "consume", "report", "replay"):
        cmd = sub.add_parser(command)
        cmd.add_argument("--database", type=Path, required=True)
        if command == "produce":
            cmd.add_argument("--input", type=Path, required=True)
        if command == "consume":
            cmd.add_argument("--lease-seconds", type=float, default=30)
            cmd.add_argument(
                "--crash-after-commit",
                action="store_true",
                help="Local fault injection: exits 17 after commit, before ack",
            )
        if command == "replay":
            cmd.add_argument("--delivery-id", type=int, required=True)
            cmd.add_argument("--expected-reason", required=True)
    args = parser.parse_args()
    try:
        if args.command == "demo":
            result = asyncio.run(demonstrate(args.workspace))
        elif args.command == "generate":
            with args.output.open("x", encoding="utf-8") as stream:
                json.dump(build_scenario(args.scenario, args.reference), stream, indent=2)
            result = {"generated": args.scenario}
        elif args.command == "produce":
            events = json.loads(args.input.read_text(encoding="utf-8"))
            if not isinstance(events, list):
                raise ValueError("Input must be an event array")
            result = {"delivery_ids": asyncio.run(produce(args.database, events))}
        elif args.command == "consume":
            initialize(args.database)
            settings = Settings(lease_seconds=args.lease_seconds)
            if args.crash_after_commit:
                try:
                    process_once(args.database, settings, crash_after_commit=True)
                except CrashAfterCommit:
                    os._exit(17)
            asyncio.run(drain(args.database, settings))
            result = report(args.database)
        elif args.command == "replay":
            replay(args.database, args.delivery_id, args.expected_reason, time.time())
            result = {"replay_scheduled": args.delivery_id}
        else:
            result = report(args.database)
        print(json.dumps(result, indent=2))
        return 0
    except Exception as exc:
        print(json.dumps({"event": "command_error", "error_type": type(exc).__name__}))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
