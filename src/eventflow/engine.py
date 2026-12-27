"""Bounded async producer/consumer orchestration over durable delivery leases."""

import asyncio
import json
import logging
import math
import time
from dataclasses import dataclass, field
from pathlib import Path

from eventflow.contracts import ContractError, validate
from eventflow.processor import PermanentFailure, TransientFailure, apply
from eventflow.storage import claim, finish, initialize, next_due, publish

LOG = logging.getLogger("eventflow")


@dataclass(frozen=True)
class Settings:
    max_attempts: int = 5
    base_delay: float = 0.1
    max_delay: float = 2.0
    lease_seconds: float = 30.0
    late_after: float = 3600.0

    def __post_init__(self):
        if type(self.max_attempts) is not int or not 1 <= self.max_attempts <= 20:
            raise ValueError("max_attempts must be between 1 and 20")
        for value in (self.base_delay, self.max_delay, self.lease_seconds, self.late_after):
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
                or value <= 0
            ):
                raise ValueError("Timing settings must be finite and positive")
        if self.max_delay < self.base_delay:
            raise ValueError("max_delay must be at least base_delay")

    def delay(self, attempt: int) -> float:
        return min(self.max_delay, self.base_delay * 2 ** (attempt - 1))


@dataclass
class FaultPlan:
    """Explicit local fault injection, never inferred from event payloads."""

    transient_attempts: dict[str, int] = field(default_factory=dict)
    permanent_events: set[str] = field(default_factory=set)


class CrashAfterCommit(RuntimeError):
    pass


async def produce(database: Path, events: list[dict]) -> list[int]:
    initialize(database)
    ids = []
    for event in events:
        ids.append(await asyncio.to_thread(publish, database, event, time.time()))
    return ids


def process_once(
    database: Path,
    settings: Settings,
    faults: FaultPlan | None = None,
    *,
    now: float | None = None,
    crash_after_commit: bool = False,
) -> bool:
    fixed_time = now
    now = time.time() if now is None else now
    delivery = claim(database, now, settings.lease_seconds)
    if delivery is None:
        return False
    try:
        raw = validate(json.loads(delivery["body"]))
        event_id = raw["event_id"]
        if faults and event_id in faults.permanent_events:
            raise PermanentFailure("injected_permanent_failure")
        if faults and delivery["attempts"] <= faults.transient_attempts.get(event_id, 0):
            raise TransientFailure("injected_temporary_failure")
        outcome = apply(database, delivery, now, settings.late_after)
    except (ContractError, PermanentFailure) as exc:
        reason = exc.code if isinstance(exc, ContractError) else str(exc)
        finish(database, delivery, time.time() if fixed_time is None else now, reason=reason)
        outcome = "dead"
    except TransientFailure as exc:
        reason = str(exc)
        delay = (
            settings.delay(delivery["attempts"])
            if delivery["attempts"] < settings.max_attempts
            else None
        )
        finish(
            database,
            delivery,
            time.time() if fixed_time is None else now,
            reason=reason,
            retry_after=delay,
        )
        outcome = "retry" if delay is not None else "dead"
    else:
        if crash_after_commit:
            raise CrashAfterCommit(
                "Injected interruption after atomic effects, before acknowledgement"
            )
        finish(database, delivery, time.time() if fixed_time is None else now, kind=outcome)
    LOG.info(
        json.dumps(
            {
                "event": "delivery_assessed",
                "delivery_id": delivery["id"],
                "attempt": delivery["attempts"],
                "outcome": outcome,
            }
        )
    )
    return True


async def drain(
    database: Path,
    settings: Settings | None = None,
    faults: FaultPlan | None = None,
    max_seconds: float = 30,
) -> None:
    settings = settings or Settings()
    started = time.monotonic()
    while True:
        if time.monotonic() - started > max_seconds:
            raise TimeoutError("Drain deadline reached; pending messages remain durable")
        if await asyncio.to_thread(process_once, database, settings, faults):
            continue
        due = await asyncio.to_thread(next_due, database)
        if due is None:
            return
        await asyncio.sleep(min(0.1, max(0.001, due - time.time())))
