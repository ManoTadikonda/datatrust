#!/usr/bin/env python3
"""Reproducible benchmarks.

Every number in the README comes from this script. It records the machine,
the commit, and the exact command alongside the results, because a throughput
figure without its hardware context is not a measurement — it is a decoration.

Usage:
    python benchmarks/run.py                 # default sizes
    python benchmarks/run.py --sizes 1000000 # one large run
    python benchmarks/run.py --json out.json
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import platform
import statistics
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

# Silence per-batch logs before anything configures logging. A benchmark that
# emits a log line per batch measures the logger as much as the pipeline.
os.environ.setdefault("DATATRUST_LOG_LEVEL", "CRITICAL")

from datatrust.config import Profile, Settings  # noqa: E402
from datatrust.contracts.base import EventType  # noqa: E402
from datatrust.ingestion import MemoryBroker  # noqa: E402
from datatrust.ingestion.pipeline import IngestionPipeline  # noqa: E402
from datatrust.lab import run_all  # noqa: E402
from datatrust.simulation import EventGenerator, GeneratorConfig  # noqa: E402
from datatrust.storage import MemoryRepository  # noqa: E402


@dataclass
class Measurement:
    name: str
    size: int
    seconds: float
    throughput: float
    detail: dict[str, Any]


def _machine() -> dict[str, Any]:
    """Hardware and software context. A benchmark without it is meaningless."""
    cpu = platform.processor() or "unknown"
    with contextlib.suppress(OSError, subprocess.SubprocessError):
        cpu = (
            subprocess.run(
                ["sysctl", "-n", "machdep.cpu.brand_string"],
                capture_output=True,
                text=True,
                check=False,
                timeout=5,
            ).stdout.strip()
            or cpu
        )

    try:
        commit = (
            subprocess.run(
                ["git", "rev-parse", "--short", "HEAD"],
                cwd=ROOT,
                capture_output=True,
                text=True,
                check=False,
                timeout=5,
            ).stdout.strip()
            or "unknown"
        )
    except (OSError, subprocess.SubprocessError):
        commit = "unknown"

    return {
        "cpu": cpu,
        "platform": platform.platform(),
        "python": platform.python_version(),
        "commit": commit,
        "profile": "lightweight (in-process broker and store)",
        "measured_at": datetime.now(UTC).isoformat(),
    }


def bench_generation(size: int, *, repeats: int = 3) -> Measurement:
    """Synthetic event generation."""
    timings: list[float] = []
    for _ in range(repeats):
        generator = EventGenerator(GeneratorConfig(seed=1))
        started = time.perf_counter()
        generator.generate(size)
        timings.append(time.perf_counter() - started)

    best = min(timings)
    return Measurement(
        name="generation",
        size=size,
        seconds=round(best, 4),
        throughput=round(size / best, 0),
        detail={
            "repeats": repeats,
            "median_seconds": round(statistics.median(timings), 4),
            "note": "best of repeats; the generator is single-threaded and CPU bound",
        },
    )


def bench_ingestion(size: int, *, batch_size: int = 1000) -> Measurement:
    """End-to-end ingestion: decode, validate, classify, persist, checkpoint."""
    settings = Settings(
        profile=Profile.LIGHTWEIGHT,
        pg_password="bench",
        kafka_batch_size=batch_size,
        log_level="CRITICAL",
    )
    broker = MemoryBroker()
    topic = settings.topic(EventType.ORDER.value)
    broker.create_topics([topic], partitions=3)

    generator = EventGenerator(GeneratorConfig(seed=3))
    envelopes: list[Any] = []
    while len(envelopes) < size:
        envelopes.extend(e for e in generator.generate(size * 3) if e.event_type is EventType.ORDER)
    envelopes = envelopes[:size]

    producer = broker.producer()
    for envelope in envelopes:
        producer.send(topic, envelope.model_dump_json().encode(), key=envelope.entity_id.encode())

    consumer = broker.consumer("bench")
    consumer.subscribe([topic])
    repository = MemoryRepository()
    pipeline = IngestionPipeline(
        consumer=consumer,
        repository=repository,
        topic=topic,
        consumer_group="bench",
        settings=settings,
    )

    started = time.perf_counter()
    outcomes = pipeline.run()
    elapsed = time.perf_counter() - started

    accepted = sum(outcome.accepted_count for outcome in outcomes)
    latencies = [o.duration_ms for o in outcomes if o.duration_ms is not None]
    return Measurement(
        name="ingestion",
        size=size,
        seconds=round(elapsed, 4),
        throughput=round(size / elapsed, 0),
        detail={
            "batches": len(outcomes),
            "batch_size": batch_size,
            "accepted": accepted,
            "median_batch_ms": round(statistics.median(latencies), 2) if latencies else None,
            "p95_batch_ms": (
                round(sorted(latencies)[int(len(latencies) * 0.95) - 1], 2)
                if len(latencies) >= 20
                else None
            ),
        },
    )


def bench_replay(size: int) -> Measurement:
    """Redelivery of an already-ingested stream: the idempotency path."""
    settings = Settings(
        profile=Profile.LIGHTWEIGHT,
        pg_password="bench",
        kafka_batch_size=1000,
        log_level="CRITICAL",
    )
    broker = MemoryBroker()
    topic = settings.topic(EventType.ORDER.value)
    broker.create_topics([topic], partitions=3)

    generator = EventGenerator(GeneratorConfig(seed=5))
    envelopes: list[Any] = []
    while len(envelopes) < size:
        envelopes.extend(e for e in generator.generate(size * 3) if e.event_type is EventType.ORDER)
    envelopes = envelopes[:size]

    producer = broker.producer()
    for envelope in envelopes:
        producer.send(topic, envelope.model_dump_json().encode(), key=envelope.entity_id.encode())

    consumer = broker.consumer("bench")
    consumer.subscribe([topic])
    repository = MemoryRepository()
    pipeline = IngestionPipeline(
        consumer=consumer,
        repository=repository,
        topic=topic,
        consumer_group="bench",
        settings=settings,
    )
    pipeline.run()
    stored_first = len(repository.raw_events)

    # Redeliver everything, as an at-least-once replay would.
    for envelope in envelopes:
        producer.send(topic, envelope.model_dump_json().encode(), key=envelope.entity_id.encode())

    started = time.perf_counter()
    outcomes = pipeline.run()
    elapsed = time.perf_counter() - started

    duplicates = sum(outcome.duplicate_count for outcome in outcomes)
    return Measurement(
        name="replay",
        size=size,
        seconds=round(elapsed, 4),
        throughput=round(size / elapsed, 0),
        detail={
            "duplicates_absorbed": duplicates,
            "rows_before": stored_first,
            "rows_after": len(repository.raw_events),
            "rows_added_by_replay": len(repository.raw_events) - stored_first,
        },
    )


def bench_failure_lab() -> Measurement:
    """The eight scenarios, end to end."""
    started = time.perf_counter()
    results = run_all()
    elapsed = time.perf_counter() - started
    passed = sum(1 for r in results if r.status.value == "PASSED")
    return Measurement(
        name="failure_lab",
        size=len(results),
        seconds=round(elapsed, 4),
        throughput=round(len(results) / elapsed, 2),
        detail={
            "passed": passed,
            "total": len(results),
            "assertions": sum(len(r.assertions) for r in results),
            "per_scenario_ms": {r.scenario_id: r.duration_ms for r in results},
        },
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--sizes",
        type=int,
        nargs="+",
        default=[10_000, 100_000],
        help="Event counts to measure. 1000000 is the spec's largest target.",
    )
    parser.add_argument("--json", type=Path, help="Write results to this file.")
    parser.add_argument("--skip-lab", action="store_true", help="Skip the Failure Lab run.")
    args = parser.parse_args()

    machine = _machine()
    print("machine:")
    for key, value in machine.items():
        print(f"  {key}: {value}")
    print()

    measurements: list[Measurement] = []
    for size in args.sizes:
        for bench in (bench_generation, bench_ingestion, bench_replay):
            measurement = bench(size)
            measurements.append(measurement)
            print(
                f"  {measurement.name:<12} {size:>9,} events  "
                f"{measurement.seconds:>8.3f}s  {measurement.throughput:>10,.0f} ev/s"
            )

    if not args.skip_lab:
        lab = bench_failure_lab()
        measurements.append(lab)
        print(
            f"\n  {lab.name:<12} {lab.detail['passed']}/{lab.detail['total']} scenarios  "
            f"{lab.seconds:.3f}s  {lab.detail['assertions']} assertions"
        )

    if args.json:
        payload = {"machine": machine, "measurements": [asdict(m) for m in measurements]}
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(json.dumps(payload, indent=2))
        print(f"\nwrote {args.json}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
