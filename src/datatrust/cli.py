"""Command line interface.

`datatrust ingest run` is the worker container's entrypoint. `datatrust demo`
runs the whole loop in one process with no broker and no database, which is
the fastest way to see the system work on a machine that cannot start the
stack.
"""

from __future__ import annotations

from typing import Annotated

import typer
from rich.console import Console
from rich.table import Table

from datatrust.config import Profile, get_settings
from datatrust.contracts.base import EventType
from datatrust.logging import configure_logging, get_logger

app = typer.Typer(
    name="datatrust",
    help="A fault-tolerant data reliability platform.",
    no_args_is_help=True,
    add_completion=False,
)
ingest_app = typer.Typer(help="Ingestion worker commands.", no_args_is_help=True)
app.add_typer(ingest_app, name="ingest")
lab_app = typer.Typer(help="Failure Lab: reproducible failure injection.", no_args_is_help=True)
app.add_typer(lab_app, name="lab")

console = Console()
logger = get_logger(__name__)

ALL_TOPICS = [event_type.value for event_type in EventType]


@app.command()
def version() -> None:
    """Print the version."""
    from datatrust import __version__

    console.print(f"datatrust {__version__}")


@app.command()
def config() -> None:
    """Show the resolved configuration, with secrets redacted."""
    settings = get_settings()
    table = Table(title="DataTrust configuration", show_lines=False)
    table.add_column("setting", style="cyan")
    table.add_column("value")

    for name, value in settings.model_dump().items():
        shown = "***" if "password" in name else str(value)
        table.add_row(name, shown)
    console.print(table)


@ingest_app.command("topics")
def create_topics(
    partitions: Annotated[int, typer.Option(help="Partitions per topic.")] = 0,
) -> None:
    """Create the event topics. Safe to re-run."""
    from datatrust.ingestion.kafka import KafkaBroker

    settings = get_settings()
    configure_logging(settings)
    broker = KafkaBroker(settings)
    topics = [settings.topic(name) for name in ALL_TOPICS]
    broker.create_topics(topics, partitions=partitions or settings.kafka_partitions)
    console.print(f"[green]ensured {len(topics)} topic(s)[/green]")


@ingest_app.command("run")
def run_ingestion(
    event_type: Annotated[
        str, typer.Option(help="Which event topic to consume.")
    ] = EventType.ORDER.value,
    max_batches: Annotated[
        int, typer.Option(help="Stop after N batches. 0 means run forever.")
    ] = 0,
) -> None:
    """Consume a topic and land events durably."""
    from datatrust.ingestion.kafka import KafkaBroker
    from datatrust.ingestion.pipeline import IngestionPipeline
    from datatrust.storage.repository import PostgresRepository

    settings = get_settings()
    configure_logging(settings)

    topic = settings.topic(event_type)
    broker = KafkaBroker(settings)
    consumer = broker.consumer()
    consumer.subscribe([topic])

    repository = PostgresRepository(settings)
    pipeline = IngestionPipeline(
        consumer=consumer,
        repository=repository,
        topic=topic,
        settings=settings,
    )

    # Close the crash window before reading anything new: if our durable
    # checkpoint is ahead of the broker, re-commit rather than replay.
    advanced = pipeline.reconcile_offsets()
    if advanced:
        console.print(f"[yellow]reconciled offsets on {len(advanced)} partition(s)[/yellow]")

    try:
        if max_batches:
            pipeline.run(max_batches=max_batches)
        else:
            while True:
                pipeline.run_once()
    except KeyboardInterrupt:
        console.print("\n[yellow]stopping[/yellow]")
    finally:
        consumer.close()
        repository.close()


@app.command()
def demo(
    events: Annotated[int, typer.Option(help="How many events to generate.")] = 2000,
    seed: Annotated[int, typer.Option(help="Generator seed.")] = 20260101,
    corrupt: Annotated[int, typer.Option(help="Inject N malformed events to show quarantine.")] = 5,
) -> None:
    """Run the whole loop in one process, with no broker and no database.

    Uses the in-memory broker and repository, which enforce the same
    invariants as Kafka and PostgreSQL do.
    """
    import json

    from datatrust.config import Settings
    from datatrust.ingestion import MemoryBroker
    from datatrust.ingestion.pipeline import IngestionPipeline
    from datatrust.simulation import EventGenerator, GeneratorConfig
    from datatrust.storage import MemoryRepository

    settings = Settings(profile=Profile.LIGHTWEIGHT, sim_seed=seed, pg_password="unused")
    configure_logging(settings)

    broker = MemoryBroker()
    topic = settings.topic(EventType.ORDER.value)
    broker.create_topics([topic], partitions=settings.kafka_partitions)

    generator = EventGenerator(GeneratorConfig(seed=seed))
    envelopes = [e for e in generator.generate(events) if e.event_type is EventType.ORDER]

    producer = broker.producer()
    for envelope in envelopes:
        producer.send(topic, envelope.model_dump_json().encode(), key=envelope.entity_id.encode())

    # A few deliberately broken records, so quarantine has something to hold.
    for index in range(corrupt):
        broken = json.loads(envelopes[index].model_dump_json())
        del broken["payload"]["customer_id"]
        producer.send(topic, json.dumps(broken).encode(), key=b"corrupt")

    consumer = broker.consumer("demo")
    consumer.subscribe([topic])
    repository = MemoryRepository()
    pipeline = IngestionPipeline(
        consumer=consumer,
        repository=repository,
        topic=topic,
        consumer_group="demo",
        settings=settings,
    )
    outcomes = pipeline.run()

    table = Table(title="Ingestion result")
    table.add_column("metric", style="cyan")
    table.add_column("value", justify="right")
    table.add_row("batches", str(len(outcomes)))
    table.add_row("records read", str(sum(o.record_count for o in outcomes)))
    table.add_row("accepted", str(sum(o.accepted_count for o in outcomes)))
    table.add_row("quarantined", str(sum(o.quarantined_count for o in outcomes)))
    table.add_row("duplicates", str(sum(o.duplicate_count for o in outcomes)))
    table.add_row("stored events", str(len(repository.raw_events)))
    console.print(table)

    if repository.quarantine:
        sample = repository.quarantine[0]
        console.print(
            f"\n[yellow]quarantine sample[/yellow]: {sample.failure_category.value} — "
            f"{sample.evidence[0]['field_path']}: {sample.evidence[0]['message']}"
        )


@lab_app.command("list")
def lab_list() -> None:
    """List the available failure scenarios."""
    from datatrust.lab import SCENARIOS

    table = Table(title="Failure Lab scenarios")
    table.add_column("id", style="cyan")
    table.add_column("scenario")
    for scenario_id, (name, _) in sorted(SCENARIOS.items()):
        table.add_row(scenario_id, name)
    console.print(table)


@lab_app.command("run")
def lab_run(
    scenario: Annotated[str, typer.Option(help="Scenario id (S1..S8), or 'all'.")] = "all",
    seed: Annotated[int, typer.Option(help="Seed, for a reproducible run.")] = 20261206,
    verbose: Annotated[bool, typer.Option(help="Show every assertion.")] = False,
) -> None:
    """Inject failures and report what the system actually did.

    Exits non-zero if any scenario did not behave as predicted, so this is
    usable as a check in CI rather than only as a demo.
    """
    from datatrust.lab import ScenarioStatus, overall_status, run_all, run_scenario

    settings = get_settings()
    configure_logging(settings)

    results = run_all(seed=seed) if scenario == "all" else [run_scenario(scenario, seed=seed)]

    table = Table(title=f"Failure Lab (seed {seed})")
    table.add_column("id", style="cyan")
    table.add_column("scenario")
    table.add_column("status")
    table.add_column("checks", justify="right")
    table.add_column("ms", justify="right")

    colours = {
        ScenarioStatus.PASSED: "green",
        ScenarioStatus.FAILED: "red",
        ScenarioStatus.INCONCLUSIVE: "yellow",
        ScenarioStatus.ERRORED: "red",
    }
    for result in results:
        passed = sum(1 for assertion in result.assertions if assertion.passed)
        colour = colours[result.status]
        table.add_row(
            result.scenario_id,
            result.name,
            f"[{colour}]{result.status.value}[/{colour}]",
            f"{passed}/{len(result.assertions)}",
            str(result.duration_ms or 0),
        )
    console.print(table)

    for result in results:
        if verbose or result.failed_assertions or result.error:
            console.print(f"\n[bold]{result.scenario_id} {result.name}[/bold]")
            console.print(f"  expected: {result.expected_behaviour}")
            console.print(f"  policy:   {result.recovery_policy}")
            if result.incident_trail:
                console.print(f"  trail:    {' -> '.join(result.incident_trail)}")
            if result.error:
                console.print(f"  [red]error: {result.error}[/red]")
            for assertion in result.assertions if verbose else result.failed_assertions:
                mark = "green" if assertion.passed else "red"
                console.print(f"  [{mark}]{assertion.render()}[/{mark}]")
            for note in result.notes:
                console.print(f"  note: {note}")

    status = overall_status(results)
    console.print(f"\noverall: [bold]{status.value}[/bold]")
    if status is not ScenarioStatus.PASSED:
        raise typer.Exit(code=1)


if __name__ == "__main__":
    app()
