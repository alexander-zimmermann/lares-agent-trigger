"""Entry point: load the declaration, open the ledger, reconcile the jobs, bind consumer and API.

`lares-agent-trigger generate …` renders the declaration instead (see `generate.py`).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
import sys
import time

from nats_bridge_core import configure as configure_logging
from nats_bridge_core import serve as serve_metrics
from nats_bridge_core import tracing, watchdog_ok

from . import generate
from .alerts import Alertmanager
from .api import TriggerApi
from .closing import Closer
from .config import Settings
from .consumer import EpisodeConsumer
from .cron_jobs import declared_jobs
from .deliveries import build_deliveries
from .event_runs import EventRuns
from .github import github_app
from .hermes import HermesClient
from .hidden import HiddenList
from .ledger import Ledger
from .metrics import Metrics
from .persons import load_persons_file
from .pricing import Pricing
from .read_back import ReadBack
from .receiver import ReceiverServer, create_app
from .schedules import Schedules
from .skill_corrections import SkillCorrections
from .spans import log_trace_ids
from .turn_runs import TurnRuns
from .use_cases import load_use_case_file

logger = logging.getLogger(__name__)


async def _amain() -> int:
    settings = Settings()  # type: ignore[call-arg]
    configure_logging(settings.log_level, settings.log_format)
    # httpx writes a line per request of every client, with the whole URL; the
    # hidden list alone would be one a minute.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    log_trace_ids()
    tracing.configure(settings, service_name="lares-agent-trigger")
    logger.info("lares-agent-trigger starting")

    metrics = Metrics()
    # A file that does not validate or an output nobody could deliver stops the
    # pod here with the reason in the log: starting runs from a half-read
    # catalogue is worse than not starting.
    try:
        declared = load_use_case_file(settings.use_cases_file)
        use_cases = declared.use_cases
        persons = load_persons_file(settings.persons_file, declared)
        github = github_app(settings)
        deliveries = build_deliveries(settings, use_cases, metrics, github)
    except ValueError as exc:
        logger.error("refusing to start: %s", exc)
        return 1
    for use_case in use_cases.values():
        logger.info(
            "config: use case %s (%s)",
            use_case.name,
            "enabled" if use_case.is_enabled else f"dormant — {use_case.dormant}",
        )
    for person in persons.persons.values():
        logger.info(
            "config: person %s (%s)",
            person.name,
            "enabled" if person.is_enabled else f"dormant — {person.dormant}",
        )

    ledger = Ledger(settings)
    hermes = HermesClient(settings)
    alertmanager = Alertmanager(settings, metrics)
    closer = Closer(
        ledger,
        deliveries,
        alertmanager,
        metrics,
        retry_delay_seconds=settings.retry_delay_seconds,
    )
    pricing = Pricing(persons, metrics)
    hidden = HiddenList(
        declared.policy_gateway, timeout_seconds=settings.policy_gateway_request_timeout_seconds
    )
    turns = TurnRuns(
        use_cases,
        persons,
        ledger,
        hermes,
        closer,
        pricing,
        metrics,
        failed_turn_grace_seconds=settings.failed_turn_grace_seconds,
    )
    runs = EventRuns(
        use_cases,
        ledger,
        hermes,
        closer,
        pricing,
        metrics,
        retry_delay_seconds=settings.retry_delay_seconds,
        turns=turns,
        turn_wait_seconds=settings.turn_wait_seconds,
        hidden=hidden,
    )
    schedules = Schedules(
        declared_jobs(declared),
        hermes,
        turns,
        metrics,
        retry_seconds=settings.reconcile_retry_seconds,
    )
    consumer = EpisodeConsumer(settings, runs, metrics)
    api = TriggerApi(use_cases, runs, schedules, ledger, closer, settings.api_key, metrics)
    corrections = SkillCorrections(
        persons, github, metrics, repository=settings.skills_repository, path=settings.skills_path
    )
    receiver = ReceiverServer(
        create_app(turns, settings.hook_secret, api, metrics, corrections), settings.http_port
    )

    async def is_healthy() -> bool:
        # The harness is deliberately not part of health: a harness outage is
        # a failed run and its own alert, never a restart loop here.
        if not consumer.is_connected or not await ledger.is_reachable():
            return False
        return watchdog_ok(time.monotonic())

    http_server = await serve_metrics(metrics.registry, settings.metrics_port, is_healthy)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    receiving: asyncio.Task[None] | None = None
    reconciling: asyncio.Task[None] | None = None
    reading: asyncio.Task[None] | None = None
    sweeping: asyncio.Task[None] | None = None
    refreshing: asyncio.Task[None] | None = None
    try:
        await ledger.open()
        # Before the consumer reads an event: without its first hidden list the trigger stops here.
        await hidden.load()
        if declared.policy_gateway is not None:
            refreshing = asyncio.create_task(
                hidden.keep_refreshing(settings.hidden_list_interval_seconds)
            )
        await consumer.connect()
        # Beside the consumer: a harness rolling on the same commit is asked again.
        reconciling = asyncio.create_task(schedules.keep_reconciling())
        # Before the API takes a request, so nothing it closes is still going.
        await runs.close_abandoned()
        # Only once the ledger is open: a delivery before that could not be written.
        receiving = asyncio.create_task(receiver.serve())
        sweeping = asyncio.create_task(turns.keep_sweeping(settings.sweep_interval_seconds))
        if github is not None:
            read_back = ReadBack(
                ledger, github, metrics, interval_seconds=settings.read_back_interval_seconds
            )
            reading = asyncio.create_task(read_back.keep_reading())
        logger.info("trigger is up")
        while not stop.is_set():
            await consumer.run_once()
            if receiving.done():
                raise RuntimeError("the hook receiver stopped") from receiving.exception()
            if reconciling.done() and (broken := reconciling.exception()) is not None:
                raise RuntimeError("the cron job reconcile stopped") from broken
            if sweeping.done():
                raise RuntimeError("the sweep of turns without an end stopped") from (
                    sweeping.exception()
                )
            if refreshing is not None and refreshing.done():
                raise RuntimeError("the refresh of the hidden list stopped") from (
                    refreshing.exception()
                )
    except Exception:
        logger.exception("fatal error in trigger startup/run")
        return 1
    finally:
        logger.info("shutting down")
        if receiving is not None:
            receiver.should_exit = True
            with contextlib.suppress(Exception):
                await receiving
        for task in (reconciling, reading, sweeping, refreshing):
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        await runs.aclose()
        await turns.aclose()
        await corrections.aclose()
        await consumer.close()
        await hermes.aclose()
        await hidden.aclose()
        await alertmanager.aclose()
        await deliveries.aclose()
        if github is not None:
            await github.aclose()
        await ledger.close()
        http_server.close()
        with contextlib.suppress(Exception):
            await http_server.wait_closed()
        tracing.shutdown()
    return 0


def run() -> None:
    """Console entry point: the service, or the generator as `generate`."""
    if sys.argv[1:2] == ["generate"]:
        sys.exit(generate.main(sys.argv[2:]))
    sys.exit(asyncio.run(_amain()))


if __name__ == "__main__":
    run()
