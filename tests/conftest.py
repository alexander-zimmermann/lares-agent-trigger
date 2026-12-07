"""The trigger's one seam: a real NATS stream and a real ledger, fakes at the edge.

Everything a neighbour would see is real here — the message on JetStream, the
durable consumer, the signed POST to the hook receiver, the rows in
Postgres, the spans as the collector would get them — and only the outside
services are replaced: the harness, because
a run is a model call; Alertmanager and Discord over HTTP (`fakes.py`),
because the alert and the message are asserted as they would arrive there;
and the mail relay by an SMTP server in this process, because the mail is
asserted as the relay would take it.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import socket
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import nats
import psycopg
import pytest
import pytest_asyncio
import respx
from aiosmtpd.controller import Controller
from aiosmtpd.smtp import MISSING, SMTP, Envelope, Session
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from nats.js.api import AckPolicy, ConsumerConfig, StorageType
from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.sdk.trace.sampling import (
    ParentBased,
    Sampler,
    SamplingResult,
    TraceIdRatioBased,
)
from opentelemetry.trace import Link, SpanKind
from opentelemetry.util.types import Attributes
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

from lares_agent_trigger.alerts import Alertmanager
from lares_agent_trigger.api import TriggerApi
from lares_agent_trigger.closing import Closer
from lares_agent_trigger.config import Settings
from lares_agent_trigger.consumer import EpisodeConsumer
from lares_agent_trigger.cron_jobs import declared_jobs
from lares_agent_trigger.deliveries import build_deliveries
from lares_agent_trigger.event_runs import EventRuns
from lares_agent_trigger.github import github_app
from lares_agent_trigger.hermes import HermesClient
from lares_agent_trigger.hidden import HiddenList
from lares_agent_trigger.ledger import Ledger
from lares_agent_trigger.metrics import Metrics
from lares_agent_trigger.persons import load_persons_file
from lares_agent_trigger.pricing import Pricing
from lares_agent_trigger.receiver import create_app
from lares_agent_trigger.schedules import Schedules
from lares_agent_trigger.skill_corrections import SkillCorrections
from lares_agent_trigger.turn_runs import TurnRuns
from lares_agent_trigger.use_cases import load_use_case_file, load_use_cases


class _Ratio(Sampler):
    """The sampler the service runs with, at a ratio a test may change."""

    def __init__(self) -> None:
        self.ratio = 1.0

    def should_sample(
        self,
        parent_context: Context | None,
        trace_id: int,
        name: str,
        kind: SpanKind | None = None,
        attributes: Attributes = None,
        links: Sequence[Link] | None = None,
        trace_state: trace.TraceState | None = None,
    ) -> SamplingResult:
        sampler = ParentBased(TraceIdRatioBased(self.ratio))
        return sampler.should_sample(
            parent_context, trace_id, name, kind, attributes, links, trace_state
        )

    def get_description(self) -> str:
        return f"ParentBased(TraceIdRatioBased({self.ratio}))"


# One recording provider for the whole session: the global can only be set once.
_sampler = _Ratio()
_exporter = InMemorySpanExporter()
_provider = TracerProvider(sampler=_sampler)
_provider.add_span_processor(SimpleSpanProcessor(_exporter))
trace.set_tracer_provider(_provider)


@pytest.fixture
def spans() -> Iterator[InMemorySpanExporter]:
    """The spans the service finished in this test, sampled at 100 %."""
    _exporter.clear()
    yield _exporter
    _exporter.clear()


@pytest.fixture
def sampling_ratio() -> Iterator[Callable[[float], None]]:
    """Set the ratio the service samples new traces at, for this test."""

    def set_ratio(ratio: float) -> None:
        _sampler.ratio = ratio

    yield set_ratio
    _sampler.ratio = 1.0


# The ledger lives in timescaledb-db, so the tests run the image lares deploys there
TIMESCALEDB_IMAGE = "ghcr.io/alexander-zimmermann/cnpg-postgres-timescaledb:18.7-ts2.32-tk"
# The CNPG image has no entrypoint, so the container sets up role test and database homelab
POSTGRES_START = " && ".join(
    [
        # UTF8 with locale C, as CNPG creates homelab
        "initdb -D /tmp/pg -U test --pwfile=<(echo test) --encoding=UTF8 --locale=C"
        " --auth-local=trust --auth-host=scram-sha-256 >/dev/null",
        "echo 'host all all all scram-sha-256' >> /tmp/pg/pg_hba.conf",
        "pg_ctl -D /tmp/pg -l /tmp/setup.log -w start >/dev/null",
        "createdb -U test homelab",
        "pg_ctl -D /tmp/pg -w stop >/dev/null",
        "exec postgres -D /tmp/pg -c listen_addresses='*' -c shared_preload_libraries=timescaledb",
    ]
)
NATS_IMAGE = "nats:2.15-alpine"

HERMES_URL = "http://hermes.test:8642"
# The policy gateway's REST API and the list it publishes: one address of the alarm panel.
POLICY_GATEWAY_REST = "lares-policy-gateway.test:8181"
HIDDEN_LIST_URL = f"http://{POLICY_GATEWAY_REST}/v1/data/lares/policy/hidden"
HIDDEN_ADDRESS = "14/1/20"
HIDDEN_REASON = "alarm system and video analytics are not a topic for a model"
ALERTMANAGER_URL = "http://alertmanager.test:9093"
HOOK_SECRET = "h" * 32
# The key the bridge sends to the trigger's own API.
API_KEY = "a" * 32
# Short enough to wait on, long enough to measure between two starts.
RETRY_DELAY_SECONDS = 0.2

DISCORD_TOKEN = "discord-bot-token-for-tests"
# The home channel, as the harness has it.
DISCORD_CHANNEL = "1548229055348736034"
# The relay's one accepted sender, and the owner it writes to.
MAIL_FROM = "Lares <admin@zimmermann.sh>"
ACCEPTED_SENDER = "admin@zimmermann.sh"
MAIL_TO = "admin@zimmermann.sh"
DASHBOARD_EPISODE_URL = "https://grafana.test/d/knx-episodes?var-fault={fault}"

# The lares-agent App's installation, as `fake_github` knows it.
GITHUB_APP_ID = "1234567"
GITHUB_INSTALLATION_ID = 89012345

USE_CASES = """
ledger_hook:
  trigger_url: http://lares-agent-trigger.test:8080
  secret_env: LARES_AGENT_TRIGGER_HOOK_SECRET

gateway:
  url: http://agentgateway.test:8080
  otlp_endpoint: http://alloy-receiver.test:4318
  key_env: GATEWAY_KEY

policy_gateway:
  address: lares-policy-gateway.test:9191
  rest_address: lares-policy-gateway.test:8181

tool_servers:
  - name: lares
    kind: http
    url: http://lares-mcp-bridge.test:8080/mcp
    credential: {secret: agentgateway-keys, key: lares-mcp-bridge, header: Authorization}
    timeout_seconds: 60
    access: read
    tools: [list_*, get_*, query_*]

scripts:
  - name: skill-digest
    sentence: Posts the week's skill names per profile to the home channel.
    trigger:
      kind: schedule
      cron: "0 18 * * 0"
    script: skill-digest.py
    deliver: discord
    enabled: true

use_cases:
  - name: explain-episode
    sentence: Explains a new or escalated episode on its own event.
    trigger:
      kind: event
      source: episode
      filter:
        appeared: 2
        escalated: 2
    skill: lares-explain
    tools: [lares]
    output: [stored, discord, mail]
    budget:
      tool_calls: 40
      minutes: 10
      runs_per_day: 10
    language: de
    memory: false
    enabled: true

  - name: messenger
    sentence: Answers a message from the phone.
    trigger:
      kind: message
    tools: [lares]
    output: [discord]
    budget:
      tool_calls: 40
      minutes: 10
      runs_per_day: 200
    language: de
    memory: true
    enabled: true

  - name: propose-faults
    sentence: Proposes changes to the fault list as pull requests.
    trigger:
      kind: schedule
      cron: "0 3 * * 0"
    skill: lares-propose
    tools: [lares]
    output: [stored]
    budget:
      tool_calls: 80
      minutes: 20
      runs_per_day: 1
    language: en
    memory: true
    enabled: true

  - name: restore-probe
    sentence: Reports whether the backups could be restored.
    trigger:
      kind: schedule
      cron: "0 8 * * 1"
    skill: lares-restore-probe
    tools: [lares]
    output: [stored]
    budget:
      tool_calls: 30
      minutes: 10
      runs_per_day: 1
    language: en
    memory: false
    enabled: true

  - name: summarise-week
    sentence: Summarises the week on Sunday evening.
    trigger:
      kind: schedule
      cron: "0 18 * * 0"
    skill: lares-summary
    tools: [lares]
    output: [discord]
    budget:
      tool_calls: 20
      minutes: 5
      runs_per_day: 1
    language: de
    memory: false
    dormant: Waits for its skill.
"""

# The default profile on the owner's subscription, falling back to a capped API project.
PERSONS = """
default_profile:
  model: owner-subscription

model_sources:
  - name: owner-subscription
    provider: openai-codex
    model: gpt-6-sol
    account: shared-with-default
    bound: subscription
    fallback:
      - provider: openai-api
        model: gpt-6-luna
        bound: capped
        price: {input: 0.10, cached_input: 0.01, output: 0.50}
"""

# Two entries copied from the engine's faults.yaml: one sentence with a dash
# before its reason, one without. The rest of the schema is there to be ignored.
FAULTS = """
faults:
  - name: channel_silence
    sentence: "Ein Kanal, den die Engine lange genug kennt und der sonst
      regelmäßig sendet, schweigt länger als das Fünffache der Sendepause, die
      er sonst in 19 von 20 Fällen einhält."
    unit: "× der üblichen Sendepause"
    kind: silence
    parameters:
      gap_factor: 5
      gap_quantile: 0.95
  - name: appliance_runtime
    sentence: "Ein Gerät zieht ununterbrochen länger Strom, als seine je Gerät
      erlaubte Laufzeit zulässt — vergessen eingeschaltet oder hängen geblieben."
    unit: "min"
    kind: duration
"""

# The ledger as bootstrap.sql creates it; the unique index is the dedupe key.
_LEDGER_DDL = """
CREATE TABLE agent_runs (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    use_case       TEXT           NOT NULL,
    trigger        TEXT           NOT NULL
        CHECK (trigger IN ('event', 'schedule', 'message', 'manual')),
    subject_kind   TEXT           NOT NULL
        CHECK (subject_kind IN ('episode', 'alert_group', 'chat', 'none')),
    subject_key    TEXT,
    session_id     TEXT,
    enduser_id     TEXT,
    surface        TEXT           CHECK (surface IN ('discord', 'web')),
    harness_run_id TEXT,
    trace_id       TEXT,
    status         TEXT           NOT NULL
        CHECK (status IN ('queued', 'running', 'completed', 'failed', 'capped')),
    attempt        SMALLINT       NOT NULL DEFAULT 1,
    error          TEXT,
    tldr           TEXT,
    text           TEXT,
    language       TEXT,
    output_ref     TEXT[]         NOT NULL DEFAULT '{}',
    output_state   TEXT[]         NOT NULL DEFAULT '{}',
    model_source   TEXT,
    model          TEXT,
    tokens_in      INTEGER,
    tokens_out     INTEGER,
    cost           NUMERIC(10, 6),
    duration       INTERVAL,
    tool_trace     JSONB,
    verdict        TEXT           CHECK (verdict IN ('helpful', 'useless')),
    verdict_at     TIMESTAMPTZ,
    created_at     TIMESTAMPTZ    NOT NULL DEFAULT now(),
    finished_at    TIMESTAMPTZ,
    CONSTRAINT agent_runs_output_positions
        CHECK (cardinality(output_ref) = cardinality(output_state)),
    CONSTRAINT agent_runs_output_state_values
        CHECK (array_remove(output_state, NULL) <@ ARRAY['open', 'merged', 'closed'])
);
CREATE UNIQUE INDEX agent_runs_subject_idx
    ON agent_runs (use_case, subject_kind, subject_key);
CREATE TABLE agent_memory (
    use_case   TEXT        PRIMARY KEY,
    text       TEXT        NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- The engine's table, in the columns a run on an episode reads from it.
CREATE TABLE episodes (
    id         BIGINT      PRIMARY KEY,
    fault      TEXT        NOT NULL,
    subject    TEXT        NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    severity   SMALLINT    NOT NULL CHECK (severity BETWEEN 1 AND 3)
);
"""


@pytest.fixture(scope="session")
def postgres() -> Iterator[DockerContainer]:
    container = (
        DockerContainer(TIMESCALEDB_IMAGE)
        .with_command(["bash", "-c", POSTGRES_START])
        .with_exposed_ports(5432)
        .waiting_for(LogMessageWaitStrategy("database system is ready to accept connections"))
    )
    container.start()
    try:
        with psycopg.connect(_dsn(container), autocommit=True) as conn:
            conn.execute(_LEDGER_DDL)
        yield container
    finally:
        container.stop()


def _dsn(container: DockerContainer) -> str:
    host = container.get_container_host_ip()
    port = container.get_exposed_port(5432)
    return f"postgresql://test:test@{host}:{port}/homelab"


@pytest.fixture(scope="session")
def nats_url() -> Iterator[str]:
    container = (
        DockerContainer(NATS_IMAGE)
        .with_command("-js")
        .with_exposed_ports(4222)
        .waiting_for(LogMessageWaitStrategy("Server is ready"))
    )
    container.start()
    try:
        host = container.get_container_host_ip()
        yield f"nats://{host}:{container.get_exposed_port(4222)}"
    finally:
        container.stop()


@pytest.fixture
def rows(postgres: DockerContainer) -> Iterator[Callable[[], list[dict[str, Any]]]]:
    """Read the ledger, newest first, and leave it empty for the next test."""
    with psycopg.connect(_dsn(postgres), autocommit=True, row_factory=psycopg.rows.dict_row) as c:
        c.execute("TRUNCATE agent_runs")

        def read() -> list[dict[str, Any]]:
            return list(c.execute("SELECT * FROM agent_runs ORDER BY id"))

        yield read


@pytest.fixture
def memory(postgres: DockerContainer) -> Iterator[Callable[[], dict[str, str]]]:
    """Read the use-case memory, text by use case, and leave it empty for the next test."""
    with psycopg.connect(_dsn(postgres), autocommit=True, row_factory=psycopg.rows.dict_row) as c:
        c.execute("TRUNCATE agent_memory")

        def read() -> dict[str, str]:
            return {row["use_case"]: row["text"] for row in c.execute("SELECT * FROM agent_memory")}

        yield read


@pytest.fixture
def episode(postgres: DockerContainer) -> Iterator[int]:
    """One episode in the engine's table, as the washing machine left it; its id."""
    with psycopg.connect(_dsn(postgres), autocommit=True) as conn:
        conn.execute("TRUNCATE episodes")
        conn.execute(
            "INSERT INTO episodes (id, fault, subject, started_at, severity)"
            " VALUES (15510, 'appliance_runtime', '2/1/197', '2026-09-25T14:20:00+00:00', 2)"
        )
        yield 15510


@pytest.fixture
def execute(postgres: DockerContainer) -> Iterator[Callable[..., None]]:
    """Write to the ledger directly, for the state a crashed pod leaves behind."""
    with psycopg.connect(_dsn(postgres), autocommit=True) as conn:

        def run(statement: str, *params: Any) -> None:
            conn.execute(statement, params)

        yield run


class Relay:
    """The cluster's mail relay as the trigger meets it: plaintext SMTP, one accepted sender.

    It keeps every message it took; `refuse` makes it answer every DATA with
    that reply instead, as a relay whose upstream turned a mail away, and
    `refuse_next` answers the next DATAs one each before that. `refused` keeps
    every reply it turned a mail away with; `quit_reply` replaces its 221 Bye.
    """

    def __init__(self) -> None:
        self.messages: list[Envelope] = []
        self.refuse_next: list[str] = []
        self.refuse: str | None = None
        self.refused: list[str] = []
        self.quit_reply: str | None = None

    async def handle_MAIL(  # noqa: N802 — aiosmtpd's hook name
        self, _server: SMTP, _session: Session, envelope: Envelope, address: str, options: list[str]
    ) -> str:
        if address != ACCEPTED_SENDER:
            return "553 5.7.1 Sender address rejected: not owned by the account"
        envelope.mail_from = address
        envelope.mail_options.extend(options)
        return "250 OK"

    async def handle_DATA(  # noqa: N802 — aiosmtpd's hook name
        self, _server: SMTP, _session: Session, envelope: Envelope
    ) -> str:
        reply = self.refuse_next.pop(0) if self.refuse_next else self.refuse
        if reply is not None:
            self.refused.append(reply)
            return reply
        self.messages.append(envelope)
        return "250 OK"

    async def handle_QUIT(  # noqa: N802 — aiosmtpd's hook name
        self, _server: SMTP, _session: Session, _envelope: Envelope
    ) -> Any:
        return MISSING if self.quit_reply is None else self.quit_reply


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


@pytest.fixture(scope="session")
def relay_server() -> Iterator[tuple[Relay, int]]:
    relay = Relay()
    port = _free_port()
    controller = Controller(relay, hostname="127.0.0.1", port=port)
    controller.start()
    try:
        yield relay, port
    finally:
        controller.stop()


@pytest.fixture
def relay(relay_server: tuple[Relay, int]) -> Relay:
    """The relay, emptied for this test."""
    server, _ = relay_server
    server.messages.clear()
    server.refuse_next.clear()
    server.refuse = None
    server.refused.clear()
    server.quit_reply = None
    return server


@pytest.fixture(scope="session")
def app_key() -> rsa.RSAPrivateKey:
    """The App's private key; GitHub holds its public half."""
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture
def github(respx_mock: respx.MockRouter, app_key: rsa.RSAPrivateKey) -> Any:
    """GitHub as `fake_github.FakeGitHub` keeps it, the App's public key registered."""
    from .fake_github import FakeGitHub

    public = app_key.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    return FakeGitHub(respx_mock, public.decode("ascii"))


@pytest.fixture
def discord(respx_mock: respx.MockRouter) -> Any:
    """Discord's create-message endpoint on the home channel, as `fakes.fake_discord` keeps it."""
    from .fakes import fake_discord  # fakes imports this module's constants

    return fake_discord(respx_mock)


@pytest.fixture
def settings(
    postgres: DockerContainer,
    nats_url: str,
    relay_server: tuple[Relay, int],
    app_key: rsa.RSAPrivateKey,
    tmp_path: Path,
) -> Settings:
    use_cases_file = tmp_path / "use-cases.yaml"
    use_cases_file.write_text(USE_CASES, encoding="utf-8")
    persons_file = tmp_path / "persons.yaml"
    persons_file.write_text(PERSONS, encoding="utf-8")
    faults_file = tmp_path / "faults.yaml"
    faults_file.write_text(FAULTS, encoding="utf-8")
    _, relay_port = relay_server
    host = postgres.get_container_host_ip()
    return Settings(
        nats_servers=nats_url,
        use_cases_file=use_cases_file,
        persons_file=persons_file,
        db_host=host,
        db_port=int(postgres.get_exposed_port(5432)),
        db_name="homelab",
        db_username="test",
        db_password="test",
        hermes_url=HERMES_URL,
        hermes_api_key="k" * 32,
        hook_secret=HOOK_SECRET,
        api_key=API_KEY,
        # A reconcile the harness refused is tried again after this long.
        reconcile_retry_seconds=0.01,
        # An event run waits this long for its calls; the tests deliver them first.
        turn_wait_seconds=0.05,
        # The sweep comes round often enough to wait on.
        sweep_interval_seconds=0.01,
        # Long beside two deliveries in a row, short enough to wait on.
        failed_turn_grace_seconds=0.2,
        # The poll loop is exercised, not waited on.
        hermes_poll_seconds=0.01,
        alertmanager_url=ALERTMANAGER_URL,
        retry_delay_seconds=RETRY_DELAY_SECONDS,
        fetch_timeout_seconds=2.0,
        discord_bot_token=DISCORD_TOKEN,
        discord_home_channel=DISCORD_CHANNEL,
        smtp_host="127.0.0.1",
        smtp_port=relay_port,
        mail_from=MAIL_FROM,
        mail_to=MAIL_TO,
        faults_file=faults_file,
        dashboard_episode_url=DASHBOARD_EPISODE_URL,
        github_app_id=GITHUB_APP_ID,
        github_app_installation_id=GITHUB_INSTALLATION_ID,
        github_app_private_key=app_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.TraditionalOpenSSL,
            serialization.NoEncryption(),
        ).decode("ascii"),
    )


@pytest.fixture
def hidden_list(respx_mock: respx.MockRouter) -> Any:
    """The policy gateway's hidden list as its REST API answers: the route, to change it."""
    return respx_mock.get(HIDDEN_LIST_URL).respond(json={"result": {HIDDEN_ADDRESS: HIDDEN_REASON}})


@pytest_asyncio.fixture
async def stream(nats_url: str) -> AsyncIterator[Any]:
    """A fresh in-memory EPISODE stream with the durable consumer the service binds to."""
    connection = await nats.connect(servers=[nats_url])
    js = connection.jetstream()
    with contextlib.suppress(Exception):
        await js.delete_stream("EPISODE")
    await js.add_stream(name="EPISODE", subjects=["episode.>"], storage=StorageType.MEMORY)
    await js.add_consumer(
        "EPISODE",
        ConsumerConfig(durable_name="agent-trigger", ack_policy=AckPolicy.EXPLICIT, ack_wait=60),
    )
    try:
        yield js
    finally:
        await connection.close()


@pytest.fixture
def publish_raw(stream: Any) -> Callable[[bytes], Awaitable[None]]:
    """Put an arbitrary body on the stream, for the payloads that are not the contract."""

    async def _publish(body: bytes) -> None:
        await stream.publish("episode.appeared", body)

    return _publish


@pytest.fixture
def publish(stream: Any) -> Callable[..., Awaitable[None]]:
    """Publish one episode event as the engine's adapter shapes it."""

    async def _publish(
        kind: str,
        severity: int,
        *,
        episode_id: int = 15510,
        fault: str = "appliance_runtime",
        subject: str = "2/1/197",
    ) -> None:
        body = {
            "episode_id": episode_id,
            "fault": fault,
            "subject": subject,
            "severity": severity,
            "kind": kind,
            "time": "2026-09-25T14:20:00+00:00",
        }
        await stream.publish(f"episode.{kind}", json.dumps(body).encode())

    return _publish


@dataclass(frozen=True)
class Service:
    """The service as `main.py` wires it: one ledger, one tally, both paths on it."""

    consumer: EpisodeConsumer
    client: httpx.AsyncClient
    metrics: Metrics
    schedules: Schedules
    runs: EventRuns
    hermes: HermesClient
    turns: TurnRuns
    hidden: HiddenList


@pytest_asyncio.fixture
async def service(
    settings: Settings, stream: Any, relay: Relay, discord: Any, hidden_list: Any
) -> AsyncIterator[Service]:
    """Real ledger, real consumer, the hook receiver in process, the edges faked."""
    metrics = Metrics()
    ledger = Ledger(settings)
    await ledger.open()
    hermes = HermesClient(settings)
    alertmanager = Alertmanager(settings, metrics)
    use_cases = load_use_cases(settings.use_cases_file)
    github = github_app(settings)
    deliveries = build_deliveries(settings, use_cases, metrics, github)
    closer = Closer(
        ledger,
        deliveries,
        alertmanager,
        metrics,
        retry_delay_seconds=settings.retry_delay_seconds,
    )
    declared = load_use_case_file(settings.use_cases_file)
    persons = load_persons_file(settings.persons_file, declared)
    pricing = Pricing(persons, metrics)
    hidden = HiddenList(
        declared.policy_gateway, timeout_seconds=settings.policy_gateway_request_timeout_seconds
    )
    await hidden.load()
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
    sweeping = asyncio.create_task(turns.keep_sweeping(settings.sweep_interval_seconds))
    episode_consumer = EpisodeConsumer(settings, runs, metrics)
    await episode_consumer.connect()
    api = TriggerApi(use_cases, runs, schedules, ledger, closer, settings.api_key, metrics)
    corrections = SkillCorrections(
        persons, github, metrics, repository=settings.skills_repository, path=settings.skills_path
    )
    app = create_app(turns, settings.hook_secret, api, metrics, corrections)
    # In-process: the ASGI app behind a real HTTP client, no port and no server.
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://trigger")
    try:
        yield Service(episode_consumer, client, metrics, schedules, runs, hermes, turns, hidden)
    finally:
        await hidden.aclose()
        sweeping.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await sweeping
        await runs.aclose()
        await turns.aclose()
        await corrections.aclose()
        await client.aclose()
        await episode_consumer.close()
        await hermes.aclose()
        await alertmanager.aclose()
        await deliveries.aclose()
        if github is not None:
            await github.aclose()
        await ledger.close()


@pytest.fixture
def consumer(service: Service) -> tuple[EpisodeConsumer, Metrics]:
    """The episode path of the service."""
    return service.consumer, service.metrics


@pytest.fixture
def receiver(service: Service) -> tuple[httpx.AsyncClient, Metrics]:
    """The hook receiver as Hermes reaches it: HTTP in, the real ledger behind it."""
    return service.client, service.metrics


@pytest.fixture
def api(service: Service) -> tuple[httpx.AsyncClient, Metrics]:
    """The trigger's own API as the bridge reaches it, on the same app as the receiver."""
    return service.client, service.metrics
