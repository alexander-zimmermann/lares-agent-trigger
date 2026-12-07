"""An episode on a hidden group address: no run from its event, none on request.

The policy gateway's REST API is a respx route publishing one address of the
alarm panel; everything else is the service of `conftest.py`: the real
ledger, the real consumer, the harness faked.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Awaitable, Callable
from typing import Any

import httpx
import pytest
import respx

from lares_agent_trigger.consumer import EpisodeConsumer
from lares_agent_trigger.hidden import HiddenList, HiddenListError
from lares_agent_trigger.metrics import Metrics
from lares_agent_trigger.use_cases import PolicyGateway

from .conftest import (
    API_KEY,
    HIDDEN_ADDRESS,
    HIDDEN_LIST_URL,
    HIDDEN_REASON,
    POLICY_GATEWAY_REST,
    Relay,
    Service,
)
from .fakes import fake_alertmanager, fake_hermes, sample

Publish = Callable[..., Awaitable[None]]
Rows = Callable[[], list[dict[str, Any]]]
Consumer = tuple[EpisodeConsumer, Metrics]
Api = tuple[httpx.AsyncClient, Metrics]
Execute = Callable[..., None]

KEY = {"Authorization": f"Bearer {API_KEY}"}

# The fakes register routes a run that never starts does not reach.
pytestmark = pytest.mark.respx(assert_all_called=False)


async def test_an_event_on_a_hidden_address_starts_no_run(
    consumer: Consumer,
    publish: Publish,
    rows: Rows,
    relay: Relay,
    discord: Any,
    stream: Any,
    respx_mock: respx.MockRouter,
    caplog: pytest.LogCaptureFixture,
) -> None:
    started = fake_hermes(respx_mock)
    episode_consumer, metrics = consumer

    with caplog.at_level(logging.INFO, logger="lares_agent_trigger"):
        await publish("appeared", 3, subject=HIDDEN_ADDRESS, fault="channel_silence")
        assert await episode_consumer.run_once() == 1

    assert rows() == []
    assert not started.called
    assert discord.call_count == 0
    assert relay.messages == []
    # Acknowledged: nothing brings the event back. The ack is a publish, so the server
    # may take a moment to count it.
    for _ in range(100):
        if (await stream.consumer_info("EPISODE", "agent-trigger")).num_ack_pending == 0:
            break
        await asyncio.sleep(0.01)
    assert (await stream.consumer_info("EPISODE", "agent-trigger")).num_ack_pending == 0
    assert sample(metrics, "agent_trigger_events_total", kind="appeared", outcome="hidden") == 1.0
    assert sample(metrics, "agent_trigger_events_total", kind="appeared", outcome="matched") == 0.0
    (line,) = [record.getMessage() for record in caplog.records if "hidden" in record.getMessage()]
    assert "episode 15510" in line
    assert HIDDEN_REASON in line


async def test_a_run_a_dead_pod_left_open_on_a_hidden_episode_is_closed(
    consumer: Consumer,
    publish: Publish,
    rows: Rows,
    execute: Execute,
    respx_mock: respx.MockRouter,
) -> None:
    """The release that brings the list stops a pod mid-run; the event comes back.

    No run starts on it any more, but the row the old pod left `running` is
    closed and reported like any other interrupted run, not left open for good.
    """
    started = fake_hermes(respx_mock)
    alerted = fake_alertmanager(respx_mock)
    execute(
        "INSERT INTO agent_runs (use_case, trigger, subject_kind, subject_key, status,"
        " harness_run_id, language) VALUES (%s, 'event', 'episode', %s, 'running', 'run_0', 'de')",
        "explain-episode",
        "15510:appeared",
    )
    episode_consumer, metrics = consumer

    await publish("appeared", 3, subject=HIDDEN_ADDRESS)
    assert await episode_consumer.run_once() == 1

    assert not started.called
    (row,) = rows()
    assert row["status"] == "failed"
    assert "trigger stopped" in row["error"]
    assert alerted.call_count == 1
    assert sample(metrics, "agent_trigger_events_total", kind="appeared", outcome="hidden") == 1.0


async def test_an_event_no_use_case_wants_is_unmatched_whatever_its_address(
    consumer: Consumer, publish: Publish, rows: Rows, respx_mock: respx.MockRouter
) -> None:
    fake_hermes(respx_mock)
    episode_consumer, metrics = consumer

    await publish("appeared", 1, subject=HIDDEN_ADDRESS)
    assert await episode_consumer.run_once() == 1

    assert rows() == []
    assert sample(metrics, "agent_trigger_events_total", kind="appeared", outcome="unmatched") == 1
    assert sample(metrics, "agent_trigger_events_total", kind="appeared", outcome="hidden") == 0


@pytest.mark.parametrize(
    "subject", ["eg-buero", "kwl", "2/1/197"], ids=["room", "plant", "visible"]
)
async def test_an_event_on_anything_else_runs_as_before(
    consumer: Consumer, publish: Publish, rows: Rows, respx_mock: respx.MockRouter, subject: str
) -> None:
    fake_hermes(respx_mock)
    episode_consumer, metrics = consumer

    await publish("appeared", 2, subject=subject)
    assert await episode_consumer.run_once() == 1

    (row,) = rows()
    assert row["status"] == "completed"
    assert sample(metrics, "agent_trigger_events_total", kind="appeared", outcome="matched") == 1.0


async def test_a_request_on_a_hidden_episode_is_refused_with_the_reason(
    api: Api, rows: Rows, episode: int, execute: Execute, respx_mock: respx.MockRouter
) -> None:
    started = fake_hermes(respx_mock)
    client, _ = api
    execute("UPDATE episodes SET subject = %s WHERE id = %s", HIDDEN_ADDRESS, episode)

    response = await client.post(
        "/api/runs", json={"use_case": "explain-episode", "subject": str(episode)}, headers=KEY
    )

    assert response.status_code == 403
    error = response.json()["error"]
    assert "episode 15510" in error
    assert HIDDEN_REASON in error
    assert rows() == []
    assert not started.called


async def test_a_failed_refresh_keeps_the_last_list(
    service: Service,
    hidden_list: Any,
    publish: Publish,
    rows: Rows,
    respx_mock: respx.MockRouter,
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake_hermes(respx_mock)
    hidden_list.respond(503)

    with caplog.at_level(logging.WARNING, logger="lares_agent_trigger"):
        await service.hidden.refresh()
    assert any("hidden list" in record.getMessage() for record in caplog.records)

    await publish("appeared", 3, subject=HIDDEN_ADDRESS)
    assert await service.consumer.run_once() == 1
    assert rows() == []


async def test_a_refresh_takes_the_new_list(
    service: Service, hidden_list: Any, publish: Publish, rows: Rows, respx_mock: respx.MockRouter
) -> None:
    """An empty list is an answer: the policy gateway holds its catalog and hides nothing."""
    fake_hermes(respx_mock)
    hidden_list.respond(json={"result": {}})

    await service.hidden.refresh()

    await publish("appeared", 3, subject=HIDDEN_ADDRESS)
    assert await service.consumer.run_once() == 1
    (row,) = rows()
    assert row["status"] == "completed"


_GATEWAY = PolicyGateway(address="lares-policy-gateway.test:9191", rest_address=POLICY_GATEWAY_REST)


@pytest.mark.parametrize(
    "answer",
    [
        httpx.Response(503),
        httpx.Response(200, json={}),
        httpx.Response(200, json={"result": [HIDDEN_ADDRESS]}),
        httpx.ConnectError("connection refused"),
    ],
    ids=["unavailable", "no list", "not a mapping", "no connection"],
)
async def test_the_first_list_has_to_arrive(
    respx_mock: respx.MockRouter, answer: httpx.Response | Exception
) -> None:
    """Without one the trigger does not start: it would run on what it must not."""
    respx_mock.get(HIDDEN_LIST_URL).mock(
        return_value=answer if isinstance(answer, httpx.Response) else None,
        side_effect=answer if isinstance(answer, Exception) else None,
    )
    hidden = HiddenList(_GATEWAY, timeout_seconds=1.0)
    try:
        with pytest.raises(HiddenListError):
            await hidden.load()
    finally:
        await hidden.aclose()


async def test_the_list_is_named_in_the_log_when_it_arrives_and_when_it_changes(
    hidden_list: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """One line at the start says the list was read; a read of the same list says nothing."""
    hidden = HiddenList(_GATEWAY, timeout_seconds=1.0)
    try:
        with caplog.at_level(logging.INFO, logger="lares_agent_trigger"):
            await hidden.load()
            await hidden.refresh()
            hidden_list.respond(json={"result": {}})
            await hidden.refresh()
        assert [record.getMessage() for record in caplog.records] == [
            "hidden list: 1 group address",
            "hidden list: 0 group addresses",
        ]
    finally:
        await hidden.aclose()


async def test_only_the_address_itself_is_on_the_list(hidden_list: Any) -> None:
    """A channel episode is measured on a bare group address; nothing else is one."""
    hidden = HiddenList(_GATEWAY, timeout_seconds=1.0)
    try:
        await hidden.load()
        assert hidden.reason(HIDDEN_ADDRESS) == HIDDEN_REASON
        assert hidden.reason("2/1/197") is None
        assert hidden.reason("eg-buero") is None
    finally:
        await hidden.aclose()


async def test_the_list_is_read_again_every_interval(hidden_list: Any) -> None:
    hidden = HiddenList(_GATEWAY, timeout_seconds=1.0)
    await hidden.load()
    hidden_list.respond(json={"result": {}})
    refreshing = asyncio.create_task(hidden.keep_refreshing(0.01))
    try:
        for _ in range(200):
            if hidden.reason(HIDDEN_ADDRESS) is None:
                break
            await asyncio.sleep(0.01)
        assert hidden.reason(HIDDEN_ADDRESS) is None
    finally:
        refreshing.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await refreshing
        await hidden.aclose()


async def test_a_file_without_a_policy_gateway_hides_nothing() -> None:
    hidden = HiddenList(None, timeout_seconds=1.0)
    await hidden.load()
    await hidden.refresh()
    assert hidden.reason(HIDDEN_ADDRESS) is None
    await hidden.aclose()
