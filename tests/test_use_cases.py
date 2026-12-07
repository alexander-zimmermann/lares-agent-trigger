"""Loader tests: every field of a use case and a tool server, dormant entries, refused files."""

from __future__ import annotations

from pathlib import Path

import pytest

from lares_agent_trigger.use_cases import (
    ScheduleTrigger,
    load_use_case_file,
    load_use_cases,
)

VALID = """
ledger_hook:
  trigger_url: http://lares-agent-trigger.agents.svc.cluster.local:8080
  secret_env: LARES_AGENT_TRIGGER_HOOK_SECRET

gateway:
  url: http://agentgateway.agents.svc.cluster.local:8080
  otlp_endpoint: http://alloy-alloy-receiver.alloy.svc.cluster.local:4318
  key_env: GATEWAY_KEY

tool_servers:
  - name: lares
    kind: http
    url: http://lares-mcp-bridge.lares-mcp-bridge.svc.cluster.local:8080/mcp
    credential: {secret: agentgateway-keys, key: lares-mcp-bridge, header: Authorization}
    timeout_seconds: 60
    access: read
    tools: [list_*, get_episode, query_*]

  - name: lares-control
    kind: http
    url: http://lares-mcp-bridge.lares-mcp-bridge.svc.cluster.local:8080/mcp
    credential: {secret: agentgateway-keys, key: lares-mcp-bridge, header: Authorization}
    timeout_seconds: 60
    access: request
    tools: [request_knx_write, get_write_request]

  - name: lares-memory
    kind: http
    url: http://lares-mcp-bridge.lares-mcp-bridge.svc.cluster.local:8080/mcp
    credential: {secret: agentgateway-keys, key: lares-mcp-bridge, header: Authorization}
    timeout_seconds: 30
    access: memory
    tools: [get_memory, append_memory]

  - name: lares-wiki
    kind: http
    url: http://lares-mcp-bridge.lares-mcp-bridge.svc.cluster.local:8080/mcp
    credential: {secret: agentgateway-keys, key: lares-mcp-bridge, header: Authorization}
    timeout_seconds: 60
    access: write
    tools: [update_wiki_page]

  - name: github
    kind: http
    url: http://github-mcp-server.agents.svc.cluster.local:8082/mcp
    credential:
      secret: github-mcp-server-token
      key: token
      header: Authorization
    timeout_seconds: 60
    access: read
    tools: [get_*, list_*, search_*, issue_read, pull_request_read]

connectors:
  - name: claude-ai
    path: /mcp
    issuer: ${AUTHENTIK_URL}/application/o/claude-ai/
    client_id: claude-ai
    url: http://lares-mcp-bridge.lares-mcp-bridge.svc.cluster.local:8080/mcp
    credential: {secret: agentgateway-keys, key: lares-mcp-bridge, header: Authorization}
    timeout_seconds: 60
    tools:
      read: [list_*, get_episode, query_*]
      request: [request_knx_write]
      memory: [get_memory, append_memory]
      write: [update_wiki_page, set_verdict]

speech:
  url: https://api.openai.com
  credential: {secret: agentgateway-keys, key: openai-api-key, header: Authorization}
  timeout_seconds: 60
  clients:
    - name: open-webui
      key: {secret: agentgateway-keys, key: open-webui-gateway-key}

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

  - name: propose-faults
    sentence: Proposes changes to the fault list as pull requests.
    trigger:
      kind: schedule
      cron: "0 3 * * 0"
    skill: lares-propose
    tools: [lares, lares-memory]
    output: [github_pr]
    budget:
      tool_calls: 80
      minutes: 20
      runs_per_day: 1
    language: en
    memory: true
    model: gpt-6-sol
    dormant: "Waits for the GitHub App of #2114."

  - name: messenger
    sentence: Answers a question from the phone.
    trigger:
      kind: message
    skill: lares-answer
    tools: [lares, lares-control, github]
    output: [discord]
    budget:
      tool_calls: 40
      minutes: 10
      runs_per_day: 200
    language: de
    memory: true
    enabled: true
"""


def _write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "use-cases.yaml"
    path.write_text(text, encoding="utf-8")
    return path


def test_the_chat_may_answer_in_discord_and_the_web_chat(tmp_path: Path) -> None:
    """The harness answers both in their conversation; the trigger delivers neither."""
    text = VALID.replace("    output: [discord]\n", "    output: [discord, web_chat]\n")

    assert load_use_cases(_write(tmp_path, text))["messenger"].output == ("discord", "web_chat")


def test_every_field_of_an_event_use_case(tmp_path: Path) -> None:
    explain = load_use_cases(_write(tmp_path, VALID))["explain-episode"]

    assert explain.sentence == "Explains a new or escalated episode on its own event."
    assert explain.skill == "lares-explain"
    assert explain.tools == ("lares",)
    assert explain.output == ("stored", "discord", "mail")
    assert explain.budget.tool_calls == 40
    assert explain.budget.minutes == 10
    assert explain.budget.runs_per_day == 10
    assert explain.language == "de"
    assert explain.memory is False
    assert explain.model is None
    assert explain.is_enabled is True

    trigger = explain.trigger
    assert trigger.kind == "event"
    assert trigger.source == "episode"
    assert trigger.filter == {"appeared": 2, "escalated": 2}


def test_schedule_and_message_triggers_carry_their_own_fields(tmp_path: Path) -> None:
    loaded = load_use_cases(_write(tmp_path, VALID))

    propose = loaded["propose-faults"].trigger
    assert isinstance(propose, ScheduleTrigger)
    assert propose.cron == "0 3 * * 0"
    assert loaded["propose-faults"].model == "gpt-6-sol"
    assert loaded["messenger"].trigger.kind == "message"


def test_a_dormant_entry_stays_in_the_file_with_its_reason(tmp_path: Path) -> None:
    propose = load_use_cases(_write(tmp_path, VALID))["propose-faults"]

    assert propose.is_enabled is False
    assert propose.dormant == "Waits for the GitHub App of #2114."


def test_a_use_case_without_a_state_is_refused(tmp_path: Path) -> None:
    broken = VALID.replace("    enabled: true\n", "", 1)

    with pytest.raises(ValueError, match="exactly one of"):
        load_use_cases(_write(tmp_path, broken))


def test_switching_a_use_case_off_needs_a_reason(tmp_path: Path) -> None:
    broken = VALID.replace("    enabled: true\n", "    enabled: false\n", 1)

    with pytest.raises(ValueError, match="dormant"):
        load_use_cases(_write(tmp_path, broken))


def test_an_unknown_event_kind_is_refused(tmp_path: Path) -> None:
    broken = VALID.replace("        escalated: 2", "        resolved: 2")

    with pytest.raises(ValueError):
        load_use_cases(_write(tmp_path, broken))


def test_an_unknown_field_is_refused(tmp_path: Path) -> None:
    broken = VALID.replace("    language: de\n", "    languge: de\n    language: de\n", 1)

    with pytest.raises(ValueError):
        load_use_cases(_write(tmp_path, broken))


def test_every_field_of_a_script(tmp_path: Path) -> None:
    """A script is a cron job without a model: the file, when it runs, where its output goes."""
    script = load_use_case_file(_write(tmp_path, VALID)).scripts["skill-digest"]

    assert script.sentence == "Posts the week's skill names per profile to the home channel."
    assert script.trigger == ScheduleTrigger(kind="schedule", cron="0 18 * * 0")
    assert script.script == "skill-digest.py"
    assert script.deliver == "discord"
    assert script.is_enabled


def test_a_script_either_runs_or_says_why_not(tmp_path: Path) -> None:
    on = "    deliver: discord\n    enabled: true\n"
    off = VALID.replace(on, "    deliver: discord\n    enabled: false\n")
    with pytest.raises(ValueError, match="script skill-digest: switching a script off is `dormant"):
        load_use_case_file(_write(tmp_path, off))

    dormant = VALID.replace(on, "    deliver: discord\n    dormant: Waits for its script.\n")
    script = load_use_case_file(_write(tmp_path, dormant)).scripts["skill-digest"]
    assert not script.is_enabled
    assert script.dormant == "Waits for its script."


def test_a_script_named_like_a_use_case_is_refused(tmp_path: Path) -> None:
    """Both become `lares:<name>` jobs, so the names share one space."""
    clash = VALID.replace("  - name: skill-digest\n", "  - name: messenger\n")

    with pytest.raises(ValueError, match="script messenger: the name is already a use case's"):
        load_use_case_file(_write(tmp_path, clash))


def test_a_chat_names_no_skill_and_everything_else_does(tmp_path: Path) -> None:
    chat = VALID.replace("    skill: lares-answer\n", "", 1)
    assert load_use_cases(_write(tmp_path, chat))["messenger"].skill is None

    broken = VALID.replace("    skill: lares-explain\n", "", 1)
    with pytest.raises(ValueError, match="event use case names its skill"):
        load_use_cases(_write(tmp_path, broken))


def test_a_second_enabled_chat_is_refused(tmp_path: Path) -> None:
    """The harness has one chat surface; a turn it reports must belong to one use case."""
    doubled = VALID + (
        "  - name: messenger-2\n"
        "    sentence: A second chat.\n"
        "    trigger: {kind: message}\n"
        "    tools: [lares]\n"
        "    output: [discord]\n"
        "    budget: {tool_calls: 40, minutes: 10, runs_per_day: 200}\n"
        "    language: de\n"
        "    memory: false\n"
        "    enabled: true\n"
    )

    with pytest.raises(ValueError, match="only one enabled message use case"):
        load_use_cases(_write(tmp_path, doubled))


def test_two_use_cases_of_one_name_are_refused(tmp_path: Path) -> None:
    doubled = VALID + VALID.split("use_cases:")[1]

    with pytest.raises(ValueError, match="explain-episode"):
        load_use_cases(_write(tmp_path, doubled))


def test_a_missing_file_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="use-cases.yaml"):
        load_use_cases(tmp_path / "use-cases.yaml")


def test_every_field_of_a_tool_server_and_the_ledger_hook(tmp_path: Path) -> None:
    declared = load_use_case_file(_write(tmp_path, VALID))

    lares = declared.tool_servers["lares"]
    assert lares.url == "http://lares-mcp-bridge.lares-mcp-bridge.svc.cluster.local:8080/mcp"
    assert lares.credential.secret == "agentgateway-keys"
    assert lares.credential.key == "lares-mcp-bridge"
    assert lares.credential.header == "Authorization"
    assert lares.timeout_seconds == 60
    assert lares.access == "read"
    assert lares.tools == ("list_*", "get_episode", "query_*")
    assert list(declared.tool_servers) == [
        "lares",
        "lares-control",
        "lares-memory",
        "lares-wiki",
        "github",
    ]

    assert declared.ledger_hook.trigger_url == (
        "http://lares-agent-trigger.agents.svc.cluster.local:8080"
    )
    assert declared.ledger_hook.secret_env == "LARES_AGENT_TRIGGER_HOOK_SECRET"
    assert declared.use_cases == load_use_cases(_write(tmp_path, VALID))


# The writing server as one that stops every call on a card.
_CARD = VALID.replace(
    "    access: write\n    tools: [update_wiki_page]\n",
    "    access: write\n    trust: untrusted\n    tools: [update_wiki_page]\n",
)


# The same, on a connector that leaves the card's tool out.
_CARD_ALONE = _CARD.replace(
    "      write: [update_wiki_page, set_verdict]\n", "      write: [set_verdict]\n"
)


def test_a_writing_server_may_demand_a_card(tmp_path: Path) -> None:
    """`trust: untrusted` is Hermes's own word; a server that does not say it demands none."""
    servers = load_use_case_file(_write(tmp_path, _CARD_ALONE)).tool_servers

    assert servers["lares-wiki"].trust == "untrusted"
    assert servers["lares"].trust is None


@pytest.mark.parametrize(
    ("server", "access"),
    [("lares", "read"), ("lares-control", "request"), ("lares-memory", "memory")],
)
def test_only_a_writing_server_demands_a_card(tmp_path: Path, server: str, access: str) -> None:
    """A card stops a write. A server of any other access sits on surfaces that show none:
    the API server, where the web chat and every event run come in, and cron."""
    broken = VALID.replace(
        f"    access: {access}\n", f"    access: {access}\n    trust: untrusted\n"
    )

    with pytest.raises(
        ValueError,
        match=f"tool server {server}: trust: only a write server demands a card, "
        f"not a {access} server",
    ):
        load_use_cases(_write(tmp_path, broken))


def test_a_trust_that_is_not_hermes_word_for_a_card_is_refused(tmp_path: Path) -> None:
    """`full` is what Hermes takes a server for that says nothing: there is one way to write it."""
    broken = _CARD_ALONE.replace("    trust: untrusted\n", "    trust: full\n")

    with pytest.raises(ValueError, match="trust"):
        load_use_cases(_write(tmp_path, broken))


def test_a_connector_never_serves_the_tool_of_a_server_that_demands_a_card(tmp_path: Path) -> None:
    """A connector's client shows no card: on its route the call would reach the server
    unasked. VALID's connector declares `update_wiki_page`, as a write like the server."""
    with pytest.raises(
        ValueError,
        match="connector claude-ai: tools: update_wiki_page stops on a card on tool server "
        "lares-wiki, and a connector shows none",
    ):
        load_use_cases(_write(tmp_path, _CARD))


def _limited(limits: str) -> str:
    """The declaration with these rate limits on its wiki server."""
    return VALID.replace(
        "    access: write\n    tools: [update_wiki_page]\n",
        f"    access: write\n    rate_limits: {limits}\n    tools: [update_wiki_page]\n",
    )


def test_every_field_of_a_rate_limit(tmp_path: Path) -> None:
    """So many calls in so many hours, counted per value of an argument. A server that
    declares none is not limited."""
    per_name = "[{calls: 3, hours: 1, argument: name}]"
    servers = load_use_case_file(_write(tmp_path, _limited(per_name))).tool_servers
    (limit,) = servers["lares-wiki"].rate_limits

    assert (limit.calls, limit.hours, limit.argument) == (3, 1, "name")
    assert servers["lares"].rate_limits == ()


def test_a_second_rate_limit_is_refused_until_the_gateway_applies_more_than_one(
    tmp_path: Path,
) -> None:
    """The gateway counts tool calls alone only under a condition, and of the limits under a
    condition it applies the first: a second one would be declared and never count."""
    two = "[{calls: 3, hours: 1, argument: name}, {calls: 20, hours: 24, argument: name}]"

    with pytest.raises(
        ValueError,
        match="tool server lares-wiki: rate_limits: the gateway applies one limit to a "
        "route's tool calls, not 2",
    ):
        load_use_cases(_write(tmp_path, _limited(two)))


@pytest.mark.parametrize(
    "limit",
    [
        "{calls: 0, hours: 1, argument: name}",
        "{calls: 3, hours: 0, argument: name}",
        "{calls: 3, argument: name}",
        "{calls: 3, hours: 1}",
        "{calls: 3, hours: 1, argument: params.name}",
        '{calls: 3, hours: 1, argument: "name) || true"}',
        '{calls: 3, hours: 1, argument: ""}',
    ],
)
def test_a_rate_limit_that_counts_nothing_or_names_no_argument_is_refused(
    tmp_path: Path, limit: str
) -> None:
    """An argument is one name of the call's arguments: it goes into the gateway's expression
    as it is written."""
    with pytest.raises(ValueError, match="rate_limits"):
        load_use_cases(_write(tmp_path, _limited(f"[{limit}]")))


def test_an_enabled_use_case_names_only_declared_tool_servers(tmp_path: Path) -> None:
    broken = VALID.replace("    tools: [lares]\n", "    tools: [lares, cluster]\n", 1)

    with pytest.raises(ValueError, match="explain-episode: tools: no tool server named cluster"):
        load_use_cases(_write(tmp_path, broken))


def test_a_dormant_use_case_may_name_a_tool_server_still_to_be_built(tmp_path: Path) -> None:
    waiting = VALID.replace(
        "    tools: [lares, lares-memory]\n", "    tools: [lares, cluster]\n", 1
    )

    assert load_use_cases(_write(tmp_path, waiting))["propose-faults"].tools == ("lares", "cluster")


def test_an_event_use_case_cannot_hold_a_writing_server_yet(tmp_path: Path) -> None:
    """`/v1/runs` takes no tool list per run: every event run sees the API server's surface."""
    broken = VALID.replace("    tools: [lares]\n", "    tools: [lares, lares-wiki]\n", 1)

    with pytest.raises(
        ValueError, match="explain-episode: tools: lares-wiki writes, and /v1/runs gives"
    ):
        load_use_cases(_write(tmp_path, broken))


def test_the_chat_use_case_holds_no_writing_server(tmp_path: Path) -> None:
    """The chat's list is every person's ceiling: a writing server reaches only who names it."""
    broken = VALID.replace(
        "    tools: [lares, lares-control, github]\n",
        "    tools: [lares, lares-control, github, lares-wiki]\n",
    )

    with pytest.raises(
        ValueError,
        match="messenger: tools: lares-wiki writes and reaches only the persons who name it",
    ):
        load_use_cases(_write(tmp_path, broken))


# Propose as it would run: enabled, still naming its writing server and its model.
_PROPOSE_ENABLED = VALID.replace(
    '    dormant: "Waits for the GitHub App of #2114."\n', "    enabled: true\n", 1
)


def test_a_schedule_use_case_cannot_hold_a_writing_server_yet(tmp_path: Path) -> None:
    """The Jobs API takes no tool list per job: every cron job sees the cron surface only."""
    broken = _PROPOSE_ENABLED.replace("    model: gpt-6-sol\n", "", 1).replace(
        "    tools: [lares, lares-memory]\n", "    tools: [lares, lares-wiki]\n", 1
    )

    with pytest.raises(
        ValueError, match="propose-faults: tools: lares-wiki writes, and the Jobs API"
    ):
        load_use_cases(_write(tmp_path, broken))


def test_a_schedule_use_case_cannot_pin_a_model(tmp_path: Path) -> None:
    broken = _PROPOSE_ENABLED.replace(
        "    tools: [lares, lares-memory]\n", "    tools: [lares]\n", 1
    )

    with pytest.raises(ValueError, match="propose-faults: model: the Jobs API"):
        load_use_cases(_write(tmp_path, broken))


def test_a_schedule_use_case_reading_through_the_cron_surface_runs(tmp_path: Path) -> None:
    reading = _PROPOSE_ENABLED.replace(
        "    tools: [lares, lares-memory]\n", "    tools: [lares]\n", 1
    ).replace("    model: gpt-6-sol\n", "", 1)

    assert load_use_cases(_write(tmp_path, reading))["propose-faults"].is_schedule


def test_a_memory_server_is_granted_to_use_cases_that_keep_one(tmp_path: Path) -> None:
    broken = VALID.replace("    tools: [lares]\n", "    tools: [lares, lares-memory]\n", 1)

    with pytest.raises(
        ValueError,
        match="explain-episode: tools: lares-memory holds a use case's memory, "
        "and explain-episode keeps none",
    ):
        load_use_cases(_write(tmp_path, broken))


def test_a_schedule_use_case_holds_its_memory_through_the_cron_surface(tmp_path: Path) -> None:
    keeping = _PROPOSE_ENABLED.replace("    model: gpt-6-sol\n", "", 1)

    propose = load_use_cases(_write(tmp_path, keeping))["propose-faults"]
    assert propose.is_schedule
    assert propose.tools == ("lares", "lares-memory")


# A second schedule use case beside Propose: the cron surface is the one both jobs see.
_REPORT = """
  - name: energy-report
    sentence: Mails the monthly energy report.
    trigger:
      kind: schedule
      cron: "0 7 1 * *"
    skill: lares-energy-report
    tools: [lares]
    output: [mail]
    budget:
      tool_calls: 40
      minutes: 10
      runs_per_day: 1
    language: de
    memory: false
    enabled: true
"""


def test_a_shared_surface_carries_a_memory_only_when_every_use_case_on_it_keeps_one(
    tmp_path: Path,
) -> None:
    """Every cron job sees the cron surface, so a job that keeps no memory would see Propose's."""
    broken = _PROPOSE_ENABLED.replace("    model: gpt-6-sol\n", "", 1) + _REPORT

    with pytest.raises(
        ValueError,
        match="energy-report keeps no memory, and every cron job sees lares-memory, "
        "which propose-faults holds",
    ):
        load_use_cases(_write(tmp_path, broken))


def test_a_shared_surface_whose_every_use_case_keeps_a_memory_carries_it(tmp_path: Path) -> None:
    keeping = _PROPOSE_ENABLED.replace("    model: gpt-6-sol\n", "", 1) + _REPORT.replace(
        "    memory: false\n", "    memory: true\n"
    )

    assert load_use_cases(_write(tmp_path, keeping))["energy-report"].memory


def test_the_event_surface_is_shared_the_same_way(tmp_path: Path) -> None:
    second_event = """
  - name: explain-episode-again
    sentence: Explains an episode a second way, with a memory of its own.
    trigger:
      kind: event
      source: episode
      filter:
        escalated: 3
    skill: lares-explain-again
    tools: [lares, lares-memory]
    output: [stored]
    budget:
      tool_calls: 40
      minutes: 10
      runs_per_day: 10
    language: de
    memory: true
    enabled: true
"""
    with pytest.raises(
        ValueError,
        match="explain-episode keeps no memory, and every event run sees lares-memory, "
        "which explain-episode-again holds",
    ):
        load_use_cases(_write(tmp_path, VALID + second_event))


def test_a_request_server_is_granted_to_the_chat_only(tmp_path: Path) -> None:
    broken = VALID.replace("    tools: [lares]\n", "    tools: [lares, lares-control]\n", 1)

    with pytest.raises(ValueError, match="explain-episode: tools: lares-control places requests"):
        load_use_cases(_write(tmp_path, broken))


def test_a_glob_reaching_another_servers_tool_is_refused(tmp_path: Path) -> None:
    """A tool sits on one server: `get_*` on the read key would hand it the gate's read-back."""
    broken = VALID.replace("[list_*, get_episode, query_*]", "[list_*, get_*, query_*]", 1)

    with pytest.raises(
        ValueError,
        match="lares: get_\\* also grants get_write_request of tool server lares-control",
    ):
        load_use_cases(_write(tmp_path, broken))


@pytest.mark.parametrize(
    ("tools", "glob", "server", "access"),
    [
        ("[update_wiki_page]", "[update_*]", "lares-wiki", "write"),
        (
            "[request_knx_write, get_write_request]",
            '["?et_write_request"]',
            "lares-control",
            "request",
        ),
        (
            "[get_memory, append_memory]",
            '[get_memory, "[a]ppend_memory"]',
            "lares-memory",
            "memory",
        ),
    ],
)
def test_only_a_read_server_takes_a_glob(
    tmp_path: Path, tools: str, glob: str, server: str, access: str
) -> None:
    """A tool that is no read is named, on a tool server as on a connector: a glob would
    grant whatever the endpoint serves under a matching name."""
    broken = VALID.replace(f"    tools: {tools}\n", f"    tools: {glob}\n", 1)

    with pytest.raises(
        ValueError,
        match=f"tool server {server}: tools: .* is a glob; only a read server takes one, "
        f"a {access} server names its tools",
    ):
        load_use_cases(_write(tmp_path, broken))


_BRIDGE = "http://lares-mcp-bridge.lares-mcp-bridge.svc.cluster.local:8080/mcp"
# The bridge's endpoint written four other ways.
_SPELLINGS = [
    f"{_BRIDGE}/",
    _BRIDGE.replace("lares-mcp-bridge.lares", "LARES-MCP-BRIDGE.lares"),
    _BRIDGE.replace("http://", "HTTP://"),
    "http://lares-mcp-bridge.lares-mcp-bridge.svc.cluster.local:8080//mcp",
]


@pytest.mark.parametrize("spelling", _SPELLINGS)
def test_two_servers_on_one_endpoint_are_compared_however_its_url_is_written(
    tmp_path: Path, spelling: str
) -> None:
    """lares-control on the bridge under another spelling of its URL is still on the bridge:
    `get_*` on the read server would still hand it `get_write_request`."""
    start = VALID.index("  - name: lares-control\n")
    respelled = VALID[:start] + VALID[start:].replace(_BRIDGE, spelling, 1)
    broken = respelled.replace("[list_*, get_episode, query_*]", "[list_*, get_*, query_*]", 1)

    with pytest.raises(ValueError, match="also grants get_write_request of tool server"):
        load_use_cases(_write(tmp_path, broken))


@pytest.mark.parametrize("spelling", _SPELLINGS)
def test_a_connector_is_checked_against_its_endpoint_however_its_url_is_written(
    tmp_path: Path, spelling: str
) -> None:
    start = VALID.index("connectors:\n")
    respelled = VALID[:start] + VALID[start:].replace(_BRIDGE, spelling, 1)
    broken = respelled.replace(_CONNECTOR_TOOLS, '    tools:\n      read: ["*"]\n\n')

    with pytest.raises(ValueError, match="tool server lares-control grants request_knx_write"):
        load_use_cases(_write(tmp_path, broken))


def test_a_url_whose_port_is_no_number_is_refused(tmp_path: Path) -> None:
    broken = VALID.replace(_BRIDGE, _BRIDGE.replace(":8080", ":http"), 1)

    with pytest.raises(ValueError, match="tool_servers.0.url\n.*Port could not be cast"):
        load_use_cases(_write(tmp_path, broken))


def test_a_port_written_out_is_the_schemes_own(tmp_path: Path) -> None:
    """`https://host/mcp` and `https://host:443/mcp` are one endpoint."""
    hosted = VALID.replace(_BRIDGE, "https://mcp.example.com/mcp")
    start = hosted.index("connectors:\n")
    respelled = hosted[:start] + hosted[start:].replace(
        "https://mcp.example.com/mcp", "https://mcp.example.com:443/mcp", 1
    )
    broken = respelled.replace(_CONNECTOR_TOOLS, '    tools:\n      read: ["*"]\n\n')

    with pytest.raises(ValueError, match="tool server lares-control grants request_knx_write"):
        load_use_cases(_write(tmp_path, broken))


def test_one_tool_named_by_two_servers_is_refused(tmp_path: Path) -> None:
    broken = VALID.replace(
        "    tools: [get_memory, append_memory]\n",
        "    tools: [get_memory, append_memory, get_episode]\n",
    )

    with pytest.raises(ValueError, match="also grants get_episode"):
        load_use_cases(_write(tmp_path, broken))


def test_every_tool_server_is_one_kind_whatever_serves_it(tmp_path: Path) -> None:
    """GitHub's own server and the bridge alike: the gateway attaches a credential from a Secret."""
    github = load_use_case_file(_write(tmp_path, VALID)).tool_servers["github"]

    assert github.url == "http://github-mcp-server.agents.svc.cluster.local:8082/mcp"
    assert github.credential.secret == "github-mcp-server-token"
    assert github.credential.key == "token"
    assert github.credential.header == "Authorization"
    assert github.timeout_seconds == 60
    assert github.access == "read"
    assert github.tools == ("get_*", "list_*", "search_*", "issue_read", "pull_request_read")
    assert load_use_cases(_write(tmp_path, VALID))["messenger"].tools == (
        "lares",
        "lares-control",
        "github",
    )


def test_a_tool_server_names_no_client_of_its_own(tmp_path: Path) -> None:
    """The gateway signs the caller in and names it to the server; a server has no client."""
    broken = VALID.replace(
        "      header: Authorization\n    timeout_seconds: 60\n",
        "      header: Authorization\n    client: lares-github\n    timeout_seconds: 60\n",
        1,
    )

    with pytest.raises(ValueError, match="client"):
        load_use_cases(_write(tmp_path, broken))


def test_a_tool_server_without_its_kind_is_refused(tmp_path: Path) -> None:
    broken = VALID.replace("  - name: lares\n    kind: http\n", "  - name: lares\n", 1)

    with pytest.raises(ValueError, match="kind"):
        load_use_cases(_write(tmp_path, broken))


def test_the_gateway_is_read_beside_the_ledger_hook(tmp_path: Path) -> None:
    declared = load_use_case_file(_write(tmp_path, VALID))

    assert declared.gateway.url == "http://agentgateway.agents.svc.cluster.local:8080"
    assert declared.gateway.otlp_endpoint == (
        "http://alloy-alloy-receiver.alloy.svc.cluster.local:4318"
    )
    assert declared.gateway.key_env == "GATEWAY_KEY"


def test_a_file_without_the_gateway_is_refused(tmp_path: Path) -> None:
    broken = VALID.replace(
        "gateway:\n  url: http://agentgateway.agents.svc.cluster.local:8080\n", ""
    )
    broken = broken.replace(
        "  otlp_endpoint: http://alloy-alloy-receiver.alloy.svc.cluster.local:4318\n", ""
    )

    with pytest.raises(ValueError, match="gateway"):
        load_use_cases(_write(tmp_path, broken))


def test_the_one_server_rule_holds_among_the_servers_on_one_url(tmp_path: Path) -> None:
    """GitHub's `get_*` cannot reach the bridge's `get_write_request`: another endpoint."""
    declared = load_use_case_file(_write(tmp_path, VALID))

    assert "get_*" in declared.tool_servers["github"].tools
    assert "get_write_request" in declared.tool_servers["lares-control"].tools


def test_an_unknown_kind_of_tool_server_is_refused(tmp_path: Path) -> None:
    broken = VALID.replace("    kind: http\n", "    kind: gitlab\n", 1)

    with pytest.raises(ValueError, match="gitlab"):
        load_use_cases(_write(tmp_path, broken))


def test_a_file_without_the_ledger_hook_is_refused(tmp_path: Path) -> None:
    broken = VALID.replace("ledger_hook:", "unused:", 1)

    with pytest.raises(ValueError, match="ledger_hook"):
        load_use_cases(_write(tmp_path, broken))


ALERT_USE_CASE = """
  - name: investigate-alert
    sentence: Investigates a firing alert.
    trigger:
      kind: event
      source: alert
    skill: lares-investigate
    tools: [lares, cluster]
    output: [stored, alert]
    budget: {tool_calls: 40, minutes: 10, runs_per_day: 10}
    language: de
    memory: false
"""


def test_a_dormant_use_case_may_wait_for_an_event_source_still_to_be_built(
    tmp_path: Path,
) -> None:
    dormant = VALID + ALERT_USE_CASE + "    dormant: Waits for the alert path.\n"

    trigger = load_use_cases(_write(tmp_path, dormant))["investigate-alert"].trigger
    assert trigger.kind == "event"
    assert trigger.source == "alert"


def test_an_enabled_use_case_on_an_event_source_not_consumed_is_refused(tmp_path: Path) -> None:
    """Nothing reads the alert path yet; enabling it would declare runs that never start."""
    enabled = VALID + ALERT_USE_CASE.replace("[lares, cluster]", "[lares]") + "    enabled: true\n"

    with pytest.raises(ValueError, match="investigate-alert: .*episode events only"):
        load_use_cases(_write(tmp_path, enabled))


def test_an_episode_trigger_names_its_filter(tmp_path: Path) -> None:
    broken = VALID.replace("      filter:\n        appeared: 2\n        escalated: 2\n", "", 1)

    with pytest.raises(ValueError, match="filter"):
        load_use_cases(_write(tmp_path, broken))


def test_every_field_of_a_connector(tmp_path: Path) -> None:
    """A person's own MCP client: signed in through Authentik, on a public path of the gateway."""
    claude = load_use_case_file(_write(tmp_path, VALID)).connectors["claude-ai"]

    assert claude.path == "/mcp"
    # The gateway expands the variable at start, set per cluster.
    assert claude.issuer == "${AUTHENTIK_URL}/application/o/claude-ai/"
    assert claude.client_id == "claude-ai"
    assert claude.url == "http://lares-mcp-bridge.lares-mcp-bridge.svc.cluster.local:8080/mcp"
    assert claude.credential.key == "lares-mcp-bridge"
    assert claude.timeout_seconds == 60
    # Its tools by kind, in the words of a tool server's `access`.
    assert claude.tools == {
        "read": ("list_*", "get_episode", "query_*"),
        "request": ("request_knx_write",),
        "memory": ("get_memory", "append_memory"),
        "write": ("update_wiki_page", "set_verdict"),
    }


_CONNECTOR_TOOLS = VALID[VALID.index("    tools:\n      read:") : VALID.index("speech:\n")]


def _connector_tools(tools: str) -> str:
    """The declaration with the connector's tools replaced by these lines."""
    return VALID.replace(_CONNECTOR_TOOLS, f"    tools:\n{tools}\n")


def test_a_connector_holds_a_writing_tool_by_its_exact_name(tmp_path: Path) -> None:
    """`update_wiki_page` is lares-wiki's; `set_verdict` no tool server's, so the connector's
    word stands."""
    claude = load_use_case_file(_write(tmp_path, VALID)).connectors["claude-ai"]

    assert claude.tools["write"] == ("update_wiki_page", "set_verdict")


def test_a_connector_without_a_tool_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="tools"):
        load_use_cases(_write(tmp_path, _connector_tools("      read: []")))


def test_a_connectors_tools_as_one_list_are_refused(tmp_path: Path) -> None:
    """A list says no kind: `["*"]`, every tool of the server, is no declaration any more."""
    broken = VALID.replace(_CONNECTOR_TOOLS, '    tools: ["*"]\n\n')

    with pytest.raises(ValueError, match="tools"):
        load_use_cases(_write(tmp_path, broken))


def test_a_connector_kind_outside_the_vocabulary_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="delete"):
        load_use_cases(_write(tmp_path, _connector_tools("      delete: [drop_page]")))


@pytest.mark.parametrize("kind", ["write", "request", "memory"])
@pytest.mark.parametrize("glob", ["update_*", "?et_verdict", "[su]et_verdict"])
def test_a_glob_outside_read_is_refused_on_a_connector(
    tmp_path: Path, kind: str, glob: str
) -> None:
    """A tool that is no read is named: a glob would hand the connector what nobody wrote down."""
    broken = _connector_tools(f'      read: [list_*]\n      {kind}: ["{glob}"]')

    with pytest.raises(
        ValueError,
        match=f"connector claude-ai: tools: {kind}: .* is a glob; only read tools take one",
    ):
        load_use_cases(_write(tmp_path, broken))


def test_a_connector_kind_that_contradicts_the_tool_server_is_refused(tmp_path: Path) -> None:
    """lares-control grants `request_knx_write` as a request: the connector cannot call it a
    write, or the policy gateway would decide one tool two ways."""
    broken = _connector_tools("      read: [list_*]\n      write: [request_knx_write]")

    with pytest.raises(
        ValueError,
        match="connector claude-ai: tools: request_knx_write is declared write, and tool "
        "server lares-control grants request_knx_write as request",
    ):
        load_use_cases(_write(tmp_path, broken))


def test_a_connector_kind_that_contradicts_a_tool_servers_glob_is_refused(tmp_path: Path) -> None:
    broken = _connector_tools("      write: [list_episodes]")

    with pytest.raises(
        ValueError,
        match="connector claude-ai: tools: list_episodes is declared write, and tool "
        "server lares grants list_\\* as read",
    ):
        load_use_cases(_write(tmp_path, broken))


def test_a_connectors_glob_reaching_a_tool_of_another_kind_is_refused(tmp_path: Path) -> None:
    """Every tool of the bridge as a read would hand the connector the request tools."""
    with pytest.raises(
        ValueError,
        match="connector claude-ai: tools: \\* is declared read, and tool server "
        "lares-control grants request_knx_write as request",
    ):
        load_use_cases(_write(tmp_path, _connector_tools('      read: ["*"]')))


def test_a_connectors_glob_never_hands_it_a_writing_servers_tool(tmp_path: Path) -> None:
    """lares-wiki grants `update_wiki_page` as a write: no read glob of the connector takes
    it along."""
    broken = _connector_tools("      read: [list_*, update_*]")

    with pytest.raises(
        ValueError,
        match="connector claude-ai: tools: update_\\* is declared read, and tool server "
        "lares-wiki grants update_wiki_page as write",
    ):
        load_use_cases(_write(tmp_path, broken))


def test_a_connector_tool_of_two_kinds_is_refused(tmp_path: Path) -> None:
    """No tool server grants `set_verdict`, so only the connector can contradict itself."""
    broken = _connector_tools("      read: [list_*, set_*]\n      write: [set_verdict]")

    with pytest.raises(
        ValueError,
        match="connector claude-ai: tools: set_\\* is declared read and set_verdict write; "
        "a tool is of one kind",
    ):
        load_use_cases(_write(tmp_path, broken))


def test_a_connectors_kinds_are_checked_against_the_servers_on_its_url_only(
    tmp_path: Path,
) -> None:
    """On an endpoint no tool server is declared on, every tool as a read stands."""
    elsewhere = _connector_tools('      read: ["*"]').replace(
        "    client_id: claude-ai\n    url: http://lares-mcp-bridge.lares-mcp-bridge.svc.cluster."
        "local:8080/mcp\n",
        "    client_id: claude-ai\n    url: https://mcp.example.com/mcp\n",
    )

    claude = load_use_case_file(_write(tmp_path, elsewhere)).connectors["claude-ai"]
    assert claude.tools == {"read": ("*",)}


def test_a_file_without_connectors_declares_none(tmp_path: Path) -> None:
    start = VALID.index("connectors:\n")
    text = VALID[:start] + VALID[VALID.index("use_cases:\n") :]

    assert load_use_case_file(_write(tmp_path, text)).connectors == {}


def test_a_connector_taking_a_tool_servers_route_is_refused(tmp_path: Path) -> None:
    """Each route has its own name and path: a connector on `/harness/lares` would shadow lares."""
    broken = VALID.replace("    path: /mcp\n", "    path: /harness/lares\n", 1)

    with pytest.raises(ValueError, match="claude-ai: path /harness/lares is the route of"):
        load_use_cases(_write(tmp_path, broken))


def test_a_connector_named_like_a_tool_server_is_refused(tmp_path: Path) -> None:
    broken = VALID.replace("  - name: claude-ai\n", "  - name: lares\n", 1)

    with pytest.raises(ValueError, match="connector lares: the name is already"):
        load_use_cases(_write(tmp_path, broken))


def test_every_field_of_speech(tmp_path: Path) -> None:
    """Speech to text: OpenAI behind one route, for the profiles and each declared client."""
    speech = load_use_case_file(_write(tmp_path, VALID)).speech

    assert speech is not None
    assert speech.url == "https://api.openai.com"
    assert speech.credential.secret == "agentgateway-keys"
    assert speech.credential.key == "openai-api-key"
    assert speech.timeout_seconds == 60
    (client,) = speech.clients
    assert client.name == "open-webui"
    assert (client.key.secret, client.key.key) == ("agentgateway-keys", "open-webui-gateway-key")


def test_a_file_without_speech_declares_none(tmp_path: Path) -> None:
    text = VALID[: VALID.index("speech:\n")] + VALID[VALID.index("scripts:\n") :]

    assert load_use_case_file(_write(tmp_path, text)).speech is None


def test_two_speech_clients_of_one_name_are_refused(tmp_path: Path) -> None:
    """The gateway names a client in the trace by its name, so each names one client."""
    client = VALID[VALID.index("    - name: open-webui\n") : VALID.index("\nscripts:\n")]
    broken = VALID.replace(client, client * 2, 1)

    with pytest.raises(ValueError, match="speech client open-webui is declared twice"):
        load_use_cases(_write(tmp_path, broken))


def test_a_route_named_like_speech_is_refused(tmp_path: Path) -> None:
    broken = VALID.replace("  - name: claude-ai\n", "  - name: speech\n", 1)

    with pytest.raises(ValueError, match="connector speech: the name is already"):
        load_use_cases(_write(tmp_path, broken))


def test_a_connector_taking_the_speech_path_is_refused(tmp_path: Path) -> None:
    broken = VALID.replace("    path: /mcp\n", "    path: /v1/audio/transcriptions\n", 1)

    with pytest.raises(ValueError, match="path /v1/audio/transcriptions is the speech route"):
        load_use_cases(_write(tmp_path, broken))


def test_a_tool_server_named_like_speech_is_refused(tmp_path: Path) -> None:
    broken = VALID.replace("  - name: lares-wiki\n", "  - name: speech\n", 1)

    with pytest.raises(ValueError, match="tool server speech: the name is already"):
        load_use_cases(_write(tmp_path, broken))


@pytest.mark.parametrize(
    "url", ["api.openai.com", "ftp://api.openai.com", "https://api.openai.com/v1", "https://"]
)
def test_a_speech_url_that_is_no_address_is_refused(tmp_path: Path, url: str) -> None:
    """The gateway takes the host and port only; a path or another scheme would go unnoticed."""
    broken = VALID.replace("  url: https://api.openai.com\n", f"  url: {url}\n", 1)

    with pytest.raises(ValueError, match="speech: url is http\\(s\\)://host\\[:port\\]"):
        load_use_cases(_write(tmp_path, broken))


@pytest.mark.parametrize("name", ["Kim", "open_webui", "-webui"])
def test_a_speech_client_name_that_is_no_handle_is_refused(tmp_path: Path, name: str) -> None:
    """A client's name is written like a handle, so its variable is no person's."""
    broken = VALID.replace("    - name: open-webui\n", f"    - name: {name}\n", 1)

    with pytest.raises(ValueError, match="a client's name is written like a handle"):
        load_use_cases(_write(tmp_path, broken))


POLICY_GATEWAY = """
policy_gateway:
  address: lares-policy-gateway.lares-policy-gateway.svc.cluster.local:9191
  rest_address: lares-policy-gateway.lares-policy-gateway.svc.cluster.local:8181
"""


def test_the_policy_gateway_is_read_once_the_file_names_it(tmp_path: Path) -> None:
    declared = load_use_case_file(_write(tmp_path, VALID + POLICY_GATEWAY))

    assert declared.policy_gateway is not None
    assert declared.policy_gateway.address == (
        "lares-policy-gateway.lares-policy-gateway.svc.cluster.local:9191"
    )


def test_the_policy_gateway_names_where_its_hidden_list_is_read(tmp_path: Path) -> None:
    declared = load_use_case_file(_write(tmp_path, VALID + POLICY_GATEWAY))

    assert declared.policy_gateway is not None
    assert declared.policy_gateway.rest_address == (
        "lares-policy-gateway.lares-policy-gateway.svc.cluster.local:8181"
    )


def test_a_policy_gateway_without_its_rest_address_is_refused(tmp_path: Path) -> None:
    """The trigger reads the hidden list there; without it nothing would be hidden."""
    broken = VALID + "\npolicy_gateway:\n  address: opa:9191\n"

    with pytest.raises(ValueError, match="rest_address"):
        load_use_cases(_write(tmp_path, broken))


def test_a_file_without_the_policy_gateway_declares_none(tmp_path: Path) -> None:
    assert load_use_case_file(_write(tmp_path, VALID)).policy_gateway is None


@pytest.mark.parametrize(
    "address",
    ["opa", "http://opa:9191", "opa:grpc", '":9191"', "opa:9191/check", "opa:0", "opa:65536"],
)
def test_a_policy_gateway_address_that_is_no_host_and_port_is_refused(
    tmp_path: Path, address: str
) -> None:
    """The agent gateway dials a host and a port; anything else it would refuse at start."""
    broken = VALID + f"\npolicy_gateway:\n  address: {address}\n  rest_address: opa:8181\n"

    with pytest.raises(ValueError, match="policy_gateway: address is host:port"):
        load_use_cases(_write(tmp_path, broken))


@pytest.mark.parametrize("address", ["opa", "http://opa:8181", "opa:8181/v1/data", "opa:0"])
def test_a_policy_gateway_rest_address_that_is_no_host_and_port_is_refused(
    tmp_path: Path, address: str
) -> None:
    broken = VALID + f"\npolicy_gateway:\n  address: opa:9191\n  rest_address: {address}\n"

    with pytest.raises(ValueError, match="policy_gateway: rest_address is host:port"):
        load_use_cases(_write(tmp_path, broken))
