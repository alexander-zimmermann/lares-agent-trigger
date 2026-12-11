"""The rendered routes run as the gateway runs them: agentgateway, Open Policy Agent, GitHub's
server, a bridge, Authentik and OpenAI.

The gateway starts as its chart starts it with the rendered values: every
variable they name set from its sealed key, every sealed key a value of its
own, and the chart's config file and every credential laid into a volume the
way kubelet lays a ConfigMap or Secret into a pod: a timestamped directory
behind `..data`, swapped whole on a change. The cluster's Authentik comes in as the overlay sets it.
Each upstream answers under the name the declaration gives it, on a network
of their own. The bridge is a stand-in, under the bridge's name and under
GitHub's, that lists a tool no route serves and answers with the key it was
called with and the caller the gateway named: what a route attached shows
there. Authentik is a stand-in serving one application's discovery and
signing keys; the test signs the tokens. OpenAI is a stand-in over plain
HTTP, where the declaration names OpenAI's own address, that echoes the key
and the upload it got. The policy gateway is no stand-in: Open Policy Agent's
Envoy image under the declared address, deciding by `policy.rego`, with its
decision log on the console and following the trace of the call it is asked
about. What it was asked is read from that log, on a tool server's route and
on a connector's. Two connectors sign in with one Authentik application, each
on the public path of its tool server. The rate limit is the gateway's own: the route of the
server that declares one counts in the gateway's memory for as long as it
runs, so each test of it calls names of its own, and one test alone calls
without a name.
"""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx
import jwt
import pytest
import yaml
from cryptography.hazmat.primitives.asymmetric import rsa

from lares_agent_trigger.generate import render
from lares_agent_trigger.persons import load_persons_file
from lares_agent_trigger.use_cases import ToolServer, load_use_case_file

from .test_generate import PERSONS, SETTINGS, USE_CASES

# What lares deploys; Renovate bumps it.
GATEWAY_IMAGE = "cr.agentgateway.dev/agentgateway:v1.8.1"
# The policy gateway: Open Policy Agent with Envoy's external authorization built in.
POLICY_GATEWAY_IMAGE = "openpolicyagent/opa:1.23.0-envoy-static"
# The stand-in bridge's interpreter.
BRIDGE_IMAGE = "python:3.15-slim"

FAKE_BRIDGE = Path(__file__).parent / "fake_bridge.py"
FAKE_AUTHENTIK = Path(__file__).parent / "fake_authentik.py"
FAKE_OPENAI = Path(__file__).parent / "fake_openai.py"
FAKE_COLLECTOR = Path(__file__).parent / "fake_collector.py"
# The rules the test's policy gateway decides by, and the rule its answer is read from.
POLICY = Path(__file__).parent / "policy.rego"
POLICY_DECISION = "lares/policy/decision"
# Where the stand-in OpenAI answers, in place of the declared https://api.openai.com.
OPENAI_URL = "http://openai:8090"
# The cluster's Authentik, as the gateway's overlay sets it.
AUTHENTIK_URL = "http://authentik:9000"
# The name people reach the wiki's server under, as the gateway's overlay sets it.
WIKI_HOST = "wiki.example.com"
# The share of traces the gateway keeps, which lares sets beside the rendered values: every
# one here, so a span the test looks for is never sampled out.
SAMPLING_RATIO = "1.0"
SIGNING_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
# Where the test lays the chart's config file, and the rendered chart values mount the
# credentials.
MOUNT = "/etc/agentgateway"
TOKEN = "ghs_not-a-token"

# Writes files into a directory the way kubelet's AtomicWriter updates a Secret volume.
_ATOMIC_WRITE = """
import os, shutil, sys, time
root, files = sys.argv[1], dict(arg.split("=", 1) for arg in sys.argv[2:])
os.makedirs(root, exist_ok=True)
stamp = time.strftime("..%Y_%m_%d_%H_%M_%S.") + str(time.time_ns() % 10**9).zfill(9)
os.mkdir(os.path.join(root, stamp))
for name, text in files.items():
    with open(os.path.join(root, stamp, name), "w") as f:
        f.write(text)
data = os.path.join(root, "..data")
old = os.readlink(data) if os.path.islink(data) else None
os.symlink(stamp, os.path.join(root, "..data_tmp"))
os.rename(os.path.join(root, "..data_tmp"), data)
for name in files:
    if not os.path.islink(os.path.join(root, name)):
        os.symlink(os.path.join("..data", name), os.path.join(root, name))
if old:
    shutil.rmtree(os.path.join(root, old))
"""


def _docker(*args: str) -> str:
    return subprocess.run(
        ["docker", *args], check=True, capture_output=True, text=True, timeout=300
    ).stdout.strip()


def _value(key: str) -> str:
    """What a sealed key holds in this test."""
    return f"value-of-{key}"


@dataclass
class Gateway:
    url: str
    container: str
    volume: str
    # Where the test reads what the stand-in OTLP receiver got.
    collector: str
    # The policy gateway's container.
    policy_gateway: str

    def write(self, directory: str, files: dict[str, str]) -> None:
        """Lay files into the gateway's volume as kubelet does, swapping the whole directory."""
        _docker(
            "run",
            "--rm",
            "-v",
            f"{self.volume}:{MOUNT}",
            BRIDGE_IMAGE,
            "python",
            "-I",
            "-c",
            _ATOMIC_WRITE,
            f"{MOUNT}/{directory}",
            *(f"{name}={text}" for name, text in files.items()),
        )

    def started_at(self) -> str:
        return _docker("inspect", "--format", "{{.State.StartedAt}}", self.container)


@dataclass(frozen=True)
class Rendered:
    # The gateway's chart values.
    values: dict[str, Any]
    github: ToolServer

    def config(self) -> dict[str, Any]:
        """The chart's config file: the routes, and of the gateway's own settings the admin
        port off."""
        return {**self.values["config"], "config": {"adminAddr": "off"}}

    def variables(self) -> dict[str, str]:
        """Each variable the values set, holding its sealed key."""
        return {
            entry["name"]: _value(entry["valueFrom"]["secretKeyRef"]["key"])
            for entry in self.values["extraEnv"]
        }

    def credentials(self) -> dict[str, dict[str, str]]:
        """Each mounted Secret's files: GitHub's a token, every other key a value of its own."""
        credentials: dict[str, dict[str, str]] = {}
        for volume in self.values["extraVolumes"]:
            if "secret" not in volume:
                continue
            secret = volume["secret"]["secretName"]
            keys = [item["key"] for item in volume["secret"]["items"]]
            token = secret == self.github.credential.secret
            credentials[secret] = {key: TOKEN if token else _value(key) for key in keys}
        return credentials


@pytest.fixture(scope="module")
def rendered(tmp_path_factory: pytest.TempPathFactory) -> Rendered:
    """The declaration rendered with speech going to the stand-in OpenAI."""
    use_cases = tmp_path_factory.mktemp("rendering") / "use-cases.yaml"
    text = USE_CASES.read_text(encoding="utf-8")
    use_cases.write_text(text.replace("https://api.openai.com", OPENAI_URL), encoding="utf-8")
    declared = load_use_case_file(use_cases)
    rendering = render(
        declared, load_persons_file(PERSONS, declared), SETTINGS.read_text(encoding="utf-8")
    )
    github = declared.tool_servers["github"]
    return Rendered(values=yaml.safe_load(rendering.routes_values), github=github)


@pytest.fixture(scope="module")
def gateway(rendered: Rendered) -> Iterator[Gateway]:
    """The gateway as the chart starts it: one config file, the routes in it."""
    github = rendered.github
    declared = load_use_case_file(USE_CASES)
    bridge_host = urlsplit(declared.tool_servers["lares"].url).hostname
    github_host = urlsplit(github.url).hostname
    assert bridge_host is not None and github_host is not None
    run = uuid.uuid4().hex[:8]
    network, volume = f"gateway-test-{run}", f"gateway-test-{run}"
    containers: list[str] = []
    _docker("network", "create", network)
    _docker("volume", "create", volume)
    try:
        gateway = Gateway(url="", container="", volume=volume, collector="", policy_gateway="")
        gateway.write("config", {"config.yaml": yaml.safe_dump(rendered.config())})
        for secret, files in rendered.credentials().items():
            gateway.write(f"credentials/{secret}", files)
        # Every connector signs in with the one application.
        (issuer,) = {connector.issuer for connector in declared.connectors.values()}
        issuer = issuer.replace("${AUTHENTIK_URL}", AUTHENTIK_URL)
        jwk = {**jwt.algorithms.RSAAlgorithm.to_jwk(SIGNING_KEY.public_key(), as_dict=True)}
        jwks = json.dumps({"keys": [{**jwk, "kid": "authentik", "alg": "RS256", "use": "sig"}]})
        containers.append(_stand_in(network, "authentik", FAKE_AUTHENTIK, ISSUER=issuer, JWKS=jwks))
        containers.append(_stand_in(network, bridge_host, FAKE_BRIDGE))
        containers.append(
            _stand_in(network, github_host, FAKE_BRIDGE, PORT=str(urlsplit(github.url).port))
        )
        openai = urlsplit(OPENAI_URL)
        containers.append(
            _stand_in(network, str(openai.hostname), FAKE_OPENAI, PORT=str(openai.port))
        )
        otlp = urlsplit(declared.gateway.otlp_endpoint)
        collector = _stand_in(
            network, str(otlp.hostname), FAKE_COLLECTOR, publish=otlp.port, PORT=str(otlp.port)
        )
        containers.append(collector)
        gateway.collector = f"http://127.0.0.1:{_published(collector, otlp.port)}"
        assert declared.policy_gateway is not None
        gateway.policy_gateway = _policy_gateway(network, declared.policy_gateway.address)
        containers.append(gateway.policy_gateway)
        port = urlsplit(declared.gateway.url).port
        container = _docker(
            "run",
            "-d",
            "--network",
            network,
            "-p",
            f"127.0.0.1::{port}",
            *(
                option
                for name, value in rendered.variables().items()
                for option in ("-e", f"{name}={value}")
            ),
            "-e",
            f"AUTHENTIK_URL={AUTHENTIK_URL}",
            "-e",
            f"WIKI_HOST={WIKI_HOST}",
            "-e",
            f"TRACING_SAMPLING_RATIO={SAMPLING_RATIO}",
            "--mount",
            f"type=volume,src={volume},dst={MOUNT},readonly",
            GATEWAY_IMAGE,
            "-f",
            f"{MOUNT}/config/config.yaml",
        )
        containers.append(container)
        gateway.url = f"http://127.0.0.1:{_published(container, port)}"
        gateway.container = container
        _wait_until_serving(gateway)
        _wait_until_deciding(gateway)
        yield gateway
    finally:
        for container in containers:
            subprocess.run(["docker", "rm", "-f", container], capture_output=True)
        subprocess.run(["docker", "volume", "rm", volume], capture_output=True)
        subprocess.run(["docker", "network", "rm", network], capture_output=True)


def _stand_in(
    network: str, alias: str, script: Path, publish: int | None = None, **env: str
) -> str:
    """A stand-in on the gateway's network under the name it answers to: one script of the
    standard library, with its settings as variables; `publish` opens its port to the test."""
    return _docker(
        "run",
        "-d",
        "--network",
        network,
        "--network-alias",
        alias,
        *(["-p", f"127.0.0.1::{publish}"] if publish is not None else []),
        *(option for name, value in env.items() for option in ("-e", f"{name}={value}")),
        "-v",
        f"{script}:/{script.name}:ro",
        BRIDGE_IMAGE,
        "python",
        "-I",
        f"/{script.name}",
    )


def _policy_gateway(network: str, address: str) -> str:
    """Open Policy Agent under the declared address, answering Envoy's external authorization.

    Every decision is a line on its console. It follows the trace of the call
    it is asked about and starts none of its own; nothing receives its spans
    here, the trace id on the decision line is what the test reads.
    """
    host, port = address.rsplit(":", 1)
    settings = {
        "plugins.envoy_ext_authz_grpc.addr": f":{port}",
        "plugins.envoy_ext_authz_grpc.path": POLICY_DECISION,
        "decision_logs.console": "true",
        "distributed_tracing.type": "grpc",
        "distributed_tracing.sample_percentage": "0",
    }
    return _docker(
        "run",
        "-d",
        "--network",
        network,
        "--network-alias",
        host,
        "-v",
        f"{POLICY}:/policy/{POLICY.name}:ro",
        POLICY_GATEWAY_IMAGE,
        "run",
        "--server",
        *(option for name, value in settings.items() for option in ("--set", f"{name}={value}")),
        f"/policy/{POLICY.name}",
    )


def _published(container: str, port: int | None) -> str:
    """The host port Docker opened for the container's port."""
    return _docker("port", container, str(port)).splitlines()[0].rsplit(":", 1)[1]


def _wait_until_serving(gateway: Gateway) -> None:
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            if _initialize(gateway, "github", _value("kim-gateway-key")) == 200:
                return
        except httpx.TransportError:
            pass
        time.sleep(0.5)
    raise AssertionError(_logs(gateway.container))


def _wait_until_deciding(gateway: Gateway) -> None:
    """A tool call is answered once the policy gateway decides; until then it is refused."""
    session = _open(gateway, "github", _value("kim-gateway-key"))
    if _answered(lambda: session.answer("get_episode").status_code, 200) != 200:
        raise AssertionError(_logs(gateway.policy_gateway))


def _logs(container: str) -> str:
    """Everything the container wrote, to either stream."""
    logs = subprocess.run(
        ["docker", "logs", container], check=True, capture_output=True, text=True, timeout=300
    )
    return logs.stdout + logs.stderr


class _Session:
    """One client on one route, as the harness holds it: one handshake, then its requests.

    It keeps the session id the gateway hands out, if it hands one out. A
    tool server's route is `/harness/<route>`; `path` is a connector's.
    """

    def __init__(
        self,
        gateway: Gateway,
        route: str,
        key: str | None,
        headers: dict[str, str] | None = None,
        path: str | None = None,
    ) -> None:
        self._url = f"{gateway.url}{path or f'/harness/{route}'}"
        self._headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "MCP-Protocol-Version": "2025-11-25",
            **({"Authorization": f"Bearer {key}"} if key is not None else {}),
            **(headers or {}),
        }
        self._ids = iter(range(1, 1000))

    def _post(self, message: dict[str, Any]) -> httpx.Response:
        response = httpx.post(
            self._url, json={"jsonrpc": "2.0", **message}, headers=self._headers, timeout=30
        )
        if "mcp-session-id" in response.headers:
            self._headers["Mcp-Session-Id"] = response.headers["mcp-session-id"]
        return response

    def initialize(self) -> int:
        params = {
            "protocolVersion": "2025-11-25",
            "capabilities": {},
            "clientInfo": {"name": "test", "version": "0"},
        }
        response = self._post({"id": next(self._ids), "method": "initialize", "params": params})
        if response.status_code == 200:
            self.notify("notifications/initialized")
        return response.status_code

    def notify(self, method: str) -> int:
        return self._post({"method": method}).status_code

    def request(self, method: str, **params: Any) -> dict[str, Any]:
        response = self._post({"id": next(self._ids), "method": method, "params": params})
        text = response.text
        # The answer comes as JSON or as one server-sent event.
        if "text/event-stream" in response.headers.get("content-type", ""):
            text = [line[5:] for line in text.splitlines() if line.startswith("data:")][-1]
        message: dict[str, Any] = json.loads(text)
        return message

    def tools(self) -> list[str]:
        return [tool["name"] for tool in self.request("tools/list")["result"]["tools"]]

    def call(self, tool: str, **arguments: Any) -> dict[str, Any]:
        return self.request("tools/call", name=tool, arguments=arguments)

    def answer(self, tool: str, **arguments: Any) -> httpx.Response:
        """The gateway's answer to a tool call as it came: its status, its headers, its body."""
        params = {"name": tool, "arguments": arguments}
        return self._post({"id": next(self._ids), "method": "tools/call", "params": params})

    def caller(self, tool: str) -> dict[str, str | None]:
        """What the bridge was told about the call: its key, the client and the person."""
        answer: dict[str, str | None] = json.loads(self.call(tool)["result"]["content"][0]["text"])
        return answer


def _initialize(gateway: Gateway, route: str, key: str | None) -> int:
    return _Session(gateway, route, key).initialize()


def _open(
    gateway: Gateway, route: str, key: str, headers: dict[str, str] | None = None
) -> _Session:
    session = _Session(gateway, route, key, headers)
    assert session.initialize() == 200
    return session


def _token(username: str, **claims: Any) -> str:
    """An access token of the connectors' Authentik application for this username."""
    issuer = f"{AUTHENTIK_URL}/application/o/claude-ai/"
    now = int(time.time())
    payload = {
        "iss": issuer,
        "aud": "claude-ai",
        "sub": f"sub-{username}",
        "preferred_username": username,
        "iat": now,
        "exp": now + 600,
        **claims,
    }
    return jwt.encode(payload, SIGNING_KEY, algorithm="RS256", headers={"kid": "authentik"})


# The tool servers the declaration's two connectors serve: `claude-ai-lares` the read
# server, `claude-ai-lares-wiki` the wiki's writing server.
READS, WIKI = "lares", "lares-wiki"


def _connector(
    gateway: Gateway, token: str | None, server: str = READS, headers: dict[str, str] | None = None
) -> _Session:
    """A person's own client on the connector of this tool server."""
    return _Session(gateway, server, token, headers, path=f"/connector/{server}")


BRIDGE_KEY = f"Bearer {_value('lares-mcp-bridge')}"


def test_a_profiles_key_opens_the_routes_it_holds_and_no_other(gateway: Gateway) -> None:
    """One key per profile; which routes it opens is the route's list of profiles."""
    machines, kim, lou = _value("gateway-key"), _value("kim-gateway-key"), _value("lou-gateway-key")

    # The machines hold the event run's and the schedule's servers.
    assert _initialize(gateway, "lares", machines) == 200
    assert _initialize(gateway, "lares-memory", machines) == 200
    assert _initialize(gateway, "lares-control", machines) == 401
    assert _initialize(gateway, "github", machines) == 401
    # kim holds the chat's servers, lou the read server only.
    assert _initialize(gateway, "lares", kim) == 200
    assert _initialize(gateway, "lares-control", kim) == 200
    assert _initialize(gateway, "github", kim) == 200
    assert _initialize(gateway, "lares-memory", kim) == 401
    assert _initialize(gateway, "lares", lou) == 200
    assert _initialize(gateway, "lares-control", lou) == 401
    # The writing server reaches only kim, who names it.
    assert _initialize(gateway, "lares-wiki", kim) == 200
    assert _initialize(gateway, "lares-wiki", lou) == 401
    assert _initialize(gateway, "lares-wiki", machines) == 401
    # The server that demands a card reaches kim and lou, who name it.
    assert _initialize(gateway, "lares-knx-write", kim) == 200
    assert _initialize(gateway, "lares-knx-write", lou) == 200
    assert _initialize(gateway, "lares-knx-write", machines) == 401
    assert _initialize(gateway, "lares", None) == 401


def test_a_tool_outside_a_servers_tools_is_neither_listed_nor_callable(gateway: Gateway) -> None:
    key = _value("gateway-key")

    # The read server's tools: no verdict, no request through the gate, no memory.
    lares = _open(gateway, "lares", key)
    assert lares.tools() == ["list_episodes", "get_episode", "query_timeseries"]
    # The stand-in bridge answers every call, so no result is the gateway's refusal.
    assert "result" not in lares.call("set_verdict")
    memory = _open(gateway, "lares-memory", key)
    assert memory.tools() == ["get_memory"]


def test_each_route_names_its_client_and_the_keys_person_to_the_bridge(gateway: Gateway) -> None:
    """The caller's key never reaches the bridge; the gateway's key does, and who called."""
    calls = {
        ("lares", "gateway-key", "get_episode"): None,
        ("lares", "kim-gateway-key", "get_episode"): "kim",
        ("lares-control", "kim-gateway-key", "request_knx_write"): "kim",
        ("lares-memory", "gateway-key", "get_memory"): None,
    }
    for (route, key, tool), enduser in calls.items():
        caller = _open(gateway, route, _value(key)).caller(tool)
        assert caller == {"authorization": BRIDGE_KEY, "client": route, "enduser": enduser}, key


def test_a_caller_never_names_itself_to_the_bridge(gateway: Gateway) -> None:
    """The headers a caller sends are overwritten, or dropped where the key names nobody."""
    forged = {"X-Client-Id": "github", "X-Enduser-Id": "lou"}

    machines = _open(gateway, "lares", _value("gateway-key"), forged)
    kim = _open(gateway, "lares", _value("kim-gateway-key"), forged)

    assert machines.caller("get_episode") == {
        "authorization": BRIDGE_KEY,
        "client": "lares",
        "enduser": None,
    }
    assert kim.caller("get_episode")["enduser"] == "kim"


def test_a_route_attaches_its_servers_credential_from_the_mounted_file(gateway: Gateway) -> None:
    """GitHub's route carries the token laid into its Secret's directory, never the caller's key."""
    caller = _open(gateway, "github", _value("kim-gateway-key")).caller("get_episode")

    assert caller == {"authorization": f"Bearer {TOKEN}", "client": "github", "enduser": "kim"}


def test_a_renewed_credential_reaches_an_open_session_without_a_restart(
    gateway: Gateway, rendered: Rendered
) -> None:
    """kubelet swaps a credential's Secret in; the harness's open session carries it next.

    The bridge's key is renewed here, the way the GitHub token is every 30 minutes.
    """
    started = gateway.started_at()
    session = _open(gateway, "lares", _value("gateway-key"))
    assert session.caller("get_episode")["authorization"] == BRIDGE_KEY

    keys = rendered.credentials()["agentgateway-keys"]
    gateway.write("credentials/agentgateway-keys", {**keys, "lares-mcp-bridge": "new"})

    assert _seen(session, "Bearer new") == "Bearer new"
    assert gateway.started_at() == started
    # The other tests read the key the volume held.
    gateway.write("credentials/agentgateway-keys", keys)
    assert _seen(session, BRIDGE_KEY) == BRIDGE_KEY


def test_a_call_longer_than_the_gateways_own_ten_seconds_returns(gateway: Gateway) -> None:
    """The route waits its server's `timeout_seconds` for a reply that comes only once done."""
    session = _open(gateway, "lares", _value("gateway-key"))

    answer = session.call("get_episode", seconds=12)

    assert json.loads(answer["result"]["content"][0]["text"])["client"] == "lares"


def test_a_changed_route_reaches_the_gateway_without_a_restart(
    gateway: Gateway, rendered: Rendered
) -> None:
    """kubelet swaps the chart's ConfigMap in; a route taken out is gone, and back once it
    returns, without a restart."""
    started = gateway.started_at()
    config = rendered.config()
    without = {**config, "routes": [r for r in config["routes"] if r["name"] != "github"]}
    kim = _value("kim-gateway-key")

    gateway.write("config", {"config.yaml": yaml.safe_dump(without)})
    assert _answered(lambda: _initialize(gateway, "github", kim), 404) == 404
    assert gateway.started_at() == started
    # The other tests call GitHub's route.
    gateway.write("config", {"config.yaml": yaml.safe_dump(config)})
    assert _answered(lambda: _initialize(gateway, "github", kim), 200) == 200


def _answered(ask: Callable[[], int], status: int) -> int:
    """The status `ask` answers with, once it is `status` or 30 seconds have passed."""
    deadline = time.monotonic() + 30
    answered = ask()
    while time.monotonic() < deadline and answered != status:
        time.sleep(0.5)
        answered = ask()
    return answered


def _seen(session: _Session, key: str) -> str | None:
    """The key the bridge is called with, once it is `key` or 30 seconds have passed."""
    deadline = time.monotonic() + 30
    seen = session.caller("get_episode")["authorization"]
    while time.monotonic() < deadline and seen != key:
        time.sleep(0.5)
        seen = session.caller("get_episode")["authorization"]
    return seen


def test_a_connector_without_a_token_points_the_client_at_its_sign_in(gateway: Gateway) -> None:
    """A 401 naming the metadata, which names the gateway as the authorization server."""
    response = httpx.post(f"{gateway.url}/connector/lares", json={}, timeout=30)

    assert response.status_code == 401
    metadata = f"{gateway.url}/.well-known/oauth-protected-resource/connector/lares"
    assert response.headers["www-authenticate"] == f'Bearer resource_metadata="{metadata}"'
    resource = httpx.get(metadata, timeout=30).json()
    assert resource["resource"] == f"{gateway.url}/connector/lares"
    assert resource["authorization_servers"] == [f"{gateway.url}/connector/lares"]
    assert "offline_access" in resource["scopes_supported"]


def test_a_connector_behind_tls_names_its_public_address(gateway: Gateway) -> None:
    """Behind the ingress, the scheme comes from `X-Forwarded-Proto` and the host from `Host`."""
    public = {"Host": "mcp.example.org", "X-Forwarded-Proto": "https"}

    response = httpx.post(f"{gateway.url}/connector/lares", json={}, headers=public, timeout=30)
    metadata = "https://mcp.example.org/.well-known/oauth-protected-resource/connector/lares"
    assert response.headers["www-authenticate"] == f'Bearer resource_metadata="{metadata}"'
    resource = httpx.get(
        f"{gateway.url}/.well-known/oauth-protected-resource/connector/lares",
        headers=public,
        timeout=30,
    ).json()
    assert resource["resource"] == "https://mcp.example.org/connector/lares"
    assert resource["authorization_servers"] == ["https://mcp.example.org/connector/lares"]


def test_a_connector_hands_out_authentiks_endpoints_and_its_one_client(gateway: Gateway) -> None:
    """Authentik registers no clients: the gateway answers with the pre-registered one."""
    server = httpx.get(
        f"{gateway.url}/.well-known/oauth-authorization-server/connector/lares", timeout=30
    ).json()
    assert server["authorization_endpoint"] == (
        f"{AUTHENTIK_URL}/application/o/claude-ai/authorize/"
    )
    assert server["registration_endpoint"].endswith("/connector/lares/client-registration")

    registered = httpx.post(
        f"{gateway.url}/.well-known/oauth-authorization-server/connector/lares/client-registration",
        json={"redirect_uris": ["https://claude.ai/api/mcp/auth_callback"]},
        timeout=30,
    )
    assert registered.json()["client_id"] == "claude-ai"


def test_a_connector_serves_a_declared_person_what_its_tool_servers_route_serves(
    gateway: Gateway,
) -> None:
    """The read server's tools and no other of the bridge's, under the server's credential;
    the bridge is told the connector and the person."""
    session = _connector(gateway, _token("kim"))

    assert session.initialize() == 200
    assert session.tools() == _open(gateway, READS, _value("kim-gateway-key")).tools()
    assert session.tools() == ["list_episodes", "get_episode", "query_timeseries"]
    assert session.caller("get_episode") == {
        "authorization": BRIDGE_KEY,
        "client": "claude-ai-lares",
        "enduser": "kim",
    }


def test_a_second_connector_on_its_own_path_takes_a_token_of_the_shared_client(
    gateway: Gateway,
) -> None:
    """One token, signed for the one application, opens both connectors: each lists its own
    tool server's tools and calls them under its own name."""
    token = _token("kim")
    reads, wiki = _connector(gateway, token), _connector(gateway, token, WIKI)

    assert reads.initialize() == 200
    assert wiki.initialize() == 200
    assert wiki.tools() == ["update_wiki_page"]
    assert "update_wiki_page" not in reads.tools()
    assert wiki.caller("update_wiki_page") == {
        "authorization": BRIDGE_KEY,
        "client": "claude-ai-lares-wiki",
        "enduser": "kim",
        "forwarded_host": WIKI_HOST,
        "forwarded_proto": "https",
    }


def test_a_token_of_the_shared_client_opens_only_the_connectors_its_person_holds(
    gateway: Gateway,
) -> None:
    """lou holds the read connector alone: their token, valid for the application both
    connectors sign in with, is refused on the wiki's as a stranger's is."""
    token = _token("lou")

    assert _connector(gateway, token).initialize() == 200
    assert _connector(gateway, token, WIKI).initialize() == 500


def test_a_keyed_route_takes_no_token_and_a_connector_no_key(gateway: Gateway) -> None:
    """Each door has its own lock: a person's token opens no `/harness/` route, and a
    profile's key no connector."""
    assert _initialize(gateway, READS, _token("kim")) == 401
    assert _connector(gateway, _value("kim-gateway-key")).initialize() == 401


def test_a_connector_refuses_anyone_else(gateway: Gateway) -> None:
    """Authentik may sign in someone the declaration does not name: the handshake fails at the
    gateway, before the call to the bridge, which would answer a handshake."""
    assert _connector(gateway, _token("stranger")).initialize() == 500


def test_a_connector_caller_never_names_itself_to_the_bridge(gateway: Gateway) -> None:
    """The person comes from the token, whatever headers the client sends."""
    forged = {"X-Client-Id": "lares", "X-Enduser-Id": "lou"}
    session = _connector(gateway, _token("kim"), headers=forged)

    assert session.initialize() == 200
    assert session.caller("get_episode") == {
        "authorization": BRIDGE_KEY,
        "client": "claude-ai-lares",
        "enduser": "kim",
    }


@pytest.mark.parametrize(
    "claims",
    [{"aud": "another-application"}, {"iss": "http://authentik:9000/application/o/other/"}],
)
def test_a_connector_refuses_a_token_of_another_application(
    gateway: Gateway, claims: dict[str, str]
) -> None:
    assert _connector(gateway, _token("kim", **claims)).initialize() == 401


# The first bytes of an Ogg file, as a voice message from Discord or Open WebUI starts.
AUDIO = b"OggS\x00\x02" + bytes(range(256)) * 8


def _transcribe(gateway: Gateway, key: str | None) -> tuple[bytes, httpx.Response]:
    """A transcription as Hermes and Open WebUI send it, a form with the model and the file:
    the body sent, and the answer."""
    request = httpx.Request(
        "POST",
        f"{gateway.url}/v1/audio/transcriptions",
        data={"model": "whisper-1", "language": "de"},
        files={"file": ("voice.ogg", AUDIO, "audio/ogg")},
        headers={"Authorization": f"Bearer {key}"} if key is not None else {},
    )
    with httpx.Client(timeout=30) as client:
        return request.read(), client.send(request)


def test_speech_passes_the_upload_on_under_openais_key(gateway: Gateway) -> None:
    """The form reaches OpenAI byte for byte, with the mounted key in place of the caller's."""
    sent, response = _transcribe(gateway, _value("kim-gateway-key"))

    assert response.status_code == 200
    assert response.json() == {
        "text": "Hallo aus der Küche",
        "path": "/v1/audio/transcriptions",
        "authorization": f"Bearer {_value('openai-api-key')}",
        "content_type": response.request.headers["content-type"],
        "body_sha256": hashlib.sha256(sent).hexdigest(),
    }


def test_speech_takes_every_profiles_key_and_each_clients_and_no_other(gateway: Gateway) -> None:
    for key in ("gateway-key", "kim-gateway-key", "lou-gateway-key", "open-webui-gateway-key"):
        assert _transcribe(gateway, _value(key))[1].status_code == 200, key

    assert _transcribe(gateway, None)[1].status_code == 401
    assert _transcribe(gateway, _value("openai-api-key"))[1].status_code == 401


def _enduser(value: str) -> bytes:
    """The span attribute `enduser.id` holding this value, as OTLP's protobuf encodes it."""
    key, text = b"enduser.id", value.encode()
    any_value = b"\x0a" + bytes([len(text)]) + text
    return b"\x0a" + bytes([len(key)]) + key + b"\x12" + bytes([len(any_value)]) + any_value


def _exported(gateway: Gateway, attribute: bytes) -> bool:
    """True once an export carrying the attribute reached the receiver, within 30 seconds."""
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        exports = httpx.get(f"{gateway.collector}/exports", timeout=30).json()
        if any(attribute in bytes.fromhex(export) for export in exports):
            return True
        time.sleep(0.5)
    return False


def test_every_span_names_whoever_called(gateway: Gateway) -> None:
    """The person or client behind a key, else the person the connector signed in.

    The stranger is refused only after the sign-in, so their span names them.
    """
    _transcribe(gateway, _value("lou-gateway-key"))
    _transcribe(gateway, _value("open-webui-gateway-key"))
    _connector(gateway, _token("stranger")).initialize()

    assert _exported(gateway, _enduser("lou"))
    assert _exported(gateway, _enduser("open-webui"))
    assert _exported(gateway, _enduser("stranger"))


def _decision(gateway: Gateway, marker: str) -> dict[str, Any]:
    """The policy gateway's decision on the call carrying this marker, from its decision log,
    within 10 seconds."""
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        for line in _logs(gateway.policy_gateway).splitlines():
            if marker in line and '"Decision Log"' in line:
                decision: dict[str, Any] = json.loads(line)
                return decision
        time.sleep(0.5)
    raise AssertionError(f"no decision on {marker}")


def test_the_policy_gateway_is_asked_who_calls_which_tool_with_what(gateway: Gateway) -> None:
    """The person, the route and the kind in the metadata; the tool, its arguments and the
    call's id in the parsed body, and the body once more as it was sent. These are the places
    lares's rules read."""
    marker = uuid.uuid4().hex
    session = _open(gateway, "lares-control", _value("kim-gateway-key"))

    answer = session.call("request_knx_write", name="Licht Küche", value=30, marker=marker)

    assert "result" in answer
    asked = _decision(gateway, marker)["input"]
    assert asked["attributes"]["metadataContext"]["filterMetadata"] == {
        "call": {"route": "lares-control", "kind": "request"},
        "person": {"handle": "kim"},
    }
    assert asked["parsed_body"]["id"] == answer["id"]
    assert asked["parsed_body"]["params"] == {
        "name": "request_knx_write",
        "arguments": {"name": "Licht Küche", "value": 30, "marker": marker},
    }
    assert json.loads(asked["attributes"]["request"]["http"]["body"]) == asked["parsed_body"]


def test_a_call_nobody_stands_behind_names_its_route_and_kind_and_no_person(
    gateway: Gateway,
) -> None:
    """The machines' key carries no handle: the metadata holds no `person` at all."""
    marker = uuid.uuid4().hex

    _open(gateway, "lares-memory", _value("gateway-key")).call("get_memory", marker=marker)

    asked = _decision(gateway, marker)["input"]
    assert asked["attributes"]["metadataContext"]["filterMetadata"] == {
        "call": {"route": "lares-memory", "kind": "memory"}
    }


def test_a_server_with_a_forwarded_host_reads_its_public_address(gateway: Gateway) -> None:
    """On its route and on its connector's, whatever the caller sent; a server that
    declares none is told none."""
    forged = {"X-Forwarded-Host": "evil.example.com", "X-Forwarded-Proto": "http"}
    told = {"forwarded_host": WIKI_HOST, "forwarded_proto": "https"}

    keyed = _open(gateway, "lares-wiki", _value("kim-gateway-key"), forged)
    signed_in = _connector(gateway, _token("kim"), WIKI, forged)
    signed_in.initialize()
    reads = _open(gateway, "lares", _value("kim-gateway-key"))

    assert keyed.caller("update_wiki_page") | told == keyed.caller("update_wiki_page")
    assert signed_in.caller("update_wiki_page") | told == signed_in.caller("update_wiki_page")
    assert "forwarded_host" not in reads.caller("get_episode")


def test_a_writing_servers_route_names_the_write_and_who_named_the_server(
    gateway: Gateway,
) -> None:
    marker = uuid.uuid4().hex
    session = _open(gateway, "lares-wiki", _value("kim-gateway-key"))

    assert session.caller("update_wiki_page")["enduser"] == "kim"
    session.call("update_wiki_page", marker=marker)

    asked = _decision(gateway, marker)["input"]
    assert asked["attributes"]["metadataContext"]["filterMetadata"] == {
        "call": {"route": "lares-wiki", "kind": "write"},
        "person": {"handle": "kim"},
    }


@pytest.mark.parametrize(
    ("connector", "server", "tool", "kind"),
    [
        ("claude-ai-lares", READS, "get_episode", "read"),
        ("claude-ai-lares-wiki", WIKI, "update_wiki_page", "write"),
    ],
)
def test_on_a_connectors_route_the_policy_gateway_is_asked_who_signed_in_and_the_servers_kind(
    gateway: Gateway, connector: str, server: str, tool: str, kind: str
) -> None:
    """The person is the token's `preferred_username`; the kind is the tool server's, as on
    the server's own route. The tool, its arguments and the call's id arrive where they do
    there."""
    marker = uuid.uuid4().hex
    session = _connector(gateway, _token("kim"), server)
    assert session.initialize() == 200

    answer = session.call(tool, marker=marker)

    assert json.loads(answer["result"]["content"][0]["text"])["enduser"] == "kim"
    asked = _decision(gateway, marker)["input"]
    assert asked["attributes"]["metadataContext"]["filterMetadata"] == {
        "call": {"route": connector, "kind": kind},
        "person": {"handle": "kim"},
    }
    assert asked["parsed_body"]["id"] == answer["id"]
    assert asked["parsed_body"]["params"] == {"name": tool, "arguments": {"marker": marker}}


def test_a_tool_outside_a_connectors_tool_server_never_reaches_the_bridge(
    gateway: Gateway,
) -> None:
    """The bridge serves `request_knx_write` and the read server does not: on the read
    connector the policy gateway is told a read, as for every call there, and allows it; the
    route's tool list then refuses, as on the server's own route. On its own server's route
    the same call, by the same person, is a request and passes."""
    marker = uuid.uuid4().hex
    session = _connector(gateway, _token("kim"))
    assert session.initialize() == 200

    answer = session.call("request_knx_write", value=30, marker=marker)

    assert "result" not in answer
    decision = _decision(gateway, marker)
    assert decision["result"] == {"allowed": True}
    assert decision["input"]["attributes"]["metadataContext"]["filterMetadata"] == {
        "call": {"route": "claude-ai-lares", "kind": "read"},
        "person": {"handle": "kim"},
    }
    own = _open(gateway, "lares-control", _value("kim-gateway-key"))
    assert own.caller("request_knx_write")["enduser"] == "kim"


def test_a_refusal_on_a_connector_reaches_the_client_as_on_the_servers_route(
    gateway: Gateway,
) -> None:
    """The writing server's rule decides the call on the connector too: a value out of range
    is refused with the reason, under the connector's name."""
    session = _connector(gateway, _token("kim"), WIKI)
    assert session.initialize() == 200

    answer = session.call("update_wiki_page", value=150)

    assert answer["result"]["structuredContent"] == {
        "refused": "update_wiki_page on claude-ai-lares-wiki: 150 is out of range for kim"
    }


def test_a_connectors_token_never_reaches_the_policy_gateway(gateway: Gateway) -> None:
    marker, token = uuid.uuid4().hex, _token("kim")
    session = _connector(gateway, token)
    assert session.initialize() == 200

    session.call("get_episode", marker=marker)

    decision = _decision(gateway, marker)
    assert decision["input"]["attributes"]["request"]["http"]["headers"] == {
        "content-type": "application/json"
    }
    assert token not in json.dumps(decision)


def test_the_callers_key_never_reaches_the_policy_gateway(gateway: Gateway) -> None:
    """Of the call's headers it is sent the content type alone, so its log holds no key."""
    marker, key = uuid.uuid4().hex, _value("kim-gateway-key")

    _open(gateway, "lares", key).call("get_episode", marker=marker)

    decision = _decision(gateway, marker)
    assert decision["input"]["attributes"]["request"]["http"]["headers"] == {
        "content-type": "application/json"
    }
    assert key not in json.dumps(decision)


def test_a_decision_carries_the_trace_of_its_call(gateway: Gateway) -> None:
    """The gateway hands the call's trace context on, and the decision line names the trace."""
    marker, trace_id = uuid.uuid4().hex, uuid.uuid4().hex
    traced = {"traceparent": f"00-{trace_id}-00f067aa0ba902b7-01"}

    _open(gateway, "lares", _value("kim-gateway-key"), traced).call("get_episode", marker=marker)

    assert _decision(gateway, marker)["trace_id"] == trace_id


def test_a_refusal_reaches_the_client_as_the_tools_answer_with_its_reason(
    gateway: Gateway,
) -> None:
    """HTTP 200 and a JSON result under the call's id, never an error: the harness reads a
    reason and counts no failure of the server. The answer is the policy's, not the bridge's."""
    session = _open(gateway, "lares-control", _value("kim-gateway-key"))

    response = session.answer("request_knx_write", value=150)

    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    answer = response.json()
    assert answer["jsonrpc"] == "2.0"
    assert answer["id"] == json.loads(response.request.content)["id"]
    assert "error" not in answer
    refused = {"refused": "request_knx_write on lares-control: 150 is out of range for kim"}
    assert json.loads(answer["result"]["content"][0]["text"]) == refused
    assert answer["result"]["structuredContent"] == refused


def test_a_policy_gateway_that_does_not_answer_refuses_the_call(gateway: Gateway) -> None:
    """Every tool call is refused while it is down, on a tool server's route and on a
    connector's; the handshake, a notification and the listing, which never ask it, pass."""
    key = _value("gateway-key")
    session = _open(gateway, "lares", key)
    connector = _connector(gateway, _token("kim"))
    assert connector.initialize() == 200
    _docker("stop", gateway.policy_gateway)
    try:
        refused = session.answer("get_episode")

        assert refused.status_code == 403
        assert "result" not in refused.text
        assert connector.answer("get_episode").status_code == 403
        assert "get_episode" in connector.tools()
        assert _initialize(gateway, "lares", key) == 200
        assert session.notify("notifications/initialized") == 202
        assert session.tools() == ["list_episodes", "get_episode", "query_timeseries"]
    finally:
        # The other tests' calls are decided.
        _docker("start", gateway.policy_gateway)
        _wait_until_deciding(gateway)


def test_a_call_too_large_for_the_policy_gateway_to_read_is_refused(gateway: Gateway) -> None:
    """Half a mebibyte is read and decided; a body over the rendered 1 MiB is refused, never
    passed on unread."""
    session = _open(gateway, "lares", _value("gateway-key"))
    marker = uuid.uuid4().hex

    fits = session.call("get_episode", marker=marker, content="x" * (512 * 1024))
    too_large = session.answer("get_episode", content="x" * (1024 * 1024))

    assert "result" in fits
    assert _decision(gateway, marker)["result"] == {"allowed": True}
    assert too_large.status_code == 413
    assert "result" not in too_large.text


def test_the_policy_gateway_decides_before_the_routes_tool_list(gateway: Gateway) -> None:
    """It allows a read the route's tool list then refuses: the decision line says allowed,
    and the call still never reaches the bridge."""
    marker = uuid.uuid4().hex
    session = _open(gateway, "lares", _value("gateway-key"))

    answer = session.call("set_verdict", marker=marker)

    assert "result" not in answer
    assert _decision(gateway, marker)["result"] == {"allowed": True}


LIMITED = "lares-knx-write"
# What the gateway answers a call over the limit with.
LIMIT_REACHED = r"rate limit exceeded \(retry after \d+s; limit 3, remaining 0\)"


def _fresh_name() -> str:
    """A name no other test calls: the gateway keeps a count per name while it runs."""
    return f"Licht {uuid.uuid4().hex}"


def _over_the_limit(answer: dict[str, Any]) -> bool:
    """True for the gateway's own answer to a call over the limit, no other error of a tool."""
    result = answer["result"]
    text = result["content"][0]["text"]
    return bool(result.get("isError")) and re.fullmatch(LIMIT_REACHED, text) is not None


def test_the_fourth_call_on_one_name_within_the_hour_is_refused_while_another_name_passes(
    gateway: Gateway,
) -> None:
    """The gateway reads the call's `name` argument where it counts: each name has a count of
    its own, whoever calls. A key it could not read would leave one count for all names."""
    kim = _open(gateway, LIMITED, _value("kim-gateway-key"))
    lou = _open(gateway, LIMITED, _value("lou-gateway-key"))
    name = _fresh_name()

    first = [kim.call("write_knx", name=name, value=30) for _ in range(3)]
    fourth = kim.call("write_knx", name=name, value=30)

    assert [_over_the_limit(answer) for answer in first] == [False, False, False]
    assert _over_the_limit(fourth)
    assert _over_the_limit(lou.call("write_knx", name=name, value=30))
    assert json.loads(first[0]["result"]["content"][0]["text"])["client"] == LIMITED
    for other in (_fresh_name(), _fresh_name()):
        assert not _over_the_limit(kim.call("write_knx", name=other, value=30))


def test_a_call_the_policy_gateway_refused_is_not_counted(gateway: Gateway) -> None:
    """The policy gateway is asked first: five refusals on a name leave its three calls."""
    session = _open(gateway, LIMITED, _value("kim-gateway-key"))
    name = _fresh_name()

    refused = [session.call("write_knx", name=name, value=150) for _ in range(5)]
    allowed = [session.call("write_knx", name=name, value=30) for _ in range(3)]

    assert all("refused" in answer["result"]["structuredContent"] for answer in refused)
    assert [_over_the_limit(answer) for answer in allowed] == [False, False, False]
    assert _over_the_limit(session.call("write_knx", name=name, value=30))


def test_a_handshake_and_a_listing_are_never_counted(gateway: Gateway) -> None:
    """Only a tool call is: more handshakes, notifications and listings than the limit allows
    calls all pass, where a limit without its condition would refuse the fourth request."""
    key = _value("kim-gateway-key")

    assert [_initialize(gateway, LIMITED, key) for _ in range(5)] == [200] * 5
    session = _open(gateway, LIMITED, key)
    assert [session.tools() for _ in range(5)] == [["write_knx"]] * 5
    assert not _over_the_limit(session.call("write_knx", name=_fresh_name(), value=30))


def test_a_reached_limit_reaches_the_client_as_the_tools_error(gateway: Gateway) -> None:
    """HTTP 200 and a result under the call's id, flagged `isError`, with the seconds until
    the count starts anew: the gateway's own answer, not the bridge's. It is no JSON-RPC
    error, but a harness that counts a tool's errors counts this one."""
    session = _open(gateway, LIMITED, _value("kim-gateway-key"))
    name = _fresh_name()
    for _ in range(3):
        session.call("write_knx", name=name, value=30)

    response = session.answer("write_knx", name=name, value=30)

    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.headers["x-ratelimit-limit"] == "3"
    assert response.headers["x-ratelimit-remaining"] == "0"
    assert 0 < int(response.headers["x-ratelimit-reset"]) <= 3600
    answer = response.json()
    assert answer["id"] == json.loads(response.request.content)["id"]
    assert "error" not in answer
    assert answer["result"]["isError"] is True
    (content,) = answer["result"]["content"]
    assert content["type"] == "text"
    assert re.fullmatch(LIMIT_REACHED, content["text"])


def test_calls_without_the_counted_argument_share_one_count(gateway: Gateway) -> None:
    """A call that names nothing has no count of its own: the fourth such call is refused,
    and a call that names something still passes."""
    session = _open(gateway, LIMITED, _value("kim-gateway-key"))

    unnamed = [session.call("write_knx", value=30) for _ in range(4)]

    assert [_over_the_limit(answer) for answer in unnamed] == [False, False, False, True]
    assert not _over_the_limit(session.call("write_knx", name=_fresh_name(), value=30))
