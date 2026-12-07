"""The hidden list: the group addresses the policy gateway hides from a model.

Some of the house is not a topic for a model, whoever drives it: the alarm
system, the video analytics. The engine still detects on those channels, so
episodes on them exist, and an event on one would start a run that must not
have what it was started for. The trigger reads the list the policy gateway
publishes on its REST API, a map from address to reason, and starts no run on
an episode measured on a channel whose address is on it.

The first list is part of the start: without one the trigger does not come
up. After it the list is read again every interval; a read that fails keeps
the last list and warns. The policy gateway publishes a list only while it
holds its catalog, so an answer without one is a failed read and an empty
list says that nothing is hidden. A use-case file that declares no policy
gateway hides nothing.
"""

from __future__ import annotations

import asyncio
import logging

import httpx

from .use_cases import PolicyGateway

logger = logging.getLogger(__name__)

# Where the policy gateway publishes the list.
_HIDDEN_LIST_PATH = "/v1/data/lares/policy/hidden"


class HiddenListError(Exception):
    """The policy gateway gave no list."""


class HiddenList:
    """The list as last read, and whether a channel is on it."""

    def __init__(self, policy_gateway: PolicyGateway | None, *, timeout_seconds: float) -> None:
        self._client = (
            httpx.AsyncClient(
                base_url=f"http://{policy_gateway.rest_address}", timeout=timeout_seconds
            )
            if policy_gateway is not None
            else None
        )
        self._hidden: dict[str, str] | None = None

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()

    async def load(self) -> None:
        """Read the list; a `HiddenListError` when the policy gateway gave none."""
        if self._client is None:
            return
        try:
            response = await self._client.get(_HIDDEN_LIST_PATH)
            response.raise_for_status()
            body = response.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise HiddenListError(f"the policy gateway gave no hidden list: {exc}") from exc
        result = body.get("result") if isinstance(body, dict) else None
        if not isinstance(result, dict) or not all(
            isinstance(address, str) and isinstance(reason, str)
            for address, reason in result.items()
        ):
            raise HiddenListError(
                "the policy gateway gave no hidden list: its answer is no map from address"
                " to reason"
            )
        # Once when the first list arrives and again when its size changes, not every interval.
        if self._hidden is None or len(result) != len(self._hidden):
            logger.info(
                "hidden list: %d group address%s", len(result), "" if len(result) == 1 else "es"
            )
        self._hidden = result

    async def refresh(self) -> None:
        """Read the list again; a failed read keeps the last one and warns."""
        try:
            await self.load()
        except HiddenListError as exc:
            logger.warning("keeping the last hidden list: %s", exc)

    async def keep_refreshing(self, interval_seconds: float) -> None:
        """Refresh once every interval until cancelled."""
        while True:
            await asyncio.sleep(interval_seconds)
            await self.refresh()

    def reason(self, measured_on: str) -> str | None:
        """Why what an episode was measured on is hidden; None when it is not.

        A channel episode names its channel by the bare group address, which
        is what the list holds. A room, a plane or a device is no address and
        is on no list.
        """
        return (self._hidden or {}).get(measured_on)
