"""A run on an episode, from an event or a person's request to a closed ledger row.

The order is the contract: match the filter, leave an episode on a hidden
group address alone, claim the row (that is the dedupe), check the day's cap,
only then start a run. A run a person asks for
in chat skips the filter and takes the same path from the claim on, under a
key of its own, beside the consumer rather than in its place; the request is
answered once the row is claimed. A run that fails for a
reason that fixes itself is started once more after the retry delay; one that
is still failed after that, or failed for a reason that does not, closes its
row and is posted to Alertmanager. A run that completed stores its text on the
row and is then carried to every target its use case declares; a target that
refuses fails the run the same way, without asking the model again.
Everything the outside sees — a row, an API call, a message, a mail, a
counter, an alert — happens here; the consumer below only hands events in.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field, replace
from typing import Literal, Protocol

import httpx

from .closing import Closer
from .deliveries import RunOutput
from .events import EpisodeEvent, EpisodeRequest, Occasion
from .failures import TRANSIENT, FailureClass, classify_error, classify_exception, describe
from .hermes import HermesClient, HermesError, RunOutcome, instructions_for
from .hidden import HiddenList
from .ledger import CallTrace, Ledger, TriggerKind, Usage
from .metrics import Metrics
from .persons import DEFAULT_PROFILE
from .pricing import Pricing
from .spans import TRACER, TURN_FAILED, TurnTrace, current_trace_id, failed
from .turn_runs import ReportedTurn
from .use_cases import UseCase

logger = logging.getLogger(__name__)

# The first run and one retry.
_ATTEMPTS = 2


@dataclass(frozen=True)
class _Failure:
    """Why one attempt did not produce an answer, and what it spent getting there."""

    failure_class: FailureClass
    error: str
    usage: Usage | None = None


@dataclass(frozen=True)
class Requested:
    """What became of a person's request: its row, and whether a run is on its way."""

    run_id: int | None
    # `running`: a run asked for on that episode is still open, and `run_id` is it.
    # `hidden`: the episode is on a hidden group address, and `reason` says why.
    status: Literal["queued", "capped", "running", "duplicate", "hidden"]
    reason: str | None = None


class ReportedTurns(Protocol):
    """Where the turn of a run comes from: the hook, by the run's session."""

    async def turn_of(self, session_id: str, *, wait_seconds: float) -> ReportedTurn | None: ...


@dataclass(frozen=True)
class EventRuns:
    """The event path, wired to the things it talks to."""

    use_cases: dict[str, UseCase]
    ledger: Ledger
    hermes: HermesClient
    closer: Closer
    pricing: Pricing
    metrics: Metrics
    retry_delay_seconds: float
    turns: ReportedTurns
    turn_wait_seconds: float
    hidden: HiddenList
    # The requested runs still going, held so they are neither collected nor lost.
    _requested: set[asyncio.Task[None]] = field(default_factory=set, init=False, repr=False)
    # One request claims at a time, so two at once cannot both find nothing open.
    _claiming: asyncio.Lock = field(default_factory=asyncio.Lock, init=False, repr=False)

    def matching(self, event: EpisodeEvent) -> list[UseCase]:
        """The enabled event use cases whose filter wants this event."""
        return [
            use_case
            for use_case in self.use_cases.values()
            if (trigger := use_case.event_trigger) is not None
            and trigger.wants(event.kind, event.severity)
        ]

    async def handle(self, event: EpisodeEvent) -> None:
        """Run every use case this event matches, in declaration order."""
        wanted = self.matching(event)
        if wanted and self._hidden_reason(event, event.kind) is not None:
            self.metrics.events.labels(kind=event.kind, outcome="hidden").inc()
            # A run started before the address was hidden, or before this
            # release knew the list: its row is closed, none is started.
            for use_case in wanted:
                await self._close_left_open(use_case, event)
            return
        self.metrics.events.labels(
            kind=event.kind, outcome="matched" if wanted else "unmatched"
        ).inc()
        for use_case in wanted:
            await self._run(use_case, event)

    async def request(self, use_case: UseCase, request: EpisodeRequest) -> Requested:
        """Claim the row of a person's request and start its run in the background.

        The run takes its minutes beside the consumer, and its output goes
        where the use case delivers, as an event's would. A request while a run
        asked for on the same episode is still open is that run: the model
        sending its call twice, or a person asking before the answer came. An
        episode on a hidden group address gets no row and no run.
        """
        reason = self._hidden_reason(request, "requested")
        if reason is not None:
            return Requested(None, "hidden", reason)
        async with self._claiming:
            open_run = await self.ledger.open_request(use_case.name, request.episode_id)
            if open_run is not None:
                self.metrics.duplicates.labels(use_case=use_case.name).inc()
                return Requested(open_run, "running")
            run_id = await self._claim(use_case, request, "message")
        if run_id is None:
            self.metrics.duplicates.labels(use_case=use_case.name).inc()
            return Requested(None, "duplicate")
        if await self._capped(use_case, run_id):
            return Requested(run_id, "capped")
        task = asyncio.create_task(self._run_requested(use_case, request, run_id))
        self._requested.add(task)
        task.add_done_callback(self._requested.discard)
        return Requested(run_id, "queued")

    def _hidden_reason(self, occasion: Occasion, how: str) -> str | None:
        """Why no run starts on this episode, said once in the log; None when one may."""
        reason = self.hidden.reason(occasion.subject)
        if reason is not None:
            logger.info(
                "no run on episode %d (%s, %s): %s is hidden, %s",
                occasion.episode_id,
                occasion.fault,
                how,
                occasion.subject,
                reason,
            )
        return reason

    async def close_abandoned(self) -> None:
        """Close and report the rows a stopped pod left open that no event comes back for.

        A requested run, and a cron or hand-fed run whose text was still being
        delivered. Called before the API and the hook take requests, so none
        of them is still going.
        """
        error = "the trigger restarted before the run closed its row"
        for row in await self.ledger.close_abandoned(error):
            self.metrics.failures.labels(row.use_case, "trigger_restarted").inc()
            self.metrics.runs.labels(use_case=row.use_case, status="failed").inc()
            what = (
                f"episode {row.subject_key}" if row.subject_kind == "episode" else f"run {row.id}"
            )
            summary = _failed(row.use_case, what, row.attempt, "trigger_restarted")
            logger.error("%s: %s", summary, error)
            await self.closer.report(row.use_case, summary=summary, error=error)

    async def aclose(self) -> None:
        """Stop the requested runs still going; the next pod closes their rows."""
        for task in self._requested:
            task.cancel()
        await asyncio.gather(*self._requested, return_exceptions=True)

    async def _run(self, use_case: UseCase, event: EpisodeEvent) -> None:
        run_id = await self._claim(use_case, event, "event")
        if run_id is None:
            await self._seen_before(use_case, event)
            return
        if await self._capped(use_case, run_id):
            return
        await self._run_with_retry(use_case, event, run_id)

    async def _run_requested(self, use_case: UseCase, request: EpisodeRequest, run_id: int) -> None:
        """A requested run, with nobody waiting on it to hear that it broke."""
        try:
            await self._run_with_retry(use_case, request, run_id)
        except Exception:
            logger.exception(
                "%s %s stopped before its row was closed", use_case.name, request.subject_key
            )

    async def _claim(
        self, use_case: UseCase, occasion: Occasion, trigger: TriggerKind
    ) -> int | None:
        return await self.ledger.claim(
            use_case=use_case.name,
            trigger=trigger,
            subject_kind="episode",
            subject_key=occasion.subject_key,
            language=use_case.language,
            trace_id=current_trace_id(),
        )

    async def _capped(self, use_case: UseCase, run_id: int) -> bool:
        """Close the row as capped when the day's runs are spent; True when it was."""
        spent = await self.ledger.runs_today(use_case.name, excluding=run_id)
        if spent < use_case.budget.runs_per_day:
            return False
        await self.ledger.mark_capped(run_id)
        self.metrics.capped.labels(use_case=use_case.name).inc()
        return True

    async def _seen_before(self, use_case: UseCase, event: EpisodeEvent) -> None:
        """The unique key already holds this subject: a duplicate, or a run a dead pod left open.

        One event never starts two runs, and that holds here too: the harness
        may still be working on the interrupted one, so it is closed and
        reported rather than started again.
        """
        if not await self._close_left_open(use_case, event):
            self.metrics.duplicates.labels(use_case=use_case.name).inc()

    async def _close_left_open(self, use_case: UseCase, event: EpisodeEvent) -> bool:
        """Close and report the row a dead pod left open for this event; False when none is."""
        left_open = await self.ledger.open_row(
            use_case=use_case.name, subject_kind="episode", subject_key=event.subject_key
        )
        if left_open is None:
            return False
        failure = _Failure(
            "trigger_restarted",
            f"the trigger stopped at attempt {left_open.attempt} before the row was closed;"
            " the redelivered event found it still open",
        )
        self.metrics.failures.labels(use_case.name, failure.failure_class).inc()
        await self._report(use_case, event, left_open.id, left_open.attempt, failure)
        return True

    async def _run_with_retry(self, use_case: UseCase, occasion: Occasion, run_id: int) -> None:
        key = ledger_key(use_case.name, "episode", occasion.subject_key)
        for attempt in range(1, _ATTEMPTS + 1):
            # The harness replays the run it already holds for a key, failed or
            # not, so a retry needs a key of its own.
            idempotency_key = key if attempt == 1 else f"{key}/{attempt}"
            # The attempt holds everything it writes and says, the wait for the next one not.
            with TRACER.start_as_current_span(
                f"run {use_case.name}",
                attributes={
                    "gen_ai.agent.name": use_case.name,
                    "lares.run.id": run_id,
                    "lares.run.attempt": attempt,
                },
            ) as span:
                failure = await self._attempt(use_case, occasion, run_id, idempotency_key)
                if failure is None:
                    return
                failed(span, failure.failure_class)
                self.metrics.failures.labels(use_case.name, failure.failure_class).inc()
                if attempt == _ATTEMPTS or failure.failure_class not in TRANSIENT:
                    await self._report(use_case, occasion, run_id, attempt, failure)
                    return
                # The row keeps the last attempt; what this one spent is counted here.
                if failure.usage is not None:
                    self.pricing.count(
                        use_case.name, DEFAULT_PROFILE, failure.usage, answered=False
                    )
                logger.warning(
                    "%s %s attempt %d failed (%s), retrying in %.0f s: %s",
                    use_case.name,
                    occasion.subject_key,
                    attempt,
                    failure.failure_class,
                    self.retry_delay_seconds,
                    failure.error,
                )
                await self.ledger.mark_retrying(run_id, attempt=attempt + 1, error=failure.error)
            await asyncio.sleep(self.retry_delay_seconds)

    async def _attempt(
        self, use_case: UseCase, occasion: Occasion, run_id: int, idempotency_key: str
    ) -> _Failure | None:
        """Start one run and wait for it; None when it completed and its row is closed.

        A run that completed is closed here whatever its targets make of it: a
        refused delivery is not a failure the harness could fix by running
        again.
        """
        budget = use_case.budget
        # The loader refuses an event use case that names no skill.
        assert use_case.skill is not None
        try:
            harness_run_id = await self.hermes.start_run(
                idempotency_key=idempotency_key,
                run_input=occasion.as_input(),
                instructions=instructions_for(
                    use_case.skill, use_case.language, budget.tool_calls, budget.minutes
                ),
                model=use_case.model,
            )
        except (HermesError, httpx.HTTPError, OSError) as exc:
            return _Failure(classify_exception(exc), describe(exc))

        await self.ledger.mark_running(run_id, harness_run_id)
        try:
            outcome = await self.hermes.await_run(
                harness_run_id, deadline_seconds=budget.minutes * 60
            )
        except (HermesError, httpx.HTTPError, OSError) as exc:
            return _Failure(classify_exception(exc), describe(exc))
        outcome = await self._with_turn(use_case, run_id, outcome)

        if outcome.status == "failed":
            error = outcome.error or "the harness failed the run without a reason"
            return _Failure(classify_error(error), error, outcome.usage)

        if not outcome.output:
            return _Failure(
                "unknown", "the harness completed the run without output", outcome.usage
            )

        await self.ledger.record(run_id, text=outcome.output, usage=outcome.usage)
        await self._deliver(use_case, occasion, run_id, outcome.output, outcome.usage)
        return None

    async def _with_turn(self, use_case: UseCase, run_id: int, outcome: RunOutcome) -> RunOutcome:
        """The outcome with the model calls its turn reported through the hook, priced.

        The trigger starts every run on the harness's own API server, so it
        runs on the default profile. Without its calls a run has no cost. The
        turn becomes the span of the run's model and tools, under the attempt.
        """
        calls: tuple[CallTrace, ...] = ()
        turn = None
        if outcome.session_id is not None:
            turn = await self.turns.turn_of(outcome.session_id, wait_seconds=self.turn_wait_seconds)
        if turn is not None:
            TurnTrace(
                use_case.name, conversation_id=outcome.session_id, started_at=turn.started_at
            ).finish(
                run_id=run_id,
                ended_at=turn.ended_at,
                calls=turn.calls,
                tools=turn.tools,
                failures=turn.failures,
                error_type=None if turn.completed else TURN_FAILED,
            )
            calls = turn.call_traces
        usage = self.pricing.price(DEFAULT_PROFILE, replace(outcome.usage, calls=calls))
        return replace(outcome, usage=usage)

    async def _deliver(
        self, use_case: UseCase, occasion: Occasion, run_id: int, text: str, usage: Usage
    ) -> None:
        """Carry the stored text to every declared target and close the row with what they made."""
        with TRACER.start_as_current_span(
            f"deliver {use_case.name}", attributes={"lares.output": list(use_case.output)}
        ) as span:
            status, _ = await self.closer.deliver(
                use_case,
                RunOutput(
                    run_id=run_id, use_case=use_case.name, occasion=occasion, text=text, usage=usage
                ),
                what=f"episode {occasion.subject_key}",
            )
            if status == "failed":
                failed(span, "delivery_failed")
        logger.info("%s %s: run %d %s", use_case.name, occasion.subject_key, run_id, status)
        self._count(use_case, status, usage, answered=True)

    async def _report(
        self,
        use_case: UseCase,
        occasion: Occasion,
        run_id: int,
        attempt: int,
        failure: _Failure,
    ) -> None:
        """Record what a failed run spent, if the harness said, and close it as failed.

        A row a dead pod left open keeps whatever it already holds.
        """
        logger.error(
            "%s %s failed after %d attempt(s) (%s): %s",
            use_case.name,
            occasion.subject_key,
            attempt,
            failure.failure_class,
            failure.error,
        )
        if failure.usage is not None:
            await self.ledger.record(run_id, text=None, usage=failure.usage)
        await self.closer.fail(
            use_case.name,
            run_id,
            summary=_failed(
                use_case.name, f"episode {occasion.subject_key}", attempt, failure.failure_class
            ),
            error=failure.error,
        )
        self._count(use_case, "failed", failure.usage, answered=False)

    def _count(
        self, use_case: UseCase, status: str, usage: Usage | None, *, answered: bool
    ) -> None:
        self.metrics.runs.labels(use_case=use_case.name, status=status).inc()
        if usage is None:
            return
        self.pricing.count(use_case.name, DEFAULT_PROFILE, usage, answered=answered)
        if usage.duration_seconds is not None:
            self.metrics.run_duration.labels(use_case=use_case.name).observe(usage.duration_seconds)


def _failed(use_case: str, what: str, attempt: int, failure_class: FailureClass) -> str:
    """The summary of AgentRunFailed; `what` is `episode <key>` or `run <id>`."""
    attempts = f"{attempt} attempt{'s' if attempt > 1 else ''}"
    return f"{use_case} failed on {what} after {attempts} ({failure_class})"


def ledger_key(use_case: str, subject_kind: str, subject_key: str) -> str:
    """The ledger's unique key as one string — also the first attempt's idempotency key."""
    return f"{use_case}/{subject_kind}/{subject_key}"
