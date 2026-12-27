"""Two lifecycle operations raced on one sandbox take turns: one runs, the other is answered busy and its retry runs."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from typing import cast

import space_smoke as smoke
from space_smoke.capabilities import LifecycleRacer, RestoreCallerOutcome
from space_smoke.runtime import InconclusiveSmoke

# Races tried per pair until one answered busy; each is a real race, so the
# loser may also arrive after the winner closed.
ROUNDS = 4
REQUEST_TIMEOUT_SECONDS = 240


def _busy(outcome: RestoreCallerOutcome) -> bool:
    return outcome.status == 409 and outcome.retry_after is not None


# Where a retried call that must run takes the sandbox.
RETRIED_TO = {"pause": "suspended", "connect": "started"}


def _answered(verb: str, outcome: RestoreCallerOutcome) -> bool:
    """Ran, or, for a pause only, was answered for the lifecycle it found
    with no `Retry-After`: a pause of a sandbox another pause already
    suspended is a `409` (not running) or a `503` (no pod to suspend), as on
    main. A connect has no such answer; it must run."""
    if outcome.status // 100 == 2:
        return True
    return (
        verb == "pause" and outcome.status in (409, 503) and outcome.retry_after is None
    )


# The lifecycle lease gives a sandbox one open operation. Two lifecycle calls
# raced on it each try to open theirs; the second to try is refused before it
# writes anything, with the typed busy answer: a 409 with a `Retry-After`.
# Sent again after its `Retry-After`, the refused call is answered. The
# Postgres log's fence refusals (`LF001`) over each race are recorded as
# evidence, not asserted on: the store tests pin that a busy refusal runs no
# statement. Two pairs are raced, both on the ECW routes that run the
# operation in the request: suspend against suspend (`pause`, `pause`) on a
# started sandbox, and start against suspend (`connect`, `pause`) on a
# suspended one.
@smoke.scenario(
    "local.golden_lifecycle_racing_operations_take_turns",
    sandbox=smoke.SandboxConfig(timeout=1200),
    tier="manual",
    manual_reason="the typed busy answer ships only on the replacement branch",
)
def golden_lifecycle_racing_operations_take_turns(test: smoke.KindEcw) -> None:
    """Suspend raced against suspend, and start raced against suspend, on one
    sandbox: every call is answered, one runs, a refused one gets a 409 with
    a Retry-After and its retry is answered, not busy, and
    the lease settles with nothing left open, expired or held."""

    sid = test.sandbox.sandbox_id
    control = test.suspend_handoff
    racer = cast(LifecycleRacer, test.sandbox)

    def lifecycle() -> str | None:
        return control.sandbox_lifecycle(sid)

    def race(verbs: tuple[str, str]) -> list[RestoreCallerOutcome]:
        barrier = Barrier(len(verbs))
        with ThreadPoolExecutor(max_workers=len(verbs)) as pool:
            futures = [
                pool.submit(
                    racer.race_lifecycle,
                    verb,
                    timeout=REQUEST_TIMEOUT_SECONDS,
                    gate=barrier.wait,
                )
                for verb in verbs
            ]
            return [future.result() for future in futures]

    def view(outcome: RestoreCallerOutcome) -> dict[str, object]:
        return {
            "status": outcome.status,
            "retry_after": outcome.retry_after,
            "elapsed_seconds": round(outcome.elapsed_seconds, 3),
            "detail": outcome.detail,
        }

    with test.golden_lifecycle.configured() as gate:
        test.run_command_when_ready("true")

        def take_turns(
            label: str,
            verbs: tuple[str, str],
            prepare: str,
            ends: frozenset[str],
            redundant_retry: bool,
        ) -> int:
            """Race `verbs` from the `prepare` lifecycle until one is refused
            busy; the rounds that were. A `redundant_retry` repeats what the
            winner already did, so its own answer for the lifecycle it finds
            stands; any other retry must run and take the sandbox where its
            verb goes."""

            busy_rounds = 0
            for attempt in range(ROUNDS):
                if prepare == "started" and lifecycle() != "started":
                    test.reconnect_by_id(timeout=120)
                if prepare == "suspended" and lifecycle() != "suspended":
                    if lifecycle() != "started":
                        test.reconnect_by_id(timeout=120)
                    test.pause()
                before = gate.expect_settled(sid, label=f"{label}_{attempt}_before")
                test.verify(
                    lifecycle() == prepare,
                    f"{label}: the race didn't start {prepare}",
                    lifecycle=lifecycle(),
                )
                refusals_before = gate.fence_refusals_logged()
                outcomes = race(verbs)
                answered = [
                    verb
                    for verb, outcome in zip(verbs, outcomes, strict=True)
                    if outcome.status // 100 == 2
                ]
                retried_to: str | None = None
                refused = [
                    (verb, outcome)
                    for verb, outcome in zip(verbs, outcomes, strict=True)
                    if _busy(outcome)
                ]
                record: dict[str, object] = {
                    "outcomes": {
                        f"{index}:{verb}": view(o)
                        for index, (verb, o) in enumerate(
                            zip(verbs, outcomes, strict=True)
                        )
                    },
                }
                # A raced call that arrives after the other closed gets its
                # own answer for the lifecycle it found; a 429 is the client
                # limiter's, before any lease.
                test.verify(
                    all(
                        _answered(verb, outcome)
                        or _busy(outcome)
                        or outcome.status == 429
                        for verb, outcome in zip(verbs, outcomes, strict=True)
                    ),
                    f"{label}: a raced call was answered with neither success nor a refusal",
                    **record,
                )
                test.verify(answered, f"{label}: neither raced call ran", **record)
                for verb, outcome in refused:
                    test.verify(
                        outcome.retry_after.isdigit() and int(outcome.retry_after) >= 1,
                        f"{label}: a busy refusal's Retry-After isn't whole seconds",
                        **record,
                    )
                    test.wait(int(outcome.retry_after))
                    retried = racer.race_lifecycle(
                        verb, timeout=REQUEST_TIMEOUT_SECONDS
                    )
                    record[f"retry:{verb}"] = view(retried)
                    # A pause retried on the sandbox the winning pause
                    # suspended is answered, not busy: the sandbox isn't
                    # running or has no pod, which is that call's own
                    # answer. Any other retry must run.
                    test.verify(
                        _answered(verb, retried)
                        if redundant_retry
                        else retried.status // 100 == 2,
                        f"{label}: the retry after Retry-After wasn't answered",
                        **record,
                    )
                    if not redundant_retry:
                        retried_to = RETRIED_TO[verb]
                settled = gate.expect_settled(
                    sid, label=f"{label}_{attempt}_after", after_epoch=before.epoch
                )
                refusals = gate.fence_refusals_logged() - refusals_before
                record.update(
                    {
                        "lease": settled.__dict__,
                        "lifecycle": lifecycle(),
                        "fence_refusals_logged": refusals,
                    }
                )
                test.record(f"{label}_round_{attempt}", record)
                test.verify(
                    lifecycle() in ends,
                    f"{label}: the race ended in an unexpected lifecycle",
                    **record,
                )
                if retried_to is not None:
                    test.verify(
                        lifecycle() == retried_to,
                        f"{label}: the retried call didn't take the sandbox {retried_to}",
                        **record,
                    )
                if refused:
                    busy_rounds += 1
                    break
            return busy_rounds

        with test.phase("suspend against suspend"):
            suspends = take_turns(
                "suspend_suspend",
                ("pause", "pause"),
                "started",
                frozenset({"suspended"}),
                redundant_retry=True,
            )

        with test.phase("start against suspend"):
            starts = take_turns(
                "start_suspend",
                ("connect", "pause"),
                "suspended",
                frozenset({"started", "suspended"}),
                redundant_retry=False,
            )

        with test.phase("nothing is left open, expired or held"):
            test.record(
                "busy_rounds", {"suspend_suspend": suspends, "start_suspend": starts}
            )
            gate.expect_no_strays(label="races")
            # A pause racing a restore may find the sandbox not running
            # before it reaches the lease, which is its own answer, so only
            # the suspend pair must have shown a busy refusal.
            if not suspends:
                raise InconclusiveSmoke(
                    f"no raced pause arrived while the other's suspend was open in {ROUNDS} rounds"
                )
