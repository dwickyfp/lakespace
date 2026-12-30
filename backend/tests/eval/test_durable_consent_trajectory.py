"""A paused turn answered from another web process runs its action once.

The loop asks for approval through a durable broker (ledger double shared by
two brokers, as two web processes share PostgreSQL). The decision is taken by
the other process; the holder is woken, claims the approval and runs the tool
once. A replayed approval returns the recorded state and runs nothing; a denial
taken elsewhere ends with the call denied and no run; an expired request ends
the turn as cancelled with no run.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from app.modules.assistant.consent import ConsentBroker
from app.modules.assistant.service import AssistantLoop, LoopContext
from app.modules.assistant.state import AssistantThread
from app.modules.assistant.tools import ToolRegistry
from tests.benchmark.harness import text_frame, tool_call_frame
from tests.eval.harness import EvalTool, TurnResult, _data
from tests.eval.test_harness_guards_trajectory import RecordingProvider
from tests.unit.test_assistant_consent_ownership import _signed_in
from tests.unit.test_assistant_durable_consent import LedgerDouble, WakeupDouble


async def _paused_turn(decide_elsewhere, *, ledger=None, frames=None):
    ledger = ledger or LedgerDouble()
    frames = [] if frames is None else frames
    wakeups = WakeupDouble()
    holder = ConsentBroker(ledger, wakeups=wakeups, poll_seconds=5.0, holder="web-1")
    other = ConsentBroker(ledger, wakeups=wakeups, poll_seconds=5.0, holder="web-2")
    tool = EvalTool("query_execute", classification="destructive")
    registry = ToolRegistry()
    registry.register(tool)
    provider = RecordingProvider([
        tool_call_frame("wire-1", sql="DELETE FROM staging_rows"), text_frame("Done"),
    ])
    user = _signed_in("alice")
    outcomes: list = []

    def resolve(invocation, classification):
        return holder.open(
            invocation.tool_call_id, thread_id="durable-thread", user=user,
            classification=classification, tool_name=invocation.tool_name,
        )

    thread = AssistantThread("durable-thread", "alice", "Durable consent")
    async with asyncio.timeout(5):
        async for frame in AssistantLoop(
            provider=provider, registry=registry,
        ).run(thread=thread, user_content="Clear the staging rows",
              context=LoopContext("alice", thread_id="durable-thread"), resolve_consent=resolve):
            frames.append(frame)
            if frame.startswith("event: tool_call\n") and _data(frame)["status"] == "pending":
                call_id = _data(frame)["tool_call_id"]
                outcomes.append(await decide_elsewhere(other, call_id, user, ledger))
    return tool, ledger, outcomes, other, TurnResult(frames=frames)


def _statuses(result):
    return [json.loads(frame.split("data: ", 1)[1])["status"]
            for frame in result.frames if frame.startswith("event: tool_status\n")]


async def test_an_approval_taken_in_another_process_runs_the_action_once():
    started = asyncio.Event()
    release = asyncio.Event()

    class DelayedLedger(LedgerDouble):
        async def record(self, request, *, actor):
            started.set()
            await release.wait()
            await super().record(request, actor=actor)

    async def approve(other, call_id, user, _ledger):
        return await other.decide(call_id, True, user=user)

    frames = []
    async with asyncio.TaskGroup() as tasks:
        turn = tasks.create_task(_paused_turn(approve, ledger=DelayedLedger(), frames=frames))
        await asyncio.wait_for(started.wait(), timeout=5)
        assert {"tool_call", "input_required"}.isdisjoint(TurnResult(frames=frames).events)
        release.set()
    tool, ledger, outcomes, other, result = turn.result()

    assert result.events.count("input_required") == 1
    assert result.finish_reason == "stop"
    assert len(tool.runs) == 1
    assert outcomes[0].applied and outcomes[0].status == "approved"
    assert [row["state"] for row in ledger.rows.values()] == ["consumed"]
    assert ledger.claims == 1
    replay = await other.decide(tool.runs[0].tool_call_id, True, user=_signed_in("alice"))
    assert (replay.status, replay.applied) == ("approved", False)
    assert len(tool.runs) == 1


@pytest.mark.parametrize("timeout", [False, True])
async def test_failed_registration_shows_no_card_and_runs_nothing(monkeypatch, timeout):
    ledger = LedgerDouble()
    if timeout:
        monkeypatch.setattr("app.modules.assistant.service.CONSENT_TIMEOUT_SECONDS", 0)
    else:
        ledger.fail_record = True

    async def unexpected_decision(*args):
        raise AssertionError("An unrecorded request must never reach the user")

    tool, _, outcomes, _, result = await _paused_turn(unexpected_decision, ledger=ledger)
    assert {"tool_call", "input_required", "input_resolved"}.isdisjoint(result.events)
    assert result.error_codes == ["consent_unavailable"]
    assert result.finish_reason == "error"
    assert not tool.runs and not outcomes and not ledger.claims
    assert "metadata unavailable" not in "".join(result.frames)


async def test_interrupted_mutation_cannot_restart_the_provider_or_request_approval():
    provider = RecordingProvider([tool_call_frame("wire-1", sql="DELETE FROM staging_rows")])
    tool = EvalTool("query_execute", classification="destructive")
    registry = ToolRegistry()
    registry.register(tool)

    async def unexpected_consent(*args):
        raise AssertionError("An interrupted mutation must not prompt again")

    frames = [frame async for frame in AssistantLoop(provider=provider, registry=registry).run(
        thread=AssistantThread("durable-thread", "alice", "Interrupted action"),
        user_content="Clear the staging rows", context=LoopContext("alice"),
        resolve_consent=unexpected_consent, resume_state={"safe_to_resume": False},
    )]
    result = TurnResult(frames=frames)
    assert result.error_codes == ["unsafe_resume"]
    assert result.finish_reason == "error"
    assert not provider.requests and not tool.runs


async def test_a_denial_taken_in_another_process_runs_nothing():
    async def deny(other, call_id, user, _ledger):
        return await other.decide(call_id, False, user=user)

    tool, ledger, outcomes, _, result = await _paused_turn(deny)

    assert tool.runs == []
    assert outcomes[0].status == "denied"
    assert [row["state"] for row in ledger.rows.values()] == ["denied"]
    resolved = [json.loads(f.split("data: ", 1)[1]) for f in result.frames
                if f.startswith("event: input_resolved\n")]
    assert [item.get("status") for item in resolved] == ["denied"]


async def test_an_expired_request_cancels_the_turn_without_running():
    async def expire(other, call_id, user, ledger):
        [row] = ledger.rows.values()
        ledger.lapse(row["request"].consent_id)
        row["state"] = "expired"
        await other._wakeups.publish(row["request"].consent_id)
        return None

    tool, ledger, _, _, result = await _paused_turn(expire)

    assert tool.runs == []
    assert result.finish_reason == "cancelled"
    assert "cancelled" in _statuses(result)
