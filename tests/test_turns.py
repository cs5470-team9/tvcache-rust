#!/usr/bin/env python3
"""Parallel-turn executor tests (lookup_or_execute_turn) for every layout.

Each test runs once per layout against a live server with the in-memory mock
sandbox. State is compared as a multiset (sorted), because writes in one turn
run concurrently and their order is undefined.

Run the server first: cargo run
Then: python tests/test_turns.py (or scripts/test.sh)
"""

import asyncio
import json
import os
import time
from typing import Iterable, List, Sequence

from mock_sandbox import CommandToolCall, MockSandbox, cat
from tvclient import (
    HybridLayout,
    PerCallLayout,
    TurnLayout,
    TurnResult,
    TVCacheClient,
    TvcacheToolExecutor,
    WholeTurnLayout,
)

HOST = "127.0.0.1"
PORT = int(os.environ.get("TVCACHE_PORT", "7878"))
FORK_THRESHOLD_SECONDS = 0.05  # a slow write (0.08 s) is snapshotted
NO_SNAPSHOT_SECONDS = 1000.0
TIMEOUT_SECONDS = 15
LAYOUTS = (PerCallLayout(), WholeTurnLayout(), HybridLayout())


# ---------------------------------------------------------------- helpers


def make_executor(task_id: str, layout: TurnLayout, threshold: float = NO_SNAPSHOT_SECONDS):
    return TvcacheToolExecutor(
        MockSandbox, CommandToolCall, task_id, host=HOST, port=PORT,
        adaptive=False, fixed_threshold_seconds=threshold, layout=layout,
    )


async def open_executors(task_id, layout, count, threshold=NO_SNAPSHOT_SECONDS):
    executors = [make_executor(task_id, layout, threshold) for _ in range(count)]
    for executor in executors:
        await executor.client.connect()
    return executors


async def close_executors(executors) -> None:
    for executor in executors:
        await executor.close()


def W(task_id: str, name: str, **kwargs) -> CommandToolCall:
    return CommandToolCall(f"{task_id}:{name}", **kwargs)


def R(task_id: str, name: str, **kwargs) -> CommandToolCall:
    return CommandToolCall(f"{task_id}:{name}", mutates=False, **kwargs)


def result(call: CommandToolCall) -> str:
    return f"result:{call.serialize()}"


def state(value: str) -> List[str]:
    assert value.startswith("state:"), value
    return sorted(json.loads(value[len("state:"):]))


def expected_state(layout: TurnLayout, turns: Iterable[Sequence]) -> List[str]:
    """The multiset of writes the layout's chain applies for these turns."""
    return sorted(
        call.serialize()
        for turn in turns
        for step in layout.plan(turn).chain
        for call in step.replay_calls
    )


def executions(call) -> int:
    return MockSandbox.executions[call.serialize()]


def gate(call) -> asyncio.Event:
    return MockSandbox.gates.setdefault(call.serialize(), asyncio.Event())


async def run(executor, turns) -> TurnResult:
    return await asyncio.wait_for(executor.lookup_or_execute_turn(turns), TIMEOUT_SECONDS)


async def run_turns(executor, turns) -> List[TurnResult]:
    return [await run(executor, turns[: i + 1]) for i in range(len(turns))]


async def graph(client: TVCacheClient, task_id: str) -> dict:
    return (await client.dump_all())[task_id]


def node(graph_: dict, keys: Sequence[str]):
    current = graph_["root"]
    for key in keys:
        current = (current or {}).get("children", {}).get(key)
    return current


def walk(current: dict):
    for child in current.get("children", {}).values():
        yield child
        yield from walk(child)


async def wait_until(condition, what: str, timeout: float = TIMEOUT_SECONDS) -> None:
    deadline = time.monotonic() + timeout
    while not await condition():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        await asyncio.sleep(0.005)


async def wait_for_claims(client, task_id, keys: Sequence[str], count: int) -> None:
    """Every claim of a ready or pending node counts one hit."""

    async def claimed() -> bool:
        dump = (await client.dump_all()).get(task_id, {"root": {}})
        found = node(dump, keys)
        return found is not None and found["number_of_cache_hits"] >= count

    await wait_until(claimed, f"{count} claims on {keys[-1][:60]}")


async def check_leases(client, task_id) -> None:
    references = (await graph(client, task_id))["sandbox_references"]
    assert references == {}, references


def statuses(result: TurnResult) -> List[str]:
    return [outcome.status for outcome in result.outcomes]


# ------------------------------------------------------------------ tests


async def test_one_call_turns_match_legacy(client, layout, prefix) -> None:
    """I8: one-call turns build exactly the legacy cache tree."""
    shared = f"{prefix}-legacy-calls"
    calls = [W(shared, "a"), R(shared, "b"), W(shared, "c"), cat(), W(shared, "d"), cat()]

    legacy_task, turn_task = f"{prefix}-legacy-old", f"{prefix}-legacy-new"
    legacy = TvcacheToolExecutor(
        MockSandbox, CommandToolCall, legacy_task, host=HOST, port=PORT, adaptive=False,
        fixed_threshold_seconds=NO_SNAPSHOT_SECONDS, coalesce=True,
    )
    turned = make_executor(turn_task, layout)
    legacy_values, turn_values = [], []
    for i in range(len(calls)):
        legacy_values.append(await legacy.lookup_or_execute(calls[: i + 1]))
        turn_values += (await run(turned, [[c] for c in calls[: i + 1]])).values
    await legacy.close()
    await turned.close()

    def shape(current):
        return {
            key: (child.get("value"), child["status"], shape(child))
            for key, child in current.get("children", {}).items()
        }

    assert legacy_values == turn_values, (legacy_values, turn_values)
    old, new = await graph(client, legacy_task), await graph(client, turn_task)
    assert shape(old["root"]) == shape(new["root"]), (shape(old["root"]), shape(new["root"]))


async def test_identical_turns_execute_once(client, layout, prefix) -> None:
    """T11: concurrent identical turns execute each call once in total."""
    task_id = f"{prefix}-identical"
    turn = [W(task_id, "a", slow=True), W(task_id, "b", slow=True), R(task_id, "c")]
    plan = layout.plan(turn)
    executors = await open_executors(task_id, layout, 8)

    release = gate(turn[0])
    rollouts = asyncio.gather(*(run(e, [turn]) for e in executors))
    await wait_for_claims(client, task_id, [plan.entries[0].key], 7)
    assert executions(turn[0]) == 1, "only the owner may start executing"
    release.set()
    results = await rollouts

    for res in results:
        assert res.values == [result(c) for c in turn], res.values
    for call in turn:
        assert executions(call) == 1, (call.command, executions(call))
    assert sum(e.total_owned for e in executors) == len(plan.entries)
    owners = [r for r in results if statuses(r) == ["miss"] * 3]
    waiters = [r for r in results if statuses(r) == ["waited"] * 3]
    assert len(owners) == 1 and len(waiters) == 7, [statuses(r) for r in results]
    assert all(o.owned for o in owners[0].outcomes)
    await close_executors(executors)
    await check_leases(client, task_id)


async def test_results_follow_input_order(client, layout, prefix) -> None:
    """T12: calls finishing in reverse order still map to their inputs."""
    task_id = f"{prefix}-order"
    turn = [
        W(task_id, "slow", delay=0.15), R(task_id, "fast", delay=0.0),
        W(task_id, "mid", delay=0.05), R(task_id, "fast", delay=0.0),
    ]
    first, second = await open_executors(task_id, layout, 2)
    executed = await run(first, [turn])
    served = await run(second, [turn])
    assert executed.values == [result(c) for c in turn], executed.values
    assert served.values == executed.values, served.values
    assert set(statuses(served)) == {"hit"}, statuses(served)
    await close_executors([first, second])
    await check_leases(client, task_id)


async def test_state_after_a_served_turn(client, layout, prefix) -> None:
    """T13: a rollout served a write turn sees its writes on its next miss,
    rebuilt by replay (no snapshot) or by forking the owner's snapshot."""
    for label, slow, threshold in (("replay", False, NO_SNAPSHOT_SECONDS),
                                   ("fork", True, FORK_THRESHOLD_SECONDS)):
        task_id = f"{prefix}-state-{label}"
        turn = [W(task_id, "w1", slow=slow), W(task_id, "w2", slow=slow), R(task_id, "r")]
        owner, served = await open_executors(task_id, layout, 2, threshold)
        await run(owner, [turn])
        hit = await run(served, [turn])
        assert set(statuses(hit)) == {"hit"}, statuses(hit)
        assert served.rollout_sandbox is None

        after = await run(served, [turn, [cat()]])
        assert state(after.values[0]) == expected_state(layout, [turn]), after.values
        chain = [step.key for step in layout.plan(turn).chain]
        snapshot = node(await graph(client, task_id), chain)["sandbox_id"]
        if label == "fork":
            assert snapshot is not None, "the owner should snapshot the slow turn"
            assert after.replays == 0, after.replays
        else:
            assert snapshot is None
            assert after.replays == 2, after.replays
        await close_executors([owner, served])
        await check_leases(client, task_id)


async def test_failed_write_is_never_reused(client, layout, prefix) -> None:
    """T14 (I5): a failed write's entry is not cached, its chain gets no nodes
    or snapshot, and the rollout's later turns run uncached."""
    task_id = f"{prefix}-failed-write"
    ok, bad, read = W(task_id, "ok", slow=True), W(task_id, "bad", fails=True), R(task_id, "r")
    turn = [ok, bad, read]
    executor = make_executor(task_id, layout, FORK_THRESHOLD_SECONDS)
    first = await run(executor, [turn])
    assert first.values == [result(ok), f"Failed to execute {bad.serialize()}", result(read)]

    g = await graph(client, task_id)
    assert all(n.get("sandbox_id") is None for n in walk(g["root"])), "no snapshot of a failed state"
    plan = layout.plan(turn)
    for entry in plan.entries:
        cached = node(g, [entry.key])
        if any(call is bad for call in entry.calls):
            assert cached["status"] == "failed" and cached.get("value") is None, cached
        else:
            assert cached["status"] == "ready", cached
    chain = [step.key for step in plan.chain]
    for depth in range(2, len(chain) + 1):
        assert node(g, chain[:depth]) is None, "no chain nodes past a failed write"

    nodes_before = len(list(walk(g["root"])))
    after = await run(executor, [turn, [cat()]])
    assert state(after.values[0]) == expected_state(layout, [turn]), after.values
    assert statuses(after) == ["miss"]
    assert len(list(walk((await graph(client, task_id))["root"]))) == nodes_before, \
        "turns below a failed write must not touch the cache"
    await executor.close()
    await check_leases(client, task_id)


async def test_failed_write_with_waiters(client, layout, prefix) -> None:
    """T14: a failing owner never strands waiters; everyone gets the failure."""
    task_id = f"{prefix}-failed-waiters"
    ok, bad = W(task_id, "ok"), W(task_id, "bad", fails=True)
    turn = [ok, bad]
    executors = await open_executors(task_id, layout, 4)
    release = gate(bad)
    rollouts = asyncio.gather(*(run(e, [turn]) for e in executors))
    await wait_for_claims(client, task_id, [layout.plan(turn).entries[0].key], 3)
    release.set()
    for res in await rollouts:
        assert res.values == [result(ok), f"Failed to execute {bad.serialize()}"], res.values
    await close_executors(executors)
    await check_leases(client, task_id)


async def test_owner_raise_hands_over(client, layout, prefix) -> None:
    """T14: an owner whose sandbox raises fails its claims and discards its
    sandbox; a waiter re-claims and executes."""
    task_id = f"{prefix}-raise"
    crash, other = W(task_id, "crash"), R(task_id, "other")
    turn = [crash, other]
    plan = layout.plan(turn)
    crash_entry = next(e for e in plan.entries if any(c is crash for c in e.calls))
    executors = await open_executors(task_id, layout, 3)
    release = gate(crash)
    MockSandbox.raise_once.add(crash.serialize())
    rollouts = asyncio.gather(*(run(e, [turn]) for e in executors), return_exceptions=True)
    await wait_for_claims(client, task_id, [plan.entries[0].key], 2)
    release.set()
    results = await rollouts

    errors = [r for r in results if isinstance(r, BaseException)]
    assert len(errors) == 1 and isinstance(errors[0], RuntimeError), results
    for res in results:
        if not isinstance(res, BaseException):
            assert res.values == [result(crash), result(other)], res.values
    crashed = executors[results.index(errors[0])]
    assert crashed.rollout_sandbox is None and crashed.sandbox_history == []
    cached = node(await graph(client, task_id), [crash_entry.key])
    assert cached["status"] == "ready" and cached["generation"] == 2, cached
    await close_executors(executors)
    await check_leases(client, task_id)


async def test_owner_cancel_hands_over(client, layout, prefix) -> None:
    """T14/T08: cancelling the owner's turn fails its claims; waiters proceed."""
    task_id = f"{prefix}-cancel"
    write = W(task_id, "w")
    turn = [write, R(task_id, "r")]
    plan = layout.plan(turn)
    owner, *waiters = await open_executors(task_id, layout, 3)
    release = gate(write)
    owner_task = asyncio.ensure_future(run(owner, [turn]))
    await wait_until(lambda: _entered(write), "owner executing")
    waiter_tasks = asyncio.gather(*(run(e, [turn]) for e in waiters))
    await wait_for_claims(client, task_id, [plan.entries[0].key], 2)

    owner_task.cancel()
    try:
        await owner_task
        raise AssertionError("the owner's turn should be cancelled")
    except asyncio.CancelledError:
        pass
    assert owner.rollout_sandbox is None
    release.set()
    for res in await waiter_tasks:
        assert res.values == [result(c) for c in turn], res.values
    await close_executors([owner, *waiters])
    await check_leases(client, task_id)


async def _entered(call) -> bool:
    event = MockSandbox.entered.get(call.serialize())
    return event is not None and event.is_set()


async def test_partial_hits(client, layout, prefix) -> None:
    """T15: a half-cached turn executes only what the layout cannot reuse."""
    task_id = f"{prefix}-partial"
    r1, r2, w1 = R(task_id, "r1"), R(task_id, "r2"), W(task_id, "w1")
    first, second = await open_executors(task_id, layout, 2)
    await run(first, [[r1, w1]])
    turn = [r1, r2, w1]
    res = await run(second, [turn])
    assert res.values == [result(c) for c in turn]
    expected = ["miss"] * 3 if isinstance(layout, WholeTurnLayout) else ["hit", "miss", "hit"]
    assert statuses(res) == expected, statuses(res)
    after = await run(second, [turn, [cat()]])
    assert state(after.values[0]) == expected_state(layout, [turn]), after.values
    await close_executors([first, second])
    await check_leases(client, task_id)


async def test_write_sets_from_different_turns(client, layout, prefix) -> None:
    """T16: per-call reuses writes cached by different turns; whole-turn and
    hybrid only reuse identical write sets. The chain node is created either
    way, so the served rollout's next turn is keyed and its state is sound."""
    task_id = f"{prefix}-write-sets"
    w1, w2, w3, w4 = (W(task_id, n) for n in ("w1", "w2", "w3", "w4"))
    a, b, served = await open_executors(task_id, layout, 3)
    await run(a, [[w1, w3]])
    await run(b, [[w2, w4]])
    turn = [w1, w2]
    res = await run(served, [turn])
    expected = ["hit", "hit"] if isinstance(layout, PerCallLayout) else ["miss", "miss"]
    assert statuses(res) == expected, statuses(res)
    chain = [step.key for step in layout.plan(turn).chain]
    assert node(await graph(client, task_id), chain) is not None, "chain node must exist"

    after = await run(served, [turn, [cat()]])
    assert state(after.values[0]) == expected_state(layout, [turn]), after.values
    assert node(await graph(client, task_id), chain + [cat().serialize()])["status"] == "ready"
    await close_executors([a, b, served])
    await check_leases(client, task_id)


async def test_duplicates_within_a_turn(client, layout, prefix) -> None:
    """T17: every copy gets its result; sharing follows the layout."""
    task_id = f"{prefix}-duplicates"
    w, r = W(task_id, "w"), R(task_id, "r")
    turn = [w, w, r, r]
    executor = make_executor(task_id, layout)
    res = await run(executor, [turn])
    assert res.values == [result(c) for c in turn], res.values
    writes, reads = {
        "per_call": (1, 1), "whole_turn": (2, 2), "hybrid": (2, 1),
    }[layout.name]
    assert (executions(w), executions(r)) == (writes, reads), (executions(w), executions(r))
    assert sum(o.executed for o in res.outcomes) == writes + reads
    after = await run(executor, [turn, [cat()]])
    assert state(after.values[0]) == expected_state(layout, [turn]), after.values
    await executor.close()
    await check_leases(client, task_id)


async def test_mixed_outcomes_in_one_claim(client, layout, prefix) -> None:
    """One claim answering [ready, pending, owner] resolves every entry."""
    task_id = f"{prefix}-mixed"
    r1, r2, r3 = R(task_id, "r1"), R(task_id, "r2"), R(task_id, "r3")
    first, second, third = await open_executors(task_id, layout, 3)
    await run(first, [[r1]])
    release = gate(r2)
    pending = asyncio.ensure_future(run(second, [[r2]]))
    await wait_until(lambda: _entered(r2), "r2 executing")
    mixed = asyncio.ensure_future(run(third, [[r1, r2, r3]]))
    await wait_for_claims(client, task_id, [r2.serialize()], 1)
    release.set()
    res, _ = await mixed, await pending
    assert res.values == [result(r1), result(r2), result(r3)], res.values
    assert statuses(res) == ["hit", "waited", "miss"], statuses(res)
    assert executions(r2) == 1 and executions(r3) == 1
    await close_executors([first, second, third])
    await check_leases(client, task_id)


async def test_owner_disconnect_mid_turn(client, layout, prefix) -> None:
    """T07: the owner's connection drops mid-turn; the waiter takes over at
    generation 2 and the old owner's late publish is rejected."""
    task_id = f"{prefix}-disconnect"
    write = W(task_id, "w")
    turn = [write, R(task_id, "r")]
    plan = layout.plan(turn)
    owner, waiter = await open_executors(task_id, layout, 2)
    release = gate(write)
    owner_task = asyncio.ensure_future(run(owner, [turn]))
    await wait_until(lambda: _entered(write), "owner executing")
    waiter_task = asyncio.ensure_future(run(waiter, [turn]))
    await wait_for_claims(client, task_id, [plan.entries[0].key], 1)

    await owner.client.close()
    release.set()
    took_over, late = await waiter_task, await owner_task
    assert took_over.values == late.values == [result(c) for c in turn]
    write_entry = next(e for e in plan.entries if e.mutates)
    assert node(await graph(client, task_id), [write_entry.key])["generation"] == 2
    await close_executors([owner, waiter])
    await check_leases(client, task_id)


async def test_writes_run_as_a_unit(client, layout, prefix) -> None:
    """P6: if any write must execute, every write of the turn runs in the live
    sandbox (cached ones locally, without rewriting the cache), so the live
    state is the full chain and the next turn needs no replay."""
    task_id = f"{prefix}-unit"
    w1, w2 = W(task_id, "w1"), W(task_id, "w2")
    first, second = await open_executors(task_id, layout, 2)
    await run(first, [[w1]])
    turn = [w1, w2]
    res = await run(second, [turn])
    assert res.values == [result(w1), result(w2)]
    assert statuses(res) == ["miss", "miss"], statuses(res)
    if isinstance(layout, PerCallLayout):
        assert [o.owned for o in res.outcomes] == [False, True]
        cached = node(await graph(client, task_id), [w1.serialize()])
        assert cached["generation"] == 1 and cached["value"] == result(w1), cached
    after = await run(second, [turn, [cat()]])
    assert state(after.values[0]) == expected_state(layout, [turn]), after.values
    assert after.replays == 0, after.replays
    await close_executors([first, second])
    await check_leases(client, task_id)


async def test_waiters_do_not_wait_for_snapshots(client, layout, prefix) -> None:
    """P10: the owner publishes before snapshotting, so a waiter gets the value
    while the owner's fork is still blocked."""
    task_id = f"{prefix}-snapshot-order"
    write = W(task_id, "w", slow=True)
    turn = [write]
    owner, waiter = await open_executors(task_id, layout, 2, FORK_THRESHOLD_SECONDS)
    MockSandbox.fork_gate = asyncio.Event()
    release = gate(write)
    try:
        owner_task = asyncio.ensure_future(run(owner, [turn]))
        await wait_until(lambda: _entered(write), "owner executing")
        waiter_task = asyncio.ensure_future(run(waiter, [turn]))
        await wait_for_claims(client, task_id, [write.serialize()], 1)
        release.set()
        served = await waiter_task
        assert served.values == [result(write)] and statuses(served) == ["waited"]
        assert not owner_task.done(), "the owner should still be blocked in fork()"
        MockSandbox.fork_gate.set()
        await owner_task
    finally:
        MockSandbox.fork_gate.set()
        MockSandbox.fork_gate = None
    assert node(await graph(client, task_id), [write.serialize()])["sandbox_id"] is not None
    await close_executors([owner, waiter])
    await check_leases(client, task_id)


TESTS = [
    test_one_call_turns_match_legacy,
    test_identical_turns_execute_once,
    test_results_follow_input_order,
    test_state_after_a_served_turn,
    test_failed_write_is_never_reused,
    test_failed_write_with_waiters,
    test_owner_raise_hands_over,
    test_owner_cancel_hands_over,
    test_partial_hits,
    test_write_sets_from_different_turns,
    test_duplicates_within_a_turn,
    test_mixed_outcomes_in_one_claim,
    test_owner_disconnect_mid_turn,
    test_writes_run_as_a_unit,
    test_waiters_do_not_wait_for_snapshots,
]
SKIP = {(test_mixed_outcomes_in_one_claim, "whole_turn")}  # one entry per turn


async def run_test() -> None:
    passed = 0
    async with TVCacheClient(HOST, PORT) as client:
        for layout in LAYOUTS:
            prefix = f"turns-{layout.name}-{time.time_ns()}"
            for test in TESTS:
                if (test, layout.name) in SKIP:
                    continue
                await test(client, layout, f"{prefix}-{test.__name__}")
                passed += 1
                print(f"{layout.name}: {test.__name__} passed")
    print(f"all turn tests passed ({passed})")


def main() -> None:
    asyncio.run(run_test())


if __name__ == "__main__":
    main()
