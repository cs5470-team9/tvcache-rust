#!/usr/bin/env python3
"""Randomized parallel-turn test: many rollouts walk random turn sequences
under each layout, and the cache must never change a result, apply a write
twice or miss one, or execute any node more than once as an owner.

Turns hold 1-3 calls drawn (with duplicates) from writes and constant reads;
`cat`, whose result is the sandbox state, only appears as a turn of its own,
because a read running beside writes in one turn has no defined result.

Run the server first: cargo run --eviction-policy=none
Then: python tests/test_turns_random.py (or scripts/test.sh)
"""

import asyncio
import json
import os
import random
import time
from typing import List, Sequence, Set, Tuple

from mock_sandbox import CommandToolCall, MockSandbox, cat
from tvclient import (
    HybridLayout,
    PerCallLayout,
    TurnLayout,
    TVCacheClient,
    TvcacheToolExecutor,
    WholeTurnLayout,
)

HOST = "127.0.0.1"
PORT = int(os.environ.get("TVCACHE_PORT", "7878"))
SEEDS = range(4)
ROLLOUTS = 12
TURNS = 4
TIMEOUT_SECONDS = 60
LAYOUTS = (
    PerCallLayout(),
    WholeTurnLayout("sorted"),
    WholeTurnLayout("emitted"),
    HybridLayout("sorted"),
    HybridLayout("emitted"),
)

# A small alphabet so rollouts share prefixes and collide often; slow writes
# are snapshotted (threshold below) and keep executions in flight.
CALLS = [
    CommandToolCall("w-fast"),
    CommandToolCall("w-slow", slow=True),
    CommandToolCall("w-other"),
    CommandToolCall("r-fast", mutates=False),
    CommandToolCall("r-slow", mutates=False, slow=True),
]


def random_turn(rng: random.Random) -> List[CommandToolCall]:
    if rng.random() < 0.25:
        return [cat()]
    return [rng.choice(CALLS) for _ in range(rng.choice((1, 2, 2, 3)))]


def chain_keys(layout: TurnLayout, turns: Sequence[Sequence]) -> List[str]:
    return [step.key for turn in turns for step in layout.plan(turn).chain]


def expected_values(layout: TurnLayout, turns: Sequence[Sequence]) -> List[str]:
    """What the last turn must return: writes and reads return their own
    result; cat returns the multiset of writes the layout's chain applied."""
    *history, current = turns
    if current[0].command == "cat":
        writes = sorted(
            call.serialize() for turn in history
            for step in layout.plan(turn).chain for call in step.replay_calls
        )
        return [f"state:{json.dumps(writes)}"]
    return [f"result:{call.serialize()}" for call in current]


def normalized(values: List[str]) -> List[str]:
    """State is a multiset: concurrent writes in one turn apply in any order."""
    out = []
    for value in values:
        if value.startswith("state:"):
            value = f"state:{json.dumps(sorted(json.loads(value[len('state:'):])))}"
        out.append(value)
    return out


def expected_nodes(layout: TurnLayout, sequences) -> Tuple[Set[tuple], Set[tuple], Set[tuple]]:
    """(entry paths, all node paths, value-less chain node paths) the rollouts
    must create. A value-less chain node may later be claimed as an entry,
    which raises its generation to 2 (state machine: ready-without-value ->
    pending at generation + 1)."""
    entries, nodes, chain_only = set(), set(), set()
    for sequence in sequences:
        for index in range(len(sequence)):
            prefix = tuple(chain_keys(layout, sequence[:index]))
            plan = layout.plan(sequence[index])
            for entry in plan.entries:
                entries.add(prefix + (entry.key,))
            keys = tuple(step.key for step in plan.chain)
            entry_keys = {entry.key for entry in plan.entries}
            for depth in range(1, len(keys) + 1):
                nodes.add(prefix + keys[:depth])
                if not (depth == 1 and keys[0] in entry_keys):
                    chain_only.add(prefix + keys[:depth])
    return entries, entries | nodes, chain_only


def walk(node: dict, path: tuple = ()):
    for key, child in node.get("children", {}).items():
        yield path + (key,), child
        yield from walk(child, path + (key,))


async def run_seed(client: TVCacheClient, layout: TurnLayout, task_id: str, seed: int) -> int:
    rng = random.Random(seed)
    sequences = [[random_turn(rng) for _ in range(TURNS)] for _ in range(ROLLOUTS)]
    delays = [[rng.uniform(0, 0.03) for _ in range(TURNS)] for _ in range(ROLLOUTS)]
    executors = [
        TvcacheToolExecutor(
            MockSandbox, CommandToolCall, task_id, host=HOST, port=PORT,
            adaptive=False, fixed_threshold_seconds=0.05, layout=layout,
        )
        for _ in range(ROLLOUTS)
    ]

    async def rollout(index: int):
        observed = []
        async with executors[index] as executor:
            for turn in range(1, TURNS + 1):
                await asyncio.sleep(delays[index][turn - 1])
                turns = sequences[index][:turn]
                result = await executor.lookup_or_execute_turn(turns)
                observed.append((turns, result.values))
        return observed

    results = await asyncio.wait_for(
        asyncio.gather(*(rollout(index) for index in range(ROLLOUTS))), TIMEOUT_SECONDS
    )
    label = f"{layout.name}/{getattr(layout, 'order', '-')} seed {seed}"
    for observed in results:
        for turns, values in observed:
            expected = expected_values(layout, turns)
            assert normalized(values) == expected, (label, [[c.command for c in t] for t in turns], values)

    entries, nodes, chain_only = expected_nodes(layout, sequences)
    graph = (await client.dump_all())[task_id]
    tree = list(walk(graph["root"]))
    assert {path for path, _ in tree} == nodes, f"{label}: unexpected node set"
    owners = sum(executor.total_owned for executor in executors)
    valued = [path for path, node in tree if node.get("value") is not None]
    assert owners == len(entries), f"{label}: {owners} owners for {len(entries)} entries"
    assert set(valued) == entries, f"{label}: valued nodes differ from entries"
    assert graph["number_of_nodes"] == len(nodes), (label, graph["number_of_nodes"], len(nodes))
    # No failures: everything ends ready; generation 1, or 2 for a value-less
    # chain node that was later claimed as an entry.
    unexpected = [
        (path, node["status"], node["generation"]) for path, node in tree
        if node["status"] != "ready"
        or node["generation"] not in ((1, 2) if path in chain_only and path in entries else (1,))
    ]
    assert not unexpected, (label, unexpected)
    assert graph["sandbox_references"] == {}, graph["sandbox_references"]
    return sum(executor.total_waits for executor in executors)


async def run_test() -> None:
    prefix = f"turns-random-{time.time_ns()}"
    async with TVCacheClient(HOST, PORT) as client:
        for layout in LAYOUTS:
            name = f"{layout.name}-{getattr(layout, 'order', 'sorted')}"
            waits = 0
            for seed in SEEDS:
                waits += await run_seed(client, layout, f"{prefix}-{name}-{seed}", seed)
            # Guards against a schedule so sparse that nothing coalesced.
            assert waits > 0, f"{name}: no rollout ever waited on a pending entry"
            print(f"{name}: {len(SEEDS)} seeds passed, {waits} coalesced waits")
    print("all randomized turn tests passed")


def main() -> None:
    asyncio.run(run_test())


if __name__ == "__main__":
    main()
