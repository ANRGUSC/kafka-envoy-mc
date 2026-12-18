"""One record, one optional leader move, one optional lost reply."""
from dataclasses import dataclass, replace
from collections import deque
from pathlib import Path
import json
import sys
import os
import subprocess

import stateright as sr


@dataclass(frozen=True)
class State:
    phase: str = "send"
    leader: int = 0
    route: int = 0
    lost: bool = False
    records: int = 0


def duplicate_table():
    # Sample all inputs to the bounded Kafka predicate once, outside BFS.
    if "KAFKA_LIBS" not in os.environ:
        return (False, True)
    rows = subprocess.check_output(
        ["java", "-cp", os.environ["KAFKA_LIBS"], os.getenv("DUPLICATE_SOURCE","KafkaDecision.java")],
        text=True).splitlines()
    print("Kafka findDuplicateBatch (empty, prior append):", rows)
    if len(rows) != 2 or not set(rows) <= {"true", "false"}:
        raise ValueError(rows)
    return tuple(row == "true" for row in rows)


def transitions(s, idem, refresh, duplicate):
    if s.phase == "done":
        return
    if s.leader == 0:
        # A clean move preserves both the log and producer sequence state.
        yield "elect B", replace(s, leader=1)
    if s.phase == "send":
        yield "producer sends", replace(s, phase="proxy")
    elif s.phase == "proxy":
        yield "Envoy forwards", replace(s, phase="broker")
    elif s.phase == "broker":
        if s.route != s.leader:
            yield "old leader rejects", replace(s, phase="metadata")
        elif idem and duplicate[s.records]:
            yield "Kafka deduplicates", replace(s, phase="reply")
        else:
            yield "Kafka appends", replace(s, phase="reply", records=s.records + 1)
    elif s.phase == "metadata":
        yield "refresh" if refresh else "reuse stale endpoint", replace(
            s, route=s.leader if refresh else s.route, phase="send")
    elif s.phase == "reply":
        yield "producer receives success", replace(s, phase="done")
        if not s.lost:
            yield "lose reply and reconnect", replace(s, phase="send", lost=True)


def enumerate_graph(m):
    """Independent graph walk and terminal counts for the live experiment."""
    queue = deque(m.initial)
    seen = set(queue)
    edges = 0
    counts = set()
    while queue:
        s = queue.popleft()
        if s.phase == "done" and s.lost and not s.leader:
            counts.add(s.records)
        for _, t in m.next(s):
            edges += 1
            if t not in seen:
                queue.append(t)
                seen.add(t)
    assert any(s.phase == "done" and s.lost and s.leader for s in seen)
    # TL adds one stuttering edge for each terminal state.
    return len(seen), edges + sum(s.phase == "done" for s in seen), sorted(counts)


def check(idem, refresh, walk_only, duplicate):
    m = sr.Model([State()], lambda s: transitions(s, idem, refresh, duplicate))
    n, e, counts = enumerate_graph(m)
    print(f"idempotence={idem}, refresh={refresh}: {n} states, {e} edges")
    assert counts == ([1] if idem else [2])
    if walk_only:
        return counts
    report = m.check(
        sr.invariant("success implies append", lambda s: s.phase != "done" or s.records > 0),
        sr.invariant("at most one append", lambda s: s.records <= 1),
        sr.ltl("eventual success", sr.atom("done", lambda s: s.phase == "done").eventually()),
        sr.reachable("lost reply and leader move", lambda s: s.lost and s.leader == 1 and s.phase == "done"),
        backend="stateright-tl")
    assert report.complete and (report.complete.states, report.complete.edges) == (n, e)
    expected = ["Verified", "Verified" if idem else "Violated",
                "Verified" if refresh else "Violated", "Witness"]
    for r in report.results:
        print(" ", r.verdict, r.name)
        if r.trace:
            m.replay(r.trace, report.mode)
            print("   ", " > ".join(h.action for h in r.trace.prefix))
            if r.trace.cycle:
                print("    repeat:", " > ".join(h.action for h in r.trace.cycle))
    assert [r.verdict for r in report.results] == expected
    return counts


if __name__ == "__main__":
    walk = sys.argv[1:] == ["--walk"]
    duplicate = duplicate_table()
    predictions = {}
    for idem in (True, False):
        for refresh in (True, False):
            counts = check(idem, refresh, walk, duplicate)
            if refresh:
                predictions[str(idem).lower()] = counts
    if not walk:
        Path("evidence").mkdir(exist_ok=True)
        Path(os.getenv("PREDICTIONS", "evidence/predictions.json")).write_text(json.dumps(predictions))
