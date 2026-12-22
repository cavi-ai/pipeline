"""Settle agent nodes from their checks against the files now."""

from contextlib import ExitStack

from . import ledger
from .nodes import ACTIVE, entry, ready
from .spec import MAX_NODES

CURRENT_REVISION = object()


def settle(engine, run, node_id, include):
    wanted, checked, retried = set(), set(), set()
    reasons = {}
    reservations = ExitStack()

    def decide(graph, root, nodes, values):
        engine._node(graph, node_id)
        wanted.update(graph.ancestors(node_id))
        if include:
            wanted.add(node_id)
        excluded = engine._excluded(graph, values, nodes)
        merged, update = dict(nodes), {}
        for current in graph.order():
            spec, item = graph.nodes[current], merged[current]
            if (current not in wanted or current in checked or current in excluded
                    or spec.kind != "agent" or item["status"] in ACTIVE
                    or any(merged[name]["status"] != "done"
                           for name in spec.depends + spec.after)):
                continue
            checked.add(current)
            upstream = {name: merged[name]["receipt"] for name in spec.depends}
            outputs = engine._outputs(spec)
            if outputs:
                engine.registry.reserve(run, current, (), outputs)
                reservations.callback(engine.registry.release, run, current)
            try:
                recorded = engine._evidence(spec, root, upstream)
            except ValueError as exc:
                reason = reasons[current] = str(exc)
                if item["status"] == "failed" or item["reason"] == reason:
                    continue
                next_entry = entry(attempt=item["attempt"], reason=reason)
            else:
                receipt = ledger.receipt(recorded)
                if item["status"] == "done" and item["receipt"] == receipt:
                    continue
                if not outputs:
                    engine.registry.release(run, current)
                next_entry = entry(
                    status="done", attempt=item["attempt"] + 1, evidence=recorded,
                    receipt=receipt)
            update[current] = merged[current] = next_entry
            if item["status"] == "done":
                # The scheduler must see invalidation in the same event as this change.
                change = ("was recorded again" if next_entry["status"] == "done"
                          else "is no longer done")
                for dependent in graph.descendants(current):
                    if merged[dependent]["status"] == "done":
                        update[dependent] = merged[dependent] = entry(
                            attempt=merged[dependent]["attempt"],
                            reason=f"stale: {current} {change}")

        if not update:
            for current in ready(graph, merged, excluded):
                item, spec = merged[current], graph.nodes[current]
                if (current not in wanted or current in retried or spec.kind != "step"
                        or not item["blocked"]):
                    continue
                if engine.registry.conflict(run, current, spec.resources,
                                            engine._outputs(spec)) is None:
                    retried.add(current)
                    update[current] = {**item, "blocked": None}
        return {"nodes": update}

    # Steps can unblock another layer of agents on each scheduler pass.
    status = engine._apply(run, CURRENT_REVISION, decide, max_events=MAX_NODES + 1,
                           cleanup=reservations)
    for row in status["nodes"]:
        name, kind, state = row["id"], row["kind"], row["status"]
        if name not in wanted or state == "done":
            continue
        if name in reasons:
            raise ValueError(reasons[name])
        if blocked := row.get("blocked"):
            raise ValueError(f"{name} is blocked: {blocked}")
        if kind == "approval" and state in ("waiting", "ready"):
            raise ValueError(f"{name} is waiting; approval nodes are not settled by a check")
        detail = f": {row['reason']}" if row.get("reason") else ""
        raise ValueError(f"{name} is {state}{detail}")
    return status
