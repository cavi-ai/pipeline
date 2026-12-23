"""The status view of a checkpointed run."""

from . import ledger
from .nodes import entry, ready


def status_view(engine, run, project) -> dict:
    snapshot = engine._snapshot(run)
    values = snapshot.values
    graph, nodes, root = engine._graph(values), values["nodes"], engine._root(values)
    stale = {} if values["cancelled"] else ledger.stale(graph, nodes, root)
    view = {**nodes, **{node_id: entry() for node_id in stale}}
    excluded = {} if values["cancelled"] else engine._excluded(graph, values, view)
    deferred = graph.above(values.get("level"))
    ready_ids = ready(graph, view, excluded)
    held = engine.registry.held(run)
    rows = []
    for node_id in graph.order():
        item, spec = nodes[node_id], graph.nodes[node_id]
        state = item["status"]
        if node_id in stale:
            state = "stale"
        elif node_id in ready_ids:
            state = "ready"
        elif state == "waiting" and node_id in deferred:
            state = "deferred"
        elif state in ("waiting", "failed") and node_id in excluded:
            state = "stale"
        row = {"id": node_id, "kind": spec.kind, "attempt": item["attempt"],
               "status": state}
        if spec.level is not None:
            row["level"] = spec.level
        for key in ("reason", "note", "blocked", "detail"):
            if item.get(key):
                row[key] = item[key]
        if node_id in stale:
            row["reason"] = stale[node_id]
        elif state == "stale":
            row["reason"] = excluded[node_id]
        elif node_id in excluded and node_id not in deferred:
            row["changed"] = excluded[node_id]
        if state == "ready" and spec.kind != "step":
            conflict = engine.registry.conflict(run, node_id, spec.resources,
                                                engine._outputs(spec))
            if conflict:
                row["blocked"] = conflict
        if node_id in held:
            row["holds"] = held[node_id]
        rows.append(row)
    result = {
        "run": run, "graph": graph.id, "run_dir": values["run_dir"], "project": project,
        "revision": snapshot.config["configurable"]["checkpoint_id"],
        "cancelled": values["cancelled"],
        "complete": not stale and all(item["status"] == "done"
                                      for node_id, item in nodes.items()
                                      if node_id not in deferred),
        "nodes": rows, "ready": ready_ids, "stale": sorted(stale),
        "tasks": [graph.nodes[node_id].describe() for node_id in ready_ids
                  if graph.nodes[node_id].kind != "step"],
    }
    if graph.levels:
        result["level"] = values["level"]
    return result
