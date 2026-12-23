"""Node entries, readiness, and the write rules shared by the engine modules."""

import json

DETAIL_LIMIT = 1024 * 1024
ACTIVE = ("running", "uncertain")
KEEP = object()


def entry(**fields) -> dict:
    found = {"status": "waiting", "attempt": 0, "evidence": None, "receipt": None,
             "reason": None, "note": None, "blocked": None, "detail": None}
    found.update(fields)
    return found


def detail(value):
    """A copy of a server detail: a JSON object of at most 1 MiB, or None."""
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ValueError("A node detail must be a JSON object")
    try:
        encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"A node detail must be JSON: {exc}") from None
    if len(encoded.encode()) > DETAIL_LIMIT:
        raise ValueError("A node detail must be at most 1 MiB of JSON")
    return json.loads(encoded)


def ready(graph, nodes, excluded=()) -> list[str]:
    done = {node_id for node_id, item in nodes.items() if item["status"] == "done"}
    return [node_id for node_id in graph.order()
            if node_id not in excluded and nodes[node_id]["status"] == "waiting"
            and done.issuperset(graph.nodes[node_id].depends + graph.nodes[node_id].after)]


def why_not_ready(graph, nodes, node_id, excluded) -> str:
    status = nodes[node_id]["status"]
    if status != "waiting":
        return f"{node_id} is {status}"
    if node_id in excluded:
        return f"{node_id} {excluded[node_id]}"
    node = graph.nodes[node_id]
    waiting = [name for name in node.depends + node.after if nodes[name]["status"] != "done"]
    return f"{node_id} waits on {', '.join(waiting)}"


def writable(node, dispatch, action):
    if node.kind == "worker" and not dispatch:
        raise ValueError(f"{node.id} is a worker node; the server's own tools dispatch it")
    if node.kind not in ("agent", "worker"):
        raise ValueError(f"{node.id} is a {node.kind} node; only an agent node {action}")
