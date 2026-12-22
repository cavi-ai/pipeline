"""LangGraph nodes that run ready steps, then wait for the next event."""

import logging
from pathlib import Path
from typing import Annotated, TypedDict

from cavi_mcp_core.server import ANTICIPATED
from langgraph.graph import START, StateGraph
from langgraph.types import Command, Send, interrupt

from . import ledger
from .nodes import entry, ready

logger = logging.getLogger("cavi_pipeline.engine")


def merge(left: dict, right: dict) -> dict:
    return {**left, **right}


class RunState(TypedDict):
    run: str
    graph: str
    run_dir: str
    cancelled: bool
    nodes: Annotated[dict, merge]
    level: str | None
    sealed: dict
    graph_sha256: str | None


def compile_app(engine, saver):
    builder = StateGraph(RunState)
    builder.add_node("schedule", lambda state: schedule(engine, state))
    builder.add_node("step", lambda task: step(engine, task))
    builder.add_node("wait", wait)
    builder.add_edge(START, "schedule")
    builder.add_edge("step", "schedule")
    builder.add_edge("wait", "schedule")
    return builder.compile(checkpointer=saver)


def schedule(engine, state):
    if state["cancelled"]:
        # A cancelled run still takes the outcomes of the work it left unresolved.
        return Command(goto="wait")
    graph, nodes = engine._graph_of(state), state["nodes"]
    excluded = engine._excluded(graph, state, nodes)
    sends = [
        Send("step", {"run": state["run"], "graph": state["graph"], "run_dir": state["run_dir"],
                      "graph_sha256": state.get("graph_sha256"), "node": node_id,
                      "attempt": nodes[node_id]["attempt"],
                      "upstream": {name: nodes[name]["receipt"]
                                   for name in graph.nodes[node_id].depends}})
        for node_id in ready(graph, nodes, excluded)
        if graph.nodes[node_id].kind == "step" and not nodes[node_id]["blocked"]
    ]
    return Command(goto=sends or "wait")


def step(engine, task):
    graph = engine._graph_of(task)
    node = graph.nodes[task["node"]]
    run, root, attempt = task["run"], engine._root(task), task["attempt"] + 1
    try:
        engine.registry.reserve(run, node.id, node.resources, engine._outputs(node))
    except ValueError as exc:
        return {"nodes": {node.id: entry(attempt=task["attempt"], blocked=str(exc))}}
    try:
        if engine.shared:
            engine._protect(graph, Path(task["run_dir"]))
        engine.hooks[node.run](root)
        recorded = engine._evidence(node, root, task["upstream"])
    except ANTICIPATED as exc:
        engine.registry.release(run, node.id)
        return {"nodes": {node.id: entry(status="failed", attempt=attempt, reason=str(exc))}}
    except Exception as exc:
        logger.exception("Step %s of run %s raised", node.id, run)
        return {"nodes": {node.id: entry(
            status="uncertain", attempt=attempt,
            reason=f"{type(exc).__name__}: the outcome is unknown; inspect, then retry")}}
    engine.registry.release(run, node.id)
    return {"nodes": {node.id: entry(status="done", attempt=attempt, evidence=recorded,
                                     receipt=ledger.receipt(recorded))}}


def wait(state):
    event = interrupt({"run": state["run"]})
    update = {node_id: {**item, "blocked": None}
              for node_id, item in state["nodes"].items() if item["blocked"]}
    update.update(event.get("nodes", {}))
    result = {"nodes": update}
    for key in ("cancelled", "level"):
        if key in event:
            result[key] = event[key]
    return result
