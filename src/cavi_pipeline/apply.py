"""Apply a decided event under the run lock and keep the registry with the checkpoint."""

from contextlib import ExitStack

from langgraph.types import Command

from . import ledger
from .nodes import entry
from .status import status_view


def apply(engine, run, revision, decide, *, max_events=1, cancelled=False, cleanup=None,
          current_revision=None):
    """Apply events under the run lock, checking the revision before the first write.

    ``decide(graph, root, nodes, values)`` returns the event; with ``cancelled`` it also
    runs on a cancelled run, where a failure it records shows as cancelled.
    Temporary reservations can be released through ``cleanup`` after the scheduler runs.
    """
    project = engine.registry.run(run)["project"]
    cleanup = ExitStack() if cleanup is None else cleanup
    with engine._lock(run), cleanup:
        snapshot = engine._snapshot(run)
        if snapshot.next and not snapshot.interrupts:
            engine._invoke(None, run)
            snapshot = engine._snapshot(run)
        values = snapshot.values
        current = snapshot.config["configurable"]["checkpoint_id"]
        if revision is not current_revision and revision != current:
            raise ValueError(f"Revision {revision} is not the current revision {current}; "
                             "read workflow_status and act on what it shows")
        if values["cancelled"] and not cancelled:
            raise ValueError(f"Run {run} is cancelled")
        graph, root = engine._graph(values), engine._root(values)
        held = engine.registry.snapshot_run(run)
        try:
            for index in range(max_events):
                if index:
                    values = engine._snapshot(run).values
                nodes = values["nodes"]
                resets = {} if values["cancelled"] else {
                    node_id: entry(attempt=nodes[node_id]["attempt"], reason=f"stale: {why}")
                    for node_id, why in ledger.stale(graph, nodes, root).items()}
                event = decide(graph, root, {**nodes, **resets}, values)
                if values["cancelled"]:
                    event["nodes"] = {
                        node_id: {**item, "status": "cancelled"} if item["status"] == "failed"
                        else item for node_id, item in event.get("nodes", {}).items()}
                # After the initial event, continue only for new work the caller requested.
                # Otherwise a step that invalidates its own prerequisites could run repeatedly.
                if not (event.get("nodes") or event.get("cancelled") or "level" in event
                        or (index == 0 and resets)):
                    break
                event["nodes"] = {**resets, **event.get("nodes", {})}
                engine._invoke(Command(resume=event), run)
                held = engine.registry.snapshot_run(run)
        except BaseException as exc:
            try:
                engine.registry.restore_run(run, held)
            except Exception as restore_exc:
                raise RuntimeError(
                    f"Run {run} checkpoint write failed and the registry could not be restored"
                ) from restore_exc
            raise exc
        cleanup.close()
        return status_view(engine, run, project)
