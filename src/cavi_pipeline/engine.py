"""Workflow runs as LangGraph threads: run the ready steps, then wait for the next event."""

import hashlib
import os
import sqlite3
import threading
from pathlib import Path

from cavi_mcp_core.files import inside, parse_json, read_bytes
from cavi_mcp_core.lock import FileLock
from langgraph.checkpoint.sqlite import SqliteSaver
from langsmith import tracing_context

from . import ledger
from .apply import apply
from .nodes import ACTIVE, KEEP, entry, ready, why_not_ready, writable
from .nodes import detail as parse_detail
from .reservations import Registry
from .schedule import compile_app
from .settle import CURRENT_REVISION, settle
from .spec import GRAPH_LIMIT, MAX_NODES, parse
from .start import GRAPH_FILE, start_run
from .start import project_id as _project_id
from .status import status_view
from .workspace import protect

# Two supersteps per step that finishes in one event, and the schedule and wait around them.
RECURSION_LIMIT = 4 * MAX_NODES + 8


class Engine:
    """Runs of the given graphs, checkpointed in ``store`` with run directories under ``runs``.

    ``hooks`` maps every check and run hook a graph names to a callable taking the directory
    node paths resolve against; a hook refuses by raising ValueError.

    With ``shared``, node paths resolve against ``runs`` and every run shares them: a run
    starts in a new directory that holds only its own records, its inputs are sealed when it
    starts, and a running node holds its output paths against every other run in the store.
    """

    def __init__(self, graphs, hooks, *, store, runs, shared=False):
        self.graphs, self.hooks, self.shared = dict(graphs), dict(hooks), shared
        for graph in self.graphs.values():
            self._admit(graph)
        self.runs_root = Path(runs).resolve(strict=True)
        store = Path(store)
        store.parent.mkdir(parents=True, exist_ok=True)
        self._store_dir = store.parent.resolve(strict=True)
        self._lock_dir = store.parent / f"{store.name}.locks"
        self._lock_dir.mkdir(exist_ok=True)
        self._db = sqlite3.connect(store, check_same_thread=False, timeout=30)
        self._saver = SqliteSaver(self._db)
        self._saver.setup()
        self.registry = Registry(store, workspace=self.runs_root if shared else None)
        self._locks, self._guard, self._documents = {}, threading.Lock(), {}
        self._app = compile_app(self, self._saver)

    def close(self):
        self._db.close()

    def _config(self, run):
        return {"configurable": {"thread_id": run}, "recursion_limit": RECURSION_LIMIT,
                "max_concurrency": 1}

    def _invoke(self, value, run, *, protected=()):
        config = self._config(run)
        try:
            with tracing_context(enabled=False):
                self._app.invoke(value, config, context=set(protected), durability="sync")
        except BaseException as exc:
            try:
                snapshot = self._app.get_state(config)
                if "nodes" in snapshot.values:
                    # A pending step can still own resources from an attempt whose outcome
                    # was never written. Keep those resources until the step is recovered.
                    pending = set(protected)
                    if "step" in snapshot.next:
                        pending.update(node for node, item in snapshot.values["nodes"].items()
                                       if item["status"] == "waiting")
                    self._reconcile(snapshot.values, pending)
            except Exception as recovery_error:
                exc.add_note(f"Could not reconcile reservations for {run}: {recovery_error}")
            raise

    def _reconcile(self, values, protected):
        keep = set(protected)
        keep.update(node for node, item in values["nodes"].items() if item["status"] in ACTIVE)
        self.registry.reconcile(values["run"], cancelled=values["cancelled"], keep=keep)

    def _lock(self, run):
        with self._guard:
            if run not in self._locks:
                self._locks[run] = FileLock(self._lock_dir / f"{run}.lock", follow=False)
            return self._locks[run]

    def _admit(self, graph):
        missing = sorted(graph.hooks() - set(self.hooks))
        if missing:
            raise ValueError(f"The graphs name hooks that were not given: {', '.join(missing)}")
        return graph

    def _root(self, values) -> Path:
        return self.runs_root if self.shared else Path(values["run_dir"])

    def _outputs(self, node) -> tuple[str, ...]:
        return node.output_paths if self.shared else ()

    def _graph_of(self, values):
        """The graph a run follows: a server graph, or the copy written when the run started."""
        sha256 = values.get("graph_sha256")
        if sha256 is None:
            graph = self.graphs.get(values["graph"])
            if graph is None:
                raise ValueError(f"Graph {values['graph']} changed since run {values['run']} "
                                 "started; start a new run")
            return graph
        path = Path(values["run_dir"]) / GRAPH_FILE
        try:
            raw = read_bytes(path, GRAPH_LIMIT)
        except (OSError, ValueError) as exc:
            raise ValueError(f"The graph of run {values['run']} is unreadable: {exc}") from None
        if hashlib.sha256(raw).hexdigest() != sha256:
            raise ValueError(f"{path} changed since run {values['run']} started; "
                             "start a new run")
        if sha256 not in self._documents:
            self._documents[sha256] = self._admit(parse(parse_json(raw)))
        return self._documents[sha256]

    def _graph(self, values):
        graph = self._graph_of(values)
        if (set(graph.nodes) != set(values["nodes"])
                or (graph.levels and values.get("level") not in graph.levels)):
            raise ValueError(f"Graph {values['graph']} changed since run {values['run']} started; "
                             "start a new run")
        return graph

    def _node(self, graph, node_id):
        if node_id not in graph.nodes:
            raise ValueError(f"Graph {graph.id} has no node {node_id}")
        return graph.nodes[node_id]

    def _excluded(self, graph, values, nodes) -> dict[str, str]:
        """Waiting nodes that cannot become ready in this run, each with the reason."""
        level = values.get("level")
        found = {node_id: f"is above the run level {level}" for node_id in graph.above(level)}
        sealed = values.get("sealed")
        if sealed:
            for node_id, why in ledger.changed(graph, nodes, self._root(values), sealed).items():
                found.setdefault(node_id, why)
        return found

    def _protect(self, graph, directory):
        protect(self, graph, directory)

    def _evidence(self, node, root, upstream):
        recorded = ledger.evidence(node, root, upstream)
        if node.check:
            self.hooks[node.check](root)
        return recorded

    def _snapshot(self, run):
        snapshot = self._app.get_state(self._config(run))
        if not snapshot.values:
            raise ValueError(f"Run {run} has no state in this store")
        return snapshot

    def _apply(self, run, revision, decide, *, max_events=1, cancelled=False, cleanup=None,
               protected=()):
        return apply(self, run, revision, decide, max_events=max_events, cancelled=cancelled,
                     cleanup=cleanup, protected=protected, current_revision=CURRENT_REVISION)

    def _status(self, run, project) -> dict:
        return status_view(self, run, project)

    def project(self, id, title=None) -> dict:
        """Create a project, titled with its id by default, or return the existing one."""
        id = _project_id(id)
        return self.registry.add_project(id, id if title is None else title)

    def catalog(self, project=None, cursor=None, limit=50) -> dict:
        """The graphs, every project with its run count, and a page of runs."""
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise ValueError("limit is a positive integer")
        projects = self.registry.projects()
        if project is not None and project not in {item["id"] for item in projects}:
            raise ValueError(f"Unknown project {project}; workflow_project creates it")
        rows = self.registry.runs(project, limit=limit + 1, cursor=cursor)
        page, extra = rows[:limit], rows[limit:]
        result = {
            "graphs": [{"id": graph.id, "nodes": [node.describe() for node in graph.nodes.values()],
                        **({"levels": list(graph.levels)} if graph.levels else {})}
                       for graph in self.graphs.values()],
            "projects": projects,
            "runs": [{"run": row["run"], "graph": row["graph"], "run_dir": row["run_dir"],
                      "state": row["state"], "project": row["project"]}
                     for row in page],
        }
        if extra:
            result["next_cursor"] = page[-1]["run"]
        return result

    def start(self, graph_id, run_dir, level=None, *, document=None, project=None) -> dict:
        """Start a run of a server graph, or of ``document`` on a shared-workspace engine.

        A document is a graph value; the run keeps a read-only copy in its directory and
        refuses to continue once that copy changes. A run of ``project`` starts in a subfolder
        of the project's folder under the runs workspace.
        """
        return start_run(self, graph_id, run_dir, level, document=document, project=project)

    @staticmethod
    def _write_graph(path, raw):
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL
                             | getattr(os, "O_NOFOLLOW", 0), 0o444)
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())

    def adopt(self, graph_id, run_dir, project=None) -> str:
        """The live run in ``run_dir``, started when the directory has none.

        With ``project``, a live run filed under another project or under none is refused.
        """
        directory = str(inside(self.runs_root, run_dir, strict=True))
        live = self.registry.live(directory)
        if live is None:
            try:
                return self.start(graph_id, run_dir, project=project)["run"]
            except ValueError:
                # Another process may have started it between the lookup and the start.
                live = self.registry.live(directory)
                if live is None:
                    raise
        if project is not None and live["project"] != project:
            owner = f"project {live['project']}" if live["project"] else "no project"
            raise ValueError(f"Run {live['run']} in {run_dir} belongs to {owner}, "
                             f"not project {project}")
        if live["graph"] != graph_id:
            raise ValueError(f"Run {live['run']} in {run_dir} is a {live['graph']} run")
        return live["run"]

    def check(self, run, node_id) -> dict:
        """Settle ``node_id`` and every node before it by their checks against the files now.

        Raises the reason ``node_id`` is not done; see ``require``.
        """
        return settle(self, run, node_id, include=True)

    def require(self, run, node_id) -> dict:
        """Settle every node ``node_id`` depends on and raise the first one that is not done.

        Eligible agents can be recorded done without workflow_begin. Running and uncertain
        attempts keep their state. A done agent that no longer passes waits again with the
        check's reason. Ready steps run through the scheduler. Returns the run status.
        """
        return settle(self, run, node_id, include=False)

    def status(self, run) -> dict:
        project = self.registry.run(run)["project"]
        # Read the checkpoint, evidence and reservations between writes to this run.
        with self._lock(run):
            return self._status(run, project)

    def evidence(self, run) -> dict:
        """The inputs the run sealed when it started and the evidence each done node recorded."""
        self.registry.run(run)
        with self._lock(run):
            values = self._snapshot(run).values
        return {"sealed": values.get("sealed") or {},
                "nodes": {node_id: item["evidence"] for node_id, item in values["nodes"].items()
                          if item["status"] == "done"}}

    def begin(self, run, node_id, revision, *, dispatch=False, detail=None) -> dict:
        """Mark a ready agent node running; a worker node needs ``dispatch`` from server code."""
        detail = parse_detail(detail)

        def decide(graph, root, nodes, values):
            node = self._node(graph, node_id)
            writable(node, dispatch, "begins")
            excluded = self._excluded(graph, values, nodes)
            if node_id not in ready(graph, nodes, excluded):
                reason = why_not_ready(graph, nodes, node_id, excluded)
                raise ValueError(f"{node_id} is not ready: {reason}")
            if self.shared:
                self._protect(graph, Path(values["run_dir"]))
            conflict = self.registry.conflict(run, node_id, node.resources, self._outputs(node))
            if conflict:
                raise ValueError(conflict)
            return {"nodes": {node_id: entry(status="running",
                                             attempt=nodes[node_id]["attempt"] + 1,
                                             detail=detail)}}
        return self._apply(run, revision, decide)

    def record(self, run, node_id, revision, note=None, *, dispatch=False, detail=KEEP) -> dict:
        def decide(graph, root, nodes, values):
            node, item = self._node(graph, node_id), nodes.get(node_id)
            if node.kind == "worker":
                writable(node, dispatch, "records")
            if node.kind not in ("agent", "worker") or item["status"] != "running":
                raise ValueError(f"{node_id} is {item['status']}; an agent node records after "
                                 "workflow_begin")
            waiting = [name for name in node.depends + node.after
                       if nodes[name]["status"] != "done"]
            if waiting:
                raise ValueError(f"{node_id} needs {', '.join(waiting)} done again first")
            moved = self._excluded(graph, values, nodes).get(node_id)
            if moved:
                raise ValueError(f"{node_id} cannot record: {moved}")
            replacement = item.get("detail") if detail is KEEP else parse_detail(detail)
            if self.shared:
                self._protect(graph, Path(values["run_dir"]))
            recorded = self._evidence(node, root,
                                      {name: nodes[name]["receipt"] for name in node.depends})
            done = entry(status="done", attempt=item["attempt"], evidence=recorded,
                         receipt=ledger.receipt(recorded), note=note, detail=replacement)
            return {"nodes": {node_id: done}}
        return self._apply(run, revision, decide)

    def fail(self, run, node_id, revision, reason, uncertain=False, *, dispatch=False,
             detail=KEEP) -> dict:
        """Mark a running or uncertain node failed, or uncertain when its outcome is unknown.

        Failing an uncertain node records that its outcome is now known and releases it; this
        is the one write a cancelled run takes.
        """
        def decide(graph, root, nodes, values):
            node, item = self._node(graph, node_id), nodes.get(node_id)
            if node.kind == "worker":
                writable(node, dispatch, "fails")
            uncertain_step = node.kind == "step" and item["status"] == "uncertain"
            if not (uncertain_step or (node.kind in ("agent", "worker")
                                       and item["status"] in ACTIVE)):
                raise ValueError(f"{node_id} is {item['status']}; only a running or uncertain "
                                 "agent or worker, or an uncertain step, can fail")
            failure = entry(status="uncertain" if uncertain else "failed",
                            attempt=item["attempt"], reason=reason,
                            detail=item.get("detail") if detail is KEEP else parse_detail(detail))
            return {"nodes": {node_id: failure}}
        return self._apply(run, revision, decide, cancelled=True)

    def retry(self, run, node_id, revision, *, dispatch=False, detail=None) -> dict:
        detail = parse_detail(detail)

        def decide(graph, root, nodes, values):
            node, item = self._node(graph, node_id), nodes.get(node_id)
            if node.kind == "worker":
                writable(node, dispatch, "retries")
            waiting_step = node.kind == "step" and item["status"] == "waiting"
            if item["status"] not in ("failed", "uncertain") and not waiting_step:
                raise ValueError(f"{node_id} is {item['status']}; retry takes a failed or "
                                 "uncertain node, or a step that is waiting")
            return {"nodes": {node_id: entry(attempt=item["attempt"], detail=detail)}}
        return self._apply(run, revision, decide)

    def annotate(self, run, node_id, revision, detail) -> dict:
        """Replace the server detail of a running agent or worker node."""
        detail = parse_detail(detail)

        def decide(graph, root, nodes, values):
            node, item = self._node(graph, node_id), nodes.get(node_id)
            if node.kind not in ("agent", "worker") or item["status"] != "running":
                raise ValueError(f"{node_id} is {item['status']}; only a running node takes "
                                 "a detail")
            if item.get("detail") == detail:
                return {"nodes": {}}
            return {"nodes": {node_id: {**item, "detail": detail}}}
        return self._apply(run, revision, decide)

    def approve(self, run, node_id, revision, approved, reason=None) -> dict:
        def decide(graph, root, nodes, values):
            node = self._node(graph, node_id)
            if node.kind != "approval":
                raise ValueError(f"{node_id} is a {node.kind} node, not an approval")
            excluded = self._excluded(graph, values, nodes)
            if node_id not in ready(graph, nodes, excluded):
                reason_text = why_not_ready(graph, nodes, node_id, excluded)
                raise ValueError(f"{node_id} is not ready: {reason_text}")
            attempt = nodes[node_id]["attempt"] + 1
            if not approved:
                if not reason:
                    raise ValueError("A rejection needs a reason")
                return {"nodes": {node_id: entry(status="failed", attempt=attempt, reason=reason)}}
            recorded = ledger.evidence(node, root,
                                       {name: nodes[name]["receipt"] for name in node.depends})
            return {"nodes": {node_id: entry(status="done", attempt=attempt, evidence=recorded,
                                             receipt=ledger.receipt(recorded), note=reason)}}
        return self._apply(run, revision, decide)

    def escalate(self, run, level, revision) -> dict:
        """Raise the run level; nodes up to the new level become eligible."""
        def decide(graph, root, nodes, values):
            if not graph.levels:
                raise ValueError(f"Graph {graph.id} has no levels")
            if level not in graph.levels:
                raise ValueError(f"Choose a level of graph {graph.id}: {', '.join(graph.levels)}")
            if graph.levels.index(level) < graph.levels.index(values["level"]):
                raise ValueError(f"Run {run} is at level {values['level']}; escalation keeps or "
                                 "raises the level")
            return {"level": level} if level != values["level"] else {}
        return self._apply(run, revision, decide)

    def cancel(self, run, revision, reason, *, hold=False) -> dict:
        """End a run while keeping unresolved workers' reservations until they are confirmed
        stopped. With ``hold``, keep the reservations of any running or uncertain node."""
        def decide(graph, root, nodes, values):
            kept = [node_id for node_id, item in nodes.items()
                    if item["status"] in ACTIVE
                    and (hold or graph.nodes[node_id].kind == "worker")]
            update = {}
            for node_id, item in nodes.items():
                if node_id in kept:
                    if item["status"] == "running":
                        update[node_id] = {**item, "status": "uncertain",
                                           "reason": f"cancelled while running: {reason}"}
                elif item["status"] != "done":
                    update[node_id] = {**item, "status": "cancelled", "reason": reason}
            return {"cancelled": True, "nodes": update}
        view = self._apply(run, revision, decide)
        self._drop_lock(run)
        return view

    def _drop_lock(self, run):
        with self._guard:
            lock = self._locks.get(run)
            if lock is None or not lock.acquire(blocking=False):
                return
            try:
                self._locks.pop(run, None)
            finally:
                lock.release()
