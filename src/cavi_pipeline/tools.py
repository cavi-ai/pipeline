"""The workflow tools a pipeline MCP server mounts."""

import asyncio
from inspect import isawaitable
from typing import Annotated, Any, Literal

from cavi_mcp_core.contracts import Result
from cavi_mcp_core.server import DESTRUCTIVE, READ_ONLY, WRITES
from pydantic import Field

from .engine import Engine
from .spec import load_directory

Text = Annotated[str, Field(min_length=1, max_length=4096)]
Limit = Annotated[int, Field(ge=1, le=100)]


class CatalogResult(Result):
    graphs: list[dict[str, Any]]
    projects: list[dict[str, Any]]
    runs: list[dict[str, Any]]
    next_cursor: str | None = None


class ProjectResult(Result):
    id: str
    title: str
    created: float


class StatusResult(Result):
    run: str
    graph: str
    run_dir: str
    project: str | None
    revision: str
    cancelled: bool
    complete: bool
    nodes: list[dict[str, Any]]
    ready: list[str]
    stale: list[str]
    tasks: list[dict[str, Any]]
    level: str | None = None


class EvidenceResult(Result):
    sealed: dict[str, Any]
    nodes: dict[str, Any]


def mount(server, *, graphs, hooks, store, runs, shared=False, approve=None) -> Engine:
    """Add the workflow tools to ``server`` and return the engine behind them.

    ``graphs`` is a directory of graph files, ``hooks`` maps every hook name they use to a
    callable taking the directory node paths resolve against, ``store`` is the SQLite file
    that keeps the runs, ``runs`` the directory holding run directories, and ``shared`` makes
    node paths relative to ``runs`` instead of each run directory. ``approve`` confirms a
    person's decision before ``workflow_approve`` records it.
    """
    engine = Engine(load_directory(graphs), hooks, store=store, runs=runs, shared=shared)
    register(server, lambda: engine, approve=approve)
    return engine


def register(server, engine, *, approve=None) -> None:
    """Add the workflow tools to ``server``; each call asks ``engine()`` for the Engine.

    Use it when the store or runs directory is only known once a tool is called; an error
    ``engine()`` raises is the tool's error. ``approve(run, node, decision, reason)`` must
    return ``True`` before ``workflow_approve`` records a decision. The callback may be async.
    """

    def call(method, *args, **options):
        return asyncio.to_thread(lambda: getattr(engine(), method)(*args, **options))

    @server.tool(annotations=READ_ONLY)
    async def workflow_list(project: str | None = None, cursor: str | None = None,
                            limit: Limit = 50) -> CatalogResult:
        """List the workflow graphs with their nodes, the projects, and a page of runs; with
        ``project``, only that project's runs. Pass ``next_cursor`` as ``cursor`` for the next
        page."""
        return CatalogResult.model_validate(await call("catalog", project, cursor, limit))

    @server.tool(annotations=WRITES)
    async def workflow_project(id: str, title: Text | None = None) -> ProjectResult:
        """Create a project to file runs under, or return the existing one unchanged."""
        return ProjectResult.model_validate(await call("project", id, title))

    @server.tool(annotations=WRITES)
    async def workflow_start(graph: str, run_dir: str, level: str | None = None,
                             project: str | None = None) -> StatusResult:
        """Start a run of a graph in a directory under the runs workspace.

        A graph with levels runs the nodes up to ``level``, its lowest level by default.
        A run of ``project`` starts in a subfolder of the project's folder.
        Returns the run status: ready nodes, the tasks of ready agent and approval nodes,
        and the revision every later write must pass.
        """
        return StatusResult.model_validate(
            await call("start", graph, run_dir, level, project=project))

    @server.tool(annotations=READ_ONLY)
    async def workflow_status(run: str) -> StatusResult:
        """Show every node of a run, what is ready, what went stale, and the current revision."""
        return StatusResult.model_validate(await call("status", run))

    @server.tool(annotations=READ_ONLY)
    async def workflow_evidence(run: str) -> EvidenceResult:
        """Show the inputs the run sealed and the files and receipts each done node recorded."""
        return EvidenceResult.model_validate(await call("evidence", run))

    @server.tool(annotations=WRITES)
    async def workflow_begin(run: str, node: str, revision: str) -> StatusResult:
        """Begin a ready agent node: reserve its resources and mark it running."""
        return StatusResult.model_validate(await call("begin", run, node, revision))

    @server.tool(annotations=WRITES)
    async def workflow_record(run: str, node: str, revision: str,
                              note: Text | None = None) -> StatusResult:
        """Record a running agent node as done once its outputs exist and its check passes.

        A refused record leaves the node running and names what to fix.
        """
        return StatusResult.model_validate(await call("record", run, node, revision, note))

    @server.tool(annotations=WRITES)
    async def workflow_fail(run: str, node: str, revision: str, reason: Text,
                            uncertain: bool = False) -> StatusResult:
        """Mark a running agent failed or uncertain, or resolve an uncertain agent or step.

        An uncertain node keeps its resources until workflow_retry, or until workflow_fail
        records what its outcome turned out to be.
        """
        return StatusResult.model_validate(
            await call("fail", run, node, revision, reason, uncertain))

    @server.tool(annotations=WRITES)
    async def workflow_retry(run: str, node: str, revision: str) -> StatusResult:
        """Return a failed or uncertain node to waiting, or run a waiting step again."""
        return StatusResult.model_validate(await call("retry", run, node, revision))

    @server.tool(annotations=WRITES)
    async def workflow_approve(run: str, node: str, revision: str,
                               decision: Literal["approve", "reject"],
                               reason: Text | None = None) -> StatusResult:
        """Approve or reject a ready approval node; a rejection needs a reason.

        The host ``approve`` callback must confirm a person decided.
        """
        if approve is None:
            raise ValueError("workflow_approve needs a host approve callback")
        allowed = await asyncio.to_thread(approve, run, node, decision, reason)
        if isawaitable(allowed):
            allowed = await allowed
        if allowed is not True:
            raise ValueError("A person has not confirmed this approval decision")
        return StatusResult.model_validate(
            await call("approve", run, node, revision, decision == "approve", reason))

    @server.tool(annotations=WRITES)
    async def workflow_escalate(run: str, level: str, revision: str) -> StatusResult:
        """Raise the level of a run so nodes up to ``level`` can run; it never lowers."""
        return StatusResult.model_validate(await call("escalate", run, level, revision))

    @server.tool(annotations=DESTRUCTIVE)
    async def workflow_cancel(run: str, revision: str, reason: Text) -> StatusResult:
        """Cancel a run. Unresolved workers keep their reservations until the server confirms
        they stopped."""
        return StatusResult.model_validate(await call("cancel", run, revision, reason))
