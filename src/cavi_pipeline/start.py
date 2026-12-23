"""Start a checkpointed run and discard it if the first checkpoint write fails."""

import hashlib
import json
import re
import shutil
import uuid

from cavi_mcp_core.files import inside

from . import ledger
from .nodes import entry
from .spec import GRAPH_LIMIT, parse

GRAPH_FILE = "graph.json"
# A project id is also the name of its folder under the runs workspace.
PROJECT_ID = re.compile(r"[a-z0-9][a-z0-9-]{0,63}")


def project_id(project) -> str:
    if not isinstance(project, str) or not PROJECT_ID.fullmatch(project):
        raise ValueError("Project ids are 1 to 64 lowercase letters, digits and hyphens, "
                         "starting with a letter or digit")
    return project


def start_run(engine, graph_id, run_dir, level=None, *, document=None, project=None) -> dict:
    raw = None
    if document is not None:
        if not engine.shared:
            raise ValueError("A graph document needs an engine with a shared workspace")
        graph = engine._admit(parse(document))
        raw = (json.dumps(document, sort_keys=True, indent=2, allow_nan=False) + "\n").encode()
        if len(raw) > GRAPH_LIMIT:
            raise ValueError("A graph document must be at most 1 MiB")
        graph_id = graph.id
    else:
        graph = engine.graphs.get(graph_id)
        if graph is None:
            raise ValueError(f"Unknown graph {graph_id}; workflow_list names the graphs")
    if graph.levels:
        level = graph.levels[0] if level is None else level
        if level not in graph.levels:
            raise ValueError(f"Choose a level of graph {graph.id}: {', '.join(graph.levels)}")
    elif level is not None:
        raise ValueError(f"Graph {graph.id} has no levels")
    directory = inside(engine.runs_root, run_dir, strict=True)
    if project is not None:
        folder = engine.runs_root / project_id(project)
        if engine.registry.project(project) is None:
            raise ValueError(f"Unknown project {project}; workflow_project creates it")
        if directory == folder or not directory.is_relative_to(folder):
            raise ValueError(f"A run of project {project} starts in a subfolder of "
                             f"{project}/ in the runs workspace; {run_dir} is not one")
    sealed = {}
    paths = ()
    if engine.shared:
        if directory.exists() or directory.is_symlink():
            raise ValueError(f"{run_dir} exists; a shared-workspace run starts in a new "
                             "directory")
        engine._protect(graph, directory)
        sealed = ledger.seal(graph, engine.runs_root)
        paths = tuple(path for node in graph.nodes.values()
                      for path in (*node.inputs, *node.output_paths))
    elif not directory.is_dir():
        raise ValueError(f"{run_dir} is not a directory in the runs workspace")
    run = f"{graph_id}-{uuid.uuid4().hex[:8]}"
    initial = {"run": run, "graph": graph_id, "run_dir": str(directory), "cancelled": False,
               "nodes": {node_id: entry() for node_id in graph.nodes}, "level": level,
               "sealed": sealed,
               "graph_sha256": None if raw is None else hashlib.sha256(raw).hexdigest()}
    created = False
    with engine._lock(run):
        with engine.registry.add_run(run, graph_id, str(directory), paths=paths,
                                     project=project):
            if engine.shared:
                try:
                    directory.mkdir(parents=True, mode=0o700)
                except FileExistsError:
                    raise ValueError(f"{run_dir} exists; a shared-workspace run starts in a "
                                     "new directory") from None
                created = True
                if raw is not None:
                    engine._write_graph(directory / GRAPH_FILE, raw)
        try:
            engine._invoke(initial, run)
        except BaseException as exc:
            if engine._saver.get_tuple(engine._config(run)) is None:
                engine.registry.discard_run(run)
                if created:
                    shutil.rmtree(directory)
            else:
                exc.add_note(f"Run {run} has a checkpoint and can be recovered by run ID")
            raise
        return engine._status(run, project)
