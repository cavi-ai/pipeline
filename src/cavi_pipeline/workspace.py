"""Shared-workspace path fences for a run directory and its declared files."""

from pathlib import Path

from cavi_mcp_core.files import inside


def protect(engine, graph, directory):
    """Refuse shared paths in run or store records, non-files and outputs linked to inputs."""
    fences = [(directory, "the run directory"), (engine._store_dir, "the store directory")]
    for row in engine.registry.runs():
        other = Path(row["run_dir"])
        if other != directory:
            if directory.is_relative_to(other) or other.is_relative_to(directory):
                raise ValueError(f"{directory} overlaps the directory of run {row['run']}")
            fences.append((other, f"the directory of run {row['run']}"))
    if directory.is_relative_to(engine._store_dir) or engine._store_dir.is_relative_to(directory):
        raise ValueError(f"{directory} overlaps the store directory")
    found = []
    for node in graph.nodes.values():
        for role, paths in (("input", node.inputs), ("output", node.output_paths)):
            for relative in paths:
                path = inside(engine.runs_root, relative, strict=True)
                for fence, name in fences:
                    if path.is_relative_to(fence) or fence.is_relative_to(path):
                        raise ValueError(f"node {node.id} {role} {relative} overlaps {name}")
                if path.exists() and not path.is_file():
                    raise ValueError(f"node {node.id} {role} {relative} is not a regular file")
                found.append((node.id, role, relative, path))
    identities = {(info.st_dev, info.st_ino) for _, role, _, path in found
                  if role == "input" and path.exists() for info in (path.stat(),)}
    for node_id, role, relative, path in found:
        if role == "output" and path.exists():
            info = path.stat()
            if (info.st_dev, info.st_ino) in identities:
                raise ValueError(f"node {node_id} output {relative} is a link to an input")
