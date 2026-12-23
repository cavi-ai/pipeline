"""The runs a store knows and the resources their nodes hold, shared by every process using it."""

import sqlite3
import time
from contextlib import closing, contextmanager
from pathlib import Path, PurePosixPath

# Output paths are held under this prefix; resource names are identifiers and never contain it.
OUTPUT = "output:"

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run TEXT PRIMARY KEY,
    graph TEXT NOT NULL,
    run_dir TEXT NOT NULL,
    state TEXT NOT NULL,
    created REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS reservations (
    resource TEXT PRIMARY KEY,
    run TEXT NOT NULL,
    node TEXT NOT NULL,
    at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS projects (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    created REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS run_projects (
    run TEXT PRIMARY KEY REFERENCES runs(run),
    project_id TEXT NOT NULL REFERENCES projects(id)
);
CREATE INDEX IF NOT EXISTS run_projects_project ON run_projects(project_id);
"""

RUN_COLUMNS = ("run", "graph", "run_dir", "state", "created", "project")
# A run without a run_projects row belongs to no project.
SELECT_RUNS = ("SELECT runs.run, graph, run_dir, state, created, project_id FROM runs "
               "LEFT JOIN run_projects ON run_projects.run = runs.run")


def live_run(store, run_dir, graph=None) -> dict | None:
    """The live run in ``run_dir`` (of ``graph`` when given) that the SQLite file ``store`` holds.

    Relative run directories resolve from the current working directory.
    It opens the store read-only and never creates it: None when the store does not exist, holds no
    such run, or keeps a write-ahead log in a directory this process cannot write.
    """
    path = Path(store).resolve()
    if not path.is_file():
        return None
    where = "WHERE run_dir = ? AND state = 'live'"
    values = [str(Path(run_dir).resolve())]
    if graph is not None:
        where += " AND graph = ?"
        values.append(graph)
    try:
        with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)) as db:
            # Read the schema and the run in one snapshot in case the engine upgrades the store.
            db.execute("BEGIN")
            has_projects = db.execute("SELECT 1 FROM sqlite_schema WHERE type = 'table' "
                                      "AND name = 'run_projects'").fetchone()
            select = (SELECT_RUNS if has_projects else
                      "SELECT run, graph, run_dir, state, created, NULL FROM runs")
            row = db.execute(f"{select} {where}", values).fetchone()
    except sqlite3.OperationalError as error:
        # In WAL mode a read can need sidecars that a read-only directory cannot provide.
        if error.sqlite_errorcode not in (sqlite3.SQLITE_READONLY_DIRECTORY,
                                          sqlite3.SQLITE_READONLY_CANTINIT):
            raise
        return None
    return None if row is None else dict(zip(RUN_COLUMNS, row, strict=True))


class Registry:
    """Runs, their projects and reservations in the store's SQLite file."""

    def __init__(self, path, *, workspace=None):
        self.path = path
        self.workspace = workspace
        db = self._connect()
        try:
            db.executescript(SCHEMA)
        finally:
            db.close()

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        db.execute("PRAGMA foreign_keys = ON")
        return db

    @contextmanager
    def _transaction(self):
        db = self._connect()
        try:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
            except BaseException:
                db.execute("ROLLBACK")
                raise
            db.execute("COMMIT")
        finally:
            db.close()

    @contextmanager
    def add_run(self, run, graph, run_dir, *, paths=(), project=None):
        """Register a run, filed under ``project`` when given, while the caller prepares its
        directory under the same lock."""
        with self._transaction() as db:
            live = db.execute("SELECT run FROM runs WHERE run_dir = ? AND state = 'live'",
                              (run_dir,)).fetchone()
            if live:
                raise ValueError(f"Run {live[0]} is already live in {run_dir}; cancel it first")
            if self.workspace is not None:
                relative = Path(run_dir).relative_to(self.workspace).as_posix()
                reason = (self._output_conflict(db, run, None, (relative,))
                          or self._directory_conflict(db, (relative, *paths)))
                if reason:
                    raise ValueError(reason)
            db.execute("INSERT INTO runs VALUES (?, ?, ?, 'live', ?)",
                       (run, graph, run_dir, time.time()))
            if project is not None:
                db.execute("INSERT INTO run_projects VALUES (?, ?)", (run, project))
            yield

    @staticmethod
    def _run_row(row) -> dict | None:
        return None if row is None else dict(zip(RUN_COLUMNS, row, strict=True))

    def run(self, run) -> dict:
        with self._transaction() as db:
            row = db.execute(f"{SELECT_RUNS} WHERE runs.run = ?", (run,)).fetchone()
        if row is None:
            raise ValueError(f"Unknown run {run}")
        return self._run_row(row)

    def live(self, run_dir) -> dict | None:
        """The live run in ``run_dir``, or None."""
        with self._transaction() as db:
            row = db.execute(f"{SELECT_RUNS} WHERE run_dir = ? AND state = 'live'",
                             (run_dir,)).fetchone()
        return self._run_row(row)

    def runs(self, project=None, *, limit=None, cursor=None) -> list[dict]:
        """Runs oldest first. ``cursor`` is the last run id of the previous page."""
        with self._transaction() as db:
            clauses, values = [], []
            if project is not None:
                clauses.append("project_id = ?")
                values.append(project)
            if cursor is not None:
                row = db.execute("SELECT created, run FROM runs WHERE run = ?",
                                 (cursor,)).fetchone()
                if row is None:
                    raise ValueError(f"Unknown run cursor {cursor}")
                clauses.append("(created > ? OR (created = ? AND runs.run > ?))")
                values.extend((row[0], row[0], row[1]))
            where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
            sql = f"{SELECT_RUNS}{where} ORDER BY created, runs.run"
            if limit is not None:
                sql += " LIMIT ?"
                values.append(limit)
            rows = db.execute(sql, values).fetchall()
        return [self._run_row(row) for row in rows]

    @staticmethod
    def _project(db, project) -> dict | None:
        row = db.execute("SELECT id, title, created FROM projects WHERE id = ?",
                         (project,)).fetchone()
        return None if row is None else dict(zip(("id", "title", "created"), row, strict=True))

    def add_project(self, project, title) -> dict:
        """Create ``project`` with ``title``, or return it unchanged when it exists."""
        with self._transaction() as db:
            db.execute("INSERT OR IGNORE INTO projects VALUES (?, ?, ?)",
                       (project, title, time.time()))
            return self._project(db, project)

    def project(self, project) -> dict | None:
        """The project with id ``project``, or None."""
        with self._transaction() as db:
            return self._project(db, project)

    def projects(self) -> list[dict]:
        """Every project with the number of runs filed under it, oldest first."""
        with self._transaction() as db:
            rows = db.execute("SELECT id, title, COUNT(run_projects.run) FROM projects "
                              "LEFT JOIN run_projects ON run_projects.project_id = projects.id "
                              "GROUP BY id ORDER BY created, id").fetchall()
        return [dict(zip(("id", "title", "runs"), row, strict=True)) for row in rows]

    def reconcile(self, run, *, cancelled, keep):
        """Release inactive reservations after their checkpoint becomes durable."""
        with self._transaction() as db:
            if cancelled:
                db.execute("UPDATE runs SET state = 'cancelled' WHERE run = ?", (run,))
            db.execute("DELETE FROM reservations WHERE run = ? AND node NOT IN "
                       f"({', '.join('?' * len(keep))})", (run, *keep))

    def discard_run(self, run):
        """Remove a run that never received a checkpoint."""
        with self._transaction() as db:
            db.execute("DELETE FROM reservations WHERE run = ?", (run,))
            db.execute("DELETE FROM run_projects WHERE run = ?", (run,))
            db.execute("DELETE FROM runs WHERE run = ?", (run,))

    @staticmethod
    def _overlap(left, right):
        return left.is_relative_to(right) or right.is_relative_to(left)

    def _directory_conflict(self, db, paths):
        workspace = PurePosixPath(self.workspace.as_posix().casefold())
        candidates = [(path, workspace / path.casefold()) for path in paths]
        for run, directory in db.execute("SELECT run, run_dir FROM runs"):
            other = PurePosixPath(Path(directory).as_posix().casefold())
            for path, mine in candidates:
                if self._overlap(mine, other):
                    return f"path {path} overlaps the directory of run {run}"
        return None

    def _output_conflict(self, db, run, node, outputs):
        held = db.execute("SELECT resource, run, node FROM reservations "
                          "WHERE resource LIKE ? || '%'", (OUTPUT,)).fetchall()
        candidates = [(path, PurePosixPath(path.casefold())) for path in outputs]
        for key, other_run, other_node in held:
            if (other_run, other_node) == (run, node):
                continue
            theirs = PurePosixPath(key.removeprefix(OUTPUT))
            for path, mine in candidates:
                if self._overlap(mine, theirs):
                    return (f"output {path} overlaps {theirs} held by run {other_run} "
                            f"node {other_node}")
        return None

    def _conflict(self, db, run, node, resources, outputs):
        for resource in resources:
            row = db.execute("SELECT run, node FROM reservations WHERE resource = ?",
                             (resource,)).fetchone()
            if row is not None and tuple(row) != (run, node):
                return f"{resource} is held by run {row[0]} node {row[1]}"
        if outputs:
            reason = self._output_conflict(db, run, node, outputs)
            if reason:
                return reason
            if self.workspace is not None:
                return self._directory_conflict(db, outputs)
        return None

    def conflict(self, run, node, resources, outputs=()) -> str | None:
        """Why ``node`` of ``run`` cannot hold these resources and output paths now, or None."""
        with self._transaction() as db:
            return self._conflict(db, run, node, resources, outputs)

    def reserve(self, run, node, resources, outputs=()):
        """Hold every resource and output path for ``node`` of ``run``, or none of them.

        A resource the same node already holds stays held; one held by any other node refuses.
        Output paths compare without case, and a path inside or around a held one refuses.
        """
        with self._transaction() as db:
            reason = self._conflict(db, run, node, resources, outputs)
            if reason:
                raise ValueError(reason)
            for resource in [*resources, *(OUTPUT + path.casefold() for path in outputs)]:
                db.execute("INSERT OR IGNORE INTO reservations VALUES (?, ?, ?, ?)",
                           (resource, run, node, time.time()))

    def release(self, run, node):
        with self._transaction() as db:
            db.execute("DELETE FROM reservations WHERE run = ? AND node = ?", (run, node))

    def held(self, run) -> dict[str, list[str]]:
        """The resources each node of ``run`` holds."""
        with self._transaction() as db:
            rows = db.execute("SELECT node, resource FROM reservations WHERE run = ? "
                              "ORDER BY resource", (run,)).fetchall()
        found = {}
        for node, resource in rows:
            found.setdefault(node, []).append(resource)
        return found
