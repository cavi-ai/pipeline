import json
import os
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from contextlib import chdir
from pathlib import Path
from threading import Event
from unittest.mock import patch

from cavi_pipeline import Engine, Graph, Node, ledger, live_run, load_directory
from cavi_pipeline.store import SqliteStore

FIXTURES = Path(__file__).parent / "fixtures" / "graphs"
CHAIN = ("research", "outline", "script", "picture", "layout")
# A store holding only the runs and reservations tables.
RUNS_ONLY_SCHEMA = """
CREATE TABLE runs (
    run TEXT PRIMARY KEY,
    graph TEXT NOT NULL,
    run_dir TEXT NOT NULL,
    state TEXT NOT NULL,
    created REAL NOT NULL
);
CREATE TABLE reservations (
    resource TEXT PRIMARY KEY,
    run TEXT NOT NULL,
    node TEXT NOT NULL,
    at REAL NOT NULL
);
"""


class Harness:
    """A real engine on a temporary store, with hooks that write real files."""

    def __init__(self, root):
        self.root = Path(root)
        self.runs = self.root / "runs"
        self.runs.mkdir()
        self.store = self.root / "state" / "pipeline.sqlite"
        self.graphs = load_directory(FIXTURES)
        self.raises = {}
        self.engine = self.open()

    def open(self):
        return Engine(self.graphs, {
            "cites_sources": self.cites_sources, "render": self.render,
            "assemble": self.assemble, "publish": self.publish,
        }, store=self.store, runs=self.runs)

    def reopen(self):
        self.engine.close()
        self.engine = self.open()

    def cites_sources(self, run_dir):
        if not json.loads((run_dir / "research.json").read_text()).get("claims"):
            raise ValueError("research.json needs at least one claim")

    def render(self, run_dir):
        if "render" in self.raises:
            raise self.raises["render"]
        (run_dir / "frames.bin").write_bytes(b"frames:" + (run_dir / "layout.json").read_bytes())

    def assemble(self, run_dir):
        picture = (run_dir / "frames.bin").read_bytes()
        (run_dir / "final.bin").write_bytes(picture + (run_dir / "score.wav").read_bytes())

    def publish(self, run_dir):
        (run_dir / "published.json").write_text('{"published": true}')

    def start(self, name="one", **options):
        directory = self.runs / name
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "source.md").write_text("Line one.\n")
        view = self.engine.start("cut", name, **options)
        return view["run"], view

    def output(self, run, node_id):
        relative = self.graphs["cut"].nodes[node_id].output_paths[0]
        return Path(self.engine.status(run)["run_dir"]) / relative

    def write(self, run, node_id, content=None):
        default = '{"claims": ["Line one."]}' if node_id == "research" else f'"{node_id}"'
        self.output(run, node_id).write_text(content or default)

    def finish(self, run, node_id, content=None):
        view = self.engine.begin(run, node_id, self.engine.status(run)["revision"])
        self.write(run, node_id, content)
        return self.engine.record(run, node_id, view["revision"])

    def approve(self, run, approved=True, reason=None):
        return self.engine.approve(run, "review", self.engine.status(run)["revision"], approved,
                                   reason)


def statuses(view):
    return {row["id"]: row["status"] for row in view["nodes"]}


def row(view, node_id):
    return next(item for item in view["nodes"] if item["id"] == node_id)


class EngineTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.h = Harness(directory.name)
        self.addCleanup(lambda: self.h.engine.close())

    def test_failed_start_invoke_leaves_the_run_dir_reusable(self):
        directory = self.h.runs / "one"
        directory.mkdir()
        (directory / "source.md").write_text("Line one.\n")
        original = self.h.engine._invoke

        def boom(value, run):
            raise RuntimeError("checkpoint failed")

        self.h.engine._invoke = boom
        with self.assertRaisesRegex(RuntimeError, "checkpoint failed"):
            self.h.engine.start("cut", "one")
        self.h.engine._invoke = original
        self.assertIsNone(self.h.engine.registry.live(str(directory.resolve())))
        run, view = self.h.start()
        self.assertEqual(view["ready"], ["research", "score"])
        self.assertEqual(self.h.engine.status(run)["run"], run)

    def test_failed_begin_invoke_leaves_gpu_free(self):
        run, view = self.h.start()
        original = self.h.engine._invoke

        def boom(value, run_id, **options):
            raise RuntimeError("checkpoint failed")

        self.h.engine._invoke = boom
        with self.assertRaisesRegex(RuntimeError, "checkpoint failed"):
            self.h.engine.begin(run, "score", view["revision"])
        self.h.engine._invoke = original
        self.assertNotIn("holds", row(self.h.engine.status(run), "score"))
        other, other_view = self.h.start("two")
        begun = self.h.engine.begin(other, "score", other_view["revision"])
        self.assertEqual(row(begun, "score")["holds"], ["gpu"])

    def test_failed_record_write_keeps_the_gpu_held_until_retry(self):
        run, view = self.h.start()
        other, other_view = self.h.start("two")
        engine, competitor = self.h.engine, self.h.open()
        self.addCleanup(competitor.close)
        view = engine.begin(run, "score", view["revision"])
        self.h.write(run, "score")
        put_writes, put = engine._saver.put_writes, engine._saver.put

        def check_before_write(config, writes, task_id, task_path=""):
            for channel, value in writes:
                if channel == "nodes" and value.get("score", {}).get("status") == "done":
                    with self.assertRaisesRegex(ValueError, f"gpu is held by run {run}"):
                        competitor.begin(other, "score", other_view["revision"])
                    raise RuntimeError("checkpoint failed")
            return put_writes(config, writes, task_id, task_path)

        def reject_checkpoint(config, checkpoint, metadata, versions):
            nodes = checkpoint["channel_values"].get("nodes", {})
            if nodes.get("score", {}).get("status") == "done":
                raise RuntimeError("checkpoint failed")
            return put(config, checkpoint, metadata, versions)

        with (patch.object(engine._saver, "put_writes", side_effect=check_before_write),
              patch.object(engine._saver, "put", side_effect=reject_checkpoint),
              self.assertRaisesRegex(RuntimeError, "checkpoint failed")):
            engine.record(run, "score", view["revision"])

        current = engine.status(run)
        self.assertEqual(row(current, "score")["status"], "running")
        self.assertEqual(row(current, "score")["holds"], ["gpu"])
        view = engine.record(run, "score", current["revision"])
        self.assertEqual(row(view, "score")["status"], "done")
        self.assertNotIn("holds", row(view, "score"))
        begun = competitor.begin(other, "score", other_view["revision"])
        self.assertEqual(row(begun, "score")["holds"], ["gpu"])

    def test_failed_schedule_does_not_restore_a_recorded_nodes_gpu(self):
        run, view = self.h.start()
        engine = self.h.engine
        view = engine.begin(run, "score", view["revision"])
        self.h.write(run, "score")
        excluded = engine._excluded

        def fail_after_record(graph, values, nodes):
            if nodes["score"]["status"] == "done":
                raise RuntimeError("scheduler failed")
            return excluded(graph, values, nodes)

        with (patch.object(engine, "_excluded", side_effect=fail_after_record),
              self.assertRaisesRegex(RuntimeError, "scheduler failed")):
            engine.record(run, "score", view["revision"])

        recorded = engine.status(run)
        self.assertEqual(row(recorded, "score")["status"], "done")
        self.assertNotIn("holds", row(recorded, "score"))
        other, other_view = self.h.start("two")
        begun = engine.begin(other, "score", other_view["revision"])
        self.assertEqual(row(begun, "score")["holds"], ["gpu"])

    def test_oversized_output_fails_record_with_path_and_limit(self):
        run, view = self.h.start()
        view = self.h.engine.begin(run, "research", view["revision"])
        path = self.h.output(run, "research")
        path.write_bytes(b"x" * 33)
        original = ledger.EVIDENCE_LIMIT
        ledger.EVIDENCE_LIMIT = 32
        self.addCleanup(lambda: setattr(ledger, "EVIDENCE_LIMIT", original))
        with self.assertRaisesRegex(ValueError, r"research\.json is 33 bytes; evidence files "
                                    r"are at most 32 bytes"):
            self.h.engine.record(run, "research", view["revision"])

    def test_oversized_recorded_output_is_stale_and_run_can_be_cancelled(self):
        run, _ = self.h.start()
        with patch.object(ledger, "EVIDENCE_LIMIT", 32):
            self.h.finish(run, "research", '{"claims": ["A source"]}')
            self.h.output(run, "research").write_bytes(b"x" * 33)
            view = self.h.engine.status(run)
            self.assertEqual(view["stale"], ["research"])
            view = self.h.engine.cancel(run, view["revision"], "Brief withdrawn")
        self.assertTrue(view["cancelled"])

    def test_cancel_drops_the_run_lock_entry(self):
        run, view = self.h.start()
        view = self.h.engine.cancel(run, view["revision"], "Brief withdrawn")
        self.assertTrue(view["cancelled"])
        self.assertNotIn(run, self.h.engine._locks)

    def test_start_offers_the_nodes_without_dependencies(self):
        run, view = self.h.start()
        self.assertEqual(view["ready"], ["research", "score"])
        self.assertEqual([task["id"] for task in view["tasks"]], ["research", "score"])
        self.assertEqual(statuses(view)["render"], "waiting")
        self.assertFalse(view["complete"])
        self.assertEqual(self.h.engine.status(run)["revision"], view["revision"])

    def test_writes_need_the_current_revision(self):
        run, first = self.h.start()
        self.h.engine.begin(run, "score", first["revision"])
        with self.assertRaisesRegex(ValueError, "not the current revision"):
            self.h.engine.begin(run, "research", first["revision"])
        self.assertEqual(statuses(self.h.engine.status(run))["research"], "ready")

    def test_cancel_without_a_revision_keeps_the_run_and_its_reservation(self):
        run, view = self.h.start()
        view = self.h.engine.begin(run, "score", view["revision"])
        with self.assertRaisesRegex(ValueError, "not the current revision"):
            self.h.engine.cancel(run, None, "Brief withdrawn")
        self.assertEqual(self.h.engine.status(run), view)
        self.assertEqual(row(view, "score")["holds"], ["gpu"])

    def test_status_waits_for_an_in_progress_write_to_the_same_run(self):
        run, _ = self.h.start()
        for node_id in CHAIN[:-1]:
            self.h.finish(run, node_id)
        view = self.h.engine.begin(run, "layout", self.h.engine.status(run)["revision"])
        self.h.write(run, "layout")

        rendering, finish_render, reading = Event(), Event(), Event()

        def render(run_dir):
            rendering.set()
            if not finish_render.wait(timeout=10):
                raise RuntimeError("Timed out waiting to finish the test render")
            self.h.render(run_dir)

        reader = self.h.open()
        self.addCleanup(reader.close)
        self.h.engine.hooks["render"] = render

        def status():
            reading.set()
            return reader.status(run)

        with ThreadPoolExecutor(max_workers=2) as pool:
            write = pool.submit(self.h.engine.record, run, "layout", view["revision"])
            try:
                self.assertTrue(rendering.wait(timeout=5))
                read = pool.submit(status)
                self.assertTrue(reading.wait(timeout=5))
                with self.assertRaises(TimeoutError):
                    read.result(timeout=0.25)
            finally:
                finish_render.set()
            written, observed = write.result(timeout=5), read.result(timeout=5)

        self.assertEqual(observed["revision"], written["revision"])
        self.assertEqual(row(observed, "render")["status"], "done")
        self.assertNotIn("holds", row(observed, "render"))

    def test_record_needs_the_outputs_and_a_passing_check(self):
        run, view = self.h.start()
        view = self.h.engine.begin(run, "research", view["revision"])
        with self.assertRaisesRegex(ValueError, "output research.json does not exist"):
            self.h.engine.record(run, "research", view["revision"])
        self.h.write(run, "research", '{"claims": []}')
        with self.assertRaisesRegex(ValueError, "needs at least one claim"):
            self.h.engine.record(run, "research", view["revision"])
        unchanged = self.h.engine.status(run)
        self.assertEqual(unchanged["revision"], view["revision"])
        self.assertEqual(statuses(unchanged)["research"], "running")
        self.h.write(run, "research")
        done = self.h.engine.record(run, "research", view["revision"])
        self.assertEqual(statuses(done)["research"], "done")
        self.assertEqual(done["ready"], ["outline", "score"])

    def test_begin_refuses_a_node_that_is_not_ready(self):
        run, view = self.h.start()
        with self.assertRaisesRegex(ValueError, "outline waits on research"):
            self.h.engine.begin(run, "outline", view["revision"])
        with self.assertRaisesRegex(ValueError, "only an agent node begins"):
            self.h.engine.begin(run, "render", view["revision"])

    def test_both_chains_meet_at_assembly_and_finish_after_approval(self):
        run, view = self.h.start()
        self.h.engine.begin(run, "score", view["revision"])
        for node_id in CHAIN:
            view = self.h.finish(run, node_id)
        render = row(view, "render")
        self.assertEqual(render["status"], "ready")
        self.assertEqual(render["blocked"], f"gpu is held by run {run} node score")
        self.assertEqual(row(view, "score")["holds"], ["gpu"])

        self.h.write(run, "score", "tone")
        view = self.h.engine.record(run, "score", view["revision"])
        self.assertEqual(statuses(view)["render"], "done")
        self.assertEqual(statuses(view)["assemble"], "done")
        self.assertEqual(view["ready"], ["review"])
        self.assertEqual(self.h.output(run, "assemble").read_bytes(), b'frames:"layout"tone')

        with self.assertRaisesRegex(ValueError, "needs a reason"):
            self.h.approve(run, approved=False)
        view = self.h.approve(run, approved=False, reason="Shorter opening")
        self.assertEqual(row(view, "review")["status"], "failed")
        self.assertEqual(row(view, "review")["reason"], "Shorter opening")
        view = self.h.engine.retry(run, "review", view["revision"])
        self.assertEqual(view["ready"], ["review"])
        view = self.h.approve(run)
        self.assertTrue(view["complete"])
        self.assertTrue(self.h.output(run, "publish").is_file())
        self.assertEqual(row(view, "review")["attempt"], 2)

    def complete(self, run):
        for node_id in (*CHAIN, "score"):
            self.h.finish(run, node_id)
        return self.h.approve(run)

    def test_a_changed_output_makes_it_and_its_descendants_stale(self):
        run, _ = self.h.start()
        self.assertTrue(self.complete(run)["complete"])
        score = self.h.output(run, "score")
        os.utime(score, ns=(score.stat().st_atime_ns, score.stat().st_mtime_ns + 10**9))
        self.assertEqual(self.h.engine.status(run)["stale"], [])

        self.h.write(run, "research", '{"claims": ["Line one.", "Line two."]}')
        view = self.h.engine.status(run)
        self.assertEqual(view["stale"], sorted({*CHAIN, "render", "assemble", "review", "publish"}))
        self.assertEqual(row(view, "research")["reason"], "research.json changed")
        self.assertEqual(statuses(view)["score"], "done")
        self.assertEqual(view["ready"], ["research"])
        self.assertFalse(view["complete"])

        for node_id in CHAIN:
            view = self.h.finish(run, node_id)
        self.assertEqual(row(view, "render")["attempt"], 2)
        self.assertEqual(view["ready"], ["review"])
        self.assertTrue(self.h.approve(run)["complete"])

    def test_a_dependent_waits_until_its_stale_dependency_is_recorded_again(self):
        run, _ = self.h.start()
        self.h.finish(run, "research")
        self.h.finish(run, "outline")
        self.h.write(run, "research", '{"claims": ["Line two."]}')
        view = self.h.finish(run, "research")
        self.assertEqual(statuses(view)["outline"], "ready")
        self.assertEqual(row(view, "outline")["reason"], "stale: research is no longer done")

    def test_an_uncertain_node_keeps_its_resources_until_retried(self):
        first, view = self.h.start("one")
        self.h.write(first, "score")
        view = self.h.engine.begin(first, "score", view["revision"])
        view = self.h.engine.fail(first, "score", view["revision"], "Render host stopped answering",
                                  uncertain=True)
        self.assertEqual(row(view, "score")["status"], "uncertain")
        self.assertEqual(row(view, "score")["holds"], ["gpu"])
        with self.assertRaisesRegex(ValueError, "score is uncertain"):
            self.h.engine.check(first, "score")
        self.assertEqual(self.h.engine.status(first), view)

        second, other = self.h.start("two")
        with self.assertRaisesRegex(ValueError, f"gpu is held by run {first} node score"):
            self.h.engine.begin(second, "score", other["revision"])
        view = self.h.engine.retry(first, "score", view["revision"])
        self.assertNotIn("holds", row(view, "score"))
        other = self.h.engine.begin(second, "score", other["revision"])
        self.assertEqual(row(other, "score")["holds"], ["gpu"])

    def test_a_known_failure_releases_its_resources(self):
        run, view = self.h.start()
        view = self.h.engine.begin(run, "score", view["revision"])
        view = self.h.engine.fail(run, "score", view["revision"], "No tempo in the brief")
        self.assertEqual(row(view, "score")["status"], "failed")
        self.assertNotIn("holds", row(view, "score"))

    def test_step_failures_and_retries(self):
        run, _ = self.h.start()
        self.h.raises["render"] = ValueError("layout has no frames")
        for node_id in CHAIN:
            view = self.h.finish(run, node_id)
        self.assertEqual(row(view, "render")["status"], "failed")
        self.assertEqual(row(view, "render")["reason"], "layout has no frames")
        self.assertNotIn("holds", row(view, "render"))

        self.h.raises["render"] = KeyError("frame")
        with self.assertLogs("cavi_pipeline.engine", "ERROR"):
            view = self.h.engine.retry(run, "render", view["revision"])
        self.assertEqual(row(view, "render")["status"], "uncertain")
        self.assertEqual(row(view, "render")["holds"], ["gpu"])

        del self.h.raises["render"]
        view = self.h.engine.retry(run, "render", view["revision"])
        self.assertEqual(row(view, "render")["status"], "done")
        self.assertEqual(row(view, "render")["attempt"], 3)
        self.assertEqual(statuses(view)["assemble"], "waiting")

    def test_a_new_engine_on_the_same_store_resumes_the_run(self):
        run, _ = self.h.start()
        before = self.h.finish(run, "research")
        self.h.reopen()
        after = self.h.engine.status(run)
        self.assertEqual(after["revision"], before["revision"])
        self.assertEqual(statuses(after)["research"], "done")
        self.assertEqual(statuses(self.h.finish(run, "outline"))["outline"], "done")

    def test_relative_sqlite_store_resumes_the_run_after_chdir(self):
        run, _ = self.h.start()
        before = self.h.finish(run, "research")
        self.h.engine.close()
        with chdir(self.h.root):
            store = SqliteStore(self.h.store.relative_to(self.h.root))
        self.addCleanup(store.close)
        self.h.engine = Engine(self.h.graphs, {
            "cites_sources": self.h.cites_sources, "render": self.h.render,
            "assemble": self.h.assemble, "publish": self.h.publish,
        }, store=store, runs=self.h.runs)
        after = self.h.engine.status(run)
        self.assertEqual(after["revision"], before["revision"])
        self.assertEqual(statuses(after)["research"], "done")
        self.assertEqual(statuses(self.h.finish(run, "outline"))["outline"], "done")

    def test_cancel_releases_resources_and_ends_the_run(self):
        run, view = self.h.start()
        with self.assertRaisesRegex(ValueError, f"Run {run} is already live"):
            self.h.engine.start("cut", "one")
        view = self.h.engine.begin(run, "score", view["revision"])
        view = self.h.engine.cancel(run, view["revision"], "Brief withdrawn")
        self.assertTrue(view["cancelled"])
        self.assertEqual(row(view, "score")["status"], "cancelled")
        self.assertNotIn("holds", row(view, "score"))
        with self.assertRaisesRegex(ValueError, "is cancelled"):
            self.h.engine.begin(run, "research", view["revision"])
        self.assertNotEqual(self.h.engine.start("cut", "one")["run"], run)

    def test_check_records_the_agent_nodes_whose_checks_pass(self):
        run, _ = self.h.start()
        self.h.write(run, "research")
        self.h.write(run, "outline")
        view = self.h.engine.check(run, "outline")
        self.assertEqual(statuses(view)["research"], "done")
        self.assertEqual(statuses(view)["outline"], "done")
        self.assertEqual(view["ready"], ["script", "score"])
        self.assertEqual(self.h.engine.check(run, "outline")["revision"], view["revision"])

        self.h.write(run, "research", '{"claims": []}')
        with self.assertRaisesRegex(ValueError, "needs at least one claim"):
            self.h.engine.check(run, "outline")
        view = self.h.engine.status(run)
        self.assertEqual(row(view, "research")["status"], "ready")
        self.assertEqual(row(view, "research")["reason"], "research.json needs at least one claim")
        self.assertEqual(row(view, "outline")["status"], "waiting")

    def test_require_settles_only_the_dependencies(self):
        run, _ = self.h.start()
        with self.assertRaisesRegex(ValueError, "output research.json does not exist"):
            self.h.engine.require(run, "outline")
        refused = self.h.engine.status(run)
        with self.assertRaisesRegex(ValueError, "output research.json does not exist"):
            self.h.engine.require(run, "outline")
        self.assertEqual(self.h.engine.status(run)["revision"], refused["revision"])
        self.h.write(run, "research")
        self.h.write(run, "outline")
        view = self.h.engine.require(run, "outline")
        self.assertEqual(statuses(view)["research"], "done")
        self.assertEqual(statuses(view)["outline"], "ready")

    def test_settled_agent_nodes_start_steps_and_leave_approvals_to_the_reviewer(self):
        run, _ = self.h.start()
        for node_id in (*CHAIN, "score"):
            self.h.write(run, node_id)
        self.h.engine.check(run, "layout")
        view = self.h.engine.check(run, "score")
        self.assertEqual(statuses(view)["assemble"], "done")
        self.assertEqual(self.h.output(run, "assemble").read_bytes(), b'frames:"layout""score"')
        with self.assertRaisesRegex(ValueError, "review is waiting; approval nodes are not"):
            self.h.engine.require(run, "publish")
        self.assertTrue(self.h.approve(run)["complete"])

    def test_check_preserves_a_running_attempt_with_outputs(self):
        run, view = self.h.start()
        self.h.write(run, "score")
        view = self.h.engine.begin(run, "score", view["revision"])
        other, other_view = self.h.start("two")
        with self.assertRaisesRegex(ValueError, "score is running"):
            self.h.engine.check(run, "score")
        self.assertEqual(self.h.engine.status(run), view)
        with self.assertRaisesRegex(ValueError, f"gpu is held by run {run} node score"):
            self.h.engine.begin(other, "score", other_view["revision"])

    def test_failed_revalidation_invalidates_completed_dependents_before_steps_run(self):
        run, _ = self.h.start()
        for node_id in CHAIN:
            self.h.finish(run, node_id)
        self.assertEqual(statuses(self.h.engine.status(run))["render"], "done")
        self.h.write(run, "score")
        policy = self.h.output(run, "research").with_name("policy.txt")
        policy.write_text("closed")

        def check_policy(run_dir):
            if (run_dir / "policy.txt").read_text() == "closed":
                raise ValueError("Research policy changed")

        self.h.engine.hooks["cites_sources"] = check_policy
        with self.assertRaisesRegex(ValueError, "Research policy changed"):
            self.h.engine.require(run, "review")
        self.assertFalse(self.h.output(run, "assemble").exists())
        view = self.h.engine.status(run)
        self.assertEqual(statuses(view)["score"], "done")
        for node_id in (*CHAIN[1:], "render", "assemble"):
            self.assertEqual(statuses(view)[node_id], "waiting", node_id)

    def test_check_succeeds_when_settling_an_agent_runs_the_requested_step(self):
        run, _ = self.h.start()
        for node_id in CHAIN:
            self.h.write(run, node_id)
        view = self.h.engine.check(run, "render")
        self.assertEqual(statuses(view)["render"], "done")
        self.assertEqual(self.h.output(run, "render").read_bytes(), b'frames:"layout"')

    def test_check_settles_an_agent_made_ready_by_a_step_in_the_same_call(self):
        titles = Node("titles", "agent", depends=("render",),
                      outputs=(("titles", "titles.json"),))
        nodes = {**self.h.graphs["cut"].nodes, "titles": titles}
        self.h.graphs["cut"] = Graph("cut", nodes)
        self.h.reopen()
        run, _ = self.h.start()
        for node_id in (*CHAIN, "titles"):
            self.h.write(run, node_id)
        view = self.h.engine.check(run, "titles")
        self.assertEqual(statuses(view)["render"], "done")
        self.assertEqual(statuses(view)["titles"], "done")

    def test_check_reconsiders_a_blocked_step_after_another_run_releases_its_resource(self):
        holder, view = self.h.start()
        view = self.h.engine.begin(holder, "score", view["revision"])
        run, _ = self.h.start("two")
        for node_id in CHAIN:
            blocked = self.h.finish(run, node_id)
        self.assertIn("blocked", row(blocked, "render"))
        with self.assertRaisesRegex(ValueError, "render is"):
            self.h.engine.check(run, "render")
        self.assertEqual(self.h.engine.status(run)["revision"], blocked["revision"])

        self.h.engine.cancel(holder, view["revision"], "Render cancelled")
        done = self.h.engine.check(run, "render")
        self.assertEqual(statuses(done)["render"], "done")
        self.assertEqual(row(done, "render")["attempt"], 1)

    def test_adopt_returns_the_live_run_of_a_directory(self):
        run, view = self.h.start()
        self.assertEqual(self.h.engine.adopt("cut", "one"), run)
        self.assertEqual(self.h.engine.adopt("cut", str(self.h.runs.resolve() / "one")), run)
        self.h.engine.cancel(run, view["revision"], "Brief withdrawn")
        fresh = self.h.engine.adopt("cut", "one")
        self.assertNotEqual(fresh, run)
        self.assertEqual(self.h.engine.status(fresh)["ready"], ["research", "score"])

    def test_live_run_reads_the_store_without_creating_it(self):
        run, view = self.h.start()
        one = str(self.h.runs.resolve() / "one")
        self.assertEqual(live_run(self.h.store, one)["run"], run)
        self.assertEqual(live_run(self.h.store, one + "/")["run"], run)
        with chdir(self.h.runs):
            self.assertEqual(live_run(self.h.store, "one")["run"], run)
        self.assertEqual(live_run(self.h.store, one, "cut")["graph"], "cut")
        self.assertIsNone(live_run(self.h.store, one, "score"))
        self.h.engine.cancel(run, view["revision"], "Brief withdrawn")
        self.assertIsNone(live_run(self.h.store, one))
        missing = self.h.store.with_name("missing.sqlite")
        self.assertIsNone(live_run(missing, one))
        self.assertFalse(missing.exists())

    def test_adopt_refuses_a_live_run_filed_under_another_project(self):
        self.h.engine.project("film")
        self.h.engine.project("promo")
        run, _ = self.h.start("film/one", project="film")
        flat, _ = self.h.start("two")
        self.assertEqual(self.h.engine.adopt("cut", "film/one", project="film"), run)
        self.assertEqual(self.h.engine.adopt("cut", "film/one"), run)
        with self.assertRaisesRegex(ValueError, f"Run {run} in film/one belongs to project film"):
            self.h.engine.adopt("cut", "film/one", project="promo")
        with self.assertRaisesRegex(ValueError, f"Run {flat} in two belongs to no project"):
            self.h.engine.adopt("cut", "two", project="film")
        (self.h.runs / "film" / "two").mkdir()
        fresh = self.h.engine.adopt("cut", "film/two", project="film")
        self.assertEqual(self.h.engine.status(fresh)["project"], "film")

    def test_a_project_run_carries_its_project_in_status_and_the_catalog(self):
        film = self.h.engine.project("film", "Film")
        self.assertEqual((film["id"], film["title"]), ("film", "Film"))
        self.assertEqual(self.h.engine.project("film", "Renamed"), film)
        self.assertEqual(self.h.engine.project("spare")["title"], "spare")
        run, view = self.h.start("film/one", project="film")
        flat, _ = self.h.start("two")
        self.assertEqual(view["project"], "film")
        self.assertEqual(live_run(self.h.store, view["run_dir"])["project"], "film")

        other = self.h.open()
        self.addCleanup(other.close)
        self.assertEqual(other.status(run)["project"], "film")
        catalog = other.catalog()
        self.assertEqual({item["run"]: item["project"] for item in catalog["runs"]},
                         {run: "film", flat: None})
        self.assertEqual(catalog["projects"], [{"id": "film", "title": "Film", "runs": 1},
                                               {"id": "spare", "title": "spare", "runs": 0}])
        self.assertEqual([item["run"] for item in other.catalog("film")["runs"]], [run])
        self.assertEqual(other.catalog("spare")["runs"], [])
        with self.assertRaisesRegex(ValueError, "Unknown project absent"):
            other.catalog("absent")

    def test_a_project_run_needs_a_known_project_and_a_folder_inside_it(self):
        for value in ("Film", "-film", "film/one", "film one", "a" * 65, "", "film\n"):
            with self.subTest(value), self.assertRaisesRegex(ValueError, "Project ids are"):
                self.h.engine.project(value)
        with self.assertRaisesRegex(ValueError, "Project ids are"):
            self.h.start("x_y/one", project="x_y")
        with self.assertRaisesRegex(ValueError, "Unknown project film; workflow_project"):
            self.h.start("film/one", project="film")
        self.h.engine.project("film")
        self.h.engine.project("promo")
        for name in ("film", "promo/one", "one"):
            with self.subTest(name), self.assertRaisesRegex(ValueError, "subfolder of film/"):
                self.h.start(name, project="film")
        self.assertEqual(self.h.engine.catalog()["runs"], [])

        run, view = self.h.start("one")
        self.assertIsNone(view["project"])
        self.assertEqual(view["run_dir"], str(self.h.runs.resolve() / "one"))
        listed = self.h.engine.catalog()["runs"]
        self.assertEqual([(item["run"], item["project"]) for item in listed], [(run, None)])

    def test_a_store_with_only_runs_tables_keeps_its_runs_and_takes_project_runs(self):
        self.h.store = self.h.root / "runs-only" / "pipeline.sqlite"
        self.h.store.parent.mkdir()
        existing = str(self.h.runs.resolve() / "existing")
        db = sqlite3.connect(self.h.store)
        db.executescript(RUNS_ONLY_SCHEMA)
        with db:
            db.execute("INSERT INTO runs VALUES (?, ?, ?, 'live', ?)",
                       ("cut-0", "cut", existing, 1.0))
        db.close()

        self.assertEqual(live_run(self.h.store, existing), {
            "run": "cut-0", "graph": "cut", "run_dir": existing, "state": "live",
            "created": 1.0, "project": None})
        self.h.reopen()
        self.assertEqual(self.h.engine.catalog()["runs"], [
            {"run": "cut-0", "graph": "cut", "run_dir": existing, "state": "live",
             "project": None}])
        self.h.engine.project("film")
        run, view = self.h.start("film/one", project="film")
        self.assertEqual(view["project"], "film")

        db = sqlite3.connect(self.h.store)
        with db:
            db.execute("INSERT INTO runs VALUES (?, ?, ?, 'live', ?)",
                       ("cut-1", "cut", str(self.h.runs.resolve() / "later"), 2.0))
        db.close()
        self.assertEqual({item["run"]: item["project"] for item in self.h.engine.catalog()["runs"]},
                         {"cut-0": None, "cut-1": None, run: "film"})

    def test_refuses_run_directories_outside_the_runs_workspace(self):
        for value in ("../outside", "/etc", "missing"):
            with self.subTest(value), self.assertRaises(ValueError):
                self.h.engine.start("cut", value)

    def test_refuses_graphs_whose_hooks_were_not_given(self):
        with self.assertRaisesRegex(ValueError, "not given: assemble, publish, render"):
            Engine(self.h.graphs, {"cites_sources": print}, store=self.h.root / "other.sqlite",
                   runs=self.h.runs)


if __name__ == "__main__":
    unittest.main()
