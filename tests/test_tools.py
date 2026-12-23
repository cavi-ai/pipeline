import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from cavi_mcp_core.server import Server
from mcp import Client

from cavi_pipeline import Engine, Graph, Node, mount, register

FIXTURES = Path(__file__).parent / "fixtures" / "graphs"


def noop(run_dir):
    return None


def render(run_dir):
    (run_dir / "frames.bin").write_bytes(b"frames")


def assemble(run_dir):
    (run_dir / "final.bin").write_bytes(b"final")


def publish(run_dir):
    (run_dir / "published.json").write_text('{"published": true}')


HOOKS = {"cites_sources": noop, "render": render, "assemble": assemble, "publish": publish}


async def session(server, calls):
    results = []
    async with Client(server) as client:
        listed = await client.list_tools()
        results.append(listed.tools)
        for name, arguments in calls:
            results.append(await client.call_tool(name, arguments))
    return results


def view(result):
    return json.loads(result.content[0].text)


class ToolTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = self.root = Path(directory.name)
        (root / "runs" / "one").mkdir(parents=True)
        (root / "runs" / "one" / "source.md").write_text("Line one.\n")
        self.server = Server("demo", version="1")
        self.engine = mount(self.server, graphs=FIXTURES, hooks=HOOKS,
                            store=root / "pipeline.sqlite", runs=root / "runs",
                            approve=lambda run, node, decision, reason: True)
        self.addCleanup(self.engine.close)

    def test_tools_drive_a_run_over_mcp(self):
        tools, listed, started = asyncio.run(session(self.server, [
            ("workflow_list", {}), ("workflow_start", {"graph": "cut", "run_dir": "one"})]))
        names = {tool.name: tool for tool in tools}
        self.assertEqual(set(names), {
            "workflow_list", "workflow_start", "workflow_status", "workflow_begin",
            "workflow_record", "workflow_fail", "workflow_retry", "workflow_approve",
            "workflow_escalate", "workflow_cancel", "workflow_project",
            "workflow_evidence"})
        self.assertTrue(names["workflow_status"].annotations.read_only_hint)
        self.assertTrue(names["workflow_evidence"].annotations.read_only_hint)
        self.assertTrue(names["workflow_cancel"].annotations.destructive_hint)
        self.assertEqual(view(listed)["graphs"][0]["id"], "cut")
        run = view(started)
        self.assertEqual(run["ready"], ["research", "score"])

        _, begun, refused, unknown = asyncio.run(session(self.server, [
            ("workflow_begin", {"run": run["run"], "node": "research",
                                "revision": run["revision"]}),
            ("workflow_record", {"run": run["run"], "node": "research",
                                 "revision": run["revision"]}),
            ("workflow_begin", {"run": run["run"], "node": "research", "revision": "x",
                                "extra": 1}),
        ]))
        self.assertFalse(begun.is_error)
        self.assertEqual(view(begun)["nodes"][0]["status"], "running")
        self.assertTrue(refused.is_error)
        self.assertIn("not the current revision", refused.content[0].text)
        self.assertTrue(unknown.is_error)
        status = names["workflow_status"]
        schema = status.output_schema or getattr(status, "outputSchema", None) or {}
        required = schema.get("required", []) if hasattr(schema, "get") else []
        self.assertIn("revision", required)
        self.assertIn("ready", required)
        self.assertIn("nodes", required)
        self.assertIn("complete", required)

    def test_mcp_records_research_and_finishes_the_cut_run(self):
        started = asyncio.run(session(self.server, [
            ("workflow_start", {"graph": "cut", "run_dir": "one"})]))[1]
        current = view(started)
        run_dir = Path(current["run_dir"])
        writes = {
            "research": '{"claims": ["Line one."]}',
            "outline": '"outline"',
            "script": '"script"',
            "picture": '"picture"',
            "layout": '"layout"',
            "score": "tone",
        }
        for node_id, content in writes.items():
            begun = asyncio.run(session(self.server, [
                ("workflow_begin", {"run": current["run"], "node": node_id,
                                    "revision": current["revision"]})]))[1]
            self.assertFalse(begun.is_error)
            current = view(begun)
            relative = self.engine.graphs["cut"].nodes[node_id].output_paths[0]
            (run_dir / relative).write_text(content)
            recorded = asyncio.run(session(self.server, [
                ("workflow_record", {"run": current["run"], "node": node_id,
                                     "revision": current["revision"]})]))[1]
            self.assertFalse(recorded.is_error, recorded.content[0].text)
            current = view(recorded)
        self.assertEqual(current["ready"], ["review"])
        approved = asyncio.run(session(self.server, [
            ("workflow_approve", {"run": current["run"], "node": "review",
                                  "revision": current["revision"], "decision": "approve"})]))[1]
        self.assertFalse(approved.is_error, approved.content[0].text)
        self.assertTrue(view(approved)["complete"])

    def test_workflow_evidence_returns_research_sha256_after_record(self):
        started = asyncio.run(session(self.server, [
            ("workflow_start", {"graph": "cut", "run_dir": "one"})]))[1]
        current = view(started)
        begun = asyncio.run(session(self.server, [
            ("workflow_begin", {"run": current["run"], "node": "research",
                                "revision": current["revision"]})]))[1]
        current = view(begun)
        notes = Path(current["run_dir"]) / "research.json"
        notes.write_text('{"claims": ["Line one."]}')
        recorded = asyncio.run(session(self.server, [
            ("workflow_record", {"run": current["run"], "node": "research",
                                 "revision": current["revision"]})]))[1]
        self.assertFalse(recorded.is_error, recorded.content[0].text)
        evidence = asyncio.run(session(self.server, [
            ("workflow_evidence", {"run": current["run"]})]))[1]
        self.assertFalse(evidence.is_error, evidence.content[0].text)
        payload = view(evidence)
        digest = payload["nodes"]["research"]["files"]["research.json"]["sha256"]
        self.assertEqual(digest, self.engine.evidence(current["run"])["nodes"]["research"]
                         ["files"]["research.json"]["sha256"])
        self.assertEqual(len(digest), 64)

    def test_unconfirmed_approve_leaves_review_ready(self):
        server = Server("plain", version="1")
        engine = mount(server, graphs=FIXTURES, hooks=HOOKS,
                       store=self.root / "plain.sqlite", runs=self.root / "runs")
        self.addCleanup(engine.close)
        started = asyncio.run(session(server, [
            ("workflow_start", {"graph": "cut", "run_dir": "one"})]))[1]
        view_run = view(started)
        run_dir = Path(view_run["run_dir"])
        writes = {
            "research": '{"claims": ["Line one."]}',
            "outline": '"outline"',
            "script": '"script"',
            "picture": '"picture"',
            "layout": '"layout"',
            "score": "tone",
        }
        for node_id, content in writes.items():
            begun = asyncio.run(session(server, [
                ("workflow_begin", {"run": view_run["run"], "node": node_id,
                                    "revision": view_run["revision"]})]))[1]
            view_run = view(begun)
            relative = engine.graphs["cut"].nodes[node_id].output_paths[0]
            (run_dir / relative).write_text(content)
            recorded = asyncio.run(session(server, [
                ("workflow_record", {"run": view_run["run"], "node": node_id,
                                     "revision": view_run["revision"]})]))[1]
            self.assertFalse(recorded.is_error, recorded.content[0].text)
            view_run = view(recorded)
        self.assertEqual(view_run["ready"], ["review"])
        refused = asyncio.run(session(server, [
            ("workflow_approve", {"run": view_run["run"], "node": "review",
                                  "revision": view_run["revision"], "decision": "approve"})]))[1]
        self.assertTrue(refused.is_error)
        self.assertIn("approve callback", refused.content[0].text)
        status = asyncio.run(session(server, [
            ("workflow_status", {"run": view_run["run"]})]))[1]
        self.assertEqual(view(status)["ready"], ["review"])

    def test_approval_requires_an_explicit_true_from_the_callback(self):
        graph = Graph("review", {"review": Node("review", "approval")})
        engine = Engine({graph.id: graph}, {}, store=self.root / "approval.sqlite",
                        runs=self.root / "runs")
        self.addCleanup(engine.close)
        current = engine.start("review", "one")
        request = {"run": current["run"], "node": "review", "revision": current["revision"],
                   "decision": "approve"}
        confirmed = False
        calls = []

        async def confirm(run, node, decision, reason):
            calls.append((run, node, decision, reason))
            return confirmed

        server = Server("async-approval", version="1")
        register(server, lambda: engine, approve=confirm)
        truthy = Server("truthy-approval", version="1")
        register(truthy, lambda: engine, approve=lambda *_: "yes")

        for app in (server, truthy):
            refused = asyncio.run(session(app, [("workflow_approve", request)]))[1]
            self.assertTrue(refused.is_error)
            self.assertIn("A person has not confirmed", refused.content[0].text)
            self.assertEqual(engine.status(current["run"])["revision"], current["revision"])

        confirmed = True
        approved = asyncio.run(session(server, [("workflow_approve", request)]))[1]
        self.assertFalse(approved.is_error, approved.content[0].text)
        self.assertTrue(view(approved)["complete"])
        self.assertEqual(calls, [(current["run"], "review", "approve", None)] * 2)

    def test_workflow_list_pages_runs(self):
        for name in ("two", "three"):
            (self.root / "runs" / name).mkdir()
            (self.root / "runs" / name / "source.md").write_text("Line one.\n")
        asyncio.run(session(self.server, [
            ("workflow_start", {"graph": "cut", "run_dir": "one"}),
            ("workflow_start", {"graph": "cut", "run_dir": "two"}),
            ("workflow_start", {"graph": "cut", "run_dir": "three"}),
        ]))
        first = asyncio.run(session(self.server, [
            ("workflow_list", {"limit": 2})]))[1]
        page = view(first)
        self.assertEqual(len(page["runs"]), 2)
        self.assertIn("next_cursor", page)
        second = asyncio.run(session(self.server, [
            ("workflow_list", {"limit": 2, "cursor": page["next_cursor"]})]))[1]
        rest = view(second)
        self.assertEqual(len(rest["runs"]), 1)
        self.assertNotIn(rest["runs"][0]["run"], {item["run"] for item in page["runs"]})

    def test_tools_file_a_run_under_a_project_and_list_by_it(self):
        (self.root / "runs" / "film" / "one").mkdir(parents=True)
        _, created, flat, started, listed = asyncio.run(session(self.server, [
            ("workflow_project", {"id": "film", "title": "Film"}),
            ("workflow_start", {"graph": "cut", "run_dir": "one"}),
            ("workflow_start", {"graph": "cut", "run_dir": "film/one", "project": "film"}),
            ("workflow_list", {"project": "film"}),
        ]))
        self.assertEqual((view(created)["id"], view(created)["title"]), ("film", "Film"))
        self.assertIsNone(view(flat)["project"])
        self.assertEqual(view(started)["project"], "film")
        listed = view(listed)
        self.assertEqual([item["run"] for item in listed["runs"]], [view(started)["run"]])
        self.assertEqual(listed["projects"], [{"id": "film", "title": "Film", "runs": 1}])

    def test_every_tool_argument_has_a_description(self):
        listed = asyncio.run(session(self.server, []))[0]
        missing = [(tool.name, name) for tool in listed
                   for name, schema in tool.input_schema.get("properties", {}).items()
                   if not schema.get("description")]
        self.assertEqual(missing, [])
        start = next(tool for tool in listed if tool.name == "workflow_start")
        description = start.input_schema["properties"]["run_dir"]["description"]
        self.assertIn("new directory in a shared workspace", description)
        self.assertIn("existing directory otherwise", description)

    def test_register_asks_for_the_engine_on_each_call(self):
        server = Server("later", version="1")

        def engine():
            raise ValueError("Configure the runs workspace first")

        register(server, engine)
        tools, refused = asyncio.run(session(server, [("workflow_list", {})]))
        self.assertIn("workflow_status", {tool.name for tool in tools})
        self.assertTrue(refused.is_error)
        self.assertIn("Configure the runs workspace first", refused.content[0].text)

    def test_cancel_holds_a_dispatched_worker_until_server_confirms_it_stopped(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        runs = root / "runs"
        runs.mkdir()
        engine = Engine({}, {}, store=root / "state" / "pipeline.sqlite", runs=runs, shared=True)
        self.addCleanup(engine.close)
        server = Server("dispatch", version="1")
        register(server, lambda: engine)
        document = {"version": 1, "id": "render", "nodes": [
            {"id": "render", "kind": "worker", "outputs": {"asset": "render.json"}}]}
        active = engine.start(None, "first", document=document)
        waiting = engine.start(None, "second", document=document)
        active = engine.begin(active["run"], "render", active["revision"], dispatch=True)

        _, cancelled = asyncio.run(session(server, [("workflow_cancel", {
            "run": active["run"], "revision": active["revision"], "reason": "Brief withdrawn",
        })]))
        self.assertFalse(cancelled.is_error)
        cancelled = view(cancelled)
        self.assertTrue(cancelled["cancelled"])
        self.assertEqual(cancelled["nodes"][0]["status"], "uncertain")
        self.assertEqual(cancelled["nodes"][0]["holds"], ["output:render.json"])
        with self.assertRaisesRegex(ValueError, "held by run"):
            engine.begin(waiting["run"], "render", waiting["revision"], dispatch=True)

        engine.fail(active["run"], "render", cancelled["revision"], "Worker exited", dispatch=True)
        waiting = engine.begin(waiting["run"], "render", waiting["revision"], dispatch=True)
        self.assertEqual(waiting["nodes"][0]["status"], "running")


if __name__ == "__main__":
    unittest.main()
