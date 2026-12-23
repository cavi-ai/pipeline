import asyncio
import importlib.util
import tempfile
import unittest
from pathlib import Path

from mcp import Client

EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "server.py"


def load_example():
    spec = importlib.util.spec_from_file_location("pipeline_example_server", EXAMPLE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class ExampleServerTests(unittest.TestCase):
    def test_mounting_the_example_lists_workflow_start(self):
        example = load_example()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        example.ROOT = root
        (root / "graphs").mkdir()
        (root / "graphs" / "cut.json").write_text(
            (EXAMPLE.parent / "graphs" / "cut.json").read_text(encoding="utf-8"),
            encoding="utf-8")
        server, engine = example.build()
        self.addCleanup(engine.close)

        async def names():
            async with Client(server) as client:
                listed = await client.list_tools()
                return {tool.name for tool in listed.tools}

        self.assertIn("workflow_start", asyncio.run(names()))
