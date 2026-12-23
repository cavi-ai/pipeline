"""Reference pipeline server that mounts the cut graph over stdio."""

import json
from pathlib import Path

from cavi_mcp_core.server import Server

from cavi_pipeline import mount

ROOT = Path(__file__).resolve().parent


def read_claims(run_dir: Path) -> list[str]:
    notes = json.loads((run_dir / "research.json").read_text(encoding="utf-8"))
    claims = notes.get("claims") if isinstance(notes, dict) else None
    if not isinstance(claims, list) or not claims or not all(
        isinstance(claim, str) and claim.strip() for claim in claims
    ):
        raise ValueError("research.json needs a nonempty list of claims")
    return claims


def write_report(run_dir: Path) -> None:
    report = "\n".join(read_claims(run_dir)) + "\n"
    (run_dir / "report.txt").write_text(report, encoding="utf-8")


def confirm_approval(run, node, decision, reason) -> bool:
    # Return True only after a person confirms this decision in the host.
    return False


def build():
    """Create the example server and the engine behind it."""
    runs = ROOT / "runs"
    runs.mkdir(exist_ok=True)
    (runs / "demo").mkdir(exist_ok=True)
    source = runs / "demo" / "source.md"
    if not source.exists():
        source.write_text("The demo has one source.\n", encoding="utf-8")
    server = Server("cavi-pipeline-example", version="1")
    engine = mount(
        server,
        graphs=ROOT / "graphs",
        hooks={"read_claims": read_claims, "write_report": write_report},
        store=ROOT / "pipeline.sqlite",
        runs=runs,
        approve=confirm_approval,
    )
    return server, engine


if __name__ == "__main__":
    server, _engine = build()
    server.run(transport="stdio")
