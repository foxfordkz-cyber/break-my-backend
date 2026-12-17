"""Every row of docs/FAULTS.md must link to a test that exists."""

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LINK = re.compile(r"\[`(test_\w+)`\]\(\.\./tests/(test_\w+\.py)\)")


def test_every_fault_row_links_to_a_real_test() -> None:
    rows = [
        line for line in (ROOT / "docs/FAULTS.md").read_text().splitlines() if line.startswith("| ")
    ]
    body = rows[2:]  # header and separator
    assert body
    for row in body:
        links = LINK.findall(row)
        assert links, f"row without a test link: {row}"
        for name, file in links:
            tree = ast.parse((ROOT / "tests" / file).read_text())
            names = {
                n.name
                for n in ast.walk(tree)
                if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef)
            }
            assert name in names, f"{file} has no {name}"
