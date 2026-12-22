"""How often two test files copy the live database (INT-p12-1).

`test_codebook_staleness.py` and `test_codebook_provenance.py` run migrations on
a copy of the live review.db. Made in a fixture of the default scope, the copy
was made again for every test: six of about 134 MB each per run. Read from the
two files' syntax trees; nothing is copied or opened here.
"""

import ast
from pathlib import Path

import pytest

TESTS = Path(__file__).resolve().parent
FILES = ("test_codebook_staleness.py", "test_codebook_provenance.py")
COPIERS = {"copy", "copy2", "copyfile", "copyfileobj", "backup", "auto_backup"}


def _fixture_scope(func: ast.FunctionDef) -> str | None:
    """The scope of a pytest fixture, or None if the function is not one."""
    for decorator in func.decorator_list:
        call = decorator if isinstance(decorator, ast.Call) else None
        if ast.unparse(call.func if call else decorator) not in ("pytest.fixture", "fixture"):
            continue
        for keyword in call.keywords if call else ():
            if keyword.arg == "scope":
                return ast.literal_eval(keyword.value)
        return "function"
    return None


def _live_copies(path: Path) -> list[tuple[str, str | None]]:
    """(function, fixture scope) of each call that copies LIVE_DB whole."""
    out = []
    for func in ast.parse(path.read_text(encoding="utf-8")).body:
        if not isinstance(func, ast.FunctionDef):
            continue
        for node in ast.walk(func):
            if (isinstance(node, ast.Call)
                    and ast.unparse(node.func).split(".")[-1] in COPIERS
                    and any(isinstance(n, ast.Name) and n.id == "LIVE_DB"
                            for a in node.args for n in ast.walk(a))):
                out.append((func.name, _fixture_scope(func)))
    return out


@pytest.mark.parametrize("name", FILES)
def test_the_live_database_is_copied_at_most_once_per_run(name):
    copies = _live_copies(TESTS / name)
    per_test = [c for c in copies if c[1] not in ("module", "package", "session")]
    assert per_test == [], f"{name}: copied again for each test by {per_test}"
    assert len(copies) <= 1, f"{name}: {copies}"
