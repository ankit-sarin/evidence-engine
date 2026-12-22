"""docs/architecture/modules.md against the tree (INT-m12-5).

The document is written by hand, so a script added or retired without an edit
there leaves it wrong. Two things are checked: every file under scripts/ has an
entry, and every entry not marked retired names a file that exists. An entry is
a table row whose first cell names a file, or a `###` heading that does. Its
name is read relative to the directory its `##` section is titled with.

That engine/, analysis/ and tests/ are covered only in part is not checked: the
document says so itself.
"""

import re
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
DOC = REPO / "docs" / "architecture" / "modules.md"

SECTION = re.compile(r"^## (\S+/) ")
FILE_NAME = re.compile(r"`([\w./-]+\.(?:py|sh))`")
RETIRED = re.compile(r"\*\*retired\b|— retired with", re.IGNORECASE)


def _entries() -> list[tuple[int, str, bool]]:
    """(line number, path from the repository root, marked retired)."""
    out, section = [], None
    for number, line in enumerate(DOC.read_text(encoding="utf-8").splitlines(), 1):
        if line.startswith("## "):
            match = SECTION.match(line)
            section = match.group(1) if match else None
            continue
        if line.startswith("| "):
            name = FILE_NAME.search(line.split("|")[1])
        elif line.startswith("### "):
            name = FILE_NAME.search(line)
        else:
            continue
        if name:
            assert section, f"line {number}: an entry outside a directory's section"
            out.append((number, section + name.group(1), bool(RETIRED.search(line))))
    return out


def test_every_script_has_an_entry():
    scripts = {str(p.relative_to(REPO)) for p in (REPO / "scripts").rglob("*")
               if p.is_file() and "__pycache__" not in p.parts}
    assert scripts, "no file under scripts/: the test is looking in the wrong place"
    listed = {path for _, path, retired in _entries() if not retired}
    missing = sorted(scripts - listed)
    assert missing == [], missing


def test_every_entry_not_marked_retired_names_a_file_that_exists():
    entries = _entries()
    assert entries, "no entry read: the document's form has changed"
    gone = [(number, path) for number, path, retired in entries
            if not retired and not (REPO / path).is_file()]
    assert gone == [], gone
