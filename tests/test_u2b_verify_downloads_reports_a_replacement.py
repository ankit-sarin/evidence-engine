"""U2B (R921(c); INT-j12-8, finding F5): verify_downloads reports a replaced PDF on every run and leaves the paper's quality
check as it is.

D1 to D4 are the contract lines of the 12ax-U2B brief. verify_downloads writes no hash, so a check it cleared would be cleared
again on every later run until the new file is parsed. The database and folder of each case are made under tmp_path."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from tests.test_u2_verify_downloads_replaced_pdf import (
    A, B, CONFIRMED, FLAGGED, REVIEW, _fields, _paper, _run, _sha,
)

ROOT = Path(__file__).resolve().parent.parent
PERSONS = ("HUMAN_CONFIRMED", "en", "full_manuscript", 0.8)


def _replaced(root, fields):
    """A paper whose parsed row is for bytes A and whose recorded file holds bytes B. Returns its id, folder and file name."""
    pid, folder = _paper(root, fields=fields, rows=[_sha(A)])
    name = f"{pid}_Chen_2021.pdf"
    (folder / name).write_bytes(B)
    return pid, folder, name


def test_n1_a_replaced_pdf_leaves_a_persons_confirmation(tmp_path):
    """N1 (D1; R921(c)): the four fields of a paper at HUMAN_CONFIRMED are as before."""
    pid, folder, _ = _replaced(tmp_path, PERSONS)
    _run(tmp_path, folder)
    assert _fields(tmp_path, pid) == PERSONS


def test_n2_a_replaced_pdf_leaves_the_models_check(tmp_path):
    """N2 (D1; R921(c)): the same at AI_CHECKED, with the three AI fields set."""
    pid, folder, _ = _replaced(tmp_path, FLAGGED)
    _run(tmp_path, folder)
    assert _fields(tmp_path, pid) == FLAGGED


def test_n3_every_run_reports_the_replacement_and_leaves_the_check(tmp_path):
    """N3 (D1; R921(c), "listed on every run, its status left as it is"): two runs, one after the other."""
    pid, folder, name = _replaced(tmp_path, PERSONS)
    for _ in range(2):
        out = _run(tmp_path, folder)
        assert _fields(tmp_path, pid) == PERSONS
        assert [entry[0] for entry in out["replaced_files"]] == [name]


def test_n4_an_entry_is_the_file_the_paper_and_its_status(tmp_path):
    """N4 (D2; R921(c)): three elements; the status of a paper that has none is None."""
    pid, folder, name = _replaced(tmp_path / "checked", CONFIRMED)
    assert _run(tmp_path / "checked", folder)["replaced_files"] == [(name, pid, "HUMAN_CONFIRMED")]
    pid, folder, name = _replaced(tmp_path / "not checked", (None, None, None, None))
    assert _run(tmp_path / "not checked", folder)["replaced_files"] == [(name, pid, None)]


@pytest.mark.parametrize("dry_run", [False, True], ids=["a run", "a dry run"])
def test_n5_the_report_says_the_status_is_left_as_it_is(tmp_path, capsys, dry_run):
    """N5 (D3; R921(c)): the printed line, the same in a dry run, for a paper with a check and for one without."""
    pid, folder, name = _replaced(tmp_path / "checked", CONFIRMED)
    _run(tmp_path / "checked", folder, dry_run=dry_run)
    printed = capsys.readouterr().out
    (line,) = [x for x in printed.splitlines() if x.startswith(f"    {name} (paper_id={pid}): ")]
    assert "matches no stored hash" in line and "HUMAN_CONFIRMED" in line
    assert "was made of the file it replaced" in line and line.endswith("is left as it is")
    assert "REPLACED (1):" in printed and "cleared" not in printed

    pid, folder, name = _replaced(tmp_path / "not checked", (None, None, None, None))
    _run(tmp_path / "not checked", folder, dry_run=dry_run)
    printed = capsys.readouterr().out
    (line,) = [x for x in printed.splitlines() if x.startswith(f"    {name} (paper_id={pid}): ")]
    assert "matches no stored hash" in line and line.endswith("the paper has no quality check")
    assert "cleared" not in printed


def test_n6_a_run_does_not_load_the_parser_module(tmp_path):
    """N6 (D4; R921(c)): in a fresh interpreter, a run that hashes a replaced PDF ends without engine.parsers.pdf_parser."""
    _, folder, name = _replaced(tmp_path, CONFIRMED)
    program = (
        "import json, sys\n"
        "from engine.acquisition.verify_downloads import verify_downloads\n"
        "out = verify_downloads(sys.argv[1], pdf_dir=sys.argv[2], data_root=sys.argv[3])\n"
        "parsers = sorted(m for m in sys.modules if m.startswith('engine.parsers'))\n"
        "print(json.dumps([[e[0] for e in out['replaced_files']], parsers]))\n"
    )
    env = {k: v for k, v in os.environ.items() if k not in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")}
    done = subprocess.run([sys.executable, "-B", "-c", program, REVIEW, str(folder), str(tmp_path)],
                          cwd=ROOT, env=env, capture_output=True, text=True, timeout=300)
    assert done.returncode == 0, done.stderr[-2000:]
    replaced, parsers = json.loads(done.stdout.splitlines()[-1])
    assert replaced == [name]
    assert "engine.parsers.pdf_parser" not in parsers
