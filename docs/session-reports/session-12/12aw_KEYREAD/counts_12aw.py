"""12aw-KEYREAD 2e: counts only. The live database is opened once, read-only (URI mode=ro); no value of a row is printed. The PDF directory is
listed, no file opened; no engine module is imported. The rules of canonical_filename and _match_file_to_paper are restated here from their text at HEAD.
usage: counts_12aw.py <review dir>"""
import collections, json, os, re, sqlite3, sys, unicodedata
from pathlib import Path
rd = Path(sys.argv[1]); pdfs = rd / "pdfs"
c = sqlite3.connect(f"file:{rd / 'review.db'}?mode=ro", uri=True)
P = c.execute("SELECT id, ee_identifier, authors, year, status, pdf_quality_check_status FROM papers").fetchall()
A = c.execute("SELECT paper_id, pdf_path FROM full_text_assets").fetchall()
H = c.execute("SELECT COUNT(*) FROM human_extractions").fetchone()[0] if c.execute("SELECT 1 FROM sqlite_master WHERE name='human_extractions'").fetchone() else None
c.close()
say = lambda k, v: print(f"{k}: {v}")
say("papers", len(P)); say("papers with ee_identifier NULL", sum(r[1] is None for r in P)); ee = [r[1] for r in P if r[1] is not None]
say("distinct ee_identifier that are not NULL", len(set(ee)))
own = lambda i: f"EE-{i:03d}"
say('ee_identifier is "EE-" and the paper\'s own id, zero-padded to three', sum(r[1] == own(r[0]) for r in P)); say("not NULL and not that", sum(r[1] is not None and r[1] != own(r[0]) for r in P))
other = {own(r[0]) for r in P}; say("not NULL, not its own, and equal to EE-{id} of another paper", sum(r[1] is not None and r[1] != own(r[0]) and r[1] in other for r in P))
say("largest id has more than three digits", max(r[0] for r in P) > 999); say("papers whose id is 1000 or more", sum(r[0] > 999 for r in P))
say("full_text_assets rows", len(A)); n = collections.Counter(a[0] for a in A); say("papers with a row", len(n)); say("papers with more than one row", sum(v > 1 for v in n.values()))
say("rows whose pdf_path is empty", sum(not a[1] for a in A)); say("rows whose pdf_path is not on disk", sum(bool(a[1]) and not os.path.exists(a[1]) for a in A))
say("distinct pdf_path held by rows of two or more papers", sum(len(v) > 1 for v in [{x[0] for x in A if x[1] == p} for p in {a[1] for a in A if a[1] and collections.Counter(b[1] for b in A)[a[1]] > 1}]))
q = collections.Counter(r[5] for r in P); say("papers by pdf_quality_check_status", ", ".join(f"{k} {v}" for k, v in sorted(q.items(), key=str))); say("papers at HUMAN_CONFIRMED", q["HUMAN_CONFIRMED"])
say("human_extractions rows", "the table does not exist" if H is None else H)
# canonical_filename, restated
def clean(name):
    if not name: return "Unknown"
    a = "".join(ch for ch in unicodedata.normalize("NFKD", name) if not unicodedata.combining(ch))
    parts = re.sub(r"\s+", " ", re.sub(r"[^a-zA-Z0-9\- ]", "", a)).strip().split()
    if not parts: return "Unknown"
    return parts[0] if len(parts) > 1 and len(parts[-1]) <= 2 else parts[-1]
def last(j):
    try: v = json.loads(j) if j else None
    except json.JSONDecodeError: return "Unknown"
    return clean(v[0]) if isinstance(v, list) and v and v[0] else "Unknown"
def names(rows): return collections.Counter(f"{r[1] or 'EE-000'}_{last(r[2])}_{r[3] if r[3] else 'XXXX'}.pdf" for r in rows)
for label, rows in (("all papers", P), ("the papers verify_downloads selects", [r for r in P if r[4] not in ("ABSTRACT_SCREENED_OUT", "REJECTED")])):
    n = names(rows); d = {k: v for k, v in n.items() if v > 1}
    say(f"{label}: papers", len(rows)); say(f"{label}: with ee_identifier NULL", sum(r[1] is None for r in rows))
    say(f"{label}: canonical names two or more papers would share", len(d)); say(f"{label}: papers under such a name", sum(d.values())); say(f"{label}: of those names, beginning EE-000", sum(k.startswith("EE-000_") for k in d))
def form(f):
    s = Path(f).stem
    if s.isdigit(): return "1 a bare number"
    if re.fullmatch(r"EE-\d+", s): return "2 EE- and digits alone"
    if re.fullmatch(r"EE-000_[A-Za-z0-9-]+_(\d+|XXXX)", s): return "3 canonical, EE-000"
    if re.fullmatch(r"EE-\d+_[A-Za-z0-9-]+_(\d+|XXXX)", s): return "4 canonical, another EE-"
    if re.match(r"EE-\d+", s): return "5 EE- and digits, any other text after"
    return "6 any other name"
sel = {r[0] for r in P if r[4] not in ("ABSTRACT_SCREENED_OUT", "REJECTED")}; ix = {r[1]: r[0] for r in P if r[1] and r[0] in sel}; ids = {r[0] for r in P}
for d in (pdfs, rd / "concordance_pdfs"):
    ls = [e for e in os.listdir(d)] if d.is_dir() else []; f = [e for e in ls if e.endswith(".pdf")]
    say(f"{d.name}/: entries", len(ls)); say(f"{d.name}/: names ending .pdf", len(f)); t = collections.Counter(map(form, f))
    for k in ("1 a bare number", "2 EE- and digits alone", "3 canonical, EE-000", "4 canonical, another EE-", "5 EE- and digits, any other text after", "6 any other name"): say(f"{d.name}/: form {k}", t[k])
    if d == pdfs:
        bare = [int(Path(e).stem) for e in f if Path(e).stem.isdigit()]; say("pdfs/: bare numbers that are an id verify_downloads selects", sum(b in sel for b in bare)); say("pdfs/: bare numbers that are the id of any paper", sum(b in ids for b in bare))
        eem = [re.match(r"EE-\d+", Path(e).stem).group(0) for e in f if re.match(r"EE-\d+", Path(e).stem)]; say("pdfs/: EE- names that verify_downloads would match", sum(e in ix for e in eem)); say("pdfs/: EE- names whose number is also papers.id of ANOTHER paper than the match", sum(e in ix and ix[e] != int(e[3:]) and int(e[3:]) in ids for e in eem))
