"""12ax-U2READ 2c (T5): counts only. The live database is opened once, read-only (URI mode=ro); no title, path or hash value is printed. A file that
an asset row's pdf_path or a paper's pdf_local_path names is opened read-only and hashed only where it resolves to a place under the review's own
directory; one elsewhere is counted and not opened. No engine module is imported. Rules restated from HEAD:
  the hash: engine/parsers/pdf_parser.py compute_pdf_hash, SHA-256 of the file's bytes, a hex digest;
  the selection: engine/acquisition/verify_downloads.py verify_downloads, "WHERE status NOT IN ('ABSTRACT_SCREENED_OUT', 'REJECTED')";
  a path is taken as stored, a relative one from the repository root (the working directory the engine's commands run in);
  verify_hashes' choice: its own SELECT, first row met for a paper, then "row["fta_pdf_path"] or row["pdf_local_path"]".
  the names: verify_downloads.py canonical_filename "{papers.id}_{Author}_{Year}.pdf" and _legacy_filename "{ee_identifier}_{Author}_{Year}.pdf", with
  _clean_author_name and _first_author_last_name; and "if path.name in (canon, legacy):", else the file is renamed to canon; the text written is
  str(pdf_dir / name), pdf_dir being DATA_ROOT / review / "pdfs" and DATA_ROOT the repository root's data/, an absolute path.
"Newest row" is the paper's row with the largest id. "On disk" is a regular file at the path.
usage, from the repository root: counts_12ax.py <review dir>"""
import collections, hashlib, json, os, re, sqlite3, sys, unicodedata
from pathlib import Path
rd = Path(sys.argv[1]); root = os.path.realpath(rd); textroots = (str(rd).rstrip("/") + "/", os.path.abspath(rd) + "/")
c = sqlite3.connect(f"file:{rd / 'review.db'}?mode=ro", uri=True)
PC = ("id", "status", "pdf_quality_check_status", "pdf_local_path", "pdf_content_hash", "download_status", "ee_identifier", "authors", "year")
P = {r[0]: dict(zip(PC, r)) for r in c.execute(f"SELECT {', '.join(PC)} FROM papers")}
AC = ("id", "paper_id", "pdf_path", "pdf_hash", "parsed_text_path", "parsed_text_version", "parsed_at")
A = [dict(zip(AC, r)) for r in c.execute(f"SELECT {', '.join(AC)} FROM full_text_assets ORDER BY id")]
T = c.execute("SELECT paper_id, pdf_hash, accepted FROM parse_attempts").fetchall()
V = c.execute("""SELECT p.id, p.pdf_content_hash, p.pdf_local_path,
                  fta.pdf_path AS fta_pdf_path, fta.id
           FROM papers p
           LEFT JOIN full_text_assets fta ON fta.paper_id = p.id
           WHERE p.pdf_content_hash IS NOT NULL
           ORDER BY p.id""").fetchall()
schema = {n: [r[1] for r in c.execute(f'PRAGMA table_info("{n}")')] for (n,) in c.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")}
c.close()
def say(k, v): print(f"{k}: {v}")
def head(t): print(f"\n## {t}")
def count(k, xs, f): say(k, sum(bool(f(x)) for x in xs))
_h, outside = {}, set()
def disk(p): return bool(p) and os.path.isfile(p)
def fh(p):
    """the file's SHA-256, or None: no file, or a file outside the review's directory (counted, not opened)"""
    if not disk(p): return None
    r = os.path.realpath(p)
    if not r.startswith(root + os.sep): outside.add(r); return None
    if r not in _h:
        h = hashlib.sha256()
        with open(r, "rb") as f:
            for b in iter(lambda: f.read(1 << 20), b""): h.update(b)
        _h[r] = h.hexdigest()
    return _h[r]
R = collections.defaultdict(list)
for a in A: R[a["paper_id"]].append(a)
new = {p: v[-1] for p, v in R.items()}; multi = {p: v for p, v in R.items() if len(v) > 1}
hs = lambda v: {a["pdf_hash"] for a in v if a["pdf_hash"]}

head("(i) asset rows")
say("full_text_assets rows", len(A)); count("rows with pdf_hash NULL", A, lambda a: a["pdf_hash"] is None); count("rows with pdf_hash not NULL", A, lambda a: a["pdf_hash"] is not None)
count("rows with pdf_hash an empty string", A, lambda a: a["pdf_hash"] == "")
count("rows with pdf_path NULL or empty", A, lambda a: not a["pdf_path"]); count("rows with parsed_text_path NULL", A, lambda a: a["parsed_text_path"] is None); count("rows with parsed_text_path not NULL", A, lambda a: a["parsed_text_path"] is not None)
say("papers with a row", len(R)); n = collections.Counter(min(len(v), 3) for v in R.values())
say("papers with one row", n[1]); say("papers with two rows", n[2]); say("papers with three or more rows", n[3]); count("papers whose newest row by id is not their newest by parsed_text_version", R.values(), lambda v: v[-1]["parsed_text_version"] != max(a["parsed_text_version"] for a in v))

head("(ii) papers with more than one row")
say("papers with more than one row", len(multi)); count("their rows hold one distinct pdf_path", multi.values(), lambda v: len({a["pdf_path"] for a in v}) == 1); count("their rows hold more than one distinct pdf_path", multi.values(), lambda v: len({a["pdf_path"] for a in v}) > 1)
count("their non-NULL hashes are of one value", multi.values(), lambda v: len(hs(v)) == 1); count("their non-NULL hashes are of more than one value", multi.values(), lambda v: len(hs(v)) > 1); count("their hashes are all NULL", multi.values(), lambda v: not hs(v))
count("one hash value, held by every row", multi.values(), lambda v: len(hs(v)) == 1 and all(a["pdf_hash"] for a in v)); count("one hash value, and at least one row with a NULL hash", multi.values(), lambda v: len(hs(v)) == 1 and not all(a["pdf_hash"] for a in v))
count("more than one distinct pdf_path and one hash value", multi.values(), lambda v: len({a["pdf_path"] for a in v}) > 1 and len(hs(v)) == 1)

head("(iii) rows whose pdf_path names a file that is not on disk")
G = [a for a in A if a["pdf_path"] and not disk(a["pdf_path"])]; say("rows", len(G)); say("papers they belong to", len({a["paper_id"] for a in G}))
count("their paper's newest row by id", G, lambda a: new[a["paper_id"]] is a); count("their paper has another row whose file is on disk", G, lambda a: any(disk(b["pdf_path"]) for b in R[a["paper_id"]] if b is not a))
count("their paper's pdf_local_path is on disk", G, lambda a: disk(P[a["paper_id"]]["pdf_local_path"])); count("with a hash", G, lambda a: a["pdf_hash"]); count("with a parsed_text_path", G, lambda a: a["parsed_text_path"])
count("under the review's own directory by their path's text", G, lambda a: a["pdf_path"].startswith(textroots)); count("elsewhere by their path's text", G, lambda a: not a["pdf_path"].startswith(textroots))
count("of the newest rows, the paper is one verify_downloads selects", [a for a in G if new[a["paper_id"]] is a], lambda a: P[a["paper_id"]]["status"] not in ("ABSTRACT_SCREENED_OUT", "REJECTED"))

head("(iv) stored hash against the file, by row and by paper")
D = [a for a in A if disk(a["pdf_path"])]; say("rows with a file on disk", len(D)); H = [a for a in D if a["pdf_hash"]]; say("rows with a file on disk and a hash", len(H))
for a in D: fh(a["pdf_path"])
count("rows with a file on disk outside the review's directory, not opened", D, lambda a: fh(a["pdf_path"]) is None)
count("hash equal to the file's", H, lambda a: fh(a["pdf_path"]) == a["pdf_hash"]); count("hash not equal to the file's", H, lambda a: fh(a["pdf_path"]) not in (None, a["pdf_hash"])); say("rows with a file on disk and no hash", len(D) - len(H))
def cur(p):
    """the paper's file for the question 'is the hash the file's': its newest row's file, else the newest row that has one on disk"""
    return next((fh(a["pdf_path"]) for a in reversed(R[p]) if disk(a["pdf_path"])), None)
M = [p for p in multi if any(disk(a["pdf_path"]) for a in multi[p])]; say("papers with more than one row and a file on disk (the file: the newest row's that is on disk)", len(M))
count("their newest row's hash is the file's", M, lambda p: new[p]["pdf_hash"] == cur(p)); count("only an older row's hash is the file's", M, lambda p: new[p]["pdf_hash"] != cur(p) and cur(p) in hs(R[p])); count("no row's hash is the file's", M, lambda p: cur(p) not in hs(R[p]))
count("their rows' files on disk are of more than one content", M, lambda p: len({fh(a["pdf_path"]) for a in R[p] if disk(a["pdf_path"])}) > 1)
S = [p for p in R if p not in multi and disk(new[p]["pdf_path"])]; say("papers with one row and a file on disk", len(S)); count("their row's hash is the file's", S, lambda p: new[p]["pdf_hash"] == cur(p)); count("their row's hash is NULL", S, lambda p: not new[p]["pdf_hash"]); count("their row's hash is another", S, lambda p: new[p]["pdf_hash"] and new[p]["pdf_hash"] != cur(p))

head("(v) papers")
Q = list(P.values()); L = [p for p in Q if p["pdf_local_path"]]; say("papers", len(Q)); count("with pdf_content_hash", Q, lambda p: p["pdf_content_hash"]); say("with pdf_local_path", len(L)); count("with pdf_local_path on disk", L, lambda p: disk(p["pdf_local_path"]))
count("pdf_local_path equal to their newest row's pdf_path", L, lambda p: p["id"] in new and new[p["id"]]["pdf_path"] == p["pdf_local_path"]); count("pdf_local_path differing from their newest row's pdf_path", L, lambda p: p["id"] in new and new[p["id"]]["pdf_path"] != p["pdf_local_path"]); count("of those that differ, both paths resolve to one file on disk", L, lambda p: p["id"] in new and new[p["id"]]["pdf_path"] != p["pdf_local_path"] and disk(p["pdf_local_path"]) and disk(new[p["id"]]["pdf_path"]) and os.path.samefile(p["pdf_local_path"], new[p["id"]]["pdf_path"]))
count("pdf_local_path and no asset row", L, lambda p: p["id"] not in new); count("an asset row and no pdf_local_path", Q, lambda p: p["id"] in new and not p["pdf_local_path"])
C = [p for p in Q if p["pdf_content_hash"]]
count("pdf_content_hash equal to the hash of the file at pdf_local_path", C, lambda p: fh(p["pdf_local_path"]) == p["pdf_content_hash"]); count("pdf_content_hash not equal to it", C, lambda p: fh(p["pdf_local_path"]) not in (None, p["pdf_content_hash"]))
count("pdf_content_hash, and pdf_local_path names a file that is missing", C, lambda p: p["pdf_local_path"] and not disk(p["pdf_local_path"])); count("pdf_content_hash, and no pdf_local_path", C, lambda p: not p["pdf_local_path"])
count("no pdf_content_hash, and pdf_local_path on disk", L, lambda p: not p["pdf_content_hash"] and disk(p["pdf_local_path"]))
N = [P[p] for p in new]; say("papers with an asset row, for the next three", len(N)); eq = lambda p: (p["pdf_content_hash"], new[p["id"]]["pdf_hash"])
count("pdf_content_hash equal to their newest row's pdf_hash", N, lambda p: all(eq(p)) and eq(p)[0] == eq(p)[1]); count("pdf_content_hash not equal to it", N, lambda p: all(eq(p)) and eq(p)[0] != eq(p)[1]); count("one of the two NULL, or both", N, lambda p: not all(eq(p)))
count("  only pdf_content_hash NULL", N, lambda p: not eq(p)[0] and eq(p)[1]); count("  only the newest row's pdf_hash NULL", N, lambda p: eq(p)[0] and not eq(p)[1]); count("  both NULL", N, lambda p: not any(eq(p)))
count("pdf_content_hash and no asset row", C, lambda p: p["id"] not in new)

head("(vi) papers by confirmation")
def stored(p): return ([p["pdf_content_hash"]] if p["pdf_content_hash"] else []) + [a["pdf_hash"] for a in R.get(p["id"], []) if a["pdf_hash"]]
for k in ("HUMAN_CONFIRMED", "AI_CHECKED"):
    X = [p for p in Q if p["pdf_quality_check_status"] == k]; say(f"{k}: papers", len(X)); s = lambda t, f, X=X, k=k: count(f"{k}: {t}", X, f)
    s("with a pdf_content_hash", lambda p: p["pdf_content_hash"]); s("with a hash on at least one asset row", lambda p: hs(R.get(p["id"], []))); s("with no stored hash of either kind", lambda p: not stored(p))
    s("with the file at pdf_local_path on disk", lambda p: disk(p["pdf_local_path"])); s("with that file and a stored hash", lambda p: fh(p["pdf_local_path"]) and stored(p))
    m = lambda p: [h == fh(p["pdf_local_path"]) for h in stored(p)] if fh(p["pdf_local_path"]) else []
    s("of those, every stored hash equal to the file's", lambda p: m(p) and all(m(p))); s("of those, some", lambda p: any(m(p)) and not all(m(p))); s("of those, none", lambda p: m(p) and not any(m(p)))
    s("with that file and no stored hash", lambda p: fh(p["pdf_local_path"]) and not stored(p)); s("with no asset row", lambda p: p["id"] not in R); s("with more than one asset row", lambda p: len(R.get(p["id"], [])) > 1); s("with more than one distinct hash among their rows", lambda p: len(hs(R.get(p["id"], []))) > 1)
    s("selected by verify_downloads", lambda p: p["status"] not in ("ABSTRACT_SCREENED_OUT", "REJECTED"))
say("papers with any other value or NULL", sum(p["pdf_quality_check_status"] not in ("HUMAN_CONFIRMED", "AI_CHECKED") for p in Q))

head("(vii) the papers verify_downloads selects")
X = [p for p in Q if p["status"] not in ("ABSTRACT_SCREENED_OUT", "REJECTED")]; say("papers", len(X)); w = lambda p: R.get(p["id"], [])
count("with an asset row", X, w); count("with more than one asset row", X, lambda p: len(w(p)) > 1); count("with every row's pdf_path equal to pdf_local_path", X, lambda p: w(p) and all(a["pdf_path"] == p["pdf_local_path"] for a in w(p)))
count("with at least one row whose pdf_path differs from pdf_local_path", X, lambda p: any(a["pdf_path"] != p["pdf_local_path"] for a in w(p))); count("  of those, pdf_local_path NULL", X, lambda p: w(p) and not p["pdf_local_path"]); count("at HUMAN_CONFIRMED", X, lambda p: p["pdf_quality_check_status"] == "HUMAN_CONFIRMED"); count("at AI_CHECKED", X, lambda p: p["pdf_quality_check_status"] == "AI_CHECKED")

head("added by the read: parse_attempts, and what verify_hashes takes")
say("parse_attempts rows", len(T)); say("parse_attempts rows with pdf_hash not NULL", sum(t[1] is not None for t in T)); say("papers with a parse_attempts row", len({t[0] for t in T}))
say("papers with a parse_attempts hash that no asset row of theirs holds", len({t[0] for t in T if t[1] and t[1] not in hs(R.get(t[0], []))}))
seen, first = set(), []
for pid, ch, lp, fp, aid in V:
    if pid not in seen: seen.add(pid); first.append((pid, ch, fp or lp, aid))
say("verify_hashes, restated: papers it reads", len(first)); count("of them with more than one asset row", first, lambda t: t[0] in multi)
count("of those, the row met first in this one run is the newest by id", [t for t in first if t[0] in multi], lambda t: t[3] == new[t[0]]["id"]); count("of those, it is the oldest by id", [t for t in first if t[0] in multi], lambda t: t[3] == R[t[0]][0]["id"])
count("the path it takes is on disk and the hash is equal", first, lambda t: fh(t[2]) == t[1]); count("on disk and not equal", first, lambda t: fh(t[2]) not in (None, t[1])); count("no path, or no file there: it would report a mismatch", first, lambda t: not disk(t[2]))
count("of those last, the paper's newest row or pdf_local_path is on disk", first, lambda t: not disk(t[2]) and (disk(P[t[0]]["pdf_local_path"]) or (t[0] in new and disk(new[t[0]]["pdf_path"]))))
say("files opened and hashed", len(_h)); say("files named, on disk and outside the review's directory, not opened", len(outside))

head("added by the read, for the options: the papers verify_downloads selects, their rows and names")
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
def names(p):
    t = f"{last(p['authors'])}_{p['year'] if p['year'] else 'XXXX'}.pdf"
    return f"{p['id']}_{t}", (f"{p['ee_identifier']}_{t}" if p["ee_identifier"] else None)
W = [a for p in X for a in w(p)]; say("their asset rows", len(W)); count("  that are not their paper's newest", W, lambda a: new[a["paper_id"]] is not a); count("  with a NULL hash", W, lambda a: not a["pdf_hash"]); count("  with a hash", W, lambda a: a["pdf_hash"]); count("  with a hash that is the hash of the file at the row's pdf_path", W, lambda a: a["pdf_hash"] and fh(a["pdf_path"]) == a["pdf_hash"]); count("  not the newest and with a hash", W, lambda a: new[a["paper_id"]] is not a and a["pdf_hash"])
count("selected papers with no asset row", X, lambda p: not w(p)); count("papers whose newest row has a NULL hash", X, lambda p: w(p) and not w(p)[-1]["pdf_hash"]); count("papers with an asset row and no hash on any", X, lambda p: w(p) and not hs(w(p))); count("papers with a stored hash of either kind", X, stored); count("papers with a pdf_content_hash", X, lambda p: p["pdf_content_hash"])
count("papers with a row whose hash is the hash of the file at pdf_local_path: parse_pdf would skip that file", X, lambda p: fh(p["pdf_local_path"]) in hs(w(p)))
F = [p for p in X if disk(p["pdf_local_path"])]; say("papers with pdf_local_path on disk", len(F)); folder = os.path.abspath(rd / "pdfs"); base = lambda p: os.path.basename(p["pdf_local_path"])
count("  their file lies in the review's pdfs/ folder", F, lambda p: os.path.dirname(os.path.abspath(p["pdf_local_path"])) == folder); count("  stored as an absolute path", F, lambda p: os.path.isabs(p["pdf_local_path"])); count("  stored as a relative path", F, lambda p: not os.path.isabs(p["pdf_local_path"]))
count("  the file's name is the canonical one", F, lambda p: base(p) == names(p)[0]); count("  the file's name is the legacy one", F, lambda p: base(p) == names(p)[1]); count("  the file's name is neither", F, lambda p: base(p) not in names(p))
def after(p): return os.path.join(folder, base(p) if base(p) in names(p) else names(p)[0])
for k in ("HUMAN_CONFIRMED", "AI_CHECKED"):
    count(f"  {k}, and the path text a run would record for that same file differs from the stored text", F, lambda p, k=k: p["pdf_quality_check_status"] == k and after(p) != p["pdf_local_path"])
    count(f"    of those, because the file would be renamed", F, lambda p, k=k: p["pdf_quality_check_status"] == k and base(p) not in names(p))
print("note, no count: the pdfs/ folder is not listed; a second file of a paper there, which would make a conflict and stop a rename, is not seen")
say("papers by status, of those at HUMAN_CONFIRMED", ", ".join(f"{k} {v}" for k, v in sorted(collections.Counter(p["status"] for p in Q if p["pdf_quality_check_status"] == "HUMAN_CONFIRMED").items())))
say("papers at PDF_ACQUIRED or ABSTRACT_SCREENED_IN, which the parse stage or parse_expanded_corpus could still take", sum(p["status"] in ("PDF_ACQUIRED", "ABSTRACT_SCREENED_IN") for p in Q))

head("(viii) from the schema, names only")
say("columns of papers", ", ".join(schema["papers"])); say("columns of full_text_assets", ", ".join(schema["full_text_assets"]))
say("columns of any table whose name holds pdf, confirm, quality or disposition", "; ".join(f"{t}.{x}" for t, xs in schema.items() for x in xs if any(k in x.lower() for k in ("pdf", "confirm", "quality", "disposition"))))
say("tables whose name holds pdf, quality, confirm, disposition or acquisition", ", ".join(t for t in schema if any(k in t.lower() for k in ("pdf", "quality", "confirm", "disposition", "acquisition"))) or "none")
say("tables", ", ".join(schema))
