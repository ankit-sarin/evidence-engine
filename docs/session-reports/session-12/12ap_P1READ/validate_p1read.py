"""12ap-P1READ 2c: checks one reader's output (output.jsonl) against its input (input.json). Every {"src", "q"} pair: "row" (q in the row's text), "plan:<n>"
(q in the plan's line n at HEAD), or "<path>:<n>" (q in that file's line n at HEAD), whitespace-normalised, the words verbatim (R756(b)), q 10 to 300
characters. Every test id given as collected must be a line of 12ao_close/collected_ids_12ao_close.txt. Each P1 row's verdict one of T2's five, with what T2
says it carries; each P7 row with T3's three answers. Every input id answered once. With --tsv <out>, writes the read as a table when there are no problems.
usage, repo root: python3 -I -B validate_p1read.py <input.json> <output.jsonl> [--tsv <out>]"""
import json, os, re, sys
N = lambda s: re.sub(r"\s+", " ", s).strip()
inp = {r["id"]: r for r in json.load(open(sys.argv[1], encoding="utf-8"))}
out = [json.loads(l) for l in open(sys.argv[2], encoding="utf-8") if l.strip()]
COL = set(open("docs/session-reports/session-12/12ao_close/collected_ids_12ao_close.txt", encoding="utf-8").read().split("\n")) - {""}
PLAN = open("docs/plan/ENGINE_REFACTOR_PLAN.md", encoding="utf-8").read().split("\n"); cache = {}
probs = []
def at(src, q, rid, what):
    if not isinstance(q, str) or not 10 <= len(q) <= 300: probs.append(f"{rid} {what}: q length {len(q) if isinstance(q, str) else q!r}"); return
    if src == "row": hay = inp[rid]["text"]
    elif re.fullmatch(r"plan:\d+", src or ""): n = int(src[5:]); hay = PLAN[n - 1] if 0 < n <= len(PLAN) else ""
    else:
        m = re.fullmatch(r"(.+):(\d+)", src or "")
        if not m or not os.path.isfile(m.group(1)) or m.group(1).startswith(("data/", "/")) or ".." in m.group(1): probs.append(f"{rid} {what}: src {src!r} not a repository file:line"); return
        L = cache.setdefault(m.group(1), open(m.group(1), encoding="utf-8", errors="replace").read().split("\n")); n = int(m.group(2)); hay = L[n - 1] if 0 < n <= len(L) else ""
    if N(q) not in N(hay): probs.append(f"{rid} {what}: q not at {src}: {q[:60]!r}")
seen = {}
for o in out:
    rid = o.get("id"); seen[rid] = seen.get(rid, 0) + 1
    if rid not in inp: probs.append(f"{rid}: not an input id"); continue
    if inp[rid]["kind"] == "P1":
        v = o.get("verdict")
        if v not in ("CLOSABLE", "OWED", "NO-TEST", "STILL-OPEN", "UNSURE"): probs.append(f"{rid}: verdict {v!r}"); continue
        for k in ("code", "owed", "why"):
            if k in o: at(o[k].get("src"), o[k].get("q"), rid, k)
        for t in o.get("tests", []):
            if t.get("tid") not in COL: probs.append(f"{rid}: test id not collected by the gate of record: {t.get('tid')!r}")
            at(t.get("src"), t.get("q"), rid, f"test {t.get('tid', '')[-40:]}")
        need = {"CLOSABLE": ("code", "tests", "owed"), "OWED": ("owed",), "NO-TEST": ("code",), "STILL-OPEN": ("code",), "UNSURE": ("why",)}[v]
        miss = [k for k in need if not o.get(k)]
        if miss: probs.append(f"{rid}: {v} without {miss}")
    else:
        for k in ("sends", "holds"):
            a = o.get(k) or {}
            if a.get("a") not in ("yes", "no", "unknown"): probs.append(f"{rid}: {k} answer {a.get('a')!r}")
            at(a.get("src"), a.get("q"), rid, k)
        rec = o.get("record") or []
        if not rec: probs.append(f"{rid}: no record quote (R608, the rehearsal)")
        for x in rec: at(x.get("src"), x.get("q"), rid, "record")
probs += [f"{k}: answered {v} times" for k, v in seen.items() if v != 1] + [f"{k}: not answered" for k in inp if k not in seen]
print("\n".join(probs)); print(f"{len(out)} line(s), {len(probs)} problem(s)")
if "--tsv" in sys.argv and not probs:
    pq = lambda d: f"{d.get('src')} \"{d.get('q')}\"" if d else "-"
    with open(sys.argv[sys.argv.index("--tsv") + 1], "w", encoding="utf-8") as f:
        f.write("id\tkind\tverdict\tcode\ttests\towed\twhy\tsends\tholds\trecord\tnoticed\n")
        for o in out:
            p1 = inp[o["id"]]["kind"] == "P1"
            cells = [o["id"], inp[o["id"]]["kind"], o.get("verdict", "-") if p1 else "-", pq(o.get("code")),
                     " ; ".join(f"{t['tid']} @ {t['src']} \"{t['q']}\"" for t in o.get("tests", [])) or "-", pq(o.get("owed")), pq(o.get("why")),
                     "-" if p1 else f"{o['sends']['a']} @ {pq(o['sends'])}", "-" if p1 else f"{o['holds']['a']} @ {pq(o['holds'])}",
                     "-" if p1 else " ; ".join(pq(x) for x in o["record"]), o.get("noticed", "-") or "-"]
            f.write("\t".join(str(c).replace("\t", " ").replace("\n", " ") for c in cells) + "\n")
sys.exit(1 if probs else 0)
