#!/usr/bin/env python3
"""Write hw/DELIVERY.md: executive summary · User Story -> Requirement -> Test Case -> result (every Must story)
· serving · open items · delivery decision. Sources: docs/USER-STORIES.md · docs/REQUIREMENTS.md · test/e2e/track.json
(traceability) · test/e2e/out/results.json · test/e2e/delivery.json (summary numbers from results/ and NFR evidence)."""
import json
import re
from pathlib import Path

HW = Path(__file__).resolve().parents[2]
T = json.loads((HW / "test/e2e/track.json").read_text(encoding="utf-8"))
R = json.loads((HW / "test/e2e/out/results.json").read_text(encoding="utf-8"))
D = json.loads((HW / "test/e2e/delivery.json").read_text(encoding="utf-8"))
trace = T["plan"]["trace"]


def table_rows(path):
    for line in (HW / path).read_text(encoding="utf-8").splitlines():
        if line.startswith("| ") and not line.startswith("|---"):
            cells = [c.strip() for c in line.strip().strip("|").split("|")]
            yield cells


stories = [(c[0], c[1], c[2], c[3]) for c in table_rows("docs/USER-STORIES.md") if re.fullmatch(r"US-\d+", c[0])]
us2req = {}
for c in table_rows("docs/REQUIREMENTS.md"):
    if re.fullmatch(r"(FR|BR|NFR)-[A-Z]?\d+", c[0]):
        for us in re.findall(r"US-\d+", c[-1]):
            us2req.setdefault(us, [])
            if c[0] not in us2req[us]:
                us2req[us].append(c[0])

rows, gaps, n_ok = [], [], 0
for us, prio, role, want in stories:
    if prio != "Must":
        continue
    reqs = us2req.get(us, [])
    tcs = []
    specific = any(r.startswith("BR-R") or r == "BR-G7" for r in reqs)   # rule stories: show the rule's own TCs, not all of FR-10
    for r in reqs:
        if specific and r == "FR-10":
            continue
        for t in trace.get(r, []):
            if t not in tcs:
                tcs.append(t)
    nfr = [r for r in reqs if r.startswith("NFR")]
    res = [R.get(t, {}).get("result") for t in tcs]
    if tcs and all(x == "PASS" for x in res):
        verdict = f"ผ่าน {len(tcs)}/{len(tcs)}"
        n_ok += 1
    elif not tcs and nfr:
        verdict = " · ".join(D["nfr"].get(x, ["ไม่มีหลักฐาน"])[0] for x in nfr)
        n_ok += all(D["nfr"].get(x, ["", False])[1] for x in nfr)
    else:
        verdict = f"**ไม่ผ่าน {res.count('FAIL')}/{len(tcs)}**" if tcs else "**ไม่มี Test Case**"
        gaps.append(us)
    rows.append(f"| {us} | {role}: {want} | {' · '.join(reqs) or '—'} | {' · '.join(f'`{t}`' for t in tcs) or '—'} | {verdict} |")

must = [s for s in stories if s[1] == "Must"]
should = [s for s in stories if s[1] != "Must"]
npass = sum(1 for r in R.values() if r["result"] == "PASS")
nfr_rows = "\n".join(f"| {k} | {v[2]} | {v[0]} | {'✅' if v[1] else ('⏳' if v[1] is None else '❌')} |" for k, v in D["nfr"].items())
md = f"""# DELIVERY · {T['plan']['name']} (E3 · `{T['tag']}`)

## 1. สรุปผู้บริหาร

{D['summary']}

**ข้อสรุป: {D['decision']}**

## 2. User Story → Requirement → Test Case → ผล (ทุกเรื่องที่เป็น Must · {len(must)} เรื่อง)

Test Case และผลจาก `test/TEST-PLAN.md` · `test/TEST-REPORT.md` (รอบสุดท้าย ผ่าน {npass}/{len(R)}) · Requirement จากคอลัมน์ "ที่มา" ของ `docs/REQUIREMENTS.md`

| User Story | ต้องการ | Requirement | Test Case | ผล |
|---|---|---|---|---|
""" + "\n".join(rows) + f"""

ผ่านครบ {n_ok}/{len(must)} เรื่อง Must{'' if not gaps else ' · ยังไม่ผ่าน: ' + ', '.join(gaps)}

## 3. Non-functional และผลบนเครื่อง GPU จริง (เรื่อง Should {', '.join(s[0] for s in should)} และ NFR)

| NFR | หลักฐาน | ผล | สถานะ |
|---|---|---|---|
{nfr_rows}

## 4. ผล Serving (รายละเอียด `results/serving/SERVING.md`)

{D['serving']}

## 5. สิ่งที่ยังไม่ผ่านหรือยังไม่ได้ตรวจ

""" + "\n".join(f"{i + 1}. {x}" for i, x in enumerate(D["open"])) + f"""

## 6. ข้อสรุปตาม Exit Criteria

| Exit Criteria (`TEST-PLAN.md` หัวข้อ 5) | ผล |
|---|---|
""" + "\n".join(f"| {a} | {b} |" for a, b in D["exit"]) + f"""

**{D['decision']}** · {D['decision_note']}
""" + ("" if not D.get("explain") else "\n## 7. ข้อชี้แจงต่อผู้ตรวจ (ตรวจทานก่อนส่ง · ไฟล์หลักฐานไม่ได้แก้)\n\n" + "\n".join(f"{i + 1}. {x}" for i, x in enumerate(D["explain"])) + "\n")
(HW / "DELIVERY.md").write_text(md, encoding="utf-8")
print(f"DELIVERY.md · Must {n_ok}/{len(must)} · gaps {gaps}")
