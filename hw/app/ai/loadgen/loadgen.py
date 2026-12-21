#!/usr/bin/env python3
"""InvoiceFlow loadgen (track B, streaming) + failover + summarize.  Tag hw-31b-e0ucnl.

Subcommands (stdlib only):
  run        --config c1|c2|c3 [--levels 1,2,4,...]   closed-loop steps, stop after 2 consecutive SLO fails
  failover   --n-users N [--stop-cmd CMD]             90 s, kill GPU1 at 30 s (default: ai/serve/cluster.sh kill-gpu1)
  summarize  --raw loadgen_raw.jsonl                  write summary.json from the raw file ONLY
(failover.py / summarize.py are thin wrappers: `python3 failover.py ...` == `loadgen.py failover ...`)

API key: env AI_API_KEY only (never written to any file). Target: http://127.0.0.1:8080.
Item for user u, request j: ORDER[(u+j) % len(ORDER)], ORDER = sorted(ids, key=sha256(f"{NONCE}:{id}")).
t_first = first SSE chunk whose delta.content is non-empty.
"""
import argparse, base64, hashlib, http.client, io, json, math, os, subprocess, sys, threading, time
from datetime import datetime, timezone
from urllib.parse import urlparse

TAG = "hw-31b-e0ucnl"
LEVELS = [1, 2, 4, 8, 16, 32, 64, 128, 256, 512]
WARMUP, MEASURE, TIMEOUT = 10.0, 60.0, 60.0
SLO = {"ttft_p95_ms": 3000.0, "speed_p5_tps": 15.0, "error_rate_pct_lt": 1.0}
HERE = os.path.dirname(os.path.abspath(__file__))


def iso(t):
    if t is None:
        return None
    ms = int(round(t * 1000))
    return datetime.fromtimestamp(ms // 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + "%03dZ" % (ms % 1000)


def parse_iso(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc).timestamp()


def pct(xs, q):  # nearest-rank
    xs = sorted(xs)
    return xs[math.ceil(q * len(xs)) - 1] if xs else None


# ------------------------------------------------------------------ one request
def one_request(host, port, body, key, deadline_s=TIMEOUT):
    """Returns dict(request_id,x_upstream,status,error,t_start,t_first,t_end,completion_tokens,stream_broken)."""
    r = dict(request_id=None, x_upstream=None, status=0, error=None, t_start=time.time(), t_first=None,
             t_end=None, completion_tokens=None, stream_broken=False)
    t0 = time.monotonic()
    conn = None
    try:
        conn = http.client.HTTPConnection(host, port, timeout=deadline_s)
        conn.request("POST", "/v1/chat/completions", body=body,
                     headers={"Content-Type": "application/json", "Authorization": "Bearer " + key,
                              "Accept": "text/event-stream"})
        sock = conn.sock
        resp = conn.getresponse()
        r["status"] = resp.status
        r["request_id"] = resp.getheader("X-Request-Id")
        r["x_upstream"] = resp.getheader("X-Upstream")
        if resp.status != 200:
            resp.read(2048)
            r["error"] = "http_%d" % resp.status
            r["t_end"] = time.time()
            return r
        done = False
        while True:
            left = deadline_s - (time.monotonic() - t0)
            if left <= 0:
                raise TimeoutError("timeout")
            sock.settimeout(left)
            line = resp.readline()
            if not line:
                break
            line = line.strip()
            if not line.startswith(b"data:"):
                continue
            data = line[5:].strip()
            if data == b"[DONE]":
                done = True
                break
            try:
                ev = json.loads(data)
            except ValueError:
                continue
            if ev.get("usage") and ev["usage"].get("completion_tokens") is not None:
                r["completion_tokens"] = int(ev["usage"]["completion_tokens"])
            for ch in ev.get("choices") or []:
                if (ch.get("delta") or {}).get("content") and r["t_first"] is None:
                    r["t_first"] = time.time()
        r["t_end"] = time.time()
        if not done:
            r["stream_broken"] = True
            r["error"] = "stream_broken"
        elif r["t_first"] is None or (r["completion_tokens"] or 0) < 2:
            r["error"] = "completion_tokens<2"
    except Exception as e:
        timed_out = isinstance(e, (TimeoutError,)) or "timed out" in str(e)
        if r["status"] == 200:  # stream started, then died
            r["stream_broken"] = not timed_out
            r["error"] = "timeout" if timed_out else "stream_broken"
        else:
            r["error"] = "timeout" if timed_out else "connect_error"
        r["t_end"] = None if r["error"] == "connect_error" else time.time()
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass
    return r


# ------------------------------------------------------------------ data
def load_items(a):
    ids = []
    with open(a.manifest) as f:
        rows = [l.strip().split(",") for l in f if l.strip()]
    hdr = rows[0]
    ci = hdr.index("id")
    ids = [r[ci] for r in rows[1:]]
    order = sorted(ids, key=lambda i: hashlib.sha256(f"{a.nonce}:{i}".encode()).hexdigest())
    return order


def find_file(d, i):
    for fn in os.listdir(d):
        if fn == i or os.path.splitext(fn)[0] == i:
            return os.path.join(d, fn)
    raise FileNotFoundError(i)


def build_body(a, item, cache={}, lock=threading.Lock()):
    with lock:
        if item in cache:
            return cache[item]
    p = find_file(a.hidden_dir, item)
    data = open(p, "rb").read()
    try:
        from PIL import Image
        im = Image.open(io.BytesIO(data)).convert("RGB")
        s = a.image_size / max(im.size)
        if s < 1:
            im = im.resize((max(1, round(im.width * s)), max(1, round(im.height * s))))
        b = io.BytesIO()
        im.save(b, "JPEG", quality=90)
        data = b.getvalue()
    except ImportError:
        pass
    uri = "data:image/jpeg;base64," + base64.b64encode(data).decode()
    msgs = []
    if a.system_prompt:
        msgs.append({"role": "system", "content": open(a.system_prompt, encoding="utf-8").read().strip()})
    user = [{"type": "image_url", "image_url": {"url": uri}}]
    if a.user_text:                              # default "": same messages as train / eval / web (system + image)
        user.append({"type": "text", "text": a.user_text})
    msgs.append({"role": "user", "content": user})
    body = json.dumps({"model": a.model, "messages": msgs, "stream": True, "temperature": 0,
                       "max_tokens": a.max_tokens, "stream_options": {"include_usage": True}}).encode()
    with lock:
        cache[item] = body
    return body


def run_step(a, order, key, config, n, run, duration, warmup, out_lock, out_f, on_start=None):
    host, port = urlparse(a.url).hostname, urlparse(a.url).port or 80
    level_start = time.time()
    end_send = level_start + warmup + duration
    if on_start:
        on_start(level_start)

    def user(u):
        j = 0
        while time.time() < end_send:
            item = order[(u + j) % len(order)]
            j += 1
            r = one_request(host, port, build_body(a, item), key)
            rec = {"tag": TAG, "request_id": r["request_id"], "x_upstream": r["x_upstream"], "status": r["status"],
                   "error": r["error"], "config": config, "n": n, "run": run, "user": u, "item_id": item,
                   "level_start": iso(level_start), "t_start": iso(r["t_start"]), "t_first": iso(r["t_first"]),
                   "t_end": iso(r["t_end"]), "completion_tokens": r["completion_tokens"],
                   "stream_broken": r["stream_broken"]}
            with out_lock:
                out_f.write(json.dumps(rec) + "\n")
                out_f.flush()
    ts = [threading.Thread(target=user, args=(u,), daemon=True) for u in range(n)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    return level_start


# ------------------------------------------------------------------ summarize
def read_raw(path):
    with open(path) as f:
        return [json.loads(l) for l in f if l.strip()]


def level_stats(recs):
    ls = parse_iso(recs[0]["level_start"])
    cnt = [r for r in recs if ls + WARMUP <= parse_iso(r["t_start"]) < ls + WARMUP + MEASURE]
    ok = [r for r in cnt if not r["error"]]
    err = len(cnt) - len(ok)
    ttft = [(parse_iso(r["t_first"]) - parse_iso(r["t_start"])) * 1000 for r in ok]
    spd = [(r["completion_tokens"] - 1) / max(parse_iso(r["t_end"]) - parse_iso(r["t_first"]), 0.001) for r in ok]
    er = err / len(cnt) * 100 if cnt else 100.0
    t95, s5 = pct(ttft, 0.95), pct(spd, 0.05)
    passed = bool(ok) and t95 <= SLO["ttft_p95_ms"] and s5 >= SLO["speed_p5_tps"] and er < SLO["error_rate_pct_lt"]
    return {"requests": len(cnt), "errors": err, "error_rate_pct": er, "throughput_rps": len(ok) / MEASURE,
            "ttft_p95_ms": t95, "speed_p5_tps": s5,
            "tokens_per_s": sum(r["completion_tokens"] for r in ok) / MEASURE, "pass": passed}


def summarize(raw_path, out_path):
    recs = read_raw(raw_path)
    out = {"tag": TAG, "slo": {"ttft_p95_ms": 3000, "speed_p5_tps": 15.0, "error_rate_pct": "< 1"}}
    for cfg in ("c1", "c2", "c3"):
        rs = [r for r in recs if r["config"] == cfg]
        if not rs:
            continue
        groups = {}
        for r in rs:
            groups.setdefault((r["n"], r["run"]), []).append(r)
        levels = []
        for (n, run) in sorted(groups):
            st = level_stats(groups[(n, run)])
            levels.append({"n": n, "run": run, **st})
        first = [l for l in levels if l["run"] == min(x["run"] for x in levels if x["n"] == l["n"])]
        out[cfg] = {"capacity": max([l["n"] for l in first if l["pass"]], default=0), "levels": levels}
    fo = [r for r in recs if r["config"] == "failover"]
    if fo:
        t0 = parse_iso(fo[0]["level_start"])
        b = {"0_30": [0, 30], "30_40": [30, 40], "40_90": [40, 90]}
        f = {"n_users": max(r["n"] for r in fo)}
        for k in b:
            f["errors_" + k] = f["stream_broken_" + k] = 0
        stop = None                               # requests started before the stop but still open then -> [30, 40)
        tl = os.path.join(os.path.dirname(out_path) or ".", "failover_timeline.json")
        if os.path.exists(tl) and json.load(open(tl)).get("stop_utc"):
            stop = parse_iso(json.load(open(tl))["stop_utc"])
        for r in fo:
            rel = parse_iso(r["t_start"]) - t0
            if stop is not None and rel < 30 and (r.get("t_end") is None or parse_iso(r["t_end"]) >= stop):
                rel = 30.0
            for k, (lo, hi) in b.items():
                if lo <= rel < hi:
                    f["errors_" + k] += bool(r["error"])
                    f["stream_broken_" + k] += bool(r["stream_broken"])
        f["pass"] = f["errors_40_90"] == 0
        out["failover"] = f
    with open(out_path, "w") as fh:
        json.dump(out, fh, indent=2)
    return out


# ------------------------------------------------------------------ commands
def common(a):
    key = os.environ.get("AI_API_KEY")
    if not key:
        sys.exit("AI_API_KEY not set in environment")
    os.makedirs(a.out, exist_ok=True)
    return key, load_items(a)


def cmd_run(a):
    key, order = common(a)
    raw = os.path.join(a.out, "loadgen_raw.jsonl")
    lock, fails = threading.Lock(), 0
    with open(raw, "a") as f:
        for n in [int(x) for x in a.levels.split(",")]:
            run_step(a, order, key, a.config, n, a.run, MEASURE, WARMUP, lock, f)
            f.flush()
            recs = [r for r in read_raw(raw) if r["config"] == a.config and r["n"] == n and r["run"] == a.run]
            st = level_stats(recs)
            print(f"{a.config} n={n} ttft_p95={st['ttft_p95_ms']} speed_p5={st['speed_p5_tps']} "
                  f"err={st['error_rate_pct']:.2f}% pass={st['pass']}", flush=True)
            fails = 0 if st["pass"] else fails + 1
            if fails >= 2:
                break
    summarize(raw, os.path.join(a.out, "summary.json"))


def cmd_failover(a):
    key, order = common(a)
    raw = os.path.join(a.out, "loadgen_raw.jsonl")
    tl = {"tag": TAG, "t0_utc": None, "stop_utc": None, "restart_utc": None,
          "stopped_upstreams": a.stopped_upstreams.split(","), "n_users": a.n_users}

    def on_start(t0):
        tl["t0_utc"] = iso(t0)
        print(f"FAILOVER_T0 {iso(t0)}", flush=True)   # local.sh failover-gif starts /telemetry recording at t0 + 22 s

        def stopper():
            time.sleep(max(0, t0 + 30 - time.time()))
            tl["stop_utc"] = iso(time.time())
            subprocess.run(a.stop_cmd, shell=True)
        threading.Thread(target=stopper, daemon=True).start()
    with open(raw, "a") as f:
        run_step(a, order, key, "failover", a.n_users, 1, 90.0, 0.0, threading.Lock(), f, on_start)
    if a.restart_cmd:   # only after the whole 90 s window
        tl["restart_utc"] = iso(time.time())
        subprocess.run(a.restart_cmd, shell=True)
    json.dump(tl, open(os.path.join(a.out, "failover_timeline.json"), "w"), indent=2)
    s = summarize(raw, os.path.join(a.out, "summary.json"))
    print(json.dumps(s.get("failover")))


def cmd_summarize(a):
    print(json.dumps(summarize(a.raw, a.summary or os.path.join(os.path.dirname(a.raw) or ".", "summary.json")), indent=1))


def main(argv=None):
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    def net(s):
        s.add_argument("--url", default="http://127.0.0.1:8080")
        s.add_argument("--out", default=os.path.join(HERE, "..", "results", "serving"))
        s.add_argument("--manifest", default=os.environ.get("MANIFEST", "hidden_eval/manifest.csv"))
        s.add_argument("--hidden-dir", default=os.environ.get("HIDDEN_DIR", "hidden_eval"))
        s.add_argument("--nonce", default=os.environ.get("NONCE", ""))
        s.add_argument("--model", default="trained")
        s.add_argument("--system-prompt", default=os.environ.get("SYSTEM_PROMPT"))
        s.add_argument("--user-text", default="")
        s.add_argument("--image-size", type=int, default=int(os.environ.get("IMAGE_SIZE", "1280")))
        s.add_argument("--max-tokens", type=int, default=256)
    r = sub.add_parser("run"); net(r)
    r.add_argument("--config", required=True, choices=["c1", "c2", "c3"])
    r.add_argument("--levels", default=",".join(map(str, LEVELS)))
    r.add_argument("--run", type=int, default=1)
    r.set_defaults(fn=cmd_run)
    f = sub.add_parser("failover"); net(f)
    f.add_argument("--n-users", type=int, required=True, help="max(1, floor(capacity_c3 * 0.5))")
    f.add_argument("--stop-cmd", default=os.path.join(HERE, "..", "serve", "cluster.sh") + " kill-gpu1")
    f.add_argument("--restart-cmd", default="")
    f.add_argument("--stopped-upstreams", default="127.0.0.1:8002")
    f.set_defaults(fn=cmd_failover)
    s = sub.add_parser("summarize")
    s.add_argument("--raw", required=True); s.add_argument("--summary")
    s.set_defaults(fn=cmd_summarize)
    a = p.parse_args(argv)
    a.fn(a)


if __name__ == "__main__":
    main()
