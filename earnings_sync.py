#!/usr/bin/env python3
"""Portable StockScans earnings sync for Accumulation Radar. No Muse dependency.

Usage:
  STOCKSCANS_API_KEY=... python3 earnings_sync.py --mode focus --symbols PVRINOX,ALIVUS
  STOCKSCANS_API_KEY=... python3 earnings_sync.py --mode universe --symbols-file symbols.txt
  ... --push-github   (needs GITHUB_TOKEN, GITHUB_REPO=owner/repo)
Output: earnings.json.gz {as_of, symbols:{SYM:{rev_yoy_pct,eps_yoy_pct,pat_yoy_pct,last_result,next_result}}}
Schedule at home: focus nightly, universe weekly. Keys cached in earnings_keys.json.
"""
import argparse, base64, gzip, json, os, re, sys, urllib.request

ENDPOINT = os.environ.get("STOCKSCANS_MCP_URL", "https://mcp.stockscans.in/mcp")
METRICS = ["Last Result Date", "Next Result Date", "Revenue Growth YoY",
           "PAT Growth YoY", "EPS Growth YoY", "Revenue Growth QoQ", "PAT Growth QoQ"]
FIELD = {"Last Result Date": "last_result", "Next Result Date": "next_result",
         "Revenue Growth YoY": "rev_yoy_pct", "PAT Growth YoY": "pat_yoy_pct",
         "EPS Growth YoY": "eps_yoy_pct", "Revenue Growth QoQ": "rev_qoq_pct",
         "PAT Growth QoQ": "pat_qoq_pct"}

class MCP:
    def __init__(self, key):
        self.key, self.session, self.seq = key, None, 0
        self.call("initialize", {"protocolVersion": "2025-11-25", "capabilities": {},
                                 "clientInfo": {"name": "earnings_sync", "version": "1.0"}})
        self.call("notifications/initialized", {}, notify=True)
    def call(self, method, params, notify=False):
        self.seq += 1
        body = {"jsonrpc": "2.0", "method": method, "params": params}
        if not notify: body["id"] = self.seq
        req = urllib.request.Request(ENDPOINT, data=json.dumps(body).encode(), method="POST",
            headers={"Content-Type": "application/json",
                     "Accept": "application/json, text/event-stream",
                     "Authorization": f"Bearer {self.key}",
                     **({"Mcp-Session-Id": self.session} if self.session else {})})
        with urllib.request.urlopen(req, timeout=90) as r:
            if r.headers.get("Mcp-Session-Id"): self.session = r.headers["Mcp-Session-Id"]
            raw = r.read().decode()
        if notify or not raw.strip(): return None
        if raw.lstrip().startswith("event:") or "\ndata:" in raw:  # SSE
            raw = [l[5:] for l in raw.splitlines() if l.startswith("data:")][-1]
        d = json.loads(raw)
        if "error" in d: raise RuntimeError(str(d["error"]))
        return d.get("result")
    def tool(self, name, args):
        r = self.call("tools/call", {"name": name, "arguments": args})
        return r["content"][0]["text"] if r and r.get("content") else ""

def num(s):
    s = str(s).replace(",", "").replace("%", "").strip()
    if s in ("", "—", "-"): return None
    try: return float(s)
    except ValueError: return s

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["focus", "universe"], default="focus")
    ap.add_argument("--symbols", default="")
    ap.add_argument("--symbols-file")
    ap.add_argument("--out", default="earnings.json.gz")
    ap.add_argument("--push-github", action="store_true")
    a = ap.parse_args()
    key = os.environ.get("STOCKSCANS_API_KEY")
    if not key: sys.exit("Set STOCKSCANS_API_KEY env var")
    syms = [s.strip().upper() for s in a.symbols.split(",") if s.strip()]
    if a.symbols_file:
        syms += [l.strip().upper() for l in open(a.symbols_file) if l.strip()]
    syms = sorted(set(syms))
    if not syms: sys.exit("No symbols: use --symbols or --symbols-file")
    cache_path = os.path.join(os.path.dirname(os.path.abspath(a.out)), "earnings_keys.json")
    keys = json.load(open(cache_path)) if os.path.exists(cache_path) else {}
    mcp, out = MCP(key), {}
    missing = [s for s in syms if s not in keys]
    for i in range(0, len(missing), 10):
        batch = missing[i:i+10]
        for line in mcp.tool("findCompany", {"queries": batch}).splitlines():
            c = [x.strip() for x in line.strip().strip("|").split("|")]
            if len(c) >= 3 and c[2] in batch and c[0].isdigit(): keys[c[2]] = c[0]
    json.dump(keys, open(cache_path, "w"))
    by_key = {keys[s]: s for s in syms if s in keys}
    kl = list(by_key)
    for i in range(0, len(kl), 20):
        batch = kl[i:i+20]
        lines = [l for l in mcp.tool("getRatios", {"companyKeys": batch, "metrics": METRICS}).splitlines() if l.startswith("|")]
        if len(lines) < 3: continue
        hdr = [c.strip() for c in lines[0].strip().strip("|").split("|")][1:]
        col = [by_key.get(re.search(r"\((\d+)\)\s*$", h).group(1)) if re.search(r"\((\d+)\)\s*$", h) else None for h in hdr]
        for line in lines[2:]:
            c = [x.strip() for x in line.strip().strip("|").split("|")]
            f = FIELD.get(c[0])
            if not f: continue
            for sym, val in zip(col, c[1:]):
                if sym: out.setdefault(sym, {})[f] = num(val) if f.endswith("_pct") else (None if val in ("—", "-") else val)
    import datetime
    payload = {"as_of": datetime.date.today().isoformat(), "mode": a.mode, "symbols": out}
    blob = gzip.compress(json.dumps(payload).encode())
    open(a.out, "wb").write(blob)
    print(f"{a.out}: {len(out)}/{len(syms)} symbols with earnings")
    if a.push_github:
        tok, repo = os.environ.get("GITHUB_TOKEN"), os.environ.get("GITHUB_REPO")
        if not tok or not repo: sys.exit("Set GITHUB_TOKEN and GITHUB_REPO=owner/repo")
        url = f"https://api.github.com/repos/{repo}/contents/earnings.json.gz"
        hdr = {"Authorization": f"Bearer {tok}", "Accept": "application/vnd.github+json"}
        sha = None
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=hdr)) as r:
                sha = json.load(r).get("sha")
        except Exception: pass
        body = {"message": f"earnings {payload['as_of']}", "content": base64.b64encode(blob).decode(),
                **({"sha": sha} if sha else {})}
        req = urllib.request.Request(url, data=json.dumps(body).encode(), method="PUT", headers=hdr)
        with urllib.request.urlopen(req) as r: print("GitHub push:", r.status)

if __name__ == "__main__":
    main()
