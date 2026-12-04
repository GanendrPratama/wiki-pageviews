#!/usr/bin/env python3
"""Real-time ingest: read Wikimedia EventStreams (recentchange, Server-Sent Events) and land
compact JSON lines in landing/, one file per 10 seconds, for Spark Structured Streaming to pick up.
Usage: python3 collector.py [MINUTES]   (default runs until stopped)"""
import json, os, ssl, sys, threading, time, urllib.request

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "landing")
os.makedirs(OUT, exist_ok=True)
stop_at = time.time() + float(sys.argv[1]) * 60 if len(sys.argv) > 1 else float("inf")
ctx = ssl.create_default_context(cafile=os.environ.get("SSL_CERT_FILE"))

def records():
    req = urllib.request.Request(URL, headers={"Accept": "text/event-stream",
                                               "User-Agent": "wiki-pageviews-demo/1.0 (student project)"})
    with urllib.request.urlopen(req, context=ctx, timeout=60) as r:
        last = [time.time()]
        def watchdog():  # a stalled connection can block forever; close it so we reconnect
            while not r.closed:
                if time.time() - last[0] > 20:
                    r.close(); return
                time.sleep(2)
        threading.Thread(target=watchdog, daemon=True).start()
        for raw in r:
            last[0] = time.time()
            if raw.startswith(b"data: "):
                yield json.loads(raw[6:])

cur_min, fh, n = None, None, 0
def roll(minute):
    global cur_min, fh
    if fh:  # write to .tmp then rename, so Spark never sees a half-written file
        fh.close(); os.rename(fh.name, fh.name[:-4])
    cur_min = minute
    fh = open(os.path.join(OUT, f"rc-{minute}.jsonl.tmp"), "w") if minute else None

while time.time() < stop_at:
    try:
        for e in records():
            if e.get("meta", {}).get("domain") == "canary":
                continue
            g = time.gmtime(); minute = time.strftime("%Y%m%d%H%M", g) + str(g.tm_sec // 10)  # 10-second files
            if minute != cur_min:
                roll(minute)
            rec = {"ts": e.get("timestamp"), "event_time": e.get("meta", {}).get("dt"),
                   "wiki": e.get("wiki"), "server": e.get("server_name"), "type": e.get("type"),
                   "ns": e.get("namespace"), "title": e.get("title"), "user": e.get("user"),
                   "bot": bool(e.get("bot")),
                   "delta": ((e.get("length") or {}).get("new") or 0) - ((e.get("length") or {}).get("old") or 0)}
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n"); n += 1
            if n % 5000 == 0:
                print(time.strftime("%H:%M:%S"), n, "events", flush=True)
            if time.time() >= stop_at:
                break
    except Exception as ex:  # SSE connections drop now and then; reconnect
        print("reconnect after", type(ex).__name__, ex, flush=True); time.sleep(2)
roll(None)
print("done", n, "events", flush=True)
