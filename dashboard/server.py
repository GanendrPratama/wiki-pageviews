#!/usr/bin/env python3
"""Live Wiki Pantau dashboard: a small web server next to the pipeline.

Usage:  python dashboard/server.py [--port 8050] [--host 0.0.0.0]
Open http://<this machine>:8050 in a browser. The page asks /api/data every 5 seconds and redraws itself,
so new edits appear about 10 seconds after they happen on Wikipedia and alerts as soon as Spark flags them.
  /           the dashboard page
  /api/data   the same data as JSON (read from the pipeline output on each request, cached 3 seconds)
Uses only the Python standard library plus pyarrow (like build_dashboard.py).
"""
import argparse, json, os, sys, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from build_dashboard import collect, page  # noqa: E402

_lock, _cache = threading.Lock(), {"t": 0.0, "data": None}


def data():
    with _lock:  # one read of the pipeline output at a time, reused for 3 seconds
        if time.time() - _cache["t"] > 3:
            _cache["data"], _cache["t"] = collect(), time.time()
        return _cache["data"]


class Handler(BaseHTTPRequestHandler):
    def send(self, body, ctype):
        body = body.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split("?")[0]
        try:
            if path in ("/", "/index.html"):
                self.send(page(data(), live=True), "text/html; charset=utf-8")
            elif path == "/api/data":
                self.send(json.dumps(data(), ensure_ascii=False, default=str), "application/json; charset=utf-8")
            else:
                self.send_error(404)
        except Exception as e:  # keep serving; the page shows that the server could not read the data
            self.send_error(500, str(e)[:200])

    def log_message(self, *args):
        pass


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--port", type=int, default=int(os.environ.get("DASHBOARD_PORT", 8050)))
    ap.add_argument("--host", default="0.0.0.0", help="0.0.0.0 = reachable from other machines on the network")
    a = ap.parse_args()
    srv = ThreadingHTTPServer((a.host, a.port), Handler)
    print(f"Wiki Pantau live at http://localhost:{a.port} (listening on {a.host})", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
