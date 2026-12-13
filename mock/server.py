#!/usr/bin/env python3
"""Mock monitoring targets for take-home task 04 (Uptime Monitoring Service).

Every path on this server is a separate monitoring target, so one process can
stand in for the 50,000 URLs the task asks you to check. Paths beginning with a
known prefix behave deterministically; everything else gets a weighted random
mix that looks roughly like the real world.

Python 3.9+, standard library only.

    python3 04-server.py --port 8080

    GET  /fast/<anything>      200, immediately
    GET  /slow/<anything>      200, after 5-9 s
    GET  /error/<anything>     500, immediately
    GET  /timeout/<anything>   hangs 15 s, then 200 - your client must give up first
    GET  /flap/<anything>      500 three times, then 200, repeating, per target
    GET  /<anything else>      60% fast 200, 15% slow 200, 15% 500, 10% hang

    GET  /_stats               what this server saw: counts and check intervals
    GET  /_stats?detail=1      the same, broken down per target
    GET  /_stats?path=/fast/1  one target only
    POST /_reset               clear the counters

/_stats reports the observed gap between consecutive requests to the same
target, which is how you check that you are really hitting every URL once every
five minutes - no drift, no duplicates, nothing skipped.

HEAD is handled the same way as GET, including the delays.
"""

import argparse
import json
import random
import threading
import time
from collections import Counter, defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SLOW_MIN_S, SLOW_MAX_S = 5.0, 9.0
HANG_S = 15.0

# The weighted mix for paths without a known prefix. Cumulative thresholds, so
# the remainder (10%) hangs.
MIX_FAST_200 = 0.60
MIX_SLOW_200 = 0.75
MIX_ERROR_500 = 0.90

FLAP_FAILURES = 3  # 500s before one 200, which is exactly the alert threshold

STATE_LOCK = threading.Lock()
STARTED_AT = time.monotonic()
OUTCOMES = Counter()
FLAP_COUNTS = defaultdict(int)
# Per-target: request count, outcome breakdown, and enough state to report the
# interval between consecutive checks without keeping every timestamp.
TARGETS = {}

DEFAULT_BEHAVIOURS = ("mix", "fast", "slow", "error", "timeout", "flap")
DEFAULT_BEHAVIOUR = "mix"


def new_target_state():
    return {"requests": 0, "outcomes": Counter(), "last_seen": None,
            "gap_min": None, "gap_max": None, "gap_sum": 0.0, "gap_count": 0}


def record_arrival(path):
    """Count the request and update this target's inter-arrival statistics."""
    now = time.monotonic()
    with STATE_LOCK:
        state = TARGETS.get(path)
        if state is None:
            state = TARGETS[path] = new_target_state()
        state["requests"] += 1
        if state["last_seen"] is not None:
            gap = now - state["last_seen"]
            state["gap_min"] = gap if state["gap_min"] is None else min(state["gap_min"], gap)
            state["gap_max"] = gap if state["gap_max"] is None else max(state["gap_max"], gap)
            state["gap_sum"] += gap
            state["gap_count"] += 1
        state["last_seen"] = now


def record_outcome(path, outcome):
    """Recorded when the outcome is decided, before any sleep, so a client that
    gives up on /timeout still shows up in the stats."""
    with STATE_LOCK:
        OUTCOMES[outcome] += 1
        TARGETS[path]["outcomes"][outcome] += 1


def target_summary(path, state):
    mean_gap = state["gap_sum"] / state["gap_count"] if state["gap_count"] else None
    return {"path": path,
            "requests": state["requests"],
            "outcomes": dict(state["outcomes"]),
            "interval_s": {"min": round(state["gap_min"], 3) if state["gap_min"] is not None else None,
                           "max": round(state["gap_max"], 3) if state["gap_max"] is not None else None,
                           "mean": round(mean_gap, 3) if mean_gap is not None else None}}


class UptimeTargetHandler(BaseHTTPRequestHandler):
    # Keep-alive matters here: a client checking 50,000 URLs against one host
    # will spend all its time in TCP and TLS setup otherwise. HTTP/1.1 requires
    # an accurate Content-Length on every response, which _respond sends.
    protocol_version = "HTTP/1.1"
    server_version = "uptime-target/1.0"
    # Overwritten from --default-behaviour before serving starts, then only
    # read. A handler is instantiated per request, so this has to live on the
    # class rather than the instance.
    default_behaviour = DEFAULT_BEHAVIOUR

    def log_message(self, fmt, *args):
        pass  # your client is what we want to watch, not this server

    def do_GET(self):
        self._handle()

    def do_HEAD(self):
        self._handle()

    def do_POST(self):
        self._drain()
        if self._path() == "/_reset":
            with STATE_LOCK:
                OUTCOMES.clear()
                TARGETS.clear()
                FLAP_COUNTS.clear()
            return self._respond_json(200, {"reset": True})
        return self._respond_json(405, {"error": "method not allowed"})

    def _handle(self):
        path = self._path()
        if path == "/_stats":
            return self._respond_stats()
        if path == "/_reset":
            return self._respond_json(405, {"error": "use POST /_reset"})

        record_arrival(path)
        behaviour = self._behaviour_for(path)

        if behaviour == "fast":
            record_outcome(path, "fast_200")
            return self._respond(200, b"OK\n")

        if behaviour == "slow":
            delay = random.uniform(SLOW_MIN_S, SLOW_MAX_S)
            record_outcome(path, "slow_200")
            time.sleep(delay)
            return self._respond(200, f"Slow OK ({delay:.2f}s)\n".encode())

        if behaviour == "error":
            record_outcome(path, "error_500")
            return self._respond(500, b"Internal Server Error\n")

        if behaviour == "timeout":
            # A dropped packet or a firewall blackhole: no response for long
            # enough that any sane client has already given up.
            record_outcome(path, "hang")
            time.sleep(HANG_S)
            return self._respond(200, b"You should have timed out by now\n")

        # flap: FLAP_FAILURES 500s, then one 200, per target. Sits exactly on
        # the alert threshold, so it exercises both firing and resetting.
        with STATE_LOCK:
            attempt = FLAP_COUNTS[path]
            FLAP_COUNTS[path] = attempt + 1
        if attempt % (FLAP_FAILURES + 1) < FLAP_FAILURES:
            record_outcome(path, "error_500")
            return self._respond(500, b"Internal Server Error\n")
        record_outcome(path, "fast_200")
        return self._respond(200, b"Recovered\n")

    def _behaviour_for(self, path):
        for name in ("fast", "slow", "error", "timeout", "flap"):
            if path.startswith("/" + name):
                return name
        if self.default_behaviour != "mix":
            return self.default_behaviour

        # Rolled per request, not per target: a URL that is fine now can fail
        # on the next cycle, which is the point of monitoring it.
        chance = random.random()
        if chance < MIX_FAST_200:
            return "fast"
        if chance < MIX_SLOW_200:
            return "slow"
        if chance < MIX_ERROR_500:
            return "error"
        return "timeout"

    def _path(self):
        return self.path.split("?", 1)[0].rstrip("/") or "/"

    def _query(self):
        if "?" not in self.path:
            return {}
        pairs = (p.split("=", 1) for p in self.path.split("?", 1)[1].split("&") if p)
        return {k: (v[0] if v else "") for k, *v in pairs}

    def _respond_stats(self):
        query = self._query()
        with STATE_LOCK:
            snapshot = [(path, dict(state, outcomes=Counter(state["outcomes"])))
                        for path, state in TARGETS.items()]
            outcomes = dict(OUTCOMES)
            uptime = time.monotonic() - STARTED_AT

        wanted = query.get("path")
        if wanted:
            match = [(p, s) for p, s in snapshot if p == wanted]
            if not match:
                return self._respond_json(404, {"error": "no requests seen for that path"})
            return self._respond_json(200, target_summary(*match[0]))

        gaps = [s["gap_min"] for _, s in snapshot if s["gap_min"] is not None]
        maxes = [s["gap_max"] for _, s in snapshot if s["gap_max"] is not None]
        sums = sum(s["gap_sum"] for _, s in snapshot)
        counts = sum(s["gap_count"] for _, s in snapshot)
        body = {
            "uptime_s": round(uptime, 1),
            "requests": sum(s["requests"] for _, s in snapshot),
            "distinct_targets": len(snapshot),
            "targets_checked_once_only": sum(1 for _, s in snapshot if s["requests"] == 1),
            "outcomes": outcomes,
            "interval_s": {"min": round(min(gaps), 3) if gaps else None,
                           "max": round(max(maxes), 3) if maxes else None,
                           "mean": round(sums / counts, 3) if counts else None,
                           "targets_measured": len(gaps)},
        }
        if query.get("detail"):
            # Capped rather than dumping 50,000 objects; the flag says so.
            limit = 200
            body["targets"] = [target_summary(p, s) for p, s in sorted(snapshot)[:limit]]
            body["targets_truncated"] = len(snapshot) > limit
        return self._respond_json(200, body)

    def _drain(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)

    def _respond_json(self, status, body):
        self._respond(status, json.dumps(body).encode(), content_type="application/json")

    def _respond(self, status, body=b"", content_type="text/plain; charset=utf-8"):
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD" and body:
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            # Expected on /timeout: the client gave up long before we replied.
            self.close_connection = True


def main():
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--host", default="127.0.0.1",
                   help="bind address (default: loopback only)")
    p.add_argument("--port", type=int, default=8080)
    p.add_argument("--seed", type=int, default=42,
                   help="seeds the random mix; concurrency still makes the "
                        "per-target sequence non-reproducible")
    p.add_argument("--default-behaviour", choices=DEFAULT_BEHAVIOURS,
                   default=DEFAULT_BEHAVIOUR,
                   help="what unprefixed paths do (default: mix). Use 'fast' "
                        "when you want to run a full 50,000-URL cycle without "
                        "holding thousands of sockets open.")
    args = p.parse_args()

    random.seed(args.seed)

    UptimeTargetHandler.default_behaviour = args.default_behaviour

    server = ThreadingHTTPServer((args.host, args.port), UptimeTargetHandler)
    server.daemon_threads = True  # ctrl-c should not wait on a 15 s hang

    base = f"http://{args.host}:{args.port}"
    print(f"serving mock monitoring targets on {base}")
    print(f"unprefixed paths behave as: {args.default_behaviour}")
    print(f"  {base}/fast/<id>      200 immediately")
    print(f"  {base}/slow/<id>      200 after 5-9 s")
    print(f"  {base}/error/<id>     500")
    print(f"  {base}/timeout/<id>   hangs 15 s")
    print(f"  {base}/flap/<id>      500 x{FLAP_FAILURES} then 200, repeating")
    print(f"  {base}/<anything>     the weighted real-world mix")
    print(f"check yourself with GET {base}/_stats; ctrl-c to stop")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nstopped")


if __name__ == "__main__":
    main()
