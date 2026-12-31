"""A5 part 8: fault and property checks for config, lifecycle, drive_client, firebase_client.
Run from the repository root (needs hypothesis, psutil, firebase-admin, google-api-python-client)."""
import logging, sys, threading, time
sys.dont_write_bytecode = True
sys.path.insert(0, ".")
import debug_logger
debug_logger.logger.setLevel(logging.CRITICAL + 1)
import httplib2
from hypothesis import given, settings, strategies as st
from googleapiclient.errors import HttpError
from firebase_admin import db
from sync_engine import config, lifecycle, drive_client, firebase_client as fc

print("--- config")
@settings(max_examples=300, deadline=None, database=None, derandomize=True)
@given(st.from_regex(r"[a-z][a-z0-9-]{0,20}", fullmatch=True))
def key(slug):
    for url in ("https://%s-default-rtdb.firebaseio.com/" % slug, "https://%s.firebaseio.com" % slug):
        assert config._derive_fleet_pool_key(url) == slug.removesuffix("-default-rtdb")
key(); print("PASS fleet pool key from URL")

print("--- Drive upload of one chunk, one injected fault per call")
drive_client.time.sleep = lambda s: None
def upload(exc):
    calls = []
    class S:
        def files(self): return self
        def create(self, **k): return self
        def execute(self):
            calls.append(1)
            if len(calls) == 1: raise exc
            return {"id": "ok"}
    return drive_client.drive_upload_chunk(S(), b"abc", "n"), len(calls)
def http(code, reason):
    body = ('{"error":{"errors":[{"reason":"%s"}],"code":%d}}' % (reason, code)).encode()
    return HttpError(httplib2.Response({"status": code}), body)
for label, exc in [("429", http(429, "rateLimitExceeded")), ("503", http(503, "backendError")),
                   ("403 userRateLimitExceeded", http(403, "userRateLimitExceeded")),
                   ("connection reset", ConnectionResetError("reset")),
                   ("connection aborted (WinError 10053 text)", ConnectionAbortedError("[WinError 10053] An established connection was aborted")),
                   ("name lookup failed", httplib2.ServerNotFoundError("Unable to find the server at www.googleapis.com"))]:
    result, n = upload(exc)
    print(f"{label}: result={result} attempts={n}")

print("--- device name from the install folder, checked by firebase_admin's own path rule")
import pathlib, socket
for folder in ("MPSAS", "MPSAS v2.1", "MPSAS [new]", "MPSAS#2"):
    fc.APP_DIR, fc._DEVICE_NAME = pathlib.Path("/x") / folder, ""
    path = "ProjectSync/p/checkpoints/" + fc.get_device_name()
    try: db._parse_path(path); verdict = "accepted"
    except ValueError: verdict = "REJECTED"
    print(f"folder {folder!r}: {verdict}")

print("--- server time probe when the write fails")
class Ref:
    def set(self, d): raise ConnectionError("write failed")
    def get(self): return {"ts": 1000}
fc._fb_ref = lambda p: Ref()
print("write fails, node holds an old value 1000 -> returns", fc._fb_server_now_ms())

print("--- writes and transaction when Firebase raises")
class Bad:
    def set(self, d): raise ConnectionError("x")
    update = push = set
    def delete(self): raise ConnectionError("x")
    def transaction(self, f): raise ConnectionError("x")
fc._fb_ref = lambda p: Bad()
print("set:", fc._fb_set("a", 1), "| update:", fc._fb_update("a", {}), "| delete:", fc._fb_delete("a"),
      "| transaction:", fc._fb_transaction("a", lambda v: v))

print("--- lifecycle drain with fake pools")
class P:
    def __init__(self, busy): self.name, self.active_count, self.queued_count = "p", busy, 0
pool = P(1)
lifecycle._pools = lambda: ([pool], [])
print("busy, deadline 0.3 s:", lifecycle.drain_top_level(deadline_s=0.3)["result"])
ev = threading.Event(); ev.set()
print("busy, force set:", lifecycle.drain_top_level(force_event=ev)["result"])
print("busy, stall guard 0.3 s:", lifecycle.drain_top_level(stall_guard_s=0.3)["result"])
threading.Timer(0.2, lambda: setattr(pool, "active_count", 0)).start()
print("finishes while waiting:", lifecycle.drain_top_level(deadline_s=5)["result"])
pool.active_count = 1
print("hard stage with a stuck task:", lifecycle.hard_stage(grace_s=0.2)["stragglers"])
