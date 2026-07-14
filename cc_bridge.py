"""
cc_bridge.py
============
Local-loopback IPC between Layer 1 (initiator.py) and Layer 2 (gui.py)
for Command Centre display data. See MPSAS_Command_Centre_Fix_Guide.md
§3.1-3.2 and CHANGES_v23.md.

WHY THIS EXISTS
---------------
Command Centre needs to show live telemetry + last-action state for
EVERY registered device, not just this one. Something has to keep that
in memory and something has to hold the Firebase listeners that feed
it. Putting that "something" inside main.py (Layer 2/3) used to mean
those listener threads shared main.py's GIL with the sync_engine
worker threads doing the actual file transfer -- more live threads in
that process means more GIL handoffs, which steals CPU slices from the
workers actually hashing/queuing/transferring files.

Layer 1 (initiator.py) already has its own Firebase connection and
already runs as its own OS process (a separate GIL entirely), so it's
the natural home for this instead. This module is the thin plumbing
that lets Layer 2 read Layer 1's in-memory snapshot without opening any
Firebase listeners of its own.

This is intentionally NOT Firebase: it's a `multiprocessing.connection`
socket on localhost, so this hop never leaves the machine and costs
essentially nothing.

SHAPE OF THE SNAPSHOT
----------------------
A dict: { device_name: {"telemetry": {...}, "current_task": {...},
"gui_control": {...}} }, one entry per device that has ever reported
telemetry or a command. Any of the three inner values may be `{}` if
that node has never been written for that device.

Nothing in this file imports sync_engine, core, or threads. It talks
to neither Firebase nor thread_manager -- purely a local pipe.
"""

from multiprocessing.connection import Listener, Client

HOST = "localhost"
PORT = 6047                       # arbitrary, chosen to avoid common local dev ports
AUTHKEY = b"mpsas-cc-bridge-v23"  # local-machine-only auth, not a security boundary


def run_state_server(get_state_snapshot, log=None):
    """Blocking. Call this on its own daemon thread from initiator.py.

    get_state_snapshot -- zero-arg callable returning the current
    snapshot dict (must be picklable -- plain dicts/lists/str/bool/
    numbers only, which is exactly what Firebase event.data gives us).

    One connection per request: a client connects, gets one snapshot,
    the connection closes. This is a "poll a value" pattern, not a
    persistent stream -- simplest thing that can't get out of sync and
    can't leak sockets if a client dies mid-read.
    """
    try:
        listener = Listener((HOST, PORT), authkey=AUTHKEY)
    except OSError as e:
        if log:
            log.error(f"[CCBridge:Server] could not bind {HOST}:{PORT} — "
                      f"is another instance already running? ({e})", exc_info=True)
        return

    if log:
        log.info(f"[CCBridge:Server] listening on {HOST}:{PORT}")

    while True:
        conn = None
        try:
            conn = listener.accept()
            conn.send(get_state_snapshot())
        except Exception as e:
            if log:
                log.warning(f"[CCBridge:Server] request failed: {e}")
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass


def fetch_state(log=None):
    """Client side (gui.py). Returns the snapshot dict, or None if
    Layer 1's bridge isn't reachable (e.g. initiator.py not running,
    or this is an old install without the bridge yet) -- callers
    should treat None as 'data unavailable right now', not as 'zero
    devices registered'.
    """
    conn = None
    try:
        conn = Client((HOST, PORT), authkey=AUTHKEY)
        return conn.recv()
    except Exception as e:
        if log:
            log.warning(f"[CCBridge:Client] Layer 1 bridge unavailable: {e}")
        return None
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
