"""
core.py
───────
Backward-compatible facade over the `sync_engine` package.

core.py used to BE the 2,480-line engine. It's now split into
sync_engine/ (see MODULARIZATION.md). This file exists only so existing
call sites — gui.py, threads.py, main.py, initiator.py, scl_handlers/* —
can keep doing `import core` and `core.whatever(...)` completely unchanged.

One subtlety, spelled out here rather than hidden: most names below are
re-exported once, explicitly, via `from sync_engine import ...` — safe for
functions and for containers (dicts/locks) that are only ever *mutated*,
never reassigned, so every importer keeps looking at the same object.

A few internal globals (like firebase_client._firebase_error) are instead
*rebound* with `global x; x = ...` inside the module that owns them. A
static `from sync_engine.firebase_client import _firebase_error` would
only capture the value at import time (forever ""), never the live value.
The __getattr__ below (PEP 562) forwards any attribute this module doesn't
already have to the submodule that actually owns it, live, on every access
— so `core._firebase_error` keeps working exactly like it did when
core.py was one file with one shared global namespace.
"""
from sync_engine import *  # noqa: F401,F403 — re-exports the full public surface (see sync_engine/__init__.py __all__)

from sync_engine import firebase_client as _firebase_client_module
from sync_engine import state as _state_module


def __getattr__(name):
    for _mod in (_firebase_client_module, _state_module):
        if hasattr(_mod, name):
            return getattr(_mod, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
