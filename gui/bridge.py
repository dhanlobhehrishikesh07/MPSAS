"""
gui/bridge.py
─────────────
sync_engine/state.py calls exactly two things on whatever object gets
passed to core.set_gui_root(root):

    _gui_root.after(0, _gui_callback)

...from arbitrary background threads (watcher threads, stream workers,
janitor, etc). That is a Tkinter API. sync_engine is explicitly off-limits
to edit (see project rules — must not touch anything that could affect
the 11k files/hr throughput), so instead of changing the caller, this
module gives Qt an object that honors the exact same contract:
a `.after(delay_ms, callback, *args)` method that is safe to call from
ANY thread and always runs `callback` on the Qt GUI thread after
`delay_ms` milliseconds.

This is the ONLY bridge code the sync engine's GUI hook needs. Everything
else in the new gui/ package talks to Qt natively (signals/slots), this
class exists purely for backward compatibility with sync_engine's existing,
unmodified call site.
"""
from PySide6 import QtCore


class TkCompatScheduler(QtCore.QObject):
    """Mixin-style helper object providing a thread-safe .after().

    Usage: instantiate once on the GUI thread, pass the instance itself
    (or delegate .after through a host object, see App) to
    core.set_gui_root(). Any thread may call .after(); the callback is
    guaranteed to run on the Qt main/GUI thread.
    """

    _schedule = QtCore.Signal(int, object)

    def __init__(self):
        super().__init__()
        # Qt::QueuedConnection is what makes this thread-safe: when the
        # emitting thread differs from this object's own thread (the GUI
        # thread), Qt automatically queues the call onto that thread's
        # event loop instead of running it inline.
        self._schedule.connect(self._on_schedule, QtCore.Qt.QueuedConnection)

    def after(self, delay_ms: int, callback, *args):
        """Tkinter-compatible .after(): schedule callback(*args) to run
        once, delay_ms from now, on the GUI thread. Safe from any thread.
        """
        bound = (lambda: callback(*args)) if args else callback
        if QtCore.QThread.currentThread() is self.thread():
            QtCore.QTimer.singleShot(delay_ms, bound)
        else:
            self._schedule.emit(delay_ms, bound)

    @QtCore.Slot(int, object)
    def _on_schedule(self, delay_ms, bound_callback):
        QtCore.QTimer.singleShot(delay_ms, bound_callback)


def run_bg(fn, on_done=None, on_error=None, scheduler: TkCompatScheduler = None):
    """Run fn() on a plain daemon thread (same pattern the old gui.py used
    everywhere for Firebase/network calls) and marshal the result back to
    the GUI thread via `scheduler.after(0, ...)`.

    This is a thin convenience wrapper, not a new concurrency model — it
    keeps the same "background thread does I/O, GUI thread only ever
    touches widgets" discipline the v22 code already had in most places,
    just applied consistently everywhere in v23.
    """
    import threading

    def _worker():
        try:
            result = fn()
        except Exception as e:  # noqa: BLE001 — surfaced to on_error
            if on_error and scheduler:
                scheduler.after(0, on_error, e)
            return
        if on_done and scheduler:
            scheduler.after(0, on_done, result)

    t = threading.Thread(target=_worker, daemon=True)
    t.start()
    return t
