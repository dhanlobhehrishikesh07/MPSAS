"""
auto_6d4_gui.py  -  driver for checks 1, 2, 3a, 3b of the 6D-4 kit.

Runs the REAL window (gui.App) with the REAL engine, under a real Tk mainloop.
A worker thread plays the part of the person: it presses Stop / Force stop / X by
calling the same handlers the buttons call, and it measures how fast the Tk thread
answers (if the window froze, the answer time would be long).

Usage (started by auto_6d4.py, not by hand):
    python auto_6d4_gui.py <1|2|3a|3b> <big_file_name> <log_offset>
Writes auto_results\\check_<id>.json
"""
import json, os, re, sys, threading, time, traceback
from datetime import datetime
from pathlib import Path

APP = Path(__file__).resolve().parent
os.chdir(APP)
sys.path.insert(0, str(APP))

CHECK, FNAME, LOG_OFFSET = sys.argv[1], sys.argv[2], int(sys.argv[3])
OUT = APP / "auto_results"; OUT.mkdir(exist_ok=True)
LOG = APP / "logs" / "server_debug.log"

res = {"check": CHECK, "pass": False, "notes": [], "pressed": None, "offline": None,
       "seconds": None, "details": {}}
prompts = []


def clock(t=None):
    return datetime.fromtimestamp(t or time.time()).strftime("%H:%M:%S")


def log_has(text):
    try:
        with open(LOG, "rb") as f:
            f.seek(LOG_OFFSET if LOG.stat().st_size >= LOG_OFFSET else 0)
            return text in f.read().decode("utf-8", "replace")
    except Exception:
        return False


import gui                      # noqa: E402  (real window)
import tkinter                  # noqa: E402

answers = {"1": [True], "2": [True], "3a": [True, False], "3b": [True, True]}[CHECK]


def fake_ask(title, message=None, **k):
    a = answers.pop(0) if answers else True
    prompts.append({"title": title, "message": message, "answer": a, "at": clock()})
    return a


gui.messagebox.askyesno = fake_ask
gui.messagebox.showwarning = lambda *a, **k: prompts.append({"warning": a})
gui.messagebox.showerror = lambda *a, **k: prompts.append({"error": a})

app = gui.App()


def on_tk(fn, timeout=30):
    box, ev = {}, threading.Event()

    def run():
        try:
            box["v"] = fn()
        except BaseException as e:           # noqa: BLE001
            box["e"] = e
        ev.set()
    app.after(0, run)
    if not ev.wait(timeout):
        raise TimeoutError(f"Tk thread did not answer within {timeout}s (window frozen?)")
    if "e" in box:
        raise box["e"]
    return box.get("v")


def alive():
    try:
        on_tk(lambda: app.winfo_exists(), 3)
        return True
    except Exception:
        return False


def label():
    return on_tk(lambda: app._lbl_srv.cget("text"))


def st(widget_name):
    return on_tk(lambda: str(getattr(app, widget_name).cget("state")))


def force_shown():
    return bool(on_tk(lambda: app._force_shown))


def wait_upload(timeout=150):
    end = time.time() + timeout
    while time.time() < end:
        if log_has(FNAME):
            time.sleep(10)                   # let the transfer really get going
            return True
        time.sleep(1)
    return False


def start_engine():
    time.sleep(6)                            # background Firebase init
    on_tk(app._start)
    time.sleep(2)
    up = wait_upload()
    res["details"]["upload_seen_in_log"] = up
    if not up:
        res["notes"].append("The big file never showed in the log, so no upload was in flight.")
    return up


def screenshot(name):
    try:
        from PIL import ImageGrab
        x, y, w, h = on_tk(lambda: (app.winfo_rootx(), app.winfo_rooty(),
                                    app.winfo_width(), app.winfo_height()))
        ImageGrab.grab(bbox=(x, y, x + w, y + h)).save(OUT / name)
        res["details"]["screenshot"] = name
    except Exception as e:
        res["details"]["screenshot"] = f"not taken ({e})"


def files_left(text):
    m = re.search(r"(\d+) file\(s\) left", text or "")
    return int(m.group(1)) if m else None


def watch_drain(limit_s, shot=None):
    """Sample the window every 0.2 s until OFFLINE or the limit."""
    t0 = time.time()
    s = {"max_latency_s": 0.0, "closing_seen": False, "offline_early": False,
         "first_closing": None, "labels": [], "btns_ok": None, "force_ok": None}
    last_lbl, shot_done = None, False
    while time.time() - t0 < limit_s:
        a = time.perf_counter()
        try:
            lbl = label()
        except Exception as e:
            s["notes"] = f"window stopped answering: {e}"; break
        lat = time.perf_counter() - a
        s["max_latency_s"] = max(s["max_latency_s"], lat)
        if lbl != last_lbl:
            s["labels"].append(f"{clock()}  {lbl}"); last_lbl = lbl
        if "CLOSING" in lbl:
            if not s["closing_seen"]:
                s["closing_seen"] = True
                s["first_closing"] = lbl
                s["btns_ok"] = (st("_btn_start") == "disabled" and st("_btn_stop") == "disabled")
                s["force_ok"] = force_shown()
            if shot and not shot_done and time.time() - t0 > 8:
                screenshot(shot); shot_done = True
        if "OFFLINE" in lbl:
            if not s["closing_seen"]:
                s["offline_early"] = True
            s["offline_at"] = time.time()
            break
        time.sleep(0.2)
    return s


def scenario():
    if CHECK == "1":
        start_engine()
        t = time.perf_counter(); res["pressed"] = clock(); t_press = time.time()
        on_tk(app._stop, 60)
        click_s = time.perf_counter() - t
        w = watch_drain(120, shot="check1_window_during_drain.png")
        off = w.get("offline_at")
        res["offline"] = clock(off) if off else None
        res["seconds"] = round(off - t_press, 1) if off else None
        fl = files_left(w.get("first_closing"))
        res["details"].update(click_returned_s=round(click_s, 2), max_window_latency_s=round(w["max_latency_s"], 2),
                              first_closing_label=w.get("first_closing"), files_left_at_first=fl,
                              start_stop_greyed=w["btns_ok"], force_button_shown=w["force_ok"],
                              label_changes=w["labels"])
        ended_ok = bool(off) and st("_btn_start") == "normal" and not force_shown()
        res["details"]["start_usable_force_hidden_at_end"] = ended_ok
        ok = (click_s < 0.5 and w["closing_seen"] and not w["offline_early"] and w["btns_ok"]
              and w["force_ok"] and w["max_latency_s"] < 1.5 and ended_ok
              and res["seconds"] is not None and res["seconds"] <= 85)
        if fl is not None and fl < 1:
            ok = False; res["notes"].append("INVALID: 0 files were left at Stop, so no upload was in flight.")
        res["pass"] = bool(ok)
        res["observed"] = (f"Stop returned in {click_s:.2f}s, window answered within {w['max_latency_s']:.2f}s, "
                           f"label '{w.get('first_closing')}', OFFLINE after {res['seconds']}s.")

    elif CHECK == "2":
        start_engine()
        on_tk(app._stop, 60)
        time.sleep(5)
        shown = force_shown()
        res["pressed"] = clock(); t_press = time.time()
        on_tk(app._on_force_click, 30)
        txt = on_tk(lambda: app._btn_force.cget("text")) if shown else None
        w = watch_drain(60)
        off = w.get("offline_at")
        res["offline"] = clock(off) if off else None
        res["seconds"] = round(off - t_press, 1) if off else None
        res["details"].update(force_button_shown_before_click=shown, button_text_after_click=txt,
                              confirm_prompt=[p for p in prompts if p.get("title") == "Force stop"])
        res["pass"] = bool(shown and off and res["seconds"] <= 25 and txt and "Forcing" in txt
                           and log_has("[ThreadManager:Force]"))
        res["observed"] = f"Force stop button {'shown' if shown else 'NOT shown'}, text '{txt}', OFFLINE {res['seconds']}s after the click."

    elif CHECK == "3a":
        start_engine()
        res["pressed"] = clock(); t_press = time.time()
        on_tk(app._on_close, 30)
        time.sleep(20)
        a1, lbl = alive(), (label() if alive() else "")
        closing = "CLOSING" in lbl
        on_tk(app._on_close, 30)                      # second X, answer No
        time.sleep(2)
        a2 = alive()
        second = [p for p in prompts if "Still closing" in str(p.get("message"))]
        end = time.time() + 120; exit_at = None
        while time.time() < end:
            if not alive():
                exit_at = time.time(); break
            time.sleep(0.5)
        res["offline"] = clock(exit_at) if exit_at else None
        res["seconds"] = round(exit_at - t_press, 1) if exit_at else None
        res["details"].update(alive_after_20s=a1, label_after_20s=lbl, alive_after_second_X_No=a2,
                              second_prompt_seen=bool(second), prompts=prompts)
        res["pass"] = bool(a1 and closing and a2 and second and exit_at and log_has("[GUI:Close] waiting for the stop"))
        res["observed"] = (f"window alive at 20s with '{lbl}', still alive after 2nd X (No), "
                           f"exited by itself after {res['seconds']}s.")

    elif CHECK == "3b":
        start_engine()
        on_tk(app._on_close, 30)
        time.sleep(20)
        a1 = alive()
        res["pressed"] = clock(); t_press = time.time()
        on_tk(app._on_close, 30)                      # second X, answer Yes = force
        end = time.time() + 40; exit_at = None
        while time.time() < end:
            if not alive():
                exit_at = time.time(); break
            time.sleep(0.3)
        res["offline"] = clock(exit_at) if exit_at else None
        res["seconds"] = round(exit_at - t_press, 1) if exit_at else None
        res["details"].update(alive_before_second_X=a1, prompts=prompts)
        res["pass"] = bool(a1 and exit_at and res["seconds"] <= 30 and log_has("[GUI:Close] application closing"))
        res["observed"] = f"2nd X answered Yes: window exited {res['seconds']}s later."


def worker():
    try:
        scenario()
    except BaseException:                    # noqa: BLE001
        res["notes"].append("driver error: " + traceback.format_exc())
    finally:
        try:
            if alive():
                on_tk(app.destroy, 10)
        except Exception:
            pass


t = threading.Thread(target=worker, daemon=True)
t.start()
try:
    app.mainloop()
except Exception:
    pass
t.join(timeout=30)
(OUT / f"check_{CHECK}.json").write_text(json.dumps(res, indent=2, default=str), encoding="utf-8")
os._exit(0)
