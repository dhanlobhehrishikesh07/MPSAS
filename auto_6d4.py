"""
auto_6d4.py  -  one-step run of the whole 6D-4 Windows kit.

    python auto_6d4.py "D:\\YOUR_PROJECT_FOLDER" [--size-gb 3] [--checks 1,2,3a,3b,4,5]

What it does, in order:
  * sets Drain to 60 s (restored at the end)
  * for every check makes a fresh big file in your project folder
  * checks 1, 2, 3a, 3b : starts the real window and presses Stop / Force stop / X
  * checks 4, 5         : starts Layer 1 (initiator.py), starts the engine remotely,
                          then sends Force Shutdown / Force Restart through Firebase
  * writes auto_results\\REPORT_6D4_<time>.md and AUTO_6D4_RESULTS_<time>.zip
Needs the same files as the normal app (serviceAccountKey.json etc.) next to it.
"""
import argparse, json, os, re, shutil, subprocess, sys, time, traceback, zipfile
from datetime import datetime
from pathlib import Path

APP = Path(__file__).resolve().parent
os.chdir(APP); sys.path.insert(0, str(APP))
LOG = APP / "logs" / "server_debug.log"
OUT = APP / "auto_results"
SETTINGS = APP / "engine_settings.json"
SETTINGS_BAK = APP / "engine_settings.json.bak_6d4"
PATTERN = re.compile(r"Closer|DrainWait|ThreadManager:Stop|ThreadManager:Force|Lifecycle\]|"
                     r"ShutdownInstance|GUI:Stop|GUI:Close|Pending\]")
TERMINAL = {"success", "completed", "failed"}
DRAIN_S = 60


def clock(t=None):
    return datetime.fromtimestamp(t or time.time()).strftime("%H:%M:%S")


def say(msg):
    print(f"[{clock()}] {msg}", flush=True)


# ── log helpers ──────────────────────────────────────────────────────────────
def log_size():
    try:
        return LOG.stat().st_size
    except Exception:
        return 0


def log_text(offset):
    try:
        with open(LOG, "rb") as f:
            f.seek(offset if LOG.stat().st_size >= offset else 0)
            return f.read().decode("utf-8", "replace")
    except Exception:
        return ""


def log_lines(offset, last=60):
    return [l for l in log_text(offset).splitlines() if PATTERN.search(l)][-last:]


# ── settings / files ─────────────────────────────────────────────────────────
def set_drain():
    if SETTINGS.exists() and not SETTINGS_BAK.exists():
        shutil.copy2(SETTINGS, SETTINGS_BAK)
    cur = {}
    try:
        cur = json.loads(SETTINGS.read_text(encoding="utf-8"))
    except Exception:
        pass
    cur.update({"drain_mode": "seconds", "drain_deadline_s": DRAIN_S})
    SETTINGS.write_text(json.dumps(cur, indent=2), encoding="utf-8")


def restore_settings():
    try:
        if SETTINGS_BAK.exists():
            shutil.move(str(SETTINGS_BAK), str(SETTINGS))
        elif SETTINGS.exists():
            SETTINGS.unlink()
    except Exception as e:
        say(f"could not restore engine_settings.json: {e}")


def make_big(project, name, size):
    p = Path(project) / name
    r = subprocess.run(["fsutil", "file", "createnew", str(p), str(size)],
                       capture_output=True, text=True) if os.name == "nt" else None
    if r is None or r.returncode != 0:
        with open(p, "wb") as f:
            f.truncate(size)
    return p


def remove_big(project):
    for f in Path(project).glob("big_test_6D*.bin"):
        try:
            f.unlink()
        except Exception as e:
            say(f"could not delete {f}: {e}")


# ── Firebase ─────────────────────────────────────────────────────────────────
DEV = None


def fb_init():
    global DEV
    import core
    if not core.init_firebase():
        raise SystemExit("Firebase did not start. Check serviceAccountKey.json is next to this file.")
    DEV = core.get_device_name()
    say(f"Firebase ready, device = {DEV}")


def node(path):
    from firebase_admin import db
    try:
        return db.reference(path).get()
    except Exception as e:
        say(f"firebase read {path} failed: {e}")
        return None


def send(action):
    import command_center, system_actions
    command_center.send_command(action, [DEV], DEV, issued_by="auto_6d4")
    leaf = system_actions.path_of(action)
    n = node(f"/System_Commands/{DEV}/{leaf}") or {}
    return leaf, n.get("cmd_id")


def wait_cmd(leaf, cmd_id, timeout):
    end = time.time() + timeout
    last = {}
    while time.time() < end:
        n = node(f"/System_Commands/{DEV}/{leaf}") or {}
        last = n
        if n.get("status") in TERMINAL and (not cmd_id or n.get("cmd_id") in (None, cmd_id)):
            return n
        time.sleep(1)
    return last


# ── Layer 1 ──────────────────────────────────────────────────────────────────
def start_layer1(offset):
    flags = getattr(subprocess, "CREATE_NEW_CONSOLE", 0)
    p = subprocess.Popen([sys.executable, "initiator.py"], cwd=str(APP), creationflags=flags)
    end = time.time() + 120
    while time.time() < end:
        if "[GUI:Init] GUI ready" in log_text(offset):
            time.sleep(3)
            return p
        if p.poll() is not None:
            raise RuntimeError("initiator.py exited while starting")
        time.sleep(1)
    raise RuntimeError("Layer 1 started but the window never came up (no 'GUI ready' in log in 120 s)")


def wait_upload(offset, fname, timeout=150):
    end = time.time() + timeout
    while time.time() < end:
        if fname in log_text(offset):
            time.sleep(10)
            return True
        time.sleep(1)
    return False


# ── checks 4 and 5 ───────────────────────────────────────────────────────────
def remote_check(cid, action, project, size):
    res = {"check": cid, "pass": False, "notes": [], "details": {}}
    fname = f"big_test_6D_c{cid}.bin"
    remove_big(project); make_big(project, fname, size)
    off = log_size()
    p = None
    try:
        p = start_layer1(off)
        leaf, cid_start = send("start_server_instance")
        n = wait_cmd(leaf, cid_start, 90)
        res["details"]["engine_start_result"] = n.get("status")
        up = wait_upload(off, fname)
        res["details"]["upload_seen_in_log"] = up
        if not up:
            res["notes"].append("INVALID: the big file never showed in the log, so no upload was in flight.")
        off2 = log_size()
        t_press = time.time(); res["pressed"] = clock(t_press)
        leaf, cid_cmd = send(action)
        progress, final, gone_at = [], {}, None
        end = t_press + 260
        while time.time() < end:
            n = node(f"/System_Commands/{DEV}/{leaf}") or {}
            if n.get("status") in TERMINAL and n.get("cmd_id") in (None, cid_cmd):
                final = n
            prog = node(f"/System_Commands/{DEV}/gui_control/progress")
            if prog and (not progress or progress[-1][1] != prog):
                progress.append((round(time.time() - t_press), prog))
            if action == "force_shutdown":
                if p.poll() is not None:
                    gone_at = time.time(); break
            else:
                t = log_text(off2)
                if "[GUI:Init] GUI ready" in t and t.count("[GUI:Start]") >= 1 and final:
                    gone_at = time.time(); break
                if final and final.get("status") == "failed":
                    gone_at = time.time(); break
            time.sleep(2)
        res["offline"] = clock(gone_at) if gone_at else None
        res["seconds"] = round(gone_at - t_press, 1) if gone_at else None
        text = log_text(off2)
        res["details"].update(command_result=final, progress_samples=progress[:30])
        drain_logged = "[SCL:DrainWait] Layer 3 stop sent" in text
        stopped_logged = bool(re.search(r"\[SCL:DrainWait\] Layer 3: (stopped|forced)|Layer 3: stopped in", text))
        shut_logged = "ShutdownInstance" in text
        res["details"].update(drainwait_logged=drain_logged, layer3_stopped_logged=stopped_logged,
                              shutdown_instance_logged=shut_logged)
        if action == "force_shutdown":
            waited_ok = res["seconds"] is not None and 20 <= res["seconds"] <= 120
            res["pass"] = bool(up and drain_logged and stopped_logged and shut_logged and waited_ok)
            res["observed"] = (f"guard waited {res['seconds']}s (old behaviour: killed at 15 s); "
                               f"result: {final.get('result_msg') or 'see log lines'}")
        else:
            picked = (fname in text.split("[GUI:Init] GUI ready")[-1]) or ("[Pending]" in text)
            res["details"]["unfinished_file_picked_up_again"] = picked
            res["pass"] = bool(up and drain_logged and shut_logged and gone_at and picked)
            res["observed"] = (f"window back and engine restarted after {res['seconds']}s; "
                               f"file picked up again: {picked}; result: {final.get('result_msg') or 'see log lines'}")
        res["log_lines"] = log_lines(off)
    except Exception:
        res["notes"].append("driver error: " + traceback.format_exc())
        res["log_lines"] = log_lines(off)
    finally:
        remove_big(project)
        try:                                   # leave nothing running
            send("force_shutdown")
            for _ in range(70):
                if p is None or p.poll() is not None:
                    break
                time.sleep(2)
        except Exception:
            pass
        if p is not None and p.poll() is None:
            p.kill()
        time.sleep(3)
    return res


def gui_check(cid, project, size):
    fname = f"big_test_6D_c{cid}.bin"
    remove_big(project); make_big(project, fname, size)
    off = log_size()
    jf = OUT / f"check_{cid}.json"
    if jf.exists():
        jf.unlink()
    try:
        subprocess.run([sys.executable, "auto_6d4_gui.py", cid, fname, str(off)], cwd=str(APP), timeout=420)
    except subprocess.TimeoutExpired:
        say(f"check {cid} timed out")
    remove_big(project)
    try:
        res = json.loads(jf.read_text(encoding="utf-8"))
    except Exception:
        res = {"check": cid, "pass": False, "notes": ["driver wrote no result (it crashed or timed out)"],
               "details": {}}
    res["log_lines"] = log_lines(off)
    return res


# ── report ───────────────────────────────────────────────────────────────────
TITLES = {"1": "Stop does not freeze the window", "2": "Force stop button",
          "3a": "Closing the window (X) during a drain - answer No the 2nd time",
          "3b": "Closing the window (X) during a drain - answer Yes the 2nd time",
          "4": "Force Shutdown from Command Centre during a transfer",
          "5": "Force Restart during a transfer"}


def write_report(results, stamp):
    OUT.mkdir(exist_ok=True)
    L = [f"# 6D-4 automatic run  -  {stamp}", "",
         f"Device: {DEV or '(not read)'}   Drain: {DRAIN_S} s", "",
         "| Check | Result | Pressed | OFFLINE / done | Seconds |", "|---|---|---|---|---|"]
    for r in results:
        L.append(f"| {r['check']}. {TITLES.get(r['check'], '')} | **{'PASS' if r['pass'] else 'FAIL'}** | "
                 f"{r.get('pressed') or '-'} | {r.get('offline') or '-'} | {r.get('seconds') or '-'} |")
    L += ["", "Not covered: how the window LOOKS (see the screenshot), and the 'cut at the limit' path.", ""]
    for r in results:
        L += [f"## Check {r['check']}  -  {TITLES.get(r['check'], '')}  -  {'PASS' if r['pass'] else 'FAIL'}", "",
              f"What was seen: {r.get('observed', '(no observation recorded)')}", ""]
        for n in r.get("notes", []):
            L.append(f"NOTE: {n}")
        L += ["", "Details:", "```", json.dumps(r.get("details", {}), indent=2, default=str), "```", "",
              "Log lines (same filter as the kit):", "```", *r.get("log_lines", []), "```", ""]
    path = OUT / f"REPORT_6D4_{stamp}.md"
    path.write_text("\n".join(L), encoding="utf-8")
    zpath = APP / f"AUTO_6D4_RESULTS_{stamp}.zip"
    with zipfile.ZipFile(zpath, "w", zipfile.ZIP_DEFLATED) as z:
        for f in OUT.iterdir():
            if f.is_file() and f.suffix in (".md", ".json", ".png"):
                z.write(f, f.name)
    return path, zpath


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("project")
    ap.add_argument("--size-gb", type=float, default=3.0)
    ap.add_argument("--checks", default="1,2,3a,3b,4,5")
    a = ap.parse_args()
    project = a.project.strip('"')
    if not Path(project).is_dir():
        raise SystemExit(f"Project folder not found: {project}")
    size = int(a.size_gb * 1024 ** 3)
    wanted = [c.strip() for c in a.checks.split(",")]
    OUT.mkdir(exist_ok=True)
    stamp = datetime.now().strftime("%Y-%m-%d_%H%M")
    results = []
    set_drain()
    try:
        fb_init()
        for cid in wanted:
            say(f"=== check {cid}: {TITLES.get(cid)} ===")
            r = remote_check(cid, "force_shutdown" if cid == "4" else "force_restart_server", project, size) \
                if cid in ("4", "5") else gui_check(cid, project, size)
            results.append(r)
            say(f"check {cid}: {'PASS' if r['pass'] else 'FAIL'}  {r.get('observed', '')}")
            time.sleep(5)
    finally:
        restore_settings()
        remove_big(project)
        report, zpath = write_report(results, stamp)
        say(f"report : {report}")
        say(f"send me: {zpath}")


if __name__ == "__main__":
    main()
