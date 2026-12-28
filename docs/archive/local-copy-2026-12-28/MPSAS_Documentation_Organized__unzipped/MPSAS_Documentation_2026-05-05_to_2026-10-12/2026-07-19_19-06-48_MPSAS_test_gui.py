
"""
MPSAS Test Data Studio
=======================
Standalone GUI for MPSAS Section 7 real-hardware verification (see
MPSAS_Section7_Real_Hardware_Verification_Checklist.docx, Section 3).

Run:
    python mpsas_test_gui.py

No external dependencies — stdlib only (tkinter, hashlib, json, os).

WHAT IT GENERATES (Section 3 of the checklist)
-------------------------------------------------
  small_file_burst/       Test #1 — small-file burst baseline
                           (many small files; count sized to run
                           several minutes at your target files/hour)

  huge_single_payload/    Test #2 — ONE single huge file, exactly as
                           the checklist specifies ("Huge single-
                           payload"). This is the file that exercises
                           LARGE_PAYLOAD_SEMAPHORE / BASELINE_MBPS_LARGE
                           behavior for one large transfer.

  large_file_burst/       Extra: several (default 5) relatively smaller
                           "huge" files — NOT one of the checklist's 8
                           numbered tests by itself, but useful for
                           stress-testing concurrent large-payload
                           handling, and can be combined with
                           small_file_burst/ to build Test #3 (mixed
                           workload) or a fleet-style concurrent-large
                           scenario. Clearly kept separate from
                           huge_single_payload/ so you don't confuse
                           the two.

  mixed_workload/          Test #3 — mixed workload. A self-contained
                           copy of a small-file burst PLUS a huge
                           single-payload file, generated together and
                           tagged in the receipt as one Test #3
                           dataset. Point your real transfer at this
                           folder (as a single concurrent run) instead
                           of running small_file_burst/ and
                           huge_single_payload/ separately — that's
                           what makes it an actual mixed-workload test
                           rather than two sequential ones. Optional;
                           only generated if enabled in Settings.

  receipt.json             Manifest: sha256 + size for every file in
                           all folders above, plus the settings
                           used to generate them.

  receipt.sha256           Same data in plain `sha256sum -c` format.

WHAT VERIFY DOES
-----------------
Given a receipt.json and a destination folder (where your real MPSAS
transfer/sync landed the files), it re-hashes everything found there,
compares it file-by-file against the receipt, and reports:
  - presence (missing / extra files)
  - checksum accuracy (100% match required)
  - measured files/hour for the small-file burst, checked against the
    checklist's 9,000-11,000 files/hour band
  - measured MB/s for huge_single_payload and large_file_burst (report
    only — BASELINE_MBPS_LARGE is calibrated live per-device by MPSAS
    itself, so there's no fixed pass/fail number to check this against
    from outside; compare the reported figure to what your own run
    logged)

WHAT THIS TOOL DOES NOT DO
----------------------------
It cannot verify gate-starvation behavior, AIMD climb behavior, probe
scheduling, or any of the log-based checks in Sections 4-6 of the
checklist (those require reading server_debug.log, not file hashes).
Use this tool for the throughput/accuracy/checksum parts of Section 3
and the final Section 7 sign-off table; cross-check gate behavior in
the log separately.
"""

import hashlib
import json
import os
import queue
import random
import threading
import time
import tkinter as tk
from datetime import datetime, timezone
from pathlib import Path
from tkinter import ttk, filedialog, messagebox

# ─────────────────────────────────────────────────────────────────────────
# Core logic (no GUI dependency — safe to reuse from a script if needed)
# ─────────────────────────────────────────────────────────────────────────

CHUNK_BYTES = 10 * 1024 * 1024  # 10 MB — matches sync_engine's CHUNK_SIZE
RATE_TARGET_LOW = 9000
RATE_TARGET_HIGH = 11000


class Cancelled(Exception):
    pass


def _write_random_file(path: Path, size_bytes: int, cancel_event: threading.Event) -> str:
    h = hashlib.sha256()
    remaining = size_bytes
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "wb") as f:
        while remaining > 0:
            if cancel_event.is_set():
                raise Cancelled()
            n = min(CHUNK_BYTES, remaining)
            block = os.urandom(n)
            f.write(block)
            h.update(block)
            remaining -= n
    return h.hexdigest()


def _sha256_of_file(path: Path, cancel_event: threading.Event) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            if cancel_event.is_set():
                raise Cancelled()
            buf = f.read(CHUNK_BYTES)
            if not buf:
                break
            h.update(buf)
    return h.hexdigest()


def _generate_small_burst(out_dir: Path, rel_root: str, count: int, min_kb: int, max_kb: int,
                           rng: random.Random, cancel_event: threading.Event, log, label: str):
    """Writes `count` small random files under out_dir/rel_root/shard_NNN/....
    Returns (manifest_entries, total_bytes)."""
    entries = []
    total_bytes = 0
    t0 = time.time()
    report_every = max(1, count // 20)
    for i in range(count):
        if cancel_event.is_set():
            raise Cancelled()
        shard = i // 1000
        rel_path = f"{rel_root}/shard_{shard:03d}/burst_{i:06d}.bin"
        fpath = out_dir / rel_path
        size_bytes = rng.randint(min_kb * 1024, max_kb * 1024)
        checksum = _write_random_file(fpath, size_bytes, cancel_event)
        total_bytes += size_bytes
        entries.append({"path": rel_path, "size_bytes": size_bytes, "sha256": checksum})
        if (i + 1) % report_every == 0 or (i + 1) == count:
            log(f"  [{label}] {i + 1:,}/{count:,} small files written")
    log(f"{label} done: {count:,} files, {total_bytes / (1024 ** 2):,.1f} MB, {time.time() - t0:.1f}s to generate")
    return entries, total_bytes


def _generate_huge_single(out_dir: Path, rel_path: str, size_gb: float,
                           cancel_event: threading.Event, log, label: str) -> dict:
    """Writes one huge random file at out_dir/rel_path. Returns its manifest entry."""
    size_bytes = int(size_gb * (1024 ** 3))
    log(f"{label}: generating 1 file of {size_gb:.2f} GB ...")
    t0 = time.time()
    checksum = _write_random_file(out_dir / rel_path, size_bytes, cancel_event)
    log(f"{label} done: {size_gb:.2f} GB, {time.time() - t0:.1f}s to generate")
    return {"path": rel_path, "size_bytes": size_bytes, "sha256": checksum}


def generate_dataset(cfg: dict, log, cancel_event: threading.Event) -> dict:
    """
    cfg keys:
      outdir (str)
      target_minutes (float)
      assumed_files_per_hour (int)
      small_min_kb, small_max_kb (int)
      small_count_buffer (float)
      huge_single_gb (float)               -- 0 to skip
      large_burst_count (int)              -- 0 to skip
      large_burst_min_gb, large_burst_max_gb (float)
      seed (int or None)
      mixed_enabled (bool)                 -- generate Test #3 mixed-workload dataset
      mixed_target_minutes (float)         -- duration to size the mixed small burst for
      mixed_huge_gb (float)                -- size of the huge file inside the mixed set
    """
    out_dir = Path(cfg["outdir"]).resolve()
    small_dir = out_dir / "small_file_burst"
    huge_dir = out_dir / "huge_single_payload"
    burst_large_dir = out_dir / "large_file_burst"
    out_dir.mkdir(parents=True, exist_ok=True)

    rng = random.Random(cfg.get("seed"))
    manifest = {
        "small_file_burst": [],
        "huge_single_payload": [],
        "large_file_burst": [],
        "settings_used": dict(cfg),
    }

    # ---- Test #1 source: small-file burst ----
    small_count = max(1, round(
        cfg["assumed_files_per_hour"] * (cfg["target_minutes"] / 60.0) * cfg["small_count_buffer"]
    ))
    log(f"Small-file burst: generating {small_count:,} files "
        f"({cfg['small_min_kb']}-{cfg['small_max_kb']} KB each) ...")
    entries, _ = _generate_small_burst(
        out_dir, "small_file_burst", small_count, cfg["small_min_kb"], cfg["small_max_kb"],
        rng, cancel_event, log, "Small-file burst",
    )
    manifest["small_file_burst"].extend(entries)

    # ---- Test #2 source: ONE huge single-payload file ----
    if cfg["huge_single_gb"] > 0:
        entry = _generate_huge_single(
            out_dir, "huge_single_payload/huge_single.bin", cfg["huge_single_gb"],
            cancel_event, log, "Huge single-payload",
        )
        manifest["huge_single_payload"].append(entry)
    else:
        log("Huge single-payload: skipped (size set to 0)")

    # ---- Test #3: mixed workload (small burst + huge payload, generated together) ----
    manifest["mixed_workload"] = None
    if cfg.get("mixed_enabled"):
        mixed_count = max(1, round(
            cfg["assumed_files_per_hour"] * (cfg["mixed_target_minutes"] / 60.0) * cfg["small_count_buffer"]
        ))
        log(f"Mixed workload (Test #3): generating {mixed_count:,} small files + "
            f"1 huge file of {cfg['mixed_huge_gb']:.2f} GB, tagged as one Test #3 dataset ...")
        mixed_small_entries, _ = _generate_small_burst(
            out_dir, "mixed_workload/small_file_burst", mixed_count,
            cfg["small_min_kb"], cfg["small_max_kb"], rng, cancel_event, log,
            "Mixed workload (small burst)",
        )
        mixed_huge_entry = _generate_huge_single(
            out_dir, "mixed_workload/huge_single_payload/mixed_huge.bin", cfg["mixed_huge_gb"],
            cancel_event, log, "Mixed workload (huge payload)",
        )
        manifest["mixed_workload"] = {
            "small_file_burst": mixed_small_entries,
            "huge_single_payload": [mixed_huge_entry],
        }
        log("Mixed workload done. Transfer the mixed_workload/ folder as ONE concurrent run "
            "on real hardware — that's what makes this Test #3 rather than two separate tests.")
    else:
        log("Mixed workload (Test #3): skipped (not enabled)")

    # ---- Extra: burst of several relatively-smaller huge files ----
    if cfg["large_burst_count"] > 0:
        log(f"Large-file burst: generating {cfg['large_burst_count']} files "
            f"({cfg['large_burst_min_gb']:.2f}-{cfg['large_burst_max_gb']:.2f} GB each) ...")
        t0 = time.time()
        total_burst_bytes = 0
        for i in range(cfg["large_burst_count"]):
            if cancel_event.is_set():
                raise Cancelled()
            size_gb = rng.uniform(cfg["large_burst_min_gb"], cfg["large_burst_max_gb"])
            size_bytes = int(size_gb * (1024 ** 3))
            rel_path = f"large_file_burst/large_{i:02d}.bin"
            file_t0 = time.time()
            checksum = _write_random_file(out_dir / rel_path, size_bytes, cancel_event)
            total_burst_bytes += size_bytes
            manifest["large_file_burst"].append(
                {"path": rel_path, "size_bytes": size_bytes, "sha256": checksum}
            )
            log(f"  [{i + 1}/{cfg['large_burst_count']}] {rel_path} "
                f"({size_gb:.2f} GB) written in {time.time() - file_t0:.1f}s")
        log(f"Large-file burst done: {cfg['large_burst_count']} files, "
            f"{total_burst_bytes / (1024**3):.2f} GB total, {time.time() - t0:.1f}s to generate")
    else:
        log("Large-file burst: skipped (count set to 0)")

    manifest["generated_at_utc"] = datetime.now(timezone.utc).isoformat()

    receipt_path = out_dir / "receipt.json"
    with open(receipt_path, "w") as f:
        json.dump(manifest, f, indent=2)

    mixed_entries = []
    if manifest["mixed_workload"]:
        mixed_entries = manifest["mixed_workload"]["small_file_burst"] + manifest["mixed_workload"]["huge_single_payload"]

    sha_path = out_dir / "receipt.sha256"
    with open(sha_path, "w") as f:
        for entry in (manifest["small_file_burst"] + manifest["huge_single_payload"]
                      + manifest["large_file_burst"] + mixed_entries):
            f.write(f"{entry['sha256']}  {entry['path']}\n")

    log("")
    log(f"Receipt written: {receipt_path}")
    log(f"sha256 checklist: {sha_path}")
    log("Do not modify the generated folders or receipt.json before running Verify.")

    manifest["_receipt_path"] = str(receipt_path)
    return manifest


def _human_rate(count: int, seconds: float) -> float:
    return count / seconds * 3600.0 if seconds > 0 else 0.0


def _human_mbps(bytes_total: int, seconds: float) -> float:
    return (bytes_total / (1024 * 1024)) / seconds if seconds > 0 else 0.0


def verify_dataset(receipt_path: str, dest: str, started, ended, log, cancel_event: threading.Event) -> dict:
    receipt_path = Path(receipt_path).resolve()
    dest = Path(dest).resolve()
    with open(receipt_path) as f:
        manifest = json.load(f)

    report = {
        "receipt": str(receipt_path),
        "dest": str(dest),
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    overall_pass = True
    elapsed_known = started is not None and ended is not None
    elapsed = (ended - started) if elapsed_known else None

    # ---- Test #1: small-file burst ----
    entries = manifest.get("small_file_burst", [])
    if entries:
        log(f"Checking {len(entries)} small-file-burst entries ...")
        found, missing, mismatched = 0, [], []
        mtimes = []
        for entry in entries:
            if cancel_event.is_set():
                raise Cancelled()
            fpath = dest / Path(entry["path"]).name if "/" not in entry["path"] else dest / Path(*Path(entry["path"]).parts[1:])
            if not fpath.exists():
                missing.append(entry["path"])
                continue
            found += 1
            mtimes.append(fpath.stat().st_mtime)
            actual = _sha256_of_file(fpath, cancel_event)
            if actual != entry["sha256"]:
                mismatched.append(entry["path"])

        this_elapsed = elapsed if elapsed_known else ((max(mtimes) - min(mtimes)) if mtimes else 0)
        elapsed_source = "explicit start/end" if elapsed_known else "estimated from file mtimes"
        rate = _human_rate(found, this_elapsed)
        rate_ok = RATE_TARGET_LOW <= rate <= RATE_TARGET_HIGH if this_elapsed > 0 else False
        checksum_ok = not mismatched
        presence_ok = not missing

        log(f"  found {found}/{len(entries)}, missing {len(missing)}, mismatched {len(mismatched)}")
        log(f"  elapsed: {this_elapsed:.1f}s ({elapsed_source}) -> {rate:.0f} files/hour "
            f"(target {RATE_TARGET_LOW:,}-{RATE_TARGET_HIGH:,}) -> {'PASS' if rate_ok else 'CHECK'}")

        report["small_file_burst"] = {
            "expected": len(entries), "found": found, "missing": missing,
            "mismatched": mismatched, "elapsed_seconds": this_elapsed,
            "elapsed_source": elapsed_source, "files_per_hour": rate,
            "rate_in_target_band": rate_ok, "checksum_ok": checksum_ok,
            "presence_ok": presence_ok,
        }
        overall_pass = overall_pass and checksum_ok and presence_ok and rate_ok
    else:
        report["small_file_burst"] = None

    # ---- Test #2: huge single payload ----
    entries = manifest.get("huge_single_payload", [])
    if entries:
        log(f"Checking huge single-payload file ...")
        entry = entries[0]
        fpath = dest / Path(entry["path"]).name
        if not fpath.exists():
            log("  MISSING")
            report["huge_single_payload"] = {"present": False}
            overall_pass = False
        else:
            actual = _sha256_of_file(fpath, cancel_event)
            size_ok = fpath.stat().st_size == entry["size_bytes"]
            checksum_ok = actual == entry["sha256"]
            mbps = _human_mbps(entry["size_bytes"], elapsed) if elapsed_known else None
            log(f"  size_ok={size_ok} checksum_ok={checksum_ok}"
                + (f"  measured={mbps:.2f} MB/s (compare to your own logged BASELINE_MBPS_LARGE)" if mbps else ""))
            report["huge_single_payload"] = {
                "present": True, "size_ok": size_ok, "checksum_ok": checksum_ok,
                "measured_mbps": mbps,
            }
            overall_pass = overall_pass and size_ok and checksum_ok
    else:
        report["huge_single_payload"] = None

    # ---- Extra: large-file burst ----
    entries = manifest.get("large_file_burst", [])
    if entries:
        log(f"Checking {len(entries)} large-file-burst entries ...")
        results = []
        all_ok = True
        total_bytes = 0
        for entry in entries:
            if cancel_event.is_set():
                raise Cancelled()
            fpath = dest / Path(entry["path"]).name
            if not fpath.exists():
                log(f"  {entry['path']}: MISSING")
                results.append({"path": entry["path"], "present": False})
                all_ok = False
                continue
            actual = _sha256_of_file(fpath, cancel_event)
            size_ok = fpath.stat().st_size == entry["size_bytes"]
            checksum_ok = actual == entry["sha256"]
            total_bytes += entry["size_bytes"]
            status = "PASS" if (size_ok and checksum_ok) else "FAIL"
            log(f"  {entry['path']}: size_ok={size_ok} checksum_ok={checksum_ok} -> {status}")
            results.append({"path": entry["path"], "present": True,
                             "size_ok": size_ok, "checksum_ok": checksum_ok})
            all_ok = all_ok and size_ok and checksum_ok
        mbps = _human_mbps(total_bytes, elapsed) if elapsed_known else None
        if mbps:
            log(f"  combined measured throughput: {mbps:.2f} MB/s across the burst")
        report["large_file_burst"] = {"files": results, "all_ok": all_ok, "combined_measured_mbps": mbps}
        overall_pass = overall_pass and all_ok
    else:
        report["large_file_burst"] = None

    # ---- Test #3: mixed workload (small burst + huge payload, run concurrently) ----
    mixed = manifest.get("mixed_workload")
    if mixed:
        log("Checking mixed-workload (Test #3) entries ...")

        def _mixed_dest_path(entry_path: str) -> Path:
            # strip only the leading "mixed_workload/" wrapper; keep the rest
            # (small_file_burst/shard_.../... or huge_single_payload/...) intact.
            return dest / Path(*Path(entry_path).parts[1:])

        small_entries = mixed.get("small_file_burst", [])
        found, missing, mismatched = 0, [], []
        mtimes = []
        for entry in small_entries:
            if cancel_event.is_set():
                raise Cancelled()
            fpath = _mixed_dest_path(entry["path"])
            if not fpath.exists():
                missing.append(entry["path"])
                continue
            found += 1
            mtimes.append(fpath.stat().st_mtime)
            actual = _sha256_of_file(fpath, cancel_event)
            if actual != entry["sha256"]:
                mismatched.append(entry["path"])

        this_elapsed = elapsed if elapsed_known else ((max(mtimes) - min(mtimes)) if mtimes else 0)
        elapsed_source = "explicit start/end" if elapsed_known else "estimated from file mtimes"
        rate = _human_rate(found, this_elapsed)
        small_checksum_ok = not mismatched
        small_presence_ok = not missing
        log(f"  [mixed/small] found {found}/{len(small_entries)}, missing {len(missing)}, mismatched {len(mismatched)}")
        log(f"  [mixed/small] elapsed: {this_elapsed:.1f}s ({elapsed_source}) -> {rate:.0f} files/hour "
            f"(informational — Test #3's pass condition is about gate starvation, not this specific rate)")

        huge_entries = mixed.get("huge_single_payload", [])
        huge_ok = True
        huge_report = None
        if huge_entries:
            entry = huge_entries[0]
            fpath = _mixed_dest_path(entry["path"])
            if not fpath.exists():
                log("  [mixed/huge] MISSING")
                huge_report = {"present": False}
                huge_ok = False
            else:
                actual = _sha256_of_file(fpath, cancel_event)
                size_ok = fpath.stat().st_size == entry["size_bytes"]
                checksum_ok = actual == entry["sha256"]
                mbps = _human_mbps(entry["size_bytes"], elapsed) if elapsed_known else None
                log(f"  [mixed/huge] size_ok={size_ok} checksum_ok={checksum_ok}"
                    + (f"  measured={mbps:.2f} MB/s" if mbps else ""))
                huge_report = {"present": True, "size_ok": size_ok, "checksum_ok": checksum_ok, "measured_mbps": mbps}
                huge_ok = size_ok and checksum_ok

        mixed_ok = small_checksum_ok and small_presence_ok and huge_ok
        log(f"  mixed workload (Test #3): {'PASS' if mixed_ok else 'FAIL'} "
            f"(presence/checksum accuracy only — re-check gate-starvation behavior in server_debug.log per Section 3-6)")
        report["mixed_workload"] = {
            "small_file_burst": {
                "expected": len(small_entries), "found": found, "missing": missing,
                "mismatched": mismatched, "elapsed_seconds": this_elapsed,
                "elapsed_source": elapsed_source, "files_per_hour": rate,
                "checksum_ok": small_checksum_ok, "presence_ok": small_presence_ok,
            },
            "huge_single_payload": huge_report,
            "mixed_workload_pass": mixed_ok,
        }
        overall_pass = overall_pass and mixed_ok
    else:
        report["mixed_workload"] = None

    report["overall_pass"] = overall_pass
    out_path = receipt_path.parent / "verification_report.json"
    with open(out_path, "w") as f:
        json.dump(report, f, indent=2)
    log("")
    log(f"Report written: {out_path}")
    log(f"OVERALL: {'PASS' if overall_pass else 'FAIL'}")
    report["_report_path"] = str(out_path)
    return report


# ─────────────────────────────────────────────────────────────────────────
# GUI
# ─────────────────────────────────────────────────────────────────────────

class LogPanel(ttk.Frame):
    """Scrollable read-only text log fed via a thread-safe queue."""

    def __init__(self, master):
        super().__init__(master)
        self.text = tk.Text(self, height=16, wrap="word", state="disabled",
                             bg="#0f1117", fg="#d7e0ea", insertbackground="#d7e0ea",
                             font=("Consolas", 9))
        scroll = ttk.Scrollbar(self, command=self.text.yview)
        self.text.configure(yscrollcommand=scroll.set)
        self.text.pack(side="left", fill="both", expand=True)
        scroll.pack(side="right", fill="y")
        self._q = queue.Queue()
        self.after(80, self._drain)

    def log(self, msg: str):
        self._q.put(msg)

    def clear(self):
        self.text.configure(state="normal")
        self.text.delete("1.0", "end")
        self.text.configure(state="disabled")

    def _drain(self):
        try:
            while True:
                msg = self._q.get_nowait()
                self.text.configure(state="normal")
                self.text.insert("end", msg + "\n")
                self.text.see("end")
                self.text.configure(state="disabled")
        except queue.Empty:
            pass
        self.after(80, self._drain)


class GenerateTab(ttk.Frame):
    def __init__(self, master, app):
        super().__init__(master, padding=12)
        self.app = app
        self.cancel_event = threading.Event()
        self.worker = None

        row = 0
        ttk.Label(self, text="Output folder (where the generated test dataset will be written)",
                  font=("", 9, "bold")).grid(row=row, column=0, columnspan=3, sticky="w")
        row += 1
        self.outdir_var = tk.StringVar(value=str(Path.cwd() / "mpsas_test_data"))
        ttk.Entry(self, textvariable=self.outdir_var, width=60).grid(row=row, column=0, columnspan=2, sticky="we", pady=(0, 8))
        ttk.Button(self, text="Browse...", command=self._browse_outdir).grid(row=row, column=2, padx=(6, 0), pady=(0, 8))
        row += 1

        settings = ttk.LabelFrame(self, text="Settings", padding=10)
        settings.grid(row=row, column=0, columnspan=3, sticky="we", pady=(4, 8))
        row += 1

        def add_field(parent, r, c_label, c_entry, label, default, width=12):
            ttk.Label(parent, text=label).grid(row=r, column=c_label, sticky="w", pady=3, padx=(0, 6))
            var = tk.StringVar(value=str(default))
            ttk.Entry(parent, textvariable=var, width=width).grid(row=r, column=c_entry, sticky="w", pady=3, padx=(0, 20))
            return var

        r = 0
        self.target_minutes_var = add_field(settings, r, 0, 1, "Target duration per test (minutes)", 10)
        self.files_per_hour_var = add_field(settings, r, 2, 3, "Assumed files/hour", 10000)
        r += 1
        self.small_min_kb_var = add_field(settings, r, 0, 1, "Small file min size (KB)", 4)
        self.small_max_kb_var = add_field(settings, r, 2, 3, "Small file max size (KB)", 512)
        r += 1
        self.buffer_var = add_field(settings, r, 0, 1, "Small-file count buffer (e.g. 1.15 = +15%)", 1.15)
        r += 1

        ttk.Separator(settings, orient="horizontal").grid(row=r, column=0, columnspan=4, sticky="we", pady=8)
        r += 1
        self.huge_single_gb_var = add_field(settings, r, 0, 1, "Huge SINGLE payload size (GB, one file)", 3.0)
        r += 1
        self.large_count_var = add_field(settings, r, 0, 1, "Large-file BURST: file count", 5)
        r += 1
        self.large_min_gb_var = add_field(settings, r, 0, 1, "  burst file min size (GB)", 0.3)
        self.large_max_gb_var = add_field(settings, r, 2, 3, "burst file max size (GB)", 0.8)
        r += 1
        self.seed_var = add_field(settings, r, 0, 1, "Random seed (blank = random each run)", "")
        r += 1

        ttk.Separator(settings, orient="horizontal").grid(row=r, column=0, columnspan=4, sticky="we", pady=8)
        r += 1
        self.mixed_enabled_var = tk.BooleanVar(value=False)
        ttk.Checkbutton(
            settings, text="Also generate Mixed Workload (Test #3) dataset",
            variable=self.mixed_enabled_var, command=self._toggle_mixed,
        ).grid(row=r, column=0, columnspan=4, sticky="w", pady=(0, 3))
        r += 1
        ttk.Label(
            settings, foreground="#666",
            text="Small burst + huge payload, generated together into mixed_workload/ and tagged\n"
                 "as one Test #3 dataset. Transfer that folder as a single concurrent run on real\n"
                 "hardware — running the two above tests back-to-back is NOT the same test.",
        ).grid(row=r, column=0, columnspan=4, sticky="w", pady=(0, 6))
        r += 1
        ttk.Label(settings, text="  Mixed small-burst duration (minutes)").grid(
            row=r, column=0, sticky="w", pady=3, padx=(0, 6))
        self.mixed_minutes_var = tk.StringVar(value="10")
        self.mixed_minutes_entry = ttk.Entry(settings, textvariable=self.mixed_minutes_var, width=12)
        self.mixed_minutes_entry.grid(row=r, column=1, sticky="w", pady=3, padx=(0, 20))
        ttk.Label(settings, text="Mixed huge payload size (GB)").grid(
            row=r, column=2, sticky="w", pady=3, padx=(0, 6))
        self.mixed_huge_gb_var = tk.StringVar(value="1.0")
        self.mixed_huge_gb_entry = ttk.Entry(settings, textvariable=self.mixed_huge_gb_var, width=12)
        self.mixed_huge_gb_entry.grid(row=r, column=3, sticky="w", pady=3, padx=(0, 20))
        r += 1
        self._mixed_fields = [self.mixed_minutes_entry, self.mixed_huge_gb_entry]
        self._toggle_mixed()

        btn_row = ttk.Frame(self)
        btn_row.grid(row=row, column=0, columnspan=3, sticky="we")
        row += 1
        self.generate_btn = ttk.Button(btn_row, text="Generate Dataset", command=self._start_generate)
        self.generate_btn.pack(side="left")
        self.cancel_btn = ttk.Button(btn_row, text="Cancel", command=self._cancel, state="disabled")
        self.cancel_btn.pack(side="left", padx=(8, 0))

        self.progress = ttk.Progressbar(self, mode="indeterminate")
        self.progress.grid(row=row, column=0, columnspan=3, sticky="we", pady=(8, 8))
        row += 1

        ttk.Label(self, text="Log").grid(row=row, column=0, sticky="w")
        row += 1
        self.log_panel = LogPanel(self)
        self.log_panel.grid(row=row, column=0, columnspan=3, sticky="nsew")
        self.rowconfigure(row, weight=1)
        self.columnconfigure(0, weight=1)

    def _toggle_mixed(self):
        state = "normal" if self.mixed_enabled_var.get() else "disabled"
        for w in self._mixed_fields:
            w.configure(state=state)

    def _browse_outdir(self):
        d = filedialog.askdirectory(title="Choose output folder for generated test data")
        if d:
            self.outdir_var.set(str(Path(d) / "mpsas_test_data") if Path(d).name != "mpsas_test_data" else d)

    def _read_cfg(self):
        try:
            seed_raw = self.seed_var.get().strip()
            return {
                "outdir": self.outdir_var.get().strip(),
                "target_minutes": float(self.target_minutes_var.get()),
                "assumed_files_per_hour": int(self.files_per_hour_var.get()),
                "small_min_kb": int(self.small_min_kb_var.get()),
                "small_max_kb": int(self.small_max_kb_var.get()),
                "small_count_buffer": float(self.buffer_var.get()),
                "huge_single_gb": float(self.huge_single_gb_var.get()),
                "large_burst_count": int(self.large_count_var.get()),
                "large_burst_min_gb": float(self.large_min_gb_var.get()),
                "large_burst_max_gb": float(self.large_max_gb_var.get()),
                "seed": int(seed_raw) if seed_raw else None,
                "mixed_enabled": self.mixed_enabled_var.get(),
                "mixed_target_minutes": float(self.mixed_minutes_var.get()) if self.mixed_enabled_var.get() else 0.0,
                "mixed_huge_gb": float(self.mixed_huge_gb_var.get()) if self.mixed_enabled_var.get() else 0.0,
            }
        except ValueError as e:
            messagebox.showerror("Invalid setting", f"Please check your settings — {e}")
            return None

    def _start_generate(self):
        if not self.outdir_var.get().strip():
            messagebox.showerror("Missing output folder", "Choose an output folder first.")
            return
        cfg = self._read_cfg()
        if cfg is None:
            return
        self.log_panel.clear()
        self.cancel_event = threading.Event()
        self.generate_btn.configure(state="disabled")
        self.cancel_btn.configure(state="normal")
        self.progress.start(12)

        def work():
            try:
                manifest = generate_dataset(cfg, self.log_panel.log, self.cancel_event)
                self.after(0, lambda: self._on_done(manifest))
            except Cancelled:
                self.log_panel.log("Cancelled by user.")
                self.after(0, self._on_stopped)
            except Exception as e:
                self.log_panel.log(f"ERROR: {e}")
                self.after(0, self._on_stopped)

        self.worker = threading.Thread(target=work, daemon=True)
        self.worker.start()

    def _cancel(self):
        self.cancel_event.set()
        self.log_panel.log("Cancelling...")

    def _on_done(self, manifest):
        self._on_stopped()
        receipt_path = manifest.get("_receipt_path")
        if receipt_path:
            self.app.verify_tab.set_receipt(receipt_path)
        msg = "Dataset generated.\n\nSwitch to the Verify tab after you've " \
              "run your real transfer/sync into a destination folder."
        if manifest.get("mixed_workload"):
            msg += "\n\nFor Test #3, transfer mixed_workload/ as ONE concurrent run " \
                   "(not the other folders run separately)."
        messagebox.showinfo("Done", msg)

    def _on_stopped(self):
        self.progress.stop()
        self.generate_btn.configure(state="normal")
        self.cancel_btn.configure(state="disabled")


class VerifyTab(ttk.Frame):
    def __init__(self, master, app):
        super().__init__(master, padding=12)
        self.app = app
        self.cancel_event = threading.Event()
        self.worker = None
        self._start_epoch = None

        row = 0
        ttk.Label(self, text="Receipt file (receipt.json from Generate)", font=("", 9, "bold")).grid(
            row=row, column=0, columnspan=3, sticky="w")
        row += 1
        self.receipt_var = tk.StringVar()
        ttk.Entry(self, textvariable=self.receipt_var, width=60).grid(row=row, column=0, columnspan=2, sticky="we", pady=(0, 8))
        ttk.Button(self, text="Browse...", command=self._browse_receipt).grid(row=row, column=2, padx=(6, 0), pady=(0, 8))
        row += 1

        ttk.Label(self, text="Destination folder (where your real MPSAS transfer/sync landed the files)",
                  font=("", 9, "bold")).grid(row=row, column=0, columnspan=3, sticky="w")
        row += 1
        self.dest_var = tk.StringVar()
        ttk.Entry(self, textvariable=self.dest_var, width=60).grid(row=row, column=0, columnspan=2, sticky="we", pady=(0, 8))
        ttk.Button(self, text="Browse...", command=self._browse_dest).grid(row=row, column=2, padx=(6, 0), pady=(0, 8))
        row += 1

        timing = ttk.LabelFrame(self, text="Transfer timing (for the files/hour and MB/s calculation)", padding=10)
        timing.grid(row=row, column=0, columnspan=3, sticky="we", pady=(4, 8))
        row += 1
        ttk.Label(timing, text="Click Start right before you kick off the real transfer, "
                                "Stop right when it finishes.").grid(row=0, column=0, columnspan=4, sticky="w")
        self.start_btn = ttk.Button(timing, text="Start Timer", command=self._start_timer)
        self.start_btn.grid(row=1, column=0, pady=(6, 0))
        self.stop_btn = ttk.Button(timing, text="Stop Timer", command=self._stop_timer, state="disabled")
        self.stop_btn.grid(row=1, column=1, padx=(8, 0), pady=(6, 0))
        self.timer_label = ttk.Label(timing, text="Not started")
        self.timer_label.grid(row=1, column=2, padx=(16, 0), pady=(6, 0))
        ttk.Label(timing, text="  or enter epoch seconds manually:").grid(row=2, column=0, sticky="w", pady=(6, 0))
        self.started_var = tk.StringVar()
        self.ended_var = tk.StringVar()
        ttk.Entry(timing, textvariable=self.started_var, width=14).grid(row=2, column=1, sticky="w", pady=(6, 0))
        ttk.Label(timing, text="to").grid(row=2, column=2, sticky="w", pady=(6, 0))
        ttk.Entry(timing, textvariable=self.ended_var, width=14).grid(row=2, column=3, sticky="w", pady=(6, 0))

        btn_row = ttk.Frame(self)
        btn_row.grid(row=row, column=0, columnspan=3, sticky="we")
        row += 1
        self.verify_btn = ttk.Button(btn_row, text="Verify", command=self._start_verify)
        self.verify_btn.pack(side="left")
        self.cancel_btn = ttk.Button(btn_row, text="Cancel", command=self._cancel, state="disabled")
        self.cancel_btn.pack(side="left", padx=(8, 0))

        self.progress = ttk.Progressbar(self, mode="indeterminate")
        self.progress.grid(row=row, column=0, columnspan=3, sticky="we", pady=(8, 8))
        row += 1

        self.result_label = ttk.Label(self, text="", font=("", 11, "bold"))
        self.result_label.grid(row=row, column=0, columnspan=3, sticky="w")
        row += 1

        ttk.Label(self, text="Log").grid(row=row, column=0, sticky="w")
        row += 1
        self.log_panel = LogPanel(self)
        self.log_panel.grid(row=row, column=0, columnspan=3, sticky="nsew")
        self.rowconfigure(row, weight=1)
        self.columnconfigure(0, weight=1)

    def set_receipt(self, path: str):
        self.receipt_var.set(path)

    def _browse_receipt(self):
        f = filedialog.askopenfilename(title="Choose receipt.json", filetypes=[("JSON", "*.json"), ("All files", "*.*")])
        if f:
            self.receipt_var.set(f)

    def _browse_dest(self):
        d = filedialog.askdirectory(title="Choose destination folder to verify")
        if d:
            self.dest_var.set(d)

    def _start_timer(self):
        self._start_epoch = time.time()
        self.started_var.set(f"{self._start_epoch:.0f}")
        self.timer_label.configure(text="Running...")
        self.start_btn.configure(state="disabled")
        self.stop_btn.configure(state="normal")

    def _stop_timer(self):
        end = time.time()
        self.ended_var.set(f"{end:.0f}")
        elapsed = end - (self._start_epoch or end)
        self.timer_label.configure(text=f"Stopped — {elapsed:.1f}s elapsed")
        self.start_btn.configure(state="normal")
        self.stop_btn.configure(state="disabled")

    def _start_verify(self):
        receipt = self.receipt_var.get().strip()
        dest = self.dest_var.get().strip()
        if not receipt or not Path(receipt).exists():
            messagebox.showerror("Missing receipt", "Choose a valid receipt.json first.")
            return
        if not dest or not Path(dest).is_dir():
            messagebox.showerror("Missing destination", "Choose a valid destination folder first.")
            return

        started = ended = None
        try:
            if self.started_var.get().strip():
                started = float(self.started_var.get().strip())
            if self.ended_var.get().strip():
                ended = float(self.ended_var.get().strip())
        except ValueError:
            messagebox.showerror("Invalid timing", "Start/End must be numeric epoch seconds.")
            return

        self.log_panel.clear()
        self.result_label.configure(text="")
        self.cancel_event = threading.Event()
        self.verify_btn.configure(state="disabled")
        self.cancel_btn.configure(state="normal")
        self.progress.start(12)

        def work():
            try:
                report = verify_dataset(receipt, dest, started, ended, self.log_panel.log, self.cancel_event)
                self.after(0, lambda: self._on_done(report))
            except Cancelled:
                self.log_panel.log("Cancelled by user.")
                self.after(0, self._on_stopped)
            except Exception as e:
                self.log_panel.log(f"ERROR: {e}")
                self.after(0, self._on_stopped)

        self.worker = threading.Thread(target=work, daemon=True)
        self.worker.start()

    def _cancel(self):
        self.cancel_event.set()
        self.log_panel.log("Cancelling...")

    def _on_done(self, report):
        self._on_stopped()
        ok = report.get("overall_pass")
        self.result_label.configure(
            text=("OVERALL: PASS" if ok else "OVERALL: FAIL"),
            foreground=("#3ecf6a" if ok else "#e5534b"),
        )

    def _on_stopped(self):
        self.progress.stop()
        self.verify_btn.configure(state="normal")
        self.cancel_btn.configure(state="disabled")


class App(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("MPSAS Test Data Studio — Section 7 Real-Hardware Verification")
        self.geometry("880x760")
        self.minsize(760, 640)

        style = ttk.Style(self)
        try:
            style.theme_use("clam")
        except tk.TclError:
            pass

        notebook = ttk.Notebook(self)
        notebook.pack(fill="both", expand=True, padx=8, pady=8)

        self.generate_tab = GenerateTab(notebook, self)
        self.verify_tab = VerifyTab(notebook, self)
        notebook.add(self.generate_tab, text="1. Generate Dataset")
        notebook.add(self.verify_tab, text="2. Verify Results")


if __name__ == "__main__":
    App().mainloop()
