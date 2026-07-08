"""
sync_engine.config
───────────────────
Layer L0 — Foundation. Pure constants: paths, Firebase/Drive settings,
chunk size, timeouts, concurrency sizing. No internal dependencies, no
functions, no locks. Everything here is read-only after import.
"""
from pathlib import Path
import psutil
import debug_logger as log

# NOTE: this file now lives one level deeper than the original core.py
# (sync_engine/config.py instead of core.py at the project root), so APP_DIR
# must go up TWO parents (config.py -> sync_engine/ -> project root) to keep
# pointing at the same directory as before the split. This is the one path
# calculation that actually depends on file layout, so it gets a comment.
APP_DIR    = Path(__file__).parent.parent.resolve()
SERVER_DIR = APP_DIR / "Server"

FIREBASE_KEY      = APP_DIR / "serviceAccountKey.json"
FIREBASE_URL      = "https://oneclickserver-new-default-rtdb.firebaseio.com/"
CLIENT_SECRETS    = APP_DIR / "client_secrets.json"
TOKEN_FILE        = APP_DIR / "token.json"
DRIVE_FOLDER_ID   = "1cE2SuhMg0e-BmTy6F6eB-G3a-dt9E1Zr"  # Google Drive "creation bucket"

CHUNK_SIZE        = 10 * 1024 * 1024   # 10 MB
TRANSFER_TIMEOUT  = 15 * 60            # 15 minutes before marking FAILED

# ── ISSUE 1 FIX — Surgery 1 ─────────────────────────────────────────────────
# Bounded wait for a Transfer entry's "ready" event (see state.py
# get_or_create_ready_event). Not a guess about ordinary timing anymore —
# the download thread now blocks on a real signal instead of polling once —
# this timeout only fires for the genuinely-abnormal case where the entry
# never arrives at all (e.g. the file really was deleted mid-transfer).
# 60s is comfortably longer than any observed worker backlog under the
# 261-file/45s burst that originally exposed this bug, while still bounded
# so a truly-missing entry doesn't hang a download thread forever.
RETRY_WAIT_SECONDS = 60

CPU_CORES     = psutil.cpu_count(logical=False) or 2
LOGICAL_CORES = psutil.cpu_count() or 4

DYNAMIC_MAX_LANES  = max(4, min(16, CPU_CORES * 2))

# ── ISSUE 1 FIX — Surgery 3 (optional, throughput) ──────────────────────────
# Number of parallel Transfer-queue merge workers (stream_bridge.py). Sized
# from CPU_CORES/DYNAMIC_MAX_LANES rather than a bare hardcoded constant, so
# it scales with the same hardware-awareness the rest of the package already
# uses. Kept modest (2-6) because these workers do fast in-memory dict merges
# under a lock, not CPU-bound work — more than a handful buys nothing and
# just adds threads to reason about.
TRANSFER_QUEUE_WORKERS = max(2, min(6, CPU_CORES))

# ── One-time module-load record ─────────────────────────────────────────────
# This block runs exactly once, the first time anything imports
# sync_engine.config (Python caches the module after that), so it is safe to
# log at INFO here without any risk of it repeating/flooding the log later.
# It gives a single, easy-to-find "here's what this run's environment looked
# like" anchor at the very top of every session's log file.
log.section("sync_engine.config loaded")
log.info(f"[Config] APP_DIR        = {APP_DIR}")
log.info(f"[Config] SERVER_DIR     = {SERVER_DIR} (exists={SERVER_DIR.exists()})")
log.info(f"[Config] FIREBASE_KEY   = {FIREBASE_KEY} (exists={FIREBASE_KEY.exists()})")
log.info(f"[Config] FIREBASE_URL   = {FIREBASE_URL}")
log.info(f"[Config] CLIENT_SECRETS = {CLIENT_SECRETS} (exists={CLIENT_SECRETS.exists()})")
log.info(f"[Config] TOKEN_FILE     = {TOKEN_FILE} (exists={TOKEN_FILE.exists()})")
log.info(f"[Config] DRIVE_FOLDER_ID= {DRIVE_FOLDER_ID}")
log.info(f"[Config] CHUNK_SIZE     = {CHUNK_SIZE} bytes ({CHUNK_SIZE // (1024*1024)} MB)")
log.info(f"[Config] TRANSFER_TIMEOUT = {TRANSFER_TIMEOUT}s")
log.info(f"[Config] CPU_CORES(physical)={CPU_CORES}  LOGICAL_CORES={LOGICAL_CORES}  "
         f"DYNAMIC_MAX_LANES={DYNAMIC_MAX_LANES}")
log.info(f"[Config] RETRY_WAIT_SECONDS={RETRY_WAIT_SECONDS}  "
         f"TRANSFER_QUEUE_WORKERS={TRANSFER_QUEUE_WORKERS}  (Issue 1 fix)")
