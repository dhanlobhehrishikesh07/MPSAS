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

CPU_CORES     = psutil.cpu_count(logical=False) or 2
LOGICAL_CORES = psutil.cpu_count() or 4

DYNAMIC_MAX_LANES  = max(4, min(16, CPU_CORES * 2))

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
