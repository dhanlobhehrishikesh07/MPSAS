"""
sync_engine.drive_client
───────────────────────────
Layer L1 — Shared external client: Google Drive.

Handles the OAuth login flow (first run only, then cached to token.json)
and raw chunk upload/download/delete, with retry/backoff for transient
network errors. Google API libraries are imported lazily inside each
function, exactly as in the original core.py, so importing this module
never requires the Google client libraries to be installed unless Drive
is actually used.

LOGGING NOTE: every network round-trip (upload, download, delete, OAuth)
logs start, outcome, duration, and — for retries — which attempt number and
which specific exception class triggered the backoff. Chunk-level download
progress is logged at DEBUG so a stalled/slow transfer can be pinpointed to
a specific percentage rather than just "it's stuck somewhere".
"""
import time

import debug_logger as log
from .config import CLIENT_SECRETS, TOKEN_FILE, DRIVE_FOLDER_ID


def get_drive_service():
    log.debug("[Drive] get_drive_service: building Drive API client ...")
    t0 = time.monotonic()
    try:
        from google_auth_oauthlib.flow import InstalledAppFlow
        from google.auth.transport.requests import Request
        from google.oauth2.credentials import Credentials
        from googleapiclient.discovery import build

        SCOPES = ["https://www.googleapis.com/auth/drive.file"]
        creds  = None

        if TOKEN_FILE.exists():
            log.debug(f"[Drive] get_drive_service: found cached token at {TOKEN_FILE}, loading ...")
            try:
                creds = Credentials.from_authorized_user_file(str(TOKEN_FILE), SCOPES)
                log.debug(f"[Drive] get_drive_service: token loaded. valid={creds.valid} "
                          f"expired={creds.expired if creds else 'n/a'}")
            except Exception as e:
                log.warning(f"[Drive] get_drive_service: cached token unreadable/invalid ({e}) — discarding")
                creds = None
        else:
            log.debug(f"[Drive] get_drive_service: no cached token at {TOKEN_FILE}")

        if not creds or not creds.valid:
            if creds and creds.expired and creds.refresh_token:
                log.debug("[Drive] get_drive_service: token expired but refresh_token present — refreshing ...")
                try:
                    creds.refresh(Request())
                    log.info("[Drive] get_drive_service: token refreshed successfully")
                except Exception as e:
                    log.warning(f"[Drive] get_drive_service: token refresh failed ({e}) — will re-auth")
                    creds = None

            if not creds:
                if not CLIENT_SECRETS.exists():
                    log.error(f"[Drive] client_secrets.json not found at {CLIENT_SECRETS}")
                    return None
                log.info("[Drive] get_drive_service: no valid credentials — starting interactive "
                         "OAuth flow (local server, browser window will open)")
                flow  = InstalledAppFlow.from_client_secrets_file(str(CLIENT_SECRETS), SCOPES)
                creds = flow.run_local_server(port=0)
                log.info("[Drive] get_drive_service: OAuth flow completed, credentials obtained")

            try:
                TOKEN_FILE.write_text(creds.to_json())
                log.debug(f"[Drive] get_drive_service: token saved to {TOKEN_FILE}")
            except Exception as e:
                log.warning(f"[Drive] Could not save token: {e}")
        else:
            log.debug("[Drive] get_drive_service: cached token still valid — no refresh/auth needed")

        service = build("drive", "v3", credentials=creds)
        elapsed = time.monotonic() - t0
        log.info(f"[Drive] get_drive_service: Drive v3 client ready ({elapsed:.3f}s)")
        return service
    except ImportError as e:
        log.error(f"[Drive] Google API library missing: {e}")
        return None
    except Exception as e:
        log.error(f"[Drive] get_drive_service failed: {e}", exc_info=True)
        return None


def drive_upload_chunk(service, chunk_data: bytes, chunk_name: str) -> str | None:
    """Upload a single chunk to Google Drive.
    FIX 4: Catches HttpError by .status_code (not string), and catches
    http.client.RemoteDisconnected which was the root cause of the 03:35:26
    traceback in the sender log.
    """
    from googleapiclient.http import MediaIoBaseUpload
    from googleapiclient.errors import HttpError
    import io
    import ssl
    import http.client

    MAX_RETRIES = 3
    TRANSIENT_HTTP_CODES = {429, 500, 502, 503, 504}

    chunk_size = len(chunk_data)
    log.debug(f"[Drive] drive_upload_chunk: START {chunk_name} ({chunk_size} bytes, "
              f"up to {MAX_RETRIES} attempt(s))")
    t_start = time.monotonic()

    for attempt in range(MAX_RETRIES):
        attempt_t0 = time.monotonic()
        log.debug(f"[Drive] drive_upload_chunk: attempt {attempt+1}/{MAX_RETRIES} for {chunk_name} "
                  f"-> POST files.create (parent={DRIVE_FOLDER_ID})")
        try:
            media    = MediaIoBaseUpload(io.BytesIO(chunk_data),
                                         mimetype="application/octet-stream",
                                         chunksize=-1, resumable=False)
            meta     = {"name": chunk_name, "parents": [DRIVE_FOLDER_ID]}
            f        = service.files().create(body=meta, media_body=media, fields="id").execute()
            gdrive_id = f.get("id")
            elapsed  = time.monotonic() - t_start
            log.debug(f"[Drive] Uploaded chunk {chunk_name} → {gdrive_id} "
                      f"({chunk_size} bytes, attempt {attempt+1}, {elapsed:.3f}s total)")
            return gdrive_id

        except ssl.SSLError as e:
            wait = 2 ** attempt
            log.warning(f"[Drive:SSL] Upload SSL error ({chunk_name}) attempt {attempt+1}/{MAX_RETRIES}. "
                        f"Retrying in {wait}s...")
            if attempt < MAX_RETRIES - 1:
                time.sleep(wait)
            else:
                log.error(f"[Drive] Upload SSL failed after retries ({chunk_name}) "
                          f"after {time.monotonic()-t_start:.3f}s: {e}")
                return None

        # FIX 4: Catch RemoteDisconnected directly (was unhandled before)
        except (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError) as e:
            wait = 2 ** attempt
            log.warning(f"[Drive:Disconnect] Upload connection dropped ({chunk_name}) "
                        f"attempt {attempt+1}/{MAX_RETRIES}: {type(e).__name__}. Retrying in {wait}s...")
            if attempt < MAX_RETRIES - 1:
                time.sleep(wait)
            else:
                log.error(f"[Drive] Upload connection failed after retries ({chunk_name}) "
                          f"after {time.monotonic()-t_start:.3f}s: {e}")
                return None

        # FIX 4: Check HttpError by numeric status code, not string comparison
        except HttpError as e:
            if e.status_code in TRANSIENT_HTTP_CODES:
                wait = 2 ** attempt
                log.warning(f"[Drive:HTTP{e.status_code}] Upload transient error ({chunk_name}) "
                             f"attempt {attempt+1}/{MAX_RETRIES}. Retrying in {wait}s...")
                if attempt < MAX_RETRIES - 1:
                    time.sleep(wait)
                else:
                    log.error(f"[Drive] Upload HTTP {e.status_code} failed after retries ({chunk_name}) "
                              f"after {time.monotonic()-t_start:.3f}s: {e}")
                    return None
            else:
                log.error(f"[Drive] Upload non-retryable HTTP error ({chunk_name}): {e}", exc_info=True)
                return None

        except Exception as e:
            err_str = str(e)
            if any(x in err_str for x in ("EOF", "timed out")):
                wait = 2 ** attempt
                log.warning(f"[Drive:Transient] Upload transient error ({chunk_name}) "
                             f"attempt {attempt+1}/{MAX_RETRIES}. Retrying in {wait}s...")
                if attempt < MAX_RETRIES - 1:
                    time.sleep(wait)
                    continue
            log.error(f"[Drive] Upload failed ({chunk_name}) after {time.monotonic()-t_start:.3f}s: {e}",
                      exc_info=True)
            return None

    log.error(f"[Drive] drive_upload_chunk: exhausted all {MAX_RETRIES} attempts for {chunk_name}, giving up")
    return None


def drive_download_chunk(service, gdrive_id: str) -> bytes | None:
    """Download a chunk with SSL retry and existence detection.
    FIX 4: Same HttpError-by-status and RemoteDisconnected fixes applied.
    """
    from googleapiclient.http import MediaIoBaseDownload
    from googleapiclient.errors import HttpError
    import io
    import ssl
    import http.client

    MAX_RETRIES = 3

    log.debug(f"[Drive] drive_download_chunk: START {gdrive_id} (up to {MAX_RETRIES} attempt(s))")
    t_start = time.monotonic()

    for attempt in range(MAX_RETRIES):
        log.debug(f"[Drive] drive_download_chunk: attempt {attempt+1}/{MAX_RETRIES} for {gdrive_id} "
                  f"-> GET files.get_media")
        try:
            req  = service.files().get_media(fileId=gdrive_id, acknowledgeAbuse=True)
            buf  = io.BytesIO()
            dl   = MediaIoBaseDownload(buf, req)
            done = False
            last_logged_pct = -10
            while not done:
                status, done = dl.next_chunk()
                if status:
                    pct = int(status.progress() * 100)
                    if pct - last_logged_pct >= 10 or done:
                        log.debug(f"[Drive:Internal] Chunk DL Progress ({gdrive_id}): {pct}%")
                        last_logged_pct = pct
            size = buf.getbuffer().nbytes
            elapsed = time.monotonic() - t_start
            log.debug(f"[Drive] drive_download_chunk: {gdrive_id} complete — {size} bytes, "
                      f"attempt {attempt+1}, {elapsed:.3f}s total")
            return buf.getvalue()

        except ssl.SSLError as e:
            wait = 2 ** attempt
            log.warning(f"[Drive:SSL] Download SSL error {gdrive_id} attempt {attempt+1}/{MAX_RETRIES}. "
                        f"Retrying in {wait}s...")
            if attempt < MAX_RETRIES - 1:
                time.sleep(wait)
            else:
                log.error(f"[Drive:SSL] Download failed after retries ({gdrive_id}) "
                          f"after {time.monotonic()-t_start:.3f}s: {e}")
                return None

        except (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError) as e:
            wait = 2 ** attempt
            log.warning(f"[Drive:Disconnect] Download connection dropped {gdrive_id} "
                        f"attempt {attempt+1}/{MAX_RETRIES}. Retrying in {wait}s...")
            if attempt < MAX_RETRIES - 1:
                time.sleep(wait)
            else:
                log.error(f"[Drive] Download connection failed after retries ({gdrive_id}) "
                          f"after {time.monotonic()-t_start:.3f}s: {e}")
                return None

        except HttpError as e:
            if e.status_code == 404:
                log.warning(f"[Drive:404] {gdrive_id} not found — Janitor may have cleaned it up.")
                return None
            if e.status_code in {429, 500, 502, 503, 504}:
                wait = 2 ** attempt
                log.warning(f"[Drive:HTTP{e.status_code}] Download transient error {gdrive_id} "
                             f"attempt {attempt+1}/{MAX_RETRIES}. Retrying in {wait}s...")
                if attempt < MAX_RETRIES - 1:
                    time.sleep(wait)
            else:
                log.error(f"[Drive:API_Error] Download HTTP {e.status_code}: {e}")
                return None

        except Exception as e:
            err_str = str(e)
            if any(x in err_str for x in ("EOF", "timed out")):
                wait = 2 ** attempt
                log.warning(f"[Drive:Transient] Download transient error attempt {attempt+1}/{MAX_RETRIES}. "
                             f"Retrying in {wait}s...")
                if attempt < MAX_RETRIES - 1:
                    time.sleep(wait)
                    continue
            log.error(f"[Drive:API_Error] Connection or Permission issue ({gdrive_id}) "
                      f"after {time.monotonic()-t_start:.3f}s: {e}")
            return None

    log.error(f"[Drive] drive_download_chunk: exhausted all {MAX_RETRIES} attempts for {gdrive_id}, giving up")
    return None


def drive_delete_file(service, gdrive_id: str):
    log.debug(f"[Drive] drive_delete_file: DELETE {gdrive_id} ...")
    t0 = time.monotonic()
    try:
        service.files().delete(fileId=gdrive_id).execute()
        log.debug(f"[Drive] Deleted gdrive file: {gdrive_id} ({(time.monotonic()-t0)*1000:.1f}ms)")
    except Exception as e:
        log.warning(f"[Drive] Delete failed ({gdrive_id}) after {(time.monotonic()-t0)*1000:.1f}ms: {e}")
