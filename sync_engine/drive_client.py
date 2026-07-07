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
"""
import time

import debug_logger as log
from .config import CLIENT_SECRETS, TOKEN_FILE, DRIVE_FOLDER_ID

def get_drive_service():
    try:
        from google_auth_oauthlib.flow import InstalledAppFlow
        from google.auth.transport.requests import Request
        from google.oauth2.credentials import Credentials
        from googleapiclient.discovery import build

        SCOPES = ["https://www.googleapis.com/auth/drive.file"]
        creds  = None

        if TOKEN_FILE.exists():
            try:
                creds = Credentials.from_authorized_user_file(str(TOKEN_FILE), SCOPES)
            except Exception:
                creds = None

        if not creds or not creds.valid:
            if creds and creds.expired and creds.refresh_token:
                try:
                    creds.refresh(Request())
                except Exception:
                    creds = None

            if not creds:
                if not CLIENT_SECRETS.exists():
                    log.error("[Drive] client_secrets.json not found")
                    return None
                flow  = InstalledAppFlow.from_client_secrets_file(str(CLIENT_SECRETS), SCOPES)
                creds = flow.run_local_server(port=0)

            try:
                TOKEN_FILE.write_text(creds.to_json())
            except Exception as e:
                log.warning(f"[Drive] Could not save token: {e}")

        return build("drive", "v3", credentials=creds)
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

    for attempt in range(MAX_RETRIES):
        try:
            media    = MediaIoBaseUpload(io.BytesIO(chunk_data),
                                         mimetype="application/octet-stream",
                                         chunksize=-1, resumable=False)
            meta     = {"name": chunk_name, "parents": [DRIVE_FOLDER_ID]}
            f        = service.files().create(body=meta, media_body=media, fields="id").execute()
            gdrive_id = f.get("id")
            log.debug(f"[Drive] Uploaded chunk {chunk_name} → {gdrive_id}")
            return gdrive_id

        except ssl.SSLError as e:
            wait = 2 ** attempt
            log.warning(f"[Drive:SSL] Upload SSL error ({chunk_name}) attempt {attempt+1}/{MAX_RETRIES}. "
                        f"Retrying in {wait}s...")
            if attempt < MAX_RETRIES - 1:
                time.sleep(wait)
            else:
                log.error(f"[Drive] Upload SSL failed after retries ({chunk_name}): {e}")
                return None

        # FIX 4: Catch RemoteDisconnected directly (was unhandled before)
        except (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError) as e:
            wait = 2 ** attempt
            log.warning(f"[Drive:Disconnect] Upload connection dropped ({chunk_name}) "
                        f"attempt {attempt+1}/{MAX_RETRIES}: {type(e).__name__}. Retrying in {wait}s...")
            if attempt < MAX_RETRIES - 1:
                time.sleep(wait)
            else:
                log.error(f"[Drive] Upload connection failed after retries ({chunk_name}): {e}")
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
                    log.error(f"[Drive] Upload HTTP {e.status_code} failed after retries ({chunk_name}): {e}")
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
            log.error(f"[Drive] Upload failed ({chunk_name}): {e}", exc_info=True)
            return None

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

    for attempt in range(MAX_RETRIES):
        try:
            req  = service.files().get_media(fileId=gdrive_id, acknowledgeAbuse=True)
            buf  = io.BytesIO()
            dl   = MediaIoBaseDownload(buf, req)
            done = False
            while not done:
                status, done = dl.next_chunk()
                if status:
                    log.debug(f"[Drive:Internal] Chunk DL Progress: {int(status.progress() * 100)}%")
            return buf.getvalue()

        except ssl.SSLError as e:
            wait = 2 ** attempt
            log.warning(f"[Drive:SSL] Download SSL error {gdrive_id} attempt {attempt+1}/{MAX_RETRIES}. "
                        f"Retrying in {wait}s...")
            if attempt < MAX_RETRIES - 1:
                time.sleep(wait)
            else:
                log.error(f"[Drive:SSL] Download failed after retries: {e}")
                return None

        except (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError) as e:
            wait = 2 ** attempt
            log.warning(f"[Drive:Disconnect] Download connection dropped {gdrive_id} "
                        f"attempt {attempt+1}/{MAX_RETRIES}. Retrying in {wait}s...")
            if attempt < MAX_RETRIES - 1:
                time.sleep(wait)
            else:
                log.error(f"[Drive] Download connection failed after retries: {e}")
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
            log.error(f"[Drive:API_Error] Connection or Permission issue: {e}")
            return None

    return None


def drive_delete_file(service, gdrive_id: str):
    try:
        service.files().delete(fileId=gdrive_id).execute()
        log.debug(f"[Drive] Deleted gdrive file: {gdrive_id}")
    except Exception as e:
        log.warning(f"[Drive] Delete failed ({gdrive_id}): {e}")

