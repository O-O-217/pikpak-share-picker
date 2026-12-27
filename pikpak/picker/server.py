"""Local HTTP server (127.0.0.1 by default, optional token-gated LAN or Cloudflare tunnel mode)."""

from __future__ import annotations

from contextlib import closing, nullcontext
from http import HTTPStatus
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import gzip
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import threading
import time
from urllib.parse import parse_qs, unquote, urlparse
import uuid

import requests

from ..client import PikPakShareClient, parse_expires_at
from .. import runtime
from ..runtime import BusyError, HOME, atomic_json, process_running, read_json, safe_err_label
from .. import watch
from .qr import render_qr_svg
from . import queue_bridge
from .store import (PickerStore, ScanCheckpoint, ScanCursorExpired, parse_share, scan_share_tree,
                    session_key, validate_session_key)

INDEX_HTML_PATH = Path(__file__).resolve().with_name("index.html")
MAX_BODY_BYTES = 1024 * 1024
LAZY_TREE_FILE_THRESHOLD = 2000
MAX_IMPORT_BODY_BYTES = 16 * 1024 * 1024
TOKEN_COOKIE_NAME = "pikpak_picker_token"
_LOOPBACK_ADDRS = frozenset({"127.0.0.1", "::1", "::ffff:127.0.0.1"})
_SAFE_QUEUE_ERRORS = frozenset({
    "empty_input", "empty_selection", "invalid_share", "routing_hash_not_found", "share_unavailable",
    "missing_out_dir", "invalid_out_dir", "missing_auth", "already_active", "path_conflict",
    "invalid_manifest", "manifest_conflict", "manifest_not_found", "folder_not_found", "all_filtered_out", "task_not_found",
    "downloader_running", "invalid_auth", "already_running", "missing_task", "not_running",
    "process_changed", "stop_failed",
    "invalid_watch_index", "invalid_workers", "invalid_interval",
    "invalid_mode", "invalid_history_payload", "invalid_records_payload",
    "invalid_downloaded", "invalid_power_policy",
    "token_not_enabled", "auth_import_local_or_https_only",
})
_TRYCF_RE = re.compile(r"https://[a-z0-9-]+\.trycloudflare\.com", re.IGNORECASE)
_TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{16,48}$")
_CLOUDFLARED_FALLBACKS = (
    Path(__file__).resolve().parent.parent / "bin" / "cloudflared.exe",
)


def _extract_host_only(raw_host: str) -> str:
    text = (raw_host or "").strip().lower()
    if not text:
        return ""
    if text.startswith("["):
        end = text.find("]")
        return text[1:end] if end > 0 else ""
    if text.count(":") == 1:
        return text.split(":", 1)[0]
    return text


def _safe_qr_svg(url: str) -> str:
    try:
        return render_qr_svg(url)
    except ValueError:
        return ""


def tunnel_dir() -> Path:
    return HOME / "picker"


def _write_tunnel_token(token: str, token_path: Path | None = None) -> str:
    target = tunnel_dir() / "tunnel_token.txt" if token_path is None else Path(token_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f"{target.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    try:
        tmp.write_text(token, encoding="utf-8")
        for attempt in range(5):
            try:
                tmp.replace(target)
                return token
            except PermissionError:
                if attempt == 4:
                    raise
                time.sleep(0.1)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise
    return token


def load_or_create_tunnel_token(token_path: Path | None = None) -> str:
    """Persist the tunnel access token locally so backend restarts keep phone bookmarks/cookies valid."""
    target = tunnel_dir() / "tunnel_token.txt" if token_path is None else Path(token_path)
    try:
        if target.is_file():
            existing = target.read_text(encoding="utf-8").strip()
            if _TOKEN_RE.fullmatch(existing):
                return existing
    except OSError:
        pass
    return _write_tunnel_token(secrets.token_urlsafe(16), token_path=target)


def rotate_tunnel_token(token_path: Path | None = None) -> str:
    """Generate a fresh 24-byte urlsafe token and atomically overwrite tunnel_token.txt."""
    return _write_tunnel_token(secrets.token_urlsafe(24), token_path=token_path)


def _downloaded_rev() -> int:
    try:
        return int(runtime.downloaded_path().stat().st_mtime_ns)
    except OSError:
        return 0


def _etag_for_payload(payload: dict, *, strip_server_time: bool = False) -> tuple[bytes, str]:
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    digest_bytes = raw
    if strip_server_time and isinstance(payload.get("daily_quota"), dict) and "server_time" in payload["daily_quota"]:
        norm = dict(payload)
        dq = dict(payload["daily_quota"])
        dq.pop("server_time", None)
        norm["daily_quota"] = dq
        digest_bytes = json.dumps(norm, sort_keys=True, ensure_ascii=False).encode("utf-8")
    digest = hashlib.sha256(digest_bytes).hexdigest()[:16]
    return raw, f'W/"{digest}"'


def _etag_matches(inm_header: str, etag: str) -> bool:
    raw = (inm_header or "").strip()
    if not raw:
        return False
    if raw == "*":
        return True
    target = etag[2:] if etag.startswith("W/") else etag
    for part in raw.split(","):
        tok = part.strip()
        if tok == etag:
            return True
        if tok.startswith("W/"):
            tok = tok[2:]
        if tok == target:
            return True
    return False


def _ids_from_items(items) -> list[str]:
    if not isinstance(items, list):
        return []
    out: list[str] = []
    for it in items:
        if isinstance(it, dict) and isinstance(it.get("id"), str) and it["id"].strip():
            out.append(it["id"].strip())
    return out


def _extract_import_record_ids(body: dict, key: str, share_id: str) -> tuple[list[str], list[str]]:
    src = body
    for wrapper in ("records", "payload", "data"):
        if isinstance(body.get(wrapper), dict):
            src = body[wrapper]
            break
    direct: list[str] = []
    copied: list[str] = []

    def collect_obj(obj: dict):
        if isinstance(obj.get("direct_ids"), list):
            direct.extend(x for x in obj["direct_ids"] if isinstance(x, str))
        if isinstance(obj.get("deleted_ids"), list):
            direct.extend(x for x in obj["deleted_ids"] if isinstance(x, str))
        if isinstance(obj.get("copied_ids"), list):
            copied.extend(x for x in obj["copied_ids"] if isinstance(x, str))
        if isinstance(obj.get("copied_deleted_ids"), list):
            copied.extend(x for x in obj["copied_deleted_ids"] if isinstance(x, str))
        direct.extend(_ids_from_items(obj.get("direct_items")))
        copied.extend(_ids_from_items(obj.get("copied_items")))
        bucket = str(obj.get("bucket") or "").strip().lower()
        if bucket in ("direct", "copied"):
            bucket_ids: list[str] = []
            if isinstance(obj.get("ids"), list):
                bucket_ids.extend(x for x in obj["ids"] if isinstance(x, str))
            bucket_ids.extend(_ids_from_items(obj.get("items")))
            if bucket == "copied":
                copied.extend(bucket_ids)
            else:
                direct.extend(bucket_ids)

    collect_obj(src)
    if isinstance(src.get("picker_records"), list):
        recs = [r for r in src["picker_records"] if isinstance(r, dict)]
        matched = [r for r in recs if r.get("key") == key]
        if not matched:
            matched = [r for r in recs if r.get("share_id") == share_id]
        for entry in matched:
            collect_obj(entry)

    return list(dict.fromkeys(direct)), list(dict.fromkeys(copied))


def stop_detached_tunnel(state_path: Path | None = None) -> bool:
    """Stop only the detached cloudflared PID recorded in tunnel_state.json."""
    target = tunnel_dir() / "tunnel_state.json" if state_path is None else Path(state_path)
    if not target.is_file():
        return False
    try:
        data = read_json(target)
        pid = int(data.get("pid") or 0)
    except (OSError, ValueError, TypeError):
        target.unlink(missing_ok=True)
        return False
    stopped = False
    running = False
    if pid > 0:
        try:
            running = process_running(pid)
        except BusyError:
            running = True
    if running:
        try:
            if os.name == "nt":
                queue_bridge.stop_windows_process(pid, "tunnel")
            else:
                import signal
                os.kill(pid, signal.SIGTERM)
            stopped = True
        except (OSError, ValueError):
            return False
    target.unlink(missing_ok=True)
    return stopped


def find_cloudflared() -> str | None:
    env_path = (os.environ.get("CLOUDFLARED_PATH") or "").strip()
    if env_path and Path(env_path).is_file():
        return env_path
    found = shutil.which("cloudflared")
    if found:
        return found
    for candidate in _CLOUDFLARED_FALLBACKS:
        if candidate.is_file():
            return str(candidate)
    return None


def extract_trycloudflare_url(text: str) -> str:
    match = _TRYCF_RE.search(text or "")
    return match.group(0) if match else ""


class CloudflaredTunnel:
    """Manages a Cloudflare Quick Tunnel bound to 127.0.0.1:<port> (optionally detached & reused)."""

    def __init__(
        self,
        port: int,
        executable: str | None = None,
        popen_factory=subprocess.Popen,
        *,
        detached: bool = False,
        state_path: Path | None = None,
        log_path: Path | None = None,
    ):
        self.port = int(port)
        self.executable = executable
        self._popen_factory = popen_factory
        self.detached = bool(detached)
        self.state_path = (tunnel_dir() / "tunnel_state.json") if (state_path is None and detached) else state_path
        self.log_path = (tunnel_dir() / "tunnel.log") if (log_path is None and detached) else log_path
        self._lock = threading.Lock()
        self._ready = threading.Event()
        self._proc = None
        self._status = "idle"
        self._url = ""
        self._error = ""
        self._reused = False

    @property
    def reused(self) -> bool:
        with self._lock:
            return self._reused

    def _try_reuse_detached(self) -> bool:
        if not self.detached or self.state_path is None or not self.state_path.is_file():
            return False
        try:
            data = read_json(self.state_path)
            pid = int(data.get("pid") or 0)
            url = str(data.get("url") or "")
            port = int(data.get("port") or 0)
        except (OSError, ValueError, TypeError):
            return False
        alive = False
        if pid > 0 and port == self.port and extract_trycloudflare_url(url):
            try:
                alive = process_running(pid)
            except BusyError:
                alive = True
        if alive:
            with self._lock:
                self._url = url
                self._status = "ready"
                self._error = ""
                self._reused = True
            self._ready.set()
            return True
        return False

    def start(self) -> None:
        if self._try_reuse_detached():
            return
        exe = self.executable or find_cloudflared()
        if not exe:
            with self._lock:
                self._status = "error"
                self._error = "cloudflared_not_found"
            self._ready.set()
            return
        with self._lock:
            self._status = "starting"
            self._url = ""
            self._error = ""
            self._reused = False
        cmd = [exe, "tunnel", "--url", f"http://127.0.0.1:{self.port}", "--no-autoupdate"]
        if self.detached and self.log_path is not None:
            flags = 0
            if os.name == "nt":
                flags = (
                    getattr(subprocess, "CREATE_NO_WINDOW", 0)
                    | getattr(subprocess, "DETACHED_PROCESS", 0)
                    | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
                )
            self.log_path.parent.mkdir(parents=True, exist_ok=True)
            log_fp = self.log_path.open("w", encoding="utf-8", errors="replace")
            try:
                proc = self._popen_factory(
                    cmd,
                    stdin=subprocess.DEVNULL,
                    stdout=log_fp,
                    stderr=subprocess.STDOUT,
                    creationflags=flags,
                    close_fds=True,
                )
            except Exception as exc:
                log_fp.close()
                with self._lock:
                    self._status = "error"
                    self._error = safe_err_label(exc)
                self._ready.set()
                return
            log_fp.close()
            with self._lock:
                self._proc = proc

            def log_tailer():
                deadline = time.monotonic() + 25.0
                while time.monotonic() < deadline:
                    try:
                        text = self.log_path.read_text(encoding="utf-8", errors="replace")
                    except OSError:
                        text = ""
                    url = extract_trycloudflare_url(text)
                    if url:
                        with self._lock:
                            self._url = url
                            self._status = "ready"
                        if self.state_path is not None:
                            atomic_json(self.state_path, {
                                "pid": int(getattr(proc, "pid", 0) or 0),
                                "url": url,
                                "port": self.port,
                            })
                        self._ready.set()
                        return
                    if proc.poll() is not None:
                        with self._lock:
                            self._status = "error"
                            self._error = f"cloudflared_exited_{proc.returncode}"
                        self._ready.set()
                        return
                    time.sleep(0.25)
                timed_out_proc = None
                with self._lock:
                    if self._status == "starting":
                        self._status = "error"
                        self._error = "cloudflared_timeout"
                        timed_out_proc = self._proc
                        self._proc = None
                if timed_out_proc is not None:
                    try:
                        if timed_out_proc.poll() is None:
                            timed_out_proc.terminate()
                            try:
                                timed_out_proc.wait(timeout=3)
                            except Exception:
                                timed_out_proc.kill()
                    except Exception:
                        pass
                self._ready.set()

            threading.Thread(target=log_tailer, daemon=True).start()
            return

        flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        try:
            proc = self._popen_factory(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                creationflags=flags,
            )
        except Exception as exc:
            with self._lock:
                self._status = "error"
                self._error = safe_err_label(exc)
            self._ready.set()
            return

        with self._lock:
            self._proc = proc

        def reader():
            stream = getattr(proc, "stdout", None)
            if stream is not None:
                for line in stream:
                    url = extract_trycloudflare_url(line)
                    if url:
                        with self._lock:
                            if not self._url:
                                self._url = url
                                self._status = "ready"
                        self._ready.set()
            rc = proc.wait()
            with self._lock:
                if self._status == "starting":
                    self._status = "error"
                    self._error = f"cloudflared_exited_{rc}"
            self._ready.set()

        threading.Thread(target=reader, daemon=True).start()

    def wait_ready(self, timeout: float = 15.0) -> dict:
        self._ready.wait(timeout)
        return self.snapshot()

    def snapshot(self) -> dict:
        with self._lock:
            return {"status": self._status, "url": self._url, "error": self._error, "reused": self._reused}

    def stop(self, *, force: bool = False) -> None:
        if self.detached and not force:
            return
        with self._lock:
            proc = self._proc
            self._proc = None
            if self._status in ("starting", "ready"):
                self._status = "stopped"
        if proc is None:
            return
        try:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except Exception:
                    proc.kill()
        except Exception:
            pass


class ScanManager:
    """Manages background share tree scan jobs so huge shares stream progress cleanly."""

    def __init__(self, store: PickerStore, client_factory=PikPakShareClient):
        self.store = store
        self.client_factory = client_factory
        self._lock = threading.Lock()
        self._jobs: dict[str, dict] = {}
        self._active_by_key: dict[str, str] = {}

    def pending(self):
        saved = ScanCheckpoint.pending(self.store.root_dir)
        with self._lock:
            active = dict(self._active_by_key)
        return [{"key": key, "job_id": active.get(key), "pages": saved.get(key, 0)}
                for key in dict.fromkeys([*active, *saved])]

    def start(self, share_id: str, parent_id: str, pass_code: str = "", *, fresh=False) -> dict:
        key = session_key(share_id, parent_id)
        with self._lock:
            existing_id = self._active_by_key.get(key)
            if existing_id and self._jobs.get(existing_id, {}).get("state") == "running":
                return dict(self._jobs[existing_id])
            job_id = uuid.uuid4().hex[:12]
            job = {
                "job_id": job_id,
                "key": key,
                "state": "running",
                "pages": 0,
                "reused_pages": 0,
                "folders_scanned": 0,
                "folders": 0,
                "files": 0,
                "total_bytes": 0,
                "error": "",
            }
            self._jobs[job_id] = job
            self._active_by_key[key] = job_id

        def worker():
            def on_progress_detail(scanned: int, folders: int, files: int, total_bytes: int):
                with self._lock:
                    cur = self._jobs.get(job_id)
                    if cur is not None:
                        cur["pages"] += 1
                        cur["reused_pages"] = checkpoint.reused
                        cur["folders_scanned"] = scanned
                        cur["folders"] = folders
                        cur["files"] = files
                        cur["total_bytes"] = total_bytes

            client = None
            try:
                client = self.client_factory()
                with closing(ScanCheckpoint(self.store.root_dir, key, fresh=fresh)) as checkpoint:
                    while True:
                        try:
                            session = scan_share_tree(
                                client, share_id, pass_code=pass_code, start_parent_id=parent_id,
                                on_progress_detail=on_progress_detail, checkpoint=checkpoint,
                            )
                            break
                        except ScanCursorExpired:
                            checkpoint.reused = 0
                            with self._lock:
                                self._jobs[job_id].update(pages=0, reused_pages=0,
                                                          restarted_folders=len(checkpoint.restarted))
                    saved = self.store.save_scanned_session(session)
                    checkpoint.clear()
                stats = saved["stats"]
                with self._lock:
                    cur = self._jobs[job_id]
                    cur["state"] = "done"
                    cur["tree_rev"] = saved["tree_rev"]
                    cur["folders_scanned"] = stats["total_folders"] + 1
                    cur["folders"] = stats["total_folders"]
                    cur["files"] = stats["total_files"]
                    cur["total_bytes"] = stats["total_bytes"]
                    self._active_by_key.pop(key, None)
            except Exception as exc:
                label = safe_err_label(exc)
                with self._lock:
                    cur = self._jobs[job_id]
                    cur["state"] = "error"
                    cur["error"] = label
                    self._active_by_key.pop(key, None)
            finally:
                if client is not None and hasattr(client, "close"):
                    client.close()

        thread = threading.Thread(target=worker, daemon=True)
        thread.start()
        return dict(job)

    def get(self, job_id: str) -> dict | None:
        with self._lock:
            job = self._jobs.get(job_id)
            return dict(job) if job is not None else None


_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_PREVIEW_TOKEN_TTL = 600
_PREVIEW_STREAM_TTL = 600
_PREVIEW_STREAM_MAX = 256
_PROXY_CHUNK_SIZE = 65536


def _stream_sort_rank(label: str, vcodec: str = "", acodec: str = "", is_hls: bool = False) -> tuple[int, int, str]:
    vc = (vcodec or "").lower()
    ac = (acodec or "").lower()
    low = (label or "").lower()
    if is_hls or ac in ("ac3", "eac3", "dts", "truehd", "ec-3"):
        tier = 4
    elif "h264" in vc or "avc" in vc:
        tier = 0
    elif "vp9" in vc or "vp8" in vc or "av1" in vc or "av01" in vc:
        tier = 2
    elif "hevc" in vc or "h265" in vc or "hvc" in vc:
        tier = 3
    else:
        tier = 1
    if "720" in low and "original" not in low:
        res_rank = 0
    elif "480" in low:
        res_rank = 1
    elif "original" in low:
        res_rank = 2
    elif "1080" in low:
        res_rank = 3
    else:
        res_rank = 4
    return (tier, res_rank, label)


def _read_fresh_bearer_token() -> tuple[str, str, str] | None:
    """Read-only bearer lookup from existing auth.json. Never refreshes or writes."""
    try:
        active = queue_bridge._read_active_task()
        auth_path = queue_bridge._resolve_auth_path(active)
        if not auth_path.is_file():
            return None
        data = read_json(auth_path)
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    cred = data.get("credentials")
    if not isinstance(cred, dict):
        return None
    acc = str(cred.get("access_token") or "").strip()
    if not acc:
        return None
    exp = parse_expires_at(cred.get("expires_at"))
    if exp <= time.time() + 60:
        return None
    client_id = str(data.get("client_id") or "YUMx5nI8ZU8Ap8pm").strip()
    device_id = str(data.get("deviceid") or "").strip()
    return (acc, client_id, device_id)


def _register_preview_stream(
    registry: dict[str, tuple[float, str, str]],
    lock: threading.Lock,
    url: str,
    fallback_mime: str,
) -> str:
    now = time.time()
    tok = secrets.token_urlsafe(16)
    with lock:
        if len(registry) >= _PREVIEW_STREAM_MAX:
            expired = [k for k, v in registry.items() if v[0] <= now]
            for k in expired:
                registry.pop(k, None)
            while len(registry) >= _PREVIEW_STREAM_MAX:
                oldest = next(iter(registry), None)
                if oldest is None:
                    break
                registry.pop(oldest, None)
        registry[tok] = (now + _PREVIEW_STREAM_TTL, url, fallback_mime)
    return f"/api/preview/stream?t={tok}"


def _fetch_video_streams(
    client_factory,
    token_cache: dict[str, tuple[float, str]],
    token_lock: threading.Lock,
    share_id: str,
    file_id: str,
    pass_code: str = "",
    stream_registry: dict[str, tuple[float, str, str]] | None = None,
    stream_lock: threading.Lock | None = None,
) -> dict:
    if not _SAFE_ID_RE.fullmatch(share_id) or not _SAFE_ID_RE.fullmatch(file_id):
        raise ValueError("invalid_input")
    cache_key = f"{share_id}:{pass_code}"
    now = time.time()
    token = ""
    with token_lock:
        hit = token_cache.get(cache_key)
        if hit is not None and now - hit[0] < _PREVIEW_TOKEN_TTL:
            token = hit[1]

    res = None
    auth_mode = "anon"
    if client_factory is PikPakShareClient:
        bearer = _read_fresh_bearer_token()
        if bearer is not None:
            acc, client_id, device_id = bearer
            headers = {
                "Authorization": f"Bearer {acc}",
                "x-client-id": client_id,
            }
            if device_id:
                headers["x-device-id"] = device_id
            try:
                if not token:
                    params = {"share_id": share_id}
                    if pass_code:
                        params["pass_code"] = pass_code
                    r_root = requests.get("https://api-drive.mypikpak.com/drive/v1/share", params=params, headers=headers, timeout=12)
                    if r_root.status_code == 200:
                        root = r_root.json()
                        if isinstance(root, dict) and root.get("share_status") in (None, "", "OK"):
                            token = str(root.get("pass_code_token") or "")
                            with token_lock:
                                if len(token_cache) > 64:
                                    token_cache.clear()
                                token_cache[cache_key] = (now, token)
                fi_params = {"share_id": share_id, "file_id": file_id}
                if token:
                    fi_params["pass_code_token"] = token
                r_fi = requests.get("https://api-drive.mypikpak.com/drive/v1/share/file_info", params=fi_params, headers=headers, timeout=12)
                if r_fi.status_code == 200:
                    data = r_fi.json()
                    if isinstance(data, dict):
                        res = data
                        auth_mode = "auth"
            except Exception:
                res = None

    if res is None:
        client = client_factory()
        if not token:
            root = client.get_share_root(share_id, pass_code=pass_code)
            status = root.get("share_status")
            if status not in (None, "", "OK"):
                raise ValueError("share_unavailable")
            token = str(root.get("pass_code_token") or "")
            with token_lock:
                if len(token_cache) > 64:
                    token_cache.clear()
                token_cache[cache_key] = (now, token)
        res = client.get_share_file_info(share_id, file_id, pass_code_token=token)

    fi = res.get("file_info") if isinstance(res, dict) and isinstance(res.get("file_info"), dict) else res
    if not isinstance(fi, dict):
        return {"streams": [], "thumbnail_link": "", "image_url": "", "image_proxy_url": "", "mime_type": "", "auth_mode": auth_mode}

    mime_type = str(fi.get("mime_type") or "").strip()
    seen_urls: set[str] = set()
    streams: list[dict] = []
    for m in fi.get("medias") or []:
        if not isinstance(m, dict):
            continue
        lk = m.get("link")
        url = str(lk.get("url") or "").strip() if isinstance(lk, dict) else ""
        if not url or url in seen_urls or m.get("need_more_quota"):
            continue
        seen_urls.add(url)
        v_meta = m.get("video") if isinstance(m.get("video"), dict) else {}
        vcodec = str(v_meta.get("video_codec") or "").strip().lower()
        acodec = str(v_meta.get("audio_codec") or "").strip().lower()
        u_low = url.lower()
        u_path = urlparse(url).path.lower()
        is_hls = u_path.endswith(".m3u8") or "m3u8" in u_low
        m_name = str(m.get("media_name") or "").strip()
        r_name = str(m.get("resolution_name") or "").strip()
        base_label = (
            f"{m_name} ({r_name})"
            if (m_name and r_name and r_name.lower() not in m_name.lower())
            else (m_name or r_name or "默认")
        )
        vtag = "H.264" if ("h264" in vcodec or "avc" in vcodec) else ("HEVC" if ("hevc" in vcodec or "h265" in vcodec) else (vcodec.upper() if vcodec else ""))
        label = f"{base_label} · {vtag}" if vtag else base_label
        s_mime = "application/vnd.apple.mpegurl" if is_hls else (mime_type if mime_type.startswith("video/") else "video/mp4")
        proxy_url = ""
        if stream_registry is not None and stream_lock is not None:
            proxy_url = _register_preview_stream(stream_registry, stream_lock, url, s_mime)
        streams.append({
            "label": label,
            "url": url,
            "proxy_url": proxy_url,
            "vcodec": vcodec,
            "acodec": acodec,
            "is_hls": is_hls,
            "mime_type": s_mime,
        })
    streams.sort(key=lambda s: _stream_sort_rank(s["label"], s["vcodec"], s["acodec"], s["is_hls"]))

    wcl = str(fi.get("web_content_link") or "").strip()
    if not streams and wcl and not mime_type.startswith("image/"):
        s_mime = mime_type if mime_type.startswith("video/") else "video/mp4"
        proxy_url = _register_preview_stream(stream_registry, stream_lock, wcl, s_mime) if (stream_registry is not None and stream_lock is not None) else ""
        streams.append({
            "label": "原文件",
            "url": wcl,
            "proxy_url": proxy_url,
            "vcodec": "",
            "acodec": "",
            "is_hls": ".m3u8" in wcl.lower(),
            "mime_type": s_mime,
        })

    image_url = wcl if (mime_type.startswith("image/") or (wcl and not streams)) else ""
    image_proxy_url = ""
    if image_url and stream_registry is not None and stream_lock is not None:
        img_mime = mime_type if mime_type.startswith("image/") else "image/jpeg"
        image_proxy_url = _register_preview_stream(stream_registry, stream_lock, image_url, img_mime)

    return {
        "streams": streams,
        "thumbnail_link": str(fi.get("thumbnail_link") or ""),
        "image_url": image_url,
        "image_proxy_url": image_proxy_url,
        "mime_type": mime_type,
        "auth_mode": auth_mode,
    }


def _make_handler(
    store: PickerStore,
    scanner: ScanManager,
    index_path: Path,
    auth_token: str = "",
    lan_ips: tuple[str, ...] = (),
    tunnel: CloudflaredTunnel | None = None,
):
    preview_tokens: dict[str, tuple[float, str]] = {}
    preview_lock = threading.Lock()
    preview_stream_urls: dict[str, tuple[float, str, str]] = {}
    preview_stream_lock = threading.Lock()

    base_allowed_hosts = frozenset({"127.0.0.1", "localhost", "::1", *(ip.lower() for ip in lan_ips)})

    class PickerHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        timeout = 30

        def setup(self):
            self.timeout = 30
            super().setup()

        def log_message(self, format, *args):
            # Silence access logs so share IDs, tokens and media names are never printed to terminal.
            return

        def _allowed_hosts(self) -> set[str]:
            hosts = set(base_allowed_hosts)
            if tunnel is not None:
                t_url = tunnel.snapshot().get("url") or ""
                if t_url:
                    th = (urlparse(t_url).hostname or "").lower()
                    if th:
                        hosts.add(th)
            return hosts

        def _check_host(self) -> bool:
            host_only = _extract_host_only(self.headers.get("Host") or "")
            return bool(host_only) and host_only in self._allowed_hosts()

        def _check_csrf(self, *, require_json: bool = False) -> tuple[bool, int, str]:
            sfs = (self.headers.get("Sec-Fetch-Site") or "").strip().lower()
            if sfs == "cross-site":
                return False, HTTPStatus.FORBIDDEN, "csrf_rejected"
            origin = (self.headers.get("Origin") or "").strip()
            if origin:
                origin_host = (urlparse(origin).hostname or "").lower()
                if not origin_host or origin_host not in self._allowed_hosts():
                    return False, HTTPStatus.FORBIDDEN, "csrf_rejected"
            if require_json:
                raw_len = (self.headers.get("Content-Length") or "").strip()
                try:
                    length = int(raw_len) if raw_len else 0
                except ValueError:
                    return False, HTTPStatus.BAD_REQUEST, "invalid_json"
                raw_ct = (self.headers.get("Content-Type") or "").strip()
                ctype = raw_ct.split(";", 1)[0].strip().lower() if raw_ct else ""
                if length > 0 and ctype != "application/json":
                    return False, HTTPStatus.UNSUPPORTED_MEDIA_TYPE, "invalid_content_type"
                if length == 0 and ctype and ctype != "application/json":
                    return False, HTTPStatus.UNSUPPORTED_MEDIA_TYPE, "invalid_content_type"
            return True, HTTPStatus.OK, ""

        def _send_bytes(self, status: int, body: bytes, content_type: str, extra_headers: dict[str, str] | None = None):
            out = body
            headers = dict(extra_headers or {})
            compressible = content_type.startswith(("application/json", "text/html"))
            accept_enc = (self.headers.get("Accept-Encoding") or "").lower()
            if compressible and len(body) >= 16384 and "gzip" in accept_enc:
                out = gzip.compress(body, compresslevel=5)
                headers["Content-Encoding"] = "gzip"
                headers["Vary"] = "Accept-Encoding"
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(out)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            for k, v in headers.items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(out)

        def _current_token(self) -> str:
            return str(getattr(self.server, "auth_token", auth_token) or "")

        def _is_local_or_https(self) -> bool:
            peer = (self.client_address[0] if self.client_address else "") or ""
            if peer in _LOOPBACK_ADDRS:
                return True
            xfp = (self.headers.get("X-Forwarded-Proto") or "").split(",", 1)[0].strip().lower()
            if xfp == "https":
                return True
            cfv = (self.headers.get("CF-Visitor") or "").lower()
            if "https" in cfv:
                return True
            return False

        def _build_connect_payload(self, cur_token: str) -> dict:
            port = self.server.server_address[1]
            suffix = f"/?token={cur_token}" if cur_token else "/"
            entries = []
            t_snap = tunnel.snapshot() if tunnel is not None else {"status": "off", "url": "", "error": ""}
            if t_snap["status"] == "ready" and t_snap["url"]:
                t_url = f"{t_snap['url'].rstrip('/')}{suffix}"
                entries.append({
                    "kind": "tunnel",
                    "label": "Cloudflare 隧道（任意网络直连）",
                    "ip": t_snap["url"].replace("https://", ""),
                    "url": t_url,
                    "qr_svg": _safe_qr_svg(t_url),
                })
            for ip in lan_ips:
                url = f"http://{ip}:{port}{suffix}"
                entries.append({
                    "kind": "lan",
                    "label": f"局域网 {ip}",
                    "ip": ip,
                    "url": url,
                    "qr_svg": _safe_qr_svg(url),
                })
            return {
                "lan": bool(lan_ips),
                "auth_enabled": bool(cur_token),
                "tunnel_status": t_snap["status"],
                "tunnel_error": t_snap["error"],
                "port": port,
                "entries": entries,
            }

        def _send_not_modified(self, etag: str):
            self.send_response(HTTPStatus.NOT_MODIFIED)
            self.send_header("ETag", etag)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.end_headers()

        def _send_json(self, status: int, payload: dict):
            raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            self._send_bytes(status, raw, "application/json; charset=utf-8")

        def _send_json_etag(self, payload: dict, *, strip_server_time: bool = False):
            raw, etag = _etag_for_payload(payload, strip_server_time=strip_server_time)
            if _etag_matches(self.headers.get("If-None-Match") or "", etag):
                self._send_not_modified(etag)
                return
            self._send_bytes(HTTPStatus.OK, raw, "application/json; charset=utf-8", {"ETag": etag})

        def _check_auth(self, parsed) -> tuple[bool, bool]:
            """Return (authorized, should_set_cookie)."""
            cur_token = self._current_token()
            if not cur_token:
                return True, False
            qs = parse_qs(parsed.query)
            q_tok = (qs.get("token") or [""])[0]
            if q_tok and hmac.compare_digest(q_tok, cur_token):
                return True, True
            hdr_tok = self.headers.get("X-Picker-Token", "")
            if hdr_tok and hmac.compare_digest(hdr_tok, cur_token):
                return True, False
            raw_cookie = self.headers.get("Cookie", "")
            if raw_cookie:
                cookie = SimpleCookie()
                try:
                    cookie.load(raw_cookie)
                except Exception:
                    cookie = SimpleCookie()
                morsel = cookie.get(TOKEN_COOKIE_NAME)
                if morsel is not None and hmac.compare_digest(morsel.value, cur_token):
                    return True, False
            return False, False

        def _read_json_body(self, max_bytes: int = MAX_BODY_BYTES) -> dict:
            length = int(self.headers.get("Content-Length") or "0")
            if length <= 0:
                return {}
            if length > max_bytes:
                raise ValueError("payload_too_large")
            raw = self.rfile.read(length)
            data = json.loads(raw.decode("utf-8"))
            if not isinstance(data, dict):
                raise ValueError("invalid_json")
            return data

        def do_GET(self):
            if not self._check_host():
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "invalid_host"})
                return
            parsed = urlparse(self.path)
            path = parsed.path
            ok, set_cookie = self._check_auth(parsed)
            if not ok:
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "token_required"})
                return
            try:
                if path in ("/", "/index.html"):
                    html = index_path.read_bytes()
                    extra = None
                    cur_token = self._current_token()
                    if set_cookie and cur_token:
                        secure = "; Secure" if self.headers.get("X-Forwarded-Proto", "").lower() == "https" else ""
                        extra = {"Set-Cookie": f"{TOKEN_COOKIE_NAME}={cur_token}; Path=/; HttpOnly; SameSite=Lax{secure}"}
                    self._send_bytes(HTTPStatus.OK, html, "text/html; charset=utf-8", extra)
                    return
                if path == "/api/connect":
                    self._send_json(HTTPStatus.OK, self._build_connect_payload(self._current_token()))
                    return
                if path == "/api/queue":
                    snap = queue_bridge.queue_snapshot()
                    snap["session_revs"] = store.session_revs()
                    snap["downloaded_rev"] = _downloaded_rev()
                    self._send_json_etag(snap, strip_server_time=True)
                    return
                if path == "/api/history":
                    qs = parse_qs(parsed.query)
                    tab = (qs.get("tab") or ["tasks"])[0].strip().lower()
                    q = (qs.get("q") or [""])[0]
                    status_filter = (qs.get("status") or ["all"])[0].strip().lower()
                    try:
                        offset = int((qs.get("offset") or ["0"])[0])
                        limit = int((qs.get("limit") or ["50"])[0])
                    except ValueError:
                        offset, limit = 0, 50
                    self._send_json(HTTPStatus.OK, queue_bridge.query_history(
                        store=store,
                        tab=tab,
                        query=q,
                        status_filter=status_filter,
                        offset=offset,
                        limit=limit,
                    ))
                    return
                if path == "/api/downloader":
                    self._send_json(HTTPStatus.OK, queue_bridge.downloader_status())
                    return
                if path == "/api/power":
                    self._send_json(HTTPStatus.OK, runtime.load_power_policy())
                    return
                if path == "/api/history/export":
                    qs = parse_qs(parsed.query)
                    mode = (qs.get("mode") or ["full"])[0].strip().lower() or "full"
                    payload = queue_bridge.export_history_bundle(store, mode=mode)
                    raw = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
                    if mode == "hashes":
                        stamp = time.strftime("%Y%m%d_%H%M%S")
                        fname = f"pikpak_hashes_{stamp}.json"
                    else:
                        stamp = time.strftime("%Y%m%d")
                        fname = f"pikpak_history_{stamp}.json"
                    self._send_bytes(
                        HTTPStatus.OK,
                        raw,
                        "application/json; charset=utf-8",
                        {"Content-Disposition": f'attachment; filename="{fname}"'},
                    )
                    return
                if path == "/api/watch":
                    self._send_json(HTTPStatus.OK, {"watches": watch.list_watches_public()})
                    return
                if path == "/api/preview/video":
                    qs = parse_qs(parsed.query)
                    sid = (qs.get("share_id") or [""])[0].strip()
                    fid = (qs.get("file_id") or [""])[0].strip()
                    pc = (qs.get("pass_code") or [""])[0].strip()
                    info = _fetch_video_streams(
                        scanner.client_factory,
                        preview_tokens,
                        preview_lock,
                        sid,
                        fid,
                        pc,
                        stream_registry=preview_stream_urls,
                        stream_lock=preview_stream_lock,
                    )
                    self._send_json(HTTPStatus.OK, info)
                    return
                if path == "/api/preview/stream":
                    qs = parse_qs(parsed.query)
                    tok = (qs.get("t") or [""])[0].strip()
                    entry = None
                    if tok:
                        now = time.time()
                        with preview_stream_lock:
                            hit = preview_stream_urls.get(tok)
                            if hit is not None:
                                if hit[0] > now:
                                    entry = hit
                                else:
                                    preview_stream_urls.pop(tok, None)
                    if entry is None:
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": "stream_expired"})
                        return
                    _, target_url, fallback_mime = entry
                    req_headers = {}
                    rng = self.headers.get("Range")
                    if rng:
                        req_headers["Range"] = rng
                    upstream = None
                    try:
                        upstream = requests.get(target_url, headers=req_headers, stream=True, timeout=(10, 30))
                        up_ct = (upstream.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
                        out_ct = fallback_mime if (not up_ct or up_ct == "application/octet-stream") else up_ct
                        self.send_response(upstream.status_code)
                        self.send_header("Content-Type", out_ct)
                        if upstream.headers.get("Content-Length"):
                            self.send_header("Content-Length", upstream.headers["Content-Length"])
                        if upstream.headers.get("Content-Range"):
                            self.send_header("Content-Range", upstream.headers["Content-Range"])
                        self.send_header("Accept-Ranges", upstream.headers.get("Accept-Ranges") or "bytes")
                        self.send_header("Cache-Control", "private, max-age=300")
                        self.send_header("X-Content-Type-Options", "nosniff")
                        self.end_headers()
                        for chunk in upstream.iter_content(chunk_size=_PROXY_CHUNK_SIZE):
                            if not chunk:
                                continue
                            self.wfile.write(chunk)
                    except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                        return
                    finally:
                        if upstream is not None:
                            upstream.close()
                    return
                if path == "/api/sessions":
                    self._send_json(HTTPStatus.OK, {
                        "sessions": store.list_sessions(),
                        "summary": queue_bridge.library_dup_summary(store),
                    })
                    return
                if path == "/api/scans":
                    self._send_json(HTTPStatus.OK, {"scans": scanner.pending()})
                    return
                if path.startswith("/api/scan/"):
                    job_id = unquote(path[len("/api/scan/"):]).strip("/")
                    job = scanner.get(job_id)
                    if job is None:
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": "job_not_found"})
                        return
                    self._send_json(HTTPStatus.OK, job)
                    return
                if path.startswith("/api/sessions/") and path.endswith("/export/download"):
                    key = unquote(path[len("/api/sessions/"):-len("/export/download")]).strip("/")
                    validate_session_key(key)
                    manifest, _ = store.build_subset_manifest(key)
                    raw = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")
                    fname = f"manifest_subset_{key}.json"
                    self._send_bytes(
                        HTTPStatus.OK,
                        raw,
                        "application/json; charset=utf-8",
                        {"Content-Disposition": f'attachment; filename="{fname}"'},
                    )
                    return
                if path.startswith("/api/sessions/") and path.endswith("/records/download"):
                    key = unquote(path[len("/api/sessions/"):-len("/records/download")]).strip("/")
                    validate_session_key(key)
                    bucket = (parse_qs(parsed.query).get("bucket") or ["copied"])[0]
                    payload, fname = store.build_records(key, bucket)
                    raw = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
                    self._send_bytes(
                        HTTPStatus.OK,
                        raw,
                        "application/json; charset=utf-8",
                        {"Content-Disposition": f'attachment; filename="{fname}"'},
                    )
                    return
                if path.startswith("/api/sessions/") and path.endswith("/items"):
                    key = unquote(path[len("/api/sessions/"):-len("/items")]).strip("/")
                    validate_session_key(key)
                    session = store.load_session(key)
                    qs = parse_qs(parsed.query)
                    folder = (qs.get("folder") or ["__ROOT__"])[0]
                    filter_mode = (qs.get("filter") or ["active"])[0].strip().lower()
                    query_str = (qs.get("q") or [""])[0]
                    global_search = (qs.get("global") or ["1"])[0] != "0"
                    sort_by = (qs.get("sort") or ["size_desc"])[0].strip().lower()
                    dup_name = (qs.get("dup_name") or ["0"])[0] == "1"
                    try:
                        offset = int((qs.get("offset") or ["0"])[0])
                    except ValueError:
                        offset = 0
                    try:
                        limit = int((qs.get("limit") or ["100"])[0])
                    except ValueError:
                        limit = 100
                    res = queue_bridge.query_session_items(
                        session,
                        current_key=key,
                        store=store,
                        folder_id=folder,
                        filter_mode=filter_mode,
                        query=query_str,
                        global_search=global_search,
                        sort_by=sort_by,
                        dup_name=dup_name,
                        offset=offset,
                        limit=limit,
                    )
                    self._send_json(HTTPStatus.OK, res)
                    return
                if path.startswith("/api/sessions/") and path.endswith("/filenames"):
                    key = unquote(path[len("/api/sessions/"):-len("/filenames")]).strip("/")
                    validate_session_key(key)
                    session = store.load_session(key)
                    qs = parse_qs(parsed.query)
                    folder = (qs.get("folder") or ["__ROOT__"])[0]
                    include_deleted = (qs.get("include_deleted") or ["0"])[0] == "1"
                    names = queue_bridge.collect_folder_filenames(
                        session, folder, include_deleted=include_deleted
                    )
                    self._send_json(HTTPStatus.OK, {"count": len(names), "names": names})
                    return
                if path.startswith("/api/sessions/") and path.endswith("/state"):
                    key = unquote(path[len("/api/sessions/"):-len("/state")]).strip("/")
                    validate_session_key(key)
                    session = store.load_session(key)
                    qs = parse_qs(parsed.query)
                    lazy_arg = (qs.get("lazy") or [""])[0].strip().lower()
                    is_lazy = lazy_arg == "force" or (
                        lazy_arg == "1" and int(session["stats"].get("total_files") or 0) > LAZY_TREE_FILE_THRESHOLD
                    )
                    state_payload = {
                        "deleted_ids": session["deleted_ids"],
                        "copied_deleted_ids": session["copied_deleted_ids"],
                        "undo_depth": session["undo_depth"],
                        "rev": int(session.get("rev") or 1),
                        "tree_rev": int(session.get("tree_rev") or 1),
                        "stats": session["stats"],
                    }
                    if is_lazy:
                        state_payload["lazy"] = True
                    else:
                        state_payload.update(queue_bridge.session_status_ids(
                            session["tree"],
                            current_key=key,
                            current_share_id=session.get("share_id", ""),
                            store=store,
                        ))
                    self._send_json_etag(state_payload)
                    return
                if path.startswith("/api/sessions/"):
                    key = unquote(path[len("/api/sessions/"):]).strip("/")
                    validate_session_key(key)
                    session = store.load_session(key)
                    qs = parse_qs(parsed.query)
                    lazy_arg = (qs.get("lazy") or [""])[0].strip().lower()
                    use_lazy = lazy_arg == "force" or (
                        lazy_arg == "1" and int(session["stats"].get("total_files") or 0) > LAZY_TREE_FILE_THRESHOLD
                    )
                    if use_lazy:
                        payload = queue_bridge.build_lazy_session_payload(session, current_key=key, store=store)
                        self._send_json(HTTPStatus.OK, payload)
                        return
                    session.update(queue_bridge.session_status_ids(
                        session["tree"],
                        current_key=key,
                        current_share_id=session.get("share_id", ""),
                        store=store,
                    ))
                    session["tree"] = store.slim_tree(key)
                    self._send_json(HTTPStatus.OK, session)
                    return
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "not_found"})
            except FileNotFoundError:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "session_not_found"})
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": safe_err_label(exc)})
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": safe_err_label(exc)})

        def do_POST(self):
            if not self._check_host():
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "invalid_host"})
                return
            parsed = urlparse(self.path)
            path = parsed.path
            ok, _ = self._check_auth(parsed)
            if not ok:
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "token_required"})
                return
            csrf_ok, csrf_status, csrf_err = self._check_csrf(require_json=True)
            if not csrf_ok:
                self._send_json(csrf_status, {"error": csrf_err})
                return
            try:
                is_import = path == "/api/history/import" or (
                    path.startswith("/api/sessions/") and path.endswith("/records/import")
                )
                body = self._read_json_body(MAX_IMPORT_BODY_BYTES if is_import else MAX_BODY_BYTES)
                if path == "/api/connect/rotate-token":
                    if not self._current_token():
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "token_not_enabled"})
                        return
                    lock = getattr(self.server, "_token_lock", None) or nullcontext()
                    with lock:
                        new_token = rotate_tunnel_token()
                        self.server.auth_token = new_token
                    info = self._build_connect_payload(new_token)
                    info["rotated"] = True
                    secure = "; Secure" if self.headers.get("X-Forwarded-Proto", "").lower() == "https" else ""
                    cookie_hdr = f"{TOKEN_COOKIE_NAME}={new_token}; Path=/; HttpOnly; SameSite=Lax{secure}"
                    raw = json.dumps(info, ensure_ascii=False).encode("utf-8")
                    self._send_bytes(
                        HTTPStatus.OK,
                        raw,
                        "application/json; charset=utf-8",
                        {"Set-Cookie": cookie_hdr},
                    )
                    return
                if path == "/api/power":
                    self._send_json(HTTPStatus.OK, runtime.save_power_policy(body))
                    return
                if path == "/api/power/cancel-shutdown":
                    self._send_json(HTTPStatus.OK, {"ok": True, "cancelled": bool(runtime.cancel_system_shutdown())})
                    return
                if path == "/api/history/import":
                    self._send_json(HTTPStatus.OK, queue_bridge.import_history_bundle(body))
                    return
                if path == "/api/queue/preview":
                    res = queue_bridge.preview_input(
                        str(body.get("input") or ""),
                        pass_code=str(body.get("pass_code") or "").strip(),
                        out_dir=str(body.get("out") or "").strip(),
                        preempt=bool(body.get("preempt", True)),
                        deep=bool(body.get("deep", False)),
                        store=store,
                        client_factory=scanner.client_factory,
                    )
                    self._send_json(HTTPStatus.OK, res)
                    return
                if path == "/api/queue/enqueue":
                    res = queue_bridge.enqueue_input(
                        str(body.get("input") or ""),
                        pass_code=str(body.get("pass_code") or "").strip(),
                        out_dir=str(body.get("out") or "").strip(),
                        preempt=bool(body.get("preempt", True)),
                        wrap_folder=bool(body.get("wrap_folder", True)),
                        store=store,
                        client_factory=scanner.client_factory,
                    )
                    self._send_json(HTTPStatus.OK, res)
                    return
                if path == "/api/queue/enqueue-batch":
                    res = queue_bridge.enqueue_ids_from_session(
                        str(body.get("session_key") or "").strip(),
                        body.get("ids") if isinstance(body.get("ids"), list) else [],
                        out_dir=str(body.get("out") or "").strip(),
                        preempt=bool(body.get("preempt", True)),
                        wrap_folder=bool(body.get("wrap_folder", True)),
                        store=store,
                        client_factory=scanner.client_factory,
                    )
                    self._send_json(HTTPStatus.OK, res)
                    return
                if path == "/api/queue/remove":
                    res = queue_bridge.remove_queued(
                        str(body.get("share") or ""),
                        str(body.get("out") or ""),
                    )
                    self._send_json(HTTPStatus.OK, res)
                    return
                if path == "/api/queue/fallbacks":
                    res = queue_bridge.find_task_fallbacks(
                        store,
                        str(body.get("share") or "").strip(),
                        str(body.get("out") or "").strip(),
                    )
                    self._send_json(HTTPStatus.OK, res)
                    return
                if path == "/api/queue/toggle-preempt":
                    res = queue_bridge.toggle_preempt(
                        str(body.get("share") or ""),
                        str(body.get("out") or ""),
                        bool(body.get("preempt")),
                    )
                    self._send_json(HTTPStatus.OK, res)
                    return
                if path == "/api/downloader/auth":
                    if not self._is_local_or_https():
                        self._send_json(HTTPStatus.FORBIDDEN, {"error": "auth_import_local_or_https_only"})
                        return
                    self._send_json(HTTPStatus.OK, queue_bridge.import_auth_json(body.get("auth_json")))
                    return
                if path == "/api/downloader/start":
                    self._send_json(HTTPStatus.OK, queue_bridge.start_downloader())
                    return
                if path == "/api/downloader/stop":
                    self._send_json(HTTPStatus.OK, queue_bridge.stop_downloader(expected_pid=body.get("pid", 0)))
                    return
                if path == "/api/watch/add":
                    out_raw = str(body.get("out") or "").strip() or queue_bridge._default_out_dir(queue_bridge._read_active_task())
                    out_path = queue_bridge.validate_out_dir(out_raw)
                    raw_workers = body.get("workers")
                    if raw_workers is None or raw_workers == "":
                        workers = 3
                    else:
                        if isinstance(raw_workers, bool):
                            raise ValueError("invalid_workers")
                        try:
                            workers = int(raw_workers)
                        except (TypeError, ValueError):
                            raise ValueError("invalid_workers") from None
                        if not (1 <= workers <= 8):
                            raise ValueError("invalid_workers")
                    raw_interval = body.get("interval_hours")
                    if raw_interval is None or raw_interval == "":
                        interval_hours = 6.0
                    else:
                        if isinstance(raw_interval, bool):
                            raise ValueError("invalid_interval")
                        try:
                            interval_hours = float(raw_interval)
                        except (TypeError, ValueError):
                            raise ValueError("invalid_interval") from None
                        if not (0 < interval_hours <= 168.0):
                            raise ValueError("invalid_interval")
                    info = watch.add_watch(
                        str(body.get("share") or ""),
                        out_path,
                        workers=workers,
                        interval_seconds=int(round(interval_hours * 3600)),
                        client_factory=scanner.client_factory,
                    )
                    self._send_json(HTTPStatus.OK, {**info, "watches": watch.list_watches_public()})
                    return
                if path == "/api/watch/check":
                    res = watch.check_watches(client_factory=scanner.client_factory, only_due=False)
                    self._send_json(HTTPStatus.OK, {"results": res, "watches": watch.list_watches_public()})
                    return
                if path == "/api/watch/remove":
                    raw_idx = body.get("index")
                    share_key = str(body.get("share") or "").strip()
                    out_key = str(body.get("out") or "").strip()
                    if raw_idx is not None:
                        if isinstance(raw_idx, bool):
                            raise ValueError("invalid_watch_index")
                        try:
                            idx = int(raw_idx)
                        except (TypeError, ValueError):
                            raise ValueError("invalid_watch_index") from None
                        raw_wid = body.get("watch_id")
                        wid = str(raw_wid) if raw_wid is not None and str(raw_wid) != "" else None
                        watch.remove_watch(idx, wid)
                    elif share_key and out_key:
                        watch.remove_watch((share_key, out_key))
                    else:
                        raise ValueError("invalid_watch_index")
                    self._send_json(HTTPStatus.OK, {"watches": watch.list_watches_public()})
                    return
                if path == "/api/scan":
                    share_raw = str(body.get("share") or "")
                    pass_code = str(body.get("pass_code") or "").strip()
                    rescan = bool(body.get("rescan"))
                    share_id, parent_id = parse_share(share_raw)
                    key = session_key(share_id, parent_id)
                    if not rescan and store.has_session(key) and not any(
                        job["key"] == key for job in scanner.pending()
                    ):
                        self._send_json(HTTPStatus.OK, {"cached": True, "key": key, "state": "done"})
                        return
                    job = scanner.start(share_id, parent_id, pass_code=pass_code, fresh=rescan)
                    self._send_json(HTTPStatus.ACCEPTED, {"cached": False, **job})
                    return
                if path.startswith("/api/sessions/") and path.endswith("/deleted"):
                    key = unquote(path[len("/api/sessions/"):-len("/deleted")]).strip("/")
                    validate_session_key(key)
                    bucket = str(body.get("bucket") or "direct")
                    add_ids = body.get("add") if isinstance(body.get("add"), list) else None
                    client_id = str(body.get("client_id") or "")
                    before_direct: set[str] = set()
                    if bucket == "direct" and add_ids:
                        before_direct = set(store.load_session(key).get("deleted_ids") or ())
                    res = store.update_deleted(
                        key,
                        bucket=bucket,
                        add_ids=add_ids,
                        remove_ids=body.get("remove") if isinstance(body.get("remove"), list) else None,
                        set_ids=body.get("set") if isinstance(body.get("set"), list) else None,
                        undo_enqueue=body.get("undo_enqueue") if isinstance(body.get("undo_enqueue"), list) else None,
                        client_id=client_id,
                    )
                    if bucket == "direct" and add_ids:
                        newly_added = [nid for nid in res["deleted_ids"] if nid not in before_direct]
                        if newly_added:
                            propagated = queue_bridge.propagate_direct_delete_by_hash(
                                store, key, store.load_session(key), newly_added, client_id=client_id
                            )
                            res["propagated_sessions"] = len(propagated)
                            res["propagated_files"] = sum(len(p["ids"]) for p in propagated)
                    self._send_json(HTTPStatus.OK, res)
                    return
                if path.startswith("/api/sessions/") and path.endswith("/dedup-plan"):
                    key = unquote(path[len("/api/sessions/"):-len("/dedup-plan")]).strip("/")
                    validate_session_key(key)
                    session = store.load_session(key)
                    plan = queue_bridge.compute_dedup_plan(
                        session,
                        current_key=key,
                        store=store,
                        same_hash=bool(body.get("same_hash", True)),
                        handled=bool(body.get("handled", True)),
                        other_del=bool(body.get("other_del", True)),
                        by_name=bool(body.get("by_name", False)),
                    )
                    if not body.get("apply"):
                        out = {k: v for k, v in plan.items() if k != "ids"}
                        self._send_json(HTTPStatus.OK, out)
                        return
                    ids = plan["ids"]
                    client_id = str(body.get("client_id") or "")
                    if not ids:
                        self._send_json(HTTPStatus.OK, {
                            "ok": True,
                            "applied_count": 0,
                            "applied_bytes": 0,
                            "propagated_sessions": 0,
                            "propagated_files": 0,
                            "deleted_ids": session["deleted_ids"],
                            "copied_deleted_ids": session["copied_deleted_ids"],
                            "undo_depth": session["undo_depth"],
                            "rev": int(session.get("rev") or 1),
                            "stats": session["stats"],
                        })
                        return
                    res = store.update_deleted(key, bucket="direct", add_ids=ids, client_id=client_id)
                    self._send_json(HTTPStatus.OK, {
                        "ok": True,
                        "applied_count": len(ids),
                        "applied_bytes": plan["total_bytes"],
                        "propagated_sessions": 0,
                        "propagated_files": 0,
                        **res,
                    })
                    return
                if path.startswith("/api/sessions/") and path.endswith("/undo"):
                    key = unquote(path[len("/api/sessions/"):-len("/undo")]).strip("/")
                    validate_session_key(key)
                    client_id = str(body.get("client_id") or "")
                    res = store.undo_deleted(key, client_id=client_id)
                    refs = res.pop("undo_enqueue", []) or []
                    undo_prop = res.pop("undo_propagated", []) or []
                    dequeued = 0
                    skipped_active = 0
                    for ref in refs:
                        try:
                            queue_bridge.remove_queued(ref["share"], ref["out"])
                            dequeued += 1
                        except FileNotFoundError:
                            pass
                        except ValueError:
                            skipped_active += 1
                    res["dequeued_count"] = dequeued
                    res["dequeue_skipped_active"] = skipped_active
                    if res.get("undone") and undo_prop:
                        rev_s, rev_f = queue_bridge.undo_propagated_deletes(store, undo_prop, client_id=client_id)
                        res["undo_propagated_sessions"] = rev_s
                        res["undo_propagated_files"] = rev_f
                    if refs:
                        res["queue"] = queue_bridge.queue_snapshot()
                    self._send_json(HTTPStatus.OK, res)
                    return
                if path.startswith("/api/sessions/") and path.endswith("/records/import"):
                    key = unquote(path[len("/api/sessions/"):-len("/records/import")]).strip("/")
                    validate_session_key(key)
                    before = store.load_session(key)
                    prev_d = set(before["deleted_ids"])
                    prev_c = set(before["copied_deleted_ids"])
                    direct_ids, copied_ids = _extract_import_record_ids(body, key, before["share_id"])
                    mode = str(body.get("mode") or "union").strip().lower() or "union"
                    state = store.import_records(
                        key,
                        direct_ids=direct_ids,
                        copied_ids=copied_ids,
                        mode=mode,
                        client_id=str(body.get("client_id") or ""),
                    )
                    state.update(queue_bridge.session_status_ids(
                        before["tree"],
                        current_key=key,
                        current_share_id=before.get("share_id", ""),
                        store=store,
                    ))
                    if mode == "replace":
                        imported_direct = len(state["deleted_ids"])
                        imported_copied = len(state["copied_deleted_ids"])
                    else:
                        imported_direct = len(set(state["deleted_ids"]) - prev_d)
                        imported_copied = len(set(state["copied_deleted_ids"]) - prev_c)
                    self._send_json(HTTPStatus.OK, {
                        "ok": True,
                        "imported_direct": imported_direct,
                        "imported_copied": imported_copied,
                        "state": state,
                    })
                    return
                if path.startswith("/api/sessions/") and path.endswith("/export/enqueue"):
                    key = unquote(path[len("/api/sessions/"):-len("/export/enqueue")]).strip("/")
                    validate_session_key(key)
                    res = queue_bridge.enqueue_subset_from_session(
                        key,
                        out_dir=str(body.get("out") or "").strip(),
                        preempt=bool(body.get("preempt", True)),
                        store=store,
                    )
                    self._send_json(HTTPStatus.OK, res)
                    return
                if path.startswith("/api/sessions/") and path.endswith("/export"):
                    key = unquote(path[len("/api/sessions/"):-len("/export")]).strip("/")
                    validate_session_key(key)
                    res = store.export_subset_manifest(key)
                    self._send_json(HTTPStatus.OK, res)
                    return
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "not_found"})
            except FileNotFoundError:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "session_not_found"})
            except (ValueError, json.JSONDecodeError) as exc:
                msg = str(exc)
                label = msg if isinstance(exc, ValueError) and msg in _SAFE_QUEUE_ERRORS else safe_err_label(exc)
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": label})
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": safe_err_label(exc)})

        def do_DELETE(self):
            if not self._check_host():
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "invalid_host"})
                return
            parsed = urlparse(self.path)
            path = parsed.path
            ok, _ = self._check_auth(parsed)
            if not ok:
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "token_required"})
                return
            csrf_ok, csrf_status, csrf_err = self._check_csrf(require_json=False)
            if not csrf_ok:
                self._send_json(csrf_status, {"error": csrf_err})
                return
            try:
                if path.startswith("/api/sessions/"):
                    key = unquote(path[len("/api/sessions/"):]).strip("/")
                    validate_session_key(key)
                    removed = store.delete_session(key)
                    if not removed:
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": "session_not_found"})
                        return
                    self._send_json(HTTPStatus.OK, {"deleted": True, "key": key})
                    return
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "not_found"})
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": safe_err_label(exc)})
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": safe_err_label(exc)})

    return PickerHandler


class PickerHTTPServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, server_address, RequestHandlerClass, bind_and_activate=True):
        if os.name == "nt" and server_address[1] != 0:
            self.allow_reuse_address = False
        self.auth_token = ""
        self._token_lock = threading.Lock()
        super().__init__(server_address, RequestHandlerClass, bind_and_activate)


def create_server(
    port: int = 18765,
    *,
    host: str = "127.0.0.1",
    auth_token: str = "",
    lan_ips: tuple[str, ...] | list[str] = (),
    tunnel: CloudflaredTunnel | None = None,
    store: PickerStore | None = None,
    client_factory=PikPakShareClient,
    index_path: Path = INDEX_HTML_PATH,
    fallback_ephemeral: bool = True,
) -> ThreadingHTTPServer:
    active_store = store if store is not None else PickerStore()
    scanner = ScanManager(active_store, client_factory=client_factory)
    clean_ips = tuple(dict.fromkeys(ip for ip in lan_ips if ip))
    handler = _make_handler(active_store, scanner, index_path, auth_token=auth_token, lan_ips=clean_ips, tunnel=tunnel)
    try:
        srv = PickerHTTPServer((host, port), handler)
    except OSError:
        if fallback_ephemeral and port != 0:
            srv = PickerHTTPServer((host, 0), handler)
        else:
            raise
    srv.auth_token = auth_token
    return srv
