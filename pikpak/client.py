"""PikPak web session, share enumeration and personal drive operations."""

import hashlib
import json
import re
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import requests

from .runtime import Logger, StageHTTPError, atomic_json, read_json

WEB_CLIENT_ID = "YUMx5nI8ZU8Ap8pm"
WEB_CLIENT_VERSION = "2.0.0"
WEB_PACKAGE_NAME = "mypikpak.com"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
SALTS = [
    "C9qPpZLN8ucRTaTiUMWYS9cQvWOE",
    "+r6CQVxjzJV6LCV",
    "F",
    "pFJRC",
    "9WXYIDGrwTCz2OiVlgZa90qpECPD6olt",
    "/750aCr4lm/Sly/c",
    "RB+DT/gZCrbV",
    "",
    "CyLsf7hdkIRxRm215hl",
    "7xHvLi2tOYP0Y92b",
    "ZGTXXxu8E/MIWaEDB+Sm/",
    "1UI3",
    "E7fP5Pfijd+7K+t6Tg/NhuLq0eEUVChpJSkrKxpO",
    "ihtqpG6FMt65+Xk+tWUH2",
    "NhXXU9rg4XXdzo7u5o",
]
INVALID_WIN_CHARS = re.compile(r'[<>:"/\\|?*\x00-\x1f]')


def md5_hex(s: str) -> str:
    return hashlib.md5(s.encode("utf-8")).hexdigest()


def _build_captcha_sign(client_id: str, device_id: str, ts: str) -> str:
    s = f"{client_id}{WEB_CLIENT_VERSION}{WEB_PACKAGE_NAME}{device_id}{ts}"
    for salt in SALTS:
        s = md5_hex(s + salt)
    return "1." + s


def _extract_api_error(response) -> tuple[str, int | None]:
    try:
        data = response.json()
    except Exception:
        return "", None
    if not isinstance(data, dict):
        return "", None
    err = data.get("error")
    err_str = err if isinstance(err, str) else ""
    raw_code = data.get("error_code")
    code = None
    if isinstance(raw_code, int) and not isinstance(raw_code, bool):
        code = raw_code
    elif isinstance(raw_code, str) and raw_code.isdigit():
        code = int(raw_code)
    return err_str, code

def safe_win_name(name: str) -> str:
    cleaned = INVALID_WIN_CHARS.sub("_", name).strip(" .")
    return cleaned or "unnamed"


SHARE_URL_RE = re.compile(
    r"(?:https?://)?(?:[A-Za-z0-9-]+\.)*mypikpak\.com/s/[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)?",
    re.IGNORECASE,
)


def parse_share_input(raw: str) -> tuple[str, str]:
    raw = (raw or "").strip()
    match = SHARE_URL_RE.search(raw)
    if match:
        url = match.group(0)
        if not url.lower().startswith(("http://", "https://")):
            url = "https://" + url
        parts = [p for p in urlparse(url).path.split("/") if p]
        idx = parts.index("s")
        share_id = parts[idx + 1] if idx + 1 < len(parts) else ""
        parent_id = parts[idx + 2] if idx + 2 < len(parts) else ""
        if share_id:
            return share_id, parent_id
    if raw.startswith("http://") or raw.startswith("https://"):
        parts = [p for p in urlparse(raw).path.split("/") if p]
        if "s" in parts:
            idx = parts.index("s")
            share_id = parts[idx + 1] if idx + 1 < len(parts) else ""
            parent_id = parts[idx + 2] if idx + 2 < len(parts) else ""
            if share_id:
                return share_id, parent_id
        raise ValueError("Cannot parse share_id from URL")
    if "/" in raw:
        share_id, parent_id = raw.split("/", 1)
        return share_id.strip(), parent_id.strip()
    return raw, ""


class PikPakShareClient:
    def __init__(self, api_host: str = "api-drive.mypikpak.com", user_host: str = "user.mypikpak.com", timeout: int = 30):
        self.api_host = api_host
        self.user_host = user_host
        self.timeout = timeout
        self.device_id = uuid.uuid4().hex
        self.sess = requests.Session()
        self.sess.headers.update({"User-Agent": USER_AGENT})
        self._captcha_cache: dict[str, tuple[str, float]] = {}
        self._lock = threading.Lock()
        self._tls = threading.local()
        self._worker_sessions: list[requests.Session] = []
        self._owner_tid = threading.get_ident()

    def _get_session(self) -> requests.Session:
        if threading.get_ident() == self._owner_tid:
            return self.sess
        sess = getattr(self._tls, "sess", None)
        if sess is None:
            sess = requests.Session()
            sess.headers.update({"User-Agent": USER_AGENT})
            self._tls.sess = sess
            with self._lock:
                self._worker_sessions.append(sess)
        return sess

    def close(self):
        with self._lock:
            sessions = [self.sess, *self._worker_sessions]
            self._worker_sessions.clear()
        for sess in sessions:
            try:
                sess.close()
            except Exception:
                pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def _captcha_sign(self, ts: str) -> str:
        return _build_captcha_sign(WEB_CLIENT_ID, self.device_id, ts)

    def get_captcha_token(self, action: str, force: bool = False) -> str:
        now = time.time()
        if not force and action in self._captcha_cache:
            tok, exp = self._captcha_cache[action]
            if now < exp - 20:
                return tok
        for attempt in range(4):
            now = time.time()
            ts = str(int(now * 1000))
            body = {
                "client_id": WEB_CLIENT_ID,
                "action": action,
                "device_id": self.device_id,
                "captcha_token": "",
                "meta": {
                    "captcha_sign": self._captcha_sign(ts),
                    "client_version": WEB_CLIENT_VERSION,
                    "package_name": WEB_PACKAGE_NAME,
                    "timestamp": ts,
                },
            }
            try:
                r = self.sess.post(
                    f"https://{self.user_host}/v1/shield/captcha/init",
                    json=body,
                    headers={"x-client-id": WEB_CLIENT_ID, "x-device-id": self.device_id},
                    timeout=self.timeout,
                )
            except (requests.Timeout, requests.ConnectionError):
                if attempt == 3:
                    raise
                time.sleep(2 ** attempt)
                continue
            if r.status_code == 200:
                data = r.json()
                tok = data.get("captcha_token", "")
                if not tok:
                    if data.get("url"):
                        raise RuntimeError("captcha_interactive_challenge_required")
                    raise RuntimeError("captcha_failed")
                exp = now + int(data.get("expires_in", 300))
                self._captcha_cache = {k: v for k, v in self._captcha_cache.items() if now < v[1] - 20}
                self._captcha_cache[action] = (tok, exp)
                return tok
            err, code = _extract_api_error(r)
            if r.status_code in (400, 408, 429, 500, 502, 503, 504) and attempt < 3:
                delay = 5 * (attempt + 1) if (r.status_code == 429 or err in ("aborted", "too_many_requests") or code == 10) else 2 ** attempt
                time.sleep(delay)
                continue
            raise StageHTTPError("captcha_init", r, err, code)
        raise RuntimeError("captcha_failed")

    def _api_get(self, path: str, params: dict) -> dict:
        action = f"GET:{path}"
        url = f"https://{self.api_host}{path}"
        for attempt in range(3):
            with self._lock:
                tok = self.get_captcha_token(action, force=(attempt > 0))
            headers = {
                "x-client-id": WEB_CLIENT_ID,
                "x-device-id": self.device_id,
                "x-captcha-token": tok,
                "referer": "https://mypikpak.com/",
            }
            try:
                r = self._get_session().get(url, params=params, headers=headers, timeout=self.timeout)
            except (requests.Timeout, requests.ConnectionError):
                if attempt == 2:
                    raise
                time.sleep(2 ** attempt)
                continue
            if r.status_code == 200:
                return r.json()
            if r.status_code in (400, 401, 403, 408, 429, 500, 502, 503, 504) and attempt < 2:
                time.sleep((3.0 if r.status_code == 429 else 1.5) * (attempt + 1))
                continue
            err, code = _extract_api_error(r)
            raise StageHTTPError("share_api", r, err, code)
        raise RuntimeError("api_retries")

    def get_share_root(self, share_id: str, pass_code: str = "", parent_id: str = "") -> dict:
        params = {
            "share_id": share_id,
            "limit": 100,
            "thumbnail_size": "SIZE_LARGE",
            "order": 6,
            "folders_first": "true",
        }
        if pass_code:
            params["pass_code"] = pass_code
        if parent_id:
            params["parent_id"] = parent_id
        return self._api_get("/drive/v1/share", params)

    def get_share_detail(self, share_id: str, pass_code_token: str, parent_id: str = "", page_token: str = "") -> dict:
        params = {
            "share_id": share_id,
            "limit": 100,
            "thumbnail_size": "SIZE_LARGE",
            "order": 6,
            "folders_first": "true",
        }
        if pass_code_token:
            params["pass_code_token"] = pass_code_token
        if parent_id:
            params["parent_id"] = parent_id
        if page_token:
            params["page_token"] = page_token
        return self._api_get("/drive/v1/share/detail", params)

    def get_share_file_info(self, share_id: str, file_id: str, pass_code_token: str = "") -> dict:
        params = {"share_id": share_id, "file_id": file_id}
        if pass_code_token:
            params["pass_code_token"] = pass_code_token
        return self._api_get("/drive/v1/share/file_info", params)


def normalize_device_id(raw: str) -> str:
    if "." in raw:
        parts = raw.split(".")
        if len(parts) >= 2 and len(parts[1]) >= 32:
            return parts[1][:32]
    return raw[:32]


def parse_expires_at(raw) -> float:
    if not raw:
        return 0.0
    if isinstance(raw, (int, float)):
        val = float(raw)
        return val / 1000.0 if val > 1e12 else val
    s = str(raw).strip()
    try:
        val = float(s)
        return val / 1000.0 if val > 1e12 else val
    except ValueError:
        pass
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return 0.0


def validate_auth(auth):
    if auth.get("client_id", WEB_CLIENT_ID) != WEB_CLIENT_ID:
        raise ValueError("web_client_required")
    device = normalize_device_id(auth.get("deviceid", ""))
    if not re.fullmatch("[0-9a-fA-F]{32}", device):
        raise ValueError("invalid_device_id")
    if not auth["credentials"].get("refresh_token"):
        raise ValueError("missing_refresh_token")
    return device


class PikPakDriveClient:
    def __init__(
        self,
        auth_path: Path,
        api_host: str = "api-drive.mypikpak.com",
        user_host: str = "user.mypikpak.com",
        timeout: int = 30,
        logger: Logger | None = None,
    ):
        self.auth_path = auth_path
        self.api_host = api_host
        self.user_host = user_host
        self.timeout = timeout
        self.logger = logger
        self.sess = requests.Session()
        self.sess.headers.update({"User-Agent": USER_AGENT})
        self._lock = threading.Lock()
        self._cap_cache: dict[str, tuple[str, float]] = {}

        self.auth = read_json(auth_path)
        self.client_id = WEB_CLIENT_ID
        self.device_id = validate_auth(self.auth)

    def close(self):
        try:
            self.sess.close()
        except Exception:
            pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    @property
    def cred(self) -> dict:
        return self.auth["credentials"]

    @property
    def user_id(self) -> str:
        return self.cred.get("sub", "")

    def account_id(self) -> str:
        if not self.user_id:
            self._ensure_token(force=True)
        if not self.user_id:
            raise RuntimeError("missing_account")
        return self.user_id

    def _save_auth(self):
        atomic_json(self.auth_path, self.auth)

    def _ensure_token(self, force: bool = False):
        now = time.time()
        exp = parse_expires_at(self.cred.get("expires_at"))
        if not force and self.cred.get("access_token") and exp > now + 300:
            return
        rt = self.cred.get("refresh_token") or ""
        if not rt:
            raise RuntimeError("missing_refresh_token")
        r = self.sess.post(
            f"https://{self.user_host}/v1/auth/token",
            json={
                "client_id": self.client_id,
                "grant_type": "refresh_token",
                "refresh_token": rt,
            },
            headers={"x-client-id": self.client_id, "x-device-id": self.device_id},
            timeout=self.timeout,
        )
        if r.status_code != 200:
            err, code = _extract_api_error(r)
            raise StageHTTPError("auth_refresh", r, err, code)
        data = r.json()
        if not data.get("access_token"):
            raise RuntimeError("refresh_failed")
        if data.get("sub") and self.user_id and data["sub"] != self.user_id:
            raise RuntimeError("ledger_conflict")
        self.cred["access_token"] = data["access_token"]
        if data.get("refresh_token"):
            self.cred["refresh_token"] = data["refresh_token"]
        if data.get("expires_in"):
            self.cred["expires_in"] = int(data["expires_in"])
            self.cred["expires_at"] = int((now + int(data["expires_in"])) * 1000)
        if data.get("sub"):
            self.cred["sub"] = data["sub"]
        self._save_auth()
        if self.logger:
            self.logger.log("AUTH_REFRESH | OK")

    def _cap_sign(self, ts: str) -> str:
        return _build_captcha_sign(self.client_id, self.device_id, ts)

    def get_captcha(self, action: str, force: bool = False) -> str:
        now = time.time()
        if not force and action in self._cap_cache:
            tok, exp = self._cap_cache[action]
            if now < exp - 20:
                return tok
        for attempt in range(4):
            now = time.time()
            ts = str(int(now * 1000))
            meta = {
                "captcha_sign": self._cap_sign(ts),
                "client_version": WEB_CLIENT_VERSION,
                "package_name": WEB_PACKAGE_NAME,
                "timestamp": ts,
            }
            if self.user_id:
                meta["user_id"] = self.user_id
            body = {
                "client_id": self.client_id,
                "action": action,
                "device_id": self.device_id,
                "captcha_token": "",
                "meta": meta,
            }
            try:
                r = self.sess.post(
                    f"https://{self.user_host}/v1/shield/captcha/init",
                    json=body,
                    headers={"x-client-id": self.client_id, "x-device-id": self.device_id},
                    timeout=self.timeout,
                )
            except (requests.Timeout, requests.ConnectionError):
                if attempt == 3:
                    raise
                time.sleep(2 ** attempt)
                continue
            if r.status_code == 200:
                j = r.json()
                tok = j.get("captcha_token") or ""
                if not tok:
                    if j.get("url"):
                        raise RuntimeError("captcha_interactive_challenge_required")
                    raise RuntimeError("captcha_failed")
                exp = now + int(j.get("expires_in", 300))
                self._cap_cache = {k: v for k, v in self._cap_cache.items() if now < v[1] - 20}
                self._cap_cache[action] = (tok, exp)
                return tok
            err, code = _extract_api_error(r)
            if r.status_code in (400, 408, 429, 500, 502, 503, 504) and attempt < 3:
                delay = 5 * (attempt + 1) if (r.status_code == 429 or err in ("aborted", "too_many_requests") or code == 10) else 2 ** attempt
                time.sleep(delay)
                continue
            raise StageHTTPError("captcha_init", r, err, code)
        raise RuntimeError("captcha_failed")

    def api(self, method: str, path: str, params: dict | None = None, payload: dict | None = None) -> dict:
        action = f"{method}:{path}"
        url = f"https://{self.api_host}{path}"
        with self._lock:
            self._ensure_token(force=False)
            for attempt in range(4):
                tok = self.get_captcha(action, force=(attempt > 0))
                headers = {
                    "Authorization": "Bearer " + self.cred["access_token"],
                    "x-client-id": self.client_id,
                    "x-device-id": self.device_id,
                    "x-captcha-token": tok,
                    "referer": "https://mypikpak.com/",
                }
                try:
                    r = self.sess.request(method, url, params=params, json=payload, headers=headers, timeout=self.timeout)
                except (requests.Timeout, requests.ConnectionError):
                    if method != "GET" or attempt == 3:
                        raise
                    time.sleep(2 ** attempt)
                    continue
                if r.status_code == 200:
                    return r.json() if r.content else {}
                err, code = _extract_api_error(r)
                if err == "daily_download_size_exceeded":
                    raise StageHTTPError("drive_api", r, err, code)
                if method == "GET" and r.status_code in (408, 500, 502, 503, 504) and attempt < 3:
                    time.sleep(2 ** attempt)
                    continue
                if (r.status_code == 401 or code == 16 or err in ("unauthenticated", "invalid_token")) and attempt < 2:
                    self._ensure_token(force=True)
                    continue
                if (err in ("captcha_invalid", "captcha_expired") or code == 9) and attempt < 3:
                    time.sleep(1.5)
                    continue
                if (r.status_code == 429 or err in ("aborted", "too_many_requests") or code == 10) and attempt < 3:
                    time.sleep(5 * (attempt + 1))
                    continue
                if method == "GET" and r.status_code == 400 and attempt < 3:
                    if attempt == 2:
                        self._ensure_token(force=True)
                    time.sleep(2 ** attempt)
                    continue
                raise StageHTTPError("drive_api", r, err, code)
            raise RuntimeError("api_retries")

    def get_quota(self) -> tuple[int, int, int]:
        j = self.api("GET", "/drive/v1/about")
        q = j.get("quota") or {}
        if q.get("usage") is None or q.get("limit") is None:
            raise RuntimeError("invalid_quota")
        return int(q["limit"]), int(q["usage"]), int(q.get("usage_in_trash") or 0)

    def list_files(self, parent_id: str = "", trashed: bool = False) -> list[dict]:
        out: list[dict] = []
        pt = ""
        filt = json.dumps({"trashed": {"eq": trashed}})
        while True:
            params = {"parent_id": parent_id, "limit": 100, "filters": filt}
            if pt:
                params["page_token"] = pt
            j = self.api("GET", "/drive/v1/files", params=params)
            out.extend(j.get("files") or [])
            pt = j.get("next_page_token") or ""
            if not pt:
                break
        return out

    def restore_share(self, share_id: str, pass_code_token: str, file_ids: list[str], ancestor_ids: list[str]) -> dict:
        return self.api(
            "POST",
            "/drive/v1/share/restore",
            payload={
                "share_id": share_id,
                "pass_code_token": pass_code_token,
                "file_ids": file_ids,
                "ancestor_ids": ancestor_ids,
            },
        )

    def get_file(self, file_id: str) -> dict:
        return self.api("GET", f"/drive/v1/files/{file_id}")

    def batch_delete(self, ids: list[str]) -> dict:
        if not ids:
            return {}
        return self.api("POST", "/drive/v1/files:batchDelete", payload={"ids": ids})


def share_first_page(client, share_id, root, parent_id):
    if root.get("share_status") not in (None, "", "OK"):
        raise RuntimeError("share_unavailable")
    if not parent_id:
        return root
    # The root endpoint may ignore parent_id. Only detail scopes the first page.
    return client.get_share_detail(share_id, root.get("pass_code_token", ""), parent_id=parent_id)


def walk_share_with_ancestors(
    client: PikPakShareClient, share_id: str, pass_code: str = "", start_parent_id: str = "", *, root=None
) -> tuple[str, list[dict], int]:
    if root is None:
        root = client.get_share_root(share_id, pass_code=pass_code)
    page = share_first_page(client, share_id, root, start_parent_id)
    pass_code_token = root.get("pass_code_token", "")
    files: list[dict] = []
    folder_count = 0

    def collect(entries: list[dict], rel_parts: list[str], ancestors: list[str], next_token: str, pid: str):
        nonlocal folder_count
        subfolders = []

        def handle(batch: list[dict]):
            nonlocal folder_count
            for item in batch:
                kind = item.get("kind", "")
                name = item.get("name", "")
                fid = item.get("id", "")
                if kind == "drive#folder":
                    folder_count += 1
                    subfolders.append((fid, rel_parts + [safe_win_name(name)], ancestors + [fid]))
                else:
                    files.append({
                        "id": fid,
                        "name": name,
                        "rel_parts": rel_parts + [safe_win_name(name)],
                        "ancestor_ids": list(ancestors),
                        "size": int(item.get("size") or 0),
                        "mime_type": item.get("mime_type", ""),
                        "file_category": item.get("file_category", ""),
                        "hash": str(item.get("hash") or "").strip().lower(),
                    })

        handle(entries)
        pt = next_token
        while pt:
            res = client.get_share_detail(share_id, pass_code_token, parent_id=pid, page_token=pt)
            handle(res.get("files") or [])
            pt = res.get("next_page_token") or ""

        for sub_id, sub_rel, sub_anc in subfolders:
            res = client.get_share_detail(share_id, pass_code_token, parent_id=sub_id)
            collect(res.get("files") or [], sub_rel, sub_anc, res.get("next_page_token") or "", sub_id)

    init_anc = [start_parent_id] if start_parent_id else []
    collect(page.get("files") or [], [], init_anc, page.get("next_page_token") or "", start_parent_id)
    return pass_code_token, files, folder_count
