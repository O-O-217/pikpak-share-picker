"""Share tree scanner, local screening state persistence and subset manifest export."""

from __future__ import annotations

from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
import json
import re
import sqlite3
import threading
import time
from typing import Callable

from ..client import PikPakShareClient, parse_share_input, safe_win_name, share_first_page
from ..runtime import HOME, StageHTTPError, atomic_json, expiry_flags, read_json
from .. import watch

_SHARE_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_PARENT_ID_RE = re.compile(r"^[A-Za-z0-9_-]*$")
_SESSION_KEY_RE = re.compile(r"^[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)?$")
MAX_UNDO_STACK = 50
SCAN_TTL = 24 * 3600


def parse_share(raw: str) -> tuple[str, str]:
    """Parse a PikPak share URL, embedded URL text, or share_id[/parent_id]."""
    text = (raw or "").strip()
    if not text:
        raise ValueError("empty_share")
    share_id, parent_id = parse_share_input(text)
    if not _SHARE_ID_RE.fullmatch(share_id) or not _PARENT_ID_RE.fullmatch(parent_id):
        raise ValueError("invalid_share")
    return share_id, parent_id


def session_key(share_id: str, parent_id: str = "") -> str:
    if not _SHARE_ID_RE.fullmatch(share_id) or not _PARENT_ID_RE.fullmatch(parent_id):
        raise ValueError("invalid_share")
    return f"{share_id}.{parent_id}" if parent_id else share_id


def validate_session_key(key: str) -> str:
    if not isinstance(key, str) or not _SESSION_KEY_RE.fullmatch(key):
        raise ValueError("invalid_session_key")
    return key


def _extract_duration_sec(item: dict) -> int | None:
    meta = item.get("video_media_metadata")
    raw = meta.get("duration") if isinstance(meta, dict) else None
    if raw is None:
        medias = item.get("medias")
        if isinstance(medias, list) and medias and isinstance(medias[0], dict):
            video = medias[0].get("video")
            if isinstance(video, dict):
                raw = video.get("duration")
    if isinstance(raw, (int, float)) and not isinstance(raw, bool) and raw > 0:
        return int(raw)
    if isinstance(raw, str):
        s = raw.strip()
        try:
            val = float(s)
            if val > 0:
                return int(val)
        except ValueError:
            pass
    return None


class ScanCheckpoint:
    """One writer per scan. Persist only the listing fields needed to rebuild the tree."""

    def __init__(self, root_dir: Path, key: str, *, fresh: bool = False):
        self.key = validate_session_key(key)
        root_dir.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(root_dir / "scan.sqlite3", timeout=10)
        self.reused = 0
        self.restarted = set()
        try:
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA synchronous=NORMAL")
            with self.db:
                self.db.execute("""CREATE TABLE IF NOT EXISTS pages (
                    scope TEXT, folder TEXT, cursor TEXT, payload TEXT, saved REAL,
                    PRIMARY KEY (scope, folder, cursor)) WITHOUT ROWID""")
                self.db.execute("DELETE FROM pages WHERE scope IN "
                                "(SELECT scope FROM pages GROUP BY scope HAVING MAX(saved) < ?)",
                                (time.time() - SCAN_TTL,))
                if fresh:
                    self.clear()
            self.resuming = self.db.execute("SELECT 1 FROM pages WHERE scope=? LIMIT 1",
                                            (self.key,)).fetchone() is not None
        except BaseException:
            self.db.close()
            raise

    def close(self):
        self.db.close()

    @staticmethod
    def pending(root_dir: Path) -> dict[str, int]:
        path = root_dir / "scan.sqlite3"
        if not path.is_file():
            return {}
        with closing(sqlite3.connect(path)) as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='pages'").fetchone():
                return {}
            return dict(db.execute("SELECT scope, COUNT(*) FROM pages GROUP BY scope HAVING MAX(saved)>=?",
                                   (time.time() - SCAN_TTL,)))

    def read(self, folder, cursor):
        if not self.resuming:
            return None
        row = self.db.execute("SELECT payload FROM pages WHERE scope=? AND folder=? AND cursor=?",
                              (self.key, folder, cursor)).fetchone()
        return json.loads(row[0]) if row else None

    def save(self, folder, cursor, page):
        files = []
        for item in page.get("files") or []:
            rec = {k: item[k] for k in ("id", "kind", "name", "size", "mime_type", "file_category",
                                       "thumbnail_link", "hash") if k in item}
            duration = _extract_duration_sec(item)
            if duration is not None:
                rec["video_media_metadata"] = {"duration": duration}
            files.append(rec)
        payload = json.dumps({"files": files, "next_page_token": page.get("next_page_token") or ""},
                             ensure_ascii=False, separators=(",", ":"))
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO pages VALUES(?,?,?,?,?)",
                            (self.key, folder, cursor, payload, time.time()))

    def reset_folder(self, folder):
        with self.db:
            self.db.execute("DELETE FROM pages WHERE scope=? AND folder=?", (self.key, folder))
        self.restarted.add(folder)

    def clear(self):
        with self.db:
            self.db.execute("DELETE FROM pages WHERE scope=?", (self.key,))


class ScanCursorExpired(Exception):
    """The rejected folder has been invalidated. Rebuild from the remaining pages."""


def scan_share_tree(
    client: PikPakShareClient,
    share_id: str,
    pass_code: str = "",
    start_parent_id: str = "",
    on_progress: Callable[[int, int, int], None] | None = None,
    on_progress_detail: Callable[[int, int, int, int], None] | None = None,
    max_workers: int = 5,
    checkpoint: ScanCheckpoint | None = None,
) -> dict:
    """Recursively scan a PikPak share into a folder/file tree without account login."""
    root = client.get_share_root(share_id, pass_code=pass_code)
    page = share_first_page(client, share_id, root, start_parent_id)
    pass_code_token = root.get("pass_code_token", "")
    title = (root.get("title") or "").strip() or share_id

    expires_at = None
    try:
        exp_secs = int(root.get("expiration_left_seconds"))
    except (TypeError, ValueError):
        exp_secs = 0
    if exp_secs > 0:
        expires_at = int(time.time()) + exp_secs

    folder_count = 0
    folders_scanned = 0
    file_count = 0
    total_bytes = 0

    def report():
        if on_progress is not None:
            on_progress(folder_count, file_count, total_bytes)
        if on_progress_detail is not None:
            on_progress_detail(folders_scanned, folder_count, file_count, total_bytes)

    pending = deque()
    continuations = deque()
    seen_ids = {start_parent_id: None}
    seen_pages = set()

    def consume(node, cursor, response, cached=False):
        nonlocal folder_count, folders_scanned, file_count, total_bytes
        pid = node["id"]
        if response.get("share_status") not in (None, "", "OK"):
            raise RuntimeError("share_unavailable")
        next_token = response.get("next_page_token") or ""
        if next_token:
            if (pid, next_token) in seen_pages:
                raise RuntimeError("scan_page_loop")
            seen_pages.add((pid, next_token))
            continuations.append((node, next_token))
        rel_parts = node["rel_parts"]
        ancestors = node["ancestor_ids"]
        for item in response.get("files") or []:
            kind = item.get("kind", "")
            name = item.get("name", "") or "unnamed"
            fid = item.get("id", "")
            if not fid:
                continue
            if fid in seen_ids:
                if fid == pid or fid in ancestors:
                    raise RuntimeError("scan_folder_loop")
                if seen_ids[fid] != pid:
                    raise RuntimeError("scan_id_conflict")
                continue
            seen_ids[fid] = pid
            if kind == "drive#folder":
                folder_count += 1
                child_node = {
                    "id": fid,
                    "name": name,
                    "parent_id": pid,
                    "rel_parts": rel_parts + [safe_win_name(name)],
                    "ancestor_ids": ancestors + [fid],
                    "folders": [],
                    "files": [],
                }
                node["folders"].append(child_node)
                pending.append((child_node, ""))
            else:
                size = int(item.get("size") or 0)
                file_count += 1
                total_bytes += size
                rec = {
                    "id": fid,
                    "name": name,
                    "parent_id": pid,
                    "rel_parts": rel_parts + [safe_win_name(name)],
                    "ancestor_ids": list(ancestors),
                    "size": size,
                    "mime_type": item.get("mime_type", ""),
                    "file_category": item.get("file_category", ""),
                    "thumbnail_link": item.get("thumbnail_link") or "",
                }
                h = str(item.get("hash") or "").strip().lower()
                if h:
                    rec["hash"] = h
                dur = _extract_duration_sec(item)
                if dur is not None:
                    rec["duration"] = dur
                node["files"].append(rec)
        if checkpoint:
            if cached:
                checkpoint.reused += 1
            else:
                checkpoint.save(pid, cursor, response)
        if not next_token:
            folders_scanned += 1
        report()

    init_anc = [start_parent_id] if start_parent_id else []
    tree = {
        "id": start_parent_id,
        "name": title,
        "parent_id": "",
        "rel_parts": [],
        "ancestor_ids": init_anc,
        "folders": [],
        "files": [],
    }
    # Always verify access and the starting directory against a fresh response.
    if checkpoint and checkpoint.resuming:
        old = checkpoint.read(start_parent_id, "")
        if old:
            def first_ids(data):
                return [f.get("id") for f in data.get("files") or []]
            if first_ids(old) != first_ids(page):
                checkpoint.reset_folder(start_parent_id)
            elif old.get("next_page_token") and page.get("next_page_token"):
                page = dict(page, next_page_token=old["next_page_token"])
    consume(tree, "", page)
    workers = max(1, min(8, int(max_workers or 1)))
    if pending or continuations:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            in_flight: dict = {}
            prefer_next = True
            try:
                while pending or continuations or in_flight:
                    while (pending or continuations) and len(in_flight) < workers:
                        use_next = bool(continuations) and (prefer_next or not pending)
                        node, cursor = (continuations if use_next else pending).popleft()
                        prefer_next = not use_next
                        cached = checkpoint.read(node["id"], cursor) if checkpoint else None
                        if cached is not None:
                            consume(node, cursor, cached, cached=True)
                            continue
                        fut = pool.submit(client.get_share_detail, share_id, pass_code_token,
                                          parent_id=node["id"], page_token=cursor)
                        in_flight[fut] = (node, cursor)
                    if not in_flight:
                        break
                    done, _ = wait(in_flight, return_when=FIRST_COMPLETED)
                    for fut in done:
                        node, cursor = in_flight.pop(fut)
                        try:
                            response = fut.result()
                        except StageHTTPError as exc:
                            if (cursor and checkpoint and checkpoint.resuming
                                    and node["id"] not in checkpoint.restarted and exc.stage == "share_api"
                                    and exc.response is not None and exc.response.status_code in (400, 410, 422)):
                                checkpoint.reset_folder(node["id"])
                                raise ScanCursorExpired from None
                            raise
                        consume(node, cursor, response)
            finally:
                for rem in in_flight:
                    rem.cancel()
    session = {
        "version": 1,
        "key": session_key(share_id, start_parent_id),
        "share_id": share_id,
        "parent_id": start_parent_id,
        "title": title,
        "scanned_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "rev": 1,
        "tree": tree,
        "deleted_ids": [],
        "copied_deleted_ids": [],
    }
    if expires_at is not None:
        session["expires_at"] = expires_at
    return session


def collect_valid_ids(tree: dict) -> set[str]:
    """Return all deletable descendant node IDs (excludes the root node itself)."""
    ids: set[str] = set()

    def walk(node: dict, is_root: bool):
        if not is_root and node.get("id"):
            ids.add(node["id"])
        for f in node.get("files") or []:
            if f.get("id"):
                ids.add(f["id"])
        for sub in node.get("folders") or []:
            walk(sub, False)

    walk(tree, True)
    return ids


def _clean_id_list(raw, valid_ids: set[str]) -> list[str]:
    if not isinstance(raw, list):
        return []
    return sorted({nid for nid in raw if isinstance(nid, str) and nid in valid_ids})


def _clean_undo_enqueue(raw) -> list[dict[str, str]]:
    if not isinstance(raw, list):
        return []
    out: list[dict[str, str]] = []
    for item in raw[:20]:
        if isinstance(item, dict) and isinstance(item.get("share"), str) and isinstance(item.get("out"), str):
            share = item["share"].strip()
            out_dir = item["out"].strip()
            if share and out_dir:
                out.append({"share": share, "out": out_dir})
    return out


def _clean_delta_map(raw, valid_ids: set[str]) -> dict[str, bool]:
    if not isinstance(raw, dict):
        return {}
    return {
        nid: bool(val)
        for nid, val in raw.items()
        if isinstance(nid, str) and nid in valid_ids and isinstance(val, bool)
    }


def _clean_client_id(raw) -> str:
    return str(raw or "").strip()[:64]


def _build_delta_entry(
    prev_direct: set[str],
    prev_copied: set[str],
    next_direct: set[str],
    next_copied: set[str],
    *,
    client_id: str = "",
    undo_enqueue: list[dict] | None = None,
) -> dict:
    changed_direct = prev_direct ^ next_direct
    changed_copied = prev_copied ^ next_copied
    entry: dict = {
        "kind": "delta",
        "client_id": _clean_client_id(client_id),
        "prev_direct": {fid: (fid in prev_direct) for fid in sorted(changed_direct)},
        "prev_copied": {fid: (fid in prev_copied) for fid in sorted(changed_copied)},
    }
    cleaned_uq = _clean_undo_enqueue(undo_enqueue)
    if cleaned_uq:
        entry["undo_enqueue"] = cleaned_uq
    return entry


def _clean_undo_propagated(raw) -> list[dict]:
    if not isinstance(raw, list):
        return []
    out: list[dict] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        skey = str(item.get("key") or "").strip()
        ids = item.get("ids")
        if not skey or not isinstance(ids, list):
            continue
        clean_ids = list(dict.fromkeys(str(x).strip() for x in ids if isinstance(x, str) and x.strip()))
        if clean_ids:
            out.append({"key": skey, "ids": clean_ids})
    return out


def _slim_tree_for_client(node: dict) -> dict:
    slim_files: list[dict] = []
    for f in node.get("files") or ():
        rec = {
            "id": f.get("id", ""),
            "name": f.get("name", ""),
            "size": int(f.get("size") or 0),
        }
        for opt in ("hash", "thumbnail_link", "mime_type", "file_category", "duration"):
            val = f.get(opt)
            if val:
                rec[opt] = val
        slim_files.append(rec)
    return {
        "id": node.get("id", ""),
        "name": node.get("name", ""),
        "files": slim_files,
        "folders": [_slim_tree_for_client(sub) for sub in (node.get("folders") or ())],
    }


def _normalize_undo_entry(entry, valid_ids: set[str], fallback_copied: list[str]) -> dict | None:
    if isinstance(entry, dict):
        prop = _clean_undo_propagated(entry.get("propagated"))
        if entry.get("kind") == "delta":
            pd = _clean_delta_map(entry.get("prev_direct"), valid_ids)
            pc = _clean_delta_map(entry.get("prev_copied"), valid_ids)
            uq = _clean_undo_enqueue(entry.get("undo_enqueue"))
            if not pd and not pc and not uq and not prop:
                return None
            res: dict = {
                "kind": "delta",
                "client_id": _clean_client_id(entry.get("client_id")),
                "prev_direct": pd,
                "prev_copied": pc,
            }
            if uq:
                res["undo_enqueue"] = uq
            if prop:
                res["propagated"] = prop
            return res
        raw_d = entry.get("deleted_ids") if "deleted_ids" in entry else entry.get("direct")
        raw_c = entry.get("copied_deleted_ids") if "copied_deleted_ids" in entry else entry.get("copied")
        d = _clean_id_list(raw_d, valid_ids)
        c = [nid for nid in _clean_id_list(raw_c, valid_ids) if nid not in set(d)]
        res = {"deleted_ids": d, "copied_deleted_ids": c}
        cid = _clean_client_id(entry.get("client_id"))
        if cid:
            res["client_id"] = cid
        uq = _clean_undo_enqueue(entry.get("undo_enqueue"))
        if uq:
            res["undo_enqueue"] = uq
        if prop:
            res["propagated"] = prop
        return res
    if isinstance(entry, list):
        d = _clean_id_list(entry, valid_ids)
        d_set = set(d)
        return {"deleted_ids": d, "copied_deleted_ids": [nid for nid in fallback_copied if nid not in d_set]}
    return None


def _share_item_url(share_id: str, parent_id: str, target_id: str) -> str:
    fid = target_id or parent_id or ""
    return f"https://mypikpak.com/s/{share_id}/{fid}" if fid else f"https://mypikpak.com/s/{share_id}"


def compute_stats(
    tree: dict,
    deleted_ids: list[str] | set[str],
    copied_deleted_ids: list[str] | set[str] = (),
) -> dict:
    """Compute recursive original/kept/direct-deleted/copied-deleted size and item counts."""
    deleted = set(deleted_ids)
    copied = set(copied_deleted_ids) - deleted
    total_bytes = 0
    kept_bytes = 0
    direct_bytes = 0
    copied_bytes = 0
    total_files = 0
    kept_files = 0
    direct_files = 0
    copied_files = 0
    total_folders = 0
    kept_folders = 0

    def walk(node: dict, is_root: bool, anc_reason: str):
        nonlocal total_bytes, kept_bytes, direct_bytes, copied_bytes
        nonlocal total_files, kept_files, direct_files, copied_files
        nonlocal total_folders, kept_folders
        node_reason = anc_reason
        if not is_root and not node_reason:
            nid = node.get("id")
            if nid in deleted:
                node_reason = "direct"
            elif nid in copied:
                node_reason = "copied"
        if not is_root:
            total_folders += 1
            if not node_reason:
                kept_folders += 1
        for f in node.get("files") or []:
            size = int(f.get("size") or 0)
            total_files += 1
            total_bytes += size
            fid = f.get("id")
            if fid in deleted:
                reason = "direct"
            elif fid in copied:
                reason = "copied"
            else:
                reason = node_reason
            if reason == "direct":
                direct_files += 1
                direct_bytes += size
            elif reason == "copied":
                copied_files += 1
                copied_bytes += size
            else:
                kept_files += 1
                kept_bytes += size
        for sub in node.get("folders") or []:
            walk(sub, False, node_reason)

    walk(tree, True, "")
    return {
        "total_bytes": total_bytes,
        "kept_bytes": kept_bytes,
        "deleted_bytes": total_bytes - kept_bytes,
        "direct_deleted_bytes": direct_bytes,
        "copied_deleted_bytes": copied_bytes,
        "total_files": total_files,
        "kept_files": kept_files,
        "deleted_files": total_files - kept_files,
        "direct_deleted_files": direct_files,
        "copied_deleted_files": copied_files,
        "total_folders": total_folders,
        "kept_folders": kept_folders,
        "explicit_deleted_count": len(deleted) + len(copied),
        "direct_deleted_count": len(deleted),
        "copied_deleted_count": len(copied),
    }


def collect_kept_files(
    tree: dict,
    deleted_ids: list[str] | set[str],
    copied_deleted_ids: list[str] | set[str] = (),
) -> list[dict]:
    """Flatten kept files into exact pikpak downloader manifest schema."""
    excluded = set(deleted_ids) | set(copied_deleted_ids)
    kept: list[dict] = []

    def walk(node: dict, is_root: bool):
        if not is_root and node.get("id") in excluded:
            return
        for f in node.get("files") or []:
            if f.get("id") in excluded:
                continue
            row = {
                "id": f["id"],
                "name": f["name"],
                "rel_parts": list(f["rel_parts"]),
                "ancestor_ids": list(f["ancestor_ids"]),
                "size": int(f["size"]),
                "mime_type": f.get("mime_type", ""),
                "file_category": f.get("file_category", ""),
            }
            h = str(f.get("hash") or "").strip().lower()
            if h:
                row["hash"] = h
            kept.append(row)
        for sub in node.get("folders") or []:
            walk(sub, False)

    walk(tree, True)
    return kept


def _folder_totals(node: dict) -> tuple[int, int]:
    files = len(node.get("files") or [])
    size = sum(int(f.get("size") or 0) for f in (node.get("files") or []))
    for sub in node.get("folders") or []:
        sf, sb = _folder_totals(sub)
        files += sf
        size += sb
    return files, size


def build_record_items(data: dict, bucket: str, ids: list[str]) -> list[dict]:
    id_set = set(ids)
    if not id_set:
        return []
    share_id = data["share_id"]
    parent_id = data.get("parent_id", "")
    items: list[dict] = []

    def walk(node: dict, is_root: bool):
        if not is_root and node.get("id") in id_set:
            fc, sz = _folder_totals(node)
            items.append({
                "id": node["id"],
                "kind": "folder",
                "name": node.get("name", ""),
                "rel_parts": list(node.get("rel_parts") or []),
                "size": sz,
                "file_count": fc,
                "share_url": _share_item_url(share_id, parent_id, node["id"]),
            })
        for f in node.get("files") or []:
            if f.get("id") in id_set:
                items.append({
                    "id": f["id"],
                    "kind": "file",
                    "name": f.get("name", ""),
                    "rel_parts": list(f.get("rel_parts") or []),
                    "size": int(f.get("size") or 0),
                    "file_count": 1,
                    "share_url": _share_item_url(share_id, parent_id, f.get("parent_id") or ""),
                })
        for sub in node.get("folders") or []:
            walk(sub, False)

    walk(data["tree"], True)
    return items


def _mtime_or_zero(path: Path) -> float:
    try:
        return path.stat().st_mtime
    except OSError:
        return 0.0


class PickerStore:
    """Thread-safe local JSON persistence under pikpak/runtime/picker/."""

    def __init__(self, base_dir: Path | None = None):
        self.root_dir = Path(base_dir) if base_dir is not None else HOME / "picker"
        self.sessions_dir = self.root_dir / "sessions"
        self.exports_dir = self.root_dir / "exports"
        self._lock = threading.Lock()
        self._json_cache: dict[Path, tuple[int, int, dict]] = {}
        self._slim_cache: dict[Path, tuple[int, int, dict]] = {}

    def _read_cached_json(self, path: Path) -> dict:
        stat = path.stat()
        hit = self._json_cache.get(path)
        if hit is not None and hit[0] == stat.st_mtime_ns and hit[1] == stat.st_size:
            return hit[2]
        data = read_json(path)
        data["stats"] = compute_stats(data["tree"], data.get("deleted_ids") or [],
                                      data.get("copied_deleted_ids") or [])
        self._json_cache[path] = (stat.st_mtime_ns, stat.st_size, data)
        return data

    def _session_path(self, key: str) -> Path:
        validate_session_key(key)
        return self.sessions_dir / f"{key}.json"

    def _record_path(self, key: str, bucket: str) -> Path:
        validate_session_key(key)
        if bucket not in ("direct", "copied"):
            raise ValueError("invalid_bucket")
        return self.exports_dir / f"records_{bucket}_{key}.json"

    def _build_record_payload(self, data: dict, bucket: str) -> dict:
        field = "deleted_ids" if bucket == "direct" else "copied_deleted_ids"
        ids = list(data.get(field) or [])
        items = build_record_items(data, bucket, ids)
        return {
            "share_id": data["share_id"],
            "parent_id": data.get("parent_id", ""),
            "bucket": bucket,
            "updated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "count": len(items),
            "file_count": sum(int(it["file_count"]) for it in items),
            "total_bytes": sum(int(it["size"]) for it in items),
            "ids": [it["id"] for it in items],
            "items": items,
        }

    def _sync_record_files(self, data: dict) -> None:
        key = data["key"]
        for bucket in ("direct", "copied"):
            path = self._record_path(key, bucket)
            payload = self._build_record_payload(data, bucket)
            if payload["count"]:
                atomic_json(path, payload)
            else:
                path.unlink(missing_ok=True)

    def has_session(self, key: str) -> bool:
        return self._session_path(key).is_file()

    def load_session(self, key: str) -> dict:
        path = self._session_path(key)
        with self._lock:
            if not path.is_file():
                raise FileNotFoundError(key)
            data = dict(self._read_cached_json(path))
        data.setdefault("deleted_ids", [])
        data.setdefault("copied_deleted_ids", [])
        data["rev"] = int(data.get("rev") or 1)
        undo_stack = data.pop("undo_stack", None)
        data["undo_depth"] = len(undo_stack) if isinstance(undo_stack, list) else 0
        data["stats"] = dict(data["stats"])
        return data

    def slim_tree(self, key: str) -> dict:
        path = self._session_path(key)
        with self._lock:
            if not path.is_file():
                raise FileNotFoundError(key)
            stat = path.stat()
            hit = self._slim_cache.get(path)
            if hit is not None and hit[0] == stat.st_mtime_ns and hit[1] == stat.st_size:
                return hit[2]
            slim = _slim_tree_for_client(self._read_cached_json(path)["tree"])
            self._slim_cache[path] = (stat.st_mtime_ns, stat.st_size, slim)
            return slim

    def attach_undo_propagated(self, key: str, propagated: list[dict], client_id: str = "") -> None:
        cleaned = _clean_undo_propagated(propagated)
        if not cleaned:
            return
        path = self._session_path(key)
        cid = _clean_client_id(client_id)
        with self._lock:
            if not path.is_file():
                return
            data = read_json(path)
            undo_stack = data.get("undo_stack")
            if not isinstance(undo_stack, list) or not undo_stack:
                return
            idx = len(undo_stack) - 1
            if cid:
                found = next(
                    (i for i in range(len(undo_stack) - 1, -1, -1)
                     if isinstance(undo_stack[i], dict)
                     and _clean_client_id(undo_stack[i].get("client_id")) == cid),
                    -1,
                )
                if found >= 0:
                    idx = found
            target = undo_stack[idx]
            if isinstance(target, dict):
                target["propagated"] = cleaned
                data.pop("stats", None)
                data.pop("undo_depth", None)
                atomic_json(path, data, compact=True)
                self._json_cache.pop(path, None)
                self._slim_cache.pop(path, None)

    def session_state(self, key: str) -> dict:
        data = self.load_session(key)
        return {
            "deleted_ids": data["deleted_ids"],
            "copied_deleted_ids": data["copied_deleted_ids"],
            "undo_depth": data["undo_depth"],
            "rev": int(data.get("rev") or 1),
            "stats": data["stats"],
        }

    def session_revs(self) -> dict[str, int]:
        with self._lock:
            if not self.sessions_dir.is_dir():
                return {}
            revs: dict[str, int] = {}
            for path in self.sessions_dir.glob("*.json"):
                try:
                    data = self._read_cached_json(path)
                    k = data.get("key") or path.stem
                    revs[str(k)] = int(data.get("rev") or 1)
                except Exception:
                    continue
            return revs

    def save_scanned_session(self, session: dict) -> dict:
        key = validate_session_key(session["key"])
        path = self._session_path(key)
        valid_ids = collect_valid_ids(session["tree"])
        with self._lock:
            preserved_deleted: list[str] = []
            preserved_copied: list[str] = []
            preserved_undo: list[dict] = []
            next_rev = int(session.get("rev") or 1)
            tree_rev = 1
            if path.is_file():
                old = read_json(path)
                next_rev = int(old.get("rev") or 1) + 1
                tree_rev = int(old.get("tree_rev") or 1) + 1
                preserved_deleted = _clean_id_list(old.get("deleted_ids") or [], valid_ids)
                d_set = set(preserved_deleted)
                preserved_copied = [nid for nid in _clean_id_list(old.get("copied_deleted_ids") or [], valid_ids) if nid not in d_set]
                old_undo = old.get("undo_stack") or []
                if isinstance(old_undo, list):
                    for step in old_undo[-MAX_UNDO_STACK:]:
                        norm = _normalize_undo_entry(step, valid_ids, preserved_copied)
                        if norm is not None:
                            preserved_undo.append(norm)
            merged_deleted = list(dict.fromkeys([*preserved_deleted, *_clean_id_list(session.get("deleted_ids") or [], valid_ids)]))
            d_set = set(merged_deleted)
            merged_copied = [
                nid for nid in dict.fromkeys([*preserved_copied, *_clean_id_list(session.get("copied_deleted_ids") or [], valid_ids)])
                if nid not in d_set
            ]
            payload = dict(session)
            payload["rev"] = next_rev
            payload["tree_rev"] = tree_rev
            payload["deleted_ids"] = merged_deleted
            payload["copied_deleted_ids"] = merged_copied
            payload["undo_stack"] = preserved_undo
            payload.pop("stats", None)
            payload.pop("undo_depth", None)
            payload.setdefault("updated_at", payload.get("scanned_at") or datetime.now(timezone.utc).isoformat(timespec="seconds"))
            atomic_json(path, payload, compact=True)
            stat = path.stat()
            stats = compute_stats(payload["tree"], merged_deleted, merged_copied)
            self._json_cache[path] = (stat.st_mtime_ns, stat.st_size, dict(payload, stats=stats))
            self._slim_cache.pop(path, None)
            self._sync_record_files(payload)
        payload.pop("undo_stack", None)
        payload["undo_depth"] = len(preserved_undo)
        payload["stats"] = dict(stats)
        return payload

    def list_sessions(self) -> list[dict]:
        watched_shares: set[str] = set()
        try:
            wp = watch.watchlist_path()
            if wp.is_file():
                w_items = read_json(wp)
                if isinstance(w_items, list):
                    for entry in w_items:
                        if isinstance(entry, dict):
                            s = str(entry.get("share") or "").strip()
                            if s:
                                watched_shares.add(s)
        except Exception:
            watched_shares = set()
        now = time.time()
        with self._lock:
            if not self.sessions_dir.is_dir():
                return []
            paths = sorted(self.sessions_dir.glob("*.json"), key=_mtime_or_zero, reverse=True)
            items: list[dict] = []
            for path in paths:
                try:
                    data = self._read_cached_json(path)
                    stats = data["stats"]
                    exp_raw = data.get("expires_at")
                    exp_soon, is_expired = expiry_flags(exp_raw, now)
                    sid = data["share_id"]
                    pid = data.get("parent_id", "")
                    share_str = f"{sid}/{pid}" if pid else sid
                    items.append(
                        {
                            "key": data["key"],
                            "share_id": sid,
                            "parent_id": pid,
                            "title": data.get("title") or sid,
                            "scanned_at": data.get("scanned_at", ""),
                            "updated_at": data.get("updated_at") or data.get("scanned_at", ""),
                            "rev": int(data.get("rev") or 1),
                            "expires_at": exp_raw,
                            "expiring_soon": exp_soon,
                            "expired": is_expired,
                            "watched": share_str in watched_shares,
                            **stats,
                        }
                    )
                except Exception:
                    continue
            return items

    def update_deleted(
        self,
        key: str,
        *,
        bucket: str = "direct",
        add_ids: list[str] | None = None,
        remove_ids: list[str] | None = None,
        set_ids: list[str] | None = None,
        undo_enqueue: list[dict] | None = None,
        client_id: str = "",
    ) -> dict:
        if bucket not in ("direct", "copied", "both"):
            raise ValueError("invalid_bucket")
        path = self._session_path(key)
        with self._lock:
            if not path.is_file():
                raise FileNotFoundError(key)
            data = read_json(path)
            valid_ids = collect_valid_ids(data["tree"])
            prev_direct = _clean_id_list(data.get("deleted_ids") or [], valid_ids)
            prev_direct_set = set(prev_direct)
            prev_copied = [nid for nid in _clean_id_list(data.get("copied_deleted_ids") or [], valid_ids) if nid not in prev_direct_set]
            prev_copied_set = set(prev_copied)

            cur_direct = set(prev_direct)
            cur_copied = set(prev_copied)
            if set_ids is not None:
                new_set = set(_clean_id_list(set_ids, valid_ids))
                if bucket == "direct":
                    cur_direct = new_set
                    cur_copied -= new_set
                elif bucket == "copied":
                    cur_copied = new_set
                    cur_direct -= new_set
                else:
                    cur_direct = set(new_set)
                    cur_copied = set()
            else:
                if add_ids:
                    for nid in add_ids:
                        if isinstance(nid, str) and nid in valid_ids:
                            if bucket == "copied":
                                cur_copied.add(nid)
                                cur_direct.discard(nid)
                            else:
                                cur_direct.add(nid)
                                cur_copied.discard(nid)
                if remove_ids:
                    for nid in remove_ids:
                        if bucket in ("direct", "both"):
                            cur_direct.discard(nid)
                        if bucket in ("copied", "both"):
                            cur_copied.discard(nid)

            next_direct_set = set(cur_direct)
            next_copied_set = set(cur_copied - cur_direct)
            next_direct = sorted(next_direct_set)
            next_copied = sorted(next_copied_set)
            undo_stack = [s for s in (data.get("undo_stack") or []) if isinstance(s, (list, dict))]
            rev = int(data.get("rev") or 1)
            if next_direct != prev_direct or next_copied != prev_copied:
                delta = _build_delta_entry(
                    prev_direct_set,
                    prev_copied_set,
                    next_direct_set,
                    next_copied_set,
                    client_id=client_id,
                    undo_enqueue=undo_enqueue,
                )
                undo_stack.append(delta)
                if len(undo_stack) > MAX_UNDO_STACK:
                    undo_stack = undo_stack[-MAX_UNDO_STACK:]
                rev += 1
                data["rev"] = rev
                data["deleted_ids"] = next_direct
                data["copied_deleted_ids"] = next_copied
                data["undo_stack"] = undo_stack
                data.pop("stats", None)
                data.pop("undo_depth", None)
                data["updated_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
                atomic_json(path, data, compact=True)
                self._json_cache.pop(path, None)
                self._slim_cache.pop(path, None)
                self._sync_record_files(data)
            stats = compute_stats(data["tree"], next_direct, next_copied)
        return {
            "deleted_ids": next_direct,
            "copied_deleted_ids": next_copied,
            "undo_depth": len(undo_stack),
            "rev": rev,
            "stats": stats,
        }

    def undo_deleted(self, key: str, client_id: str = "") -> dict:
        path = self._session_path(key)
        cid = _clean_client_id(client_id)
        with self._lock:
            if not path.is_file():
                raise FileNotFoundError(key)
            data = read_json(path)
            valid_ids = collect_valid_ids(data["tree"])
            cur_direct = _clean_id_list(data.get("deleted_ids") or [], valid_ids)
            cur_direct_set = set(cur_direct)
            cur_copied = [nid for nid in _clean_id_list(data.get("copied_deleted_ids") or [], valid_ids) if nid not in cur_direct_set]
            undo_stack = [s for s in (data.get("undo_stack") or []) if isinstance(s, (list, dict))]
            rev = int(data.get("rev") or 1)
            pop_idx = len(undo_stack) - 1
            if cid:
                pop_idx = next((i for i in range(len(undo_stack) - 1, -1, -1)
                                if isinstance(undo_stack[i], dict)
                                and _clean_client_id(undo_stack[i].get("client_id")) == cid), -1)
            if pop_idx < 0:
                stats = compute_stats(data["tree"], cur_direct, cur_copied)
                return {
                    "deleted_ids": cur_direct,
                    "copied_deleted_ids": cur_copied,
                    "undo_propagated": [],
                    "undo_depth": 0,
                    "rev": rev,
                    "undone": False,
                    "stats": stats,
                }
            norm = _normalize_undo_entry(undo_stack.pop(pop_idx), valid_ids, cur_copied)
            if norm is None:
                next_direct = cur_direct
                next_copied = cur_copied
                undo_enqueue = []
                undo_propagated = []
            elif norm.get("kind") == "delta":
                next_direct_set = set(cur_direct)
                next_copied_set = set(cur_copied)
                for fid, was_in in norm["prev_direct"].items():
                    if was_in:
                        next_direct_set.add(fid)
                        next_copied_set.discard(fid)
                    else:
                        next_direct_set.discard(fid)
                for fid, was_in in norm["prev_copied"].items():
                    if was_in:
                        next_copied_set.add(fid)
                    else:
                        next_copied_set.discard(fid)
                next_direct = sorted(next_direct_set)
                next_copied = sorted(next_copied_set - next_direct_set)
                undo_enqueue = norm.get("undo_enqueue", [])
                undo_propagated = norm.get("propagated", [])
            else:
                next_direct = norm["deleted_ids"]
                next_copied = norm["copied_deleted_ids"]
                undo_enqueue = norm.get("undo_enqueue", [])
                undo_propagated = norm.get("propagated", [])
            rev += 1
            data["rev"] = rev
            data["deleted_ids"] = next_direct
            data["copied_deleted_ids"] = next_copied
            data["undo_stack"] = undo_stack[-MAX_UNDO_STACK:]
            data.pop("stats", None)
            data.pop("undo_depth", None)
            data["updated_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
            atomic_json(path, data, compact=True)
            self._json_cache.pop(path, None)
            self._slim_cache.pop(path, None)
            self._sync_record_files(data)
            stats = compute_stats(data["tree"], next_direct, next_copied)
        return {
            "deleted_ids": next_direct,
            "copied_deleted_ids": next_copied,
            "undo_enqueue": undo_enqueue,
            "undo_propagated": undo_propagated,
            "undo_depth": len(undo_stack),
            "rev": rev,
            "undone": True,
            "stats": stats,
        }

    def import_records(
        self,
        key: str,
        *,
        direct_ids=(),
        copied_ids=(),
        mode: str = "union",
        client_id: str = "",
    ) -> dict:
        if mode not in ("union", "replace"):
            raise ValueError("invalid_mode")
        path = self._session_path(key)
        with self._lock:
            if not path.is_file():
                raise FileNotFoundError(key)
            data = read_json(path)
            valid_ids = collect_valid_ids(data["tree"])
            prev_direct = _clean_id_list(data.get("deleted_ids") or [], valid_ids)
            prev_direct_set = set(prev_direct)
            prev_copied = [nid for nid in _clean_id_list(data.get("copied_deleted_ids") or [], valid_ids) if nid not in prev_direct_set]
            prev_copied_set = set(prev_copied)

            in_direct = set(_clean_id_list(list(direct_ids or ()), valid_ids))
            in_copied = set(_clean_id_list(list(copied_ids or ()), valid_ids)) - in_direct
            if mode == "replace":
                next_direct_set = set(in_direct)
                next_copied_set = set(in_copied)
            else:
                next_direct_set = prev_direct_set | in_direct
                next_copied_set = (prev_copied_set | in_copied) - next_direct_set

            next_direct = sorted(next_direct_set)
            next_copied = sorted(next_copied_set)
            undo_stack = [s for s in (data.get("undo_stack") or []) if isinstance(s, (list, dict))]
            rev = int(data.get("rev") or 1)
            if next_direct != prev_direct or next_copied != prev_copied:
                delta = _build_delta_entry(
                    prev_direct_set,
                    prev_copied_set,
                    next_direct_set,
                    next_copied_set,
                    client_id=client_id,
                )
                undo_stack.append(delta)
                if len(undo_stack) > MAX_UNDO_STACK:
                    undo_stack = undo_stack[-MAX_UNDO_STACK:]
                rev += 1
                data["rev"] = rev
                data["deleted_ids"] = next_direct
                data["copied_deleted_ids"] = next_copied
                data["undo_stack"] = undo_stack
                data.pop("stats", None)
                data.pop("undo_depth", None)
                data["updated_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
                atomic_json(path, data, compact=True)
                self._json_cache.pop(path, None)
                self._slim_cache.pop(path, None)
                self._sync_record_files(data)
            stats = compute_stats(data["tree"], next_direct, next_copied)
        return {
            "deleted_ids": next_direct,
            "copied_deleted_ids": next_copied,
            "undo_depth": len(undo_stack),
            "rev": rev,
            "stats": stats,
        }

    def build_records(self, key: str, bucket: str) -> tuple[dict, str]:
        validate_session_key(key)
        if bucket not in ("direct", "copied"):
            raise ValueError("invalid_bucket")
        data = self.load_session(key)
        payload = self._build_record_payload(data, bucket)
        filename = f"records_{bucket}_{key}.json"
        return payload, filename

    def delete_session(self, key: str) -> bool:
        path = self._session_path(key)
        with self._lock:
            if not path.is_file():
                return False
            path.unlink()
            self._json_cache.pop(path, None)
            self._slim_cache.pop(path, None)
            for bucket in ("direct", "copied"):
                self._record_path(key, bucket).unlink(missing_ok=True)
            return True

    def build_subset_manifest(self, key: str) -> tuple[dict, str]:
        data = self.load_session(key)
        kept_files = collect_kept_files(
            data["tree"],
            data.get("deleted_ids") or [],
            data.get("copied_deleted_ids") or [],
        )
        if not kept_files:
            raise ValueError("empty_selection")
        manifest = {
            "share_id": data["share_id"],
            "parent_id": data.get("parent_id", ""),
            "subset": True,
            "exported_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "files": kept_files,
        }
        share_arg = data["share_id"] + ("/" + data["parent_id"] if data.get("parent_id") else "")
        return manifest, share_arg

    def export_subset_manifest(self, key: str) -> dict:
        validate_session_key(key)
        manifest, share_arg = self.build_subset_manifest(key)
        filename = f"manifest_subset_{key}.json"
        target = (self.exports_dir / filename).absolute()
        with self._lock:
            atomic_json(target, manifest)
        total_bytes = sum(int(f["size"]) for f in manifest["files"])
        enqueue_cmd = f'python -m pikpak enqueue "{share_arg}" --manifest "{target}" --out "<目标目录>"'
        return {
            "path": str(target),
            "filename": filename,
            "file_count": len(manifest["files"]),
            "total_bytes": total_bytes,
            "share_arg": share_arg,
            "enqueue_cmd": enqueue_cmd,
        }
