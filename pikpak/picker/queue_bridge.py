"""Local browser-UI bridge for previewing shares/IDs and enqueueing tasks safely."""

from __future__ import annotations

from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import threading
import time

from ..client import PikPakShareClient, safe_win_name, validate_auth, walk_share_with_ancestors
from .. import runtime
from .. import watch
from .store import PickerStore, parse_share

_SAFE_SHARE_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_SAFE_PARENT_RE = re.compile(r"^[A-Za-z0-9_-]*$")
_MANIFEST_CACHE: dict[Path, tuple[int, int, list[dict]]] = {}
_MANIFEST_CACHE_LOCK = threading.Lock()
_MANIFEST_CACHE_MAX = 64
_SESSION_HASH_CACHE: dict[Path, tuple] = {}
_SESSION_HASH_CACHE_LOCK = threading.Lock()
_SESSION_HASH_CACHE_MAX = 32
_VIDEO_EXTS = (".mp4", ".mkv", ".mov", ".avi", ".wmv", ".flv", ".webm", ".m4v", ".ts", ".rmvb", ".mpg", ".mpeg", ".3gp")
_LIBRARY_DUP_CACHE: tuple[Path, tuple[tuple[str, int, int], ...], dict] | None = None
_LIBRARY_DUP_CACHE_LOCK = threading.Lock()
_START_LOCK = threading.Lock()
_LAST_LAUNCH_BY_HOME: dict[Path, float] = {}
_LAUNCH_GRACE_SECONDS = 3.0


def _mtime_or_zero(path: Path) -> float:
    try:
        return path.stat().st_mtime
    except OSError:
        return 0.0


def _is_within(child: Path, parent: Path) -> bool:
    try:
        c = Path(os.path.normcase(str(child.resolve(strict=False))))
        p = Path(os.path.normcase(str(parent.resolve(strict=False))))
        return c.is_relative_to(p)
    except (OSError, ValueError):
        return False


def validate_out_dir(raw: str) -> Path:
    text = (raw or "").strip()
    if not text:
        raise ValueError("missing_out_dir")
    out_path = Path(text).absolute()
    if out_path.exists() and not out_path.is_dir():
        raise ValueError("invalid_out_dir")
    out_res = out_path.resolve(strict=False)
    home_res = runtime.HOME.resolve(strict=False)
    if _is_within(out_res, home_res):
        raise ValueError("invalid_out_dir")
    pkg_res = Path(__file__).resolve().parent.parent.resolve(strict=False)
    default_rt = (pkg_res / "runtime").resolve(strict=False)
    in_test_sandbox = (
        home_res != default_rt
        and _is_within(home_res, default_rt)
        and _is_within(out_res, home_res.parent)
    )
    if _is_within(out_res, pkg_res) and not in_test_sandbox:
        raise ValueError("invalid_out_dir")
    blocked_roots: list[Path] = []
    for env_key in ("WINDIR", "SystemRoot", "ProgramFiles", "ProgramFiles(x86)", "ProgramW6432"):
        val = (os.environ.get(env_key) or "").strip()
        if val:
            blocked_roots.append(Path(val))
    appdata = (os.environ.get("APPDATA") or "").strip()
    if appdata:
        blocked_roots.append(Path(appdata) / "Microsoft" / "Windows" / "Start Menu" / "Programs" / "Startup")
    progdata = (os.environ.get("ProgramData") or os.environ.get("ALLUSERSPROFILE") or "").strip()
    if progdata:
        blocked_roots.append(Path(progdata) / "Microsoft" / "Windows" / "Start Menu" / "Programs" / "Startup")
    for root in blocked_roots:
        if _is_within(out_res, root):
            raise ValueError("invalid_out_dir")
    return out_path


def _load_downloaded_pair() -> tuple[dict[str, dict], dict[str, dict]]:
    loader = getattr(runtime, "load_downloaded_pair", None)
    if callable(loader):
        return loader()
    return runtime._load_downloaded_raw()


def _task_defaults(active: dict) -> dict:
    cfg = getattr(runtime, "DEFAULT_TASK_CONFIG", None) or {}
    return {
        "workers": int(active.get("workers") or cfg.get("workers", 3)),
        "max_batch_gb": float(active.get("max_batch_gb") or cfg.get("max_batch_gb", 5.0)),
        "reserve_mb": int(active.get("reserve_mb") or cfg.get("reserve_mb", 350)),
        "max_batch_files": int(active.get("max_batch_files") or cfg.get("max_batch_files", 20)),
        "order": str(active.get("order") or cfg.get("order", "smallest")),
    }


def _read_manifest_files_cached(path: Path) -> list[dict]:
    stat = path.stat()
    with _MANIFEST_CACHE_LOCK:
        hit = _MANIFEST_CACHE.get(path)
        if hit is not None and hit[0] == stat.st_mtime_ns and hit[1] == stat.st_size:
            return hit[2]
    files = runtime.read_json(path).get("files") or []
    with _MANIFEST_CACHE_LOCK:
        _MANIFEST_CACHE.pop(path, None)
        while len(_MANIFEST_CACHE) >= _MANIFEST_CACHE_MAX:
            _MANIFEST_CACHE.pop(next(iter(_MANIFEST_CACHE)))
        _MANIFEST_CACHE[path] = (stat.st_mtime_ns, stat.st_size, files)
    return files


def _read_active_task() -> dict:
    return runtime.read_json(runtime.TASK) if runtime.TASK.exists() else {}


def _default_out_dir(active: dict) -> str:
    if active.get("out"):
        return str(active["out"])
    for item in runtime.read_queue():
        if item.get("out"):
            return str(item["out"])
    return ""


def _read_status_snapshot(task: dict) -> dict:
    sp = task.get("status")
    if not sp:
        return {}
    p = Path(sp)
    if not p.is_file():
        return {}
    try:
        return runtime.read_json(p)
    except (OSError, ValueError):
        return {}


def _collect_task_file_refs_with_sources() -> tuple[
    set[str], set[tuple[str, int]], dict[str, set[str]], dict[tuple[str, int], set[str]]
]:
    ids: set[str] = set()
    hashes: set[tuple[str, int]] = set()
    id_sources: dict[str, set[str]] = {}
    hash_sources: dict[tuple[str, int], set[str]] = {}
    tasks = []
    active = _read_active_task()
    if active:
        tasks.append(active)
    try:
        tasks.extend(runtime.read_queue())
    except (OSError, ValueError):
        pass
    for t in tasks:
        mp = t.get("manifest")
        if not mp:
            continue
        p = Path(mp)
        if not p.is_file():
            continue
        try:
            raw_share = str(t.get("share") or "").strip()
            src_sid = parse_share(raw_share)[0] if raw_share else ""
        except ValueError:
            src_sid = ""
        try:
            for f in _read_manifest_files_cached(p):
                fid = f.get("id")
                if fid:
                    ids.add(fid)
                    if src_sid:
                        id_sources.setdefault(fid, set()).add(src_sid)
                h = runtime.file_hash(f)
                if h:
                    hk = (h, int(f.get("size") or 0))
                    hashes.add(hk)
                    if src_sid:
                        hash_sources.setdefault(hk, set()).add(src_sid)
        except (OSError, ValueError, TypeError):
            continue
    return ids, hashes, id_sources, hash_sources


def _collect_task_file_refs() -> tuple[set[str], set[tuple[str, int]]]:
    ids, hashes, _, _ = _collect_task_file_refs_with_sources()
    return ids, hashes


def _load_session_hashes_cached(path: Path) -> tuple | None:
    try:
        st = path.stat()
    except OSError:
        return None
    key_path = path.resolve()
    with _SESSION_HASH_CACHE_LOCK:
        cached = _SESSION_HASH_CACHE.get(key_path)
        if cached is not None and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
            return cached[2:]
    try:
        data = runtime.read_json(path)
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict) or not isinstance(data.get("tree"), dict):
        return None
    sid = str(data.get("share_id") or "").strip()
    skey = str(data.get("key") or sid).strip()
    title = str(data.get("title") or sid).strip()
    direct_ids = set(data.get("deleted_ids") or ())
    copied_ids = set(data.get("copied_deleted_ids") or ()) - direct_ids
    all_pairs: set[tuple[str, int]] = set()
    active_pairs: set[tuple[str, int]] = set()
    del_pairs: set[tuple[str, int]] = set()
    copied_pairs: set[tuple[str, int]] = set()
    all_names: set[tuple[str, int]] = set()
    active_names: set[tuple[str, int]] = set()
    del_names: set[tuple[str, int]] = set()
    copied_names: set[tuple[str, int]] = set()
    stack: list[tuple[dict, str, bool]] = [(data["tree"], "", True)]
    while stack:
        cur, anc_reason, is_root = stack.pop()
        nid = cur.get("id")
        if not is_root and nid in direct_ids:
            folder_reason = "direct"
        elif not is_root and nid in copied_ids:
            folder_reason = "copied"
        else:
            folder_reason = anc_reason
        for f in cur.get("files") or []:
            fid = f.get("id")
            if fid in direct_ids:
                reason = "direct"
            elif fid in copied_ids:
                reason = "copied"
            else:
                reason = folder_reason
            sz = int(f.get("size") or 0)
            h = runtime.file_hash(f)
            if h:
                hk = (h, sz)
                all_pairs.add(hk)
                if reason == "direct":
                    del_pairs.add(hk)
                elif reason == "copied":
                    copied_pairs.add(hk)
                else:
                    active_pairs.add(hk)
            norm_name = str(f.get("name") or "").strip().lower()
            if norm_name and sz > 0:
                nk = (norm_name, sz)
                all_names.add(nk)
                if reason == "direct":
                    del_names.add(nk)
                elif reason == "copied":
                    copied_names.add(nk)
                else:
                    active_names.add(nk)
        for sub in cur.get("folders") or []:
            stack.append((sub, folder_reason, False))
    effective_del_pairs = frozenset(del_pairs - active_pairs - copied_pairs)
    effective_del_names = frozenset(del_names - active_names - copied_names)
    payload = (
        skey, sid, title,
        frozenset(all_pairs), effective_del_pairs, frozenset(copied_pairs),
        frozenset(all_names), effective_del_names, frozenset(copied_names),
    )
    with _SESSION_HASH_CACHE_LOCK:
        if len(_SESSION_HASH_CACHE) >= _SESSION_HASH_CACHE_MAX and key_path not in _SESSION_HASH_CACHE:
            _SESSION_HASH_CACHE.pop(next(iter(_SESSION_HASH_CACHE)), None)
        _SESSION_HASH_CACHE[key_path] = (st.st_mtime_ns, st.st_size, *payload)
    return payload


def _other_session_matches(
    store: PickerStore | None,
    current_key: str,
    current_share_id: str,
    wanted_hashes: set[tuple[str, int]],
    wanted_names: set[tuple[str, int]],
) -> tuple[dict, dict, dict, dict, dict, dict]:
    empty = ({}, {}, {}, {}, {}, {})
    if (not wanted_hashes and not wanted_names) or store is None or not store.sessions_dir.is_dir():
        return empty
    h_all: dict[tuple[str, int], set[str]] = {}
    h_del: dict[tuple[str, int], set[str]] = {}
    h_cop: dict[tuple[str, int], set[str]] = {}
    n_all: dict[tuple[str, int], set[str]] = {}
    n_del: dict[tuple[str, int], set[str]] = {}
    n_cop: dict[tuple[str, int], set[str]] = {}
    for path in store.sessions_dir.glob("*.json"):
        if path.stem == current_key:
            continue
        meta = _load_session_hashes_cached(path)
        if meta is None:
            continue
        skey, sid, title, all_p, del_p, cop_p, all_n, del_n, cop_n = meta
        if (current_key and skey == current_key) or (current_share_id and sid == current_share_id):
            continue
        label = title or sid
        if not label:
            continue
        if wanted_hashes:
            for hk in all_p.intersection(wanted_hashes):
                h_all.setdefault(hk, set()).add(label)
            for hk in del_p.intersection(wanted_hashes):
                h_del.setdefault(hk, set()).add(label)
            for hk in cop_p.intersection(wanted_hashes):
                h_cop.setdefault(hk, set()).add(label)
        if wanted_names:
            for nk in all_n.intersection(wanted_names):
                n_all.setdefault(nk, set()).add(label)
            for nk in del_n.intersection(wanted_names):
                n_del.setdefault(nk, set()).add(label)
            for nk in cop_n.intersection(wanted_names):
                n_cop.setdefault(nk, set()).add(label)
    fmt = lambda d: {k: sorted(v)[:5] for k, v in d.items()}
    return fmt(h_all), fmt(h_del), fmt(h_cop), fmt(n_all), fmt(n_del), fmt(n_cop)


def library_dup_summary(store: PickerStore | None) -> dict:
    """Count unique (hash, size) pairs shared across at least two distinct share_ids."""
    global _LIBRARY_DUP_CACHE
    if store is None or not store.sessions_dir.is_dir():
        return {"dup_groups": 0, "dup_bytes": 0}
    paths = sorted(store.sessions_dir.glob("*.json"))
    fp_items: list[tuple[str, int, int]] = []
    for path in paths:
        try:
            st = path.stat()
            fp_items.append((path.name, st.st_mtime_ns, st.st_size))
        except OSError:
            continue
    root_key = store.sessions_dir.resolve()
    fp = tuple(fp_items)
    with _LIBRARY_DUP_CACHE_LOCK:
        if _LIBRARY_DUP_CACHE is not None and _LIBRARY_DUP_CACHE[0] == root_key and _LIBRARY_DUP_CACHE[1] == fp:
            return dict(_LIBRARY_DUP_CACHE[2])
    first_share: dict[tuple[str, int], str] = {}
    cross_pairs: set[tuple[str, int]] = set()
    for path in paths:
        meta = _load_session_hashes_cached(path)
        if meta is None:
            continue
        sid = meta[1]
        pairs = meta[3]
        if not sid:
            continue
        for hk in pairs:
            prev = first_share.get(hk)
            if prev is None:
                first_share[hk] = sid
            elif prev != sid:
                cross_pairs.add(hk)
    result = {"dup_groups": len(cross_pairs), "dup_bytes": sum(sz for _h, sz in cross_pairs)}
    with _LIBRARY_DUP_CACHE_LOCK:
        _LIBRARY_DUP_CACHE = (root_key, fp, result)
    return dict(result)


def _downloaded_share_id(history: dict[str, dict], item: dict, by_hash: dict[str, dict]) -> str:
    sz = int(item.get("size") or 0)
    row = history.get(item.get("id"))
    if isinstance(row, dict) and type(row.get("size")) is int and row["size"] == sz:
        return str(row.get("share_id") or "")
    h = runtime.file_hash(item)
    if h and by_hash:
        hrow = by_hash.get(h)
        if isinstance(hrow, dict) and type(hrow.get("size")) is int and hrow["size"] == sz:
            return str(hrow.get("share_id") or "")
    return ""


def _existing_task_keys() -> tuple[set[tuple[str, str]], tuple[str, str] | None]:
    keys: set[tuple[str, str]] = set()
    active_key = None
    active = _read_active_task()
    if active.get("share") and active.get("out") and not runtime.completed_task(active):
        active_key = runtime.task_key(active)
        keys.add(active_key)
    try:
        for item in runtime.read_queue():
            keys.add(runtime.task_key(item))
    except (OSError, ValueError):
        pass
    return keys, active_key


def _manifest_for_target(share_id: str, target_id: str) -> Path:
    key = share_id + ("." + target_id if target_id else "")
    return runtime.HOME / f"manifest_{key}.json"


def _status_for_target(share_id: str, target_id: str) -> Path:
    key = share_id + ("." + target_id if target_id else "")
    return runtime.HOME / f"status_{key}.json"


def _log_for_target(share_id: str, target_id: str) -> Path:
    key = share_id + ("." + target_id if target_id else "")
    return runtime.HOME / f"queue_{key}.log"


def _manifest_entry(node):
    entry = {
        "id": node["id"], "name": node["name"], "size": int(node["size"]),
        "rel_parts": list(node["rel_parts"]), "ancestor_ids": list(node["ancestor_ids"]),
        "mime_type": node.get("mime_type", ""), "file_category": node.get("file_category", ""),
    }
    if h := runtime.file_hash(node):
        entry["hash"] = h
    return entry


def _collect_folder_files(node: dict, excluded_ids: set[str] | None = None) -> tuple[list[dict], int]:
    files: list[dict] = []
    folders = 0
    excl = excluded_ids or set()

    def walk(cur: dict):
        nonlocal folders
        folders += 1
        for f in cur.get("files") or []:
            if f.get("id") not in excl:
                files.append(_manifest_entry(f))
        for sub in cur.get("folders") or []:
            if sub.get("id") not in excl:
                walk(sub)

    walk(node)
    return files, max(0, folders - 1)


def _find_in_sessions(store: PickerStore, target_id: str) -> dict | None:
    if not store.sessions_dir.is_dir():
        return None
    paths = sorted(store.sessions_dir.glob("*.json"), key=_mtime_or_zero, reverse=True)
    for path in paths:
        try:
            data = runtime.read_json(path)
        except (OSError, ValueError):
            continue
        tree = data.get("tree")
        if not isinstance(tree, dict):
            continue
        share_id = data.get("share_id", "")
        hit = _find_node(tree, target_id)
        if hit is not None:
            kind, node = hit
            if kind == "dir":
                excl = (set(data.get("deleted_ids") or ()) | set(data.get("copied_deleted_ids") or ())) - {target_id}
                raw_files, _ = _collect_folder_files(node)
                files, sub_folders = _collect_folder_files(node, excluded_ids=excl)
                excluded_count = max(0, len(raw_files) - len(files))
                direct_items = _direct_preview_from_node(kind, node, excluded_ids=excl)
                title = node.get("name") or target_id
            else:
                files = [_manifest_entry(node)]
                sub_folders = 0
                excluded_count = 0
                direct_items = _direct_preview_from_node(kind, node)
                title = node.get("name") or target_id
            return {
                "kind": kind,
                "share_id": share_id,
                "session_key": data.get("key", share_id),
                "target_id": target_id,
                "parent_id": target_id,
                "title": title,
                "expires_at": data.get("expires_at"),
                "files": files,
                "folder_count": sub_folders,
                "excluded_count": excluded_count,
                "source": "session",
                "complete": True,
                "is_root_loose": False,
                "direct_items": direct_items,
            }
    return None


def _find_node(tree: dict, target_id: str) -> tuple[str, dict] | None:
    stack = [tree]
    while stack:
        cur = stack.pop()
        if cur is not tree and cur.get("id") == target_id:
            return "dir", cur
        for f in cur.get("files") or []:
            if f.get("id") == target_id:
                return "file", f
        stack.extend(cur.get("folders") or [])
    return None


def _direct_preview_from_node(kind: str, node: dict, excluded_ids: set[str] | None = None) -> list[dict]:
    if kind == "file":
        return [{"kind": "file", "name": node.get("name", ""), "size": int(node.get("size") or 0)}]
    excl = excluded_ids or set()
    out: list[dict] = []
    for sub in node.get("folders") or []:
        if sub.get("id") in excl:
            continue
        sub_files, _ = _collect_folder_files(sub, excluded_ids=excl)
        out.append({
            "kind": "dir",
            "name": sub.get("name", ""),
            "size": sum(f["size"] for f in sub_files),
            "file_count": len(sub_files),
        })
        if len(out) >= 6:
            break
    for f in node.get("files") or []:
        if len(out) >= 12:
            break
        if f.get("id") in excl:
            continue
        out.append({"kind": "file", "name": f.get("name", ""), "size": int(f.get("size") or 0)})
    return out[:12]


def _predict_rank(candidate: dict) -> int:
    items = runtime.read_queue()
    now = time.time()
    key = runtime.task_key(candidate)
    index = -1 if candidate.get("preempt") else len(items)
    rank = runtime.schedule_key(candidate, index, now=now, remaining=candidate["total_bytes"])
    return 1 + sum(
        runtime.schedule_key(item, i, now=now) < rank
        for i, item in enumerate(items) if runtime.is_runnable(item, now) and runtime.task_key(item) != key
    )


def _resolve_input(
    raw: str,
    pass_code: str,
    store: PickerStore,
    client_factory,
    *,
    deep: bool = False,
) -> dict:
    text = (raw or "").strip()
    if not text:
        raise ValueError("empty_input")

    # 1. Bare folder/file ID lookup against local picker sessions first (instant, zero network).
    if _SAFE_SHARE_RE.fullmatch(text):
        hit = _find_in_sessions(store, text)
        if hit is not None:
            return hit

    # 2. Parse URL / share_id[/parent_id].
    share_id, parent_id = parse_share(text)
    if not _SAFE_SHARE_RE.fullmatch(share_id) or not _SAFE_PARENT_RE.fullmatch(parent_id):
        raise ValueError("invalid_share")

    if parent_id:
        hit = _find_in_sessions(store, parent_id)
        if hit is not None and hit["share_id"] == share_id:
            return hit
        # Browser URL routing hashes cannot be resolved by /drive/v1/share.
        raise ValueError("routing_hash_not_found")

    # 3. Whole share: prefer cached local picker session if present.
    if store.has_session(share_id):
        sess = store.load_session(share_id)
        files, folders = _collect_folder_files(sess["tree"])
        root_loose = bool(sess["tree"].get("files")) and len(sess["tree"].get("folders") or []) == 0
        return {
            "kind": "share",
            "share_id": share_id,
            "target_id": "",
            "parent_id": "",
            "title": sess.get("title") or share_id,
            "share_status": "OK",
            "expires_at": sess.get("expires_at"),
            "files": files,
            "folder_count": folders,
            "source": "session",
            "complete": True,
            "is_root_loose": root_loose,
            "direct_items": _direct_preview_from_node("dir", sess["tree"]),
        }

    # 4. Existing manifest in runtime/ (if previously scanned/enqueued).
    mp = _manifest_for_target(share_id, "")
    if mp.is_file():
        md = runtime.read_json(mp)
        files = list(md.get("files") or [])
        root_loose = bool(files) and all(len(f.get("rel_parts") or []) == 1 for f in files)
        return {
            "kind": "share",
            "share_id": share_id,
            "target_id": "",
            "parent_id": "",
            "title": share_id,
            "share_status": "OK",
            "expires_at": None,
            "files": files,
            "folder_count": 0,
            "source": "cached_manifest",
            "subset": bool(md.get("subset")),
            "complete": True,
            "is_root_loose": root_loose,
            "direct_items": [{"kind": "file", "name": f.get("name", ""), "size": int(f.get("size") or 0)} for f in files[:12]],
        }

    # 5. Live unauthenticated share metadata check (fast root preview by default).
    client = client_factory()
    root = client.get_share_root(share_id, pass_code=pass_code)
    status = root.get("share_status") or "OK"
    if status != "OK":
        raise RuntimeError("share_unavailable")
    expires_at = None
    try:
        exp_secs = int(root.get("expiration_left_seconds"))
    except (TypeError, ValueError):
        exp_secs = 0
    if exp_secs > 0:
        expires_at = int(time.time()) + exp_secs
    entries = root.get("files") or []
    has_folders = any(it.get("kind") == "drive#folder" for it in entries)
    has_more = bool(root.get("next_page_token"))
    title = (root.get("title") or "").strip() or share_id

    if deep or (not has_folders and not has_more):
        _, files, folder_count = walk_share_with_ancestors(client, share_id, pass_code, root=root)
        root_loose = bool(files) and folder_count == 0
        direct = [
            {
                "kind": "dir" if it.get("kind") == "drive#folder" else "file",
                "name": it.get("name", ""),
                "size": int(it.get("size") or 0),
            }
            for it in entries[:12]
        ]
        return {
            "kind": "share",
            "share_id": share_id,
            "target_id": "",
            "parent_id": "",
            "title": title,
            "share_status": status,
            "expires_at": expires_at,
            "files": files,
            "folder_count": folder_count,
            "source": "live_scan",
            "complete": True,
            "is_root_loose": root_loose,
            "direct_items": direct,
        }

    direct = [
        {
            "kind": "dir" if it.get("kind") == "drive#folder" else "file",
            "name": it.get("name", ""),
            "size": int(it.get("size") or 0),
        }
        for it in entries[:12]
    ]
    return {
        "kind": "share",
        "share_id": share_id,
        "target_id": "",
        "parent_id": "",
        "title": title,
        "share_status": status,
        "expires_at": expires_at,
        "files": [],
        "folder_count": sum(1 for it in entries if it.get("kind") == "drive#folder"),
        "root_count": len(entries),
        "has_more": has_more,
        "source": "live_root",
        "complete": False,
        "is_root_loose": False,
        "direct_items": direct,
    }


def session_status_ids(
    tree: dict,
    *,
    current_key: str = "",
    current_share_id: str = "",
    store: PickerStore | None = None,
) -> dict:
    history, history_hashes = _load_downloaded_pair()
    queued_fids, queued_hashes, q_id_srcs, q_hash_srcs = _collect_task_file_refs_with_sources()
    by_pair: dict[tuple[str, int], list[str]] = {}
    by_name_size: dict[tuple[str, int], list[str]] = {}
    downloaded_ids: list[str] = []
    queued_ids: list[str] = []
    other_sources: dict[str, list[str]] = {}
    other_del_map: dict[str, list[str]] = {}
    other_copied_map: dict[str, list[str]] = {}
    other_name_sources: dict[str, list[str]] = {}
    other_name_del_map: dict[str, list[str]] = {}
    other_name_copied_map: dict[str, list[str]] = {}
    other_dl_map: dict[str, str] = {}
    other_q_map: dict[str, str] = {}
    stack = [tree]
    while stack:
        cur = stack.pop()
        for f in cur.get("files") or []:
            fid = f.get("id")
            if not fid:
                continue
            h = runtime.file_hash(f)
            sz = int(f.get("size") or 0)
            hk = (h, sz) if h else None
            if hk and store is not None:
                by_pair.setdefault(hk, []).append(fid)
            norm_name = str(f.get("name") or "").strip().lower()
            if norm_name and sz > 0 and store is not None:
                by_name_size.setdefault((norm_name, sz), []).append(fid)
            if runtime.is_downloaded(history, f, by_hash=history_hashes):
                downloaded_ids.append(fid)
                dl_sid = _downloaded_share_id(history, f, history_hashes)
                if current_share_id and dl_sid and dl_sid != current_share_id:
                    other_dl_map[fid] = dl_sid
            elif fid in queued_fids or (hk and hk in queued_hashes):
                queued_ids.append(fid)
                if current_share_id:
                    q_srcs = (q_id_srcs.get(fid) or set()) | (q_hash_srcs.get(hk) or set())
                    foreign = sorted(s for s in q_srcs if s and s != current_share_id)
                    if foreign:
                        other_q_map[fid] = foreign[0]
        stack.extend(cur.get("folders") or [])
    h_all, h_del, h_cop, n_all, n_del, n_cop = _other_session_matches(
        store, current_key, current_share_id, set(by_pair), set(by_name_size)
    )
    for hk, labels in h_all.items():
        for fid in by_pair[hk]:
            other_sources[fid] = labels
    for hk, labels in h_del.items():
        for fid in by_pair[hk]:
            other_del_map[fid] = labels
    for hk, labels in h_cop.items():
        for fid in by_pair[hk]:
            other_copied_map[fid] = labels
    for nk, labels in n_all.items():
        for fid in by_name_size[nk]:
            other_name_sources[fid] = labels
    for nk, labels in n_del.items():
        for fid in by_name_size[nk]:
            other_name_del_map[fid] = labels
    for nk, labels in n_cop.items():
        for fid in by_name_size[nk]:
            other_name_copied_map[fid] = labels
    return {
        "downloaded_ids": sorted(downloaded_ids),
        "queued_ids": sorted(queued_ids),
        "other_sources": dict(sorted(other_sources.items())),
        "other_del_map": dict(sorted(other_del_map.items())),
        "other_copied_map": dict(sorted(other_copied_map.items())),
        "other_name_sources": dict(sorted(other_name_sources.items())),
        "other_name_del_map": dict(sorted(other_name_del_map.items())),
        "other_name_copied_map": dict(sorted(other_name_copied_map.items())),
        "other_dl_map": dict(sorted(other_dl_map.items())),
        "other_q_map": dict(sorted(other_q_map.items())),
    }


def _file_dup_key(f: dict) -> str:
    h = runtime.file_hash(f)
    if h:
        return "h:" + h
    sz = int(f.get("size") or 0)
    th = str(f.get("thumbnail_link") or "").strip()
    if sz > 0 and th:
        cut = len(th)
        for sep in ("?", "#"):
            idx = th.find(sep)
            if 0 <= idx < cut:
                cut = idx
        thumb_path = th[:cut]
        if thumb_path:
            return f"sz:{sz}|th:{thumb_path}"
    return ""


def _is_video_file(f: dict) -> bool:
    if str(f.get("file_category") or "").upper() == "VIDEO":
        return True
    if str(f.get("mime_type") or "").lower().startswith("video/"):
        return True
    return str(f.get("name") or "").lower().endswith(_VIDEO_EXTS)


def propagate_direct_delete_by_hash(
    store: PickerStore,
    source_key: str,
    source_session: dict,
    added_ids: list[str],
    *,
    client_id: str = "",
) -> list[dict]:
    added_set = {str(x).strip() for x in added_ids if isinstance(x, str) and x.strip()}
    if not added_set or not store.sessions_dir.is_dir():
        return []
    target_hashes: set[tuple[str, int]] = set()
    remaining_kept_hashes: set[tuple[str, int]] = set()
    src_direct = set(source_session.get("deleted_ids") or ())
    src_copied = set(source_session.get("copied_deleted_ids") or ()) - src_direct
    stack: list[tuple[dict, bool, str, bool]] = [(source_session["tree"], False, "", True)]
    while stack:
        cur, hit_anc, anc_reason, is_root = stack.pop()
        nid = cur.get("id")
        hit_folder = hit_anc or (nid in added_set)
        if not is_root and nid in src_direct:
            folder_reason = "direct"
        elif not is_root and nid in src_copied:
            folder_reason = "copied"
        else:
            folder_reason = anc_reason
        for f in cur.get("files") or ():
            h = runtime.file_hash(f)
            if not h:
                continue
            hk = (h, int(f.get("size") or 0))
            fid = f.get("id")
            if hit_folder or fid in added_set:
                target_hashes.add(hk)
            if fid in src_direct:
                reason = "direct"
            elif fid in src_copied:
                reason = "copied"
            else:
                reason = folder_reason
            if reason != "direct":
                remaining_kept_hashes.add(hk)
        for sub in cur.get("folders") or ():
            stack.append((sub, hit_folder, folder_reason, False))
    target_hashes -= remaining_kept_hashes
    if not target_hashes:
        return []
    propagated: list[dict] = []
    for path in sorted(store.sessions_dir.glob("*.json")):
        other_key = path.stem
        if other_key == source_key:
            continue
        meta = _load_session_hashes_cached(path)
        if meta is None or meta[3].isdisjoint(target_hashes):
            continue
        try:
            other_data = store.load_session(other_key)
        except (FileNotFoundError, ValueError, OSError):
            continue
        other_direct = set(other_data.get("deleted_ids") or ())
        other_copied = set(other_data.get("copied_deleted_ids") or ()) - other_direct
        matched_fids: list[str] = []
        o_stack: list[tuple[dict, bool, bool]] = [(other_data["tree"], False, True)]
        while o_stack:
            cur, excl_anc, is_root = o_stack.pop()
            nid = cur.get("id")
            excl_dir = excl_anc or (not is_root and (nid in other_direct or nid in other_copied))
            if not excl_dir:
                for f in cur.get("files") or ():
                    fid = f.get("id")
                    if not fid or fid in other_direct or fid in other_copied:
                        continue
                    h = runtime.file_hash(f)
                    if h and (h, int(f.get("size") or 0)) in target_hashes:
                        matched_fids.append(fid)
            for sub in cur.get("folders") or ():
                o_stack.append((sub, excl_dir, False))
        if matched_fids:
            uniq = sorted(set(matched_fids))
            store.update_deleted(other_key, bucket="direct", add_ids=uniq, client_id=client_id)
            propagated.append({"key": other_key, "ids": uniq})
    if propagated:
        store.attach_undo_propagated(source_key, propagated, client_id=client_id)
    return propagated


def undo_propagated_deletes(
    store: PickerStore,
    propagated: list[dict],
    *,
    client_id: str = "",
) -> tuple[int, int]:
    sessions_reverted = 0
    files_reverted = 0
    for entry in propagated or ():
        if not isinstance(entry, dict):
            continue
        other_key = str(entry.get("key") or "").strip()
        fids = [x for x in (entry.get("ids") or ()) if isinstance(x, str) and x.strip()]
        if not other_key or not fids:
            continue
        try:
            store.update_deleted(other_key, bucket="direct", remove_ids=fids, client_id=client_id)
            sessions_reverted += 1
            files_reverted += len(fids)
        except (FileNotFoundError, ValueError):
            continue
    return sessions_reverted, files_reverted


def _analyze_session_tree(
    session: dict,
    *,
    current_key: str,
    store: PickerStore | None,
) -> tuple[dict, dict, dict, dict, list[dict], list[dict]]:
    tree = session["tree"]
    status = session_status_ids(
        tree,
        current_key=current_key,
        current_share_id=session.get("share_id", ""),
        store=store,
    )
    direct_ids = set(session.get("deleted_ids") or ())
    copied_ids = set(session.get("copied_deleted_ids") or ()) - direct_ids
    dl_set = set(status["downloaded_ids"])
    q_set = set(status["queued_ids"])

    dup_counts: dict[str, int] = {}
    name_counts: dict[str, int] = {}
    all_files: list[dict] = []
    all_folders: list[dict] = []

    def walk(node: dict, is_root: bool, anc_reason: str, path_names: list[str], parent_key: str | None) -> dict:
        key = "__ROOT__" if is_root else str(node.get("id") or "")
        name = str(node.get("name") or "")
        cur_path = [] if is_root else [*path_names, name]
        folder_path = " / ".join(cur_path)
        folder_path_lower = folder_path.lower()
        direct_del = (not is_root) and (key in direct_ids)
        copied_del = (not is_root) and (not direct_del) and (key in copied_ids)
        eff_reason = "direct" if direct_del else ("copied" if copied_del else anc_reason)
        eff_del = bool(eff_reason)

        total_bytes = kept_bytes = direct_bytes = copied_bytes = 0
        total_files = kept_files = direct_files = copied_files = 0
        kept_videos = dl_files = q_files = 0

        for f in node.get("files") or ():
            fid = str(f.get("id") or "")
            fname = str(f.get("name") or "")
            fsize = int(f.get("size") or 0)
            f_direct = fid in direct_ids
            f_copied = (not f_direct) and (fid in copied_ids)
            f_reason = "direct" if f_direct else ("copied" if f_copied else eff_reason)
            f_dl = fid in dl_set
            f_q = (not f_dl) and (fid in q_set)
            is_vid = _is_video_file(f)
            dk = _file_dup_key(f)
            if dk:
                dup_counts[dk] = dup_counts.get(dk, 0) + 1
            nl = fname.strip().lower()
            if nl:
                name_counts[nl] = name_counts.get(nl, 0) + 1
            if f_dl:
                dl_files += 1
            elif f_q:
                q_files += 1
            total_bytes += fsize
            total_files += 1
            if f_reason == "direct":
                direct_bytes += fsize
                direct_files += 1
            elif f_reason == "copied":
                copied_bytes += fsize
                copied_files += 1
            else:
                kept_bytes += fsize
                kept_files += 1
                if is_vid:
                    kept_videos += 1
            all_files.append({
                "id": fid,
                "name": fname,
                "name_lower": fname.lower(),
                "name_dup_key": nl,
                "size": fsize,
                "parent_id": f.get("parent_id") or (session.get("parent_id", "") if is_root else key),
                "parent_key": key,
                "depth": len(cur_path),
                "folder_path": folder_path,
                "folder_path_lower": folder_path_lower,
                "thumbnail_link": f.get("thumbnail_link") or "",
                "mime_type": f.get("mime_type") or "",
                "file_category": f.get("file_category") or "",
                "duration": f.get("duration") or 0,
                "hash": runtime.file_hash(f),
                "dup_key": dk,
                "is_video": is_vid,
                "direct_deleted": f_direct,
                "copied_deleted": f_copied,
                "explicit_deleted": f_direct or f_copied,
                "effective_reason": f_reason,
                "effective_deleted": bool(f_reason),
                "is_downloaded": f_dl,
                "is_queued": f_q,
            })

        child_skeletons = []
        for sub in node.get("folders") or ():
            cm = walk(sub, False, eff_reason, cur_path, key)
            total_bytes += cm["total_bytes"]
            kept_bytes += cm["kept_bytes"]
            direct_bytes += cm["direct_bytes"]
            copied_bytes += cm["copied_bytes"]
            total_files += cm["total_files"]
            kept_files += cm["kept_files"]
            direct_files += cm["direct_files"]
            copied_files += cm["copied_files"]
            kept_videos += cm["kept_videos"]
            dl_files += cm["dl_files"]
            q_files += cm["q_files"]
            child_skeletons.append(cm)

        skel = {
            "id": "" if is_root else key,
            "name": name,
            "folders": child_skeletons,
            "total_bytes": total_bytes,
            "kept_bytes": kept_bytes,
            "direct_bytes": direct_bytes,
            "copied_bytes": copied_bytes,
            "deleted_bytes": total_bytes - kept_bytes,
            "total_files": total_files,
            "kept_files": kept_files,
            "direct_files": direct_files,
            "copied_files": copied_files,
            "kept_videos": kept_videos,
            "dl_files": dl_files,
            "q_files": q_files,
            "direct_deleted": direct_del,
            "copied_deleted": copied_del,
            "explicit_deleted": direct_del or copied_del,
            "effective_deleted": eff_del,
            "effective_reason": eff_reason,
        }
        all_folders.append({
            **{k: v for k, v in skel.items() if k != "folders"},
            "_key": key,
            "is_root": is_root,
            "parent_key": parent_key,
            "path_names": cur_path,
            "name_lower": name.lower(),
            "path_lower": "/".join(cur_path).lower(),
        })
        return skel

    root_skel = walk(tree, True, "", [], None)
    dup_groups = sum(1 for c in dup_counts.values() if c > 1)
    name_dup_groups = sum(1 for c in name_counts.values() if c > 1)
    dup_files = 0
    name_dup_files = 0
    for f in all_files:
        dc = dup_counts.get(f["dup_key"], 0) if f["dup_key"] else 0
        f["is_dup"] = dc > 1
        f["dup_count"] = dc if dc > 1 else 0
        if dc > 1:
            dup_files += 1
        nc = name_counts.get(f["name_dup_key"], 0) if f["name_dup_key"] else 0
        f["is_name_dup"] = nc > 1
        f["name_dup_count"] = nc if nc > 1 else 0
        if nc > 1:
            name_dup_files += 1

    counts = {
        "dup_file_count": dup_files,
        "dup_group_count": dup_groups,
        "name_dup_file_count": name_dup_files,
        "name_dup_group_count": name_dup_groups,
    }
    return root_skel, status, counts, dup_counts, all_files, all_folders


def build_lazy_session_payload(
    session: dict,
    *,
    current_key: str,
    store: PickerStore | None,
) -> dict:
    root_skel, status, counts, _dup_counts, all_files, _all_folders = _analyze_session_tree(
        session, current_key=current_key, store=store
    )
    hash_other_ids = (
        set(status["other_sources"])
        | set(status["other_dl_map"])
        | set(status["other_q_map"])
        | set(status["other_del_map"])
        | set(status["other_copied_map"])
    )
    name_other_ids = (
        set(status["other_name_sources"])
        | set(status["other_name_del_map"])
        | set(status["other_name_copied_map"])
    )
    dup_hash_ids = {f["id"] for f in all_files if f["is_dup"]}
    dup_name_ids = {f["id"] for f in all_files if f["is_name_dup"]}
    out = {k: v for k, v in session.items() if k != "tree"}
    out.update({
        "lazy": True,
        "tree": root_skel,
        "dup_file_count": counts["dup_file_count"],
        "dup_group_count": counts["dup_group_count"],
        "name_dup_file_count": counts["name_dup_file_count"],
        "name_dup_group_count": counts["name_dup_group_count"],
        "other_count": len(hash_other_ids),
        "dup_filter_total": len(dup_hash_ids | hash_other_ids),
        "dup_filter_total_with_name": len(dup_hash_ids | hash_other_ids | dup_name_ids | name_other_ids),
    })
    return out


def query_session_items(
    session: dict,
    *,
    current_key: str,
    store: PickerStore | None,
    folder_id: str = "__ROOT__",
    filter_mode: str = "active",
    query: str = "",
    global_search: bool = True,
    sort_by: str = "size_desc",
    dup_name: bool = False,
    offset: int = 0,
    limit: int = 100,
) -> dict:
    _skel, status, _counts, _dup_counts, all_files, all_folders = _analyze_session_tree(
        session, current_key=current_key, store=store
    )
    cur_key = (folder_id or "__ROOT__").strip() or "__ROOT__"
    q = (query or "").strip().lower()
    off = max(0, int(offset or 0))
    lim = max(1, min(500, int(limit or 100)))

    def ser_folder(node: dict) -> dict:
        sub = " / ".join(node["path_names"][:-1]) or "根目录"
        if filter_mode not in ("deleted", "copied") and not (q and global_search):
            del_part = f" · 原 {runtime.fmt_size(node['total_bytes'])}" if node["deleted_bytes"] > 0 else ""
            sub = f"{node['kept_files']} / {node['total_files']} 文件{del_part}"
        return {
            "kind": "folder",
            "id": node["_key"],
            "name": node["name"],
            "sub": sub,
            "size": node["total_bytes"] if node["effective_deleted"] else node["kept_bytes"],
            "kept_size": node["kept_bytes"],
            "total_size": node["total_bytes"],
            "file_count": node["kept_files"],
            "total_files": node["total_files"],
            "kept_files": node["kept_files"],
            "dl_files": node["dl_files"],
            "q_files": node["q_files"],
            "deleted_bytes": node["deleted_bytes"],
            "deleted": node["effective_deleted"],
            "explicit_deleted": node["explicit_deleted"],
            "reason": node["effective_reason"],
        }

    def ser_file(f: dict, *, sub_override: str | None = None) -> dict:
        fid = f["id"]
        sub = sub_override if sub_override is not None else (f["folder_path"] or "根目录")
        dk = f["dup_key"] or (f"n:{f['name_dup_key']}" if dup_name and f["is_name_dup"] else "")
        return {
            "kind": "file",
            "id": fid,
            "name": f["name"],
            "sub": sub,
            "size": f["size"],
            "parent_id": f["parent_id"],
            "thumbnail_link": f["thumbnail_link"],
            "mime_type": f["mime_type"],
            "file_category": f["file_category"],
            "duration": f["duration"],
            "deleted": f["effective_deleted"],
            "explicit_deleted": f["explicit_deleted"],
            "reason": f["effective_reason"],
            "dup_key": dk,
            "is_downloaded": f["is_downloaded"],
            "is_queued": f["is_queued"],
            "is_dup": f["is_dup"],
            "dup_count": f["dup_count"],
            "is_name_dup": f["is_name_dup"],
            "name_dup_count": f["name_dup_count"],
            "other_sources": status["other_sources"].get(fid),
            "other_dl": status["other_dl_map"].get(fid),
            "other_q": status["other_q_map"].get(fid),
            "other_del": status["other_del_map"].get(fid),
            "other_copied": status["other_copied_map"].get(fid),
            "other_name_sources": status["other_name_sources"].get(fid),
            "other_name_del": status["other_name_del_map"].get(fid),
            "other_name_copied": status["other_name_copied_map"].get(fid),
        }

    rows: list[dict] = []
    if filter_mode == "dup":
        for f in all_files:
            fid = f["id"]
            has_other_hash = bool(
                status["other_sources"].get(fid)
                or status["other_dl_map"].get(fid)
                or status["other_q_map"].get(fid)
                or status["other_del_map"].get(fid)
                or status["other_copied_map"].get(fid)
            )
            has_name_match = dup_name and bool(
                f["is_name_dup"]
                or status["other_name_sources"].get(fid)
                or status["other_name_del_map"].get(fid)
                or status["other_name_copied_map"].get(fid)
            )
            if not f["is_dup"] and not has_other_hash and not has_name_match:
                continue
            if q and q not in f["name_lower"] and q not in f["folder_path_lower"]:
                continue
            rows.append(ser_file(f))
        if sort_by == "size_desc":
            rows.sort(key=lambda r: (-r["size"], r["dup_key"], r["sub"].lower(), r["name"].lower()))
        elif sort_by == "size_asc":
            rows.sort(key=lambda r: (r["size"], r["dup_key"], r["sub"].lower(), r["name"].lower()))
        else:
            rows.sort(key=lambda r: (r["dup_key"], r["name"].lower()))
    else:
        if filter_mode in ("deleted", "copied"):
            want_copied = filter_mode == "copied"
            for node in all_folders:
                if node["is_root"]:
                    continue
                if want_copied and node["copied_deleted"] or (not want_copied and node["direct_deleted"]):
                    if not q or q in node["name_lower"] or q in node["path_lower"]:
                        rows.append(ser_folder(node))
            for f in all_files:
                if (want_copied and f["copied_deleted"]) or (not want_copied and f["direct_deleted"]):
                    if not q or q in f["name_lower"] or q in f["folder_path_lower"]:
                        rows.append(ser_file(f))
        elif q and global_search:
            for node in all_folders:
                if node["is_root"]:
                    continue
                if filter_mode == "active" and (node["effective_deleted"] or (node["total_files"] > 0 and node["kept_files"] == 0)):
                    continue
                if filter_mode == "video" and (node["effective_deleted"] or node["kept_videos"] == 0):
                    continue
                if q in node["name_lower"]:
                    rows.append(ser_folder(node))
            for f in all_files:
                if filter_mode == "active" and f["effective_deleted"]:
                    continue
                if filter_mode == "video" and (f["effective_deleted"] or not f["is_video"]):
                    continue
                if q in f["name_lower"] or q in f["folder_path_lower"]:
                    rows.append(ser_file(f))
        else:
            for node in all_folders:
                if node["parent_key"] != cur_key:
                    continue
                if filter_mode == "active" and (node["effective_deleted"] or (node["total_files"] > 0 and node["kept_files"] == 0)):
                    continue
                if filter_mode == "video" and (node["effective_deleted"] or node["kept_videos"] == 0):
                    continue
                if q and q not in node["name_lower"]:
                    continue
                rows.append(ser_folder(node))
            for f in all_files:
                if f["parent_key"] != cur_key:
                    continue
                if filter_mode == "active" and f["effective_deleted"]:
                    continue
                if filter_mode == "video" and (f["effective_deleted"] or not f["is_video"]):
                    continue
                if q and q not in f["name_lower"]:
                    continue
                rows.append(ser_file(f, sub_override=f["mime_type"] or ""))

        if sort_by == "size_desc":
            rows.sort(key=lambda r: (-r["size"], r["name"].lower()))
        elif sort_by == "size_asc":
            rows.sort(key=lambda r: (r["size"], r["name"].lower()))
        else:
            rows.sort(key=lambda r: (0 if r["kind"] == "folder" else 1, r["name"].lower()))

    sliced = rows[off : off + lim]
    return {
        "total": len(rows),
        "offset": off,
        "limit": lim,
        "has_more": (off + len(sliced)) < len(rows),
        "items": sliced,
    }


def compute_dedup_plan(
    session: dict,
    *,
    current_key: str,
    store: PickerStore | None,
    same_hash: bool = True,
    handled: bool = True,
    other_del: bool = True,
    by_name: bool = False,
) -> dict:
    _skel, status, _counts, _dup_counts, all_files, _all_folders = _analyze_session_tree(
        session, current_key=current_key, store=store
    )
    by_id = {f["id"]: f for f in all_files}
    handled_ids: set[str] = set()
    other_del_ids: set[str] = set()
    same_hash_ids: set[str] = set()
    by_name_ids: set[str] = set()

    for f in all_files:
        if f["effective_deleted"]:
            continue
        fid = f["id"]
        if (
            f["is_downloaded"]
            or f["is_queued"]
            or status["other_dl_map"].get(fid)
            or status["other_q_map"].get(fid)
            or status["other_copied_map"].get(fid)
        ):
            handled_ids.add(fid)
        if status["other_del_map"].get(fid):
            other_del_ids.add(fid)

    def pick_group_removals(members: list[dict], target_set: set[str], already_drop: set[str] = frozenset()):
        has_kept_handled = any(m["is_downloaded"] or m["is_queued"] or m["copied_deleted"] for m in members)
        active = [m for m in members if not m["effective_deleted"]]
        if not active:
            return
        if has_kept_handled:
            for m in active:
                if not (m["is_downloaded"] or m["is_queued"]):
                    target_set.add(m["id"])
            return
        remaining = [m for m in active if m["id"] not in already_drop]
        if len(remaining) < 2:
            return
        remaining.sort(key=lambda m: (m["depth"], m["folder_path_lower"], m["name_lower"], m["id"]))
        for m in remaining[1:]:
            target_set.add(m["id"])

    hash_groups: dict[str, list[dict]] = {}
    name_groups: dict[str, list[dict]] = {}
    for f in all_files:
        if f["is_dup"] and f["dup_key"]:
            hash_groups.setdefault(f["dup_key"], []).append(f)
        if f["is_name_dup"] and f["name_dup_key"]:
            name_groups.setdefault(f["name_dup_key"], []).append(f)
    for members in hash_groups.values():
        pick_group_removals(members, same_hash_ids)

    prior_drop = set()
    if handled:
        prior_drop |= handled_ids
    if other_del:
        prior_drop |= other_del_ids
    if same_hash:
        prior_drop |= same_hash_ids

    for members in name_groups.values():
        pick_group_removals(members, by_name_ids, prior_drop)
    for f in all_files:
        if f["effective_deleted"]:
            continue
        fid = f["id"]
        if status["other_name_del_map"].get(fid) or status["other_name_copied_map"].get(fid):
            by_name_ids.add(fid)

    def summarize(id_set: set[str]) -> dict:
        return {"count": len(id_set), "bytes": sum(by_id[i]["size"] for i in id_set if i in by_id)}

    selected: set[str] = set()
    if same_hash:
        selected |= same_hash_ids
    if handled:
        selected |= handled_ids
    if other_del:
        selected |= other_del_ids
    if by_name:
        selected |= by_name_ids
    ordered_ids = sorted(selected)
    return {
        "same_hash": summarize(same_hash_ids),
        "handled": summarize(handled_ids),
        "other_del": summarize(other_del_ids),
        "by_name": summarize(by_name_ids),
        "total_count": len(ordered_ids),
        "total_bytes": sum(by_id[i]["size"] for i in ordered_ids if i in by_id),
        "ids": ordered_ids,
    }


def collect_folder_filenames(
    session: dict,
    folder_id: str = "__ROOT__",
    *,
    include_deleted: bool = False,
) -> list[str]:
    target_id = (folder_id or "__ROOT__").strip() or "__ROOT__"
    direct_ids = set(session.get("deleted_ids") or ())
    copied_ids = set(session.get("copied_deleted_ids") or ()) - direct_ids

    found_node: dict | None = None
    found_anc_deleted = False
    if target_id == "__ROOT__":
        found_node = session["tree"]
        found_anc_deleted = False
    else:
        stack: list[tuple[dict, bool, bool]] = [(session["tree"], False, True)]
        while stack:
            cur, anc_del, is_root = stack.pop()
            nid = cur.get("id")
            cur_del = anc_del or (not is_root and (nid in direct_ids or nid in copied_ids))
            if not is_root and nid == target_id:
                found_node = cur
                found_anc_deleted = cur_del
                break
            for sub in cur.get("folders") or ():
                stack.append((sub, cur_del, False))
    if found_node is None:
        raise ValueError("folder_not_found")

    names: list[str] = []

    def walk(node: dict, anc_del: bool, is_target_root: bool) -> None:
        nid = node.get("id")
        if is_target_root:
            cur_del = anc_del
        else:
            cur_del = anc_del or (nid in direct_ids or nid in copied_ids)
        for f in node.get("files") or ():
            fid = f.get("id")
            f_del = cur_del or (fid in direct_ids or fid in copied_ids)
            if not include_deleted and f_del:
                continue
            fname = str(f.get("name") or "")
            if fname:
                names.append(fname)
        for sub in node.get("folders") or ():
            walk(sub, cur_del, False)

    walk(found_node, found_anc_deleted, True)
    return names


def _task_summary_row(item: dict, *, rank: int | None, is_active: bool) -> dict:
    st = _read_status_snapshot(item)
    pid = _active_running_pid(item, st) if is_active else None
    running = pid is not None
    try:
        updated = datetime.strptime(st.get("updated_at", ""), "%Y-%m-%d %H:%M:%S")
        stale = (datetime.now() - updated).total_seconds() > 90
    except (TypeError, ValueError):
        stale = True
    total_bytes = int(st.get("total_bytes") or 0)
    done_bytes = int(st.get("done_bytes") or 0)
    if total_bytes <= 0:
        mp = item.get("manifest")
        if mp and Path(mp).is_file():
            try:
                files = _read_manifest_files_cached(Path(mp))
                total_bytes = sum(int(f["size"]) for f in files)
            except (OSError, ValueError, KeyError, TypeError):
                total_bytes = 0
    live = running and not stale
    active_dl = st.get("active_downloads") if live and isinstance(st.get("active_downloads"), dict) else {}
    speed_bps = sum(int(v.get("speed_bps") or 0) for v in active_dl.values() if isinstance(v, dict))
    active_bytes = sum(int(v.get("written_bytes") or 0) for v in active_dl.values() if isinstance(v, dict))
    active_streams = [
        {
            "downloaded": str(v.get("downloaded") or ""),
            "total": str(v.get("total") or ""),
            "pct": str(v.get("pct") or ""),
            "speed": str(v.get("speed") or ""),
        }
        for v in active_dl.values()
        if isinstance(v, dict)
    ]
    rate = f"{runtime.fmt_size(speed_bps)}/s" if speed_bps > 0 else ""
    rem = max(0, total_bytes - done_bytes)
    now = time.time()
    state = st.get("state") or ("queued" if not is_active else "init")
    if item.get("dead"):
        state = "dead"
    elif float(item.get("retry_after") or 0) > now:
        state = "backoff"
    quota = st.get("quota") if isinstance(st.get("quota"), dict) else {}
    overall_pct = st.get("overall_pct") or ""
    if not overall_pct and total_bytes > 0:
        overall_pct = f"{100 * min(total_bytes, done_bytes + active_bytes) / total_bytes:.1f}%"
    expiring_soon, expired = runtime.expiry_flags(item.get("expires_at"), now)
    return {
        "share": item.get("share", ""),
        "out": item.get("out", ""),
        "label": item.get("label") or Path(item.get("out") or "").name or item.get("share", ""),
        "preempt": bool(item.get("preempt")),
        "expires_at": item.get("expires_at"),
        "expiring_soon": expiring_soon,
        "expired": expired,
        "state": state,
        "done_files": int(st.get("done_files") or 0),
        "total_files": int(st.get("total_files") or 0),
        "done_bytes": done_bytes,
        "active_bytes": active_bytes,
        "total_bytes": total_bytes,
        "overall_pct": overall_pct,
        "remaining_bytes": rem,
        "rate": rate,
        "speed_bps": speed_bps,
        "next_probe_at": int(st.get("next_probe_at") or 0),
        "free": str(quota.get("free") or ""),
        "failed_count": int(st.get("failed_count") or 0),
        "last_event": str(st.get("last_event") or ""),
        "updated_at": str(st.get("updated_at") or ""),
        "active_streams": active_streams,
        "rank": rank,
        "is_active": is_active,
        "pid": pid,
        "live": running,
        "stale": running and stale,
        "dead": bool(item.get("dead")),
        "deferred_reason": item.get("deferred_reason") or "",
    }


def _infer_next_probe_at(active_item: dict, active_row: dict) -> int:
    log_raw = active_item.get("log")
    if not log_raw:
        return 0
    lp = Path(log_raw)
    if not lp.is_file():
        return 0
    try:
        st = lp.stat()
        base_ts = st.st_mtime
        with lp.open("rb") as fp:
            if st.st_size > 16384:
                fp.seek(st.st_size - 16384)
            chunk = fp.read()
        lines = chunk.decode("utf-8", errors="ignore").splitlines()
    except OSError:
        return 0
    for line in reversed(lines):
        m = re.match(r"^\[(\d{2}):(\d{2}):(\d{2})\]\s+DAILY_LIMIT_WAIT\s*\|\s*wait=(\d+)s", line)
        if not m:
            continue
        h, mi, s, wait_s = map(int, m.groups())
        base_dt = datetime.fromtimestamp(base_ts)
        hit_dt = base_dt.replace(hour=h, minute=mi, second=s, microsecond=0)
        if hit_dt.timestamp() > base_ts + 60:
            hit_dt = datetime.fromtimestamp(hit_dt.timestamp() - 86400)
        return int(hit_dt.timestamp()) + wait_s
    return 0


def _daily_quota_snapshot(active_item: dict | None, active_row: dict | None) -> dict:
    st = runtime.load_daily_quota()
    cap_bytes = int(st.get("cap_bytes") or 0)
    cap_samples = int(st.get("cap_samples") or 0)
    if cap_bytes <= 0:
        cap_bytes, cap_samples = runtime.estimate_daily_cap()
    has_live_usage = bool(st) and st.get("used_bytes") is not None
    used_bytes = int(st.get("used_bytes") or 0) if has_live_usage else None
    now = time.time()
    active_state = (active_row or {}).get("state") or ""
    active_bytes = int((active_row or {}).get("active_bytes") or 0)
    speed_bps = int((active_row or {}).get("speed_bps") or 0)
    active_rem = int((active_row or {}).get("remaining_bytes") or 0)
    limit_hit = bool(st.get("limit_hit")) or active_state == "daily_limit_wait"
    next_probe_at = int(st.get("next_probe_at") or 0)
    if active_row and active_state == "daily_limit_wait" and next_probe_at <= 0:
        next_probe_at = int(active_row.get("next_probe_at") or 0)
    if active_item and active_row and active_state == "daily_limit_wait" and next_probe_at <= 0:
        next_probe_at = _infer_next_probe_at(active_item, active_row)
    # Active progress includes bytes resumed from earlier cycles.
    used_incl = used_bytes
    if used_bytes is not None and st.get("counting_method") != "received":
        used_incl += active_bytes
    if limit_hit:
        remaining_bytes = 0
        pct = 100.0
    elif used_incl is not None and cap_bytes > 0:
        remaining_bytes = max(0, cap_bytes - used_incl)
        pct = min(100.0, 100.0 * used_incl / cap_bytes)
    else:
        remaining_bytes = None
        pct = None
    daily_eta_sec = None
    task_eta_sec = None
    if active_row and active_row.get("live") is False:
        next_probe_at = 0
    if not limit_hit and speed_bps > 0:
        if remaining_bytes is not None:
            daily_eta_sec = int(remaining_bytes / speed_bps)
        if active_rem > 0:
            task_eta_sec = int(max(0, active_rem - active_bytes) / speed_bps)
    probe_wait_sec = max(0, next_probe_at - int(now)) if (limit_hit and next_probe_at > 0) else None
    return {
        "has_live_usage": has_live_usage,
        "used_bytes": used_incl,
        "cap_bytes": cap_bytes,
        "cap_samples": cap_samples,
        "remaining_bytes": remaining_bytes,
        "pct": round(pct, 1) if pct is not None else None,
        "limit_hit": limit_hit,
        "next_probe_at": next_probe_at if limit_hit else 0,
        "probe_wait_sec": probe_wait_sec,
        "speed_bps": speed_bps,
        "daily_eta_sec": daily_eta_sec,
        "task_eta_sec": task_eta_sec,
        "task_finishes_first": (
            task_eta_sec is not None and daily_eta_sec is not None and task_eta_sec <= daily_eta_sec
        ),
        "server_time": int(now),
    }


def _recent_completed_tasks(active: dict, *, limit: int = 12) -> list[dict]:
    if limit <= 0 or not runtime.HOME.is_dir():
        return []
    active_status = None
    if active and active.get("status"):
        try:
            active_status = Path(active["status"]).resolve()
        except OSError:
            active_status = None
    rows: list[dict] = []
    paths = sorted(runtime.HOME.glob("status_*.json"), key=_mtime_or_zero, reverse=True)
    for sp in paths[: limit * 3]:
        if len(rows) >= limit:
            break
        try:
            if active_status is not None and sp.resolve() == active_status:
                continue
            st = runtime.read_json(sp)
        except (OSError, ValueError):
            continue
        if not isinstance(st, dict):
            continue
        state = st.get("state")
        if state not in ("done", "done_with_failures"):
            continue
        share_arg = ""
        label = ""
        mp = sp.with_name("manifest_" + sp.name.removeprefix("status_"))
        if mp.is_file():
            try:
                m = runtime.read_json(mp)
            except (OSError, ValueError):
                m = None
            if isinstance(m, dict):
                sid = str(m.get("share_id") or "").strip()
                pid = str(m.get("parent_id") or "").strip()
                if sid:
                    share_arg = f"{sid}/{pid}" if pid else sid
                files = m.get("files") if isinstance(m.get("files"), list) else []
                top_dirs = {
                    f["rel_parts"][0]
                    for f in files
                    if isinstance(f, dict) and isinstance(f.get("rel_parts"), list)
                    and len(f["rel_parts"]) >= 2 and f["rel_parts"][0]
                }
                if len(top_dirs) == 1:
                    label = next(iter(top_dirs))
                elif len(files) == 1 and isinstance(files[0], dict) and files[0].get("name"):
                    nm = str(files[0]["name"])
                    label = Path(nm).stem or nm
                elif files and isinstance(files[0], dict) and isinstance(files[0].get("rel_parts"), list) and files[0]["rel_parts"]:
                    label = str(files[0]["rel_parts"][0])
        if not label:
            label = share_arg or sp.stem.removeprefix("status_")
        rows.append({
            "share": share_arg,
            "label": label,
            "state": state,
            "done_files": int(st.get("done_files") or 0),
            "total_files": int(st.get("total_files") or 0),
            "total_bytes": int(st.get("total_bytes") or 0),
            "failed_count": int(st.get("failed_count") or 0),
            "updated_at": str(st.get("updated_at") or ""),
        })
    rows.sort(key=lambda r: (r["updated_at"], r["share"]), reverse=True)
    return rows


def _find_task_manifest(share: str, out: str = "") -> Path | None:
    target_share = (share or "").strip()
    target_out = (out or "").strip()
    active = _read_active_task()
    candidates = ([active] if active else []) + list(runtime.read_queue())
    if target_share:
        for item in candidates:
            if not isinstance(item, dict):
                continue
            if str(item.get("share") or "").strip() != target_share:
                continue
            if target_out and str(item.get("out") or "").strip() != target_out:
                continue
            mp = item.get("manifest")
            if mp and Path(mp).is_file():
                return Path(mp)
        for item in candidates:
            if not isinstance(item, dict):
                continue
            if str(item.get("share") or "").strip() != target_share:
                continue
            mp = item.get("manifest")
            if mp and Path(mp).is_file():
                return Path(mp)
    try:
        src_sid, src_pid = parse_share(target_share)
    except ValueError:
        src_sid, src_pid = "", ""
    if runtime.HOME.is_dir() and src_sid:
        for mp in sorted(runtime.HOME.glob("manifest_*.json"), key=_mtime_or_zero, reverse=True):
            try:
                m = runtime.read_json(mp)
            except (OSError, ValueError):
                continue
            if not isinstance(m, dict):
                continue
            if str(m.get("share_id") or "").strip() == src_sid and str(m.get("parent_id") or "").strip() == src_pid:
                return mp
        for mp in sorted(runtime.HOME.glob("manifest_*.json"), key=_mtime_or_zero, reverse=True):
            try:
                m = runtime.read_json(mp)
            except (OSError, ValueError):
                continue
            if isinstance(m, dict) and str(m.get("share_id") or "").strip() == src_sid:
                return mp
    return None


def find_task_fallbacks(store: PickerStore | None, share: str, out: str = "") -> dict:
    manifest_path = _find_task_manifest(share, out)
    if manifest_path is None:
        raise ValueError("manifest_not_found")
    files = _read_manifest_files_cached(manifest_path)
    try:
        source_share_id = parse_share(share)[0] if share else ""
    except ValueError:
        source_share_id = ""
    history, history_hashes = _load_downloaded_pair()
    missing = [f for f in files if not runtime.is_downloaded(history, f, by_hash=history_hashes)]
    if not missing:
        return {
            "source_share": share,
            "total_files": len(files),
            "missing_total": 0,
            "matched_files": 0,
            "backups": [],
            "all_names": [],
            "unmatched_names": [],
        }

    target_hashes: dict[tuple[str, int], list[int]] = {}
    target_names: dict[tuple[str, int], list[int]] = {}
    for idx, f in enumerate(missing):
        sz = int(f.get("size") or 0)
        h = runtime.file_hash(f)
        if h:
            target_hashes.setdefault((h, sz), []).append(idx)
        nm = str(f.get("name") or "").strip().lower()
        if nm and sz > 0:
            target_names.setdefault((nm, sz), []).append(idx)

    backups: list[dict] = []
    globally_matched: set[int] = set()
    if store is not None and store.sessions_dir.is_dir():
        for path in sorted(store.sessions_dir.glob("*.json")):
            meta = _load_session_hashes_cached(path)
            if meta is None:
                continue
            _skey, sid, _title, all_p, _dp, _cp, all_n, _dn, _cn = meta
            if source_share_id and sid == source_share_id:
                continue
            if all_p.isdisjoint(target_hashes) and all_n.isdisjoint(target_names):
                continue
            other_key = path.stem
            try:
                other = store.load_session(other_key)
            except (FileNotFoundError, ValueError, OSError):
                continue
            other_direct = set(other.get("deleted_ids") or ())
            other_copied = set(other.get("copied_deleted_ids") or ()) - other_direct
            matched_idx_to_file: dict[int, tuple[str, int, bool]] = {}
            stack: list[tuple[dict, bool, bool]] = [(other["tree"], False, True)]
            while stack:
                cur, anc_del, is_root = stack.pop()
                nid = cur.get("id")
                dir_del = anc_del or (not is_root and (nid in other_direct or nid in other_copied))
                for f in cur.get("files") or ():
                    fid = f.get("id")
                    if not fid:
                        continue
                    sz = int(f.get("size") or 0)
                    h = runtime.file_hash(f)
                    hits = target_hashes.get((h, sz)) if h else None
                    if not hits:
                        nm = str(f.get("name") or "").strip().lower()
                        if nm and sz > 0:
                            hits = target_names.get((nm, sz))
                    if not hits:
                        continue
                    f_del = dir_del or (fid in other_direct or fid in other_copied)
                    for idx in hits:
                        prev = matched_idx_to_file.get(idx)
                        if prev is None or (prev[2] and not f_del):
                            matched_idx_to_file[idx] = (fid, sz, f_del)
                for sub in cur.get("folders") or ():
                    stack.append((sub, dir_del, False))
            if matched_idx_to_file:
                globally_matched.update(matched_idx_to_file.keys())
                seen_fids: dict[str, tuple[int, bool]] = {}
                for _idx, (fid, sz, f_del) in matched_idx_to_file.items():
                    if fid not in seen_fids:
                        seen_fids[fid] = (sz, f_del)
                ids = list(seen_fids.keys())
                total_bytes = sum(v[0] for v in seen_fids.values())
                del_cnt = sum(1 for v in seen_fids.values() if v[1])
                backups.append({
                    "key": other_key,
                    "share_id": other["share_id"],
                    "parent_id": other.get("parent_id", ""),
                    "title": other.get("title") or other["share_id"],
                    "file_count": len(ids),
                    "total_bytes": total_bytes,
                    "deleted_count": del_cnt,
                    "ids": ids,
                })
    backups.sort(key=lambda b: (-b["file_count"], -b["total_bytes"]))
    all_names = [str(f.get("name") or "") for f in missing if f.get("name")]
    unmatched_names = [
        str(missing[i].get("name") or "")
        for i in range(len(missing))
        if i not in globally_matched and missing[i].get("name")
    ]
    return {
        "source_share": share,
        "total_files": len(files),
        "missing_total": len(missing),
        "matched_files": len(globally_matched),
        "backups": backups,
        "all_names": all_names,
        "unmatched_names": unmatched_names,
    }


def queue_snapshot() -> dict:
    active = _read_active_task()
    items = runtime.read_queue()
    now = time.time()
    ordered = sorted(enumerate(items), key=lambda p: (
        not runtime.is_runnable(p[1], now), bool(p[1].get("dead")), runtime.schedule_key(p[1], p[0], now=now)
    ))
    queued_rows = [
        _task_summary_row(item, rank=pos, is_active=False)
        for pos, (_, item) in enumerate(ordered, 1)
    ]
    active_row = _task_summary_row(active, rank=0, is_active=True) if active else None
    return {
        "active": active_row,
        "downloader_running": bool(active_row and active_row["live"]),
        "downloader_pid": active_row["pid"] if active_row else None,
        "queued": queued_rows,
        "recent": _recent_completed_tasks(active),
        "daily_quota": _daily_quota_snapshot(active, active_row),
        "default_out": _default_out_dir(active),
        "has_auth": bool(active.get("auth") and Path(active["auth"]).is_file()) or (runtime.HOME / "auth.json").is_file(),
    }


def preview_input(
    raw: str,
    *,
    pass_code: str = "",
    out_dir: str = "",
    preempt: bool = True,
    deep: bool = False,
    store: PickerStore,
    client_factory=PikPakShareClient,
) -> dict:
    resolved = _resolve_input(raw, pass_code, store, client_factory, deep=deep)
    active = _read_active_task()
    resolved_out = (out_dir or "").strip() or _default_out_dir(active)
    share_arg = resolved["share_id"] + ("/" + resolved["target_id"] if resolved["target_id"] else "")

    files = resolved["files"]
    total_bytes = sum(int(f["size"]) for f in files)
    max_file_bytes = max((int(f["size"]) for f in files), default=0)
    history, history_hashes = _load_downloaded_pair()
    already_downloaded = sum(1 for f in files if runtime.is_downloaded(history, f, by_hash=history_hashes))
    queued_fids, queued_hashes = _collect_task_file_refs()
    overlap_queued = sum(
        1 for f in files
        if f["id"] in queued_fids or (runtime.file_hash(f) and (runtime.file_hash(f), int(f.get("size") or 0)) in queued_hashes)
    )
    keys, active_key = _existing_task_keys()
    cand_key = runtime.task_key({"share": share_arg, "out": resolved_out}) if resolved_out else None
    already_in_queue = bool(cand_key and cand_key in keys)
    is_active = bool(cand_key and active_key and cand_key == active_key)

    predicted_rank = None
    if resolved_out and not already_in_queue and resolved["complete"]:
        predicted_rank = _predict_rank(
            {
                "share": share_arg,
                "out": resolved_out,
                "preempt": preempt,
                "expires_at": resolved.get("expires_at"),
                "total_bytes": total_bytes,
            },
        )

    return {
        "kind": resolved["kind"],
        "share_id": resolved["share_id"],
        "target_id": resolved["target_id"],
        "share_arg": share_arg,
        "title": resolved["title"],
        "source": resolved["source"],
        "complete": resolved["complete"],
        "share_status": resolved.get("share_status", "OK"),
        "expires_at": resolved.get("expires_at"),
        "file_count": len(files),
        "folder_count": resolved.get("folder_count", 0),
        "excluded_count": int(resolved.get("excluded_count") or 0),
        "root_count": resolved.get("root_count", len(resolved["direct_items"])),
        "has_more": bool(resolved.get("has_more")),
        "total_bytes": total_bytes,
        "max_file_bytes": max_file_bytes,
        "quota_warn": max_file_bytes > int(4.5 * 1024**3),
        "already_downloaded": already_downloaded,
        "overlap_queued": overlap_queued,
        "already_in_queue": already_in_queue,
        "is_active": is_active,
        "is_root_loose": resolved["is_root_loose"],
        "default_out": resolved_out,
        "predicted_rank": predicted_rank,
        "direct_items": resolved["direct_items"],
    }


def _enqueue_task_locked(
    cand_task: dict,
    check_paths: set[Path],
    *,
    preempt: bool,
) -> tuple[int, int, bool]:
    key = runtime.task_key(cand_task)
    entry = dict(cand_task, preempt=bool(preempt))
    with runtime.queue_lock():
        cur_active = _read_active_task()
        if cur_active and not runtime.completed_task(cur_active):
            if cur_active.get("share") and cur_active.get("out") and runtime.task_key(cur_active) == key:
                raise ValueError("already_active")
            active_paths = {Path(cur_active[k]).absolute() for k in ("manifest", "status", "log") if cur_active.get(k)}
            if active_paths.intersection(check_paths):
                raise ValueError("path_conflict")
        queued = runtime.read_queue()
        if any(runtime.task_key(item) == key and item.get("manifest") != cand_task.get("manifest") for item in queued):
            raise ValueError("manifest_conflict")
        was_new = all(runtime.task_key(item) != key for item in queued)
        items = [item for item in queued if runtime.task_key(item) != key]
        if preempt:
            items.insert(0, entry)
        else:
            items.append(entry)
        runtime.write_queue(items)
        return items.index(entry) + 1, len(items), was_new


def enqueue_input(
    raw: str,
    *,
    pass_code: str = "",
    out_dir: str = "",
    preempt: bool = True,
    wrap_folder: bool = True,
    store: PickerStore,
    client_factory=PikPakShareClient,
) -> dict:
    active = _read_active_task()
    resolved_out = (out_dir or "").strip() or _default_out_dir(active)
    out_path = validate_out_dir(resolved_out)

    auth_raw = active.get("auth") if active.get("auth") else str(runtime.HOME / "auth.json")
    auth_path = Path(auth_raw).absolute()
    if not auth_path.is_file():
        raise ValueError("missing_auth")

    resolved = _resolve_input(raw, pass_code, store, client_factory, deep=True)
    files = list(resolved["files"])
    excluded_count = int(resolved.get("excluded_count") or 0)
    if not files:
        raise ValueError("all_filtered_out" if excluded_count > 0 else "invalid_manifest")

    share_id = resolved["share_id"]
    target_id = resolved["target_id"]
    label = Path(resolved["title"]).stem if resolved["kind"] == "file" else resolved["title"]
    folder = safe_win_name(label or "")
    wrapped = wrap_folder and resolved["is_root_loose"] and folder and folder != "unnamed"
    if wrapped:
        files = [dict(f, rel_parts=[folder, *f["rel_parts"]]) if f["rel_parts"][0] != folder else f for f in files]
    res = _enqueue_manifest_files(
        share_id, target_id, files, label, resolved.get("expires_at"),
        out_dir=str(out_path), preempt=preempt,
        subset=bool(target_id or wrapped or resolved["source"] == "session" or resolved.get("subset")),
        allow_unique_suffix=bool(excluded_count),
    )
    res["excluded_count"] = excluded_count
    return res


def _enqueue_manifest_files(
    share_id: str,
    target_id: str,
    files: list[dict],
    label: str,
    expires_at,
    *,
    out_dir: str,
    preempt: bool,
    subset: bool,
    allow_unique_suffix: bool = False,
) -> dict:
    active = _read_active_task()
    resolved_out = (out_dir or "").strip() or _default_out_dir(active)
    out_path = validate_out_dir(resolved_out)
    auth_raw = active.get("auth") if active.get("auth") else str(runtime.HOME / "auth.json")
    auth_path = Path(auth_raw).absolute()
    if not auth_path.is_file():
        raise ValueError("missing_auth")
    if not files:
        raise ValueError("invalid_manifest")

    effective_target = target_id
    manifest_path = _manifest_for_target(share_id, effective_target).absolute()
    status_path = _status_for_target(share_id, effective_target).absolute()
    log_path = _log_for_target(share_id, effective_target).absolute()
    is_subset = bool(subset or effective_target)
    if allow_unique_suffix and (
        manifest_path.exists() or status_path.exists() or log_path.exists()
    ):
        same_manifest = False
        if manifest_path.exists():
            try:
                cached = runtime.read_json(manifest_path)
                same_manifest = (
                    cached.get("share_id") == share_id
                    and cached.get("parent_id", "") == effective_target
                    and bool(cached.get("subset")) == is_subset
                    and cached.get("files") == files
                )
            except (OSError, ValueError):
                same_manifest = False
        if not same_manifest:
            digest = hashlib.sha256(",".join(sorted(f["id"] for f in files)).encode("utf-8")).hexdigest()[:8]
            effective_target = f"pick_{digest}"
            manifest_path = _manifest_for_target(share_id, effective_target).absolute()
            status_path = _status_for_target(share_id, effective_target).absolute()
            log_path = _log_for_target(share_id, effective_target).absolute()

    share_arg = share_id + ("/" + effective_target if effective_target else "")
    cand_task = {
        "share": share_arg,
        "out": str(out_path),
        "auth": str(auth_path),
        "manifest": str(manifest_path),
        "status": str(status_path),
        "log": str(log_path),
        **_task_defaults(active),
    }
    clean_label = safe_win_name(label or "")
    if clean_label and clean_label != "unnamed":
        cand_task["label"] = clean_label
    if expires_at:
        cand_task["expires_at"] = int(expires_at)

    check_paths = {manifest_path, status_path, log_path}
    if active and not runtime.completed_task(active):
        if runtime.task_key(cand_task) == runtime.task_key(active):
            raise ValueError("already_active")
        active_paths = {Path(active[k]).absolute() for k in ("manifest", "status", "log") if active.get(k)}
        if active_paths.intersection(check_paths):
            raise ValueError("path_conflict")

    manifest_data = {"share_id": share_id, "parent_id": effective_target, "files": files}
    if subset or effective_target:
        cand_task["subset"] = manifest_data["subset"] = True
    if manifest_path.exists():
        cached = runtime.read_json(manifest_path)
        if (cached.get("share_id") != share_id or cached.get("parent_id", "") != effective_target
                or bool(cached.get("subset")) != bool(manifest_data.get("subset")) or cached.get("files") != files):
            raise ValueError("manifest_conflict")
    else:
        runtime.atomic_json(manifest_path, manifest_data)

    history, history_hashes = _load_downloaded_pair()
    already_downloaded = sum(1 for f in files if runtime.is_downloaded(history, f, by_hash=history_hashes))
    pos, total, was_new = _enqueue_task_locked(cand_task, check_paths, preempt=preempt)
    return {
        "position": pos,
        "total": total,
        "share": share_arg,
        "out": str(out_path),
        "was_new": was_new,
        "file_count": len(files),
        "total_bytes": sum(int(f["size"]) for f in files),
        "already_downloaded": already_downloaded,
        "queue": queue_snapshot(),
    }


def enqueue_subset_from_session(
    session_key: str,
    *,
    out_dir: str = "",
    preempt: bool = True,
    store: PickerStore,
) -> dict:
    session = store.load_session(session_key)
    manifest, _ = store.build_subset_manifest(session_key)
    return _enqueue_manifest_files(
        session["share_id"],
        session.get("parent_id", ""),
        list(manifest["files"]),
        session.get("title") or session["share_id"],
        session.get("expires_at"),
        out_dir=out_dir,
        preempt=preempt,
        subset=True,
        allow_unique_suffix=True,
    )


def enqueue_ids_from_session(
    session_key: str,
    ids: list[str],
    *,
    out_dir: str = "",
    preempt: bool = True,
    wrap_folder: bool = True,
    store: PickerStore,
    client_factory=PikPakShareClient,
) -> dict:
    clean_ids = list(dict.fromkeys(str(i).strip() for i in ids if str(i).strip()))
    if not clean_ids:
        raise ValueError("empty_selection")
    single = len(clean_ids) == 1
    session = store.load_session(session_key)
    tree = session["tree"]
    excl = (set(session.get("deleted_ids") or ()) | set(session.get("copied_deleted_ids") or ())) - set(clean_ids)
    raw_seen: set[str] = set()
    seen: set[str] = set()
    files: list[dict] = []
    for tid in clean_ids:
        hit = _find_node(tree, tid)
        if hit is None:
            raise ValueError("invalid_manifest")
        kind, node = hit
        if kind == "dir":
            raw_files, _ = _collect_folder_files(node)
            raw_seen.update(f["id"] for f in raw_files)
            sub_files, _ = _collect_folder_files(node, excluded_ids=excl)
        else:
            sub_files = [_manifest_entry(node)]
            raw_seen.add(sub_files[0]["id"])
        for f in sub_files:
            if f["id"] not in seen:
                seen.add(f["id"])
                files.append(f)
    excluded_count = len(raw_seen - seen)
    if not files:
        raise ValueError("all_filtered_out" if excluded_count > 0 else "invalid_manifest")
    if single:
        target = clean_ids[0]
        label = (Path(node["name"]).stem if kind == "file" else node["name"]) or target
    else:
        digest = hashlib.sha256(",".join(sorted(clean_ids)).encode("utf-8")).hexdigest()[:8]
        target = f"batch_{digest}"
        label = f"{session.get('title') or session['share_id']} (选{len(clean_ids)}项)"
    res = _enqueue_manifest_files(
        session["share_id"],
        target,
        files,
        label,
        session.get("expires_at"),
        out_dir=out_dir,
        preempt=preempt,
        subset=True,
        allow_unique_suffix=bool(excluded_count),
    )
    res["excluded_count"] = excluded_count
    return res


def remove_queued(share: str, out: str) -> dict:
    active = _read_active_task()
    target_key = runtime.task_key({"share": share, "out": out})
    if active and runtime.task_key(active) == target_key and not runtime.completed_task(active):
        raise ValueError("already_active")
    removed_items: list[dict] = []
    with runtime.queue_lock():
        items = runtime.read_queue()
        kept = []
        for item in items:
            if runtime.task_key(item) == target_key:
                removed_items.append(item)
            else:
                kept.append(item)
        if not removed_items:
            raise FileNotFoundError("task_not_found")
        runtime.write_queue(kept)
    for item in removed_items:
        try:
            watch.dismiss_watch_task(item)
        except (OSError, ValueError, runtime.BusyError):
            pass
    return queue_snapshot()


def _resolve_auth_path(active: dict) -> Path:
    active_auth = active.get("auth") if isinstance(active, dict) else None
    if active_auth and Path(active_auth).is_file():
        return Path(active_auth)
    return runtime.HOME / "auth.json"


def _active_running_pid(active: dict, status_snap: dict) -> int | None:
    if not active:
        return None
    raw_pid = status_snap.get("pid")
    if type(raw_pid) is not int or raw_pid <= 0:
        return None
    try:
        return raw_pid if runtime.process_running(raw_pid) else None
    except runtime.BusyError:
        return raw_pid


def downloader_status() -> dict:
    active = _read_active_task()
    row = _task_summary_row(active, rank=0, is_active=True) if active else None
    pid = row["pid"] if row else None
    running = pid is not None
    auth_path = _resolve_auth_path(active)
    has_auth = auth_path.is_file()
    auth_valid = False
    if has_auth:
        try:
            validate_auth(runtime.read_json(auth_path))
            auth_valid = True
        except Exception:
            auth_valid = False
    try:
        watch_count = len(watch.list_watches_public())
    except Exception:
        watch_count = 0
    return {
        "running": running,
        "pid": pid,
        "state": row["state"] if row else "idle",
        "has_auth": has_auth,
        "auth_valid": auth_valid,
        "default_out": _default_out_dir(active),
        "watch_count": watch_count,
        "free": row["free"] if row else "",
        "overall_pct": row["overall_pct"] if row else "",
        "rate": row["rate"] if row else "",
        "power": runtime.load_power_policy(),
    }


def import_auth_json(raw) -> dict:
    if downloader_status()["running"]:
        raise ValueError("downloader_running")
    if isinstance(raw, dict):
        data = raw
    elif isinstance(raw, str):
        try:
            data = json.loads(raw)
        except (ValueError, TypeError):
            raise ValueError("invalid_auth") from None
    else:
        raise ValueError("invalid_auth")
    if not isinstance(data, dict):
        raise ValueError("invalid_auth")
    try:
        validate_auth(data)
    except Exception:
        raise ValueError("invalid_auth") from None
    active = _read_active_task()
    target = _resolve_auth_path(active)
    runtime.atomic_json(target, data)
    return {
        "logged_in": True,
        "auth_valid": True,
        "status": downloader_status(),
    }


def start_downloader(popen_factory=subprocess.Popen) -> dict:
    home_key = runtime.HOME.resolve(strict=False)
    with _START_LOCK:
        now_mono = time.monotonic()
        if now_mono - _LAST_LAUNCH_BY_HOME.get(home_key, -1e9) < _LAUNCH_GRACE_SECONDS:
            raise ValueError("already_running")
        status = downloader_status()
        if status["running"]:
            raise ValueError("already_running")
        has_runnable = False
        try:
            has_runnable = any(runtime.is_runnable(item) for item in runtime.read_queue())
        except (OSError, ValueError):
            has_runnable = False
        if not runtime.TASK.is_file() and not has_runnable:
            raise ValueError("missing_task")
        if not status["auth_valid"]:
            raise ValueError("missing_auth")
        creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0
        proc = popen_factory(
            [sys.executable, "-m", "pikpak", "resume"],
            cwd=str(Path(__file__).resolve().parent.parent.parent),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=creationflags,
        )
        _LAST_LAUNCH_BY_HOME[home_key] = time.monotonic()
        return {"started": True, "pid": proc.pid}


def stop_windows_process(pid: int, role: str):
    if type(pid) is not int or not 0 < pid <= 0xffffffff:
        raise ValueError("process_changed")
    name, command = {
        "downloader": (r"^pythonw?\.exe$", r"\s-m\s+pikpak\s+(run|resume)(\s|$)"),
        "tunnel": (r"^cloudflared\.exe$", r"\stunnel\s+--url\s+http://127\.0\.0\.1:\d+(\s|$)"),
    }[role]
    check = (f"$p = Get-CimInstance Win32_Process -Filter 'ProcessId={pid}' -ErrorAction Stop; "
             f"if (!$p -or $p.Name -notmatch '{name}' -or $p.CommandLine -notmatch '{command}') {{ exit 1 }}")
    opts = dict(stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0), timeout=10)
    try:
        if subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", check], **opts).returncode:
            raise ValueError("process_changed")
        if subprocess.run(["taskkill", "/PID", str(pid), "/F"], **opts).returncode:
            raise ValueError("stop_failed")
    except (OSError, subprocess.TimeoutExpired):
        raise ValueError("stop_failed") from None


def stop_downloader(stopper=None, *, expected_pid=None) -> dict:
    active = _read_active_task()
    st = _read_status_snapshot(active) if active else {}
    pid = _active_running_pid(active, st)
    if pid is None:
        raise ValueError("not_running")
    if expected_pid is not None and (type(expected_pid) is not int or pid != expected_pid):
        raise ValueError("process_changed")
    if stopper is not None:
        stopper(pid)
    elif os.name == "nt":
        stop_windows_process(pid, "downloader")
    else:
        os.kill(pid, signal.SIGTERM)
    with _START_LOCK:
        _LAST_LAUNCH_BY_HOME.pop(runtime.HOME.resolve(strict=False), None)
    return {"stopped": True, "pid": pid}


def export_history_payload(store: PickerStore | None = None, *, mode: str = "full") -> dict:
    """Export a credential-free snapshot of download history, task statuses, and picker records."""
    from datetime import datetime, timezone

    if mode not in ("full", "hashes"):
        raise ValueError("invalid_mode")

    by_id, by_hash = _load_downloaded_pair()
    exported_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    if mode == "hashes":
        clean_hashes: dict[str, dict[str, int]] = {}
        for h, v in by_hash.items():
            if not isinstance(h, str) or not isinstance(v, dict):
                continue
            hk = h.strip().lower()
            sz = v.get("size")
            if hk and type(sz) is int and sz >= 0:
                clean_hashes[hk] = {"size": sz}
        return {
            "version": 1,
            "mode": "hashes",
            "exported_at": exported_at,
            "downloaded": {
                "version": 2,
                "by_hash": clean_hashes,
            },
        }

    tasks = []
    if runtime.HOME.is_dir():
        for sp in sorted(runtime.HOME.glob("status*.json"), key=_mtime_or_zero, reverse=True):
            try:
                d = runtime.read_json(sp)
            except (OSError, ValueError):
                continue
            tasks.append({
                "state": str(d.get("state") or ""),
                "done_files": int(d.get("done_files") or 0),
                "total_files": int(d.get("total_files") or 0),
                "done_bytes": int(d.get("done_bytes") or 0),
                "total_bytes": int(d.get("total_bytes") or 0),
                "failed_count": int(d.get("failed_count") or 0),
                "updated_at": str(d.get("updated_at") or ""),
                "last_event": str(d.get("last_event") or ""),
            })
    enqueued_tasks = []
    snap = queue_snapshot()
    if snap.get("active"):
        a = snap["active"]
        sh = str(a.get("share") or "")
        enqueued_tasks.append({
            "is_active": True,
            "label": a.get("label") or "",
            "share": sh,
            "share_url": f"https://mypikpak.com/s/{sh}" if sh else "",
            "state": a.get("state") or "",
            "preempt": bool(a.get("preempt")),
            "remaining_bytes": int(a.get("remaining_bytes") or 0),
            "expires_at": a.get("expires_at"),
        })
    for q in snap.get("queued") or []:
        sh = str(q.get("share") or "")
        enqueued_tasks.append({
            "is_active": False,
            "rank": q.get("rank"),
            "label": q.get("label") or "",
            "share": sh,
            "share_url": f"https://mypikpak.com/s/{sh}" if sh else "",
            "state": q.get("state") or "",
            "preempt": bool(q.get("preempt")),
            "remaining_bytes": int(q.get("remaining_bytes") or 0),
            "expires_at": q.get("expires_at"),
        })
    picker_records = []
    if store is not None:
        for row in store.list_sessions():
            try:
                direct_rec, _ = store.build_records(row["key"], "direct")
                copied_rec, _ = store.build_records(row["key"], "copied")
            except (OSError, ValueError, FileNotFoundError):
                continue
            picker_records.append({
                "key": row["key"],
                "share_id": row.get("share_id") or "",
                "title": row.get("title") or row["key"],
                "deleted_count": int(direct_rec.get("count") or 0),
                "copied_count": int(copied_rec.get("count") or 0),
                "deleted_ids": list(direct_rec.get("ids") or []),
                "copied_deleted_ids": list(copied_rec.get("ids") or []),
                "direct_items": list(direct_rec.get("items") or []),
                "copied_items": list(copied_rec.get("items") or []),
                "updated_at": row.get("updated_at") or "",
            })
    return {
        "version": 1,
        "mode": "full",
        "exported_at": exported_at,
        "downloaded": {
            "version": 2 if by_hash else 1,
            "id_count": len(by_id),
            "hash_count": len(by_hash),
            "by_id": by_id,
            "by_hash": by_hash,
        },
        "enqueued_tasks": enqueued_tasks,
        "tasks": tasks,
        "picker_records": picker_records,
        "watches": watch.list_watches_public(),
    }


export_history_bundle = export_history_payload


def import_history_bundle(payload: dict) -> dict:
    """Validate and union-merge an exported history or hashes bundle into downloaded.json."""
    if not isinstance(payload, dict):
        raise ValueError("invalid_history_payload")
    if "downloaded" in payload:
        dl = payload["downloaded"]
        if not isinstance(dl, dict):
            raise ValueError("invalid_history_payload")
    else:
        dl = payload
    if "by_id" not in dl and "by_hash" not in dl:
        raise ValueError("invalid_history_payload")
    by_id = dl.get("by_id") if dl.get("by_id") is not None else {}
    by_hash = dl.get("by_hash") if dl.get("by_hash") is not None else {}
    if not isinstance(by_id, dict) or not isinstance(by_hash, dict):
        raise ValueError("invalid_history_payload")
    counts = runtime.merge_downloaded(by_id, by_hash)
    return {"ok": True, **counts}


def toggle_preempt(share: str, out: str, preempt: bool) -> dict:
    target_key = runtime.task_key({"share": share, "out": out})
    with runtime.queue_lock():
        items = runtime.read_queue()
        found = False
        for item in items:
            if runtime.task_key(item) == target_key:
                item["preempt"] = bool(preempt)
                found = True
                break
        if not found:
            raise FileNotFoundError("task_not_found")
        runtime.write_queue(items)
    return queue_snapshot()


_DL_NAME_CACHE_LOCK = threading.Lock()
_DL_NAME_CACHE: tuple[tuple[int, int, int], dict[str, str]] = ((0, 0, 0), {})


def _extract_manifest_meta(mp: Path) -> tuple[str, str, int, int, list[str]]:
    """Return (share_arg, label, file_count, total_bytes, names) from a manifest JSON."""
    share_arg = ""
    label = ""
    total_bytes = 0
    names: list[str] = []
    file_count = 0
    try:
        m = runtime.read_json(mp)
    except (OSError, ValueError):
        return ("", "", 0, 0, [])
    if not isinstance(m, dict):
        return ("", "", 0, 0, [])
    sid = str(m.get("share_id") or "").strip()
    pid = str(m.get("parent_id") or "").strip()
    if sid:
        share_arg = f"{sid}/{pid}" if pid else sid
    files = m.get("files") if isinstance(m.get("files"), list) else []
    file_count = len(files)
    top_dirs: set[str] = set()
    for f in files:
        if not isinstance(f, dict):
            continue
        sz = f.get("size")
        if isinstance(sz, (int, float)) and sz > 0:
            total_bytes += int(sz)
        nm = str(f.get("name") or "").strip()
        if nm:
            names.append(nm)
        rp = f.get("rel_parts")
        if isinstance(rp, list) and len(rp) >= 2 and rp[0]:
            top_dirs.add(str(rp[0]))
    if len(top_dirs) == 1:
        label = next(iter(top_dirs))
    elif file_count == 1 and names:
        label = Path(names[0]).stem or names[0]
    elif files and isinstance(files[0], dict):
        rp0 = files[0].get("rel_parts")
        if isinstance(rp0, list) and rp0 and rp0[0]:
            label = str(rp0[0])
    return (share_arg, label, file_count, total_bytes, names)


def _history_category(state: str, is_active: bool = False) -> str:
    st = (state or "").strip().lower()
    if is_active or st in ("queued", "downloading", "restoring", "cleaning", "daily_limit_wait", "cooling_down", "yielded", "running"):
        return "active"
    if st == "done":
        return "done"
    return "failed"


def _build_history_tasks() -> list[dict]:
    if not runtime.HOME.is_dir():
        return []
    active = _read_active_task()
    active_status_res: Path | None = None
    active_manifest_res: Path | None = None
    if active:
        if active.get("status"):
            try:
                active_status_res = Path(active["status"]).resolve()
            except OSError:
                active_status_res = None
        if active.get("manifest"):
            try:
                active_manifest_res = Path(active["manifest"]).resolve()
            except OSError:
                active_manifest_res = None

    rows: list[dict] = []
    seen_stems: set[str] = set()
    seen_shares_out: set[tuple[str, str]] = set()

    # 1. Queued tasks
    for q in runtime.read_queue():
        if not isinstance(q, dict):
            continue
        share = str(q.get("share") or "").strip()
        out = str(q.get("out") or "").strip()
        label = str(q.get("label") or share or "排队任务").strip()
        q_state = "expired" if q.get("dead") else "queued"
        seen_shares_out.add((share, out))
        rows.append({
            "share": share,
            "label": label,
            "state": q_state,
            "category": _history_category(q_state, is_active=(q_state == "queued")),
            "done_files": int(q.get("done_files") or 0),
            "total_files": int(q.get("total_files") or 0),
            "total_bytes": int(q.get("total_bytes") or 0),
            "failed_count": 0,
            "updated_at": str(q.get("enqueued_at") or ""),
            "out": out,
            "_sort_ts": str(q.get("enqueued_at") or ""),
            "_mtime": _mtime_or_zero(runtime.QUEUE),
            "_search": f"{label}\n{share}".lower(),
        })

    # 2. All status_*.json files (and active status file if custom)
    status_paths = list(runtime.HOME.glob("status_*.json"))
    if active_status_res and active_status_res.is_file() and active_status_res not in {p.resolve() for p in status_paths}:
        status_paths.append(active_status_res)
    for sp in status_paths:
        stem = sp.stem.removeprefix("status_")
        seen_stems.add(stem)
        try:
            st = runtime.read_json(sp)
        except (OSError, ValueError):
            continue
        if not isinstance(st, dict):
            continue
        is_act = False
        try:
            is_act = active_status_res is not None and sp.resolve() == active_status_res
        except OSError:
            pass
        mp = sp.with_name("manifest_" + sp.name.removeprefix("status_"))
        if is_act and active_manifest_res and active_manifest_res.is_file():
            mp = active_manifest_res
        share_arg, label, m_cnt, m_bytes, m_names = _extract_manifest_meta(mp) if mp.is_file() else ("", "", 0, 0, [])
        if is_act and not share_arg and active:
            share_arg = str(active.get("share") or "").strip()
        if not label:
            label = str(active.get("label") if (is_act and active and active.get("label")) else (share_arg or stem))
        state = str(st.get("state") or ("downloading" if is_act else "unknown"))
        updated_at = str(st.get("updated_at") or "")
        out = str(active.get("out") or "") if (is_act and active) else ""
        if share_arg:
            seen_shares_out.add((share_arg, out))
        rows.append({
            "share": share_arg,
            "label": label,
            "state": state,
            "category": _history_category(state, is_active=is_act),
            "done_files": int(st.get("done_files") or 0),
            "total_files": int(st.get("total_files") or m_cnt),
            "total_bytes": int(st.get("total_bytes") or m_bytes),
            "failed_count": int(st.get("failed_count") or 0),
            "updated_at": updated_at,
            "out": out,
            "_sort_ts": updated_at,
            "_mtime": _mtime_or_zero(sp),
            "_search": f"{label}\n{share_arg}\n" + "\n".join(m_names[:200]).lower(),
        })

    # 3. Standalone manifest_*.json without matching status_*.json (enqueued/unstarted or legacy)
    for mp in runtime.HOME.glob("manifest_*.json"):
        stem = mp.stem.removeprefix("manifest_")
        if stem in seen_stems:
            continue
        share_arg, label, m_cnt, m_bytes, m_names = _extract_manifest_meta(mp)
        if not share_arg and not label:
            continue
        if share_arg and any(sh == share_arg for sh, _ in seen_shares_out):
            continue
        mtime = _mtime_or_zero(mp)
        iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(mtime)) if mtime > 0 else ""
        rows.append({
            "share": share_arg,
            "label": label or share_arg or stem,
            "state": "manifest",
            "category": "active",
            "done_files": 0,
            "total_files": m_cnt,
            "total_bytes": m_bytes,
            "failed_count": 0,
            "updated_at": iso,
            "out": "",
            "_sort_ts": iso,
            "_mtime": mtime,
            "_search": f"{label}\n{share_arg}\n" + "\n".join(m_names[:200]).lower(),
        })

    rows.sort(key=lambda r: (1 if r["category"] == "active" else 0, r["_sort_ts"], r["_mtime"], r["share"]), reverse=True)
    return rows


def _build_downloaded_name_index(store=None) -> dict[str, str]:
    manifests = list(runtime.HOME.glob("manifest_*.json")) if runtime.HOME.is_dir() else []
    latest_m = max((_mtime_or_zero_ns(p) for p in manifests), default=0)
    sess_sig = 0
    if store is not None:
        try:
            sess_sig = len(store.session_revs())
        except Exception:
            sess_sig = 0
    sig = (len(manifests), latest_m, sess_sig)
    global _DL_NAME_CACHE
    with _DL_NAME_CACHE_LOCK:
        if _DL_NAME_CACHE[0] == sig and _DL_NAME_CACHE[1]:
            return _DL_NAME_CACHE[1]
    mapping: dict[str, str] = {}
    for mp in manifests:
        try:
            m = runtime.read_json(mp)
        except (OSError, ValueError):
            continue
        if not isinstance(m, dict):
            continue
        for f in m.get("files") or []:
            if not isinstance(f, dict):
                continue
            fid = str(f.get("id") or "").strip()
            nm = str(f.get("name") or "").strip()
            if fid and nm and fid not in mapping:
                mapping[fid] = nm
    if store is not None:
        try:
            for meta in store.list_sessions():
                skey = str(meta.get("key") or "")
                if not skey:
                    continue
                sess = store.load_session(skey)
                tree = sess.get("tree") if isinstance(sess, dict) else None
                if not isinstance(tree, dict):
                    continue
                stack = [tree]
                while stack:
                    node = stack.pop()
                    for f in node.get("files") or []:
                        if not isinstance(f, dict):
                            continue
                        fid = str(f.get("id") or "").strip()
                        nm = str(f.get("name") or "").strip()
                        if fid and nm and fid not in mapping:
                            mapping[fid] = nm
                    for sub in node.get("folders") or []:
                        if isinstance(sub, dict):
                            stack.append(sub)
        except Exception:
            pass
    with _DL_NAME_CACHE_LOCK:
        _DL_NAME_CACHE = (sig, mapping)
    return mapping


def _mtime_or_zero_ns(path: Path) -> int:
    try:
        return int(path.stat().st_mtime_ns)
    except OSError:
        return 0


def query_history(
    *,
    store=None,
    tab: str = "tasks",
    query: str = "",
    status_filter: str = "all",
    offset: int = 0,
    limit: int = 50,
) -> dict:
    """Query full enqueue/task history or downloaded.json file history with search & pagination."""
    t = "files" if str(tab or "").strip().lower() == "files" else "tasks"
    q = str(query or "").strip().lower()
    sf = str(status_filter or "all").strip().lower()
    off = max(0, int(offset or 0))
    lim = max(1, min(200, int(limit or 50)))

    if t == "files":
        by_id = runtime.load_downloaded()
        names = _build_downloaded_name_index(store)
        all_rows: list[dict] = []
        for fid, row in by_id.items():
            if not isinstance(row, dict):
                continue
            sid = str(row.get("share_id") or "").strip()
            sz = int(row.get("size") or 0)
            dl_at = str(row.get("downloaded_at") or "").strip()
            nm = names.get(str(fid), "")
            if q:
                blob = f"{nm}\n{sid}\n{fid}".lower()
                if q not in blob:
                    continue
            all_rows.append({
                "id": str(fid),
                "name": nm or str(fid),
                "share_id": sid,
                "size": sz,
                "downloaded_at": dl_at,
            })
        all_rows.sort(key=lambda r: (r["downloaded_at"], r["id"]), reverse=True)
        total = len(all_rows)
        total_bytes = sum(r["size"] for r in all_rows)
        page = all_rows[off: off + lim]
        return {
            "tab": "files",
            "total": total,
            "total_bytes": total_bytes,
            "offset": off,
            "limit": lim,
            "has_more": off + len(page) < total,
            "items": page,
        }

    raw_tasks = _build_history_tasks()
    counts = {"all": len(raw_tasks), "done": 0, "failed": 0, "active": 0}
    for r in raw_tasks:
        counts[r["category"]] = counts.get(r["category"], 0) + 1
    filtered: list[dict] = []
    for r in raw_tasks:
        if sf in ("done", "failed", "active") and r["category"] != sf:
            continue
        if q and q not in r["_search"]:
            continue
        filtered.append(r)
    total = len(filtered)
    total_bytes = sum(int(r.get("total_bytes") or 0) for r in filtered)
    page_raw = filtered[off: off + lim]
    page = [{k: v for k, v in r.items() if not k.startswith("_")} for r in page_raw]
    return {
        "tab": "tasks",
        "total": total,
        "total_bytes": total_bytes,
        "counts": counts,
        "offset": off,
        "limit": lim,
        "has_more": off + len(page) < total,
        "items": page,
    }
