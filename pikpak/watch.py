"""Opt-in incremental share watcher (anonymous poll -> subset manifest -> enqueue)."""

import argparse
import hashlib
import math
import os
import re
import sys
import time
import uuid
from datetime import datetime
from pathlib import Path

from .client import PikPakShareClient, parse_share_input, safe_win_name, walk_share_with_ancestors
from .runtime import (
    DEFAULT_TASK_CONFIG,
    HOME,
    TASK,
    Logger,
    atomic_json,
    completed_task,
    file_hash,
    fmt_size,
    is_downloaded,
    load_downloaded_pair,
    queue_lock,
    read_json,
    read_queue,
    safe_err_label,
    task_key,
    watch_lock,
    write_queue,
)

DEFAULT_INTERVAL_SECONDS = 6 * 3600
MAX_REQUEUE_ATTEMPTS = 3
VALID_ORDERS = ("natural", "smallest", "largest")


def watchlist_path() -> Path:
    return HOME / "watchlist.json"


def watch_log_path() -> Path:
    return HOME / "watch.log"


def _validate_share(raw: str) -> tuple[str, str, str]:
    share_id, parent = parse_share_input(raw)
    if not re.fullmatch(r"[A-Za-z0-9_-]+", share_id) or not re.fullmatch(r"[A-Za-z0-9_-]*", parent):
        raise ValueError("invalid_share")
    return share_id, parent, share_id + ("/" + parent if parent else "")


def _hash_key(item: dict) -> str:
    h = file_hash(item)
    return h if h else f"id:{item.get('id', '')}"


def scan_share_with_hash(
    client: PikPakShareClient, share_id: str, pass_code: str = "", start_parent_id: str = ""
) -> tuple[dict, list[dict]]:
    """Scan share tree preserving content hash for incremental dedup."""
    root = client.get_share_root(share_id, pass_code=pass_code)
    _, files, _ = walk_share_with_ancestors(client, share_id, pass_code, start_parent_id, root=root)
    return root, files


def _load_watchlist(path: Path | None = None) -> list[dict]:
    target = watchlist_path() if path is None else Path(path)
    if not target.exists():
        return []
    data = read_json(target)
    if not isinstance(data, list):
        raise ValueError("invalid_watchlist")
    return data


def _save_watchlist(items: list[dict], path: Path | None = None) -> None:
    target = watchlist_path() if path is None else Path(path)
    if items:
        atomic_json(target, items)
    else:
        target.unlink(missing_ok=True)


def _base_task_key(task: dict) -> tuple[str, str]:
    base_share, _ = parse_share_input(task["share"])
    return (base_share, os.path.normcase(str(Path(task["out"]).absolute())))


def _is_watch_task(task: dict) -> bool:
    if not isinstance(task, dict) or not task.get("subset"):
        return False
    _, parent = parse_share_input(str(task.get("share") or ""))
    return parent.startswith("w_")


def dismiss_watch_task(task: dict, path: Path | None = None) -> int:
    """Record a manually removed watch task's items as seen so future polls won't re-enqueue them."""
    if not _is_watch_task(task) or not task.get("manifest"):
        return 0
    manifest_path = Path(task["manifest"])
    if not manifest_path.is_file():
        return 0
    manifest = read_json(manifest_path)
    raw_files = manifest.get("files") if isinstance(manifest, dict) else None
    if not isinstance(raw_files, list):
        return 0
    dismissed = {_hash_key(f) for f in raw_files if isinstance(f, dict) and (file_hash(f) or f.get("id"))}
    if not dismissed:
        return 0
    target_base = _base_task_key(task)
    added = 0
    with watch_lock():
        items = _load_watchlist(path)
        changed = False
        for entry in items:
            if _base_task_key(entry) != target_base:
                continue
            seen = set(entry.get("seen_hashes") or [])
            new_marks = dismissed - seen
            if new_marks:
                seen.update(new_marks)
                entry["seen_hashes"] = sorted(seen)
                added += len(new_marks)
                changed = True
            counts = entry.get("requeue_counts")
            if isinstance(counts, dict):
                pruned = {k: v for k, v in counts.items() if k not in dismissed}
                if len(pruned) != len(counts):
                    if pruned:
                        entry["requeue_counts"] = pruned
                    else:
                        entry.pop("requeue_counts", None)
                    changed = True
        if changed:
            _save_watchlist(items, path)
    return added


def _is_task_busy(key: tuple[str, str]) -> bool:
    base_key = (parse_share_input(key[0])[0], key[1])
    previous = read_json(TASK) if TASK.exists() else {}
    if previous and _base_task_key(previous) == base_key and not completed_task(previous):
        return True
    return any(
        not item.get("dead") and _base_task_key(item) == base_key
        for item in read_queue()
    )


def _watch_id(entry):
    return entry.get("watch_id") or hashlib.sha256(repr(task_key(entry)).encode()).hexdigest()[:24]


def _validate_watch_limits(workers, max_batch_gb, reserve_mb, max_batch_files, order):
    if (
        isinstance(workers, bool)
        or isinstance(max_batch_gb, bool)
        or isinstance(reserve_mb, bool)
        or isinstance(max_batch_files, bool)
    ):
        raise ValueError("invalid_limits")
    try:
        w = int(workers)
        gb = float(max_batch_gb)
        rmb = int(reserve_mb)
        mbf = int(max_batch_files)
    except (TypeError, ValueError) as exc:
        raise ValueError("invalid_limits") from exc
    if not (1 <= w <= 8) or not math.isfinite(gb) or gb <= 0 or rmb < 0 or mbf <= 0 or order not in VALID_ORDERS:
        raise ValueError("invalid_limits")
    return w, gb, rmb, mbf, order


def remove_watch(index_or_key, watch_id=None, path=None):
    """Remove a watch entry by integer index (optionally verified by watch_id) or (share, out) dict/tuple key."""
    if isinstance(index_or_key, bool) or index_or_key is None:
        raise ValueError("invalid_watch_index")
    with watch_lock():
        items = _load_watchlist(path)
        if isinstance(index_or_key, int):
            if not 0 <= index_or_key < len(items) or (watch_id is not None and _watch_id(items[index_or_key]) != watch_id):
                raise ValueError("invalid_watch_index")
            items.pop(index_or_key)
        elif isinstance(index_or_key, dict):
            if not isinstance(index_or_key.get("share"), str) or not index_or_key.get("out"):
                raise ValueError("invalid_watch_index")
            _, _, share_str = _validate_share(index_or_key["share"])
            target_key = task_key({"share": share_str, "out": str(index_or_key["out"])})
            new_items = [x for x in items if task_key(x) != target_key]
            if len(new_items) == len(items):
                raise ValueError("invalid_watch_index")
            items = new_items
        elif isinstance(index_or_key, (tuple, list)) and len(index_or_key) == 2:
            raw_share, raw_out = index_or_key
            if not isinstance(raw_share, str) or not raw_out:
                raise ValueError("invalid_watch_index")
            _, _, share_str = _validate_share(raw_share)
            target_key = task_key({"share": share_str, "out": str(raw_out)})
            new_items = [x for x in items if task_key(x) != target_key]
            if len(new_items) == len(items):
                raise ValueError("invalid_watch_index")
            items = new_items
        else:
            raise ValueError("invalid_watch_index")
        _save_watchlist(items, path)
        return len(items)


def add_watch(
    raw_share: str,
    out_dir: Path,
    workers: int = DEFAULT_TASK_CONFIG["workers"],
    max_batch_gb: float = DEFAULT_TASK_CONFIG["max_batch_gb"],
    reserve_mb: int = DEFAULT_TASK_CONFIG["reserve_mb"],
    max_batch_files: int = DEFAULT_TASK_CONFIG["max_batch_files"],
    order: str = DEFAULT_TASK_CONFIG["order"],
    interval_seconds: int = DEFAULT_INTERVAL_SECONDS,
    pass_code: str = "",
    client_factory=PikPakShareClient,
    path: Path | None = None,
) -> dict:
    share_id, parent, share_str = _validate_share(raw_share)
    w, gb, rmb, mbf, ord_val = _validate_watch_limits(workers, max_batch_gb, reserve_mb, max_batch_files, order)
    out_abs = str(Path(out_dir).absolute())
    pc = str(pass_code or "").strip()
    client = client_factory()
    try:
        root, files = scan_share_with_hash(client, share_id, pass_code=pc, start_parent_id=parent)
    finally:
        if hasattr(client, "close"):
            client.close()
    seen = sorted({_hash_key(f) for f in files})
    previous = read_json(TASK) if TASK.exists() else {}
    auth_path = str(Path(previous["auth"]).absolute()) if previous.get("auth") else str((HOME / "auth.json").absolute())
    label = safe_win_name(root.get("title") or "")
    now_ts = time.time()
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    entry = {
        "share": share_str,
        "out": out_abs,
        "auth": auth_path,
        "pass_code": pc,
        "workers": w,
        "max_batch_gb": gb,
        "reserve_mb": rmb,
        "max_batch_files": mbf,
        "order": ord_val,
        "interval_seconds": max(300, int(interval_seconds)),
        "seen_hashes": seen,
        "added_at": now_str,
        "last_checked_at": now_str,
        "last_checked_ts": now_ts,
        "last_status": "baseline",
    }
    if label and label != "unnamed":
        entry["label"] = label
    with watch_lock():
        items = _load_watchlist(path)
        for current in items:
            if task_key(current) == task_key(entry):
                for field in ("workers", "max_batch_gb", "reserve_mb", "max_batch_files", "order", "interval_seconds"):
                    current[field] = entry[field]
                if pc:
                    current["pass_code"] = pc
                elif "pass_code" not in current:
                    current["pass_code"] = ""
                seen = current["seen_hashes"]
                break
        else:
            entry["watch_id"] = uuid.uuid4().hex
            items.append(entry)
        _save_watchlist(items, path)
    return {
        "total_watches": len(items),
        "files": len(files),
        "unique_hashes": len(seen),
        "total_bytes": sum(int(f["size"]) for f in files),
    }


def list_watches_public(path: Path | None = None) -> list[dict]:
    """Return watchlist entries for the authenticated local/tunnel web UI."""
    with watch_lock():
        items = _load_watchlist(path)
    rows = []
    for idx, entry in enumerate(items):
        rows.append({
            "index": idx,
            "watch_id": _watch_id(entry),
            "label": entry.get("label") or "",
            "unique_hashes": len(entry.get("seen_hashes") or []),
            "interval_hours": round(int(entry.get("interval_seconds") or DEFAULT_INTERVAL_SECONDS) / 3600, 2),
            "last_checked_at": entry.get("last_checked_at") or "",
            "last_status": entry.get("last_status") or "",
            "last_added_count": int(entry.get("last_added_count") or 0),
            "last_added_bytes": int(entry.get("last_added_bytes") or 0),
        })
    return rows


def _queue_updates(entry, root, files):
    history, history_hashes = load_downloaded_pair()
    seen = set(entry.get("seen_hashes") or [])
    counts = {
        str(k): int(v)
        for k, v in (entry.get("requeue_counts") or {}).items()
        if isinstance(v, (int, float)) and not isinstance(v, bool) and int(v) > 0
    }
    counts_changed = False
    new_keys: set[str] = set()
    covered_keys: set[str] = set(seen)
    new_files = []
    for item in files:
        key = _hash_key(item)
        if is_downloaded(history, item, by_hash=history_hashes):
            covered_keys.add(key)
            if counts.pop(key, None) is not None:
                counts_changed = True
            continue
        if key in seen:
            if counts.pop(key, None) is not None:
                counts_changed = True
            continue
        if key in new_keys or counts.get(key, 0) >= MAX_REQUEUE_ATTEMPTS:
            continue
        new_keys.add(key)
        covered_keys.add(key)
        new_files.append(item)
    if not new_files:
        if counts_changed:
            if counts:
                entry["requeue_counts"] = counts
            else:
                entry.pop("requeue_counts", None)
        return "no_updates", 0, 0

    share_id, parent, _ = _validate_share(entry["share"])
    out_abs = str(Path(entry["out"]).absolute())
    out_hash = hashlib.sha256(os.path.normcase(out_abs).encode("utf-8")).hexdigest()[:6]
    stamp = f"{datetime.now().strftime('%Y%m%d%H%M%S')}_{uuid.uuid4().hex[:6]}"
    target_parent = f"w_{stamp}_{out_hash}"
    share_arg = f"{share_id}/{target_parent}"
    slug = f"{share_id}.{target_parent}"
    manifest = HOME / f"manifest_{slug}.json"
    task = {
        "share": share_arg, "out": out_abs,
        "auth": entry.get("auth") or str(HOME / "auth.json"),
        "manifest": str(manifest), "subset": True,
        "status": str(HOME / f"status_{slug}.json"), "log": str(HOME / f"queue_{slug}.log"),
        "workers": int(entry.get("workers") or DEFAULT_TASK_CONFIG["workers"]),
        "max_batch_gb": float(entry.get("max_batch_gb") or DEFAULT_TASK_CONFIG["max_batch_gb"]),
        "reserve_mb": int(entry.get("reserve_mb") if entry.get("reserve_mb") is not None else DEFAULT_TASK_CONFIG["reserve_mb"]),
        "max_batch_files": int(entry.get("max_batch_files") or DEFAULT_TASK_CONFIG["max_batch_files"]),
        "order": entry.get("order") or DEFAULT_TASK_CONFIG["order"], "preempt": False,
    }
    pc = str(entry.get("pass_code") or "").strip()
    if pc:
        task["pass_code"] = pc
    label = safe_win_name(root.get("title") or entry.get("label") or "")
    if label and label != "unnamed":
        task["label"] = label
    try:
        exp_secs = int(root.get("expiration_left_seconds"))
    except (TypeError, ValueError):
        exp_secs = 0
    if exp_secs > 0:
        task["expires_at"] = int(time.time()) + exp_secs
    base_key = _base_task_key(entry)
    kept_queue = []
    for q_item in read_queue():
        if q_item.get("dead") and _is_watch_task(q_item) and _base_task_key(q_item) == base_key:
            try:
                old_manifest = read_json(Path(q_item["manifest"])) if q_item.get("manifest") else None
                old_files = old_manifest.get("files") if isinstance(old_manifest, dict) else None
                old_keys = (
                    {_hash_key(f) for f in old_files if isinstance(f, dict) and (file_hash(f) or f.get("id"))}
                    if isinstance(old_files, list) and old_files
                    else set()
                )
            except (OSError, ValueError):
                old_keys = set()
            if old_keys and old_keys <= covered_keys:
                continue
        kept_queue.append(q_item)
    atomic_json(manifest, {"share_id": share_id, "parent_id": target_parent, "subset": True, "files": new_files})
    write_queue([*kept_queue, task])
    for key in new_keys:
        counts[key] = counts.get(key, 0) + 1
    entry["requeue_counts"] = counts
    return "enqueued", len(new_files), sum(f["size"] for f in new_files)


def check_watches(
    client_factory=PikPakShareClient,
    path: Path | None = None,
    log_path: Path | None = None,
    only_due: bool = False,
) -> list[dict]:
    now = time.time()
    with watch_lock():
        watchlist = _load_watchlist(path)
    due = [(idx, entry) for idx, entry in enumerate(watchlist)
           if not only_due or now - float(entry.get("last_checked_ts") or 0)
           >= max(300, int(entry.get("interval_seconds") or DEFAULT_INTERVAL_SECONDS))]
    if not due:
        return []
    logger = Logger(watch_log_path() if log_path is None else Path(log_path))
    results = []
    try:
        for idx, entry in due:
            added = size = 0
            try:
                share_id, parent, _ = _validate_share(entry["share"])
                key = _base_task_key(entry)
                pc = str(entry.get("pass_code") or "").strip()
                status = "busy_skip"
                if not _is_task_busy(key):
                    client = client_factory()
                    try:
                        root, files = scan_share_with_hash(client, share_id, pass_code=pc, start_parent_id=parent)
                    finally:
                        if hasattr(client, "close"):
                            client.close()
                    status = "scanned"
            except Exception as exc:
                status = "error:" + safe_err_label(exc)

            # Other clients may have removed, edited or checked this watch during the scan.
            try:
                with watch_lock():
                    with queue_lock():
                        current = _load_watchlist(path)
                        if entry not in current:
                            status = "changed_skip"
                        else:
                            target = current[current.index(entry)]
                            if status == "scanned":
                                if _is_task_busy(key):
                                    status = "busy_skip"
                                else:
                                    status, added, size = _queue_updates(target, root, files)
                            upd = {
                                "last_checked_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                                "last_status": status,
                                "last_added_count": added,
                                "last_added_bytes": size,
                            }
                            if status != "busy_skip":
                                upd["last_checked_ts"] = time.time()
                            target.update(upd)
                            _save_watchlist(current, path)
            except Exception as exc:
                status = "error:" + safe_err_label(exc)
            logger.log(f"WATCH[{idx}] | {status} | added={added} size={fmt_size(size)}")
            results.append({"index": idx, "status": status, "added": added, "bytes": size})
    finally:
        logger.close()
    return results


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m pikpak.watch", allow_abbrev=False, description="Incremental share watcher")
    sub = parser.add_subparsers(dest="command", required=True)
    p_add = sub.add_parser("add", allow_abbrev=False, help="Baseline a share and add it to watchlist")
    p_add.add_argument("share", help="PikPak share URL or share_id[/parent_id]")
    p_add.add_argument("--out", type=Path, required=True, help="Local output directory for new files")
    p_add.add_argument("--workers", type=int, default=DEFAULT_TASK_CONFIG["workers"], help="Concurrent workers (1-8, default: 3)")
    p_add.add_argument("--max-batch-gb", type=float, default=DEFAULT_TASK_CONFIG["max_batch_gb"], help="Max cloud batch size in GB (default: 5.0)")
    p_add.add_argument("--reserve-mb", type=int, default=DEFAULT_TASK_CONFIG["reserve_mb"], help="Reserved cloud quota in MB (default: 350)")
    p_add.add_argument("--max-batch-files", type=int, default=DEFAULT_TASK_CONFIG["max_batch_files"], help="Max files per batch (default: 20)")
    p_add.add_argument("--order", choices=VALID_ORDERS, default=DEFAULT_TASK_CONFIG["order"], help="Batch packing order (default: smallest)")
    p_add.add_argument("--interval-hours", type=float, default=6.0, help="Auto-check interval in hours (default: 6.0)")
    p_add.add_argument("--pass-code", default="", help="Optional share extraction pass code")
    sub.add_parser("check", allow_abbrev=False, help="Check all watched shares for new files and enqueue updates")
    sub.add_parser("list", allow_abbrev=False, help="List configured watches")
    p_rm = sub.add_parser("remove", allow_abbrev=False, help="Remove a watch by list index")
    p_rm.add_argument("index", type=int, help="0-based watch index from `list`")
    args = parser.parse_args(argv)

    if args.command == "add":
        info = add_watch(
            args.share,
            args.out,
            workers=args.workers,
            max_batch_gb=args.max_batch_gb,
            reserve_mb=args.reserve_mb,
            max_batch_files=args.max_batch_files,
            order=args.order,
            interval_seconds=int(round(args.interval_hours * 3600)),
            pass_code=args.pass_code,
        )
        print(
            f"Watch added | total={info['total_watches']} files={info['files']} "
            f"unique_hashes={info['unique_hashes']} size={fmt_size(info['total_bytes'])}"
        )
        return 0
    if args.command == "check":
        res = check_watches()
        if not res:
            print("WATCH | empty")
            return 0
        for row in res:
            extra = f" added={row['added']} size={fmt_size(row['bytes'])}" if row["added"] else ""
            print(f"WATCH[{row['index']}] | {row['status']}{extra}")
        return 0
    if args.command == "list":
        with watch_lock():
            items = _load_watchlist()
        if not items:
            print("WATCH | empty")
            return 0
        for idx, entry in enumerate(items):
            print(
                f"WATCH[{idx}] | hashes={len(entry.get('seen_hashes') or [])} "
                f"| last_checked={entry.get('last_checked_at', '')} "
                f"| last_status={entry.get('last_status', '')}"
            )
        return 0
    if args.command == "remove":
        try:
            remaining = remove_watch(args.index)
        except ValueError:
            print("Invalid watch index.")
            return 2
        print(f"Watch removed | remaining={remaining}")
        return 0
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
