"""Reconcile local files, restore to the personal drive and download in batches."""

import hashlib
import re
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from pathlib import Path

import requests

from .client import USER_AGENT, safe_win_name, walk_share_with_ancestors
from .runtime import (StageHTTPError, anon_tag, atomic_json, file_hash, fmt_size, is_downloaded,
                      load_downloaded_pair, load_power_policy, mark_daily_limit_hit, read_json,
                      record_daily_bytes, record_downloaded, safe_err_label, set_prevent_sleep)

COOLDOWN_SCHEDULE = (300, 900, 1800, 3600)
DAILY_LIMIT_COOLDOWN = 3600
CLEAN_POLL_DELAYS = (2, 2, 4, 6, 8, 12, 16, 20, 25, 25)
DEFINITE_RESTORE_ERRORS = frozenset({
    "daily_download_size_exceeded",
    "share_unavailable",
    "file_not_found",
    "file_space_not_enough",
})
MULTI_RANGE_MIN_BYTES = 64 * 1024**2
MULTI_RANGE_MIN_SEG_BYTES = 32 * 1024**2
MULTI_RANGE_MAX_SEGMENTS = 3


class _RangeUnsupported(Exception):
    pass


def _get_dl_session() -> requests.Session:
    return requests.Session()


@contextmanager
def _dl_session():
    sess = _get_dl_session()
    try:
        yield sess
    finally:
        if isinstance(sess, requests.Session):
            try:
                sess.close()
            except Exception:
                pass


class _RetryableFailure:
    def __bool__(self):
        return False


RETRYABLE_FAILURE = _RetryableFailure()
DAILY_LIMIT_HIT = _RetryableFailure()
YIELDED = object()


def is_daily_limit(exc) -> bool:
    return isinstance(exc, StageHTTPError) and exc.error == "daily_download_size_exceeded"


def safe_dest_path(out_dir: Path, rel_parts: list[str], fid: str) -> Path:
    if not rel_parts or any(safe_win_name(p) != p for p in rel_parts):
        raise ValueError("invalid_path")
    dest = out_dir.joinpath(*rel_parts)
    if len(str(dest)) > 235:
        h = hashlib.sha256(fid.encode("utf-8")).hexdigest()[:6]
        ext = dest.suffix
        max_stem = max(12, 235 - len(str(dest.parent)) - len(ext) - 10)
        dest = dest.with_name(f"{dest.stem[:max_stem]}_{h}{ext}")
    if not dest.resolve().is_relative_to(out_dir.resolve()) or dest.is_symlink():
        raise ValueError("outside_output")
    return dest


def pack_batch(pending: list[dict], budget_bytes: int, max_items: int) -> list[dict]:
    batch: list[dict] = []
    used = 0
    seen_names: set[str] = set()
    seen_hashes: set[tuple[str, int]] = set()
    for it in pending:
        if len(batch) >= max_items:
            break
        sz = int(it["size"])
        nm = it["name"]
        h = file_hash(it)
        hk = (h, sz) if h else None
        if nm in seen_names or (hk is not None and hk in seen_hashes):
            continue
        if used + sz <= budget_bytes:
            batch.append(it)
            used += sz
            seen_names.add(nm)
            if hk is not None:
                seen_hashes.add(hk)
    return batch


def batch_budget(limit, usage, reserve_mb, max_batch_gb):
    return max(0, min(limit - usage - reserve_mb * 1024**2, int(max_batch_gb * 1024**3)))


def load_manifest(client, share_id, parent, password, path, rescan, *, require_manifest=False, require_subset=False):
    if path.exists():
        cache = read_json(path)
        cached_parent = cache.get("parent_id", "")
        parent_ok = cached_parent == parent or (
            bool(cache.get("subset")) and not parent and isinstance(cached_parent, str) and cached_parent.startswith("w_")
        )
        if cache["share_id"] != share_id or not parent_ok:
            raise ValueError("manifest_mismatch")
        if (rescan and cache.get("subset")) or (require_subset and not cache.get("subset")):
            raise ValueError("subset_manifest_protected")
        if not rescan:
            return None, cache["files"]
    if require_manifest or require_subset:
        raise FileNotFoundError("missing_manifest")
    token, files, _ = walk_share_with_ancestors(client, share_id, password, parent)
    atomic_json(path, {"share_id": share_id, "parent_id": parent, "files": files})
    return token, files


def _is_subset_manifest(path: Path) -> bool:
    try:
        return bool(path.is_file() and read_json(path).get("subset"))
    except (OSError, ValueError):
        return False


def _cleanup_all_seg_files(part: Path, total: int):
    if total < MULTI_RANGE_MIN_BYTES:
        return
    meta, _, segments = _segment_paths(part)
    if meta.is_symlink() or not meta.is_file() or meta.stat().st_nlink > 1:
        return
    try:
        data = read_json(meta)
    except (OSError, ValueError):
        return
    ranges = data.get("ranges") if isinstance(data, dict) else None
    if not isinstance(ranges, list) or not 2 <= len(ranges) <= MULTI_RANGE_MAX_SEGMENTS:
        return
    expected = [list(pair) for pair in plan_segments(total, len(ranges))]
    if data != {"size": total, "ranges": expected}:
        return
    for path, (start, end) in zip(segments, ranges):
        if path.is_symlink() or (path.exists() and (
            not path.is_file() or path.stat().st_nlink > 1 or path.stat().st_size > end - start + 1
        )):
            return
    _cleanup_seg_files(part, meta, len(ranges))


def _segment_paths(part):
    meta = part.with_name(part.name + ".seg.json")
    return meta, meta.with_name(meta.name + ".tmp"), [
        part.with_name(f"{part.name}.seg{i}") for i in range(MULTI_RANGE_MAX_SEGMENTS)
    ]


def local_state(out, files):
    pending, used, done_bytes = [], set(), 0
    paths = []
    for item in files:
        dest = safe_dest_path(out, item["rel_parts"], item["id"])
        part = dest.with_name(dest.name + ".part")
        size = item["size"]
        reserved = [dest, part]
        if size >= MULTI_RANGE_MIN_BYTES:
            meta, tmp, segments = _segment_paths(part)
            reserved.extend([meta, tmp, *segments])
        if size < 0 or not used.isdisjoint(reserved) or part.is_symlink():
            raise ValueError("conflicting_destination")
        if part.exists() and (not part.is_file() or part.stat().st_nlink > 1):
            raise ValueError("part_conflict")
        used.update(reserved)
        paths.append((item, dest, part))
    for item, dest, part in paths:
        size = item["size"]
        if dest.exists():
            if not dest.is_file() or dest.stat().st_size != size:
                raise FileExistsError("size_conflict")
            _cleanup_all_seg_files(part, size)
            done_bytes += size
        elif part.exists() and part.stat().st_size == size:
            part.rename(dest)
            _cleanup_all_seg_files(part, size)
            done_bytes += size
        else:
            if part.exists() and part.stat().st_size > size:
                raise ValueError("part_conflict")
            pending.append(item)
    return done_bytes, pending


@contextmanager
def _received_bytes():
    """Flush each stream periodically and on exit, including aborted attempts."""
    pending = 0

    def count(size):
        nonlocal pending
        pending += size
        if pending >= 16 * 1024**2:
            record_daily_bytes(pending)
            pending = 0

    try:
        yield count
    finally:
        if pending:
            record_daily_bytes(pending)


def fetch_range(url, part, total, board, tag, session=None):
    offset = part.stat().st_size if part.exists() else 0
    headers = {"User-Agent": USER_AGENT, "Referer": "https://mypikpak.com/", "Accept-Encoding": "identity"}
    if offset:
        headers["Range"] = f"bytes={offset}-"
    opener = session.get if session is not None else requests.get
    with opener(url, headers=headers, stream=True, timeout=(20, 60)) as response:
        if isinstance(response.status_code, int) and response.status_code >= 400:
            raise StageHTTPError("direct_download", response)
        response.raise_for_status()
        if response.status_code == 206:
            match = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", response.headers.get("Content-Range", ""))
            if not match or tuple(map(int, match.groups())) != (offset, total - 1, total):
                raise ValueError("wrong_range")
        elif offset or response.status_code != 200:
            raise ValueError("range_ignored")
        written = offset
        start = time.monotonic()
        last = start - 2
        with part.open("ab" if part.exists() else "xb") as stream, _received_bytes() as received:
            for chunk in response.iter_content(1024 * 1024):
                received(len(chunk))
                written += len(chunk)
                if written > total:
                    raise ValueError("size_overflow")
                stream.write(chunk)
                now = time.monotonic()
                if now - last >= 2:
                    board.set_active(tag, written, total, (written - offset) / max(now - start, 0.1))
                    last = now
    if part.stat().st_size != total:
        raise RuntimeError("truncated")


def plan_segments(total: int, max_segments: int = MULTI_RANGE_MAX_SEGMENTS) -> list[tuple[int, int]]:
    count = min(max_segments, max(1, total // MULTI_RANGE_MIN_SEG_BYTES))
    if count <= 1 or total < MULTI_RANGE_MIN_BYTES:
        return [(0, total - 1)]
    base, rem = divmod(total, count)
    ranges: list[tuple[int, int]] = []
    pos = 0
    for i in range(count):
        seg_len = base + (1 if i < rem else 0)
        ranges.append((pos, pos + seg_len - 1))
        pos += seg_len
    return ranges


def _cleanup_seg_files(part: Path, meta_path: Path, count: int):
    for i in range(count):
        part.with_name(f"{part.name}.seg{i}").unlink(missing_ok=True)
    meta_path.unlink(missing_ok=True)


def fetch_segmented(url, part: Path, total: int, segments: int, board, tag: str):
    ranges = plan_segments(total, segments)
    if len(ranges) <= 1:
        raise _RangeUnsupported
    meta_path, tmp, seg_paths = _segment_paths(part)
    for path in [part, meta_path, tmp, *seg_paths]:
        if path.is_symlink() or (path.exists() and (not path.is_file() or path.stat().st_nlink > 1)):
            raise ValueError("part_conflict")
    expected_meta = {"size": total, "ranges": [[s, e] for s, e in ranges]}
    if meta_path.is_file():
        try:
            existing_meta = read_json(meta_path)
        except (OSError, ValueError):
            raise ValueError("part_conflict") from None
        if existing_meta != expected_meta:
            # A resumed batch may use a different worker count. Keep the original boundaries.
            count = len(existing_meta.get("ranges") or []) if isinstance(existing_meta, dict) else 0
            if not 2 <= count <= MULTI_RANGE_MAX_SEGMENTS:
                raise ValueError("part_conflict")
            ranges = plan_segments(total, count)
            if existing_meta != {"size": total, "ranges": [[s, e] for s, e in ranges]}:
                raise ValueError("part_conflict")
    else:
        if tmp.exists() or any(sp.exists() for sp in seg_paths):
            raise ValueError("part_conflict")
        atomic_json(meta_path, expected_meta)

    seg_paths = seg_paths[:len(ranges)]
    written_map = []
    for sp, (s, e) in zip(seg_paths, ranges):
        seg_total = e - s + 1
        sz = sp.stat().st_size if sp.exists() else 0
        if sz > seg_total:
            raise ValueError("part_conflict")
        written_map.append(sz)
    initial_total = sum(written_map)
    start_all = time.monotonic()
    last_report = [start_all - 2]
    lock = threading.Lock()
    abort = threading.Event()

    def pull_seg(idx: int):
        s, e = ranges[idx]
        sp = seg_paths[idx]
        seg_total = e - s + 1
        offset = written_map[idx]
        if offset >= seg_total:
            return
        headers = {
            "User-Agent": USER_AGENT,
            "Referer": "https://mypikpak.com/",
            "Accept-Encoding": "identity",
            "Range": f"bytes={s + offset}-{e}",
        }
        with _dl_session() as sess:
            with sess.get(url, headers=headers, stream=True, timeout=(20, 60)) as response:
                if isinstance(response.status_code, int) and response.status_code >= 400:
                    raise StageHTTPError("direct_download", response)
                response.raise_for_status()
                if response.status_code == 206:
                    match = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", response.headers.get("Content-Range", ""))
                    if not match or tuple(map(int, match.groups())) != (s + offset, e, total):
                        raise _RangeUnsupported
                else:
                    raise _RangeUnsupported
                cur = offset
                with sp.open("ab" if sp.exists() else "xb") as stream, _received_bytes() as received:
                    for chunk in response.iter_content(1024 * 1024):
                        received(len(chunk))
                        if abort.is_set():
                            return
                        cur += len(chunk)
                        if cur > seg_total:
                            raise ValueError("size_overflow")
                        stream.write(chunk)
                        with lock:
                            written_map[idx] = cur
                            now = time.monotonic()
                            if now - last_report[0] >= 2:
                                done_now = sum(written_map)
                                board.set_active(
                                    tag, done_now, total,
                                    (done_now - initial_total) / max(now - start_all, 0.1),
                                )
                                last_report[0] = now
        if sp.stat().st_size != seg_total:
            raise RuntimeError("truncated")

    try:
        with ThreadPoolExecutor(max_workers=len(ranges)) as pool:
            futs = [pool.submit(pull_seg, i) for i in range(len(ranges))]
            first_exc = None
            for fut in as_completed(futs):
                try:
                    fut.result()
                except Exception as exc:
                    if first_exc is None:
                        first_exc = exc
                        abort.set()
            if first_exc is not None:
                raise first_exc
    except _RangeUnsupported:
        _cleanup_seg_files(part, meta_path, len(ranges))
        raise

    if any(not sp.exists() or sp.stat().st_size != (e - s + 1) for sp, (s, e) in zip(seg_paths, ranges)):
        raise RuntimeError("truncated")
    with part.open("wb") as out_stream:
        for sp in seg_paths:
            with sp.open("rb") as src:
                while True:
                    buf = src.read(4 * 1024 * 1024)
                    if not buf:
                        break
                    out_stream.write(buf)
    if part.stat().st_size != total:
        raise RuntimeError("truncated")
    _cleanup_seg_files(part, meta_path, len(ranges))


def retryable(exc):
    if isinstance(exc, StageHTTPError) and exc.response is not None:
        if exc.stage == "auth_refresh" and exc.response.status_code == 400 and exc.error in (
            "invalid_grant", "invalid_request", "invalid_token"
        ):
            return False
    if isinstance(exc, requests.HTTPError):
        return exc.response is not None and exc.response.status_code in (
            400, 401, 403, 408, 410, 429, 500, 502, 503, 504)
    if isinstance(exc, (requests.Timeout, requests.ConnectionError, requests.exceptions.ChunkedEncodingError)):
        return True
    if isinstance(exc, OSError):
        return getattr(exc, "winerror", None) in (32, 33)
    return isinstance(exc, RuntimeError) and str(exc) == "truncated"


def download(drive, cloud_id, item, out, board, logger, segments: int = 1):
    tag = anon_tag(item["id"])
    dest = safe_dest_path(out, item["rel_parts"], item["id"])
    part = dest.with_name(dest.name + ".part")
    size = item["size"]
    ok = False
    last_retryable = False
    use_segments = segments if (segments > 1 and size >= MULTI_RANGE_MIN_BYTES and not part.exists()) else 1
    try:
        for attempt in range(1, 9):
            try:
                dest.parent.mkdir(parents=True, exist_ok=True)
                if not part.exists() or part.stat().st_size != size:
                    url = drive.get_file(cloud_id)["web_content_link"]
                    if use_segments > 1:
                        try:
                            fetch_segmented(url, part, size, use_segments, board, tag)
                        except _RangeUnsupported:
                            use_segments = 1
                            with _dl_session() as sess:
                                fetch_range(url, part, size, board, tag, session=sess)
                    else:
                        with _dl_session() as sess:
                            fetch_range(url, part, size, board, tag, session=sess)
                if dest.exists():
                    raise FileExistsError
                part.rename(dest)
                _cleanup_all_seg_files(part, size)
                ok = dest.stat().st_size == size
                return ok
            except Exception as exc:
                logger.log(f"{tag} | attempt={attempt} | {safe_err_label(exc)}")
                if is_daily_limit(exc):
                    return DAILY_LIMIT_HIT
                last_retryable = retryable(exc)
                if not last_retryable or attempt == 8:
                    break
                board.clear_active(tag)
                time.sleep(min(2 ** attempt, 30))
        return RETRYABLE_FAILURE if last_retryable else False
    finally:
        board.clear_active(tag, size if ok else 0, int(ok))


def _matches_file(remote, item):
    return (remote.get("kind") == "drive#file" and int(remote["size"]) == item["size"]
            and (not file_hash(remote) or not file_hash(item) or file_hash(remote) == file_hash(item)))


def restore_batch(drive, share_id, token, batch, ledger):
    if ledger.restoring_share_ids or any(f["id"] in ledger.cloud_items for f in batch):
        raise RuntimeError("restore_uncertain")
    groups = defaultdict(list)
    for item in batch:
        groups[tuple(item["ancestor_ids"])].append(item)

    # The service chooses a root folder. Snapshot its possible existing children before restore.
    root = drive.list_files()
    folders = {f["id"] for f in root if f.get("kind") == "drive#folder"}
    existing = {f["id"] for f in root}
    existing.update(row["drive_file_id"] for row in ledger.cloud_items.values())
    existing.update(f["id"] for folder in folders for f in drive.list_files(folder))
    for ancestors, items in groups.items():
        ledger.restore_folder_id = ""
        ledger.restoring_share_ids = [f["id"] for f in items]
        ledger.save()
        try:
            result = drive.restore_share(share_id, token, ledger.restoring_share_ids, list(ancestors))
            folder = result["file_id"]
        except StageHTTPError as exc:
            if exc.error in DEFINITE_RESTORE_ERRORS:
                ledger.restoring_share_ids = []
                ledger.save()
                raise
            raise RuntimeError("restore_uncertain") from None
        except Exception:
            raise RuntimeError("restore_uncertain") from None
        if not isinstance(folder, str) or not folder:
            raise RuntimeError("restore_uncertain")
        ledger.restore_folder_id = folder
        ledger.save()
        if folder not in folders and not any(f["id"] == folder and f.get("kind") == "drive#folder"
                                             for f in drive.list_files()):
            raise RuntimeError("unknown_folder")
        for attempt in range(30):
            try:
                remote_files = drive.list_files(folder)
            except StageHTTPError as exc:
                if (exc.response is not None and exc.response.status_code == 404
                        and exc.error == "file_not_found" and attempt < 29):
                    time.sleep(2)
                    continue
                raise
            candidates = defaultdict(list)
            for f in remote_files:
                if f.get("kind") == "drive#file" and f["id"] not in existing:
                    candidates[f["name"], int(f["size"])].append(f)
            matches = {}
            for item in items:
                copies = candidates[item["name"], item["size"]]
                if len(copies) == 1 and _matches_file(copies[0], item):
                    matches[item["id"]] = copies[0]["id"]
            if len(matches) == len(items):
                break
            if attempt < 29:
                time.sleep(2)
        if len(set(matches.values())) != len(matches):
            raise RuntimeError("ledger_conflict")
        for item in items:
            fid = item["id"]
            if fid in matches:
                ledger.cloud_items[fid] = dict(drive_file_id=matches[fid], size=item["size"],
                                               restore_folder_id=folder)
                existing.add(matches[fid])
                ledger.restoring_share_ids.remove(fid)
        ledger.save()
        if ledger.restoring_share_ids:
            break


def quota_snapshot(drive, board):
    limit, usage, trash = drive.get_quota()
    board.update(quota={"limit": fmt_size(limit), "usage": fmt_size(usage),
                        "trash": fmt_size(trash), "free": fmt_size(max(0, limit - usage))})
    return limit, usage, trash


def cloud_snapshot(drive, row, item, snapshots):
    folder = row["restore_folder_id"]
    if not folder:
        raise RuntimeError("ledger_conflict")
    if folder not in snapshots:
        snapshots[folder] = drive.list_files(folder)
    files = snapshots[folder]
    for remote in files:
        if remote["id"] == row["drive_file_id"]:
            if not _matches_file(remote, item):
                raise RuntimeError("ledger_conflict")
            return True, files
    return False, files


def confirmed_missing(drive, cloud_id):
    try:
        drive.get_file(cloud_id)
    except StageHTTPError as exc:
        if (exc.stage == "drive_api" and exc.error == "file_not_found"
                and exc.response is not None and exc.response.status_code == 404):
            return True
        raise
    return False


def clean_verified_batch(drive, ledger, items, out, board, logger):
    if not items:
        return
    # Group lookups by restore folder so a burst of small files only snapshots & deletes once.
    folder_files: dict[str, list] = {}
    targets = []
    for item in items:
        fid = item["id"]
        row = ledger.cloud_items[fid]
        folder = row["restore_folder_id"]
        if not folder:
            raise RuntimeError("ledger_conflict")
        if folder not in folder_files:
            folder_files[folder] = drive.list_files(folder)
        present = False
        for remote in folder_files[folder]:
            if remote["id"] == row["drive_file_id"]:
                if item["size"] != row["size"] or not _matches_file(remote, item):
                    raise RuntimeError("ledger_conflict")
                present = True
                break
        targets.append((item, fid, row, row["drive_file_id"], folder, present))

    need_register = [(item, fid, row, cid, folder, present) for item, fid, row, cid, folder, present in targets
                     if cid not in ledger.pending_delete_ids]
    if need_register:
        for _, _, _, _, _, present in need_register:
            if not present:
                raise RuntimeError("ledger_conflict")
        _, fresh_usage, _ = quota_snapshot(drive, board)
        quota_target = max(0, fresh_usage - sum(row["size"] for _, _, row, _, _, _ in need_register))
        for _, _, row, cid, _, _ in need_register:
            row["quota_target"] = quota_target
            ledger.pending_delete_ids.append(cid)
        ledger.save()

    board.update(state="cleaning", pending_delete=len(ledger.pending_delete_ids))
    to_delete = []
    for item, fid, row, cid, _, present in targets:
        if present:
            dest = safe_dest_path(out, item["rel_parts"], fid)
            if not dest.is_file() or dest.stat().st_size != row["size"] or item["size"] != row["size"]:
                raise RuntimeError("ledger_conflict")
            to_delete.append(cid)
    if to_delete:
        try:
            drive.batch_delete(to_delete)
        except requests.RequestException as exc:
            for _, fid, _, cid, _, present in targets:
                if present:
                    logger.log(f"{anon_tag(fid)} | DELETE_UNCONFIRMED | {safe_err_label(exc)}")
            raise RuntimeError("cleanup_pending") from None

    batch_quota_target = min(row["quota_target"] for _, _, row, _, _, _ in targets)
    remaining_folders = sorted({folder for _, _, _, _, folder, _ in targets})
    for attempt in range(len(CLEAN_POLL_DELAYS) + 1):
        snap_by_folder = {folder: drive.list_files(folder) for folder in remaining_folders}
        all_absent = True
        for _, _, row, cid, folder, _ in targets:
            for remote in snap_by_folder[folder]:
                if remote["id"] == cid:
                    if remote.get("kind") != "drive#file" or int(remote["size"]) != row["size"]:
                        raise RuntimeError("ledger_conflict")
                    all_absent = False
                    break
        if all_absent:
            _, usage, trash = quota_snapshot(drive, board)
            exact_usage = usage <= batch_quota_target
            if not exact_usage:
                all_files = [f for files in snap_by_folder.values() for f in files]
                exact_usage = (
                    all(f.get("kind") == "drive#file" for f in all_files)
                    and len({f["id"] for f in all_files}) == len(all_files)
                    and (len(snap_by_folder) == 1 and usage == trash + sum(int(f["size"]) for f in all_files))
                    and all(confirmed_missing(drive, cid) for _, _, _, cid, _, _ in targets)
                )
            if exact_usage:
                for _, fid, _, _, _, _ in targets:
                    cloud_id = ledger.cloud_items.pop(fid)["drive_file_id"]
                    if cloud_id in ledger.pending_delete_ids:
                        ledger.pending_delete_ids.remove(cloud_id)
                ledger.save()
                board.update(pending_delete=len(ledger.pending_delete_ids))
                for _, fid, _, _, _, _ in targets:
                    logger.log(f"{anon_tag(fid)} | CLEANED")
                return
        if attempt < len(CLEAN_POLL_DELAYS):
            board.update(state="cleaning")
            time.sleep(CLEAN_POLL_DELAYS[attempt])
    raise RuntimeError("cleanup_pending")


def clean_verified(drive, ledger, item, out, board, logger):
    clean_verified_batch(drive, ledger, [item], out, board, logger)


def reconcile(drive, ledger, files, pending, out, board, logger):
    items = {f["id"]: f for f in files}
    incomplete = {f["id"] for f in pending}
    replay = []
    foreign_count = 0
    for fid, row in ledger.cloud_items.items():
        if fid not in items:
            foreign_count += 1
            continue
        if items[fid]["size"] != row["size"]:
            raise RuntimeError("ledger_conflict")
        if row["drive_file_id"] in ledger.pending_delete_ids:
            if fid in incomplete:
                raise RuntimeError("ledger_conflict")
            replay.append(items[fid])
    if replay:
        clean_verified_batch(drive, ledger, replay, out, board, logger)
    snapshots = {}
    for fid, row in list(ledger.cloud_items.items()):
        if fid not in items:
            continue
        if fid not in incomplete:
            clean_verified(drive, ledger, items[fid], out, board, logger)
            snapshots.pop(row["restore_folder_id"], None)
            continue
        present, _ = cloud_snapshot(drive, row, items[fid], snapshots)
        if not present:
            # A missing listing alone can be caused by eventual consistency or a move.
            if not confirmed_missing(drive, row["drive_file_id"]):
                raise RuntimeError("ledger_conflict")
            ledger.forget(fid)
    board.update(foreign_cloud_items=foreign_count)


def cooldown_sleep(seconds: int, board, logger, state: str = "cooling_down", event: str = ""):
    tag = "DAILY_LIMIT_WAIT" if state == "daily_limit_wait" else "COOLDOWN"
    logger.log(f"{tag} | wait={seconds}s")
    extra = {"next_probe_at": int(time.time() + max(0, seconds))} if state == "daily_limit_wait" else {}
    board.update(state=state, last_event=event or f"cooldown_{seconds}s", **extra)
    allow_sleep = state == "daily_limit_wait" and bool(load_power_policy().get("sleep_on_daily_limit"))
    if allow_sleep:
        set_prevent_sleep(False)
    try:
        remaining = seconds
        while remaining > 0:
            step = min(30, remaining)
            time.sleep(step)
            remaining -= step
            if remaining > 0:
                board.update(state=state)
    finally:
        if allow_sleep:
            set_prevent_sleep(True)


def run_batches(args, drive, share, share_id, parent, board, logger, ledger, should_yield=None):
    token, files = load_manifest(share, share_id, parent, args.pass_code, args.manifest, args.rescan,
                                 require_manifest=getattr(args, "require_manifest", False),
                                 require_subset=getattr(args, "require_subset", False))
    if not files or len({item["id"] for item in files}) != len(files):
        raise ValueError("invalid_manifest")
    is_subset = bool(getattr(args, "require_subset", False)) or _is_subset_manifest(args.manifest)
    history, history_hashes = load_downloaded_pair()
    total = sum(item["size"] for item in files)
    failed = set()
    transient_counts: dict[str, int] = {}
    batch_num = reused = cooldown_step = 0
    last_history_skipped = -1
    after_daily_limit = False
    while True:
        done_bytes, pending = local_state(args.out, files)
        pending_ids = {f["id"] for f in pending}
        local_done = [f for f in files if f["id"] not in pending_ids]
        if local_done:
            if record_downloaded(local_done, share_id):
                history, history_hashes = load_downloaded_pair()
        protected = set(ledger.cloud_items) | set(ledger.restoring_share_ids)
        history_skipped = [
            f for f in pending if f["id"] not in protected and is_downloaded(history, f, by_hash=history_hashes)
        ]
        if history_skipped:
            skip_ids = {f["id"] for f in history_skipped}
            done_bytes += sum(f["size"] for f in history_skipped)
            pending = [f for f in pending if f["id"] not in skip_ids]
        if len(history_skipped) != last_history_skipped:
            last_history_skipped = len(history_skipped)
            if history_skipped:
                logger.log(f"HISTORY_SKIP | count={len(history_skipped)} bytes={fmt_size(sum(f['size'] for f in history_skipped))}")
        board.update(state="reconciling", done_files=len(files) - len(pending), total_files=len(files),
                     done_bytes=done_bytes, total_bytes=total, failed_count=len(failed))
        reconcile(drive, ledger, files, pending, args.out, board, logger)
        pending = [f for f in pending if f["id"] not in failed]
        logger.log(f"LOCAL | done={fmt_size(done_bytes)}/{fmt_size(total)} pending={len(pending)} failed={len(failed)}")
        batch = [f for f in pending if f["id"] in ledger.cloud_items]
        if not batch and ledger.restoring_share_ids:
            raise RuntimeError("restore_uncertain")
        if not pending:
            board.update(state="done_with_failures" if failed else "done")
            return int(bool(failed))
        if args.max_batches and batch_num >= args.max_batches:
            board.update(state="stopped_max_batches")
            return int(bool(failed))
        if (not batch and not ledger.pending_delete_ids and not ledger.restoring_share_ids
                and should_yield and should_yield()):
            board.update(state="yielded", last_event="preempted_by_queue")
            logger.log("QUEUE_YIELD | drained=0 pending_delete=0")
            return YIELDED
        if batch:
            batch = batch[:1] if after_daily_limit else batch[:args.max_batch_files]
            reused += len(batch)
            board.update(reused=reused)
            logger.log(f"REUSE | count={len(batch)}")
        else:
            limit, usage, _ = quota_snapshot(drive, board)
            budget = batch_budget(limit, usage, args.reserve_mb, args.max_batch_gb)
            logger.log(f"QUOTA | budget={fmt_size(budget)}")
            if args.order != "natural":
                pending.sort(key=lambda f: f["size"], reverse=args.order == "largest")
            max_items = 1 if after_daily_limit else args.max_batch_files
            batch = pack_batch(pending, budget, max_items)
            if not batch:
                board.update(state="quota_insufficient")
                logger.log("QUOTA_INSUFFICIENT | previous or unverified items retained")
                return 2
            board.update(state="restoring")
            if token is None:
                root = share.get_share_root(share_id, pass_code=args.pass_code, parent_id="" if is_subset else parent)
                if root.get("share_status") not in (None, "", "OK"):
                    raise RuntimeError("share_unavailable")
                token = root.get("pass_code_token", "")
            restore_batch(drive, share_id, token, batch, ledger)
            token = None
        quota_snapshot(drive, board)
        batch_num += 1
        board.update(state="downloading", batch_num=batch_num, batch_files=len(batch),
                     batch_size_human=fmt_size(sum(f["size"] for f in batch)))
        successes = 0
        transient_failed: list[str] = []
        daily_limit_event = threading.Event()
        daily_limit_hit = False
        workers = 1 if after_daily_limit else args.workers
        batch_segments = 1 if (after_daily_limit or workers <= 1) else (
            MULTI_RANGE_MAX_SEGMENTS if len(batch) == 1 else (2 if len(batch) == 2 else 1)
        )

        def run_item(cloud_id, item):
            if daily_limit_event.is_set():
                return DAILY_LIMIT_HIT
            if batch_segments > 1 and item["size"] >= MULTI_RANGE_MIN_BYTES:
                res = download(drive, cloud_id, item, args.out, board, logger, segments=batch_segments)
            else:
                res = download(drive, cloud_id, item, args.out, board, logger)
            if res is DAILY_LIMIT_HIT:
                daily_limit_event.set()
            return res

        with ThreadPoolExecutor(max_workers=workers) as pool:
            jobs = {}
            for item in batch:
                row = ledger.cloud_items.get(item["id"])
                if row:
                    job = pool.submit(run_item, row["drive_file_id"], item)
                    jobs[job] = item
            handled: set = set()
            try:
                for job in as_completed(jobs):
                    if job in handled:
                        continue
                    ready_jobs = [job] + [j for j in jobs if j not in handled and j is not job and j.done()]
                    ready_to_clean = []
                    for cur_job in ready_jobs:
                        handled.add(cur_job)
                        if cur_job.cancelled():
                            continue
                        item = jobs[cur_job]
                        result = cur_job.result()
                        if result:
                            ready_to_clean.append(item)
                        elif result is DAILY_LIMIT_HIT:
                            daily_limit_hit = True
                            for pending_job in jobs:
                                pending_job.cancel()
                        elif result is RETRYABLE_FAILURE:
                            transient_failed.append(item["id"])
                        else:
                            failed.add(item["id"])
                            board.update(failed_count=len(failed))
                    if ready_to_clean:
                        if record_downloaded(ready_to_clean, share_id):
                            history, history_hashes = load_downloaded_pair()
                        clean_verified_batch(drive, ledger, ready_to_clean, args.out, board, logger)
                        successes += len(ready_to_clean)
                        board.update(state="downloading", next_probe_at=0)
            except BaseException:
                for pending_job in jobs:
                    pending_job.cancel()
                raise
        if ledger.restoring_share_ids:
            raise RuntimeError("restore_uncertain")
        if daily_limit_hit:
            cooldown_step = 0
            after_daily_limit = True
            mark_daily_limit_hit(DAILY_LIMIT_COOLDOWN)
            cooldown_sleep(DAILY_LIMIT_COOLDOWN, board, logger,
                           state="daily_limit_wait", event="daily_download_size_exceeded")
            continue
        after_daily_limit = False
        if successes:
            cooldown_step = 0
            if transient_failed:
                newly_failed = False
                for fid in transient_failed:
                    transient_counts[fid] = transient_counts.get(fid, 0) + 1
                    if transient_counts[fid] >= 3:
                        failed.add(fid)
                        newly_failed = True
                if newly_failed:
                    board.update(failed_count=len(failed))
            continue
        if transient_failed and cooldown_step < len(COOLDOWN_SCHEDULE):
            cooldown_sleep(COOLDOWN_SCHEDULE[cooldown_step], board, logger)
            cooldown_step += 1
            continue
        if transient_failed:
            failed.update(transient_failed)
            board.update(failed_count=len(failed))
        board.update(state="paused_errors")
        logger.log("PAUSED | no verified downloads, cloud items retained")
        return 1
