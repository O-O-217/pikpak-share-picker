"""Private runtime files, single-writer guard and anonymous progress."""

import ctypes
import hashlib
import json
import os
import re
import subprocess
import sys
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

import requests

HOME = Path(__file__).resolve().parent / "runtime"
TASK = HOME / "task.json"
QUEUE = HOME / "queue.json"
DEFAULT_TASK_CONFIG = {
    "workers": 3,
    "max_batch_gb": 5.0,
    "reserve_mb": 350,
    "max_batch_files": 20,
    "order": "smallest",
}
_DOWNLOADED_LOCK = threading.Lock()


def downloaded_path() -> Path:
    return HOME / "downloaded.json"


def daily_quota_path() -> Path:
    return HOME / "daily_quota.json"


_DAILY_QUOTA_LOCK = threading.Lock()


def load_daily_quota(path: Path | None = None, raise_on_error: bool = False) -> dict:
    target = daily_quota_path() if path is None else Path(path)
    if not target.is_file():
        return {}
    try:
        data = read_json(target)
    except (OSError, ValueError):
        if raise_on_error:
            raise
        return {}
    if not isinstance(data, dict):
        if raise_on_error:
            raise ValueError("invalid_daily_quota")
        return {}
    return dict(data)


def _daily_cap_from_state(state: dict) -> tuple[int, int]:
    samples = [int(x) for x in (state.get("samples") or []) if isinstance(x, (int, float)) and x > 0]
    if samples:
        return int(sum(samples) / len(samples)), len(samples)
    return estimate_daily_cap()


def record_daily_bytes(nbytes: int, now: float | None = None, path: Path | None = None) -> dict:
    """Add received download payload bytes, including failed and retried streams."""
    sz = max(0, int(nbytes))
    cur = time.time() if now is None else float(now)
    target = daily_quota_path() if path is None else Path(path)
    with _DAILY_QUOTA_LOCK:
        st = load_daily_quota(target, raise_on_error=True)
        samples = [int(x) for x in (st.get("samples") or []) if isinstance(x, (int, float)) and x > 0]
        cycle_started = float(st.get("cycle_started_at") or 0)
        if st.get("limit_hit") and sz > 0:
            prev_used = int(st.get("used_bytes") or 0)
            if prev_used >= 5 * 1024**3 and cycle_started > 0 and cur - cycle_started <= 86400:
                samples = [*samples[-4:], prev_used]
            st = {
                "cycle_started_at": cur,
                "used_bytes": sz,
                "limit_hit": False,
                "limit_hit_at": 0,
                "next_probe_at": 0,
                "samples": samples,
            }
        elif not st.get("limit_hit") and cycle_started > 0 and cur - cycle_started >= 86400:
            st = {
                "cycle_started_at": cur,
                "used_bytes": sz,
                "limit_hit": False,
                "limit_hit_at": 0,
                "next_probe_at": 0,
                "samples": samples,
            }
        else:
            if not st.get("cycle_started_at"):
                st["cycle_started_at"] = cur
            st["used_bytes"] = int(st.get("used_bytes") or 0) + sz
            st["limit_hit"] = bool(st.get("limit_hit"))
            st["samples"] = samples
        cap, sample_cnt = _daily_cap_from_state(st)
        st["cap_bytes"] = cap
        st["cap_samples"] = sample_cnt
        st["counting_method"] = "received"
        st["updated_at"] = cur
        atomic_json(target, st)
        return st


def mark_daily_limit_hit(wait_seconds: int = 3600, now: float | None = None, path: Path | None = None) -> dict:
    cur = time.time() if now is None else float(now)
    target = daily_quota_path() if path is None else Path(path)
    with _DAILY_QUOTA_LOCK:
        st = load_daily_quota(target, raise_on_error=True)
        if not st.get("cycle_started_at"):
            st["cycle_started_at"] = cur
        st["used_bytes"] = int(st.get("used_bytes") or 0)
        st["limit_hit"] = True
        st["limit_hit_at"] = cur
        st["next_probe_at"] = cur + max(0, int(wait_seconds))
        cap, sample_cnt = _daily_cap_from_state(st)
        st["cap_bytes"] = cap
        st["cap_samples"] = sample_cnt
        st["updated_at"] = cur
        atomic_json(target, st)
        return st


def expiry_flags(expires_at, now: float | None = None, soon_hours: float = 72) -> tuple[bool, bool]:
    """Return (expiring_soon, expired) for an epoch-seconds expiry timestamp."""
    if expires_at in (None, ""):
        return False, False
    try:
        exp_val = float(expires_at)
    except (TypeError, ValueError):
        return False, False
    if exp_val <= 0:
        return False, False
    cur = time.time() if now is None else now
    return (0 < exp_val - cur <= soon_hours * 3600), (exp_val <= cur)


def file_hash(item: dict) -> str:
    return str(item.get("hash") or "").strip().lower()


def _load_downloaded_raw(
    path: Path | None = None, raise_on_error: bool = False
) -> tuple[dict[str, dict], dict[str, dict]]:
    target = downloaded_path() if path is None else Path(path)
    if not target.is_file():
        return {}, {}
    try:
        data = read_json(target)
    except (OSError, ValueError):
        if raise_on_error:
            raise
        return {}, {}
    if not isinstance(data, dict):
        if raise_on_error:
            raise ValueError("invalid_downloaded")
        return {}, {}
    by_id = data.get("by_id")
    by_hash = data.get("by_hash")
    return (
        dict(by_id) if isinstance(by_id, dict) else {},
        dict(by_hash) if isinstance(by_hash, dict) else {},
    )


def load_downloaded_pair(path: Path | None = None) -> tuple[dict[str, dict], dict[str, dict]]:
    return _load_downloaded_raw(path)


def load_downloaded(path: Path | None = None) -> dict[str, dict]:
    by_id, _ = _load_downloaded_raw(path)
    return by_id


def load_downloaded_hashes(path: Path | None = None) -> dict[str, dict]:
    _, by_hash = _load_downloaded_raw(path)
    return by_hash


def is_downloaded(history: dict[str, dict], item: dict, by_hash: dict[str, dict] | None = None) -> bool:
    sz = int(item["size"])
    row = history.get(item.get("id"))
    if isinstance(row, dict) and type(row.get("size")) is int and row["size"] == sz:
        return True
    if by_hash:
        h = file_hash(item)
        if h:
            hrow = by_hash.get(h)
            if isinstance(hrow, dict) and type(hrow.get("size")) is int and hrow["size"] == sz:
                return True
    return False


def record_downloaded(items, share_id: str, path: Path | None = None) -> int:
    target = downloaded_path() if path is None else Path(path)
    rows = [it for it in items if isinstance(it, dict) and it.get("id") and type(it.get("size")) is int and it["size"] >= 0]
    if not rows:
        return 0
    now_iso = datetime.now().isoformat(timespec="seconds")
    with _DOWNLOADED_LOCK, downloaded_lock():
        by_id, by_hash = _load_downloaded_raw(target, raise_on_error=True)
        added = 0
        hash_changed = False
        for it in rows:
            fid = it["id"]
            sz = int(it["size"])
            existing = by_id.get(fid)
            if not (isinstance(existing, dict) and existing.get("size") == sz):
                by_id[fid] = {"size": sz, "share_id": share_id, "downloaded_at": now_iso}
                added += 1
            h = file_hash(it)
            if h:
                h_existing = by_hash.get(h)
                if not (isinstance(h_existing, dict) and h_existing.get("size") == sz):
                    by_hash[h] = {"size": sz, "share_id": share_id, "downloaded_at": now_iso}
                    hash_changed = True
        if added or hash_changed:
            atomic_json(target, {"version": 2, "by_id": by_id, "by_hash": by_hash})
        return added or int(hash_changed)


def merge_downloaded(
    by_id_in: dict | None,
    by_hash_in: dict | None,
    path: Path | None = None,
) -> dict:
    if by_id_in is None:
        by_id_in = {}
    if by_hash_in is None:
        by_hash_in = {}
    if not isinstance(by_id_in, dict) or not isinstance(by_hash_in, dict):
        raise ValueError("invalid_downloaded")
    now_iso = datetime.now().isoformat(timespec="seconds")

    def _clean_map(raw: dict, lower_key: bool) -> dict[str, dict]:
        cleaned: dict[str, dict] = {}
        for raw_k, val in raw.items():
            if not isinstance(raw_k, str):
                raise ValueError("invalid_downloaded")
            k = raw_k.strip().lower() if lower_key else raw_k.strip()
            if not k or not isinstance(val, dict):
                raise ValueError("invalid_downloaded")
            sz = val.get("size")
            if type(sz) is not int or sz < 0:
                raise ValueError("invalid_downloaded")
            entry: dict = {"size": sz}
            if isinstance(val.get("share_id"), str) and val["share_id"]:
                entry["share_id"] = val["share_id"]
            dt = val.get("downloaded_at")
            entry["downloaded_at"] = dt if isinstance(dt, str) and dt else now_iso
            cleaned[k] = entry
        return cleaned

    clean_ids = _clean_map(by_id_in, lower_key=False)
    clean_hashes = _clean_map(by_hash_in, lower_key=True)
    target = downloaded_path() if path is None else Path(path)
    with _DOWNLOADED_LOCK, downloaded_lock():
        by_id, by_hash = _load_downloaded_raw(target, raise_on_error=True)
        added_ids = 0
        added_hashes = 0
        for fid, row in clean_ids.items():
            if fid not in by_id:
                by_id[fid] = row
                added_ids += 1
        for h, row in clean_hashes.items():
            if h not in by_hash:
                by_hash[h] = row
                added_hashes += 1
        if added_ids or added_hashes:
            atomic_json(target, {"version": 2, "by_id": by_id, "by_hash": by_hash})
        return {
            "added_ids": added_ids,
            "added_hashes": added_hashes,
            "total_ids": len(by_id),
            "total_hashes": len(by_hash),
        }


class BusyError(Exception):
    pass


class StageHTTPError(requests.HTTPError):
    """HTTPError tagged with a sanitized stage and optional API error metadata."""

    def __init__(self, stage: str, response, error: str = "", error_code=None):
        super().__init__(f"{stage}:HTTP_{int(response.status_code)}", response=response)
        self.stage = stage
        self.error = error
        self.error_code = error_code


_SAFE_STAGES = frozenset({"auth_refresh", "captcha_init", "drive_api", "share_api", "direct_download"})
_SAFE_API_ERROR = re.compile(r"^[a-z][a-z0-9_]{0,39}$")
DEFAULT_DAILY_CAP_BYTES = int(21.45 * 1024**3)
_LOCAL_DONE_RE = re.compile(r"LOCAL \| done=(\d+(?:\.\d+)?) ([KMGT]?B)/")
_LOG_TIME_RE = re.compile(r"^\[(\d{2}):(\d{2}):(\d{2})\]")
_SIZE_UNITS = ("B", "KB", "MB", "GB", "TB")


def _log_seconds(line: str) -> int | None:
    match = _LOG_TIME_RE.match(line)
    if not match:
        return None
    h, m, s = map(int, match.groups())
    return h * 3600 + m * 60 + s


_DAILY_CAP_CACHE_LOCK = threading.Lock()
_DAILY_CAP_CACHE: dict[str, tuple[tuple[tuple[str, int, int], ...], tuple[int, int]]] = {}


def estimate_daily_cap(log_dir: Path | None = None) -> tuple[int, int]:
    """Estimate daily download cap (bytes) from historical run_*.log single-day limit marks."""
    folder = HOME if log_dir is None else Path(log_dir)
    if not folder.is_dir():
        return DEFAULT_DAILY_CAP_BYTES, 0
    paths = sorted(folder.glob("run_*.log"))
    sig_items: list[tuple[str, int, int]] = []
    for p in paths:
        try:
            st = p.stat()
            sig_items.append((p.name, st.st_mtime_ns, st.st_size))
        except OSError:
            continue
    sig = tuple(sig_items)
    cache_key = str(folder.resolve())
    with _DAILY_CAP_CACHE_LOCK:
        cached = _DAILY_CAP_CACHE.get(cache_key)
        if cached is not None and cached[0] == sig:
            return cached[1]
    samples: list[int] = []
    last_mark: int | None = None
    last_done: int | None = None
    prev_sec: int | None = None
    cycle_elapsed = 0
    cycle_active = False
    min_cycle = 5 * 1024**3
    max_cycle_sec = 24 * 3600
    for path in paths:
        try:
            text = path.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        for line in text.splitlines():
            sec = _log_seconds(line)
            if sec is not None:
                if prev_sec is not None and cycle_active:
                    cycle_elapsed += (sec - prev_sec) % 86400
                prev_sec = sec
            match = _LOCAL_DONE_RE.search(line)
            if match:
                done = int(float(match.group(1)) * (1024 ** _SIZE_UNITS.index(match.group(2))))
                if last_mark is not None and done == last_mark:
                    # Still sitting at the previous limit mark; don't count idle sleep as download time.
                    cycle_elapsed = 0
                    cycle_active = False
                elif last_mark is not None and done > last_mark and not cycle_active:
                    cycle_elapsed = 0
                    cycle_active = True
                last_done = done
                continue
            if last_done is not None and (
                "daily_download_size_exceeded" in line
                or "DAILY_LIMIT_WAIT" in line
                or "PAUSED | no verified downloads" in line
            ):
                if last_mark is None or last_done < last_mark:
                    last_mark = last_done
                elif last_done - last_mark >= min_cycle:
                    if cycle_elapsed <= max_cycle_sec:
                        samples.append(last_done - last_mark)
                    last_mark = last_done
                elif last_done > last_mark:
                    if samples and cycle_elapsed <= max_cycle_sec:
                        samples[-1] += last_done - last_mark
                    last_mark = last_done
                cycle_elapsed = 0
                cycle_active = False
    result = (DEFAULT_DAILY_CAP_BYTES, 0) if not samples else (int(sum(samples) / len(samples)), len(samples))
    with _DAILY_CAP_CACHE_LOCK:
        if len(_DAILY_CAP_CACHE) >= 32:
            _DAILY_CAP_CACHE.clear()
        _DAILY_CAP_CACHE[cache_key] = (sig, result)
    return result


def process_running(pid):
    if type(pid) is not int or not 0 < pid <= 0xffffffff:
        raise BusyError
    if sys.platform != "win32":
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        return True
    # On Windows os.kill(pid, 0) could terminate the process. Only request SYNCHRONIZE.
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.restype = ctypes.c_void_p
    handle = kernel.OpenProcess(0x00100000, False, pid)
    if not handle:
        if ctypes.get_last_error() == 87:  # ERROR_INVALID_PARAMETER, PID no longer exists
            return False
        raise BusyError
    try:
        return kernel.WaitForSingleObject(ctypes.c_void_p(handle), 0) != 0
    finally:
        kernel.CloseHandle(ctypes.c_void_p(handle))


@contextmanager
def single_writer(status, previous):
    if any(process_running(pid) for pid in previous.get("legacy_pids", [])):
        raise BusyError
    HOME.mkdir(parents=True, exist_ok=True)
    with (HOME / "writer.lock").open("a+b") as lock:
        try:
            lock.seek(0)
            if sys.platform == "win32":
                import msvcrt
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise BusyError from None
        for path in {status, Path(previous.get("status", status))}:
            if path.exists() and process_running(read_json(path).get("pid")):
                raise BusyError
        yield


def status_summary(data, legacy_pids=()):
    state = data.get("state")
    if state not in {"init", "scanning", "restoring", "downloading", "cleaning", "cooling_down",
                     "daily_limit_wait", "done", "done_with_failures", "quota_insufficient", "fatal",
                     "stopped_max_batches", "paused_errors", "interrupted", "test_one_done",
                     "reconciling", "restore_uncertain", "cleanup_pending", "ledger_conflict",
                     "yielded", "deferred", "skipped_unavailable"}:
        state = "unknown"
    active = data.get("active_downloads", {})
    done, total = int(data["done_bytes"]), int(data["total_bytes"])
    current = sum(int(v["written_bytes"]) for v in active.values())
    pct = 100 * min(total, done + current) / total if total else 0
    speed = 0
    for v in active.values():
        if "speed_bps" in v:
            speed += int(v["speed_bps"])
        else:
            match = re.fullmatch(r"(\d{1,6}\.\d{2}) ([KMGT]?B)/s", v.get("speed", ""))
            if match:
                speed += int(float(match[1]) * 1024 ** ("B", "KB", "MB", "GB", "TB").index(match[2]))
    free = data.get("quota", {}).get("free", "")
    if not re.fullmatch(r"\d{1,6}\.\d{2} [KMGT]?B", free):
        free = "?"
    updated = datetime.strptime(data["updated_at"], "%Y-%m-%d %H:%M:%S")
    pid = data["pid"]
    running = [p for p in sorted({pid, *legacy_pids}) if process_running(p)]
    warning = ""
    if len(running) > 1:
        warning = (f"WARNING | multiple legacy writers {running}. "
                   "Counters belong to one writer only. Resume blocked.\n")
    live = "live" if pid in running else "offline"
    stale = (datetime.now() - updated).total_seconds() > 90
    if stale and pid in running:
        warning += "WARNING | stale snapshot (>90s). Check before resuming.\n"
    rate = f"{fmt_size(speed)}/s" if pid in running and not stale else "?"
    ledger = ""
    if "pending_delete" in data:
        ledger = f" | reused={int(data['reused'])} pending_delete={int(data['pending_delete'])}"
    return (f"{warning}{updated} | {state} ({live}, PID {pid}) | {int(data['done_files'])}/{int(data['total_files'])} "
            f"| {fmt_size(done)}/{fmt_size(total)} | {pct:.2f}% incl. active "
            f"| failed={int(data['failed_count'])} | active={len(active)} | rate={rate} | free={free}{ledger}")


def read_json(path):
    target = Path(path)
    for attempt in range(5):
        try:
            return json.loads(target.read_text(encoding="utf-8-sig"))
        except PermissionError:
            if attempt == 4:
                raise
            time.sleep(0.05)


def task_key(task):
    return (task["share"], os.path.normcase(str(Path(task["out"]).absolute())))


def completed_task(task):
    """A saved task may outlive its writer. Require a clean final snapshot before releasing it."""
    if not task.get("status") or task.get("legacy_pids"):
        return False
    try:
        status = read_json(Path(task["status"]))
        return (isinstance(status, dict) and status.get("state") == "done"
                and status.get("pending_delete") == 0 and not status.get("failed_count")
                and not process_running(status.get("pid")))
    except (BusyError, OSError, ValueError):
        return False


@contextmanager
def _file_lock(name: str):
    HOME.mkdir(parents=True, exist_ok=True)
    with (HOME / name).open("a+b") as lock:
        lock.seek(0)
        if sys.platform == "win32":
            import msvcrt
            deadline = time.monotonic() + 5
            while True:
                try:
                    msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise BusyError from None
                    time.sleep(0.05)
        else:
            import fcntl
            fcntl.flock(lock, fcntl.LOCK_EX)
        yield


@contextmanager
def queue_lock():
    with _file_lock("queue.lock"):
        yield


@contextmanager
def watch_lock():
    with _file_lock("watch.lock"):
        yield


@contextmanager
def downloaded_lock():
    with _file_lock("downloaded.lock"):
        yield


def read_queue():
    if not QUEUE.exists():
        return []
    data = read_json(QUEUE)
    if not isinstance(data, list) or any(
        not isinstance(item, dict) or not isinstance(item.get("share"), str) or not isinstance(item.get("out"), str)
        for item in data
    ):
        raise ValueError("invalid_queue")
    return data


def write_queue(items):
    if items:
        atomic_json(QUEUE, items)
    else:
        QUEUE.unlink(missing_ok=True)


def is_runnable(task, now=None):
    now = time.time() if now is None else now
    return not task.get("dead") and float(task.get("retry_after") or 0) <= now


def remaining_bytes(task):
    status_raw = task.get("status")
    if status_raw:
        sp = Path(status_raw)
        if sp.is_file():
            try:
                data = read_json(sp)
                total = int(data.get("total_bytes") or 0)
                done = int(data.get("done_bytes") or 0)
                if total > 0:
                    return max(0, total - done)
            except (OSError, ValueError, TypeError):
                pass
    manifest_raw = task.get("manifest")
    if manifest_raw:
        mp = Path(manifest_raw)
        if mp.is_file():
            try:
                files = read_json(mp).get("files") or []
                return sum(int(f["size"]) for f in files)
            except (OSError, ValueError, KeyError, TypeError):
                pass
    return 10**18


URGENT_EXPIRY_SECONDS = 24 * 3600


def _task_expiry(task) -> int:
    try:
        exp = int(task.get("expires_at") or 0)
    except (TypeError, ValueError):
        return 0
    return exp if exp > 0 else 0


def schedule_key(task, idx=0, now=None, daily_cap=None, rem_bytes: int | None = None, *, remaining=None):
    """Priority: live urgent (<=24h & fits day cap or preempted) -> manual preempt -> EDF -> permanent SJF -> expired."""
    cur = time.time() if now is None else now
    exp = _task_expiry(task)
    rem_override = rem_bytes if rem_bytes is not None else remaining
    rem = remaining_bytes(task) if rem_override is None else max(0, int(rem_override))
    cap = DEFAULT_DAILY_CAP_BYTES if daily_cap is None else daily_cap
    fits_day = rem <= cap
    is_preempt = bool(task.get("preempt"))
    has_live_exp = exp > cur
    is_expired = exp > 0 and exp <= cur
    is_urgent = has_live_exp and (exp - cur <= URGENT_EXPIRY_SECONDS)
    if is_expired:
        tier = 6
    elif is_urgent and is_preempt:
        tier = 0
    elif is_urgent and fits_day:
        tier = 1
    elif is_preempt:
        tier = 2
    elif has_live_exp:
        tier = 3 if fits_day else 4
    else:
        tier = 5
    return (tier, exp if has_live_exp else 0, rem, idx)


def _should_yield_candidate(current_task, item, idx, now, daily_cap=None):
    if not is_runnable(item, now):
        return False
    cur_exp = _task_expiry(current_task)
    cur_is_urgent = cur_exp > now and (cur_exp - now <= URGENT_EXPIRY_SECONDS)
    item_exp = _task_expiry(item)
    item_is_urgent = item_exp > now and (item_exp - now <= URGENT_EXPIRY_SECONDS)
    if not (item.get("preempt") or (not cur_is_urgent and item_is_urgent)):
        return False
    return schedule_key(item, idx, now=now, daily_cap=daily_cap) < schedule_key(current_task, -1, now=now, daily_cap=daily_cap)


def has_preempt_task(current_task):
    cur_key = task_key(current_task)
    now = time.time()
    return any(
        task_key(item) != cur_key and _should_yield_candidate(current_task, item, idx, now)
        for idx, item in enumerate(read_queue())
    )


def has_runnable_other(active_key):
    now = time.time()
    return any(is_runnable(item, now) and task_key(item) != active_key for item in read_queue())


def enqueue_task(task, preempt=False):
    key = task_key(task)
    entry = dict(task, preempt=bool(preempt))
    with queue_lock():
        queued = read_queue()
        if any(task_key(item) == key and item.get("manifest") != task.get("manifest") for item in queued):
            raise ValueError("manifest_conflict")
        items = [item for item in queued if task_key(item) != key]
        if preempt:
            items.insert(0, entry)
        else:
            items.append(entry)
        write_queue(items)
        return items.index(entry) + 1, len(items)


def _clean_active_task(item, keep_preempt=True):
    target = dict(item)
    if not keep_preempt:
        target.pop("preempt", None)
    elif not target.get("preempt"):
        target.pop("preempt", None)
    target.pop("deferred_reason", None)
    target.pop("retry_after", None)
    return target


def transition_queue(current_task, preempt_only, hold_current=None):
    cur_key = task_key(current_task)
    now = time.time()
    with queue_lock():
        items = read_queue()
        if preempt_only:
            candidates = [
                i for i, item in enumerate(items)
                if task_key(item) != cur_key and _should_yield_candidate(current_task, item, i, now)
            ]
            if not candidates:
                return None
            match = min(candidates, key=lambda i: schedule_key(items[i], i, now=now))
            queued_target = dict(items[match])
            target = _clean_active_task(queued_target, keep_preempt=True)
            target_key = task_key(target)
            paused = _clean_active_task(current_task, keep_preempt=True)
            rest = [item for i, item in enumerate(items) if i != match and task_key(item) not in (target_key, cur_key)]
            # Keep target ahead of paused until task.json flips to target.
            write_queue([queued_target, paused, *rest])
            atomic_json(TASK, target)
            write_queue([paused, *rest])
            return target
        rest = [item for item in items if task_key(item) != cur_key
                or item.get("manifest") != current_task.get("manifest")]
        if hold_current is not None:
            rest.append(_clean_active_task(hold_current, keep_preempt=False) | {
                k: hold_current[k] for k in ("dead", "deferred_reason", "retry_after") if k in hold_current
            })
        runnable = [i for i, item in enumerate(rest) if is_runnable(item, now)]
        if not runnable:
            write_queue(rest)
            return None
        match = min(runnable, key=lambda i: schedule_key(rest[i], i, now=now))
        target = _clean_active_task(rest[match], keep_preempt=True)
        remaining = [item for i, item in enumerate(rest) if i != match]
        if hold_current is not None:
            write_queue(rest)
        atomic_json(TASK, target)
        write_queue(remaining)
        return target


def atomic_json(path, data, *, compact=False):
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f"{target.name}.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:6]}.tmp")
    try:
        raw = (json.dumps(data, ensure_ascii=False, separators=(",", ":")) if compact
               else json.dumps(data, ensure_ascii=False, indent=2))
        tmp.write_text(raw, encoding="utf-8")
        for attempt in range(5):
            try:
                tmp.replace(target)
                return
            except PermissionError:
                if attempt == 4:
                    raise
                time.sleep(0.1)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


class Ledger:
    """Only the coordinating thread writes this private file under single_writer."""

    def __init__(self, user_id, share_id, parent):
        if not isinstance(user_id, str) or not user_id:
            raise ValueError("missing_account")
        key = json.dumps([user_id, share_id, parent]).encode()
        self.scope = hashlib.sha256(key).hexdigest()
        self.path = HOME / f"ledger_{self.scope}.json"
        if self.path.exists():
            data = read_json(self.path)
            if data["scope"] != self.scope or data["version"] != 1:
                raise RuntimeError("ledger_conflict")
            self.restore_folder_id = data["restore_folder_id"]
            self.restoring_share_ids = data["restoring_share_ids"]
            self.cloud_items = data["cloud_items"]
            self.pending_delete_ids = data["pending_delete_ids"]
            ids = [row["drive_file_id"] for row in self.cloud_items.values()]
            if (not isinstance(self.pending_delete_ids, list) or not isinstance(self.restoring_share_ids, list)
                    or len(ids) != len(set(ids)) or not set(self.pending_delete_ids).issubset(ids)
                    or len(set(self.pending_delete_ids)) != len(self.pending_delete_ids)
                    or any(not isinstance(i, str) or not i for i in ids)
                    or set(self.restoring_share_ids).intersection(self.cloud_items)):
                raise RuntimeError("ledger_conflict")
            for row in self.cloud_items.values():
                if not row["restore_folder_id"] or type(row["size"]) is not int or row["size"] < 0:
                    raise RuntimeError("ledger_conflict")
                if row["drive_file_id"] in self.pending_delete_ids:
                    if type(row.get("quota_target")) is not int or row["quota_target"] < 0:
                        raise RuntimeError("ledger_conflict")
        else:
            self.restore_folder_id = ""
            self.restoring_share_ids = []
            self.cloud_items = {}
            self.pending_delete_ids = []

    def save(self):
        atomic_json(self.path, {
            "version": 1, "scope": self.scope,
            "restore_folder_id": self.restore_folder_id,
            "restoring_share_ids": self.restoring_share_ids,
            "cloud_items": self.cloud_items,
            "pending_delete_ids": self.pending_delete_ids,
        })

    def forget(self, fid):
        cloud_id = self.cloud_items.pop(fid)["drive_file_id"]
        if cloud_id in self.pending_delete_ids:
            self.pending_delete_ids.remove(cloud_id)
        self.save()


def anon_tag(fid):
    return "item_" + hashlib.sha256(fid.encode("utf-8")).hexdigest()[:12]


def safe_err_label(exc):
    if isinstance(exc, StageHTTPError) and exc.response is not None:
        parts = []
        if exc.stage in _SAFE_STAGES:
            parts.append(exc.stage)
        parts.append(f"HTTP_{int(exc.response.status_code)}")
        if isinstance(exc.error, str) and _SAFE_API_ERROR.fullmatch(exc.error):
            parts.append(exc.error)
        code = exc.error_code
        if isinstance(code, int) and not isinstance(code, bool) and 0 <= code <= 999999:
            parts.append(f"c{code}")
        return ":".join(parts)
    if isinstance(exc, requests.HTTPError) and exc.response is not None:
        return f"HTTP_{int(exc.response.status_code)}"
    if isinstance(exc, requests.RequestException):
        return "network_error"
    if isinstance(exc, FileExistsError):
        return "local_size_or_path_conflict"
    if isinstance(exc, FileNotFoundError):
        return "missing_file"
    if isinstance(exc, OSError):
        return f"OS_error_{getattr(exc, 'winerror', None) or exc.errno or 0}"
    if type(exc) is ValueError and str(exc) in {"range_ignored", "wrong_range", "size_overflow"}:
        return str(exc)
    if isinstance(exc, (KeyError, TypeError, ValueError)):
        return "invalid_input"
    if type(exc) is RuntimeError and str(exc) in {
        "captcha_interactive_challenge_required", "captcha_failed", "refresh_failed",
        "share_unavailable", "missing_folder", "unknown_folder", "truncated",
        "restore_uncertain", "cleanup_pending", "ledger_conflict", "missing_account", "invalid_quota",
        "scan_page_loop", "scan_folder_loop", "scan_id_conflict",
    }:
        return str(exc)
    return "operation_failed"


class Logger:
    def __init__(self, log_path: str = ""):
        self._lock = threading.Lock()
        self._fp = open(log_path, "a", encoding="utf-8") if log_path else None

    def log(self, msg: str):
        ts = datetime.now().strftime("%H:%M:%S")
        line = f"[{ts}] {msg}"
        with self._lock:
            print(line, flush=True)
            if self._fp:
                self._fp.write(line + "\n")
                self._fp.flush()

    def close(self):
        if self._fp:
            self._fp.close()


def fmt_size(n: int) -> str:
    val = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if val < 1024 or unit == "TB":
            return f"{val:.2f} {unit}"
        val /= 1024.0
    return f"{n} B"


class StatusBoard:
    """Anonymized live progress snapshot written atomically to JSON."""

    def __init__(self, path: Path | None):
        self.path = path
        self._lock = threading.Lock()
        self._data: dict = {
            "pid": os.getpid(),
            "state": "init",
            "updated_at": "",
            "done_files": 0,
            "total_files": 0,
            "done_bytes": 0,
            "total_bytes": 0,
            "done_bytes_human": "0.00 B",
            "total_bytes_human": "0.00 B",
            "overall_pct": "0.0%",
            "batch_num": 0,
            "batch_files": 0,
            "batch_size_human": "0.00 B",
            "quota": {},
            "active_downloads": {},
            "failed_count": 0,
            "reused": 0,
            "pending_delete": 0,
            "last_event": "",
        }

    def _flush(self):
        if not self.path:
            return
        data = self._data
        data["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        done, total = data["done_bytes"], data["total_bytes"]
        active = sum(v["written_bytes"] for v in data["active_downloads"].values())
        data["done_bytes_human"] = fmt_size(done)
        data["total_bytes_human"] = fmt_size(total)
        pct = 100 * min(total, done + active) / total if total else 0
        data["overall_pct"] = f"{pct:.2f}%"
        try:
            atomic_json(self.path, data)
        except PermissionError:
            # A Windows reader may briefly hold the snapshot open. Retry on the next update.
            pass

    @property
    def state(self) -> str:
        with self._lock:
            return str(self._data.get("state") or "")

    def update(self, **kwargs):
        with self._lock:
            self._data.update(kwargs)
            self._flush()

    def set_active(self, tag: str, written: int, total: int, speed_bps: float):
        with self._lock:
            pct = f"{written * 100 / total:.1f}%" if total > 0 else "?"
            self._data["active_downloads"][tag] = {
                "written_bytes": written,
                "downloaded": fmt_size(written),
                "total": fmt_size(total),
                "pct": pct,
                "speed": f"{fmt_size(int(speed_bps))}/s",
                "speed_bps": int(speed_bps),
            }
            self._flush()

    def clear_active(self, tag: str, added_done_bytes: int = 0, added_done_files: int = 0):
        with self._lock:
            self._data["active_downloads"].pop(tag, None)
            if added_done_bytes:
                self._data["done_bytes"] = int(self._data.get("done_bytes") or 0) + added_done_bytes
                self._data["done_bytes_human"] = fmt_size(self._data["done_bytes"])
            if added_done_files:
                self._data["done_files"] = int(self._data.get("done_files") or 0) + added_done_files
            self._flush()


def set_prevent_sleep(enable: bool) -> bool:
    """Prevent Windows idle sleep while allowing display off; restore on exit."""
    if sys.platform != "win32":
        return False
    flags = 0x80000001 if enable else 0x80000000  # ES_CONTINUOUS | [ES_SYSTEM_REQUIRED]
    try:
        return bool(ctypes.windll.kernel32.SetThreadExecutionState(flags))
    except Exception:
        return False


DEFAULT_POWER_POLICY = {
    "shutdown_on_complete": False,
    "sleep_on_daily_limit": False,
}


def power_policy_path() -> Path:
    return HOME / "power_policy.json"


def load_power_policy(path: Path | None = None) -> dict:
    target = power_policy_path() if path is None else Path(path)
    policy = dict(DEFAULT_POWER_POLICY)
    if not target.is_file():
        return policy
    try:
        data = read_json(target)
    except (OSError, ValueError):
        return policy
    if not isinstance(data, dict):
        return policy
    for k in DEFAULT_POWER_POLICY:
        if k in data:
            policy[k] = bool(data[k])
    return policy


def save_power_policy(data: dict, path: Path | None = None) -> dict:
    if not isinstance(data, dict):
        raise ValueError("invalid_power_policy")
    target = power_policy_path() if path is None else Path(path)
    with _file_lock("power_policy.lock"):
        cur = load_power_policy(target)
        for k in DEFAULT_POWER_POLICY:
            if k in data:
                if not isinstance(data[k], bool):
                    raise ValueError("invalid_power_policy")
                cur[k] = data[k]
        atomic_json(target, cur)
        return cur


def schedule_system_shutdown(delay_sec: int = 60) -> bool:
    if sys.platform != "win32":
        return False
    try:
        sec = max(0, int(delay_sec))
        res = subprocess.run(
            ["shutdown", "/s", "/t", str(sec)],
            capture_output=True,
            timeout=10,
            check=False,
        )
        return res.returncode == 0
    except Exception:
        return False


def cancel_system_shutdown() -> bool:
    if sys.platform != "win32":
        return False
    try:
        res = subprocess.run(
            ["shutdown", "/a"],
            capture_output=True,
            timeout=10,
            check=False,
        )
        return res.returncode == 0
    except Exception:
        return False
