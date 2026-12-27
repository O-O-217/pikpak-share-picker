"""Command line for the PikPak rolling downloader."""

import argparse
import os
import re
import sys
import time
from pathlib import Path

from .client import PikPakDriveClient, PikPakShareClient, parse_share_input, safe_win_name, validate_auth, walk_share_with_ancestors
from .rolling import YIELDED, run_batches
from .runtime import (DEFAULT_TASK_CONFIG, HOME, QUEUE, TASK, BusyError, Ledger, Logger, StatusBoard, atomic_json,
                      completed_task, downloaded_path, enqueue_task, file_hash, fmt_size, has_preempt_task,
                      has_runnable_other, is_downloaded, is_runnable, load_downloaded_pair, load_power_policy,
                      process_running, queue_lock, read_json, read_queue, safe_err_label, save_power_policy,
                      schedule_key, schedule_system_shutdown, set_prevent_sleep, single_writer, status_summary,
                      task_key, transition_queue, write_queue)


class Parser(argparse.ArgumentParser):
    def error(self, message):
        self.exit(2, "Invalid arguments. See python -m pikpak --help\n")


def parse_args(argv):
    parser = Parser(prog="python -m pikpak", allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    login = commands.add_parser("login", help="Import exported web session JSON without network access")
    login.add_argument("source", type=Path, help="Path to exported PikPak web session JSON")
    status = commands.add_parser("status", help="Read the last task's progress")
    status.add_argument("--status", type=Path, help="Path to a specific status JSON snapshot")
    cmd_help = {
        "run": "Start a new share download task",
        "resume": "Resume the active task or promote the next queued task",
        "enqueue": "Add a share task to the download queue without interrupting the active task",
    }
    path_help = {
        "auth": "Path to PikPak auth JSON",
        "manifest": "Path to cached share manifest JSON",
        "status": "Path to status snapshot JSON",
        "log": "Path to task log file",
    }
    for command in ("run", "resume", "enqueue"):
        sub = commands.add_parser(command, allow_abbrev=False, help=cmd_help[command])
        if command in ("run", "enqueue"):
            sub.add_argument("share", help="PikPak share URL or share_id[/parent_id]")
        sub.add_argument("--out", type=Path, required=command in ("run", "enqueue"), help="Local output directory")
        for name in ("auth", "manifest", "status", "log"):
            sub.add_argument("--" + name, type=Path, help=path_help[name])
        sub.add_argument("--workers", type=int, help="Concurrent file download workers (default: 3)")
        sub.add_argument("--max-batch-gb", type=float, help="Max cloud batch size in GB (default: 5.0)")
        sub.add_argument("--reserve-mb", type=int, help="Reserved free cloud quota in MB (default: 350)")
        sub.add_argument("--max-batch-files", type=int, help="Max files restored per batch (default: 20)")
        sub.add_argument("--order", choices=("natural", "smallest", "largest"), help="Batch packing order (default: smallest)")
        if command == "enqueue":
            sub.add_argument("--preempt", action="store_true", help="Mark task to preempt the active task at the next batch boundary")
        else:
            sub.add_argument("--max-batches", type=int, default=0, help="Stop after N batches (0 = unlimited)")
            sub.add_argument("--pass-code", default="", help="Optional share extraction pass code")
            sub.add_argument("--rescan", action="store_true", help="Re-enumerate the share instead of using cached manifest")
    return parser.parse_args(argv)


def _resume_args():
    return argparse.Namespace(
        command="resume", out=None, auth=None, manifest=None, status=None, log=None,
        workers=None, max_batch_gb=None, reserve_mb=None, max_batch_files=None, order=None,
        max_batches=0, pass_code="", rescan=False,
    )


def configure(args, previous):
    saved = previous if args.command == "resume" else {}
    if saved:
        args.share = saved["share"]
    share_id, parent = parse_share_input(args.share)
    if not re.fullmatch(r"[A-Za-z0-9_-]+", share_id) or not re.fullmatch(r"[A-Za-z0-9_-]*", parent):
        raise ValueError("invalid_share")
    key = share_id + ("." + parent if parent else "")
    auth_default = Path(previous["auth"]) if args.command == "enqueue" and previous.get("auth") else HOME / "auth.json"
    status_default = HOME / f"status_{key}.json" if args.command == "enqueue" else HOME / "status.json"
    log_default = HOME / f"queue_{key}.log" if args.command == "enqueue" else HOME / "rolling.log"
    defaults = dict(out=None, auth=auth_default, manifest=HOME / f"manifest_{key}.json",
                    status=status_default, log=log_default, **DEFAULT_TASK_CONFIG)
    task = {"share": share_id + ("/" + parent if parent else "")}
    if saved.get("preempt"):
        task["preempt"] = True
    if isinstance(saved.get("label"), str) and saved["label"]:
        task["label"] = saved["label"]
    pc = getattr(args, "pass_code", "") or ""
    if not pc and isinstance(saved.get("pass_code"), str) and saved["pass_code"]:
        pc = saved["pass_code"]
        args.pass_code = pc
    if pc:
        task["pass_code"] = pc
    for opt in ("expires_at", "retries"):
        val = saved.get(opt)
        if type(val) is int and val > 0:
            task[opt] = val
    for name, default in defaults.items():
        value = getattr(args, name)
        if value is None:
            value = saved.get(name, default)
        if name in ("out", "auth", "manifest", "status", "log"):
            value = Path(value).absolute()
            task[name] = str(value)
        else:
            task[name] = value
        setattr(args, name, value)
    if len({args.auth, args.manifest, args.status, args.log, TASK, QUEUE, downloaded_path()}) != 7:
        raise ValueError("path_conflict")
    args.require_manifest = bool(saved.get("manifest")) and saved.get("subset") is not False and not args.rescan
    if args.command != "enqueue":
        manifest = read_json(args.manifest) if args.manifest.is_file() else None
        if saved.get("subset") and (not manifest or not manifest.get("subset") or args.rescan):
            raise ValueError("subset_manifest_protected")
        if manifest is not None or args.command == "run":
            task["subset"] = bool(manifest and manifest.get("subset"))
        args.require_subset = bool(task.get("subset"))
    max_batches = getattr(args, "max_batches", 0)
    if min(args.workers, args.max_batch_files, args.max_batch_gb) <= 0 or min(args.reserve_mb, max_batches) < 0:
        raise ValueError("invalid_limits")
    return task, share_id, parent


def execute(args):
    previous = read_json(TASK) if TASK.exists() else {}
    if args.command == "status":
        default = Path(previous.get("status", HOME / "status.json"))
        status = args.status or default
        pids = previous.get("legacy_pids", []) if status.absolute() == default.absolute() else []
        summary = status_summary(read_json(status), pids)
        queue_items = read_queue() if status.absolute() == default.absolute() else []
        runnable = sum(1 for item in queue_items if is_runnable(item))
        deferred = len(queue_items) - runnable
        if runnable:
            summary += f" | queued={runnable}"
        if deferred:
            summary += f" | deferred={deferred}"
        print(summary)
        return 0
    if args.command == "login":
        target = HOME / "auth.json"
        with single_writer(HOME / "status.json", previous):
            if target.exists():
                print("Login already exists. Existing session preserved.")
                return 2
            auth = read_json(args.source)
            validate_auth(auth)
            atomic_json(target, auth)
            print("Web session imported.")
            return 0
    if args.command == "enqueue":
        task, share_id, parent = configure(args, previous)
        if previous:
            if task_key(task) == task_key(previous):
                print("Task already active.")
                return 2
            active_paths = {Path(previous[k]).absolute() for k in ("manifest", "status", "log") if previous.get(k)}
            if active_paths.intersection({args.manifest, args.status, args.log}):
                raise ValueError("path_conflict")
        if args.manifest.exists():
            manifest = read_json(args.manifest)
            files = manifest["files"]
            if manifest.get("subset"):
                task["subset"] = True
        else:
            share = PikPakShareClient()
            try:
                root = share.get_share_root(share_id, parent_id=parent)
                if root.get("share_status") not in (None, "", "OK"):
                    raise RuntimeError("share_unavailable")
                label = safe_win_name(root.get("title") or "")
                if label and label != "unnamed" and "label" not in task:
                    task["label"] = label
                try:
                    exp_secs = int(root.get("expiration_left_seconds"))
                except (TypeError, ValueError):
                    exp_secs = 0
                if exp_secs > 0:
                    task["expires_at"] = int(time.time()) + exp_secs
                _, files, _ = walk_share_with_ancestors(share, share_id, "", parent, root=root)
            finally:
                if hasattr(share, "close"):
                    share.close()
            if not files:
                raise ValueError("invalid_manifest")
            atomic_json(args.manifest, {"share_id": share_id, "parent_id": parent, "files": files})
        pos, total = enqueue_task(task, preempt=args.preempt)
        total_bytes = sum(int(f["size"]) for f in files)
        history, history_hashes = load_downloaded_pair()
        already = sum(1 for f in files if is_downloaded(history, f, by_hash=history_hashes))
        q_ids: set[str] = set()
        q_hashes: set[tuple[str, int]] = set()
        self_key = task_key(task)
        for other in ([previous] if previous else []) + read_queue():
            if task_key(other) == self_key:
                continue
            mp = other.get("manifest")
            if not mp or not Path(mp).is_file():
                continue
            try:
                for of in read_json(Path(mp)).get("files") or []:
                    if of.get("id"):
                        q_ids.add(of["id"])
                    oh = file_hash(of)
                    if oh:
                        q_hashes.add((oh, int(of.get("size") or 0)))
            except (OSError, ValueError, TypeError):
                continue
        already_queued = sum(
            1 for f in files
            if not is_downloaded(history, f, by_hash=history_hashes)
            and (f.get("id") in q_ids or (file_hash(f) and (file_hash(f), int(f.get("size") or 0)) in q_hashes))
        )
        extra = f" already_downloaded={already}" if already else ""
        if already_queued:
            extra += f" already_queued={already_queued}"
        print(f"Enqueued | position={pos} total={total} preempt={int(bool(args.preempt))} "
              f"files={len(files)} size={fmt_size(total_bytes)}{extra}")
        return 0
    status = args.status or Path(previous.get("status") or HOME / "status.json")
    with single_writer(status, previous):
        if args.command == "resume":
            if previous != (read_json(TASK) if TASK.exists() else {}):
                raise BusyError
            if not previous or (completed_task(previous) and not any(
                (args.manifest, args.status, args.log, args.rescan, args.out, args.auth, args.pass_code)
            )):
                with queue_lock():
                    items = read_queue()
                    now = time.time()
                    runnable = [i for i, item in enumerate(items) if is_runnable(item, now)]
                    if runnable:
                        match = min(runnable, key=lambda i: schedule_key(items[i], i, now=now))
                        previous = items.pop(match)
                        previous.pop("deferred_reason", None)
                        previous.pop("retry_after", None)
                        atomic_json(TASK, previous)
                        write_queue(items)
                    elif not previous:
                        print("No saved task or queued task. Use run or enqueue first.")
                        return 2
        task, share_id, parent = configure(args, previous)
        while True:
            if args.status.exists():
                owner = read_json(args.status).get("pid")
                if owner != os.getpid() and process_running(owner):
                    raise BusyError
            args.log.parent.mkdir(parents=True, exist_ok=True)
            logger = Logger(args.log)
            board = StatusBoard(args.status)
            awake = set_prevent_sleep(True)
            ledger = None
            next_task = None
            drive = None
            share = None
            try:
                logger.log("KEEP_AWAKE | ON" if awake else "KEEP_AWAKE | OFF")
                drive = PikPakDriveClient(args.auth, logger=logger)
                share = PikPakShareClient()
                ledger = Ledger(drive.account_id(), share_id, parent)
                if ledger.path in (args.auth, args.manifest, args.log, args.status, QUEUE):
                    raise ValueError("path_conflict")
                atomic_json(TASK, task)
                board.update(state="init", pending_delete=len(ledger.pending_delete_ids))
                active_key = task_key(task)
                result = run_batches(
                    args, drive, share, share_id, parent, board, logger, ledger,
                    should_yield=lambda: has_preempt_task(task),
                )
                if result is YIELDED:
                    next_task = transition_queue(task, preempt_only=True)
                    if next_task is None:
                        continue
                    logger.log(f"QUEUE_SWITCH | mode=preempt remaining={len(read_queue())}")
                elif result == 0:
                    next_task = transition_queue(task, preempt_only=False)
                    if next_task is None:
                        if board.state == "done" and load_power_policy().get("shutdown_on_complete"):
                            save_power_policy({"shutdown_on_complete": False})
                            if schedule_system_shutdown(60):
                                logger.log("POWER_ACTION | shutdown_scheduled=60s")
                            else:
                                logger.log("POWER_ACTION | shutdown_schedule_failed")
                        return 0
                    logger.log(f"QUEUE_SWITCH | mode=next remaining={len(read_queue())}")
                elif (result == 1 and board.state == "done_with_failures"
                      and not ledger.restoring_share_ids and not ledger.pending_delete_ids
                      and has_runnable_other(active_key)):
                    retries = int(task.get("retries") or 0) + 1
                    if retries >= 3:
                        held = dict(task, preempt=False, dead=True, retries=retries,
                                    deferred_reason="max_retries_exceeded")
                    else:
                        held = dict(task, preempt=False, retries=retries, deferred_reason="done_with_failures",
                                    retry_after=int(time.time()) + min(1800 * retries, 7200))
                    board.update(state="deferred", last_event=held["deferred_reason"])
                    next_task = transition_queue(task, preempt_only=False, hold_current=held)
                    if next_task is None:
                        return result
                    logger.log(f"QUEUE_DEFER | reason={held['deferred_reason']} retries={retries} "
                               f"remaining={len(read_queue())}")
                elif (result == 2 and board.state == "quota_insufficient"
                      and not ledger.restoring_share_ids and not ledger.pending_delete_ids
                      and has_runnable_other(active_key)):
                    held = dict(task, preempt=False, deferred_reason="quota_insufficient",
                                retry_after=int(time.time()) + 1800)
                    board.update(state="deferred", last_event="quota_insufficient")
                    next_task = transition_queue(task, preempt_only=False, hold_current=held)
                    if next_task is None:
                        return result
                    logger.log(f"QUEUE_DEFER | reason=quota_insufficient remaining={len(read_queue())}")
                else:
                    return result
            except KeyboardInterrupt:
                board.update(state="interrupted")
                return 130
            except Exception as exc:
                label = safe_err_label(exc)
                logger.log(f"FATAL | {label} | {_safe_exc_site(exc)}")
                if (label == "share_unavailable" and ledger is not None
                        and not ledger.restoring_share_ids and not ledger.pending_delete_ids
                        and not ledger.cloud_items and has_runnable_other(task_key(task))):
                    held = dict(task, preempt=False, dead=True, deferred_reason="share_unavailable")
                    board.update(state="skipped_unavailable", last_event="share_unavailable")
                    next_task = transition_queue(task, preempt_only=False, hold_current=held)
                    if next_task is None:
                        return 1
                    logger.log(f"QUEUE_SKIP | reason=share_unavailable remaining={len(read_queue())}")
                else:
                    state = label if label in ("restore_uncertain", "cleanup_pending", "ledger_conflict") else "fatal"
                    board.update(state=state, last_event=label)
                    return 1
            finally:
                if share is not None and hasattr(share, "close"):
                    share.close()
                if drive is not None and hasattr(drive, "close"):
                    drive.close()
                if awake:
                    set_prevent_sleep(False)
                logger.close()
            if next_task is None:
                return 0
            args = _resume_args()
            task, share_id, parent = configure(args, next_task)


def _safe_exc_site(exc: BaseException) -> str:
    tb = exc.__traceback__
    while tb is not None and tb.tb_next is not None:
        tb = tb.tb_next
    cls = type(exc).__name__
    if not re.fullmatch(r"[A-Za-z0-9_]+", cls):
        cls = "Exception"
    if tb is None:
        return f"exc={cls}"
    fname = Path(tb.tb_frame.f_code.co_filename).name
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", fname):
        fname = "<file>"
    func = tb.tb_frame.f_code.co_name
    if not re.fullmatch(r"[A-Za-z0-9_<>]+", func):
        func = "<func>"
    return f"exc={cls} at {fname}:{int(tb.tb_lineno)} in {func}"


def main(argv=None):
    try:
        return execute(parse_args(argv))
    except BusyError:
        print("BUSY | writer active or ownership uncertain. No takeover.", file=sys.stderr)
        return 3
    except KeyboardInterrupt:
        return 130
    except Exception as exc:
        print(f"ERROR | {safe_err_label(exc)}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
