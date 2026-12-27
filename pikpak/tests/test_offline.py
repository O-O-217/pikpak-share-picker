import io
import os
import tempfile
import threading
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import MagicMock, patch

import requests

from pikpak import __main__ as cli
from pikpak import client, rolling, runtime


def entry(fid, size=5):
    name = "synthetic-" + fid
    return dict(id=fid, name=name, size=size, ancestor_ids=[], rel_parts=[name])


class OfflineTests(unittest.TestCase):
    def setUp(self):
        runtime.HOME.mkdir(parents=True, exist_ok=True)
        tmp = tempfile.TemporaryDirectory(dir=runtime.HOME)
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        self.task = self.home / "task.json"
        self.queue = self.home / "queue.json"
        self.out = self.home / "out"
        self.out.mkdir()
        self.status = self.home / "status.json"
        self.auth = self.home / "auth.json"
        self.manifest = self.home / "legacy.json"
        self.log = self.home / "rolling.log"
        self.session = {"deviceid": "wdi10." + "a" * 32 + ".suffix",
                        "credentials": {"refresh_token": "dummy-sensitive-value"}}
        self.enterContext(patch.multiple(cli, HOME=self.home, TASK=self.task, QUEUE=self.queue))
        self.enterContext(patch.multiple(runtime, HOME=self.home, TASK=self.task, QUEUE=self.queue))
        self.enterContext(patch.object(cli, "set_prevent_sleep", return_value=True))
        self.enterContext(patch.object(rolling, "_get_dl_session", return_value=requests))
        self.network = self.enterContext(patch.object(requests.Session, "request",
                                                     side_effect=AssertionError("unexpected HTTP")))
        self.addCleanup(self.network.assert_not_called)
        self.console = io.StringIO()
        self.enterContext(redirect_stdout(self.console))
        self.enterContext(redirect_stderr(self.console))

    def existing_task(self, *names):
        files = [entry(name) for name in names]
        runtime.atomic_json(self.manifest, dict(share_id="id", files=files))
        runtime.atomic_json(self.task, dict(share="id", manifest=str(self.manifest), out=str(self.out),
                                           workers=2, reserve_mb=0))
        drive = self.enterContext(patch.object(cli, "PikPakDriveClient")).return_value
        drive.account_id.return_value = "account"
        drive.get_file.return_value = {"web_content_link": "mock"}
        self.share = self.enterContext(patch.object(cli, "PikPakShareClient")).return_value
        self.share.get_share_root.return_value = {}
        self.enterContext(patch.object(rolling.time, "sleep"))
        self.remote = [dict(f, id="cloud-" + f["id"], kind="drive#file") for f in files]
        ledger = runtime.Ledger("account", "id", "")
        ledger.restore_folder_id = "folder"
        for item in files:
            ledger.cloud_items[item["id"]] = dict(restore_folder_id="folder", size=item["size"],
                                                   drive_file_id="cloud-" + item["id"])
        ledger.save()
        return drive, ledger

    def test_atomic_ledger_and_scope(self):
        _, ledger = self.existing_task("a")
        original = ledger.path.read_bytes()
        ledger.pending_delete_ids.append("cloud-a")
        ledger.cloud_items["a"]["quota_target"] = 0
        with patch.object(Path, "replace", side_effect=OSError(32, "dummy-sensitive-value")):
            with self.assertRaises(OSError):
                ledger.save()
        self.assertTrue(ledger.path.read_bytes() == original)
        self.assertEqual(runtime.Ledger("account", "id", "").pending_delete_ids, [])
        ledger.save()
        self.assertEqual(runtime.Ledger("account", "id", "").pending_delete_ids, ["cloud-a"])
        self.assertFalse(ledger.path.with_name(ledger.path.name + ".tmp").exists())
        for scope in (("other", "id", ""), ("account", "other", ""), ("account", "id", "other")):
            self.assertFalse(runtime.Ledger(*scope).cloud_items)
        self.assertFalse(b"synthetic-" in original or b"dummy-sensitive-value" in original)

    def test_resume_at_full_quota_without_restore_or_share_access(self):
        drive, ledger = self.existing_task("a")
        drive.list_files.side_effect = [self.remote, self.remote, []]
        drive.get_quota.side_effect = [(5, 5, 0), (5, 5, 0), (5, 0, 0)]
        (self.out / "synthetic-a.part").write_bytes(b"12")
        with patch.object(requests, "get") as get:
            response = get.return_value.__enter__.return_value
            response.status_code = 206
            response.headers = {"Content-Range": "bytes 2-4/5"}
            response.iter_content.return_value = [b"345"]
            self.assertEqual(cli.main(["resume"]), 0)
            self.assertEqual(get.call_args.kwargs["headers"]["Range"], "bytes=2-")
        drive.get_file.assert_called_once_with("cloud-a")
        drive.batch_delete.assert_called_once_with(["cloud-a"])
        drive.restore_share.assert_not_called()
        self.share.get_share_root.assert_not_called()
        self.assertEqual(runtime.read_json(ledger.path)["cloud_items"], {})
        self.assertEqual(runtime.read_json(self.status)["reused"], 1)

    def test_interrupt_after_restore_then_resume_from_disk(self):
        drive, ledger = self.existing_task("a")
        ledger.forget("a")
        drive.get_quota.side_effect = [(5, n, 0) for n in (0, 5, 5, 5, 0)]
        drive.restore_share.return_value = {"file_id": "folder"}
        root = [{"id": "folder", "kind": "drive#folder"}]
        drive.list_files.side_effect = [root, [], self.remote, self.remote, self.remote, []]

        def interrupted():
            yield b"12"
            raise KeyboardInterrupt

        with patch.object(requests, "get") as get:
            response = get.return_value.__enter__.return_value
            response.status_code = 200
            response.iter_content.return_value = interrupted()
            self.assertEqual(cli.main(["resume"]), 130)
            drive.batch_delete.assert_not_called()
            stored = runtime.read_json(ledger.path)
            self.assertEqual(stored["cloud_items"]["a"]["drive_file_id"], "cloud-a")
            self.assertFalse(stored["restoring_share_ids"])
            response.status_code = 206
            response.headers = {"Content-Range": "bytes 2-4/5"}
            response.iter_content.return_value = [b"345"]
            with patch.object(runtime, "process_running", return_value=False):
                self.assertEqual(cli.main(["resume"]), 0)
            self.assertEqual(get.call_args.kwargs["headers"]["Range"], "bytes=2-")
        self.assertEqual(drive.restore_share.call_count, 1)
        self.assertEqual((self.out / "synthetic-a").read_bytes(), b"12345")
        drive.batch_delete.assert_called_once_with(["cloud-a"])

    def test_invalid_pending_record_cannot_delete(self):
        drive, ledger = self.existing_task("a")
        (self.out / "synthetic-a").write_bytes(b"12345")
        ledger.pending_delete_ids = ["unrelated"]
        ledger.save()
        self.assertEqual(cli.main(["resume"]), 1)
        self.assertEqual(runtime.read_json(self.status)["state"], "ledger_conflict")
        drive.batch_delete.assert_not_called()
        drive.restore_share.assert_not_called()

    def test_download_retries_transient_only(self):
        drive = MagicMock()
        drive.get_file.side_effect = [requests.Timeout(), OSError(28, "dummy-sensitive-value")]
        with patch.object(rolling.time, "sleep") as sleep:
            self.assertFalse(rolling.download(drive, "cloud", entry("a"), self.out, MagicMock(), MagicMock()))
        sleep.assert_called_once_with(2)
        self.assertEqual(drive.get_file.call_count, 2)
        self.assertFalse(rolling.retryable(ValueError("wrong_range")))
        self.assertTrue(rolling.retryable(RuntimeError("truncated")))

    def test_incomplete_quota_response_is_not_zero_usage(self):
        runtime.atomic_json(self.auth, self.session)
        drive = client.PikPakDriveClient(self.auth)
        with patch.object(drive, "api", return_value={"quota": {"limit": 10}}):
            with self.assertRaisesRegex(RuntimeError, "invalid_quota"):
                drive.get_quota()

    def test_immediate_cleanup_while_another_worker_runs(self):
        drive, ledger = self.existing_task("a", "b")
        deleted = threading.Event()
        drive.list_files.side_effect = lambda folder: list(self.remote)
        drive.get_quota.side_effect = lambda: (10, len(self.remote)*5, 0)

        def download(drive, cloud_id, item, out, board, logger):
            if cloud_id == "cloud-b" and not deleted.wait(2):
                return False
            (out / item["name"]).write_bytes(b"12345")
            return True

        def remove(ids):
            self.assertEqual(runtime.read_json(ledger.path)["pending_delete_ids"], ids)
            self.remote[:] = [f for f in self.remote if f["id"] not in ids]
            deleted.set()

        drive.batch_delete.side_effect = remove
        with patch.object(rolling, "download", side_effect=download):
            self.assertEqual(cli.main(["resume"]), 0)
        self.assertEqual([c.args[0] for c in drive.batch_delete.call_args_list], [["cloud-a"], ["cloud-b"]])

    def test_delete_interruption_then_replay_and_delayed_settlement(self):
        drive, ledger = self.existing_task("a")
        (self.out / "synthetic-a").write_bytes(b"12345")
        drive.get_quota.side_effect = [(5, 5, 0), (5, 5, 0), (5, 0, 0)]
        drive.list_files.side_effect = [self.remote, self.remote, self.remote, [], []]
        drive.batch_delete.side_effect = [requests.Timeout("dummy-sensitive-value"), {}]
        self.assertEqual(cli.main(["resume"]), 1)
        self.assertEqual(runtime.read_json(ledger.path)["pending_delete_ids"], ["cloud-a"])
        # Simulate exit of the first writer before invoking the CLI a second time.
        with patch.object(runtime, "process_running", return_value=False):
            self.assertEqual(cli.main(["resume"]), 0)
        self.assertEqual(drive.batch_delete.call_count, 2)
        self.assertEqual(runtime.read_json(ledger.path)["pending_delete_ids"], [])
        self.assertNotIn("dummy-sensitive-value", self.console.getvalue())
        drive.restore_share.assert_not_called()

    def test_batch_cleanup_restart_waits_for_whole_batch(self):
        drive, ledger = self.existing_task("a", "b")
        items = [entry("a"), entry("b")]
        for item in items:
            (self.out / item["name"]).write_bytes(b"12345")
        drive.list_files.return_value = self.remote
        drive.get_quota.return_value = (30, 20, 0)
        drive.batch_delete.side_effect = requests.Timeout()
        board = runtime.StatusBoard(None)
        logger = runtime.Logger()
        with self.assertRaisesRegex(RuntimeError, "cleanup_pending"):
            rolling.clean_verified_batch(drive, ledger, items, self.out, board, logger)

        drive.batch_delete.reset_mock(side_effect=True)
        drive.list_files.side_effect = lambda folder: [] if drive.batch_delete.called else self.remote
        drive.get_quota.return_value = (30, 15, 0)
        with self.assertRaisesRegex(RuntimeError, "cleanup_pending"):
            rolling.reconcile(drive, runtime.Ledger("account", "id", ""), items, [], self.out, board, logger)
        drive.batch_delete.assert_called_once_with(["cloud-a", "cloud-b"])
        self.assertEqual(runtime.read_json(ledger.path)["pending_delete_ids"], ["cloud-a", "cloud-b"])
        drive.get_quota.return_value = (30, 10, 0)
        rolling.reconcile(drive, runtime.Ledger("account", "id", ""), items, [], self.out, board, logger)
        self.assertEqual(drive.batch_delete.call_count, 1)
        self.assertFalse(runtime.read_json(ledger.path)["cloud_items"])

    def test_deleted_but_quota_not_settled_survives_restart(self):
        drive, ledger = self.existing_task("a")
        (self.out / "synthetic-a").write_bytes(b"12345")
        drive.list_files.side_effect = [self.remote] + [[]] * 13
        drive.get_quota.return_value = (5, 5, 0)
        self.assertEqual(cli.main(["resume"]), 1)
        self.assertEqual(runtime.read_json(self.status)["state"], "cleanup_pending")
        self.assertEqual(runtime.read_json(ledger.path)["pending_delete_ids"], ["cloud-a"])
        drive.get_quota.return_value = (5, 0, 0)
        with patch.object(runtime, "process_running", return_value=False):
            self.assertEqual(cli.main(["resume"]), 0)
        drive.batch_delete.assert_called_once_with(["cloud-a"])
        self.assertFalse(runtime.read_json(ledger.path)["cloud_items"])

    def test_resume_with_low_quota_target_requires_exact_usage_and_404(self):
        drive, ledger = self.existing_task("a", "b")
        for item in self.remote:
            (self.out / item["name"]).write_bytes(b"12345")
        ledger.pending_delete_ids = ["cloud-a"]
        ledger.cloud_items["a"]["quota_target"] = 6
        ledger.save()
        drive.list_files.return_value = self.remote[1:]
        missing = runtime.StageHTTPError("drive_api", MagicMock(status_code=404), "file_not_found")
        with patch.object(runtime, "process_running", return_value=False):
            for usage, error in [(8, missing), (7, None)]:
                drive.get_quota.return_value = (12, usage, 2)
                drive.get_file.side_effect = error
                self.assertEqual(cli.main(["resume"]), 1)
                self.assertEqual(runtime.read_json(self.status)["state"], "cleanup_pending")
                self.assertEqual(runtime.read_json(ledger.path)["pending_delete_ids"], ["cloud-a"])
                drive.batch_delete.assert_not_called()

            drive.get_file.side_effect = missing
            drive.list_files.side_effect = lambda folder: [] if drive.batch_delete.called else self.remote[1:]
            drive.get_quota.side_effect = lambda: (12, 2 if drive.batch_delete.called else 7, 2)
            self.assertEqual(cli.main(["resume"]), 0)
        drive.get_file.assert_called_with("cloud-a")
        drive.batch_delete.assert_called_once_with(["cloud-b"])
        drive.restore_share.assert_not_called()
        self.assertFalse(runtime.read_json(ledger.path)["cloud_items"])

    def test_reconcile_only_forgets_confirmed_missing_file(self):
        drive, ledger = self.existing_task("a")
        drive.list_files.return_value = []
        files = [entry("a")]
        for stage, error in (("auth_refresh", ""), ("captcha_init", "file_not_found"), ("drive_api", "")):
            drive.get_file.side_effect = runtime.StageHTTPError(stage, MagicMock(status_code=404), error)
            with self.assertRaises(runtime.StageHTTPError):
                rolling.reconcile(drive, ledger, files, files, self.out, runtime.StatusBoard(None), runtime.Logger())
            self.assertIn("a", runtime.read_json(ledger.path)["cloud_items"])
        drive.get_file.side_effect = runtime.StageHTTPError("drive_api", MagicMock(status_code=404), "file_not_found")
        rolling.reconcile(drive, ledger, files, files, self.out, runtime.StatusBoard(None), runtime.Logger())
        self.assertFalse(runtime.read_json(ledger.path)["cloud_items"])
        drive.batch_delete.assert_not_called()

    def test_pending_delete_requires_local_bytes(self):
        drive, ledger = self.existing_task("a")
        ledger.pending_delete_ids = ["cloud-a"]
        ledger.cloud_items["a"]["quota_target"] = 0
        ledger.save()
        self.assertEqual(cli.main(["resume"]), 1)
        drive.batch_delete.assert_not_called()
        drive.restore_share.assert_not_called()
        self.assertEqual(runtime.read_json(ledger.path)["pending_delete_ids"], ["cloud-a"])

    def test_restore_response_lost_blocks_resubmission(self):
        drive, ledger = self.existing_task("a")
        ledger.forget("a")
        drive.get_quota.return_value = (5, 0, 0)
        drive.list_files.return_value = []

        def lost_response(*args):
            self.assertEqual(runtime.read_json(ledger.path)["restoring_share_ids"], ["a"])
            raise requests.Timeout("dummy-sensitive-value")

        drive.restore_share.side_effect = lost_response
        self.assertEqual(cli.main(["resume"]), 1)
        with patch.object(runtime, "process_running", return_value=False):
            self.assertEqual(cli.main(["resume"]), 1)
        self.assertEqual(runtime.read_json(self.status)["state"], "restore_uncertain")
        self.assertEqual(drive.restore_share.call_count, 1)
        drive.batch_delete.assert_not_called()

    def test_get_retries_but_restore_timeout_is_not_replayed(self):
        runtime.atomic_json(self.auth, self.session)
        drive = client.PikPakDriveClient(self.auth)
        response = MagicMock(status_code=200)
        response.json.return_value = {"quota": {"limit": 20, "usage": 8}}
        with (patch.object(drive, "_ensure_token"), patch.object(drive, "get_captcha", return_value="mock"),
              patch.object(drive.sess, "request") as request, patch.object(client.time, "sleep")):
            drive.cred["access_token"] = "dummy-sensitive-value"
            request.side_effect = [requests.Timeout(), response, requests.ConnectionError()]
            self.assertEqual(drive.get_quota(), (20, 8, 0))
            with self.assertRaises(requests.ConnectionError):
                drive.restore_share("id", "", ["a"], [])
            self.assertEqual(request.call_count, 3)

    def test_status_aggregate_and_stale_warning(self):
        board = runtime.StatusBoard(self.status)
        board.update(state="downloading", quota={"free": "1.25 GB"}, reused=2, pending_delete=1)
        board.set_active("a", 1, 5, 1024)
        board.set_active("b", 2, 5, 2048)
        data = runtime.read_json(self.status)
        for item in data["active_downloads"].values():
            item.pop("speed_bps")
        summary = runtime.status_summary(data)
        self.assertIn("rate=3.00 KB/s", summary)
        self.assertIn("free=1.25 GB", summary)
        self.assertIn("reused=2 pending_delete=1", summary)
        data["updated_at"] = "2000-01-01 00:00:00"
        self.assertIn("stale snapshot", runtime.status_summary(data))

    def test_expiry_formats(self):
        for raw in ("2024-01-01T00:00:00Z", "2024-01-01T01:00:00+01:00",
                    "2024-01-01T00:00:00", 1704067200000, "1704067200000", 1704067200):
            self.assertEqual(client.parse_expires_at(raw), 1704067200)
        for raw in (None, "", "invalid"):
            self.assertEqual(client.parse_expires_at(raw), 0)

    def test_import_and_refresh(self):
        source = self.home / "export.json"
        runtime.atomic_json(source, self.session)
        self.assertEqual(cli.main(["login", str(source)]), 0)
        self.assertEqual(cli.main(["login", str(source)]), 2)
        drive = client.PikPakDriveClient(self.auth)
        self.assertEqual(drive.device_id, "a" * 32)
        with patch.object(drive.sess, "post") as post:
            post.return_value.status_code = 200
            post.return_value.json.return_value = dict(access_token="dummy-access", refresh_token="rotated",
                                                      expires_in=3600)
            drive._ensure_token()
        updated = runtime.read_json(self.auth)["credentials"]
        self.assertTrue(updated["refresh_token"] == "rotated")
        self.assertIsInstance(updated["expires_at"], int)
        self.assertNotIn("dummy", self.console.getvalue())
        with self.assertRaises(ValueError):
            client.validate_auth(dict(self.session, client_id="desktop"))

    def test_budget_and_packing(self):
        mb = 1024**2
        self.assertEqual(rolling.batch_budget(6144*mb, 1280*mb, 350, 5), 4514*mb)
        self.assertEqual(rolling.batch_budget(6144*mb, 0, 350, 5), 5120*mb)
        self.assertEqual(rolling.batch_budget(1, 2, 0, 5), 0)
        items = [entry("a", 8), entry("b", 4), entry("b", 1), entry("c", 2)]
        self.assertEqual(rolling.pack_batch(items, 6, 3), [items[1], items[3]])
        self.assertEqual(rolling.pack_batch(items, 8, 1), [items[0]])

    def test_local_bytes_and_partial(self):
        files = [entry("a"), entry("b"), entry("c")]
        (self.out / files[0]["name"]).write_bytes(b"12345")
        (self.out / "synthetic-b.part").write_bytes(b"12")
        (self.out / "synthetic-c.part").write_bytes(b"12345")
        self.assertEqual(rolling.local_state(self.out, files), (10, [files[1]]))
        self.assertTrue((self.out / "synthetic-c").is_file())
        with self.assertRaises(FileExistsError):
            rolling.local_state(self.out, [entry("a", 4)])
        with self.assertRaises(ValueError):
            rolling.safe_dest_path(self.out, ["..", "escape"], "x")

    def test_redaction(self):
        secret = "dummy-sensitive-value"
        for exc in (OSError(32, secret, secret), RuntimeError("API " + secret),
                    requests.ConnectionError(secret), ValueError(secret)):
            self.assertNotIn(secret, runtime.safe_err_label(exc))
        with self.assertRaises(SystemExit):
            cli.main(["run", "id", "--out", "out", "--workers", secret])
        runtime.StatusBoard(self.status).update(state=secret, last_event=secret)
        self.assertEqual(cli.main(["status", "--status", str(self.status)]), 0)
        self.assertNotIn(secret, self.console.getvalue())

    def test_existing_pid_and_lock_block_writes(self):
        runtime.atomic_json(self.task, dict(share="id", legacy_pids=[os.getpid()], out=str(self.out)))
        original = self.task.read_bytes()
        with patch.object(cli, "PikPakDriveClient") as drive:
            self.assertEqual(cli.main(["resume"]), 3)
            drive.assert_not_called()
        self.assertEqual(original, self.task.read_bytes())
        self.assertFalse(self.status.exists())
        self.assertFalse(self.log.exists())
        with runtime.single_writer(self.status, {}):
            with self.assertRaises(runtime.BusyError), runtime.single_writer(self.status, {}):
                self.fail("second writer admitted")
        runtime.StatusBoard(self.status).update(state="downloading")
        with self.assertRaises(runtime.BusyError), runtime.single_writer(self.status, {}):
            self.fail("live status ignored")

    def test_multiple_legacy_writers_and_stale_snapshot(self):
        runtime.atomic_json(self.task, dict(share="id", legacy_pids=[101, 102],
                                           status=str(self.status), out=str(self.out)))
        runtime.StatusBoard(self.status).update(state="downloading", pid=101)
        with patch.object(runtime, "process_running", return_value=True):
            self.assertEqual(cli.main(["status"]), 0)
            self.assertIn("multiple legacy writers", self.console.getvalue())
        with patch.object(runtime, "process_running", side_effect=lambda pid: pid == 102):
            self.assertEqual(cli.main(["resume", "--status", str(self.home / "other.json")]), 3)
            self.assertFalse(self.log.exists())

    def test_range_rejection_preserves_part(self):
        part = self.out / "sample.part"
        part.write_bytes(b"12")
        with patch.object(requests, "get") as get:
            response = get.return_value.__enter__.return_value
            for code in (200, 206):
                response.status_code = code
                response.headers = {"Content-Range": "bytes 0-4/5"}
                with self.assertRaises(ValueError):
                    rolling.fetch_range("mock", part, 5, MagicMock(), "item")
                self.assertEqual(part.read_bytes(), b"12")

    def test_restore_excludes_old_root_file_and_conflicting_hash(self):
        drive = MagicMock()
        drive.restore_share.return_value = {"file_id": "folder"}
        folder = {"id": "folder", "kind": "drive#folder"}
        old = dict(entry("a"), id="old", kind="drive#file")
        other = dict(entry("b"), id="other", kind="drive#file", hash="unexpected")
        drive.list_files.side_effect = [[folder, old], []] + [[old, other]] * 30
        ledger = runtime.Ledger("account", "share", "")
        with patch.object(rolling.time, "sleep"):
            rolling.restore_batch(drive, "share", "", [entry("a"), dict(entry("b"), hash="expected")], ledger)
        self.assertFalse(ledger.cloud_items)
        self.assertEqual(ledger.restoring_share_ids, ["a", "b"])

    def test_restore_does_not_claim_ledger_id_missing_from_initial_listing(self):
        drive, ledger = self.existing_task("old")
        folder = {"id": "folder", "kind": "drive#folder"}
        item = entry("new")
        old = dict(self.remote[0], name=item["name"])
        new = dict(old, id="cloud-new")
        drive.restore_share.return_value = {"file_id": "folder"}
        drive.list_files.side_effect = [[folder], [], [old], [old, new]]
        rolling.restore_batch(drive, "id", "", [item], ledger)
        self.assertEqual(ledger.cloud_items["old"]["drive_file_id"], "cloud-old")
        self.assertEqual(ledger.cloud_items["new"]["drive_file_id"], "cloud-new")
        self.assertFalse(ledger.restoring_share_ids)
        drive.batch_delete.assert_not_called()

    def test_conflicting_remote_hash_blocks_reuse_and_cleanup(self):
        drive, ledger = self.existing_task("a")
        item = dict(entry("a"), hash="expected")
        drive.list_files.return_value = [dict(self.remote[0], hash="different")]
        for pending in [[item], []]:
            if not pending:
                (self.out / item["name"]).write_bytes(b"12345")
            with self.assertRaisesRegex(RuntimeError, "ledger_conflict"):
                rolling.reconcile(drive, ledger, [item], pending, self.out, runtime.StatusBoard(None), runtime.Logger())
        drive.batch_delete.assert_not_called()
        self.assertFalse(ledger.pending_delete_ids)

    def test_ambiguous_new_copies_excluded(self):
        drive = MagicMock()
        drive.restore_share.return_value = {"file_id": "folder"}
        copies = [dict(entry("a"), id=fid, kind="drive#file") for fid in ("x", "y")]
        drive.list_files.side_effect = [[{"id": "folder", "kind": "drive#folder"}], []] + [copies]*30
        ledger = runtime.Ledger("account", "share", "")
        with patch.object(rolling.time, "sleep"):
            rolling.restore_batch(drive, "share", "", [entry("a")], ledger)
        self.assertEqual(ledger.cloud_items, {})
        self.assertEqual(ledger.restoring_share_ids, ["a"])
        drive.batch_delete.assert_not_called()

    def test_two_batches_with_distinct_restore_folders(self):
        runtime.atomic_json(self.auth, self.session)
        drive = self.enterContext(patch.object(cli, "PikPakDriveClient")).return_value
        drive.account_id.return_value = "account"
        share = self.enterContext(patch.object(cli, "PikPakShareClient")).return_value
        share.get_share_root.return_value = {"files": [entry("a"), entry("b")]}
        drive.get_quota.side_effect = [(5, 0, 0), (5, 5, 0), (5, 5, 0), (5, 0, 0)] * 2
        drive.restore_share.side_effect = [{"file_id": "one"}, {"file_id": "two"}]
        root = [dict(kind="drive#folder", id=fid) for fid in ("one", "two")]
        first = [dict(entry("a"), id="new-a", kind="drive#file")]
        second = [dict(entry("b"), id="new-b", kind="drive#file")]
        drive.list_files.side_effect = [root, [], [], first, first, [], root, [], [], second, second, []]
        drive.get_file.return_value = {"web_content_link": "mock"}
        get = self.enterContext(patch.object(requests, "get"))
        response = get.return_value.__enter__.return_value
        response.status_code = 200
        response.iter_content.return_value = [b"12345"]
        self.assertEqual(cli.main(["run", "id", "--out", str(self.out), "--reserve-mb", "0"]), 0)
        self.assertEqual([c.args[0] for c in drive.batch_delete.call_args_list], [["new-a"], ["new-b"]])
        status = runtime.read_json(self.status)
        self.assertEqual((status["state"], status["done_files"], status["done_bytes"]), ("done", 2, 10))
        self.assertEqual(drive.restore_share.call_count, 2)

    def test_legacy_resume_and_verified_deletion(self):
        files = [entry("a"), entry("b"), entry("c")]
        runtime.atomic_json(self.auth, self.session)
        runtime.atomic_json(self.manifest, dict(share_id="id", files=files))
        runtime.atomic_json(self.task, dict(share="id", workers=3, out=str(self.out)))
        (self.out / "synthetic-a").write_bytes(b"12345")
        (self.out / "synthetic-b.part").write_bytes(b"12")
        drive = self.enterContext(patch.object(cli, "PikPakDriveClient")).return_value
        drive.account_id.return_value = "account"
        share = self.enterContext(patch.object(cli, "PikPakShareClient")).return_value
        share.get_share_root.return_value = {"pass_code_token": "dummy-sensitive-value"}
        drive.get_quota.side_effect = [(6*1024**3, used, 50) for used in (100, 110, 110, 105)]
        folder = [{"kind": "drive#folder", "id": "folder"}]
        old = [dict(entry("b"), id="existing", kind="drive#file")]
        new = [dict(f, id="cloud-" + f["id"], kind="drive#file") for f in files[1:]]
        drive.list_files.side_effect = [folder, old, old + new, old + new, old + new[1:], old + new[1:]]
        drive.restore_share.return_value = {"file_id": "folder"}

        def link(fid):
            if fid == "cloud-c":
                raise OSError(32, "dummy-sensitive-value", "synthetic-c")
            return {"web_content_link": "mock"}

        drive.get_file.side_effect = link
        self.enterContext(patch.object(rolling.time, "sleep"))
        get = self.enterContext(patch.object(requests, "get"))
        response = get.return_value.__enter__.return_value
        response.status_code = 206
        response.headers = {"Content-Range": "bytes 2-4/5"}
        response.iter_content.return_value = [b"345"]
        result = cli.main(["resume", "--auth", str(self.auth), "--manifest", str(self.manifest),
                           "--status", str(self.status), "--out", str(self.out), "--log", str(self.log)])
        self.assertEqual(result, 1)
        self.assertEqual(get.call_args.kwargs["headers"]["Range"], "bytes=2-")
        self.assertEqual((self.out / "synthetic-b").read_bytes(), b"12345")
        drive.batch_delete.assert_called_once_with(["cloud-b"])
        self.assertEqual(runtime.read_json(self.status)["failed_count"], 1)
        self.assertEqual(runtime.read_json(self.task)["workers"], 3)
        for output in (self.console.getvalue(), self.log.read_text(), self.status.read_text()):
            self.assertTrue("synthetic-" not in output and "dummy-sensitive-value" not in output)
        cli.set_prevent_sleep.assert_called_with(False)

    def test_stage_http_error_labels_and_cooling_down_status(self):
        resp400 = MagicMock(status_code=400)
        self.assertEqual(
            runtime.safe_err_label(runtime.StageHTTPError("captcha_init", resp400, "aborted", 10)),
            "captcha_init:HTTP_400:aborted:c10",
        )
        self.assertEqual(
            runtime.safe_err_label(runtime.StageHTTPError("drive_api", resp400, "captcha_invalid", 9)),
            "drive_api:HTTP_400:captcha_invalid:c9",
        )
        self.assertEqual(
            runtime.safe_err_label(runtime.StageHTTPError("direct_download", resp400)),
            "direct_download:HTTP_400",
        )
        unsafe = runtime.StageHTTPError("evil_stage", resp400, "dummy-sensitive-value", True)
        label = runtime.safe_err_label(unsafe)
        self.assertEqual(label, "HTTP_400")
        self.assertNotIn("dummy-sensitive-value", label)
        board = runtime.StatusBoard(self.status)
        board.update(state="cooling_down")
        self.assertIn("cooling_down", runtime.status_summary(runtime.read_json(self.status)))

    def test_captcha_init_retries_400_and_prunes_expired_cache(self):
        runtime.atomic_json(self.auth, self.session)
        drive = client.PikPakDriveClient(self.auth)
        drive._cap_cache["stale"] = ("old-tok", 1.0)
        bad = MagicMock(status_code=400)
        bad.json.return_value = {"error": "aborted", "error_code": 10}
        good = MagicMock(status_code=200)
        good.json.return_value = {"captcha_token": "fresh-tok", "expires_in": 300}
        with patch.object(drive.sess, "post", side_effect=[bad, good]) as post, \
                patch.object(client.time, "sleep") as sleep:
            self.assertEqual(drive.get_captcha("GET:/drive/v1/files/x"), "fresh-tok")
        self.assertEqual(post.call_count, 2)
        sleep.assert_called_once_with(5)
        self.assertNotIn("stale", drive._cap_cache)
        challenge = MagicMock(status_code=200)
        challenge.json.return_value = {"url": "https://example.invalid/challenge"}
        with patch.object(drive.sess, "post", return_value=challenge) as post:
            with self.assertRaisesRegex(RuntimeError, "captcha_interactive_challenge_required"):
                drive.get_captcha("GET:/drive/v1/files/y", force=True)
            self.assertEqual(post.call_count, 1)

    def test_drive_api_retries_400_codes_and_tags_failure(self):
        runtime.atomic_json(self.auth, self.session)
        drive = client.PikPakDriveClient(self.auth)
        drive.cred["access_token"] = "dummy-access"
        c9 = MagicMock(status_code=400)
        c9.json.return_value = {"error": "verify_failed", "error_code": 9}
        c10 = MagicMock(status_code=400)
        c10.json.return_value = {"error": "aborted", "error_code": 10}
        c16 = MagicMock(status_code=400)
        c16.json.return_value = {"error": "token_expired", "error_code": 16}
        ok = MagicMock(status_code=200, content=b"{}")
        ok.json.return_value = {"web_content_link": "fresh"}
        with patch.object(drive, "_ensure_token") as refresh, \
                patch.object(drive, "get_captcha", return_value="tok") as cap, \
                patch.object(drive.sess, "request", side_effect=[c9, c10, c16, ok]), \
                patch.object(client.time, "sleep"):
            self.assertEqual(drive.get_file("f1"), {"web_content_link": "fresh"})
        self.assertTrue(any(c.kwargs.get("force") is True for c in refresh.call_args_list))
        self.assertEqual(cap.call_count, 4)

        bad_post = MagicMock(status_code=400)
        bad_post.json.return_value = {"error": "invalid_argument", "error_code": 3}
        with patch.object(drive, "_ensure_token"), \
                patch.object(drive, "get_captcha", return_value="tok"), \
                patch.object(drive.sess, "request", return_value=bad_post) as req, \
                patch.object(client.time, "sleep"):
            with self.assertRaises(runtime.StageHTTPError) as ctx:
                drive.restore_share("s", "", ["a"], [])
            self.assertEqual(req.call_count, 1)
            self.assertEqual(runtime.safe_err_label(ctx.exception), "drive_api:HTTP_400:invalid_argument:c3")

    def test_direct_download_400_retries_with_fresh_link(self):
        drive = MagicMock()
        drive.get_file.side_effect = [{"web_content_link": "link1"}, {"web_content_link": "link2"}]
        (self.out / "synthetic-a.part").write_bytes(b"12")
        bad = MagicMock(status_code=400)
        good = MagicMock(status_code=206, headers={"Content-Range": "bytes 2-4/5"})
        good.iter_content.return_value = [b"345"]
        logger = MagicMock()
        with patch.object(requests, "get") as get, patch.object(rolling.time, "sleep") as sleep:
            get.return_value.__enter__.side_effect = [bad, good]
            self.assertTrue(rolling.download(drive, "cloud-a", entry("a"), self.out, MagicMock(), logger))
        self.assertEqual(drive.get_file.call_count, 2)
        sleep.assert_called_once_with(2)
        self.assertEqual((self.out / "synthetic-a").read_bytes(), b"12345")
        self.assertTrue(any("direct_download:HTTP_400" in c.args[0] for c in logger.log.call_args_list))

    def test_batch_400_enters_cooldown_reuses_cloud_and_recovers(self):
        drive, ledger = self.existing_task("a")
        drive.list_files.side_effect = [self.remote, self.remote, self.remote, []]
        drive.get_quota.side_effect = [(5, 5, 0), (5, 5, 0), (5, 5, 0), (5, 0, 0)]
        err400 = runtime.StageHTTPError("drive_api", MagicMock(status_code=400), "aborted", 10)
        drive.get_file.side_effect = [err400] * 8 + [{"web_content_link": "fresh"}]
        with patch.object(requests, "get") as get, patch.object(rolling.time, "sleep") as sleep:
            response = get.return_value.__enter__.return_value
            response.status_code = 200
            response.iter_content.return_value = [b"12345"]
            self.assertEqual(cli.main(["resume"]), 0)
        drive.restore_share.assert_not_called()
        drive.batch_delete.assert_called_once_with(["cloud-a"])
        self.assertEqual((self.out / "synthetic-a").read_bytes(), b"12345")
        self.assertIn("COOLDOWN | wait=300s", self.console.getvalue())
        self.assertIn("drive_api:HTTP_400:aborted:c10", self.console.getvalue())
        self.assertEqual([c.args[0] for c in sleep.call_args_list], [2, 4, 8, 16, 30, 30, 30] + [30] * 10)

    def test_hard_errors_pause_without_cooldown(self):
        for exc in (
            ValueError("wrong_range"),
            OSError(28, "no space"),
            RuntimeError("captcha_interactive_challenge_required"),
            runtime.StageHTTPError("auth_refresh", MagicMock(status_code=400), "invalid_grant"),
        ):
            self.assertFalse(rolling.retryable(exc))
        drive, _ = self.existing_task("a")
        drive.list_files.return_value = self.remote
        drive.get_quota.return_value = (5, 5, 0)
        drive.get_file.side_effect = RuntimeError("captcha_interactive_challenge_required")
        with patch.object(rolling.time, "sleep") as sleep:
            self.assertEqual(cli.main(["resume"]), 1)
        sleep.assert_not_called()
        self.assertEqual(runtime.read_json(self.status)["state"], "paused_errors")
        self.assertNotIn("COOLDOWN", self.console.getvalue())

    def test_clean_verified_progressive_poll_delays(self):
        self.assertEqual(sum(rolling.CLEAN_POLL_DELAYS), 120)
        drive, ledger = self.existing_task("a")
        (self.out / "synthetic-a").write_bytes(b"12345")
        drive.list_files.side_effect = [self.remote] + [[]] * 5
        drive.get_quota.side_effect = [(5, 5, 0), (5, 5, 0), (5, 5, 0), (5, 5, 0), (5, 0, 0)]
        with patch.object(rolling.time, "sleep") as sleep:
            self.assertEqual(cli.main(["resume"]), 0)
        self.assertEqual([c.args[0] for c in sleep.call_args_list], [2, 2, 4])
        self.assertFalse(runtime.read_json(ledger.path)["cloud_items"])

    def test_drive_api_daily_limit_does_not_retry_or_refresh(self):
        runtime.atomic_json(self.auth, self.session)
        drive = client.PikPakDriveClient(self.auth)
        drive.cred["access_token"] = "dummy-access"
        limit_resp = MagicMock(status_code=400)
        limit_resp.json.return_value = {"error": "daily_download_size_exceeded", "error_code": 3}
        with patch.object(drive, "_ensure_token") as refresh, \
                patch.object(drive, "get_captcha", return_value="tok") as cap, \
                patch.object(drive.sess, "request", return_value=limit_resp) as req, \
                patch.object(client.time, "sleep") as sleep:
            with self.assertRaises(runtime.StageHTTPError) as ctx:
                drive.get_file("f1")
        self.assertEqual(req.call_count, 1)
        self.assertEqual(cap.call_count, 1)
        self.assertFalse(any(c.kwargs.get("force") is True for c in refresh.call_args_list))
        sleep.assert_not_called()
        self.assertEqual(
            runtime.safe_err_label(ctx.exception),
            "drive_api:HTTP_400:daily_download_size_exceeded:c3",
        )
        for status, code in [(401, 16), (429, 10), (503, 9)]:
            with self.subTest(status=status), patch.object(drive, "_ensure_token") as refresh, \
                    patch.object(drive, "get_captcha"), patch.object(client.time, "sleep") as sleep, \
                    patch.object(drive.sess, "request") as req:
                req.return_value.status_code = status
                req.return_value.json.return_value = {"error": "daily_download_size_exceeded", "error_code": code}
                with self.assertRaises(runtime.StageHTTPError):
                    drive.get_file("f1")
                self.assertEqual(req.call_count, 1)
                refresh.assert_called_once_with(force=False)
                sleep.assert_not_called()

    def test_daily_limit_waits_hourly_probes_single_item_and_recovers(self):
        drive, ledger = self.existing_task("a", "b")
        remote_both = [
            {"id": "cloud-a", "name": "synthetic-a", "size": "5", "kind": "drive#file"},
            {"id": "cloud-b", "name": "synthetic-b", "size": "5", "kind": "drive#file"},
        ]
        remote_b = [{"id": "cloud-b", "name": "synthetic-b", "size": "5", "kind": "drive#file"}]
        drive.list_files.side_effect = [
            remote_both,  # batch 1 reconcile (a, b)
            remote_both,  # batch 2 reconcile after 1st hourly wait
            remote_both,  # batch 3 reconcile after 2nd hourly wait
            remote_both, remote_b,     # clean a
            remote_b,                  # batch 4 reconcile (b)
            remote_b, [],              # clean b
        ]
        drive.get_quota.side_effect = [
            (20, 10, 0),  # batch 1 pre-download
            (20, 10, 0),  # batch 2 pre-download (probe 1)
            (20, 10, 0),  # batch 3 pre-download (probe 2)
            (20, 10, 0), (20, 5, 0),   # clean a
            (20, 5, 0),                # batch 4 pre-download (b)
            (20, 5, 0), (20, 0, 0),    # clean b
        ]
        limit_err = runtime.StageHTTPError(
            "drive_api", MagicMock(status_code=400), "daily_download_size_exceeded", 3
        )
        drive.get_file.side_effect = [
            limit_err,
            limit_err,
            {"web_content_link": "link-a"},
            {"web_content_link": "link-b"},
        ]
        with patch.object(requests, "get") as get, patch.object(rolling.time, "sleep") as sleep:
            response = get.return_value.__enter__.return_value
            response.status_code = 200
            response.iter_content.return_value = [b"12345"]
            self.assertEqual(cli.main(["resume", "--workers", "1"]), 0)
        self.assertEqual(drive.get_file.call_count, 4)
        self.assertEqual((self.out / "synthetic-a").read_bytes(), b"12345")
        self.assertEqual((self.out / "synthetic-b").read_bytes(), b"12345")
        self.assertEqual(self.console.getvalue().count("DAILY_LIMIT_WAIT | wait=3600s"), 2)
        self.assertEqual(len(sleep.call_args_list), 240)
        board = runtime.StatusBoard(self.status)
        board.update(state="daily_limit_wait")
        self.assertIn("daily_limit_wait", runtime.status_summary(runtime.read_json(self.status)))

    def test_estimate_daily_cap_from_logs_and_fallback(self):
        empty = self.home / "no_logs"
        empty.mkdir()
        self.assertEqual(runtime.estimate_daily_cap(empty), (runtime.DEFAULT_DAILY_CAP_BYTES, 0))

        logs = self.home / "cap_logs"
        logs.mkdir()
        (logs / "run_20261219_221522.log").write_text(
            "[02:16:45] LOCAL | done=21.37 GB/233.95 GB pending=139 failed=1\n"
            "[02:16:57] PAUSED | no verified downloads, cloud items retained\n",
            encoding="utf-8",
        )
        (logs / "run_20261220_201252.log").write_text(
            "[00:59:20] LOCAL | done=41.21 GB/233.95 GB pending=108 failed=0\n"
            "[01:12:33] item_x | attempt=1 | drive_api:HTTP_400:daily_download_size_exceeded:c3\n"
            "[01:24:27] LOCAL | done=42.82 GB/233.95 GB pending=103 failed=3\n"
            "[01:24:42] item_y | attempt=1 | drive_api:HTTP_400:daily_download_size_exceeded:c3\n",
            encoding="utf-8",
        )
        (logs / "run_20261221_014244.log").write_text(
            "[01:42:50] LOCAL | done=42.82 GB/233.95 GB pending=106 failed=0\n"
            "[01:42:52] DAILY_LIMIT_WAIT | wait=3600s\n",
            encoding="utf-8",
        )
        # Multi-day span (>24h cumulative elapsed) must be excluded instead of inflating daily cap.
        (logs / "run_20261221_014506.log").write_text(
            "[17:56:58] LOCAL | done=42.82 GB/233.95 GB pending=106 failed=0\n"
            "[03:57:06] LOCAL | done=58.35 GB/233.95 GB pending=89 failed=0\n"
            "[16:58:33] AUTH_REFRESH | OK\n"
            "[21:36:50] LOCAL | done=69.44 GB/233.95 GB pending=79 failed=0\n"
            "[15:51:23] AUTH_REFRESH | OK\n"
            "[21:50:52] LOCAL | done=92.50 GB/233.95 GB pending=61 failed=0\n"
            "[21:51:03] DAILY_LIMIT_WAIT | wait=3600s\n",
            encoding="utf-8",
        )
        cap, count = runtime.estimate_daily_cap(logs)
        self.assertEqual(count, 1)
        self.assertAlmostEqual(cap / (1024**3), 21.45, places=2)

    def test_enqueue_and_status_shows_queued_count(self):
        self.existing_task("a")
        task = runtime.read_json(self.task)
        task.update(auth=str(self.auth), manifest=str(self.manifest), status=str(self.status), log=str(self.log))
        runtime.atomic_json(self.task, task)
        runtime.StatusBoard(self.status).update(state="downloading", done_files=0, total_files=1, done_bytes=0, total_bytes=5)
        out_b = self.home / "out_b"
        out_c = self.home / "out_c"
        self.assertEqual(cli.main(["enqueue", "id", "--out", str(self.out)]), 2)
        with patch.object(cli, "PikPakShareClient") as share_cls:
            root_b = {"title": "lbl_b", "files": [entry("b1", 10)]}
            root_c = {"title": "lbl_c", "files": [entry("c1", 20)]}
            share_cls.return_value.get_share_root.side_effect = [root_b, root_c]
            self.assertEqual(cli.main(["enqueue", "share_b", "--out", str(out_b), "--workers", "3"]), 0)
            self.assertEqual(cli.main(["enqueue", "share_c", "--out", str(out_c), "--preempt"]), 0)
            self.assertEqual(share_cls.return_value.get_share_root.call_count, 2)
        items = runtime.read_queue()
        self.assertEqual([x["share"] for x in items], ["share_c", "share_b"])
        self.assertEqual([x["label"] for x in items], ["lbl_c", "lbl_b"])
        self.assertTrue(Path(items[0]["manifest"]).exists())
        self.assertTrue(Path(items[1]["manifest"]).exists())
        self.assertEqual(items[0]["auth"], str(self.auth))
        self.assertNotEqual(items[0]["status"], str(self.status))
        self.assertNotIn("queue_", Path(items[0]["log"]).stem.replace("queue_share_c", ""))
        self.assertTrue(items[0]["preempt"])
        self.assertFalse(items[1]["preempt"])
        self.assertEqual(cli.main(["status"]), 0)
        output = self.console.getvalue()
        self.assertIn("queued=2", output)
        self.assertIn("files=1 size=20.00 B", output)
        self.assertNotIn("share_b", output)
        self.assertNotIn("share_c", output)
        self.assertNotIn("lbl_b", output)
        self.assertNotIn("lbl_c", output)

    def test_preempt_drains_existing_cloud_items_runs_new_then_resumes_original(self):
        files_a = [entry("a"), entry("b")]
        files_b = [entry("x")]
        out_b = self.home / "out_b"
        manifest_b = self.home / "manifest_b.json"
        status_b = self.home / "status_b.json"
        log_b = self.home / "queue_b.log"
        runtime.atomic_json(self.auth, self.session)
        runtime.atomic_json(self.manifest, dict(share_id="share_a", files=files_a))
        runtime.atomic_json(manifest_b, dict(share_id="share_b", files=files_b))
        runtime.atomic_json(self.task, dict(
            share="share_a", out=str(self.out), auth=str(self.auth),
            manifest=str(self.manifest), status=str(self.status), log=str(self.log),
            workers=1, reserve_mb=0,
        ))
        ledger_a = runtime.Ledger("account", "share_a", "")
        ledger_a.restore_folder_id = "folder_a"
        ledger_a.cloud_items["a"] = dict(restore_folder_id="folder_a", size=5, drive_file_id="cloud-a")
        ledger_a.save()

        self.assertEqual(cli.main([
            "enqueue", "share_b", "--out", str(out_b), "--manifest", str(manifest_b),
            "--status", str(status_b), "--log", str(log_b), "--workers", "1", "--reserve-mb", "0", "--preempt",
        ]), 0)

        drive = self.enterContext(patch.object(cli, "PikPakDriveClient")).return_value
        drive.account_id.return_value = "account"
        drive.get_file.return_value = {"web_content_link": "mock"}
        share = self.enterContext(patch.object(cli, "PikPakShareClient")).return_value
        share.get_share_root.return_value = {"pass_code_token": "tok"}
        self.enterContext(patch.object(rolling.time, "sleep"))

        cloud = {"folder_a": [dict(files_a[0], id="cloud-a", kind="drive#file")], "folder_x": [], "folder_b": []}
        events = []

        def list_files(parent_id=""):
            if not parent_id:
                return [{"id": fid, "kind": "drive#folder"} for fid in cloud]
            return list(cloud[parent_id])

        def get_quota():
            used = sum(int(f["size"]) for rows in cloud.values() for f in rows)
            return (10, used, 0)

        def restore_share(sid, tok, fids, anc):
            events.append(("restore", sid, list(fids)))
            if sid == "share_b":
                cloud["folder_x"].append(dict(files_b[0], id="cloud-x", kind="drive#file"))
                return {"file_id": "folder_x"}
            cloud["folder_b"].append(dict(files_a[1], id="cloud-b", kind="drive#file"))
            return {"file_id": "folder_b"}

        def batch_delete(ids):
            events.append(("delete", list(ids)))
            for fid in cloud:
                cloud[fid] = [f for f in cloud[fid] if f["id"] not in ids]

        drive.list_files.side_effect = list_files
        drive.get_quota.side_effect = get_quota
        drive.restore_share.side_effect = restore_share
        drive.batch_delete.side_effect = batch_delete

        with patch.object(requests, "get") as get:
            response = get.return_value.__enter__.return_value
            response.status_code = 200
            response.iter_content.side_effect = lambda _: iter([b"12345"])
            self.assertEqual(cli.main(["resume"]), 0)

        self.assertEqual(events, [
            ("delete", ["cloud-a"]),
            ("restore", "share_b", ["x"]),
            ("delete", ["cloud-x"]),
            ("restore", "share_a", ["b"]),
            ("delete", ["cloud-b"]),
        ])
        self.assertFalse(self.queue.exists())
        self.assertEqual(runtime.read_json(self.task)["share"], "share_a")
        self.assertEqual(runtime.read_json(self.status)["state"], "done")
        self.assertEqual(runtime.read_json(status_b)["state"], "done")
        self.assertEqual((self.out / "synthetic-a").read_bytes(), b"12345")
        self.assertEqual((self.out / "synthetic-b").read_bytes(), b"12345")
        self.assertEqual((out_b / "synthetic-x").read_bytes(), b"12345")

    def test_configure_preserves_optional_local_label(self):
        saved = dict(
            share="share_a", out=str(self.out), auth=str(self.auth),
            manifest=str(self.manifest), status=str(self.status), log=str(self.log),
            workers=2, label="local-only-label",
        )
        task, _, _ = cli.configure(cli._resume_args(), saved)
        self.assertEqual(task["label"], "local-only-label")

    def test_preempt_crash_recovery_dedups_queue(self):
        task_a = dict(share="share_a", out=str(self.out))
        task_b = dict(share="share_b", out=str(self.home / "out_b"))
        # Crash after Step 1: task.json=A, queue=[B(preempt), A]
        runtime.atomic_json(self.task, task_a)
        runtime.write_queue([dict(task_b, preempt=True), task_a])
        nxt = runtime.transition_queue(task_a, preempt_only=True)
        self.assertEqual(nxt, dict(task_b, preempt=True))
        self.assertEqual(runtime.read_json(self.task), dict(task_b, preempt=True))
        self.assertEqual(runtime.read_queue(), [task_a])
        # Crash after Step 2: task.json=B(preempt), queue=[B(preempt), A]
        runtime.write_queue([dict(task_b, preempt=True), task_a])
        self.assertFalse(runtime.has_preempt_task(dict(task_b, preempt=True)))
        back = runtime.transition_queue(dict(task_b, preempt=True), preempt_only=False)
        self.assertEqual(back, task_a)
        self.assertEqual(runtime.read_json(self.task), task_a)
        self.assertFalse(self.queue.exists())

    def test_multiple_preempt_tasks_do_not_yield_to_larger_preempt(self):
        def mk(name, size, **extra):
            mp = self.home / f"mp_{name}.json"
            runtime.atomic_json(mp, {"share_id": name, "files": [entry(name, size)]})
            return dict(share=name, out=str(self.home / f"op_{name}"), manifest=str(mp),
                        status=str(self.home / f"sp_{name}.json"), **extra)

        small = mk("small", 30, preempt=True)
        mid = mk("mid", 57, preempt=True)
        big = mk("big", 42000, preempt=True)
        main = mk("main", 137000)
        runtime.write_queue([small, mid, big, main])
        # Main yields to smallest preempt (small)
        self.assertTrue(runtime.has_preempt_task(main))
        cur = runtime.transition_queue(main, preempt_only=True)
        self.assertEqual(cur["share"], "small")
        self.assertTrue(cur["preempt"])
        # Small MUST NOT yield to larger mid or big preempt tasks!
        self.assertFalse(runtime.has_preempt_task(cur))
        self.assertIsNone(runtime.transition_queue(cur, preempt_only=True))
        # Finishing small advances to mid, then big, then main
        order = []
        while True:
            nxt = runtime.transition_queue(cur, preempt_only=False)
            if nxt is None:
                break
            order.append(nxt["share"])
            self.assertFalse(runtime.has_preempt_task(nxt))
            cur = nxt
        self.assertEqual(order, ["mid", "big", "main"])
        # Adding a tiny preempt while big runs DOES preempt big, preserving big ahead of main
        tiny = mk("tiny", 5, preempt=True)
        big_active = dict(big, preempt=True)
        runtime.write_queue([tiny, main])
        self.assertTrue(runtime.has_preempt_task(big_active))
        cur2 = runtime.transition_queue(big_active, preempt_only=True)
        self.assertEqual(cur2["share"], "tiny")
        nxt2 = runtime.transition_queue(cur2, preempt_only=False)
        self.assertEqual(nxt2["share"], "big")
        self.assertEqual([x["share"] for x in runtime.read_queue()], ["main"])

    def test_failed_preempt_task_does_not_skip_back(self):
        task_a = dict(
            share="share_a", out=str(self.out), auth=str(self.auth),
            manifest=str(self.manifest), status=str(self.status), log=str(self.log),
            workers=1, reserve_mb=0,
        )
        out_b = self.home / "out_b"
        manifest_b = self.home / "manifest_b.json"
        status_b = self.home / "status_b.json"
        log_b = self.home / "queue_b.log"
        runtime.atomic_json(self.auth, self.session)
        runtime.atomic_json(self.manifest, dict(share_id="share_a", files=[entry("a")]))
        runtime.atomic_json(manifest_b, dict(share_id="share_b", files=[entry("x")]))
        runtime.atomic_json(self.task, task_a)
        self.assertEqual(cli.main([
            "enqueue", "share_b", "--out", str(out_b), "--manifest", str(manifest_b),
            "--status", str(status_b), "--log", str(log_b), "--preempt",
        ]), 0)
        ledger_b = runtime.Ledger("account", "share_b", "")
        ledger_b.restore_folder_id = "folder_b"
        ledger_b.cloud_items["x"] = dict(restore_folder_id="folder_b", size=5, drive_file_id="cloud-x")
        ledger_b.save()
        drive = self.enterContext(patch.object(cli, "PikPakDriveClient")).return_value
        drive.account_id.return_value = "account"
        drive.get_quota.return_value = (10, 5, 0)
        drive.list_files.return_value = [dict(entry("x"), id="cloud-x", kind="drive#file")]
        drive.get_file.side_effect = RuntimeError("captcha_interactive_challenge_required")
        self.assertEqual(cli.main(["resume"]), 1)
        self.assertEqual(runtime.read_json(self.task)["share"], "share_b")
        self.assertEqual(runtime.read_json(status_b)["state"], "paused_errors")
        self.assertEqual([x["share"] for x in runtime.read_queue()], ["share_a"])

    def test_quota_insufficient_defers_to_next_runnable_task(self):
        task_a = dict(
            share="share_a", out=str(self.out), auth=str(self.auth),
            manifest=str(self.manifest), status=str(self.status), log=str(self.log),
            workers=1, reserve_mb=0,
        )
        out_b = self.home / "out_b"
        manifest_b = self.home / "manifest_b.json"
        status_b = self.home / "status_b.json"
        log_b = self.home / "queue_b.log"
        runtime.atomic_json(self.auth, self.session)
        runtime.atomic_json(self.manifest, dict(share_id="share_a", files=[entry("a", 5)]))
        runtime.atomic_json(manifest_b, dict(share_id="share_b", files=[entry("x", 50)]))
        runtime.atomic_json(self.task, task_a)
        self.assertEqual(cli.main([
            "enqueue", "share_b", "--out", str(out_b), "--manifest", str(manifest_b),
            "--status", str(status_b), "--log", str(log_b), "--workers", "1", "--reserve-mb", "0", "--preempt",
        ]), 0)
        drive = self.enterContext(patch.object(cli, "PikPakDriveClient")).return_value
        drive.account_id.return_value = "account"
        drive.get_quota.side_effect = [(10, 0, 0), (10, 0, 0), (10, 5, 0), (10, 5, 0), (10, 0, 0)]
        drive.restore_share.return_value = {"file_id": "folder_a"}
        drive.get_file.return_value = {"web_content_link": "mock"}
        cloud_a = [dict(entry("a", 5), id="cloud-a", kind="drive#file")]
        drive.list_files.side_effect = [[{"id": "folder_a", "kind": "drive#folder"}], [], cloud_a, cloud_a, []]
        share = self.enterContext(patch.object(cli, "PikPakShareClient")).return_value
        share.get_share_root.return_value = {"share_status": "OK", "pass_code_token": "tok"}
        self.enterContext(patch.object(rolling.time, "sleep"))
        now = int(rolling.time.time())
        with patch.object(requests, "get") as get:
            resp = get.return_value.__enter__.return_value
            resp.status_code = 200
            resp.iter_content.return_value = [b"12345"]
            self.assertEqual(cli.main(["resume"]), 0)
        self.assertEqual(runtime.read_json(self.task)["share"], "share_a")
        self.assertEqual(runtime.read_json(self.status)["state"], "done")
        self.assertEqual(runtime.read_json(status_b)["state"], "deferred")
        held = runtime.read_queue()
        self.assertEqual(len(held), 1)
        self.assertEqual(held[0]["share"], "share_b")
        self.assertEqual(held[0]["deferred_reason"], "quota_insufficient")
        self.assertGreater(held[0]["retry_after"], now)
        self.assertFalse(held[0].get("preempt"))

    def test_fatal_invalid_input_logs_safe_exception_site_without_message(self):
        self.existing_task("fatal_site")
        secret = "SECRET_MEDIA_TITLE_DO_NOT_LOG"
        with patch.object(cli, "run_batches", side_effect=ValueError(secret)):
            self.assertEqual(cli.main(["resume"]), 1)
        log_text = self.log.read_text(encoding="utf-8")
        self.assertIn("FATAL | invalid_input | exc=ValueError at ", log_text)
        self.assertNotIn(secret, log_text)
        st = runtime.read_json(self.status)
        self.assertEqual(st["state"], "fatal")
        self.assertEqual(st["last_event"], "invalid_input")

    def test_restore_batch_retries_transient_folder_404(self):
        drive = MagicMock()
        drive.restore_share.return_value = {"file_id": "folder"}
        not_found = runtime.StageHTTPError("drive_api", MagicMock(status_code=404), "file_not_found", 5)
        restored = [dict(entry("a"), id="cloud-a", kind="drive#file")]
        drive.list_files.side_effect = [[{"id": "folder", "kind": "drive#folder"}], [], not_found, restored]
        ledger = runtime.Ledger("account", "share", "")
        with patch.object(rolling.time, "sleep") as sleep:
            rolling.restore_batch(drive, "share", "", [entry("a")], ledger)
        sleep.assert_called_once_with(2)
        self.assertEqual(ledger.restoring_share_ids, [])
        self.assertEqual(ledger.cloud_items["a"]["drive_file_id"], "cloud-a")

    def test_downloaded_history_records_and_skips_deleted_local_copy(self):
        drive, _ = self.existing_task("hist1")
        drive.get_quota.side_effect = [(5, 5, 0), (5, 5, 0), (5, 0, 0)]
        drive.list_files.side_effect = [self.remote, self.remote, []]
        with patch.object(requests, "get") as get:
            response = get.return_value.__enter__.return_value
            response.status_code = 200
            response.headers = {"Content-Length": "5"}
            response.iter_content.return_value = [b"12345"]
            self.assertEqual(cli.main(["resume"]), 0)
        hist_file = self.home / "downloaded.json"
        self.assertTrue(hist_file.is_file())
        self.assertNotIn("synthetic-hist1", hist_file.read_text(encoding="utf-8"))
        self.assertTrue(runtime.is_downloaded(runtime.load_downloaded(), entry("hist1")))

        # Remove local file and simulate a fresh process resume: history skips re-downloading
        (self.out / "synthetic-hist1").unlink()
        self.status.unlink()
        drive.restore_share.reset_mock()
        self.share.get_share_root.reset_mock()
        self.assertEqual(cli.main(["resume"]), 0)
        drive.restore_share.assert_not_called()
        self.share.get_share_root.assert_not_called()
        self.assertFalse((self.out / "synthetic-hist1").exists())
        status = runtime.read_json(self.status)
        self.assertEqual(status["state"], "done")
        self.assertEqual(status["done_files"], 1)
        self.assertEqual(status["done_bytes"], 5)
        self.assertIn("HISTORY_SKIP | count=1", self.log.read_text(encoding="utf-8"))

        # Enqueue reports already_downloaded=1 for the recorded item
        out_b = self.home / "out_b"
        manifest_b = self.home / "manifest_b.json"
        runtime.atomic_json(manifest_b, dict(share_id="id", files=[entry("hist1")]))
        self.console.truncate(0)
        self.console.seek(0)
        self.assertEqual(cli.main([
            "enqueue", "id", "--out", str(out_b), "--manifest", str(manifest_b),
            "--status", str(self.home / "s_b.json"), "--log", str(self.home / "l_b.log"),
        ]), 0)
        self.assertIn("already_downloaded=1", self.console.getvalue())

    def test_cross_share_and_self_dup_hash_dedup(self):
        # Record downloaded item under share A with content hash
        runtime.record_downloaded(
            [{"id": "shareA-id1", "size": 500, "name": "secret-name-a", "hash": "AABBCCDD01"}],
            "shareA",
        )
        hist_text = (self.home / "downloaded.json").read_text(encoding="utf-8")
        self.assertNotIn("secret-name-a", hist_text)
        by_id = runtime.load_downloaded()
        by_hash = runtime.load_downloaded_hashes()
        # Different file_id in share B, same hash & size -> treated as already downloaded
        self.assertTrue(runtime.is_downloaded(by_id, {"id": "shareB-id1", "size": 500, "hash": "aabbccdd01"}, by_hash=by_hash))
        # Different size with same hash -> NOT skipped
        self.assertFalse(runtime.is_downloaded(by_id, {"id": "shareB-id2", "size": 999, "hash": "aabbccdd01"}, by_hash=by_hash))
        # pack_batch skips intra-share duplicate with different filename when hash & size match
        batch = rolling.pack_batch(
            [
                {"id": "dup1", "name": "first.mp4", "size": 100, "hash": "112233"},
                {"id": "dup2", "name": "renamed_copy.mp4", "size": 100, "hash": "112233"},
                {"id": "uniq", "name": "other.mp4", "size": 200, "hash": "445566"},
            ],
            budget_bytes=1000,
            max_items=10,
        )
        self.assertEqual([b["id"] for b in batch], ["dup1", "uniq"])
        # enqueue reports already_downloaded (via hash) and already_queued (via queued manifest hash)
        m_q = self.home / "manifest_q.json"
        runtime.atomic_json(m_q, {"share_id": "shareQ", "files": [{"id": "q1", "name": "q.mp4", "size": 200, "hash": "445566", "rel_parts": ["q.mp4"], "ancestor_ids": []}]})
        runtime.write_queue([{"share": "shareQ", "out": str(self.home / "out_q"), "manifest": str(m_q), "status": str(self.home / "s_q.json")}])
        m_new = self.home / "manifest_new.json"
        runtime.atomic_json(
            m_new,
            {
                "share_id": "shareNew",
                "files": [
                    {"id": "n1", "name": "a.mp4", "size": 500, "hash": "aabbccdd01", "rel_parts": ["a.mp4"], "ancestor_ids": []},
                    {"id": "n2", "name": "b.mp4", "size": 200, "hash": "445566", "rel_parts": ["b.mp4"], "ancestor_ids": []},
                    {"id": "n3", "name": "c.mp4", "size": 300, "hash": "778899", "rel_parts": ["c.mp4"], "ancestor_ids": []},
                ],
            },
        )
        self.console.truncate(0)
        self.console.seek(0)
        self.assertEqual(cli.main([
            "enqueue", "shareNew", "--out", str(self.home / "out_new"), "--manifest", str(m_new),
            "--status", str(self.home / "s_new.json"), "--log", str(self.home / "l_new.log"),
        ]), 0)
        out_msg = self.console.getvalue()
        self.assertIn("already_downloaded=1", out_msg)
        self.assertIn("already_queued=1", out_msg)

    def test_resume_promotes_queued_task_when_task_json_missing(self):
        q_out = self.home / "out_cold"
        q_manifest = self.home / "manifest_cold.json"
        q_status = self.home / "status_cold.json"
        q_log = self.home / "log_cold.log"
        q_auth = self.home / "auth.json"
        runtime.atomic_json(q_auth, {"deviceid": "d1", "credentials": {"refresh_token": "r1"}})
        runtime.atomic_json(q_manifest, {"share_id": "scold", "files": [entry("c1", 5)]})
        self.task.unlink(missing_ok=True)
        runtime.write_queue([{
            "share": "scold", "out": str(q_out), "auth": str(q_auth),
            "manifest": str(q_manifest), "status": str(q_status), "log": str(q_log),
            "workers": 3, "max_batch_gb": 5.0, "reserve_mb": 350, "max_batch_files": 20, "order": "smallest",
        }])
        q_out.mkdir(parents=True, exist_ok=True)
        (q_out / "synthetic-c1").write_bytes(b"12345")
        drive = MagicMock()
        drive.account_id.return_value = "acct"
        drive.get_quota.return_value = (100, 0, 0)
        drive.list_files.return_value = []
        with patch.object(cli, "PikPakDriveClient", return_value=drive):
            rc = cli.main(["resume"])
        self.assertEqual(rc, 0)
        self.assertTrue(self.task.is_file())
        self.assertFalse(runtime.QUEUE.exists())
        self.assertEqual(runtime.read_json(q_status)["state"], "done")

    def test_resume_does_not_expand_missing_or_replaced_selection(self):
        runtime.atomic_json(self.task, dict(share="id", out=str(self.out), manifest=str(self.manifest), subset=True))
        with patch.object(cli, "PikPakShareClient") as share, patch.object(cli, "PikPakDriveClient") as drive:
            self.assertEqual(cli.main(["resume"]), 1)
            runtime.atomic_json(self.manifest, dict(share_id="id", files=[entry("a")]))
            self.assertEqual(cli.main(["resume"]), 1)
            share.assert_not_called()
            drive.assert_not_called()

    def test_busy_writer_does_not_promote_queued_task(self):
        task = dict(share="queued", out=str(self.out))
        runtime.write_queue([task])
        with runtime.single_writer(self.status, {}):
            self.assertEqual(cli.main(["resume"]), 3)
        self.assertFalse(self.task.exists())
        self.assertEqual(runtime.read_queue(), [task])

    def test_finished_task_does_not_swallow_new_watch_with_same_key(self):
        drive, ledger = self.existing_task("a")
        ledger.forget("a")
        old = runtime.read_json(self.task)
        runtime.atomic_json(self.task, dict(old, status=str(self.status)))
        runtime.atomic_json(self.status, dict(state="done", pid=123, pending_delete=0))
        mp = self.home / "second.json"
        runtime.atomic_json(mp, dict(share_id="id", subset=True, files=[entry("b")]))
        fresh = dict(old, subset=True, manifest=str(mp), status=str(self.home / "second_status.json"))
        runtime.write_queue([fresh])
        with self.assertRaisesRegex(ValueError, "manifest_conflict"):
            runtime.enqueue_task(old)
        (self.out / "synthetic-b").write_bytes(b"12345")
        with patch.object(runtime, "process_running", return_value=False):
            self.assertEqual(cli.main(["resume"]), 0)
        self.assertEqual(runtime.read_json(self.task)["manifest"], str(mp))
        self.assertEqual(runtime.read_json(Path(fresh["status"]))["state"], "done")
        self.assertFalse(runtime.read_queue())
        drive.restore_share.assert_not_called()

    def test_subset_manifest_blocks_rescan(self):
        subset_path = self.home / "subset.json"
        files = [entry("a"), entry("b")]
        runtime.atomic_json(subset_path, {"share_id": "id", "parent_id": "", "subset": True, "files": files})
        share = MagicMock()
        token, loaded = rolling.load_manifest(share, "id", "", "", subset_path, rescan=False)
        self.assertIsNone(token)
        self.assertEqual(loaded, files)
        with self.assertRaisesRegex(ValueError, "subset_manifest_protected"):
            rolling.load_manifest(share, "id", "", "", subset_path, rescan=True)
        with self.assertRaises(FileNotFoundError):
            rolling.load_manifest(share, "id", "", "", self.home / "missing.json", False, require_subset=True)
        share.get_share_root.assert_not_called()

    def test_schedule_orders_preempt_then_edf_then_sjf(self):
        import time as _t
        now = int(_t.time())

        def mk(name, size, **extra):
            mp = self.home / f"m_{name}.json"
            runtime.atomic_json(mp, {"share_id": name, "files": [entry(name, size)]})
            return dict(share=name, out=str(self.home / f"o_{name}"), manifest=str(mp),
                        status=str(self.home / f"s_{name}.json"), **extra)

        tasks = [
            mk("norm_big", 100),
            mk("norm_small", 10),
            mk("norm_exp", 50, expires_at=now + 300),
            mk("norm_exp_huge", runtime.DEFAULT_DAILY_CAP_BYTES + 1, expires_at=now + 120),
            mk("expired_old", 1, preempt=True, expires_at=now - 60),
            mk("norm_exp_later", 40, expires_at=now + 48 * 3600),
            mk("pre_big", 200, preempt=True),
            mk("pre_small", 5, preempt=True),
            mk("pre_exp", 80, preempt=True, expires_at=now + 600),
            mk("dead_tiny", 1, preempt=True, dead=True),
            mk("wait_tiny", 2, preempt=True, retry_after=now + 3600),
        ]
        cur = mk("cur", 1)
        runtime.atomic_json(self.task, cur)
        runtime.write_queue(tasks)
        # Permanent active task yields to urgent preempted task first, and also to un-preempted urgent task
        self.assertTrue(runtime.has_preempt_task(cur))
        yielded = runtime.transition_queue(cur, preempt_only=True)
        self.assertEqual(yielded["share"], "pre_exp")
        runtime.atomic_json(self.task, cur)
        runtime.write_queue([mk("norm_exp_only", 50, expires_at=now + 300)])
        self.assertTrue(runtime.has_preempt_task(cur))
        self.assertEqual(runtime.transition_queue(cur, preempt_only=True)["share"], "norm_exp_only")
        runtime.atomic_json(self.task, cur)
        runtime.write_queue(tasks)
        picked = []
        while True:
            nxt = runtime.transition_queue(cur, preempt_only=False)
            if nxt is None:
                break
            picked.append(nxt["share"])
            cur = nxt
        self.assertEqual(
            picked,
            ["pre_exp", "norm_exp", "pre_small", "pre_big", "norm_exp_later", "norm_exp_huge", "norm_small", "norm_big", "expired_old"],
        )
        self.assertEqual({x["share"] for x in runtime.read_queue()}, {"dead_tiny", "wait_tiny"})

    def test_share_unavailable_skips_to_next_task(self):
        out_b = self.home / "out_b"
        manifest_a = self.home / "manifest_a.json"
        manifest_b = self.home / "manifest_b.json"
        status_b = self.home / "status_b.json"
        log_b = self.home / "queue_b.log"
        runtime.atomic_json(self.auth, self.session)
        runtime.atomic_json(manifest_a, {"share_id": "dead_a", "files": [entry("a")]})
        runtime.atomic_json(manifest_b, {"share_id": "ok_b", "files": [entry("b")]})
        runtime.atomic_json(self.task, dict(
            share="dead_a", out=str(self.out), auth=str(self.auth),
            manifest=str(manifest_a), status=str(self.status), log=str(self.log),
            workers=1, reserve_mb=0,
        ))
        self.assertEqual(cli.main([
            "enqueue", "ok_b", "--out", str(out_b), "--manifest", str(manifest_b),
            "--status", str(status_b), "--log", str(log_b), "--workers", "1", "--reserve-mb", "0",
        ]), 0)
        drive = self.enterContext(patch.object(cli, "PikPakDriveClient")).return_value
        drive.account_id.return_value = "account"
        drive.get_quota.return_value = (10, 0, 0)
        drive.restore_share.return_value = {"file_id": "fb"}
        drive.get_file.return_value = {"web_content_link": "mock"}
        cloud_b = [dict(entry("b"), id="cb", kind="drive#file")]
        drive.list_files.side_effect = [[{"id": "fb", "kind": "drive#folder"}], [], cloud_b, cloud_b, []]
        share = self.enterContext(patch.object(cli, "PikPakShareClient")).return_value
        share.get_share_root.side_effect = [
            {"share_status": "DELETED"},
            {"share_status": "OK", "pass_code_token": "tok"},
        ]
        self.enterContext(patch.object(rolling.time, "sleep"))
        with patch.object(requests, "get") as get:
            resp = get.return_value.__enter__.return_value
            resp.status_code = 200
            resp.iter_content.return_value = [b"12345"]
            self.assertEqual(cli.main(["resume"]), 0)
        self.assertEqual(runtime.read_json(self.status)["state"], "skipped_unavailable")
        self.assertEqual(runtime.read_json(status_b)["state"], "done")
        held = runtime.read_queue()
        self.assertEqual(len(held), 1)
        self.assertTrue(held[0]["dead"] and held[0]["share"] == "dead_a")
        self.assertEqual(cli.main(["status"]), 0)
        self.assertIn("deferred=1", self.console.getvalue())

    def test_done_with_failures_defers_to_next_task(self):
        out_b = self.home / "out_b"
        manifest_a = self.home / "manifest_a.json"
        manifest_b = self.home / "manifest_b.json"
        status_b = self.home / "status_b.json"
        log_b = self.home / "queue_b.log"
        runtime.atomic_json(self.auth, self.session)
        runtime.atomic_json(manifest_a, {"share_id": "flaky_a", "files": [entry("a")]})
        runtime.atomic_json(manifest_b, {"share_id": "ok_b", "files": [entry("b")]})
        runtime.atomic_json(self.task, dict(
            share="flaky_a", out=str(self.out), auth=str(self.auth),
            manifest=str(manifest_a), status=str(self.status), log=str(self.log),
            workers=1, reserve_mb=0,
        ))
        self.assertEqual(cli.main([
            "enqueue", "ok_b", "--out", str(out_b), "--manifest", str(manifest_b),
            "--status", str(status_b), "--log", str(log_b), "--workers", "1", "--reserve-mb", "0",
        ]), 0)
        drive = self.enterContext(patch.object(cli, "PikPakDriveClient")).return_value
        drive.account_id.return_value = "account"
        self.enterContext(patch.object(cli, "PikPakShareClient"))

        def fake_run(args, drive, share, sid, parent, board, logger, ledger, should_yield=None):
            if sid == "flaky_a":
                board.update(state="done_with_failures", failed_count=1)
                return 1
            board.update(state="done", failed_count=0)
            return 0

        with patch.object(cli, "run_batches", side_effect=fake_run):
            self.assertEqual(cli.main(["resume"]), 0)
        self.assertEqual(runtime.read_json(self.status)["state"], "deferred")
        self.assertEqual(runtime.read_json(status_b)["state"], "done")
        held = runtime.read_queue()
        self.assertEqual(len(held), 1)
        self.assertEqual(held[0]["share"], "flaky_a")
        self.assertEqual(held[0]["retries"], 1)
        self.assertGreater(held[0]["retry_after"], 0)

    def test_completed_file_keeps_unrelated_segment_names(self):
        item = entry("a")
        dest = self.out / item["name"]
        dest.write_bytes(b"12345")
        siblings = [self.out / (item["name"] + ".part.seg" + suffix) for suffix in ("0", "3", "42", ".json")]
        for sibling in siblings:
            sibling.write_bytes(b"unrelated")
        self.assertEqual(rolling.local_state(self.out, [item]), (5, []))
        self.assertTrue(all(path.is_file() and path.read_bytes() == b"unrelated" for path in siblings))

    def test_segment_paths_cannot_replace_other_files(self):
        large = entry("large", rolling.MULTI_RANGE_MIN_BYTES)
        part = self.out / (large["name"] + ".part")
        for ext in (".seg0", ".seg2", ".seg.json", ".seg.json.tmp"):
            other = dict(entry("b"), rel_parts=[part.name + ext])
            with self.assertRaisesRegex(ValueError, "conflicting_destination"):
                rolling.local_state(self.out, [large, other])
        orphan = part.with_name(part.name + ".seg0")
        orphan.write_bytes(b"unrelated")
        with self.assertRaisesRegex(ValueError, "part_conflict"):
            rolling.fetch_segmented("mock", part, large["size"], 2, runtime.StatusBoard(None), "tag")
        self.assertEqual(orphan.read_bytes(), b"unrelated")
        meta = part.with_name(part.name + ".seg.json")
        meta.write_bytes(b"invalid")
        with self.assertRaisesRegex(ValueError, "part_conflict"):
            rolling.fetch_segmented("mock", part, large["size"], 2, runtime.StatusBoard(None), "tag")
        self.assertEqual(meta.read_bytes(), b"invalid")
        self.assertEqual(orphan.read_bytes(), b"unrelated")

    def test_meter_excludes_resumed_bytes_and_includes_failed_attempt(self):
        from pikpak.picker import queue_bridge
        runtime.atomic_json(runtime.daily_quota_path(), {"used_bytes": 11})
        part = self.out / "sample.part"
        part.write_bytes(b"ab")
        session = MagicMock()
        resp = session.get.return_value.__enter__.return_value
        resp.status_code = 206
        resp.headers = {"Content-Range": "bytes 2-4/5"}
        resp.iter_content.return_value = [b"c"]
        with self.assertRaisesRegex(RuntimeError, "truncated"):
            rolling.fetch_range("mock", part, 5, runtime.StatusBoard(None), "a", session)
        self.assertEqual(runtime.load_daily_quota()["used_bytes"], 12)
        resp.headers = {"Content-Range": "bytes 3-4/5"}
        resp.iter_content.return_value = [b"de"]
        rolling.fetch_range("mock", part, 5, runtime.StatusBoard(None), "a", session)
        snap = queue_bridge._daily_quota_snapshot(None, {"active_bytes": 5})
        self.assertEqual(snap["used_bytes"], 14)

    def test_plan_and_fetch_segmented_resume_and_fallback(self):
        self.assertEqual(rolling.plan_segments(50 * 1024**2, 3), [(0, 50 * 1024**2 - 1)])
        self.assertEqual(len(rolling.plan_segments(64 * 1024**2, 3)), 2)
        self.assertEqual(len(rolling.plan_segments(100 * 1024**2, 3)), 3)
        payload = bytes(range(256)) * 12  # 3072 bytes
        part = self.out / "seg.bin.part"
        board = runtime.StatusBoard(None)
        ranges = [(0, 1023), (1024, 2047), (2048, 3071)]
        # Pre-seed segment 0 partially to prove resume skips already-downloaded bytes.
        runtime.atomic_json(part.with_name(part.name + ".seg.json"), {"size": len(payload), "ranges": ranges})
        part.with_name(part.name + ".seg0").write_bytes(payload[:300])
        seen_headers = []

        class _FakeResp:
            def __init__(self, status_code, data, cr=""):
                self.status_code = status_code
                self._data = data
                self.headers = {"Content-Range": cr} if cr else {}
            def __enter__(self): return self
            def __exit__(self, *a): return False
            def raise_for_status(self): pass
            def iter_content(self, _): yield self._data

        class _FakeSess:
            def get(self, url, headers=None, stream=True, timeout=None):
                rg = headers["Range"]
                seen_headers.append(rg)
                s, e = map(int, rg.removeprefix("bytes=").split("-"))
                return _FakeResp(206, payload[s:e + 1], f"bytes {s}-{e}/{len(payload)}")

        with patch.object(rolling, "MULTI_RANGE_MIN_BYTES", 1024), \
                patch.object(rolling, "MULTI_RANGE_MIN_SEG_BYTES", 512), \
                patch.object(rolling, "_get_dl_session", return_value=_FakeSess()):
            rolling.fetch_segmented("http://mock", part, len(payload), 3, board, "tag")
        self.assertEqual(part.read_bytes(), payload)
        self.assertEqual(runtime.load_daily_quota()["used_bytes"], len(payload) - 300)
        self.assertIn("bytes=300-1023", seen_headers)
        for i in range(3):
            self.assertFalse(part.with_name(f"{part.name}.seg{i}").exists())
        self.assertFalse(part.with_name(part.name + ".seg.json").exists())

        # Non-206 response cleans up sidecar files and raises _RangeUnsupported for fallback.
        part2 = self.out / "fallback.bin.part"
        class _NoRangeSess:
            def get(self, url, headers=None, stream=True, timeout=None):
                return _FakeResp(200, b"abc")
        with patch.object(rolling, "MULTI_RANGE_MIN_BYTES", 1024), \
                patch.object(rolling, "MULTI_RANGE_MIN_SEG_BYTES", 512), \
                patch.object(rolling, "_get_dl_session", return_value=_NoRangeSess()):
            with self.assertRaises(rolling._RangeUnsupported):
                rolling.fetch_segmented("http://mock", part2, len(payload), 2, board, "tag")
        self.assertFalse(part2.with_name(part2.name + ".seg.json").exists())
        self.assertFalse(part2.with_name(part2.name + ".seg0").exists())

    def test_clean_verified_batch_single_delete_and_daily_quota_tracking(self):
        drive, ledger = self.existing_task("a", "b")
        items = [entry("a"), entry("b")]
        for it in items:
            (self.out / it["name"]).write_bytes(b"12345")
        drive.list_files.side_effect = [list(self.remote), []]
        drive.get_quota.side_effect = [(20, 10, 0), (20, 0, 0)]
        board = runtime.StatusBoard(self.status)
        logger = runtime.Logger("")
        rolling.clean_verified_batch(drive, ledger, items, self.out, board, logger)
        drive.batch_delete.assert_called_once_with(["cloud-a", "cloud-b"])
        self.assertEqual(drive.get_quota.call_count, 2)
        self.assertFalse(runtime.read_json(ledger.path)["cloud_items"])

        # Daily quota cycle: accumulate -> hit limit -> next success rolls sample & resets.
        runtime.record_daily_bytes(6 * 1024**3, now=1000)
        st = runtime.mark_daily_limit_hit(3600, now=1100)
        self.assertTrue(st["limit_hit"])
        self.assertEqual(st["next_probe_at"], 4700)
        st2 = runtime.record_daily_bytes(1024**3, now=5000)
        self.assertFalse(st2["limit_hit"])
        self.assertEqual(st2["used_bytes"], 1024**3)
        self.assertEqual(st2["samples"], [6 * 1024**3])
        self.assertEqual(st2["cap_bytes"], 6 * 1024**3)

        from pikpak.picker import queue_bridge
        dq = queue_bridge._daily_quota_snapshot(
            None,
            {"state": "downloading", "active_bytes": 512 * 1024**2, "speed_bps": 1024**2, "remaining_bytes": 2 * 1024**3},
        )
        self.assertTrue(dq["has_live_usage"])
        self.assertTrue(dq["task_finishes_first"])
        self.assertEqual(dq["task_eta_sec"], 1536)

        # Fallback probe countdown parsed from legacy DAILY_LIMIT_WAIT log when daily_quota.json is absent.
        runtime.daily_quota_path().unlink(missing_ok=True)
        legacy_log = self.home / "legacy_run.log"
        legacy_log.write_text("[10:00:00] DAILY_LIMIT_WAIT | wait=3600s\n", encoding="utf-8")
        dq_fb = queue_bridge._daily_quota_snapshot(
            {"log": str(legacy_log)},
            {"state": "daily_limit_wait", "active_bytes": 0, "speed_bps": 0, "remaining_bytes": 1000},
        )
        self.assertFalse(dq_fb["has_live_usage"])
        self.assertTrue(dq_fb["limit_hit"])
        self.assertGreater(dq_fb["next_probe_at"], 0)

    def test_transient_retry_budget_across_batches(self):
        drive, ledger = self.existing_task("flaky", "ok1", "ok2", "ok3")
        drive.list_files.side_effect = lambda folder="": list(self.remote)
        drive.get_quota.side_effect = lambda: (50, len(self.remote) * 5, 0)

        def remove(ids):
            self.remote[:] = [f for f in self.remote if f["id"] not in ids]

        drive.batch_delete.side_effect = remove
        flaky_attempts = [0]

        def fake_dl(drive_arg, cloud_id, item, out, board, logger, segments=1):
            if item["id"] == "flaky":
                flaky_attempts[0] += 1
                return rolling.RETRYABLE_FAILURE
            (out / item["name"]).write_bytes(b"12345")
            return True

        with patch.object(rolling, "download", side_effect=fake_dl):
            self.assertEqual(cli.main(["resume", "--workers", "1", "--max-batch-files", "2"]), 1)
        self.assertEqual(flaky_attempts[0], 3)
        st = runtime.read_json(self.status)
        self.assertEqual(st["state"], "done_with_failures")
        self.assertEqual(st["failed_count"], 1)
        self.assertEqual(st["done_files"], 3)

    def test_restore_batch_definite_errors_clear_restoring_ids(self):
        for err_name in ("share_unavailable", "file_space_not_enough"):
            with self.subTest(error=err_name):
                drive = MagicMock()
                drive.list_files.return_value = []
                exc = runtime.StageHTTPError("drive_api", MagicMock(status_code=400), err_name, 3)
                drive.restore_share.side_effect = exc
                ledger = runtime.Ledger("account", f"s_{err_name}", "")
                with self.assertRaises(runtime.StageHTTPError) as ctx:
                    rolling.restore_batch(drive, f"s_{err_name}", "tok", [entry("a")], ledger)
                self.assertEqual(ctx.exception.error, err_name)
                self.assertEqual(ledger.restoring_share_ids, [])
                self.assertEqual(runtime.read_json(ledger.path)["restoring_share_ids"], [])

        # Non-definite 5xx error still raises restore_uncertain and preserves restoring_share_ids
        drive = MagicMock()
        drive.list_files.return_value = []
        drive.restore_share.side_effect = runtime.StageHTTPError("drive_api", MagicMock(status_code=503), "internal", 13)
        ledger = runtime.Ledger("account", "s_5xx", "")
        with self.assertRaisesRegex(RuntimeError, "restore_uncertain"):
            rolling.restore_batch(drive, "s_5xx", "tok", [entry("a")], ledger)
        self.assertEqual(ledger.restoring_share_ids, ["a"])

    def test_reconcile_reads_each_folder_once_and_invalidates_after_cleanup(self):
        drive, ledger = self.existing_task("a", "b", "other", "done", "c")
        files = [entry(name) for name in ledger.cloud_items]
        ledger.cloud_items["other"]["restore_folder_id"] = "other"
        drive.list_files.side_effect = lambda folder: list(self.remote)
        rolling.reconcile(drive, ledger, files, files, self.out, runtime.StatusBoard(None), runtime.Logger())
        self.assertEqual([c.args[0] for c in drive.list_files.call_args_list], ["folder", "other"])

        (self.out / files[3]["name"]).write_bytes(b"12345")
        drive.get_quota.side_effect = [(30, 25, 0), (30, 20, 0)]
        drive.list_files.side_effect = [self.remote, self.remote, self.remote, self.remote[:3], self.remote[:3]]
        with self.assertRaisesRegex(RuntimeError, "ledger_conflict"):
            rolling.reconcile(drive, ledger, files, files[:3] + files[4:], self.out,
                              runtime.StatusBoard(None), runtime.Logger())
        drive.get_file.assert_called_once_with("cloud-c")
        drive.batch_delete.assert_called_once_with(["cloud-done"])

    def test_reconcile_retains_foreign_cloud_items(self):
        drive, ledger = self.existing_task("a")
        ledger.cloud_items["foreign_x"] = dict(restore_folder_id="folder", size=9, drive_file_id="cloud-foreign")
        ledger.save()
        (self.out / "synthetic-a").write_bytes(b"12345")
        foreign_remote = {"id": "cloud-foreign", "name": "synthetic-foreign", "size": "9", "kind": "drive#file"}
        drive.list_files.side_effect = [self.remote + [foreign_remote], [foreign_remote]]
        drive.get_quota.side_effect = [(30, 14, 0), (30, 9, 0)]
        board = runtime.StatusBoard(self.status)
        rolling.reconcile(drive, ledger, [entry("a")], [], self.out, board, runtime.Logger())
        drive.batch_delete.assert_called_once_with(["cloud-a"])
        stored = runtime.read_json(ledger.path)
        self.assertEqual(list(stored["cloud_items"].keys()), ["foreign_x"])
        self.assertEqual(runtime.read_json(self.status)["foreign_cloud_items"], 1)

    def test_should_yield_multi_day_expiring_to_urgent_task(self):
        now = 1_700_000_000

        def mk(name, size, **extra):
            mp = self.home / f"my_{name}.json"
            runtime.atomic_json(mp, {"share_id": name, "files": [entry(name, size)]})
            return dict(share=name, out=str(self.home / f"oy_{name}"), manifest=str(mp), **extra)

        multi_day = mk("multi_day", 100, expires_at=now + 72 * 3600)
        urgent_fit = mk("urgent_fit", 100, expires_at=now + 12 * 3600)
        urgent_huge = mk("urgent_huge", runtime.DEFAULT_DAILY_CAP_BYTES + 1, expires_at=now + 6 * 3600)
        cur_urgent = mk("cur_urgent", 100, expires_at=now + 18 * 3600)
        self.assertTrue(runtime._should_yield_candidate(multi_day, urgent_fit, 0, now))
        self.assertFalse(runtime._should_yield_candidate(multi_day, urgent_huge, 0, now))
        self.assertFalse(runtime._should_yield_candidate(cur_urgent, urgent_fit, 0, now))

    def test_merge_downloaded_union_and_validation(self):
        runtime.record_downloaded([{"id": "id1", "size": 10, "hash": "AA11"}], "share1")
        res = runtime.merge_downloaded(
            {"id1": {"size": 999, "share_id": "overwrite"}, "id2": {"size": 20, "share_id": "share2"}},
            {"aa11": {"size": 999}, "BB22": {"size": 20, "share_id": "share2"}},
        )
        self.assertEqual(res, {"added_ids": 1, "added_hashes": 1, "total_ids": 2, "total_hashes": 2})
        by_id, by_hash = runtime.load_downloaded_pair()
        self.assertEqual(by_id["id1"]["size"], 10)
        self.assertEqual(by_id["id2"]["size"], 20)
        self.assertEqual(by_hash["aa11"]["size"], 10)
        self.assertEqual(by_hash["bb22"]["size"], 20)
        with self.assertRaisesRegex(ValueError, "invalid_downloaded"):
            runtime.merge_downloaded({"bad": {"size": -1}}, {})

    def test_power_policy_sleep_toggle_and_one_shot_shutdown(self):
        self.assertEqual(runtime.load_power_policy(), {"shutdown_on_complete": False, "sleep_on_daily_limit": False})
        saved = runtime.save_power_policy({"sleep_on_daily_limit": True})
        self.assertEqual(saved, {"shutdown_on_complete": False, "sleep_on_daily_limit": True})
        with self.assertRaisesRegex(ValueError, "invalid_power_policy"):
            runtime.save_power_policy({"sleep_on_daily_limit": "yes"})

        board = runtime.StatusBoard(None)
        logger = runtime.Logger()
        with patch.object(rolling, "set_prevent_sleep") as mock_sleep, patch.object(rolling.time, "sleep"):
            rolling.cooldown_sleep(10, board, logger, state="daily_limit_wait")
        self.assertEqual([c.args for c in mock_sleep.call_args_list], [(False,), (True,)])

        runtime.save_power_policy({"sleep_on_daily_limit": False, "shutdown_on_complete": True})
        with patch.object(rolling, "set_prevent_sleep") as mock_sleep, patch.object(rolling.time, "sleep"):
            rolling.cooldown_sleep(10, board, logger, state="daily_limit_wait")
        mock_sleep.assert_not_called()

        drive, ledger = self.existing_task("done1")
        ledger.forget("done1")
        (self.out / "synthetic-done1").write_bytes(b"12345")
        with patch.object(cli, "schedule_system_shutdown", return_value=True) as mock_shutdown:
            self.assertEqual(cli.main(["resume", "--log", str(self.log)]), 0)
        mock_shutdown.assert_called_once_with(60)
        self.assertFalse(runtime.load_power_policy()["shutdown_on_complete"])
        self.assertIn("POWER_ACTION | shutdown_scheduled=60s", self.log.read_text(encoding="utf-8"))

    def test_pack_dist_whitelist_ignores_stray_py(self):
        from pikpak import pack_dist

        root = self.home / "dist_copy"
        for rel in pack_dist.ALLOWED_FILES:
            p = root / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text("# synthetic\n", encoding="utf-8")
        (root / "stray_temp.py").write_text("# stray\n", encoding="utf-8")
        (root / "picker" / "debug_scratch.py").write_text("# stray\n", encoding="utf-8")
        entries = pack_dist.collect_files(root)
        rels = [rel for rel, _ in entries]
        self.assertEqual(set(rels), set(pack_dist.ALLOWED_FILES))
        self.assertNotIn("stray_temp.py", rels)
        self.assertNotIn("picker/debug_scratch.py", rels)
        (root / "watch.py").unlink()
        with self.assertRaisesRegex(ValueError, "watch.py"):
            pack_dist.collect_files(root)

