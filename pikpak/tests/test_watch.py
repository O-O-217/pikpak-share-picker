"""Offline unit tests for pikpak.watch (synthetic data only, zero network calls)."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import requests

from pikpak import rolling, runtime, watch


class FakeWatchClient:
    def __init__(self, files, share_status="OK", exp="-1"):
        self._files = files
        self._status = share_status
        self._exp = exp

    def get_share_root(self, share_id, pass_code="", parent_id=""):
        return {
            "share_status": self._status,
            "title": "SyntheticWatchTitle",
            "pass_code_token": "tok-w",
            "expiration_left_seconds": self._exp,
            "files": self._files,
            "next_page_token": "",
        }

    def get_share_detail(self, share_id, pass_code_token, parent_id="", page_token=""):
        return {"files": [], "next_page_token": ""}


class WatchOfflineTests(unittest.TestCase):
    def setUp(self):
        runtime.HOME.mkdir(parents=True, exist_ok=True)
        tmp = tempfile.TemporaryDirectory(dir=runtime.HOME)
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.home = self.base / "rt"
        self.home.mkdir()
        self.out = self.base / "out"
        self.out.mkdir()
        self.network = self.enterContext(
            patch.object(requests.Session, "request", side_effect=AssertionError("unexpected HTTP"))
        )
        self.addCleanup(self.network.assert_not_called)
        self.enterContext(patch.object(runtime, "HOME", self.home))
        self.enterContext(patch.object(runtime, "TASK", self.home / "task.json"))
        self.enterContext(patch.object(runtime, "QUEUE", self.home / "queue.json"))
        self.enterContext(patch.object(watch, "HOME", self.home))
        self.enterContext(patch.object(watch, "TASK", self.home / "task.json"))

    def test_baseline_incremental_dedup_and_busy_skip(self):
        initial_files = [
            {"id": "f1", "kind": "drive#file", "name": "a.mp4", "size": "1000", "hash": "H1"},
            {"id": "f2", "kind": "drive#file", "name": "a_dup.mp4", "size": "1000", "hash": "h1"},
            {"id": "f3", "kind": "drive#file", "name": "b.mp4", "size": "2000", "hash": "H2"},
        ]
        info = watch.add_watch(
            "https://mypikpak.com/s/SWATCH1",
            self.out,
            workers=3,
            client_factory=lambda: FakeWatchClient(initial_files),
        )
        self.assertEqual(info["files"], 3)
        self.assertEqual(info["unique_hashes"], 2)
        self.assertFalse(runtime.QUEUE.exists())

        # Unchanged share -> no enqueue
        res = watch.check_watches(client_factory=lambda: FakeWatchClient(initial_files))
        self.assertEqual(res[0]["status"], "no_updates")
        self.assertFalse(runtime.QUEUE.exists())

        # New unique file + duplicate copy of new file + already-seen file -> enqueue subset of 1
        updated_files = initial_files + [
            {"id": "f4", "kind": "drive#file", "name": "c.mp4", "size": "3000", "hash": "H3"},
            {"id": "f5", "kind": "drive#file", "name": "c_copy.mp4", "size": "3000", "hash": "H3"},
        ]
        res = watch.check_watches(client_factory=lambda: FakeWatchClient(updated_files))
        self.assertEqual(res[0]["status"], "enqueued")
        self.assertEqual(res[0]["added"], 1)
        self.assertEqual(res[0]["bytes"], 3000)

        q = runtime.read_queue()
        self.assertEqual(len(q), 1)
        mp = Path(q[0]["manifest"])
        manifest = json.loads(mp.read_text("utf-8"))
        self.assertTrue(manifest["subset"])
        self.assertEqual([f["id"] for f in manifest["files"]], ["f4"])
        self.assertEqual(manifest["files"][0]["hash"], "h3")
        _, loaded = rolling.load_manifest(None, "SWATCH1", "", "", mp, rescan=False)
        self.assertEqual(len(loaded), 1)
        with self.assertRaises(ValueError):
            rolling.load_manifest(None, "SWATCH1", "", "", mp, rescan=True)

        # While batch 1 is still queued, batch 2 must busy_skip without losing H4
        more_files = updated_files + [
            {"id": "f6", "kind": "drive#file", "name": "d.mp4", "size": "4000", "hash": "H4"},
        ]
        res = watch.check_watches(client_factory=lambda: FakeWatchClient(more_files))
        self.assertEqual(res[0]["status"], "busy_skip")
        self.assertEqual(len(runtime.read_queue()), 1)

        # Once batch 1 finishes and leaves the queue, H4 is picked up cleanly
        runtime.record_downloaded(manifest["files"], "SWATCH1")
        runtime.write_queue([])
        res = watch.check_watches(client_factory=lambda: FakeWatchClient(more_files))
        self.assertEqual(res[0]["status"], "enqueued")
        self.assertEqual(res[0]["added"], 1)
        q2 = runtime.read_queue()
        m2 = json.loads(Path(q2[0]["manifest"]).read_text("utf-8"))
        self.assertEqual([f["id"] for f in m2["files"]], ["f6"])

        # Unavailable share error keeps baseline/requeue state intact and leaks no title/share_id in log
        res = watch.check_watches(client_factory=lambda: FakeWatchClient([], share_status="DELETED"))
        self.assertEqual(res[0]["status"], "busy_skip")
        runtime.write_queue([])
        res = watch.check_watches(client_factory=lambda: FakeWatchClient([], share_status="DELETED"))
        self.assertIn("share_unavailable", res[0]["status"])
        wl = json.loads((self.home / "watchlist.json").read_text("utf-8"))
        self.assertEqual(set(wl[0]["seen_hashes"]), {"h1", "h2"})
        self.assertEqual(wl[0]["requeue_counts"], {"h4": 1})
        log_txt = (self.home / "watch.log").read_text("utf-8")
        self.assertNotIn("SyntheticWatchTitle", log_txt)
        self.assertNotIn("SWATCH1", log_txt)
        self.assertNotIn("c.mp4", log_txt)

    def test_repeat_add_preserves_unseen_and_completed_task_allows_next_batch(self):
        files = [{"id": "first", "hash": "h1", "size": 1}]
        client = lambda: FakeWatchClient(files)
        watch.add_watch("share", self.out, client_factory=client)
        files.append({"id": "next", "hash": "h2", "size": 2})
        watch.add_watch("share", self.out, interval_seconds=3600, client_factory=client)
        self.assertEqual(watch.list_watches_public()[0]["unique_hashes"], 1)
        self.assertEqual(watch.check_watches(client_factory=client)[0]["added"], 1)
        first = runtime.read_queue()[0]
        runtime.record_downloaded(runtime.read_json(Path(first["manifest"]))["files"], "share")
        runtime.atomic_json(runtime.TASK, first)
        runtime.write_queue([])
        files.append({"id": "third", "hash": "h3", "size": 3})
        runtime.atomic_json(Path(first["status"]), dict(state="done", pending_delete=0, pid=123))
        with patch.object(runtime, "process_running", return_value=True):
            self.assertEqual(watch.check_watches(client_factory=client)[0]["status"], "busy_skip")
        with patch.object(runtime, "process_running", return_value=False):
            self.assertEqual(watch.check_watches(client_factory=client)[0]["added"], 1)
        second = runtime.read_queue()[0]
        self.assertNotEqual(first["manifest"], second["manifest"])
        self.assertEqual(runtime.read_json(Path(first["manifest"]))["files"][0]["id"], "next")
        self.assertTrue(second["subset"])

    def test_removal_during_scan_cannot_resurrect_watch_or_queue(self):
        watch.add_watch("first", self.out, client_factory=lambda: FakeWatchClient([]))
        def change_watches():
            watch.remove_watch(0)
            watch.add_watch("second", self.out, client_factory=lambda: FakeWatchClient([]))
            return FakeWatchClient([{"id": "new", "hash": "h1", "size": 1}])
        watch.check_watches(client_factory=change_watches)
        self.assertEqual([w["share"] for w in watch._load_watchlist()], ["second"])
        self.assertFalse(runtime.read_queue())

    def test_concurrent_checks_preserve_winning_manifest(self):
        watch.add_watch("share", self.out, client_factory=lambda: FakeWatchClient([]))
        files = [{"id": "new", "hash": "h1", "size": 1}]
        def competing_check():
            watch.check_watches(client_factory=lambda: FakeWatchClient(files))
            return FakeWatchClient(files)
        watch.check_watches(client_factory=competing_check)
        queue = runtime.read_queue()
        self.assertEqual(len(queue), 1)
        self.assertTrue(Path(queue[0]["manifest"]).is_file())
        self.assertEqual(watch.list_watches_public()[0]["unique_hashes"], 0)
        self.assertEqual(watch._load_watchlist()[0]["requeue_counts"], {"h1": 1})

    def test_add_watch_accepts_noisy_embedded_share_url(self):
        files = [{"id": "f1", "kind": "drive#file", "name": "a.mp4", "size": "100", "hash": "h1"}]
        info = watch.add_watch(
            "O-O: 12-26 22:25:32\n看这个https://mypikpak.com/s/SWNOISY1，不错",
            self.out,
            client_factory=lambda: FakeWatchClient(files),
        )
        self.assertEqual(info["unique_hashes"], 1)
        self.assertEqual(watch._load_watchlist()[0]["share"], "SWNOISY1")

    def test_only_due_respects_interval(self):
        files = [{"id": "f1", "kind": "drive#file", "name": "a.mp4", "size": "1000", "hash": "H1"}]
        watch.add_watch(
            "https://mypikpak.com/s/SWATCH2",
            self.out,
            interval_seconds=21600,
            client_factory=lambda: FakeWatchClient(files),
        )
        # Just added -> not due yet
        self.assertEqual(watch.check_watches(client_factory=lambda: FakeWatchClient(files), only_due=True), [])
        # Force stale timestamp -> runs on next due check
        wl_path = self.home / "watchlist.json"
        wl = json.loads(wl_path.read_text("utf-8"))
        wl[0]["last_checked_ts"] = 0
        wl_path.write_text(json.dumps(wl), encoding="utf-8")
        res = watch.check_watches(client_factory=lambda: FakeWatchClient(files), only_due=True)
        self.assertEqual(len(res), 1)
        self.assertEqual(res[0]["status"], "no_updates")

    def test_picker_watch_api_roundtrip(self):
        import http.client
        import threading
        from pikpak.picker import server as picker_server, store as picker_store

        files = [{"id": "f1", "kind": "drive#file", "name": "a.mp4", "size": "1000", "hash": "H1"}]
        httpd = picker_server.create_server(
            port=0,
            store=picker_store.PickerStore(self.base / "picker"),
            client_factory=lambda: FakeWatchClient(files),
        )
        port = httpd.server_address[1]
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)

        def req(method, path, payload=None):
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            body = json.dumps(payload).encode("utf-8") if payload is not None else None
            headers = {"Content-Type": "application/json"} if payload is not None else {}
            conn.request(method, path, body=body, headers=headers)
            resp = conn.getresponse()
            raw = resp.read()
            conn.close()
            return resp.status, json.loads(raw)

        st, data = req("GET", "/api/watch")
        self.assertEqual(st, 200)
        self.assertEqual(data["watches"], [])

        st, data = req("POST", "/api/watch/add", {"share": "https://mypikpak.com/s/SWAPI1", "out": str(self.out), "interval_hours": 6})
        self.assertEqual(st, 200)
        self.assertEqual(data["unique_hashes"], 1)
        self.assertEqual(len(data["watches"]), 1)
        self.assertEqual(data["watches"][0]["interval_hours"], 6.0)

        st, data = req("POST", "/api/watch/check", {})
        self.assertEqual(st, 200)
        self.assertEqual(data["results"][0]["status"], "no_updates")

        watch_id = data["watches"][0]["watch_id"]
        st, data = req("POST", "/api/watch/remove", {"index": 0, "watch_id": "stale"})
        self.assertEqual(st, 400)
        self.assertEqual(len(watch.list_watches_public()), 1)
        st, data = req("POST", "/api/watch/remove", {"index": 0, "watch_id": watch_id})
        self.assertEqual(st, 200)
        self.assertEqual(data["watches"], [])

    def test_second_update_after_done_enqueues_unique_w_target_and_persists_pass_code(self):
        from pikpak import __main__ as cli

        seen_pass_codes = []

        class PassCodeWatchClient(FakeWatchClient):
            def get_share_root(self, share_id, pass_code="", parent_id=""):
                seen_pass_codes.append(pass_code)
                return super().get_share_root(share_id, pass_code=pass_code, parent_id=parent_id)

        files = [{"id": "f1", "kind": "drive#file", "name": "a.mp4", "size": "100", "hash": "h1"}]
        factory = lambda: PassCodeWatchClient(files)

        watch.add_watch("https://mypikpak.com/s/SWPC1", self.out, pass_code="8899", client_factory=factory)
        self.assertEqual(seen_pass_codes[-1], "8899")
        wl = json.loads((self.home / "watchlist.json").read_text("utf-8"))
        self.assertEqual(wl[0]["pass_code"], "8899")

        # First incremental update enqueues with unique w_* synthetic target + pass_code
        files.append({"id": "f2", "kind": "drive#file", "name": "b.mp4", "size": "200", "hash": "h2"})
        res1 = watch.check_watches(client_factory=factory)
        self.assertEqual(res1[0]["status"], "enqueued")
        self.assertEqual(seen_pass_codes[-1], "8899")
        first = runtime.read_queue()[0]
        self.assertTrue(first["share"].startswith("SWPC1/w_"))
        self.assertTrue(first["subset"])
        self.assertEqual(first["pass_code"], "8899")
        t1 = first["share"].split("/", 1)[1]
        self.assertEqual(runtime.read_json(Path(first["manifest"]))["parent_id"], t1)

        # Batch 1 runs and finishes cleanly in task.json
        runtime.record_downloaded(runtime.read_json(Path(first["manifest"]))["files"], "SWPC1")
        runtime.atomic_json(runtime.TASK, first)
        runtime.write_queue([])
        runtime.atomic_json(Path(first["status"]), {"state": "done", "pending_delete": 0, "failed_count": 0, "pid": 456})

        # Second update must enqueue (NOT permanent busy_skip) with a distinct w_* target
        files.append({"id": "f3", "kind": "drive#file", "name": "c.mp4", "size": "300", "hash": "h3"})
        with patch.object(runtime, "process_running", return_value=False):
            res2 = watch.check_watches(client_factory=factory)
        self.assertEqual(res2[0]["status"], "enqueued")
        self.assertEqual(res2[0]["added"], 1)
        self.assertEqual(seen_pass_codes[-1], "8899")
        second = runtime.read_queue()[0]
        self.assertTrue(second["share"].startswith("SWPC1/w_"))
        t2 = second["share"].split("/", 1)[1]
        self.assertNotEqual(t1, t2)
        self.assertNotEqual(first["manifest"], second["manifest"])
        self.assertEqual(second["pass_code"], "8899")

        # Resume configure propagates persisted pass_code from task
        with patch.multiple(cli, HOME=self.home, TASK=self.home / "task.json", QUEUE=self.home / "queue.json"):
            args = cli._resume_args()
            configured, sid, parent = cli.configure(args, second)
        self.assertEqual((sid, parent, args.pass_code, configured["pass_code"]), ("SWPC1", t2, "8899", "8899"))

    def test_option_c_requeues_failed_with_cap_and_respects_manual_dismiss(self):
        from pikpak.picker import queue_bridge

        files = [{"id": "f1", "kind": "drive#file", "name": "base.mp4", "size": "100", "hash": "hb"}]
        factory = lambda: FakeWatchClient(files)
        watch.add_watch("https://mypikpak.com/s/SWC1", self.out, client_factory=factory)

        # Two new files: f2 will fail/be cleared repeatedly until cap; f3 will be manually removed
        files.extend([
            {"id": "f2", "kind": "drive#file", "name": "fail.mp4", "size": "200", "hash": "hf"},
            {"id": "f3", "kind": "drive#file", "name": "skip.mp4", "size": "300", "hash": "hs"},
        ])
        r1 = watch.check_watches(client_factory=factory)
        self.assertEqual((r1[0]["status"], r1[0]["added"]), ("enqueued", 2))
        q1 = runtime.read_queue()[0]

        # User manually removes batch 1 from queue -> marks hf and hs as dismissed in seen_hashes
        queue_bridge.remove_queued(q1["share"], q1["out"])
        wl = watch._load_watchlist()[0]
        self.assertEqual(set(wl["seen_hashes"]), {"hb", "hf", "hs"})
        self.assertNotIn("requeue_counts", wl)
        self.assertEqual(watch.check_watches(client_factory=factory)[0]["status"], "no_updates")

        # New file f4 fails (marked dead) twice -> auto re-enqueued & supersedes old dead task, capped at 3 attempts
        files.append({"id": "f4", "kind": "drive#file", "name": "retry.mp4", "size": "400", "hash": "hr"})
        self.assertEqual(watch.check_watches(client_factory=factory)[0]["added"], 1)
        for expected_attempt in (2, 3):
            cur = runtime.read_queue()
            self.assertEqual(len(cur), 1)
            old_share = cur[0]["share"]
            cur[0]["dead"] = True
            runtime.write_queue(cur)
            res = watch.check_watches(client_factory=factory)
            self.assertEqual((res[0]["status"], res[0]["added"]), ("enqueued", 1))
            nxt = runtime.read_queue()
            self.assertEqual(len(nxt), 1)
            self.assertNotEqual(nxt[0]["share"], old_share)
            self.assertEqual(watch._load_watchlist()[0]["requeue_counts"]["hr"], expected_attempt)

        # After MAX_REQUEUE_ATTEMPTS (3), dead task remains untouched and won't loop forever
        cur = runtime.read_queue()
        cur[0]["dead"] = True
        runtime.write_queue(cur)
        res_cap = watch.check_watches(client_factory=factory)
        self.assertEqual(res_cap[0]["status"], "no_updates")
        self.assertEqual(len(runtime.read_queue()), 1)
        self.assertTrue(runtime.read_queue()[0]["dead"])

        # Once f4 is later downloaded, next check prunes its requeue_counts entry
        runtime.record_downloaded([dict(files[-1], size=int(files[-1]["size"]))], "SWC1")
        watch.check_watches(client_factory=factory)
        self.assertNotIn("requeue_counts", watch._load_watchlist()[0])


if __name__ == "__main__":
    unittest.main()
