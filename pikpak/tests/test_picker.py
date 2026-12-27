"""Offline unit tests for pikpak.picker (synthetic data only, zero network calls)."""

import http.client
from contextlib import closing
import json
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.request import Request, urlopen

import requests

from pikpak import rolling, runtime, watch
from pikpak.picker import __main__ as picker_cli
from pikpak.picker import qr, server, store


class FakeShareClient:
    """Synthetic multi-level PikPak share fixture."""

    def __init__(self):
        self.root_calls = 0
        self.detail_calls = []

    def get_share_root(self, share_id, pass_code="", parent_id=""):
        self.root_calls += 1
        return {
            "share_status": "OK",
            "title": "Synthetic Root",
            "pass_code_token": "tok-1",
            "expiration_left_seconds": "7200",
            "files": [
                {"id": "fld-a", "kind": "drive#folder", "name": "Alpha"},
                {"id": "fld-b", "kind": "drive#folder", "name": "Beta"},
                {
                    "id": "file-root",
                    "kind": "drive#file",
                    "name": "intro.mp4",
                    "size": str(2 * 1024**3),
                    "mime_type": "video/mp4",
                    "file_category": "VIDEO",
                    "thumbnail_link": "https://example.invalid/thumb1.jpg",
                    "video_media_metadata": {"duration": "125"},
                },
            ],
            "next_page_token": "",
        }

    def get_share_detail(self, share_id, pass_code_token, parent_id="", page_token=""):
        self.detail_calls.append((parent_id, page_token))
        if parent_id == "fld-a" and not page_token:
            return {
                "files": [
                    {"id": "fld-a1", "kind": "drive#folder", "name": "SubA1"},
                    {
                        "id": "file-a1",
                        "kind": "drive#file",
                        "name": "clip1.mp4",
                        "size": str(3 * 1024**3),
                        "mime_type": "video/mp4",
                        "file_category": "VIDEO",
                    },
                ],
                "next_page_token": "p2",
            }
        if parent_id == "fld-a" and page_token == "p2":
            return {
                "files": [
                    {
                        "id": "file-a2",
                        "kind": "drive#file",
                        "name": "readme.txt",
                        "size": "1024",
                        "mime_type": "text/plain",
                        "file_category": "OTHER",
                    }
                ],
                "next_page_token": "",
            }
        if parent_id == "fld-a1":
            return {
                "files": [
                    {
                        "id": "file-a1-deep",
                        "kind": "drive#file",
                        "name": "deep.mkv",
                        "size": str(5 * 1024**3),
                        "mime_type": "video/x-matroska",
                        "file_category": "VIDEO",
                    }
                ],
                "next_page_token": "",
            }
        if parent_id == "fld-b":
            return {
                "files": [
                    {
                        "id": "file-b1",
                        "kind": "drive#file",
                        "name": "clip_b.mp4",
                        "size": str(1 * 1024**3),
                        "mime_type": "video/mp4",
                        "file_category": "VIDEO",
                    }
                ],
                "next_page_token": "",
            }
        return {"files": [], "next_page_token": ""}


class PickerOfflineTests(unittest.TestCase):
    def setUp(self):
        runtime.HOME.mkdir(parents=True, exist_ok=True)
        tmp = tempfile.TemporaryDirectory(dir=runtime.HOME)
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        home = self.base / "isolated"
        home.mkdir()
        self.enterContext(patch.multiple(runtime, HOME=home, TASK=home / "task.json", QUEUE=home / "queue.json"))
        self.enterContext(patch.multiple(watch, HOME=home, TASK=home / "task.json"))
        self.enterContext(patch.object(server, "HOME", home))
        self.enterContext(patch.object(store, "HOME", home))
        self.store = store.PickerStore(self.base / "picker")
        self.network = self.enterContext(
            patch.object(requests.Session, "request", side_effect=AssertionError("unexpected HTTP"))
        )
        self.addCleanup(self.network.assert_not_called)

    def test_tree_revision_changes_only_on_rescan(self):
        scan = store.scan_share_tree(FakeShareClient(), "S_TREE")
        self.assertEqual(self.store.save_scanned_session(scan)["tree_rev"], 1)
        self.store.update_deleted("S_TREE", add_ids=["file-root"])
        self.assertEqual(self.store.load_session("S_TREE")["tree_rev"], 1)
        self.assertEqual(self.store.save_scanned_session(scan)["tree_rev"], 2)

    def test_parse_share_variants(self):
        self.assertEqual(store.parse_share("https://mypikpak.com/s/VOsX123"), ("VOsX123", ""))
        self.assertEqual(store.parse_share("https://mypikpak.com/s/VOsX123/Folder_9"), ("VOsX123", "Folder_9"))
        self.assertEqual(store.parse_share("share text https://mypikpak.com/s/VOsX123/Sub1 code 8888"), ("VOsX123", "Sub1"))
        self.assertEqual(store.parse_share("VOsX123/Sub1"), ("VOsX123", "Sub1"))
        with self.assertRaises(ValueError):
            store.parse_share("../escape")

    def test_subfolder_scans_exclude_root_siblings_and_keep_pagination(self):
        for scan in (watch.scan_share_with_hash, rolling.walk_share_with_ancestors, store.scan_share_tree):
            client = FakeShareClient()
            with self.subTest(scan=scan.__name__):
                res = scan(client, "S_TEST", start_parent_id="fld-a")
                if isinstance(res, dict):
                    files = res["tree"]["files"] + res["tree"]["folders"][0]["files"]
                else:
                    files = res[1]
                self.assertEqual({f["id"] for f in files}, {"file-a1", "file-a2", "file-a1-deep"})
                self.assertEqual(client.detail_calls, [("fld-a", ""), ("fld-a", "p2"), ("fld-a1", "")])
                self.assertTrue(all(f["ancestor_ids"][0] == "fld-a" for f in files))

    def test_scan_stats_prune_rescan_and_subset_manifest_compatibility(self):
        progress_marks = []
        session = store.scan_share_tree(
            FakeShareClient(),
            "S_TEST",
            on_progress=lambda flds, fls, sz: progress_marks.append((flds, fls, sz)),
        )
        self.assertTrue(progress_marks)
        saved = self.store.save_scanned_session(session)
        gb = 1024**3
        self.assertEqual(saved["stats"]["total_files"], 5)
        self.assertEqual(saved["stats"]["total_folders"], 3)
        self.assertEqual(saved["stats"]["total_bytes"], 11 * gb + 1024)

        upd = self.store.update_deleted("S_TEST", add_ids=["fld-a"])
        self.assertEqual(upd["stats"]["kept_files"], 2)
        self.assertEqual(upd["stats"]["kept_bytes"], 3 * gb)
        self.assertEqual(upd["stats"]["deleted_bytes"], 8 * gb + 1024)

        rescanned = store.scan_share_tree(FakeShareClient(), "S_TEST")
        merged = self.store.save_scanned_session(rescanned)
        self.assertEqual(merged["deleted_ids"], ["fld-a"])
        self.assertEqual(merged["stats"]["kept_files"], 2)

        exported = self.store.export_subset_manifest("S_TEST")
        manifest_path = Path(exported["path"])
        self.assertTrue(manifest_path.is_file())
        self.assertEqual(exported["file_count"], 2)
        self.assertEqual(exported["total_bytes"], 3 * gb)
        _, loaded_files = rolling.load_manifest(None, "S_TEST", "", "", manifest_path, rescan=False)
        self.assertEqual([f["id"] for f in loaded_files], ["file-root", "file-b1"])
        self.assertEqual(loaded_files[1]["ancestor_ids"], ["fld-b"])
        self.assertEqual(loaded_files[1]["rel_parts"], ["Beta", "clip_b.mp4"])
        with self.assertRaises(ValueError):
            rolling.load_manifest(None, "S_TEST", "", "", manifest_path, rescan=True)

    def test_http_api_end_to_end(self):
        httpd = server.create_server(port=0, store=self.store, client_factory=FakeShareClient)
        port = httpd.server_address[1]
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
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
            return resp.status, raw

        status, raw = req("GET", "/")
        self.assertEqual(status, 200)
        self.assertIn(b"PikPak", raw)

        status, raw = req("POST", "/api/scan", {"share": "https://mypikpak.com/s/S_HTTP"})
        self.assertEqual(status, 202)
        job_id = json.loads(raw)["job_id"]

        for _ in range(40):
            status, raw = req("GET", f"/api/scan/{job_id}")
            self.assertEqual(status, 200)
            job = json.loads(raw)
            if job["state"] != "running":
                break
            time.sleep(0.05)
        self.assertEqual(job["state"], "done")
        self.assertEqual(job["files"], 5)

        status, raw = req("POST", "/api/scan", {"share": "S_HTTP"})
        self.assertEqual(status, 200)
        self.assertTrue(json.loads(raw)["cached"])

        status, raw = req("POST", "/api/sessions/S_HTTP/deleted", {"add": ["fld-a1"]})
        self.assertEqual(status, 200)
        res = json.loads(raw)
        self.assertEqual(res["stats"]["kept_files"], 4)
        self.assertEqual(res["undo_depth"], 1)

        status, raw = req("POST", "/api/sessions/S_HTTP/deleted", {"add": ["file-root"]})
        self.assertEqual(status, 200)
        res = json.loads(raw)
        self.assertEqual(res["stats"]["kept_files"], 3)
        self.assertEqual(res["undo_depth"], 2)

        # Lightweight state endpoint reflects persisted deleted_ids and undo_depth across devices/reloads
        status, raw = req("GET", "/api/sessions/S_HTTP/state")
        self.assertEqual(status, 200)
        st = json.loads(raw)
        self.assertEqual(st["deleted_ids"], ["file-root", "fld-a1"])
        self.assertEqual(st["undo_depth"], 2)

        status, raw = req("POST", "/api/sessions/S_HTTP/export", {})
        self.assertEqual(status, 200)
        exp = json.loads(raw)
        self.assertEqual(exp["file_count"], 3)

        status, raw = req("GET", "/api/sessions/S_HTTP/export/download")
        self.assertEqual(status, 200)
        dl = json.loads(raw)
        self.assertTrue(dl["subset"])
        self.assertEqual(len(dl["files"]), 3)

        # Persisted undo pops step-by-step on server
        status, raw = req("POST", "/api/sessions/S_HTTP/undo", {})
        self.assertEqual(status, 200)
        undone = json.loads(raw)
        self.assertTrue(undone["undone"])
        self.assertEqual(undone["deleted_ids"], ["fld-a1"])
        self.assertEqual(undone["undo_depth"], 1)

        status, raw = req("POST", "/api/sessions/S_HTTP/undo", {})
        self.assertEqual(status, 200)
        undone = json.loads(raw)
        self.assertTrue(undone["undone"])
        self.assertEqual(undone["deleted_ids"], [])
        self.assertEqual(undone["undo_depth"], 0)

        status, raw = req("POST", "/api/sessions/S_HTTP/undo", {})
        self.assertEqual(status, 200)
        self.assertFalse(json.loads(raw)["undone"])

        status, _ = req("GET", "/api/sessions/..%2Fsecret")
        self.assertEqual(status, 400)

    def test_lan_token_cookie_gate(self):
        httpd = server.create_server(
            port=0,
            auth_token="secret-pin-123",
            lan_ips=["192.168.1.50"],
            store=self.store,
            client_factory=FakeShareClient,
        )
        port = httpd.server_address[1]
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)

        def req(method, path, headers=None):
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            conn.request(method, path, headers=headers or {})
            resp = conn.getresponse()
            raw = resp.read()
            set_cookie = resp.getheader("Set-Cookie")
            conn.close()
            return resp.status, raw, set_cookie

        status, _, _ = req("GET", "/")
        self.assertEqual(status, 403)
        status, _, _ = req("GET", "/api/sessions")
        self.assertEqual(status, 403)
        status, _, _ = req("GET", "/api/connect")
        self.assertEqual(status, 403)

        status, _, cookie = req("GET", "/?token=secret-pin-123")
        self.assertEqual(status, 200)
        self.assertIsNotNone(cookie)
        cookie_pair = cookie.split(";", 1)[0]

        status, raw, _ = req("GET", "/api/sessions", headers={"Cookie": cookie_pair})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw), {"sessions": [], "summary": {"dup_groups": 0, "dup_bytes": 0}})

        status, raw, _ = req("GET", "/api/connect", headers={"Cookie": cookie_pair})
        self.assertEqual(status, 200)
        conn_info = json.loads(raw)
        self.assertTrue(conn_info["lan"])
        self.assertEqual(conn_info["entries"][0]["url"], f"http://192.168.1.50:{port}/?token=secret-pin-123")
        self.assertIn("<svg", conn_info["entries"][0]["qr_svg"])

    def test_qr_encoder_spec_invariants(self):
        # ISO/IEC 18004 Annex C format string for ECC Level L, mask 0 is 0x77C4 (111011111000100)
        self.assertEqual(qr._format_bits_l(0), 0x77C4)
        for sample, expected_dim in (
            ("http://10.0.0.2/", 21),  # V1 (16 bytes <= 17)
            ("http://192.168.100.123:18765/?token=AbCdEfGhIjKlMnOp", 29),  # V3 (52 bytes <= 53)
            ("http://192.168.100.123:18765/?token=" + "a" * 80, 41),  # V6 (116 bytes <= 134, 2 blocks)
        ):
            m = qr.encode_qr_matrix(sample)
            self.assertEqual(len(m), expected_dim)
            self.assertTrue(all(len(row) == expected_dim for row in m))
            # Top-left finder center and borders
            self.assertEqual(m[0][:7], [1, 1, 1, 1, 1, 1, 1])
            self.assertEqual(m[3][3], 1)
            self.assertEqual(m[expected_dim - 8][8], 1)  # fixed dark module
            svg = qr.render_qr_svg(sample)
            self.assertIn(f'viewBox="0 0 {expected_dim + 8} {expected_dim + 8}"', svg)

    def test_cloudflared_tunnel_connect_and_lifecycle(self):
        class FakeProc:
            def __init__(self, lines):
                self.stdout = iter(lines)
                self._terminated = False

            def poll(self):
                return 0 if self._terminated else None

            def wait(self, timeout=None):
                self._terminated = True
                return 0

            def terminate(self):
                self._terminated = True

            def kill(self):
                self._terminated = True

        fake_lines = [
            "INF +------------------------------------------------------------+\n",
            "INF |  https://demo-picker-test.trycloudflare.com                |\n",
        ]
        tunnel = server.CloudflaredTunnel(
            18765,
            executable="fake-cloudflared",
            popen_factory=lambda *a, **kw: FakeProc(fake_lines),
        )
        tunnel.start()
        snap = tunnel.wait_ready(timeout=2.0)
        self.assertEqual(snap["status"], "ready")
        self.assertEqual(snap["url"], "https://demo-picker-test.trycloudflare.com")

        httpd = server.create_server(
            port=0,
            auth_token="tok-tunnel-99",
            tunnel=tunnel,
            store=self.store,
            client_factory=FakeShareClient,
        )
        port = httpd.server_address[1]
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)

        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request("GET", "/?token=tok-tunnel-99", headers={"X-Forwarded-Proto": "https"})
        resp = conn.getresponse()
        resp.read()
        set_cookie = resp.getheader("Set-Cookie") or ""
        conn.close()
        self.assertEqual(resp.status, 200)
        self.assertIn("Secure", set_cookie)

        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request("GET", "/api/connect", headers={"X-Picker-Token": "tok-tunnel-99"})
        resp = conn.getresponse()
        info = json.loads(resp.read())
        conn.close()
        self.assertEqual(resp.status, 200)
        self.assertEqual(info["tunnel_status"], "ready")
        self.assertEqual(info["entries"][0]["kind"], "tunnel")
        self.assertEqual(
            info["entries"][0]["url"],
            "https://demo-picker-test.trycloudflare.com/?token=tok-tunnel-99",
        )
        self.assertIn("<svg", info["entries"][0]["qr_svg"])

        tunnel.stop()
        self.assertEqual(tunnel.snapshot()["status"], "stopped")

    def test_copied_delete_bucket_records_undo_and_subset_isolation(self):
        session = store.scan_share_tree(FakeShareClient(), "S_BUCKETS")
        self.store.save_scanned_session(session)
        gb = 1024**3

        # Direct delete fld-a1 (5 GB) and copied-ID auto-delete fld-b (1 GB)
        r1 = self.store.update_deleted("S_BUCKETS", bucket="direct", add_ids=["fld-a1"])
        self.assertEqual(r1["deleted_ids"], ["fld-a1"])
        self.assertEqual(r1["copied_deleted_ids"], [])

        r2 = self.store.update_deleted("S_BUCKETS", bucket="copied", add_ids=["fld-b"])
        self.assertEqual(r2["deleted_ids"], ["fld-a1"])
        self.assertEqual(r2["copied_deleted_ids"], ["fld-b"])
        self.assertEqual(r2["stats"]["direct_deleted_bytes"], 5 * gb)
        self.assertEqual(r2["stats"]["copied_deleted_bytes"], 1 * gb)
        self.assertEqual(r2["stats"]["kept_files"], 3)
        self.assertEqual(r2["stats"]["kept_bytes"], 5 * gb + 1024)

        # Separate shareable record JSON files are written automatically
        direct_file = self.store.exports_dir / "records_direct_S_BUCKETS.json"
        copied_file = self.store.exports_dir / "records_copied_S_BUCKETS.json"
        self.assertTrue(direct_file.is_file())
        self.assertTrue(copied_file.is_file())
        direct_rec = json.loads(direct_file.read_text(encoding="utf-8"))
        copied_rec = json.loads(copied_file.read_text(encoding="utf-8"))
        self.assertEqual(direct_rec["bucket"], "direct")
        self.assertEqual(direct_rec["ids"], ["fld-a1"])
        self.assertEqual(copied_rec["bucket"], "copied")
        self.assertEqual(copied_rec["ids"], ["fld-b"])
        self.assertEqual(copied_rec["items"][0]["share_url"], "https://mypikpak.com/s/S_BUCKETS/fld-b")

        # Subset manifest skips both buckets
        manifest, _ = self.store.build_subset_manifest("S_BUCKETS")
        self.assertEqual([f["id"] for f in manifest["files"]], ["file-root", "file-a1", "file-a2"])

        # Rescan preserves both buckets separately
        merged = self.store.save_scanned_session(store.scan_share_tree(FakeShareClient(), "S_BUCKETS"))
        self.assertEqual(merged["deleted_ids"], ["fld-a1"])
        self.assertEqual(merged["copied_deleted_ids"], ["fld-b"])

        # Direct deleting a copied item moves it cleanly out of copied_deleted_ids
        r3 = self.store.update_deleted("S_BUCKETS", bucket="direct", add_ids=["fld-b"])
        self.assertEqual(r3["deleted_ids"], ["fld-a1", "fld-b"])
        self.assertEqual(r3["copied_deleted_ids"], [])
        self.assertFalse(copied_file.exists())

        # Undo restores both buckets atomically
        u1 = self.store.undo_deleted("S_BUCKETS")
        self.assertEqual(u1["deleted_ids"], ["fld-a1"])
        self.assertEqual(u1["copied_deleted_ids"], ["fld-b"])
        self.assertTrue(copied_file.is_file())

        # Legacy list-only undo entry remains compatible
        sess_path = self.store._session_path("S_BUCKETS")
        raw = json.loads(sess_path.read_text(encoding="utf-8"))
        raw["undo_stack"].append([])
        sess_path.write_text(json.dumps(raw), encoding="utf-8")
        u_legacy = self.store.undo_deleted("S_BUCKETS")
        self.assertEqual(u_legacy["deleted_ids"], [])
        self.assertEqual(u_legacy["copied_deleted_ids"], ["fld-b"])

        # HTTP endpoint serves separate downloadable record JSONs
        httpd = server.create_server(port=0, store=self.store, client_factory=FakeShareClient)
        port = httpd.server_address[1]
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)

        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request("POST", "/api/sessions/S_BUCKETS/deleted", json.dumps({"bucket": "copied", "add": ["file-root"]}), {"Content-Type": "application/json"})
        resp = conn.getresponse()
        body = json.loads(resp.read())
        conn.close()
        self.assertEqual(resp.status, 200)
        self.assertEqual(body["copied_deleted_ids"], ["file-root", "fld-b"])

        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request("GET", "/api/sessions/S_BUCKETS/records/download?bucket=copied")
        resp = conn.getresponse()
        dl = json.loads(resp.read())
        conn.close()
        self.assertEqual(resp.status, 200)
        self.assertEqual(dl["bucket"], "copied")
        self.assertEqual(dl["ids"], ["file-root", "fld-b"])
        self.assertEqual(dl["items"][0]["share_url"], "https://mypikpak.com/s/S_BUCKETS")

        # Invalid bucket rejected
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request("GET", "/api/sessions/S_BUCKETS/records/download?bucket=other")
        resp = conn.getresponse()
        resp.read()
        conn.close()
        self.assertEqual(resp.status, 400)

        # Restoring both buckets clears both record files
        self.store.update_deleted("S_BUCKETS", bucket="both", set_ids=[])
        self.assertFalse(direct_file.exists())
        self.assertFalse(copied_file.exists())

    def test_session_selection_keeps_source_and_hash(self):
        runtime.atomic_json(runtime.HOME / "auth.json", {})
        for key in ("S_ONE", "S_TWO"):
            sess = store.scan_share_tree(FakeShareClient(), key)
            sess["tree"]["files"][0]["hash"] = key
            self.store.save_scanned_session(sess)
        for ids in (["file-root"], ["file-root", "file-a1"]):
            res = server.queue_bridge.enqueue_ids_from_session(
                "S_ONE", ids, out_dir=str(self.base), store=self.store)
            item = next(t for t in runtime.read_queue() if t["share"] == res["share"])
            manifest = runtime.read_json(Path(item["manifest"]))
            self.assertEqual(manifest["share_id"], "S_ONE")
            self.assertEqual(manifest["files"][0]["hash"], "s_one")
            self.assertTrue(item["subset"])
        with self.assertRaisesRegex(ValueError, "invalid_manifest"):
            server.queue_bridge.enqueue_ids_from_session(
                "S_ONE", ["file-root", "missing"], out_dir=str(self.base), store=self.store)

    def test_folder_enqueue_and_preview_exclude_filtered_children(self):
        runtime.atomic_json(runtime.HOME / "auth.json", {})
        sess = store.scan_share_tree(FakeShareClient(), "S_EXCL")
        self.store.save_scanned_session(sess)
        # Mark one direct file (file-a1) in direct bucket and subfolder (fld-a1 -> file-a1-deep) in copied bucket
        self.store.update_deleted("S_EXCL", bucket="direct", set_ids=["file-a1"])
        self.store.update_deleted("S_EXCL", bucket="copied", set_ids=["fld-a1"])

        # Preview via bare folder ID excludes filtered children & updates direct_items
        prev = server.queue_bridge.preview_input(
            "fld-a", out_dir=str(self.base), store=self.store, client_factory=FakeShareClient
        )
        self.assertEqual(prev["excluded_count"], 2)
        self.assertEqual(prev["file_count"], 1)
        self.assertEqual([it["name"] for it in prev["direct_items"]], ["readme.txt"])

        # Folder enqueue excludes both filtered child file and filtered child subfolder
        res = server.queue_bridge.enqueue_ids_from_session(
            "S_EXCL", ["fld-a"], out_dir=str(self.base), store=self.store
        )
        self.assertEqual(res["excluded_count"], 2)
        self.assertEqual(res["file_count"], 1)
        self.assertTrue(res["was_new"])
        item = next(t for t in runtime.read_queue() if t["share"] == res["share"])
        manifest = runtime.read_json(Path(item["manifest"]))
        self.assertEqual([f["id"] for f in manifest["files"]], ["file-a2"])

        # Repeating enqueue with the same filtered state deduplicates (was_new=False)
        res_dup = server.queue_bridge.enqueue_ids_from_session(
            "S_EXCL", ["fld-a"], out_dir=str(self.base), store=self.store
        )
        self.assertFalse(res_dup["was_new"])
        self.assertEqual(res_dup["share"], res["share"])

        # Explicit selection still includes a deleted item if passed directly
        res_exp = server.queue_bridge.enqueue_ids_from_session(
            "S_EXCL", ["fld-a", "file-a1"], out_dir=str(self.base), store=self.store
        )
        self.assertEqual(res_exp["excluded_count"], 1)
        item_exp = next(t for t in runtime.read_queue() if t["share"] == res_exp["share"])
        manifest_exp = runtime.read_json(Path(item_exp["manifest"]))
        self.assertEqual({f["id"] for f in manifest_exp["files"]}, {"file-a1", "file-a2"})

        # Enqueueing a folder whose children are all filtered raises all_filtered_out (and HTTP 400)
        self.store.update_deleted("S_EXCL", bucket="direct", set_ids=["file-a1", "file-a2"])
        with self.assertRaisesRegex(ValueError, "all_filtered_out"):
            server.queue_bridge.enqueue_ids_from_session(
                "S_EXCL", ["fld-a"], out_dir=str(self.base), store=self.store
            )

        httpd = server.create_server(port=0, store=self.store, client_factory=FakeShareClient)
        port = httpd.server_address[1]
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        body = json.dumps({"session_key": "S_EXCL", "ids": ["fld-a"], "out": str(self.base)}).encode("utf-8")
        conn.request("POST", "/api/queue/enqueue-batch", body=body, headers={"Content-Type": "application/json"})
        resp = conn.getresponse()
        raw = json.loads(resp.read())
        conn.close()
        self.assertEqual(resp.status, 400)
        self.assertEqual(raw["error"], "all_filtered_out")

    def test_rank_matches_scheduler_and_excludes_blocked_tasks(self):
        now = int(time.time())
        def task(key, **extra):
            mp = self.base / (key + ".json")
            runtime.atomic_json(mp, {"files": [{"size": 10}]})
            return dict(share=key, out=str(self.base), manifest=str(mp), **extra)
        runtime.write_queue([task("expired", expires_at=now-1), task("urgent", expires_at=now+3600),
                             task("held", retry_after=now+100, preempt=True), task("dead", dead=True, preempt=True)])
        preview = server.queue_bridge.preview_input("S_NEW", out_dir=str(self.base), store=self.store,
                                                     client_factory=FakeShareClient, deep=True, preempt=False)
        self.assertEqual(preview["predicted_rank"], 2)
        rows = server.queue_bridge.queue_snapshot()["queued"]
        self.assertEqual([r["share"] for r in rows[:2]], ["urgent", "expired"])

    def test_queue_snapshot_includes_recent_completed_tasks(self):
        runtime.atomic_json(runtime.HOME / "manifest_S_ACT.json", {
            "share_id": "S_ACT", "parent_id": "", "files": [{"id": "a", "name": "act.mp4", "size": 10, "rel_parts": ["ActDir", "act.mp4"]}]
        })
        runtime.atomic_json(runtime.HOME / "status_S_ACT.json", {
            "state": "done", "done_files": 1, "total_files": 1, "total_bytes": 10, "updated_at": "2026-12-27 01:00:00", "pid": 0, "pending_delete": 0
        })
        runtime.atomic_json(runtime.TASK, {"share": "S_ACT", "out": str(self.base), "status": str(runtime.HOME / "status_S_ACT.json")})
        runtime.atomic_json(runtime.HOME / "manifest_S_OLD.json", {
            "share_id": "S_OLD", "parent_id": "fld1", "files": [{"id": "o", "name": "old.mp4", "size": 50, "rel_parts": ["OldDir", "old.mp4"]}]
        })
        runtime.atomic_json(runtime.HOME / "status_S_OLD.json", {
            "state": "done", "done_files": 1, "total_files": 1, "total_bytes": 50, "updated_at": "2026-12-26 20:00:00"
        })
        runtime.atomic_json(runtime.HOME / "manifest_S_NEW.w_1.json", {
            "share_id": "S_NEW", "parent_id": "w_1", "subset": True, "files": [{"id": "n", "name": "clip.mp4", "size": 99, "rel_parts": ["clip.mp4"]}]
        })
        runtime.atomic_json(runtime.HOME / "status_S_NEW.w_1.json", {
            "state": "done_with_failures", "done_files": 1, "total_files": 2, "total_bytes": 99, "failed_count": 1, "updated_at": "2026-12-26 23:00:00"
        })
        recent = server.queue_bridge.queue_snapshot()["recent"]
        self.assertEqual([r["share"] for r in recent], ["S_NEW/w_1", "S_OLD/fld1"])
        self.assertEqual([r["label"] for r in recent], ["clip", "OldDir"])
        self.assertEqual([r["state"] for r in recent], ["done_with_failures", "done"])

    def test_scan_overlaps_parent_pagination_and_preserves_page_order(self):
        child_started = threading.Event()
        class Pages:
            def get_share_root(self, *args, **kw):
                return {"files": [{"kind": "drive#folder", "id": "child"}], "next_page_token": "a"}

            def get_share_detail(self, *args, parent_id="", page_token=""):
                if parent_id:
                    child_started.set()
                    return {"files": []}
                if not child_started.wait(1):
                    raise AssertionError("parent pagination blocked child")
                if page_token == "a":
                    return {"files": [], "next_page_token": "b"}
                return {"files": [{"id": "last", "size": 7 * 1024**4}]}

        events = []
        data = store.scan_share_tree(Pages(), "OVERLAP", on_progress_detail=lambda *args: events.append(args))
        self.assertEqual(data["tree"]["files"][0]["id"], "last")
        self.assertEqual(events[-1], (2, 1, 1, 7 * 1024**4))
        self.assertEqual(len(events), 4)

    def test_scan_rejects_pagination_and_folder_cycles(self):
        class Cycle:
            def get_share_root(self, *args, **kw):
                return {"files": [], "next_page_token": "loop"}
            def get_share_detail(self, *args, **kw):
                self.calls += 1
                if self.calls > 2:
                    raise AssertionError("loop")
                return self.get_share_root()

        client = Cycle()
        client.calls = 0
        with self.assertRaisesRegex(RuntimeError, "scan_page_loop"):
            store.scan_share_tree(client, "LOOP")
        client.calls = 0
        client.get_share_root = lambda *a, **kw: {"files": [{"id": "dir", "kind": "drive#folder"}]}
        with self.assertRaisesRegex(RuntimeError, "scan_folder_loop"):
            store.scan_share_tree(client, "LOOP")

    def test_resume_scan_after_process_restart_and_expired_cursor(self):
        from types import SimpleNamespace

        class Interrupted:
            mode = "offline"
            calls = []
            def get_share_root(self, *args, **kwargs):
                return {"files": [{"id": "d", "kind": "drive#folder"}],
                        "pass_code_token": "not-for-disk"}

            def get_share_detail(self, *args, parent_id="", page_token=""):
                self.calls.append(page_token)
                if not page_token:
                    return {"files": [{"id": "first", "size": 5}], "next_page_token": "p"}
                if self.mode == "offline":
                    raise requests.Timeout()
                if self.mode == "expired":
                    self.mode = "online"
                    raise runtime.StageHTTPError("share_api", SimpleNamespace(status_code=400), "invalid_page_token")
                return {"files": [{"id": "last", "size": 8}]}

        def scan(fresh=False):
            manager = server.ScanManager(store.PickerStore(self.store.root_dir), Interrupted)
            job = manager.start("SAVE", "", fresh=fresh)
            for _ in range(200):
                job = manager.get(job["job_id"])
                if job["state"] != "running":
                    return job
                time.sleep(.01)
            self.fail("scan did not finish")

        self.store.save_scanned_session(store.scan_share_tree(FakeShareClient(), "SAVE"))
        for mode, expected in [("online", ["p"]), ("expired", ["p", "", "p"])]:
            Interrupted.mode = "offline"
            before = self.store.load_session("SAVE")
            self.assertEqual(scan(fresh=True)["state"], "error")
            self.assertEqual(self.store.load_session("SAVE"), before)
            self.assertEqual(store.ScanCheckpoint.pending(self.store.root_dir), {"SAVE": 2})
            self.assertNotIn(b"not-for-disk", (self.store.root_dir / "scan.sqlite3").read_bytes())
            Interrupted.mode = mode
            Interrupted.calls.clear()
            done = scan()
            self.assertEqual(done["state"], "done")
            self.assertEqual(Interrupted.calls, expected)
            self.assertEqual((done["files"], done["total_bytes"]), (2, 13))
            self.assertEqual(store.ScanCheckpoint.pending(self.store.root_dir), {})
            self.assertEqual(self.store.load_session("SAVE")["tree_rev"], before["tree_rev"] + 1)

    def test_scan_checkpoint_scope_expiry_and_force_restart(self):
        root = self.store.root_dir
        for key in ("S", "S.sub"):
            with closing(store.ScanCheckpoint(root, key)) as cp:
                cp.save("d", "", {"files": [{"id": "x"}]})
        with closing(store.ScanCheckpoint(root, "S", fresh=True)) as cp:
            self.assertIsNone(cp.read("d", ""))
        self.assertEqual(store.ScanCheckpoint.pending(root), {"S.sub": 1})
        with patch.object(store.time, "time", return_value=time.time() + 86401):
            self.assertEqual(store.ScanCheckpoint.pending(root), {})
            with closing(store.ScanCheckpoint(root, "S.sub")) as cp:
                self.assertFalse(cp.resuming)

    def test_scan_share_tree_reports_folders_scanned_progress(self):
        events = []
        sess = store.scan_share_tree(
            FakeShareClient(), "S_PROG",
            on_progress_detail=lambda scanned, folders, files, total: events.append((scanned, folders, files, total)),
        )
        self.assertTrue(events)
        scanned_seq = [e[0] for e in events]
        self.assertEqual(scanned_seq, sorted(scanned_seq))
        total_folders = store.compute_stats(sess["tree"], [], [])["total_folders"]
        self.assertEqual(events[-1][0], total_folders + 1)
        self.assertEqual(events[-1][1], total_folders)

    def test_scan_share_tree_runs_folders_concurrently_and_preserves_order(self):
        barrier_hit = threading.Event()
        active_cnt = 0
        peak_cnt = 0
        lock = threading.Lock()

        class ParallelFakeClient:
            def get_share_root(self, share_id, pass_code="", parent_id=""):
                return {
                    "share_status": "OK", "title": "Par", "pass_code_token": "tok",
                    "files": [{"id": f"d{i}", "kind": "drive#folder", "name": f"D{i}"} for i in range(4)],
                    "next_page_token": "",
                }

            def get_share_detail(self, share_id, pass_code_token, parent_id="", page_token=""):
                nonlocal active_cnt, peak_cnt
                with lock:
                    active_cnt += 1
                    peak_cnt = max(peak_cnt, active_cnt)
                    if active_cnt >= 2:
                        barrier_hit.set()
                try:
                    barrier_hit.wait(timeout=1.0)
                    return {"files": [{"id": f"f-{parent_id}", "kind": "drive#file", "name": "x.mp4", "size": "10"}], "next_page_token": ""}
                finally:
                    with lock:
                        active_cnt -= 1

        sess = store.scan_share_tree(ParallelFakeClient(), "S_PAR", max_workers=4)
        self.assertGreaterEqual(peak_cnt, 2)
        self.assertEqual([f["id"] for f in sess["tree"]["folders"]], ["d0", "d1", "d2", "d3"])
        self.assertEqual([f["files"][0]["id"] for f in sess["tree"]["folders"]], ["f-d0", "f-d1", "f-d2", "f-d3"])

    def test_parse_share_extracts_embedded_url_with_glued_cjk_text(self):
        self.assertEqual(
            store.parse_share("O-O: 12-26 22:25:32\n看这个https://mypikpak.com/s/S_MIXED，密码123"),
            ("S_MIXED", ""),
        )
        self.assertEqual(
            store.parse_share("前缀mypikpak.com/s/S_BARE/fld1。后记"),
            ("S_BARE", "fld1"),
        )

    def test_session_status_ids_marks_cross_share_sources(self):
        s_a = store.scan_share_tree(FakeShareClient(), "S_CROSS_A")
        s_a["title"] = "ShareAlpha"
        s_a["tree"]["files"][0]["hash"] = "h_shared"
        self.store.save_scanned_session(s_a)

        s_b = store.scan_share_tree(FakeShareClient(), "S_CROSS_B")
        s_b["title"] = "ShareBeta"
        s_b["tree"]["files"][0]["hash"] = "h_shared"
        s_b["tree"]["folders"][0]["files"][0]["hash"] = "h_dl_other"
        s_b["tree"]["folders"][1]["files"][0]["hash"] = "h_q_other"
        self.store.save_scanned_session(s_b)

        runtime.record_downloaded(
            [{"id": "other-dl-id", "size": 3 * 1024**3, "hash": "h_dl_other"}],
            "S_DL_EXT",
        )
        q_manifest = runtime.HOME / "manifest_S_Q_EXT.json"
        runtime.atomic_json(q_manifest, {
            "share_id": "S_Q_EXT",
            "files": [{"id": "other-q-id", "size": 1024**3, "hash": "h_q_other"}],
        })
        runtime.write_queue([{"share": "S_Q_EXT/w_1", "out": str(self.base), "manifest": str(q_manifest)}])

        st = server.queue_bridge.session_status_ids(
            s_b["tree"], current_key="S_CROSS_B", current_share_id="S_CROSS_B", store=self.store
        )
        self.assertEqual(st["other_sources"], {"file-root": ["ShareAlpha"]})
        self.assertEqual(st["other_dl_map"], {"file-a1": "S_DL_EXT"})
        self.assertEqual(st["other_q_map"], {"file-b1": "S_Q_EXT"})

    def test_library_dup_summary_counts_cross_share_pairs_and_invalidates(self):
        s_a = store.scan_share_tree(FakeShareClient(), "S_SUM_A")
        s_a["tree"]["files"][0]["hash"] = "h_shared"
        s_a["tree"]["files"][0]["size"] = 2048
        s_a["tree"]["folders"][0]["files"][0]["hash"] = "h_only_a"
        self.store.save_scanned_session(s_a)
        self.assertEqual(server.queue_bridge.library_dup_summary(self.store), {"dup_groups": 0, "dup_bytes": 0})

        s_b = store.scan_share_tree(FakeShareClient(), "S_SUM_B")
        s_b["tree"]["files"][0]["hash"] = "h_shared"
        s_b["tree"]["files"][0]["size"] = 2048
        s_b["tree"]["folders"][0]["files"][0]["hash"] = "h_only_b"
        self.store.save_scanned_session(s_b)
        self.assertEqual(server.queue_bridge.library_dup_summary(self.store), {"dup_groups": 1, "dup_bytes": 2048})

    def test_session_api_slims_tree_and_lazy_skeleton_items(self):
        session = store.scan_share_tree(FakeShareClient(), "S_SLIM")
        session["tree"]["files"][0]["hash"] = "h_dup"
        session["tree"]["files"][0]["size"] = 100
        session["tree"]["folders"][0]["files"][0]["hash"] = "h_dup"
        session["tree"]["folders"][0]["files"][0]["size"] = 100
        session["tree"]["folders"][0]["files"][0]["name"] = "dup_copy.mp4"
        self.store.save_scanned_session(session)
        self.store.update_deleted("S_SLIM", bucket="direct", add_ids=["file-b1"])

        httpd = server.create_server(port=0, store=self.store)
        port = httpd.server_address[1]
        t = threading.Thread(target=httpd.serve_forever, daemon=True)
        t.start()
        try:
            def get_json(path):
                with urlopen(f"http://127.0.0.1:{port}{path}", timeout=5) as r:
                    return json.loads(r.read().decode("utf-8"))

            full = get_json("/api/sessions/S_SLIM")
            f0 = full["tree"]["files"][0]
            self.assertNotIn("rel_parts", f0)
            self.assertNotIn("ancestor_ids", f0)
            self.assertNotIn("parent_id", f0)
            self.assertNotIn("rel_parts", full["tree"])

            # Backend export still retains full rel_parts/ancestor_ids from disk/cache
            manifest, _ = self.store.build_subset_manifest("S_SLIM")
            self.assertTrue(manifest["files"])
            self.assertIn("rel_parts", manifest["files"][0])
            self.assertIn("ancestor_ids", manifest["files"][0])

            # Lazy skeleton omits files array & reports dup counts
            lazy = get_json("/api/sessions/S_SLIM?lazy=force")
            self.assertTrue(lazy["lazy"])
            self.assertNotIn("files", lazy["tree"])
            self.assertEqual(lazy["dup_file_count"], 2)
            self.assertEqual(lazy["dup_group_count"], 1)

            # /items handles folder browse, dup view, search, deleted, pagination
            root_page = get_json("/api/sessions/S_SLIM/items?folder=__ROOT__&filter=active&limit=1")
            self.assertEqual(len(root_page["items"]), 1)
            self.assertTrue(root_page["has_more"])
            dup_page = get_json("/api/sessions/S_SLIM/items?filter=dup")
            self.assertEqual(dup_page["total"], 2)
            del_page = get_json("/api/sessions/S_SLIM/items?filter=deleted")
            self.assertEqual([it["id"] for it in del_page["items"]], ["file-b1"])

            # /filenames excludes deleted by default, includes with include_deleted=1
            names_active = get_json("/api/sessions/S_SLIM/filenames?folder=__ROOT__")
            names_all = get_json("/api/sessions/S_SLIM/filenames?folder=__ROOT__&include_deleted=1")
            self.assertEqual(names_all["count"], names_active["count"] + 1)
            sub_names = get_json("/api/sessions/S_SLIM/filenames?folder=fld-a")
            self.assertEqual(sub_names["names"], ["dup_copy.mp4", "readme.txt", "deep.mkv"])
            # Deleting all files inside fld-b hides fld-b from active /items
            fld_b_active = get_json("/api/sessions/S_SLIM/items?folder=__ROOT__&filter=active")
            self.assertNotIn("fld-b", [it["id"] for it in fld_b_active["items"]])
        finally:
            httpd.shutdown()
            httpd.server_close()

    def test_cross_share_delete_propagation_and_undo(self):
        s_a = store.scan_share_tree(FakeShareClient(), "S_PROP_A")
        s_a["tree"]["files"][0]["hash"] = "h_only_in_a"
        s_a["tree"]["files"][0]["size"] = 500
        # Duplicate inside A itself: deleting 1 of 2 copies must NOT propagate to B
        s_a["tree"]["folders"][0]["files"][0]["hash"] = "h_dup_in_a"
        s_a["tree"]["folders"][0]["files"][0]["size"] = 700
        s_a["tree"]["folders"][1]["files"][0]["hash"] = "h_dup_in_a"
        s_a["tree"]["folders"][1]["files"][0]["size"] = 700
        self.store.save_scanned_session(s_a)

        s_b = store.scan_share_tree(FakeShareClient(), "S_PROP_B")
        s_b["tree"]["files"][0]["hash"] = "h_only_in_a"
        s_b["tree"]["files"][0]["size"] = 500
        s_b["tree"]["folders"][0]["files"][0]["hash"] = "h_dup_in_a"
        s_b["tree"]["folders"][0]["files"][0]["size"] = 700
        s_b["tree"]["folders"][1]["files"][0]["hash"] = "h_only_in_a"
        s_b["tree"]["folders"][1]["files"][0]["size"] = 500
        self.store.save_scanned_session(s_b)
        # Mark B's file-b1 as copied_deleted; propagation must NOT overwrite it
        self.store.update_deleted("S_PROP_B", bucket="copied", add_ids=["file-b1"])
        rev_b_init = self.store.load_session("S_PROP_B")["rev"]

        httpd = server.create_server(port=0, store=self.store)
        port = httpd.server_address[1]
        t = threading.Thread(target=httpd.serve_forever, daemon=True)
        t.start()
        try:
            def post_json(path, body):
                req = Request(
                    f"http://127.0.0.1:{port}{path}",
                    data=json.dumps(body).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urlopen(req, timeout=5) as r:
                    return json.loads(r.read().decode("utf-8"))

            # Deleting 1 of 2 copies of h_dup_in_a in A must NOT propagate to B or mark other_del_map
            r1 = post_json("/api/sessions/S_PROP_A/deleted", {"bucket": "direct", "add": ["file-a1"], "client_id": "c1"})
            self.assertEqual(r1.get("propagated_files", 0), 0)
            st_b = server.queue_bridge.session_status_ids(
                self.store.load_session("S_PROP_B")["tree"],
                current_key="S_PROP_B",
                current_share_id="S_PROP_B",
                store=self.store,
            )
            self.assertNotIn("file-a1", st_b["other_del_map"])

            # Deleting the ONLY copy of h_only_in_a in A MUST propagate to B's active copy (not copied_deleted file-b1)
            r2 = post_json("/api/sessions/S_PROP_A/deleted", {"bucket": "direct", "add": ["file-root"], "client_id": "c1"})
            self.assertEqual(r2["propagated_sessions"], 1)
            self.assertEqual(r2["propagated_files"], 1)
            b_after = self.store.load_session("S_PROP_B")
            self.assertIn("file-root", b_after["deleted_ids"])
            self.assertIn("file-b1", b_after["copied_deleted_ids"])
            self.assertNotIn("file-b1", b_after["deleted_ids"])
            self.assertGreater(b_after["rev"], rev_b_init)

            # Undo in A must revert both A and B cleanly
            ru = post_json("/api/sessions/S_PROP_A/undo", {"client_id": "c1"})
            self.assertTrue(ru["undone"])
            self.assertEqual(ru["undo_propagated_sessions"], 1)
            self.assertEqual(ru["undo_propagated_files"], 1)
            self.assertNotIn("file-root", self.store.load_session("S_PROP_A")["deleted_ids"])
            self.assertNotIn("file-root", self.store.load_session("S_PROP_B")["deleted_ids"])
        finally:
            httpd.shutdown()
            httpd.server_close()

    def test_session_status_ids_cross_share_deleted_copied_dedup_and_fallbacks(self):
        rt_home = self.base / "rt_fb"
        out_dir = self.base / "out_fb"
        out_dir.mkdir(parents=True, exist_ok=True)
        rt_home.mkdir(parents=True, exist_ok=True)

        s_a = store.scan_share_tree(FakeShareClient(), "S_DED_A")
        s_a["tree"]["files"][0]["hash"] = "h_del_other"
        s_a["tree"]["files"][0]["size"] = 300
        s_a["tree"]["folders"][0]["files"][0]["hash"] = "h_cop_other"
        s_a["tree"]["folders"][0]["files"][0]["size"] = 400
        s_a["tree"]["folders"][1]["files"][0]["hash"] = ""
        s_a["tree"]["folders"][1]["files"][0]["name"] = "MatchByName.mp4"
        s_a["tree"]["folders"][1]["files"][0]["size"] = 500
        self.store.save_scanned_session(s_a)
        # Whole-folder delete cascades to child in S_DED_A
        self.store.update_deleted("S_DED_A", bucket="direct", add_ids=["file-root"])
        self.store.update_deleted("S_DED_A", bucket="copied", add_ids=["fld-a"])

        s_b = store.scan_share_tree(FakeShareClient(), "S_DED_B")
        s_b["tree"]["files"][0]["hash"] = "h_del_other"
        s_b["tree"]["files"][0]["size"] = 300
        s_b["tree"]["folders"][0]["files"][0]["hash"] = "h_cop_other"
        s_b["tree"]["folders"][0]["files"][0]["size"] = 400
        s_b["tree"]["folders"][1]["files"][0]["hash"] = ""
        s_b["tree"]["folders"][1]["files"][0]["name"] = "matchbyname.mp4"
        s_b["tree"]["folders"][1]["files"][0]["size"] = 500
        self.store.save_scanned_session(s_b)

        st_b = server.queue_bridge.session_status_ids(
            s_b["tree"], current_key="S_DED_B", current_share_id="S_DED_B", store=self.store
        )
        self.assertEqual(st_b["other_del_map"], {"file-root": ["Synthetic Root"]})
        self.assertEqual(st_b["other_copied_map"], {"file-a1": ["Synthetic Root"]})
        self.assertIn("file-b1", st_b["other_name_sources"])

        # Prepare dead source share manifest in rt_home for fallback finder
        dead_manifest = rt_home / "manifest_S_DEAD.json"
        runtime.atomic_json(dead_manifest, {
            "share_id": "S_DEAD",
            "files": [
                {"id": "d1", "name": "dead_one.mp4", "size": 300, "hash": "h_del_other"},
                {"id": "d2", "name": "dead_miss.mp4", "size": 999, "hash": "h_nowhere"},
            ],
        })
        runtime.atomic_json(rt_home / "queue.json", [
            {"share": "S_DEAD", "out": str(out_dir), "manifest": str(dead_manifest), "dead": True}
        ])

        httpd = server.create_server(port=0, store=self.store)
        port = httpd.server_address[1]
        t = threading.Thread(target=httpd.serve_forever, daemon=True)
        t.start()
        try:
            def post_json(path, body):
                req = Request(
                    f"http://127.0.0.1:{port}{path}",
                    data=json.dumps(body).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urlopen(req, timeout=5) as r:
                    return json.loads(r.read().decode("utf-8"))

            with patch.object(runtime, "HOME", rt_home):
                # Dedup preview & apply (must NOT propagate deletions to S_DED_A!)
                prev = post_json("/api/sessions/S_DED_B/dedup-plan", {"apply": False})
                self.assertEqual(prev["other_del"]["count"], 1)
                self.assertEqual(prev["handled"]["count"], 1)
                self.assertEqual(prev["total_count"], 2)
                applied = post_json("/api/sessions/S_DED_B/dedup-plan", {"apply": True, "client_id": "c1"})
                self.assertEqual(applied["applied_count"], 2)
                self.assertEqual(applied["propagated_files"], 0)
                self.assertIn("file-root", applied["deleted_ids"])
                self.assertIn("file-a1", applied["deleted_ids"])

                # Fallback finder MUST still locate deleted copies in Recycle Bin!
                fb = post_json("/api/queue/fallbacks", {"share": "S_DEAD", "out": str(out_dir)})
                self.assertEqual(fb["missing_total"], 2)
                self.assertEqual(fb["matched_files"], 1)
                self.assertEqual(fb["all_names"], ["dead_one.mp4", "dead_miss.mp4"])
                self.assertEqual(fb["unmatched_names"], ["dead_miss.mp4"])
                self.assertEqual(len(fb["backups"]), 2)
                self.assertGreaterEqual(fb["backups"][0]["deleted_count"], 1)
        finally:
            httpd.shutdown()
            httpd.server_close()

    def test_rescan_does_not_erase_unreadable_screening_state(self):
        session = store.scan_share_tree(FakeShareClient(), "S_TEST")
        self.store.save_scanned_session(session)
        path = self.store.sessions_dir / "S_TEST.json"
        path.write_bytes(b"{")
        with self.assertRaises(ValueError):
            self.store.save_scanned_session(session)
        self.assertEqual(path.read_bytes(), b"{")

    def test_queue_bridge_preview_enqueue_and_toggle_preempt(self):
        rt_home = self.base / "rt"
        rt_task = rt_home / "task.json"
        rt_queue = rt_home / "queue.json"
        out_dir = self.base / "out"
        auth_file = rt_home / "auth.json"
        active_manifest = rt_home / "manifest_S_MAIN.json"
        runtime.atomic_json(auth_file, {"ok": True})
        runtime.atomic_json(active_manifest, {"share_id": "S_MAIN", "files": []})
        runtime.atomic_json(rt_task, {
            "share": "S_MAIN",
            "out": str(out_dir),
            "auth": str(auth_file),
            "manifest": str(active_manifest),
            "status": str(rt_home / "status_S_MAIN.json"),
            "log": str(rt_home / "queue_S_MAIN.log"),
        })
        self.enterContext(patch.multiple(runtime, HOME=rt_home, TASK=rt_task, QUEUE=rt_queue))

        session = store.scan_share_tree(FakeShareClient(), "S_Q")
        self.store.save_scanned_session(session)
        # Mark file-b1 as already downloaded locally
        runtime.record_downloaded([{"id": "file-b1", "size": 1024**3}], "S_Q")

        httpd = server.create_server(port=0, store=self.store, client_factory=FakeShareClient)
        port = httpd.server_address[1]
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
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

        # Bare folder ID resolves instantly from local picker session & counts downloaded hit
        st, prev = req("POST", "/api/queue/preview", {"input": "fld-b", "preempt": True})
        self.assertEqual(st, 200)
        self.assertEqual(prev["kind"], "dir")
        self.assertEqual(prev["share_arg"], "S_Q/fld-b")
        self.assertEqual(prev["already_downloaded"], 1)
        self.assertEqual(prev["predicted_rank"], 1)

        # Enqueue folder fld-b (1 GB) and single file file-root (2 GB) from same share without collision
        st, eq1 = req("POST", "/api/queue/enqueue", {"input": "fld-b", "preempt": True})
        self.assertEqual(st, 200)
        self.assertEqual(eq1["already_downloaded"], 1)
        self.assertTrue((rt_home / "manifest_S_Q.fld-b.json").is_file())
        self.assertTrue(runtime.read_json(rt_home / "manifest_S_Q.fld-b.json")["subset"])

        # Preview routing hash returns explicit actionable error
        st, err = req("POST", "/api/queue/preview", {"input": "https://mypikpak.com/s/S_Q/BAD_ROUTE_HASH"})
        self.assertEqual(st, 400)
        self.assertEqual(err["error"], "routing_hash_not_found")

        # Live root preview for unseen share avoids full recursive walk
        st, live = req("POST", "/api/queue/preview", {"input": "https://mypikpak.com/s/S_NEW"})
        self.assertEqual(st, 200)
        self.assertFalse(live["complete"])
        self.assertEqual(live["source"], "live_root")

        # Enqueue larger sibling file-root (2 GB): SJF places fld-b (1 GB) ahead of file-root (2 GB)
        st, eq2 = req("POST", "/api/queue/enqueue", {"input": "file-root", "preempt": True})
        self.assertEqual(st, 200)
        self.assertEqual([x["share"] for x in eq2["queue"]["queued"]], ["S_Q/fld-b", "S_Q/file-root"])

        # Toggle preempt off on fld-b re-sorts file-root to #1
        st, snap = req("POST", "/api/queue/toggle-preempt", {"share": "S_Q/fld-b", "out": str(out_dir), "preempt": False})
        self.assertEqual(st, 200)
        self.assertEqual([x["share"] for x in snap["queued"]], ["S_Q/file-root", "S_Q/fld-b"])

        # Session load and state expose downloaded_ids and queued_ids for badges
        st, sdata = req("GET", "/api/sessions/S_Q")
        self.assertEqual(st, 200)
        self.assertEqual(sdata["downloaded_ids"], ["file-b1"])
        self.assertEqual(sdata["queued_ids"], ["file-root"])

        st, state_data = req("GET", "/api/sessions/S_Q/state")
        self.assertEqual(st, 200)
        self.assertEqual(state_data["downloaded_ids"], ["file-b1"])
        self.assertEqual(state_data["queued_ids"], ["file-root"])

        # Active mini dashboard extracts live rate, overall_pct, free, and active_streams
        runtime.atomic_json(rt_home / "status_S_MAIN.json", {
            "state": "daily_limit_wait",
            "done_files": 2,
            "total_files": 10,
            "done_bytes": 1024,
            "total_bytes": 4096,
            "overall_pct": "37.5%",
            "quota": {"free": "3.20 GB"},
            "failed_count": 1,
            "last_event": "daily_download_size_exceeded",
            "updated_at": "2026-12-25 02:50:00",
            "active_downloads": {
                "tag1": {"written_bytes": 512, "downloaded": "512 B", "total": "1 KB", "pct": "50.0%", "speed": "200.00 KB/s", "speed_bps": 204800}
            },
        })
        st, qsnap = req("GET", "/api/queue")
        self.assertEqual(st, 200)
        self.assertEqual(qsnap["active"]["state"], "daily_limit_wait")
        self.assertEqual(qsnap["active"]["free"], "3.20 GB")
        self.assertEqual(qsnap["active"]["overall_pct"], "37.5%")
        self.assertFalse(qsnap["active"]["live"])
        self.assertFalse(qsnap["downloader_running"])
        self.assertEqual(qsnap["active"]["rate"], "")
        self.assertEqual(qsnap["active"]["failed_count"], 1)
        self.assertEqual(qsnap["active"]["active_streams"], [])
        status_path = rt_home / "status_S_MAIN.json"
        snapshot = runtime.read_json(status_path)
        with patch.object(runtime, "process_running", return_value=True):
            runtime.atomic_json(status_path, dict(snapshot, pid=999991, updated_at="2000-01-01 00:00:00"))
            stale = server.queue_bridge.queue_snapshot()["active"]
            self.assertTrue(stale["stale"])
            self.assertEqual(stale["rate"], "")
            runtime.atomic_json(status_path, dict(snapshot, pid=999991, updated_at=time.strftime("%Y-%m-%d %H:%M:%S")))
            snapshot = server.queue_bridge.queue_snapshot()
            live_row = snapshot["active"]
            self.assertTrue(snapshot["downloader_running"])
            self.assertEqual(snapshot["downloader_pid"], 999991)
            self.assertEqual(live_row["rate"], "200.00 KB/s")
            self.assertEqual(len(live_row["active_streams"]), 1)

        # Batch enqueue combines multiple selected IDs into a single subset manifest
        st, beq = req("POST", "/api/queue/enqueue-batch", {"session_key": "S_Q", "ids": ["fld-a1", "file-a1"], "preempt": True})
        self.assertEqual(st, 200)
        self.assertEqual(beq["file_count"], 2)
        self.assertTrue(beq["share"].startswith("S_Q/batch_"))

        # Export-enqueue skips both direct and copied deletes and enqueues remaining subset
        self.store.update_deleted("S_Q", bucket="direct", add_ids=["fld-a"])
        self.store.update_deleted("S_Q", bucket="copied", add_ids=["file-root"])
        st, eeq = req("POST", "/api/sessions/S_Q/export/enqueue", {"preempt": False})
        self.assertEqual(st, 200)
        self.assertEqual(eeq["file_count"], 1)
        self.assertEqual(eeq["already_downloaded"], 1)

        # Remove queued task works and rejects active task
        st, rsnap = req("POST", "/api/queue/remove", {"share": beq["share"], "out": str(out_dir)})
        self.assertEqual(st, 200)
        self.assertNotIn(beq["share"], [x["share"] for x in rsnap["queued"]])
        st, rerr = req("POST", "/api/queue/remove", {"share": "S_MAIN", "out": str(out_dir)})
        self.assertEqual(st, 400)
        self.assertEqual(rerr["error"], "already_active")

        # Undo linked to enqueue removes the newly queued task and restores copied_deleted_ids
        self.assertTrue(beq["was_new"])
        self.assertEqual(beq["out"], str(out_dir))
        st, beq2 = req("POST", "/api/queue/enqueue-batch", {"session_key": "S_Q", "ids": ["fld-a1", "file-a1"], "preempt": True})
        self.assertEqual(st, 200)
        self.assertTrue(beq2["was_new"])
        st, beq2_dup = req("POST", "/api/queue/enqueue-batch", {"session_key": "S_Q", "ids": ["fld-a1", "file-a1"], "preempt": True})
        self.assertEqual(st, 200)
        self.assertFalse(beq2_dup["was_new"])
        st, _ = req("POST", "/api/sessions/S_Q/deleted", {
            "bucket": "copied",
            "add": ["file-a2"],
            "undo_enqueue": [{"share": beq2["share"], "out": beq2["out"]}],
        })
        self.assertEqual(st, 200)
        st, ures = req("POST", "/api/sessions/S_Q/undo", {})
        self.assertEqual(st, 200)
        self.assertTrue(ures["undone"])
        self.assertEqual(ures["dequeued_count"], 1)
        self.assertEqual(ures["dequeue_skipped_active"], 0)
        self.assertNotIn("file-a2", ures["copied_deleted_ids"])
        self.assertNotIn(beq2["share"], [x["share"] for x in ures["queue"]["queued"]])

        # Undo whose task has already become active restores marks without interrupting active task
        st, _ = req("POST", "/api/sessions/S_Q/deleted", {
            "bucket": "copied",
            "add": ["file-a2"],
            "undo_enqueue": [{"share": "S_MAIN", "out": str(out_dir)}],
        })
        self.assertEqual(st, 200)
        st, ures2 = req("POST", "/api/sessions/S_Q/undo", {})
        self.assertEqual(st, 200)
        self.assertEqual(ures2["dequeued_count"], 0)
        self.assertEqual(ures2["dequeue_skipped_active"], 1)
        self.assertNotIn("file-a2", ures2["copied_deleted_ids"])

    def test_detached_tunnel_persists_token_reuses_and_survives_stop(self):
        rt_home = self.base / "rt_tun"
        self.enterContext(patch.multiple(runtime, HOME=rt_home))
        tok1 = server.load_or_create_tunnel_token(rt_home / "picker" / "tunnel_token.txt")
        tok2 = server.load_or_create_tunnel_token(rt_home / "picker" / "tunnel_token.txt")
        self.assertEqual(tok1, tok2)
        self.assertGreaterEqual(len(tok1), 16)

        spawn_count = [0]

        class DetachedFakeProc:
            def __init__(self, stdout_fp):
                self.pid = 424242
                self.returncode = None
                stdout_fp.write("INF | https://persist-demo.trycloudflare.com |\n")
                stdout_fp.flush()

            def poll(self):
                return None

            def terminate(self):
                raise AssertionError("detached tunnel must not be terminated on normal stop()")

        def fake_popen(cmd, stdout=None, **kw):
            spawn_count[0] += 1
            return DetachedFakeProc(stdout)

        state_file = rt_home / "picker" / "tunnel_state.json"
        log_file = rt_home / "picker" / "tunnel.log"
        t1 = server.CloudflaredTunnel(
            18765,
            executable="fake-cloudflared",
            popen_factory=fake_popen,
            detached=True,
            state_path=state_file,
            log_path=log_file,
        )
        t1.start()
        snap1 = t1.wait_ready(timeout=2.0)
        self.assertEqual(snap1["status"], "ready")
        self.assertEqual(snap1["url"], "https://persist-demo.trycloudflare.com")
        self.assertFalse(snap1["reused"])
        self.assertEqual(spawn_count[0], 1)
        t1.stop()  # Must leave detached tunnel alive!

        # Second instance reuses the recorded alive PID and URL without spawning a new tunnel
        t2 = server.CloudflaredTunnel(
            18765,
            executable="fake-cloudflared",
            popen_factory=fake_popen,
            detached=True,
            state_path=state_file,
            log_path=log_file,
        )
        with patch.object(server, "process_running", return_value=True):
            t2.start()
        snap2 = t2.wait_ready(timeout=2.0)
        self.assertEqual(snap2["status"], "ready")
        self.assertEqual(snap2["url"], "https://persist-demo.trycloudflare.com")
        self.assertTrue(snap2["reused"])
        self.assertEqual(spawn_count[0], 1)

    def test_cli_enables_and_restores_prevent_sleep(self):
        class FakeServer:
            server_address = ("127.0.0.1", 18765)

            def __init__(self):
                self.closed = False

            def serve_forever(self):
                raise KeyboardInterrupt

            def server_close(self):
                self.closed = True

        fake_srv = FakeServer()
        with (
            patch.object(picker_cli, "create_server", return_value=fake_srv),
            patch.object(picker_cli, "set_prevent_sleep", return_value=True) as mock_sleep,
        ):
            rc = picker_cli.main(["--no-browser"])
        self.assertEqual(rc, 0)
        self.assertTrue(fake_srv.closed)
        self.assertEqual([c.args for c in mock_sleep.call_args_list], [(True,), (False,)])

    @unittest.skipUnless(sys.platform == "win32", "Windows launcher")
    def test_one_click_launcher_passes_flags(self):
        project = Path(__file__).resolve().parent.parent
        with tempfile.TemporaryDirectory(dir=project / "tests", prefix="mock picker ") as tmp:
            folder = Path(tmp)
            (folder / "一键启动.bat").write_bytes((project / "一键启动.bat").read_bytes())
            (folder / "启动工作台.bat").write_bytes(b"@echo %*\r\n")
            result = subprocess.run(["cmd.exe", "/d", "/c", "一键启动.bat"], cwd=folder,
                                    capture_output=True, timeout=10)
            self.assertEqual(result.returncode, 0)
            self.assertEqual(result.stdout.strip(), b"--background --tunnel --resume-downloader")

    @unittest.skipUnless(sys.platform == "win32", "Windows launcher")
    def test_workbench_launcher_has_background_and_stop_picker(self):
        project = Path(__file__).resolve().parent.parent
        text = (project / "启动工作台.bat").read_text(encoding="utf-8")
        self.assertIn('if /I "%~1"=="--background" goto background', text)
        self.assertIn(":background", text)
        self.assertIn("-WindowStyle Hidden", text)
        self.assertIn("[8] 停止后台网页后端", text)
        self.assertIn(":stop_picker", text)
        self.assertIn(r'pikpak\runtime\picker\server.pid', text)

    def test_one_click_reuses_picker_and_handles_downloader_state(self):
        with (
            patch.object(picker_cli, "create_server", side_effect=OSError),
            patch.object(picker_cli, "_is_existing_picker_alive", return_value=True),
            patch.object(picker_cli, "load_or_create_tunnel_token", return_value="test"),
            patch.object(picker_cli, "CloudflaredTunnel") as tunnel,
            patch.object(picker_cli.webbrowser, "open") as browser,
            patch.object(picker_cli.queue_bridge, "start_downloader") as start,
            patch("builtins.print") as output,
        ):
            start.side_effect = [None, ValueError("already_running"), ValueError("missing_task"),
                                 ValueError("missing_auth"), OSError("private")]
            for label in ("后台续跑", "已在运行", "暂无", "登录态", "未能启动"):
                output.reset_mock()
                self.assertEqual(picker_cli.main(["--tunnel", "--resume-downloader"]), 0)
                self.assertIn(label, str(output.call_args_list))
                self.assertNotIn("private", str(output.call_args_list))
            self.assertEqual(start.call_count, 5)
            self.assertEqual(browser.call_count, 5)
            tunnel.return_value.start.assert_not_called()
            picker_cli.main(["--tunnel"])
            self.assertEqual(start.call_count, 5)

    def test_cloudflared_portable_fallback_first(self):
        expected = Path(server.__file__).resolve().parent.parent / "bin" / "cloudflared.exe"
        self.assertIn(expected, server._CLOUDFLARED_FALLBACKS)
        self.assertEqual(server._CLOUDFLARED_FALLBACKS[0], expected)
        self.assertTrue(all(str(p).lower().endswith("cloudflared.exe") for p in server._CLOUDFLARED_FALLBACKS))

    def test_gzip_response_and_cold_start_downloader(self):
        import gzip as _gzip

        httpd = server.create_server(port=0, store=self.store, client_factory=FakeShareClient)
        port = httpd.server_address[1]
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request("GET", "/", headers={"Accept-Encoding": "gzip"})
        resp = conn.getresponse()
        raw = resp.read()
        enc = resp.getheader("Content-Encoding")
        conn.close()
        self.assertEqual(resp.status, 200)
        self.assertEqual(enc, "gzip")
        self.assertIn(b"PikPak", _gzip.decompress(raw))

        # Cold-start: no task.json, but runnable item exists in queue.json + valid auth
        rt_dir = self.base / "cold_rt"
        rt_dir.mkdir()
        auth_p = rt_dir / "auth.json"
        runtime.atomic_json(auth_p, {"deviceid": "0" * 32, "credentials": {"refresh_token": "r1"}})
        q_p = rt_dir / "queue.json"
        t_p = rt_dir / "task.json"
        runtime.atomic_json(q_p, [{"share": "SCOLD", "out": str(self.base / "out_c"), "auth": str(auth_p), "status": str(rt_dir / "s_c.json")}])
        with (
            patch.object(runtime, "HOME", rt_dir),
            patch.object(runtime, "TASK", t_p),
            patch.object(runtime, "QUEUE", q_p),
        ):
            fake_proc = type("P", (), {"pid": 43210})()
            res = server.queue_bridge.start_downloader(popen_factory=lambda *a, **kw: fake_proc)
            self.assertEqual(res, {"started": True, "pid": 43210})
            self.assertTrue(runtime.expiry_flags(time.time() + 3600)[0])
            self.assertTrue(runtime.expiry_flags(time.time() - 10)[1])
            self.assertEqual(runtime.expiry_flags(None), (False, False))

        # History export returns clean snapshot without auth secrets
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request("GET", "/api/history/export")
        resp = conn.getresponse()
        body = resp.read().decode("utf-8")
        disp = resp.getheader("Content-Disposition") or ""
        conn.close()
        self.assertEqual(resp.status, 200)
        self.assertIn("pikpak_history_", disp)
        exported = json.loads(body)
        self.assertIn("downloaded", exported)
        self.assertIn("enqueued_tasks", exported)
        self.assertIn("tasks", exported)
        self.assertIn("picker_records", exported)
        self.assertIn("watches", exported)
        self.assertNotIn("refresh_token", body)

        # Video preview endpoint returns prioritized streams without touching auth
        with patch.object(
            FakeShareClient,
            "get_share_file_info",
            create=True,
            return_value={
                "file_info": {
                    "thumbnail_link": "https://example.invalid/t.jpg",
                    "medias": [
                        {"media_name": "Original", "resolution_name": "1080P", "link": {"url": "https://cdn.invalid/orig"}, "need_more_quota": False},
                        {"media_name": "480P", "resolution_name": "480P", "link": {"url": "https://cdn.invalid/480"}, "need_more_quota": False},
                        {"media_name": "720P", "resolution_name": "720P", "link": {"url": "https://cdn.invalid/720"}, "need_more_quota": False},
                        {"media_name": "Locked", "resolution_name": "4K", "link": {"url": "https://cdn.invalid/4k"}, "need_more_quota": True},
                    ],
                }
            },
        ):
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            conn.request("GET", "/api/preview/video?share_id=S_VID&file_id=file-root")
            resp = conn.getresponse()
            vdata = json.loads(resp.read())
            conn.close()
        self.assertEqual(resp.status, 200)
        self.assertEqual([s["label"] for s in vdata["streams"]], ["720P", "480P", "Original (1080P)"])

        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request("GET", "/api/preview/video?share_id=../bad&file_id=file-root")
        resp = conn.getresponse()
        resp.read()
        conn.close()
        self.assertEqual(resp.status, 400)

    def test_list_sessions_metadata_and_hash_retention(self):
        rt_home = self.base / "rt_meta"
        wl_path = rt_home / "watchlist.json"
        self.enterContext(patch.object(server.watch, "watchlist_path", return_value=wl_path))
        runtime.atomic_json(wl_path, [{"share": "S_WATCH"}, {"share": "S_EXPIRED/sub"}])
        now = time.time()

        def mk_session(key, sid, pid="", expires_at=None, updated_at=None):
            s = {
                "version": 1,
                "key": key,
                "share_id": sid,
                "parent_id": pid,
                "title": key,
                "scanned_at": "2026-12-20T00:00:00+00:00",
                "tree": {
                    "id": pid,
                    "name": key,
                    "parent_id": "",
                    "rel_parts": [],
                    "ancestor_ids": [pid] if pid else [],
                    "folders": [
                        {
                            "id": f"f-{key}",
                            "name": "sub",
                            "parent_id": pid,
                            "rel_parts": ["sub"],
                            "ancestor_ids": [f"f-{key}"],
                            "folders": [],
                            "files": [
                                {
                                    "id": f"fi-{key}",
                                    "name": "a.bin",
                                    "rel_parts": ["sub", "a.bin"],
                                    "ancestor_ids": [f"f-{key}"],
                                    "size": 100,
                                    "hash": "ABCD1234",
                                }
                            ],
                        }
                    ],
                    "files": [],
                },
                "deleted_ids": [],
                "copied_deleted_ids": [],
            }
            if expires_at is not None:
                s["expires_at"] = expires_at
            if updated_at is not None:
                s["updated_at"] = updated_at
            return s

        self.store.save_scanned_session(mk_session("S_WATCH", "S_WATCH", expires_at=now + 3600, updated_at="2026-12-25T01:00:00+00:00"))
        self.store.save_scanned_session(mk_session("S_EXPIRED.sub", "S_EXPIRED", pid="sub", expires_at=now - 60))
        self.store.save_scanned_session(mk_session("S_LATER", "S_LATER", expires_at=now + 100 * 3600))

        by_key = {row["key"]: row for row in self.store.list_sessions()}
        self.assertEqual(by_key["S_WATCH"]["updated_at"], "2026-12-25T01:00:00+00:00")
        self.assertTrue(by_key["S_WATCH"]["expiring_soon"])
        self.assertFalse(by_key["S_WATCH"]["expired"])
        self.assertTrue(by_key["S_WATCH"]["watched"])

        self.assertEqual(by_key["S_EXPIRED.sub"]["updated_at"], "2026-12-20T00:00:00+00:00")
        self.assertFalse(by_key["S_EXPIRED.sub"]["expiring_soon"])
        self.assertTrue(by_key["S_EXPIRED.sub"]["expired"])
        self.assertTrue(by_key["S_EXPIRED.sub"]["watched"])

        self.assertFalse(by_key["S_LATER"]["expiring_soon"])
        self.assertFalse(by_key["S_LATER"]["expired"])
        self.assertFalse(by_key["S_LATER"]["watched"])

        # Tolerate invalid watchlist JSON
        wl_path.write_text("{broken", encoding="utf-8")
        self.assertFalse({row["key"]: row for row in self.store.list_sessions()}["S_WATCH"]["watched"])

        # Hash is retained (lowercased) in folder collection and single-file lookup
        loaded = self.store.load_session("S_WATCH")
        folder_files, _ = server.queue_bridge._collect_folder_files(loaded["tree"]["folders"][0])
        self.assertEqual(folder_files[0]["hash"], "abcd1234")
        single = server.queue_bridge._find_in_sessions(self.store, "fi-S_WATCH")
        self.assertEqual(single["files"][0]["hash"], "abcd1234")

    def test_downloader_api_auth_and_lifecycle_mocked(self):
        rt_home = self.base / "rt_dl"
        rt_task = rt_home / "task.json"
        rt_queue = rt_home / "queue.json"
        wl_path = rt_home / "watchlist.json"
        out_dir = self.base / "out_dl"
        status_file = rt_home / "status_S_DL.json"
        auth_file = rt_home / "auth.json"
        runtime.atomic_json(rt_task, {
            "share": "S_DL",
            "out": str(out_dir),
            "auth": str(auth_file),
            "status": str(status_file),
            "log": str(rt_home / "queue_S_DL.log"),
        })
        runtime.atomic_json(status_file, {
            "pid": 999991,
            "state": "paused_errors",
            "done_bytes": 100,
            "total_bytes": 200,
            "overall_pct": "50.0%",
            "quota": {"free": "2.50 GB"},
            "rate": "100.00 KB/s",
        })
        self.enterContext(patch.multiple(runtime, HOME=rt_home, TASK=rt_task, QUEUE=rt_queue))
        self.enterContext(patch.object(server.watch, "watchlist_path", return_value=wl_path))
        self.enterContext(patch.object(runtime, "process_running", return_value=False))

        httpd = server.create_server(port=0, store=self.store, client_factory=FakeShareClient)
        port = httpd.server_address[1]
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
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

        st, dl = req("GET", "/api/downloader")
        self.assertEqual(st, 200)
        self.assertFalse(dl["running"])
        self.assertIsNone(dl["pid"])
        self.assertFalse(dl["has_auth"])
        self.assertFalse(dl["auth_valid"])
        self.assertEqual(dl["free"], "2.50 GB")
        self.assertEqual(dl["overall_pct"], "50.0%")
        self.assertEqual(dl["rate"], "")
        for secret_key in ("token", "access_token", "refresh_token", "cookie", "deviceid", "credentials"):
            self.assertNotIn(secret_key, dl)

        # Invalid JSON / schema rejected with safe label
        st, err = req("POST", "/api/downloader/auth", {"auth_json": "{bad"})
        self.assertEqual(st, 400)
        self.assertEqual(err["error"], "invalid_auth")
        st, err2 = req("POST", "/api/downloader/auth", {"auth_json": {"deviceid": "bad"}})
        self.assertEqual(st, 400)
        self.assertEqual(err2["error"], "invalid_auth")

        # Valid auth JSON string accepted and never echoed back
        valid_auth = {
            "deviceid": "0123456789abcdef0123456789abcdef",
            "credentials": {
                "access_token": "dummy-acc",
                "refresh_token": "dummy-ref",
            },
        }
        st, imp = req("POST", "/api/downloader/auth", {"auth_json": json.dumps(valid_auth)})
        self.assertEqual(st, 200)
        self.assertTrue(imp["logged_in"])
        self.assertTrue(imp["auth_valid"])
        self.assertTrue(imp["status"]["has_auth"])
        self.assertTrue(imp["status"]["auth_valid"])
        self.assertNotIn("dummy-ref", json.dumps(imp))
        self.assertNotIn("dummy-acc", json.dumps(imp))

        # Running downloader blocks auth import and start, allows mocked stop
        with patch.object(runtime, "process_running", return_value=True):
            st, rerr = req("POST", "/api/downloader/auth", {"auth_json": valid_auth})
            self.assertEqual(st, 400)
            self.assertEqual(rerr["error"], "downloader_running")
            with self.assertRaisesRegex(ValueError, "already_running"):
                server.queue_bridge.start_downloader()
            killed = []
            with self.assertRaisesRegex(ValueError, "process_changed"):
                server.queue_bridge.stop_downloader(stopper=killed.append, expected_pid=999990)
            self.assertFalse(killed)
            with patch.object(server.queue_bridge.subprocess, "run") as stop, patch.object(server.queue_bridge.os, "kill"):
                st, err = req("POST", "/api/downloader/stop", {"pid": 999990})
                stop.assert_not_called()
            self.assertEqual((st, err["error"]), (400, "process_changed"))
            stopped = server.queue_bridge.stop_downloader(stopper=killed.append)
            self.assertEqual(stopped, {"stopped": True, "pid": 999991})
            self.assertEqual(killed, [999991])

        # Start downloader uses mocked Popen with resume argv
        calls = []

        class MockProc:
            pid = 88888

        def fake_popen(cmd, **kw):
            calls.append((cmd, kw))
            return MockProc()

        started = server.queue_bridge.start_downloader(popen_factory=fake_popen)
        self.assertEqual(started, {"started": True, "pid": 88888})
        self.assertEqual(calls[0][0][-2:], ["pikpak", "resume"])
        with self.assertRaisesRegex(ValueError, "not_running"):
            server.queue_bridge.stop_downloader()

    def test_windows_stop_fails_closed_on_pid_reuse_or_command_failure(self):
        bridge = server.queue_bridge
        with patch.object(bridge.subprocess, "run") as run:
            run.return_value.returncode = 1
            with self.assertRaisesRegex(ValueError, "process_changed"):
                bridge.stop_windows_process(123, "downloader")
            self.assertEqual(run.call_count, 1)
            run.reset_mock()
            run.side_effect = [bridge.subprocess.CompletedProcess([], 0), bridge.subprocess.CompletedProcess([], 1)]
            with self.assertRaisesRegex(ValueError, "stop_failed"):
                bridge.stop_windows_process(123, "tunnel")

    def test_etag_304_session_revs_and_per_client_delta_undo(self):
        self.store.save_scanned_session(store.scan_share_tree(FakeShareClient(), "S_SYNC"))
        httpd = server.create_server(port=0, store=self.store, client_factory=FakeShareClient)
        port = httpd.server_address[1]
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)

        def req(method, path, payload=None, headers=None):
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            body = json.dumps(payload).encode("utf-8") if payload is not None else None
            hdrs = dict(headers or {})
            if payload is not None:
                hdrs["Content-Type"] = "application/json"
            conn.request(method, path, body=body, headers=hdrs)
            resp = conn.getresponse()
            raw = resp.read()
            etag = resp.getheader("ETag")
            conn.close()
            return resp.status, raw, etag

        # /api/queue returns ETag, session_revs, downloaded_rev, and 304 on match
        st, raw, q_etag = req("GET", "/api/queue")
        self.assertEqual(st, 200)
        self.assertTrue(q_etag and q_etag.startswith('W/"'))
        q_data = json.loads(raw)
        self.assertEqual(q_data["session_revs"].get("S_SYNC"), 1)
        self.assertEqual(q_data["downloaded_rev"], 0)

        st, raw, q_etag_304 = req("GET", "/api/queue", headers={"If-None-Match": q_etag})
        self.assertEqual(st, 304)
        self.assertEqual(raw, b"")
        self.assertEqual(q_etag_304, q_etag)

        # /api/sessions/<key>/state returns ETag and 304 on match
        st, raw, s_etag = req("GET", "/api/sessions/S_SYNC/state")
        self.assertEqual(st, 200)
        self.assertEqual(json.loads(raw)["rev"], 1)
        st, raw, _ = req("GET", "/api/sessions/S_SYNC/state", headers={"If-None-Match": s_etag})
        self.assertEqual((st, raw), (304, b""))

        # Client A deletes file-root; Client B deletes fld-b; Client A undo preserves Client B's deletion
        st, raw, _ = req("POST", "/api/sessions/S_SYNC/deleted", {"add": ["file-root"], "client_id": "tabA"})
        self.assertEqual(st, 200)
        self.assertEqual(json.loads(raw)["rev"], 2)
        st, raw, _ = req("POST", "/api/sessions/S_SYNC/deleted", {"add": ["fld-b"], "client_id": "tabB"})
        self.assertEqual(st, 200)
        self.assertEqual(json.loads(raw)["rev"], 3)

        st, raw, _ = req("POST", "/api/sessions/S_SYNC/undo", {"client_id": "tabA"})
        self.assertEqual(st, 200)
        undone_a = json.loads(raw)
        self.assertTrue(undone_a["undone"])
        self.assertEqual(undone_a["deleted_ids"], ["fld-b"])
        self.assertEqual(undone_a["rev"], 4)

        st, raw, _ = req("POST", "/api/sessions/S_SYNC/undo", {"client_id": "tabA"})
        self.assertEqual(st, 200)
        self.assertFalse(json.loads(raw)["undone"])
        self.assertEqual(json.loads(raw)["deleted_ids"], ["fld-b"])

        # State & queue ETags invalidate on session rev + downloaded_rev bump
        runtime.record_downloaded([{"id": "file-b1", "size": 100, "hash": "h1"}], "S_SYNC")
        st, raw, q_etag2 = req("GET", "/api/queue", headers={"If-None-Match": q_etag})
        self.assertEqual(st, 200)
        self.assertNotEqual(q_etag2, q_etag)
        q_data2 = json.loads(raw)
        self.assertEqual(q_data2["session_revs"].get("S_SYNC"), 4)
        self.assertGreater(q_data2["downloaded_rev"], 0)

        st, raw, s_etag2 = req("GET", "/api/sessions/S_SYNC/state", headers={"If-None-Match": s_etag})
        self.assertEqual(st, 200)
        self.assertNotEqual(s_etag2, s_etag)
        self.assertEqual(json.loads(raw)["rev"], 4)

        # Client B undo removes its own deletion cleanly
        st, raw, _ = req("POST", "/api/sessions/S_SYNC/undo", {"client_id": "tabB"})
        self.assertEqual(st, 200)
        self.assertEqual(json.loads(raw)["deleted_ids"], [])

    def test_history_hashes_export_import_and_session_records_import(self):
        self.store.save_scanned_session(store.scan_share_tree(FakeShareClient(), "S_HIST"))
        self.store.update_deleted("S_HIST", bucket="direct", add_ids=["fld-a1"])
        runtime.record_downloaded([{"id": "orig-id", "size": 500, "hash": "AABB1122"}], "S_HIST")

        httpd = server.create_server(port=0, store=self.store, client_factory=FakeShareClient)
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
            disp = resp.getheader("Content-Disposition") or ""
            conn.close()
            return resp.status, raw, disp

        # Hash-only export leaks zero share URLs, titles, or IDs
        st, raw, disp = req("GET", "/api/history/export?mode=hashes")
        self.assertEqual(st, 200)
        self.assertIn("pikpak_hashes_", disp)
        txt = raw.decode("utf-8")
        for forbidden in ("mypikpak.com", "Synthetic Root", "S_HIST", "orig-id", "picker_records", "enqueued_tasks"):
            self.assertNotIn(forbidden, txt)
        h_exp = json.loads(txt)
        self.assertEqual(h_exp["mode"], "hashes")
        self.assertEqual(h_exp["downloaded"]["by_hash"], {"aabb1122": {"size": 500}})

        # History import union-merges without overwriting existing records
        st, raw, _ = req("POST", "/api/history/import", {
            "downloaded": {
                "by_id": {"imp-id": {"size": 123}},
                "by_hash": {"aabb1122": {"size": 999}, "ccdd3344": {"size": 123}},
            }
        })
        self.assertEqual(st, 200)
        imp = json.loads(raw)
        self.assertEqual((imp["ok"], imp["added_ids"], imp["added_hashes"], imp["total_hashes"]), (True, 1, 1, 2))
        self.assertEqual(runtime.load_downloaded_hashes()["aabb1122"]["size"], 500)

        # Session records import union-merges direct + copied IDs and bumps rev
        st, raw, _ = req("POST", "/api/sessions/S_HIST/records/import", {
            "direct_ids": ["file-root"],
            "copied_ids": ["fld-b"],
            "mode": "union",
            "client_id": "tabImp",
        })
        self.assertEqual(st, 200)
        rec = json.loads(raw)
        self.assertTrue(rec["ok"])
        self.assertEqual((rec["imported_direct"], rec["imported_copied"]), (1, 1))
        self.assertEqual(rec["state"]["deleted_ids"], ["file-root", "fld-a1"])
        self.assertEqual(rec["state"]["copied_deleted_ids"], ["fld-b"])
        self.assertEqual(rec["state"]["rev"], 3)

    def test_power_endpoints_lan_auth_gate_and_rotate_token(self):
        httpd = server.create_server(
            port=0,
            auth_token="initial-token-123456",
            lan_ips=["192.168.1.50"],
            store=self.store,
            client_factory=FakeShareClient,
        )
        port = httpd.server_address[1]
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)

        def req(method, path, payload=None, headers=None):
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            body = json.dumps(payload).encode("utf-8") if payload is not None else None
            hdrs = dict(headers or {})
            if payload is not None:
                hdrs["Content-Type"] = "application/json"
            conn.request(method, path, body=body, headers=hdrs)
            resp = conn.getresponse()
            raw = resp.read()
            cookie = resp.getheader("Set-Cookie") or ""
            conn.close()
            return resp.status, json.loads(raw), cookie

        auth_hdr = {"X-Picker-Token": "initial-token-123456"}

        # GET/POST /api/power + POST /api/power/cancel-shutdown (mocked)
        st, p0, _ = req("GET", "/api/power", headers=auth_hdr)
        self.assertEqual(st, 200)
        self.assertEqual(p0, {"shutdown_on_complete": False, "sleep_on_daily_limit": False})
        st, p1, _ = req("POST", "/api/power", {"shutdown_on_complete": True, "sleep_on_daily_limit": True}, headers=auth_hdr)
        self.assertEqual(st, 200)
        self.assertEqual(p1, {"shutdown_on_complete": True, "sleep_on_daily_limit": True})
        st, perr, _ = req("POST", "/api/power", {"shutdown_on_complete": "yes"}, headers=auth_hdr)
        self.assertEqual((st, perr["error"]), (400, "invalid_power_policy"))
        with patch.object(runtime, "cancel_system_shutdown", return_value=True) as mock_cancel:
            st, cres, _ = req("POST", "/api/power/cancel-shutdown", {}, headers=auth_hdr)
        self.assertEqual((st, cres), (200, {"ok": True, "cancelled": True}))
        mock_cancel.assert_called_once_with()

        # POST /api/downloader/auth: non-loopback plain HTTP -> 403, X-Forwarded-Proto: https -> 200
        valid_auth = {
            "deviceid": "0123456789abcdef0123456789abcdef",
            "credentials": {"access_token": "dummy-acc", "refresh_token": "dummy-ref"},
        }
        with patch.object(server, "_LOOPBACK_ADDRS", frozenset()):
            st, r403, _ = req("POST", "/api/downloader/auth", {"auth_json": valid_auth}, headers=auth_hdr)
            self.assertEqual((st, r403["error"]), (403, "auth_import_local_or_https_only"))
            st, r200, _ = req(
                "POST",
                "/api/downloader/auth",
                {"auth_json": valid_auth},
                headers={**auth_hdr, "X-Forwarded-Proto": "https"},
            )
            self.assertEqual(st, 200)
            self.assertTrue(r200["logged_in"])

        # POST /api/connect/rotate-token updates server token, disk token, and Set-Cookie
        st, rot, set_cookie = req("POST", "/api/connect/rotate-token", {}, headers=auth_hdr)
        self.assertEqual(st, 200)
        self.assertTrue(rot["rotated"])
        self.assertIn(f"{server.TOKEN_COOKIE_NAME}=", set_cookie)
        cookie_pair = set_cookie.split(";", 1)[0]
        new_token = cookie_pair.split("=", 1)[1]
        self.assertNotEqual(new_token, "initial-token-123456")
        self.assertIn(f"?token={new_token}", rot["entries"][0]["url"])
        self.assertEqual((server.tunnel_dir() / "tunnel_token.txt").read_text(encoding="utf-8").strip(), new_token)

        # Old token rejected; new cookie accepted
        st, _, _ = req("GET", "/api/connect", headers=auth_hdr)
        self.assertEqual(st, 403)
        st, conn2, _ = req("GET", "/api/connect", headers={"Cookie": cookie_pair})
        self.assertEqual(st, 200)
        self.assertTrue(conn2["auth_enabled"])

    def test_preview_video_ranks_h264_before_hevc_and_returns_image_url(self):
        class MediaClient:
            def get_share_root(self, share_id, pass_code=""):
                return {"share_status": "OK", "pass_code_token": "tok-1"}

            def get_share_file_info(self, share_id, file_id, pass_code_token=""):
                if file_id == "vid1":
                    return {"file_info": {
                        "mime_type": "video/mp4",
                        "thumbnail_link": "https://cdn.example.invalid/t.jpg",
                        "medias": [
                            {"media_name": "720P", "resolution_name": "720P", "link": {"url": "https://cdn.example.invalid/hevc720"},
                             "video": {"video_codec": "hevc", "audio_codec": "aac"}},
                            {"media_name": "Original", "resolution_name": "720P", "link": {"url": "https://cdn.example.invalid/h264orig"},
                             "video": {"video_codec": "h264", "audio_codec": "aac"}},
                            {"media_name": "480P", "resolution_name": "480P", "link": {"url": "https://cdn.example.invalid/hls.m3u8"},
                             "video": {"video_codec": "h264", "audio_codec": "aac"}},
                        ],
                    }}
                return {"file_info": {
                    "mime_type": "image/jpeg",
                    "web_content_link": "https://cdn.example.invalid/full.jpg",
                    "thumbnail_link": "",
                }}

        reg = {}
        lock = threading.Lock()
        vid = server._fetch_video_streams(MediaClient, {}, threading.Lock(), "SHARE1", "vid1", stream_registry=reg, stream_lock=lock)
        self.assertEqual(vid["auth_mode"], "anon")
        self.assertEqual(vid["streams"][0]["url"], "https://cdn.example.invalid/h264orig")
        self.assertEqual(vid["streams"][0]["vcodec"], "h264")
        self.assertIn("H.264", vid["streams"][0]["label"])
        self.assertTrue(vid["streams"][0]["proxy_url"].startswith("/api/preview/stream?t="))
        self.assertEqual(vid["streams"][1]["url"], "https://cdn.example.invalid/hevc720")
        self.assertEqual(vid["streams"][2]["url"], "https://cdn.example.invalid/hls.m3u8")
        self.assertTrue(vid["streams"][2]["is_hls"])

        img = server._fetch_video_streams(MediaClient, {}, threading.Lock(), "SHARE1", "img1", stream_registry=reg, stream_lock=lock)
        self.assertEqual(img["image_url"], "https://cdn.example.invalid/full.jpg")
        self.assertTrue(img["image_proxy_url"].startswith("/api/preview/stream?t="))
        self.assertEqual(img["streams"], [])

    def test_preview_stream_proxy_allowlist_and_content_type_rewrite(self):
        class MediaClient:
            def get_share_root(self, share_id, pass_code=""):
                return {"share_status": "OK", "pass_code_token": "tok-1"}

            def get_share_file_info(self, share_id, file_id, pass_code_token=""):
                return {"file_info": {
                    "mime_type": "video/mp4",
                    "medias": [
                        {"media_name": "Original", "resolution_name": "720P", "link": {"url": "https://cdn.example.invalid/raw"},
                         "video": {"video_codec": "h264", "audio_codec": "aac"}},
                    ],
                }}

        class FakeUpstream:
            status_code = 206
            headers = {
                "Content-Type": "application/octet-stream",
                "Content-Length": "4",
                "Content-Range": "bytes 0-3/10",
            }
            def __init__(self):
                self.closed = False
            def iter_content(self, chunk_size=65536):
                yield b"DATA"
            def close(self):
                self.closed = True

        httpd = server.create_server(port=0, store=self.store, client_factory=MediaClient)
        port = httpd.server_address[1]
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)

        with urlopen(f"http://127.0.0.1:{port}/api/preview/video?share_id=SHARE1&file_id=vid1", timeout=5) as r:
            info = json.loads(r.read().decode("utf-8"))
        proxy_path = info["streams"][0]["proxy_url"]

        from urllib.error import HTTPError
        # Unknown token rejected
        with self.assertRaises(HTTPError) as ctx:
            urlopen(f"http://127.0.0.1:{port}/api/preview/stream?t=unknown_tok", timeout=5)
        self.assertEqual(ctx.exception.code, 404)

        fake_up = FakeUpstream()
        with patch.object(server.requests, "get", return_value=fake_up) as mock_get:
            req = Request(f"http://127.0.0.1:{port}{proxy_path}", headers={"Range": "bytes=0-3"})
            with urlopen(req, timeout=5) as r:
                body = r.read()
                self.assertEqual(r.status, 206)
                self.assertEqual(r.headers.get("Content-Type"), "video/mp4")
                self.assertEqual(r.headers.get("Content-Range"), "bytes 0-3/10")
                self.assertEqual(body, b"DATA")
            mock_get.assert_called_once()
            self.assertEqual(mock_get.call_args.kwargs["headers"].get("Range"), "bytes=0-3")
            self.assertTrue(fake_up.closed)

    def test_history_api_tasks_and_downloaded_files_search_pagination(self):
        runtime.HOME.mkdir(parents=True, exist_ok=True)
        runtime.atomic_json(runtime.HOME / "manifest_s1.json", {
            "share_id": "SH_ONE",
            "files": [{"id": "f1", "name": "alpha-clip.mp4", "size": 100, "rel_parts": ["FolderOne", "alpha-clip.mp4"]}],
        })
        runtime.atomic_json(runtime.HOME / "status_s1.json", {
            "state": "done", "done_files": 1, "total_files": 1, "total_bytes": 100,
            "updated_at": "2026-12-27T01:00:00",
        })
        runtime.atomic_json(runtime.HOME / "manifest_s2.json", {
            "share_id": "SH_TWO",
            "files": [{"id": "f2", "name": "beta-part.mp4", "size": 250, "rel_parts": ["FolderTwo", "beta-part.mp4"]}],
        })
        runtime.atomic_json(runtime.HOME / "status_s2.json", {
            "state": "done_with_failures", "done_files": 0, "total_files": 1, "total_bytes": 250,
            "failed_count": 1, "updated_at": "2026-12-27T02:00:00",
        })
        runtime.atomic_json(runtime.downloaded_path(), {
            "version": 2,
            "by_id": {
                "f1": {"size": 100, "share_id": "SH_ONE", "downloaded_at": "2026-12-27T01:00:00"},
                "f2": {"size": 250, "share_id": "SH_TWO", "downloaded_at": "2026-12-27T02:00:00"},
            },
            "by_hash": {},
        })

        httpd = server.create_server(port=0, store=self.store, client_factory=FakeShareClient)
        port = httpd.server_address[1]
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)

        with urlopen(f"http://127.0.0.1:{port}/api/history?tab=tasks&limit=1&offset=0", timeout=5) as r:
            t_page = json.loads(r.read().decode("utf-8"))
        self.assertEqual(t_page["total"], 2)
        self.assertTrue(t_page["has_more"])
        self.assertEqual(t_page["counts"]["done"], 1)
        self.assertEqual(t_page["counts"]["failed"], 1)
        self.assertEqual(t_page["items"][0]["label"], "FolderTwo")

        with urlopen(f"http://127.0.0.1:{port}/api/history?tab=tasks&status=done&q=alpha", timeout=5) as r:
            t_filt = json.loads(r.read().decode("utf-8"))
        self.assertEqual(t_filt["total"], 1)
        self.assertEqual(t_filt["items"][0]["share"], "SH_ONE")

        with urlopen(f"http://127.0.0.1:{port}/api/history?tab=files&q=beta", timeout=5) as r:
            f_res = json.loads(r.read().decode("utf-8"))
        self.assertEqual(f_res["total"], 1)
        self.assertEqual(f_res["items"][0]["name"], "beta-part.mp4")
        self.assertEqual(f_res["items"][0]["share_id"], "SH_TWO")


if __name__ == "__main__":
    unittest.main()
