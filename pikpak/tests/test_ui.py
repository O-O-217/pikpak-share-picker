"""Optional offline Chromium checks. All routes are fulfilled from synthetic data."""

import os
import re
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

from pikpak.picker import queue_bridge, server
from pikpak.picker.store import scan_share_tree

try:
    from playwright.sync_api import sync_playwright
except ImportError:
    sync_playwright = None


class SampleShare:
    def get_share_root(self, share_id, **kwargs):
        return {"title": share_id, "files": [
            {"kind": "drive#file", "id": str(i), "name": f"sample-{i}", "size": i}
            for i in range(1, 10)
        ]}


@unittest.skipIf(sync_playwright is None, "Chromium checks require Playwright")
class BrowserTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = cls.enterClassContext(tempfile.TemporaryDirectory(dir=Path(__file__).parent))
        cls.enterClassContext(patch.dict(os.environ, TEMP=tmp, TMP=tmp, TMPDIR=tmp))
        pw = cls.enterClassContext(sync_playwright())
        try:
            cls.browser = pw.chromium.launch(args=["--disable-background-networking"])
        except Exception as exc:
            if "Executable doesn't exist" in str(exc):
                raise unittest.SkipTest("Chromium unavailable") from None
            raise
        cls.addClassCleanup(cls.browser.close)

    def setUp(self):
        page = self.browser.new_page()
        self.page = page
        self.addCleanup(page.close)
        page.set_default_timeout(4000)
        self.errors = []
        self.calls = []
        self.delayed = {}
        page.on("pageerror", lambda error: self.errors.append(error.name))
        self.snap = {"queued": [], "downloader_running": True, "downloader_pid": 1,
                     "active": {"state": "downloading", "label": "Task", "live": True,
                                "done_files": 3, "total_files": 9, "done_bytes": 20, "total_bytes": 100}}
        page.route("**/*", self.respond)
        page.goto("https://test.invalid/")
        page.wait_for_selector('[data-share-key="A"]')
        self.assertEqual(page.locator("[data-share-key]").count(), 2)
        self.assertNotIn("/api/sessions/A", self.calls)
        page.click('[data-share-key="A"]')
        page.wait_for_selector("#listWrap [data-chk]")

    def respond(self, route):
        url = urlsplit(route.request.url)
        if url.netloc != "test.invalid":
            route.abort()
            return
        path = url.path
        if path == "/":
            route.fulfill(content_type="text/html; charset=utf-8", body=server.INDEX_HTML_PATH.read_bytes())
            return
        self.calls.append(path)
        if path in self.delayed:
            self.delayed[path].append(route)
            return
        if path == "/api/sessions":
            route.fulfill(json={"sessions": [{"key": key, "title": key} for key in ("A", "B")]})
        elif path in ("/api/sessions/A", "/api/sessions/B"):
            route.fulfill(json=scan_share_tree(SampleShare(), path[-1]))
        elif path == "/api/queue":
            route.fulfill(json=self.snap)
        else:
            route.fulfill(json={})

    def tearDown(self):
        self.assertEqual(self.errors, [])

    def test_shortcuts_do_not_reach_behind_controls(self):
        page = self.page
        data = scan_share_tree(SampleShare(), "B")
        data["tree"]["files"][0]["name"] = "mock.png"
        page.route(re.compile(r"/api/sessions/B(\?|$)"), lambda r: r.fulfill(json=data))
        page.click('#treeWrap [data-tree-share-key="B"]')
        page.wait_for_selector("#listWrap .item-name:text('mock.png')")
        page.check('[data-chk="1"]')
        page.press("#ctrlBtn", "Enter")
        self.assertTrue(page.is_visible("#ctrlModal"))
        self.assertFalse(page.is_visible("#imgModal"))
        page.keyboard.press("Escape")
        page.click("#moreBtn")
        page.keyboard.press("Delete")
        self.assertTrue(page.is_checked('[data-chk="1"]'))
        self.assertNotIn("/api/sessions/B/deleted", self.calls)

    def test_scan_switch_closes_preview_and_ignores_late_video(self):
        page = self.page
        data = scan_share_tree(SampleShare(), "B")
        data["tree"]["files"][0]["name"] = "mock.mp4"
        page.route(re.compile(r"/api/sessions/B(\?|$)"), lambda r: r.fulfill(json=data))
        page.click('#treeWrap [data-tree-share-key="B"]')
        page.wait_for_selector("#listWrap .item-name:text('mock.mp4')")
        page.route("**/api/scan", lambda r: r.fulfill(json={"job_id": "sample"}))
        self.delayed["/api/scan/sample"] = []
        self.delayed["/api/preview/video"] = []
        page.fill("#shareInput", "sample")
        with page.expect_request("**/api/scan/sample"):
            page.click("#scanBtn")
        with page.expect_request("**/api/preview/video?*"):
            page.click('[data-row-open="1"]')
        self.assertTrue(page.is_visible("#videoModal"))
        self.delayed["/api/scan/sample"].pop().fulfill(json={"state": "done", "key": "A"})
        page.wait_for_function("document.querySelector('#crumbs').textContent.includes('A')")
        self.assertFalse(page.is_visible("#videoModal"))
        self.delayed["/api/preview/video"].pop().fulfill(json={"streams": [{"label": "mock", "url": "/mock"}]})
        page.wait_for_timeout(50)
        self.assertIsNone(page.get_attribute("#videoModalPlayer", "src"))

    def test_other_device_adds_and_removes_sessions(self):
        page = self.page
        keys = ["A", "B", "C"]
        page.route("**/api/sessions", lambda r: r.fulfill(json={
            "sessions": [{"key": key, "title": key, "rev": 1} for key in keys]}))
        self.snap["session_revs"] = dict.fromkeys(keys, 1)
        page.click("#queueBtn")
        page.wait_for_selector('#treeWrap [data-tree-share-key="C"]')
        keys.remove("A")
        del self.snap["session_revs"]["A"]
        page.click("#qRefreshBtn")
        page.wait_for_function("document.querySelector('#crumbs').textContent.includes('B')")
        self.assertTrue(page.is_visible('#treeWrap [data-tree-share-key="B"][data-folder-key="__ROOT__"].active'))
        keys.clear()
        self.snap["session_revs"].clear()
        page.click("#qRefreshBtn")
        page.wait_for_selector("#listWrap .empty-state")
        self.assertTrue(page.is_disabled("#exportBtn"))

    def test_remote_rescan_preserves_folder(self):
        page = self.page
        data = scan_share_tree(SampleShare(), "B")
        folder = {"id": "sub", "name": "sample-folder", "files": [], "folders": []}
        data["tree"]["folders"].append(folder)
        page.route(re.compile(r"/api/sessions/B(\?|$)"), lambda r: r.fulfill(json=data))
        page.click('#treeWrap [data-tree-share-key="B"]')
        page.click('[data-row-enter="sub"]')
        data.update(rev=2, tree_rev=2)
        folder["files"].append({"id": "new", "name": "new-sample", "size": 1})
        page.route("**/api/sessions/B/state", lambda r: r.fulfill(json={"rev": 2, "tree_rev": 2}))
        self.snap["session_revs"] = {"A": 1, "B": 2}
        page.click("#queueBtn")
        page.wait_for_selector('[data-chk="new"]')
        self.assertIn("sample-folder", page.inner_text("#crumbs"))

    def test_batch_import_into_empty_library_opens_first_session(self):
        page = self.page
        sessions = []
        page.route("**/api/sessions", lambda r: r.fulfill(json={"sessions": sessions}))
        page.route("**/api/scan", lambda r: r.fulfill(json={"cached": True, "key": "A"}))
        page.reload()
        page.wait_for_selector("#listWrap .empty-state")
        sessions.append({"key": "A", "title": "A"})
        page.click("#watchBtn")
        page.fill("#batchScanInput", "sample")
        page.click("#batchScanStartBtn")
        page.wait_for_selector("#listWrap [data-chk]")
        self.assertTrue(page.is_visible('#treeWrap [data-tree-share-key="A"][data-folder-key="__ROOT__"].active'))

    def test_library_mobile_refresh_keeps_separate_records_and_no_tree_preload(self):
        page = self.page
        records = [{"key": "A", "title": "A" * 120, "rev": 1, "explicit_deleted_count": 51},
                   {"key": "B", "title": "B", "rev": 1, "explicit_deleted_count": 0}]
        page.route("**/api/sessions", lambda r: r.fulfill(json={"sessions": records}))
        page.set_viewport_size({"width": 320, "height": 568})
        page.click("#allSharesBtn")
        page.wait_for_selector('[data-share-key="A"]:has-text("已筛 51 项")')
        self.assertIn("尚未筛选", page.inner_text('[data-share-key="B"]'))
        self.assertTrue(page.is_disabled("#rescanBtn"))
        self.calls.clear()
        page.reload()
        page.wait_for_selector('[data-share-key="B"]')
        self.assertEqual(page.eval_on_selector(".app", "e => e.scrollWidth - e.clientWidth"), 0)
        self.assertNotIn("/api/sessions/A", self.calls)
        self.assertNotIn("/api/sessions/B", self.calls)
        records[1].update(rev=2, explicit_deleted_count=7)
        self.snap["session_revs"] = {"A": 1, "B": 2}
        page.click("#queueBtn")
        page.wait_for_selector('[data-share-key="B"]:has-text("已筛 7 项")')
        page.keyboard.press("Escape")
        page.click('[data-share-key="B"]')
        page.wait_for_selector("#listWrap [data-chk]")
        self.assertTrue(page.is_visible('#treeWrap [data-tree-share-key="B"][data-folder-key="__ROOT__"].active'))

    def test_reload_restores_selected_share_folder_and_record_view(self):
        page = self.page
        data = scan_share_tree(SampleShare(), "B")
        data["deleted_ids"] = ["1"]
        data["tree"]["folders"].append({"id": "sub", "name": "sample-folder", "files": [], "folders": []})
        page.route(re.compile(r"/api/sessions/B(\?|$)"), lambda r: r.fulfill(json=data))
        page.click('#treeWrap [data-tree-share-key="B"]')
        page.click('[data-row-enter="sub"]')
        page.click('[data-filter="deleted"]')
        page.reload()
        page.wait_for_selector('[data-filter="deleted"].active')
        self.assertTrue(page.is_visible('#treeWrap [data-tree-share-key="B"][data-folder-key="__ROOT__"]'))
        self.assertEqual(page.inner_text('[data-count="deleted"]'), "1")
        self.assertIn("sample-folder", page.inner_text("#crumbs"))

    def test_resume_interrupted_scan_after_reload(self):
        page = self.page
        page.route("**/api/scans", lambda r: r.fulfill(json={
            "scans": [{"key": "A.child", "pages": 12, "job_id": None}]}))
        page.route("**/api/scan", lambda r: r.fulfill(json={"job_id": "resume"}))
        page.route("**/api/scan/resume", lambda r: r.fulfill(json={
            "state": "running", "pages": 15, "reused_pages": 12, "files": 700}))
        page.set_viewport_size({"width": 360, "height": 690})
        page.reload()
        page.wait_for_selector("#resumeScanBtn")
        self.assertTrue(page.is_visible("#restartScanBtn"))
        with page.expect_request("**/api/scan") as sent:
            page.click("#resumeScanBtn")
        self.assertEqual(sent.value.post_data_json["share"], "A/child")
        self.assertFalse(sent.value.post_data_json["rescan"])
        page.wait_for_function("document.querySelector('#scanProgressText').textContent.includes('复用 12 页')")
        self.assertFalse(page.is_visible("#pendingScans"))

    def test_mobile_list_reachable(self):
        for width, height in [(320, 568), (390, 844), (740, 360), (844, 390), (1440, 900)]:
            with self.subTest(width=width, height=height):
                self.page.set_viewport_size({"width": width, "height": height})
                self.page.locator("#listWrap [data-chk]").first.scroll_into_view_if_needed()
                dims = self.page.evaluate("""() => {
                  const app = document.querySelector('.app');
                  const box = document.querySelector('#listWrap').getBoundingClientRect();
                  return [box.height, app.scrollWidth - app.clientWidth, box.top];
                }""")
                self.assertGreaterEqual(dims[0], 200)
                self.assertEqual(dims[1], 0)
                self.assertLess(dims[2], height)

    def test_preview_response_cannot_authorize_changed_input(self):
        page = self.page
        path = "/api/queue/preview"
        self.delayed[path] = []
        page.click("#queueBtn")
        page.fill("#qInput", "A")
        with page.expect_request("**" + path):
            page.click("#qPreviewBtn")
        page.fill("#qInput", "B")
        with page.expect_request("**" + path):
            page.press("#qInput", "Enter")
        for title in ["B", "A"]:
            self.delayed[path].pop().fulfill(json={"title": title, "share_status": "OK", "complete": True,
                                                   "file_count": 1, "total_bytes": 1})
            page.wait_for_timeout(50)
        self.assertIn("B", page.inner_text("#qPreviewBox strong"))
        self.assertTrue(page.is_enabled("#qEnqueueBtn"))
        page.fill("#qOutInput", "other")
        self.assertTrue(page.is_disabled("#qEnqueueBtn"))
        self.assertFalse(page.is_visible("#qPreviewBox"))

    def test_enqueued_selection_does_not_mark_other_share(self):
        page = self.page
        path = "/api/queue/enqueue-batch"
        self.delayed[path] = []
        page.locator("#listWrap [data-chk]").first.check()
        with page.expect_request("**" + path):
            page.click("#batchEnqueueBtn")
        page.click('#treeWrap [data-tree-share-key="B"]')
        page.wait_for_function("document.querySelector('#crumbs').textContent.includes('B')")
        self.delayed[path][0].fulfill(json={"queue": self.snap, "file_count": 1, "total_bytes": 1})
        page.wait_for_function("document.querySelector('#toast').textContent.includes('入队')")
        self.assertNotIn("/api/sessions/B/deleted", self.calls)

    def test_unified_left_tree_switches_shares_and_returns_to_library(self):
        page = self.page
        self.assertEqual(page.locator("#sessionSelect").count(), 0)
        data_b = scan_share_tree(SampleShare(), "B")
        data_b["tree"]["folders"].append({
            "id": "sub_b", "name": "sample-sub-b",
            "files": [{"id": "fb1", "name": "sample.mp4", "size": 100}, {"id": "fb2", "name": "sample-2.mp4", "size": 100}],
            "folders": [],
        })
        page.route(re.compile(r"/api/sessions/B(\?|$)"), lambda r: r.fulfill(json=data_b))
        page.click("#allSharesBtn")
        page.wait_for_selector('#treeWrap [data-all-shares="1"].active')
        self.assertTrue(page.is_visible(".sidebar"))
        self.assertTrue(page.is_visible('#treeWrap [data-tree-share-key="A"]'))
        self.assertTrue(page.is_visible('#treeWrap [data-tree-share-key="B"]'))
        self.calls.clear()
        page.evaluate("() => { window.__copied = []; Object.defineProperty(navigator, 'clipboard', { configurable: true, value: { writeText: t => { window.__copied.push(t); return Promise.resolve(); } } }); }")
        page.hover('#treeWrap [data-tree-share-key="B"]')
        page.click('#treeWrap [data-tree-copy-share="B"]')
        page.wait_for_function("window.__copied.length === 1")
        self.assertEqual(page.evaluate("window.__copied[0]"), "https://mypikpak.com/s/B")
        self.assertNotIn("/api/sessions/B", self.calls)
        self.assertNotIn("/api/queue/enqueue-batch", self.calls)
        page.click('#treeWrap [data-tree-share-key="B"]')
        page.wait_for_selector('#treeWrap [data-folder-key="sub_b"]')
        self.assertTrue(page.is_visible('#treeWrap [data-tree-share-key="B"][data-folder-key="__ROOT__"].active'))
        self.assertNotIn("/api/sessions/A", self.calls)
        page.click('#treeWrap [data-folder-key="sub_b"]')
        page.wait_for_selector('#crumbOps [data-copy-names-cur="1"]')
        page.click('#crumbOps [data-copy-names-cur="1"]')
        page.wait_for_function("window.__copied.length === 2")
        self.assertEqual(page.evaluate("window.__copied[1]"), "sample.mp4\nsample-2.mp4")
        page.click('#crumbOps [data-copy-link-cur="1"]')
        page.wait_for_function("window.__copied.length === 3")
        self.assertEqual(page.evaluate("window.__copied[2]"), "https://mypikpak.com/s/B/sub_b")
        page.wait_for_selector('#crumbOps [data-enqueue-cur="sub_b"]')
        with page.expect_request("**/api/queue/enqueue-batch") as req_info:
            page.click('#crumbOps [data-enqueue-cur="sub_b"]')
        self.assertEqual(req_info.value.post_data_json["ids"], ["sub_b"])
        page.wait_for_function("document.querySelector('#toast').textContent.includes('已入队')")
        page.click('#treeWrap [data-all-shares="1"]')
        page.wait_for_selector('#treeWrap [data-all-shares="1"].active')
        self.assertFalse(page.is_visible('#treeWrap [data-folder-key="sub_b"]'))
        page.click('#treeWrap [data-tree-share-key="A"]')
        page.wait_for_selector('#treeWrap [data-tree-share-key="A"][data-folder-key="__ROOT__"].active')
        self.assertFalse(page.is_visible('#treeWrap [data-tree-share-key="B"][data-folder-key="__ROOT__"]'))
        page.set_viewport_size({"width": 320, "height": 568})
        page.click("#allSharesBtn")
        page.wait_for_selector('#treeWrap [data-all-shares="1"].active')
        self.assertEqual(page.eval_on_selector(".app", "e => e.scrollWidth - e.clientWidth"), 0)
        page.click("#openTreeBtn")
        page.wait_for_selector('.sidebar.drawer-open #treeWrap [data-tree-share-key="B"]')

    def test_lazy_mode_skeleton_items_dedup_and_fallbacks(self):
        page = self.page
        raw_b = scan_share_tree(SampleShare(), "B")
        raw_b["tree"]["files"] = [
            {"id": "f1", "name": "dup.mp4", "size": 200, "hash": "h1"},
            {"id": "f2", "name": "same-name.mp4", "size": 100},
        ]
        raw_b["tree"]["folders"] = [{
            "id": "outer_b", "name": "outer",
            "files": [],
            "folders": [{
                "id": "sub_b", "name": "sub",
                "files": [
                    {"id": "f3", "name": "dup.mp4", "size": 200, "hash": "h1"},
                    {"id": "f4", "name": "same-name.mp4", "size": 100},
                ],
                "folders": [],
            }],
        }]
        raw_b["deleted_ids"] = []
        raw_b["copied_deleted_ids"] = []
        raw_b["rev"] = 1

        def cur_lazy():
            return queue_bridge.build_lazy_session_payload(raw_b, current_key="B", store=None)

        page.route(re.compile(r"/api/sessions/B(\?|$)"), lambda r: r.fulfill(json=cur_lazy()))

        def handle_deleted(route):
            body = route.request.post_data_json or {}
            bucket = body.get("bucket", "direct")
            add_ids = body.get("add") or []
            target_key = "copied_deleted_ids" if bucket == "copied" else "deleted_ids"
            existing = list(dict.fromkeys([*raw_b[target_key], *add_ids]))
            raw_b[target_key] = existing
            raw_b["rev"] += 1
            route.fulfill(json={
                "deleted_ids": raw_b["deleted_ids"],
                "copied_deleted_ids": raw_b["copied_deleted_ids"],
                "undo_depth": 1,
                "rev": raw_b["rev"],
            })

        page.route("**/api/sessions/B/deleted", handle_deleted)
        page.route("**/api/queue/enqueue-batch", lambda r: r.fulfill(json={
            "queue": self.snap, "file_count": 2, "total_bytes": 300,
            "position": 1, "was_new": True, "share": "B/sub_b", "out": "out",
        }))

        def serve_items(route):
            from urllib.parse import parse_qs
            qs = parse_qs(urlsplit(route.request.url).query)
            res = queue_bridge.query_session_items(
                raw_b, current_key="B", store=None,
                folder_id=(qs.get("folder") or ["__ROOT__"])[0],
                filter_mode=(qs.get("filter") or ["active"])[0],
                query=(qs.get("q") or [""])[0],
                global_search=(qs.get("global") or ["1"])[0] != "0",
                sort_by=(qs.get("sort") or ["size_desc"])[0],
                dup_name=(qs.get("dup_name") or ["0"])[0] == "1",
                offset=int((qs.get("offset") or ["0"])[0]),
                limit=int((qs.get("limit") or ["100"])[0]),
            )
            route.fulfill(json=res)

        page.route(re.compile(r"/api/sessions/B/items(\?|$)"), serve_items)
        page.route(re.compile(r"/api/sessions/B/filenames(\?|$)"), lambda r: r.fulfill(json={
            "count": 2, "names": ["dup.mp4", "same-name.mp4"],
        }))
        page.route("**/api/sessions/B/dedup-plan", lambda r: r.fulfill(json=(
            queue_bridge.compute_dedup_plan(
                raw_b, current_key="B", store=None,
                same_hash=bool(r.request.post_data_json.get("same_hash", True)),
                handled=bool(r.request.post_data_json.get("handled", True)),
                other_del=bool(r.request.post_data_json.get("other_del", True)),
                by_name=bool(r.request.post_data_json.get("by_name", False)),
            ) if not r.request.post_data_json.get("apply") else {
                "ok": True, "applied_count": 1, "applied_bytes": 200,
                "deleted_ids": list(raw_b["deleted_ids"]), "copied_deleted_ids": list(raw_b["copied_deleted_ids"]),
                "undo_depth": 2, "rev": raw_b["rev"] + 1,
            }
        )))
        page.route("**/api/queue/fallbacks", lambda r: r.fulfill(json={
            "source_share": "Task", "total_files": 2, "missing_total": 2, "matched_files": 1,
            "backups": [{"key": "B", "share_id": "B", "parent_id": "", "title": "BackupB",
                         "file_count": 1, "total_bytes": 200, "deleted_count": 1, "ids": ["f3"]}],
            "all_names": ["dup.mp4", "missing.mp4"],
            "unmatched_names": ["missing.mp4"],
        }))
        page.evaluate("() => { window.__copied = []; Object.defineProperty(navigator, 'clipboard', { configurable: true, value: { writeText: t => { window.__copied.push(t); return Promise.resolve(); } } }); }")
        page.click('#treeWrap [data-tree-share-key="B"]')
        page.wait_for_selector('#listWrap [data-id="f1"]')
        page.click('#crumbOps [data-copy-names-cur="1"]')
        page.wait_for_function("window.__copied.length === 1")
        self.assertEqual(page.evaluate("window.__copied[0]"), "dup.mp4\nsame-name.mp4")

        # Test lazy-mode dedup modal (before enqueueing sub_b so duplicate f3 exists)
        page.click('[data-filter="dup"]')
        page.wait_for_selector('#dupNameChk')
        page.check('#dupNameChk')
        page.wait_for_selector('#listWrap .cat-badge.dup:has-text("同名 ×2")')
        page.click('#autoDedupBtn')
        page.wait_for_selector('#dedupModal.open')
        page.wait_for_selector('#dedupSummary:has-text("将标删")')
        page.click('#dedupApplyBtn')
        page.wait_for_function("document.querySelector('#toast').textContent.includes('已一键标删 1')")

        # Now enqueue sub_b in active view: MUST NOT deadlock and MUST hide BOTH sub_b and emptied outer_b!
        page.click('[data-filter="active"]')
        page.wait_for_selector('#treeWrap [data-folder-key="outer_b"]')
        page.click('#treeWrap [data-folder-key="outer_b"]')
        page.wait_for_selector('#treeWrap [data-folder-key="sub_b"]')
        page.click('#treeWrap [data-folder-key="sub_b"]')
        page.wait_for_selector('#crumbOps [data-enqueue-cur="sub_b"]')
        page.click('#crumbOps [data-enqueue-cur="sub_b"]')
        page.wait_for_function("document.querySelector('#toast').textContent.includes('已入队')")
        page.wait_for_selector('#treeWrap [data-folder-key="sub_b"]', state="detached")
        page.wait_for_selector('#treeWrap [data-folder-key="outer_b"]', state="detached")
        page.wait_for_selector('#listWrap [data-id="f1"]')
        self.assertEqual(page.locator('#listWrap [data-id="outer_b"]').count(), 0)

        self.snap["active"]["share"] = "DEAD_SHARE"
        page.click('#queueBtn')
        page.wait_for_selector('[data-q-fallback="DEAD_SHARE"]')
        page.click('[data-q-fallback="DEAD_SHARE"]')
        page.wait_for_selector('#fallbackModal.open')
        page.wait_for_selector('#fallbackList:has-text("含回收区 1")')
        page.click('#fallbackCopyMissingBtn')
        page.wait_for_function("window.__copied.length === 3")
        self.assertEqual(page.evaluate("window.__copied[2]"), "missing.mp4")

    def test_library_stats_pills_aggregate_all_shares(self):
        page = self.page
        records = [
            {"key": "A", "title": "A", "rev": 1, "kept_bytes": 1024, "kept_files": 2,
             "total_bytes": 2048, "total_files": 5, "copied_deleted_bytes": 512, "copied_deleted_files": 1,
             "direct_deleted_bytes": 512, "direct_deleted_files": 2},
            {"key": "B", "title": "B", "rev": 1, "kept_bytes": 1024, "kept_files": 3,
             "total_bytes": 1024, "total_files": 3, "copied_deleted_bytes": 0, "copied_deleted_files": 0,
             "direct_deleted_bytes": 0, "direct_deleted_files": 0},
        ]
        page.route("**/api/sessions", lambda r: r.fulfill(json={
            "sessions": records, "summary": {"dup_groups": 4, "dup_bytes": 1024},
        }))
        page.click("#allSharesBtn")
        page.wait_for_selector('#statsPills:has-text("跨链重复 4")')
        txt = " ".join(page.inner_text("#statsPills").split())
        self.assertIn("剩 2 KB (5)", txt)
        self.assertIn("总 3 KB (8)", txt)
        self.assertIn("已复制 512 B (1)", txt)
        self.assertIn("已删 512 B (2)", txt)

    def test_finished_shares_auto_collapse_out_of_main_list(self):
        page = self.page
        records = [
            {"key": "A", "title": "ActiveShare", "rev": 1, "kept_bytes": 1024, "kept_files": 2,
             "total_bytes": 2048, "total_files": 5},
            {"key": "B", "title": "DoneShare", "rev": 1, "kept_bytes": 0, "kept_files": 0,
             "total_bytes": 1024, "total_files": 3},
        ]
        page.route("**/api/sessions", lambda r: r.fulfill(json={"sessions": records}))
        page.click("#allSharesBtn")
        page.wait_for_selector('#treeWrap [data-tree-finished-toggle="1"]')
        self.assertTrue(page.is_visible('#treeWrap [data-tree-share-key="A"]'))
        self.assertEqual(page.locator('#treeWrap [data-tree-share-key="B"]').count(), 0)
        self.assertTrue(page.is_visible('#treeWrap [data-tree-finished-toggle="1"]'))
        self.assertFalse(page.is_visible('.finished-shares [data-share-key="B"]'))
        page.click('#treeWrap [data-tree-finished-toggle="1"]')
        page.wait_for_selector('#treeWrap [data-tree-share-key="B"]')
        page.click('.finished-shares summary')
        page.wait_for_selector('.finished-shares [data-share-key="B"]')

    def test_crumb_bar_no_overlap_and_compact_header_chrome(self):
        page = self.page
        data_b = scan_share_tree(SampleShare(), "B")
        data_b["tree"]["folders"] = [{
            "id": "lvl1", "name": "深度文件夹甲", "files": [], "folders": [{
                "id": "lvl2", "name": "深度文件夹乙", "files": [], "folders": [{
                    "id": "lvl3", "name": "深度文件夹丙", "files": [], "folders": [{
                        "id": "lvl4", "name": "最终目录名",
                        "files": [{"id": "leaf_f1", "name": "sample-leaf.mp4", "size": 512}],
                        "folders": [],
                    }],
                }],
            }],
        }]
        page.route(re.compile(r"/api/sessions/B(\?|$)"), lambda r: r.fulfill(json=data_b))
        page.click('#treeWrap [data-tree-share-key="B"]')
        page.wait_for_selector('[data-row-enter="lvl1"]')
        for fid in ("lvl1", "lvl2", "lvl3", "lvl4"):
            page.click(f'[data-row-enter="{fid}"]')
        page.wait_for_selector('#listWrap [data-chk="leaf_f1"]')

        intersects = """(a, b) => !(a.right <= b.left + 1 || b.right <= a.left + 1 || a.bottom <= b.top + 1 || b.bottom <= a.top + 1)"""
        for width, height in [(1440, 900), (1280, 800), (1024, 768), (900, 700), (390, 844)]:
            with self.subTest(width=width, height=height):
                page.set_viewport_size({"width": width, "height": height})
                metrics = page.evaluate(f"""() => {{
                  const intersects = {intersects};
                  const app = document.querySelector('.app');
                  const allBtn = document.querySelector('#allSharesBtn').getBoundingClientRect();
                  const crumbs = document.querySelector('#crumbs').getBoundingClientRect();
                  const ops = document.querySelector('#crumbOps').getBoundingClientRect();
                  const btns = Array.from(document.querySelectorAll('#crumbs .crumb-btn')).map(el => {{
                    const r = el.getBoundingClientRect();
                    return {{ h: r.height, w: r.width, len: (el.textContent || '').trim().length }};
                  }});
                  return {{
                    overflow: app.scrollWidth - app.clientWidth,
                    allVsOps: intersects(allBtn, ops),
                    crumbsVsOps: intersects(crumbs, ops),
                    btns,
                  }};
                }}""")
                self.assertEqual(metrics["overflow"], 0)
                self.assertFalse(metrics["allVsOps"])
                self.assertFalse(metrics["crumbsVsOps"])
                for b in metrics["btns"]:
                    self.assertLessEqual(b["h"], 36)
                    self.assertGreaterEqual(b["w"], 30 if b["len"] >= 2 else 14)

        page.set_viewport_size({"width": 1280, "height": 800})
        list_top = page.eval_on_selector("#listWrap", "el => el.getBoundingClientRect().top")
        self.assertLessEqual(list_top, 200)
        self.assertFalse(page.is_visible("#batchEnqueueBtn"))
        self.assertFalse(page.is_visible("#batchDelBtn"))
        page.check('#listWrap [data-chk="leaf_f1"]')
        self.assertTrue(page.is_visible("#batchEnqueueBtn"))
        self.assertTrue(page.is_enabled("#batchEnqueueBtn"))
        self.assertTrue(page.is_visible("#batchDelBtn"))
        self.assertTrue(page.is_enabled("#batchDelBtn"))
        self.assertTrue(page.eval_on_selector("#restoreAllBtn", "el => !!el.closest('#moreMenu')"))
        page.click("#moreBtn")
        self.assertTrue(page.is_visible("#moreMenu #restoreAllBtn"))

    def test_tree_row_ops_visible_and_unclipped_desktop_and_touch(self):
        page = self.page
        data_b = scan_share_tree(SampleShare(), "B")
        data_b["deleted_ids"] = ["del_f3", "del_f4"]
        data_b["tree"]["folders"] = [{
            "id": "lvl1", "name": "深度文件夹甲", "files": [], "folders": [{
                "id": "lvl2", "name": "深度文件夹乙", "files": [], "folders": [{
                    "id": "lvl3", "name": "深度文件夹丙",
                    "files": [
                        {"id": "keep_f3", "name": "keep-3.mp4", "size": 300 * 1024 ** 2},
                        {"id": "del_f3", "name": "del-3.mp4", "size": 100 * 1024 ** 2},
                    ],
                    "folders": [{
                        "id": "lvl4", "name": "最终目录名",
                        "files": [
                            {"id": "keep_f4", "name": "keep-4.mp4", "size": 200 * 1024 ** 2},
                            {"id": "del_f4", "name": "del-4.mp4", "size": 50 * 1024 ** 2},
                        ],
                        "folders": [],
                    }],
                }],
            }],
        }]
        page.route(re.compile(r"/api/sessions/B(\?|$)"), lambda r: r.fulfill(json=data_b))
        page.set_viewport_size({"width": 1280, "height": 800})
        page.click('#treeWrap [data-tree-share-key="B"]')
        page.wait_for_selector('[data-row-enter="lvl1"]')
        for fid in ("lvl1", "lvl2", "lvl3", "lvl4"):
            page.click(f'[data-row-enter="{fid}"]')
        page.wait_for_selector('#treeWrap [data-folder-key="lvl4"].active')

        desk = page.evaluate("""() => {
          const row = document.querySelector('#treeWrap [data-folder-key="lvl4"]');
          const rr = row.getBoundingClientRect();
          const name = row.querySelector('.tree-name').getBoundingClientRect();
          const btns = Array.from(row.querySelectorAll('.tree-ops button')).map(b => {
            const r = b.getBoundingClientRect();
            return { visible: r.width > 0 && r.height > 0, w: r.width, right: r.right, rowRight: rr.right };
          });
          return { nameW: name.width, btns };
        }""")
        self.assertEqual(len(desk["btns"]), 4)
        self.assertGreaterEqual(desk["nameW"], 40)
        for b in desk["btns"]:
            self.assertTrue(b["visible"])
            self.assertGreaterEqual(b["w"], 16)
            self.assertLessEqual(b["right"], b["rowRight"] + 1)

        page.set_viewport_size({"width": 390, "height": 844})
        page.click("#openTreeBtn")
        page.wait_for_selector('.sidebar.drawer-open #treeWrap [data-folder-key="lvl4"].active')
        mob = page.evaluate("""() => {
          const inactive = document.querySelector('#treeWrap [data-folder-key="lvl3"]');
          const inOps = inactive.querySelector('.tree-ops');
          const inName = inactive.querySelector('.tree-name').getBoundingClientRect();
          const row = document.querySelector('#treeWrap [data-folder-key="lvl4"]');
          const rr = row.getBoundingClientRect();
          const name = row.querySelector('.tree-name').getBoundingClientRect();
          const btns = Array.from(row.querySelectorAll('.tree-ops button')).map(b => {
            const r = b.getBoundingClientRect();
            return { visible: r.width > 0 && r.height > 0, top: r.top, right: r.right, rowRight: rr.right };
          });
          return {
            inOpsHidden: getComputedStyle(inOps).display === 'none',
            inNameW: inName.width,
            nameW: name.width,
            nameBottom: name.bottom,
            btns,
          };
        }""")
        self.assertTrue(mob["inOpsHidden"])
        self.assertGreaterEqual(mob["inNameW"], 80)
        self.assertGreaterEqual(mob["nameW"], 80)
        self.assertEqual(len(mob["btns"]), 4)
        for b in mob["btns"]:
            self.assertTrue(b["visible"])
            self.assertLessEqual(b["right"], b["rowRight"] + 1)
            self.assertGreaterEqual(b["top"], mob["nameBottom"] - 2)

    def test_mobile_list_items_are_compact_single_row(self):
        page = self.page
        data_b = scan_share_tree(SampleShare(), "B")
        data_b["tree"]["files"] = [
            {"id": "vid_m", "name": "示例视频文件.mp4", "size": 500 * 1024 ** 2},
        ]
        data_b["tree"]["folders"] = [{
            "id": "sub_m", "name": "示例目录甲",
            "files": [{"id": "child_m", "name": "child.mp4", "size": 100 * 1024 ** 2}],
            "folders": [],
        }]
        page.route(re.compile(r"/api/sessions/B(\?|$)"), lambda r: r.fulfill(json=data_b))
        page.click('#treeWrap [data-tree-share-key="B"]')
        page.wait_for_selector('#listWrap [data-id="sub_m"]')
        for width, height in [(320, 568), (390, 844), (740, 360), (820, 420)]:
            with self.subTest(width=width, height=height):
                page.set_viewport_size({"width": width, "height": height})
                page.wait_for_selector("#listWrap .m-item")
                metrics = page.evaluate("""() => {
                  const app = document.querySelector('.app');
                  const items = Array.from(document.querySelectorAll('#listWrap .m-item')).map(row => {
                    const rr = row.getBoundingClientRect();
                    const ns = row.querySelector('.name-stack').getBoundingClientRect();
                    const btns = Array.from(row.querySelectorAll('.m-actions button')).map(b => {
                      const r = b.getBoundingClientRect();
                      return { top: r.top, right: r.right, rowRight: rr.right };
                    });
                    return { h: rr.height, nameW: ns.width, btns };
                  });
                  return { overflow: app.scrollWidth - app.clientWidth, items };
                }""")
                self.assertEqual(metrics["overflow"], 0)
                self.assertGreaterEqual(len(metrics["items"]), 2)
                for it in metrics["items"]:
                    self.assertLessEqual(it["h"], 64)
                    self.assertGreaterEqual(it["nameW"], 80)
                    first_top = it["btns"][0]["top"]
                    for b in it["btns"]:
                        self.assertLessEqual(b["right"], b["rowRight"] + 1)
                        self.assertLessEqual(abs(b["top"] - first_top), 4)

    def test_dblclick_enters_folder_and_previews_media_without_browser_jump(self):
        page = self.page
        data_b = scan_share_tree(SampleShare(), "B")
        data_b["tree"]["files"] = [
            {"id": "img_1", "name": "mock.png", "size": 1024},
            {"id": "vid_1", "name": "mock.mp4", "size": 2048},
            {"id": "doc_1", "name": "mock.txt", "size": 256},
        ]
        data_b["tree"]["folders"] = [{
            "id": "sub_d", "name": "双击子目录",
            "files": [{"id": "child_1", "name": "nested.mp4", "size": 512}],
            "folders": [],
        }]
        page.route(re.compile(r"/api/sessions/B(\?|$)"), lambda r: r.fulfill(json=data_b))
        page.route("**/api/preview/video*", lambda r: r.fulfill(json={"streams": []}))
        page.evaluate("() => { window.__opened = []; window.open = (...args) => { window.__opened.push(args); return null; }; }")
        page.set_viewport_size({"width": 1280, "height": 800})
        page.click('#treeWrap [data-tree-share-key="B"]')
        page.wait_for_selector('#listWrap [data-id="sub_d"]')

        page.dblclick('#listWrap [data-id="doc_1"]')
        self.assertFalse(page.is_visible("#imgModal"))
        self.assertFalse(page.is_visible("#videoModal"))
        self.assertEqual(page.evaluate("window.__opened.length"), 0)

        page.dblclick('#listWrap [data-id="img_1"]')
        page.wait_for_selector("#imgModal.open")
        self.assertEqual(page.evaluate("window.__opened.length"), 0)
        page.keyboard.press("Escape")
        page.wait_for_selector("#imgModal.open", state="hidden")

        page.dblclick('#listWrap [data-id="vid_1"]')
        page.wait_for_selector("#videoModal.open")
        self.assertEqual(page.evaluate("window.__opened.length"), 0)
        page.keyboard.press("Escape")
        page.wait_for_selector("#videoModal.open", state="hidden")

        page.dblclick('#listWrap [data-id="sub_d"]')
        page.wait_for_selector('#listWrap [data-chk="child_1"]')
        self.assertIn("双击子目录", page.inner_text("#crumbs"))
        self.assertEqual(page.evaluate("window.__opened.length"), 0)

    def test_unified_media_preview_fallback_preload_and_full_title(self):
        page = self.page
        data_b = scan_share_tree(SampleShare(), "B")
        long_img_name = "very-long-sample-image-name-for-full-display-check.png"
        data_b["tree"]["files"] = [
            {"id": "img_a", "name": long_img_name, "size": 3000, "thumbnail_link": "https://test.invalid/mock-thumb.png"},
            {"id": "vid_a", "name": "sample-video.mp4", "size": 2000},
            {"id": "img_b", "name": "sample-next.png", "size": 1000, "thumbnail_link": "https://test.invalid/mock-thumb-2.png"},
        ]
        page.route(re.compile(r"/api/sessions/B(\?|$)"), lambda r: r.fulfill(json=data_b))
        page.route("**/mock-thumb*.png", lambda r: r.fulfill(status=200, content_type="image/png", body=b"\x89PNG\r\n\x1a\n"))
        preview_calls = []
        def serve_preview(route):
            preview_calls.append(route.request.url)
            route.fulfill(json={
                "streams": [
                    {"label": "BadStream", "url": "https://test.invalid/bad.mp4", "proxy_url": "https://test.invalid/bad-proxy.mp4", "vcodec": "h264"},
                    {"label": "GoodStream", "url": "https://test.invalid/good.mp4", "proxy_url": "https://test.invalid/good-proxy.mp4", "vcodec": "h264"},
                ],
                "thumbnail_link": "",
                "auth_mode": "anon",
            })
        page.route("**/api/preview/video*", serve_preview)
        page.route("**/bad*.mp4", lambda r: r.fulfill(status=500, body=b""))
        page.route("**/good*.mp4", lambda r: r.fulfill(status=200, content_type="video/mp4", body=b""))
        page.evaluate("() => { window.__copied = []; Object.defineProperty(navigator, 'clipboard', { configurable: true, value: { writeText: t => { window.__copied.push(t); return Promise.resolve(); } } }); }")
        page.set_viewport_size({"width": 1280, "height": 800})
        page.click('#treeWrap [data-tree-share-key="B"]')
        page.wait_for_selector('#listWrap [data-id="img_a"]')

        # Open img_a: unified counter 1 / 3, full title clickable to copy, debounced preload hits vid_a
        page.click('#listWrap [data-id="img_a"] .item-name')
        page.wait_for_selector("#imgModal.open")
        self.assertEqual(page.inner_text("#imgModalCounter"), "1 / 3")
        self.assertEqual(page.inner_text("#imgModalTitle"), long_img_name)
        page.click("#imgModalTitle")
        page.wait_for_function("window.__copied.length === 1")
        self.assertEqual(page.evaluate("window.__copied[0]"), long_img_name)
        page.wait_for_timeout(400)
        self.assertTrue(any("file_id=vid_a" in u for u in preview_calls))

        # Step next: unified switch to vid_a (2 / 3), auto-fallback from bad.mp4 -> bad-proxy.mp4 -> good.mp4
        page.click("#imgNextBtn")
        page.wait_for_selector("#videoModal.open")
        self.assertFalse(page.is_visible("#imgModal"))
        self.assertEqual(page.inner_text("#videoModalCounter"), "2 / 3")
        page.wait_for_function("() => document.querySelector('#videoModalPlayer').getAttribute('src') === 'https://test.invalid/good.mp4'")

        # Step next: unified switch to img_b (3 / 3)
        page.click("#videoModalNextBtn")
        page.wait_for_selector("#imgModal.open")
        self.assertFalse(page.is_visible("#videoModal"))
        self.assertEqual(page.inner_text("#imgModalCounter"), "3 / 3")

    def test_history_modal_tabs_search_and_pagination(self):
        page = self.page
        calls = []
        def serve_history(route):
            calls.append(route.request.url)
            if "tab=files" in route.request.url:
                route.fulfill(json={
                    "tab": "files", "total": 1, "total_bytes": 4096,
                    "offset": 0, "limit": 50, "has_more": False,
                    "items": [{"id": "f99", "name": "hist-file.mp4", "share_id": "SH99", "size": 4096, "downloaded_at": "2026-12-27T02:30:00"}],
                })
                return
            route.fulfill(json={
                "tab": "tasks", "total": 2, "total_bytes": 8192,
                "counts": {"all": 2, "active": 0, "done": 1, "failed": 1},
                "offset": 0, "limit": 50, "has_more": True,
                "items": [
                    {"share": "SH1", "label": "HistTaskOne", "state": "done", "category": "done",
                     "done_files": 2, "total_files": 2, "total_bytes": 4096, "failed_count": 0, "updated_at": "2026-12-27T02:00:00"},
                    {"share": "SH2", "label": "HistTaskTwo", "state": "done_with_failures", "category": "failed",
                     "done_files": 1, "total_files": 2, "total_bytes": 4096, "failed_count": 1, "updated_at": "2026-12-27T01:00:00"},
                ],
            })
        page.route("**/api/history*", serve_history)
        page.click("#queueBtn")
        page.wait_for_selector("#openHistoryBtn")
        page.click("#openHistoryBtn")
        page.wait_for_selector("#historyModal.open")
        page.wait_for_selector('#historyList:has-text("HistTaskOne")')
        self.assertIn("共 2 条", page.inner_text("#historySummary"))
        self.assertTrue(page.is_enabled("#historyNextBtn"))

        page.click('#historyTabSeg [data-htab="files"]')
        page.wait_for_selector('#historyList:has-text("hist-file.mp4")')
        self.assertIn("共 1 个文件", page.inner_text("#historySummary"))
        page.fill("#historySearchInput", "hist")
        page.wait_for_timeout(320)
        self.assertTrue(any("tab=files" in u and "q=hist" in u for u in calls))
