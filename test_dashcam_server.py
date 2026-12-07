import http.client
import json
import os
import tempfile
import threading
import unittest

from dashcam_server import ClipServer

TOKEN = "test-token-0123456789"


class ClipServerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.start()

    def start(self, quota=0):
        self.server = ClipServer(("127.0.0.1", 0), self.tmp.name, TOKEN, quota)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()

    def request(self, method, path, body=None, headers=None, token=TOKEN):
        conn = http.client.HTTPConnection("127.0.0.1", self.server.server_address[1], timeout=5)
        h = dict(headers or {})
        if token:
            h["Authorization"] = "Bearer " + token
        conn.request(method, path, body=body, headers=h)
        resp = conn.getresponse()
        data = resp.read()
        conn.close()
        return resp, data

    def put(self, path, data, offset, total, **kw):
        return self.request("PUT", path, data, {"Upload-Offset": str(offset), "Upload-Length": str(total)}, **kw)[0]

    def stored(self, kind, name):
        with open(os.path.join(self.tmp.name, kind, name), "rb") as f:
            return f.read()

    def test_health_needs_no_token(self):
        resp, data = self.request("GET", "/healthz", token=None)
        self.assertEqual(200, resp.status)
        self.assertEqual(b"ok\n", data)

    def test_everything_else_needs_the_token(self):
        self.assertEqual(401, self.request("GET", "/clips", token=None)[0].status)
        self.assertEqual(401, self.request("HEAD", "/clips/loop/REAR_1.mp4", token="wrong")[0].status)
        self.assertEqual(401, self.put("/clips/loop/REAR_1.mp4", b"abc", 0, 3, token="wrong").status)
        self.assertEqual(401, self.request("POST", "/promote/REAR_1.mp4", token=None)[0].status)
        self.assertEqual([], os.listdir(os.path.join(self.tmp.name, "loop")))

    def test_chunked_upload_completes_on_the_last_chunk(self):
        path = "/clips/loop/REAR_20260101_000000.mp4"
        first = self.put(path, b"hello ", 0, 11)
        self.assertEqual(204, first.status)
        self.assertEqual("6", first.getheader("Upload-Offset"))
        head = self.request("HEAD", path)[0]
        self.assertEqual(404, head.status)
        self.assertEqual("6", head.getheader("Upload-Offset"))
        self.assertEqual(201, self.put(path, b"world", 6, 11).status)
        self.assertEqual(b"hello world", self.stored("loop", "REAR_20260101_000000.mp4"))
        head = self.request("HEAD", path)[0]
        self.assertEqual(200, head.status)
        self.assertEqual("11", head.getheader("Upload-Length"))

    def test_wrong_offset_reports_what_is_held(self):
        path = "/clips/locked/REAR_20260101_000000.mp4"
        self.put(path, b"abc", 0, 10)
        resp = self.put(path, b"xyz", 7, 10)
        self.assertEqual(409, resp.status)
        self.assertEqual("3", resp.getheader("Upload-Offset"))

    def test_offset_zero_replaces_a_finished_clip(self):
        path = "/clips/loop/REAR_20260101_000000.mp4"
        self.put(path, b"old", 0, 3)
        self.assertEqual(201, self.put(path, b"newer", 0, 5).status)
        self.assertEqual(b"newer", self.stored("loop", "REAR_20260101_000000.mp4"))

    def test_bad_names_and_ranges_are_refused(self):
        self.assertEqual(404, self.put("/clips/loop/..%2Fescape.mp4", b"x", 0, 1).status)
        self.assertEqual(404, self.put("/clips/loop/.hidden.mp4", b"x", 0, 1).status)
        self.assertEqual(404, self.put("/clips/other/REAR_1.mp4", b"x", 0, 1).status)
        self.assertEqual(404, self.put("/clips/loop/REAR_1.txt", b"x", 0, 1).status)
        self.assertEqual(400, self.put("/clips/loop/REAR_1.mp4", b"toolong", 0, 3).status)
        self.assertEqual(400, self.request("PUT", "/clips/loop/REAR_1.mp4", b"x")[0].status)

    def test_promote_moves_a_loop_clip_to_locked(self):
        name = "REAR_20260101_000000.mp4"
        self.put("/clips/loop/" + name, b"clip", 0, 4)
        self.assertEqual(200, self.request("POST", "/promote/" + name)[0].status)
        self.assertEqual(b"clip", self.stored("locked", name))
        self.assertFalse(os.path.exists(os.path.join(self.tmp.name, "loop", name)))
        self.assertEqual(200, self.request("POST", "/promote/" + name)[0].status)
        self.assertEqual(404, self.request("POST", "/promote/REAR_missing.mp4")[0].status)

    def test_listing_is_in_capture_order(self):
        self.put("/clips/loop/REAR_20260101_000200.mp4", b"bb", 0, 2)
        self.put("/clips/loop/FRONT_20260101_000100.mp4", b"a", 0, 1)
        listing = json.loads(self.request("GET", "/clips")[1])
        self.assertEqual(["FRONT_20260101_000100.mp4", "REAR_20260101_000200.mp4"],
                         [c["name"] for c in listing["loop"]])
        self.assertEqual([], listing["locked"])

    def test_loop_quota_drops_the_oldest_and_spares_locked(self):
        self.tearDown_server_only()
        self.start(quota=10)
        self.put("/clips/locked/REAR_20260101_000000.mp4", b"x" * 8, 0, 8)
        self.put("/clips/loop/REAR_20260101_000100.mp4", b"x" * 6, 0, 6)
        self.put("/clips/loop/REAR_20260101_000200.mp4", b"x" * 6, 0, 6)
        listing = json.loads(self.request("GET", "/clips")[1])
        self.assertEqual(["REAR_20260101_000200.mp4"], [c["name"] for c in listing["loop"]])
        self.assertEqual(1, len(listing["locked"]))

    # --- TeslaCam tree ---

    DAY = "/files/TeslaCam/RecentClips/2026-12-07/"
    EVENT = "/files/TeslaCam/SavedClips/2026-12-07_15-41-12/"

    def tree(self):
        return [f["path"] for f in json.loads(self.request("GET", "/files")[1])]

    def test_tree_upload_lands_at_its_path_only_when_complete(self):
        path = self.DAY + "2026-12-07_15-37-00-front.mp4"
        self.assertEqual(204, self.put(path, b"hello ", 0, 11).status)
        self.assertEqual([], self.tree())
        self.assertEqual("6", self.request("HEAD", path)[0].getheader("Upload-Offset"))
        self.assertEqual(201, self.put(path, b"world", 6, 11).status)
        self.assertEqual(["TeslaCam/RecentClips/2026-12-07/2026-12-07_15-37-00-front.mp4"], self.tree())
        self.assertEqual(b"hello world", self.stored("TeslaCam/RecentClips/2026-12-07", "2026-12-07_15-37-00-front.mp4"))
        self.assertEqual("11", self.request("HEAD", path)[0].getheader("Upload-Length"))

    def test_tree_takes_event_files(self):
        for name in ("2026-12-07_15-40-00-back.mp4", "event.json", "thumb.png"):
            self.assertEqual(201, self.put(self.EVENT + name, b"x", 0, 1).status, name)
        self.assertEqual(3, len(self.tree()))

    def test_tree_refuses_paths_outside_the_layout(self):
        bad = [
            "/files/TeslaCam/RecentClips/2026-12-07/../../../escape.mp4",
            "/files/TeslaCam/RecentClips/2026-12-08/2026-12-07_15-37-00-front.mp4",
            "/files/TeslaCam/RecentClips/2026-12-07/2026-12-07_15-37-00-cabin.mp4",
            "/files/TeslaCam/RecentClips/2026-12-07/2026-12-07_15-37-00-front_1.mp4",
            "/files/TeslaCam/RecentClips/2026-12-07/event.json",
            "/files/TeslaCam/RecentClips/2026-12-07_15-37-00-front.mp4",
            "/files/TeslaCam/SavedClips/2026-12-07_15-41-12/notes.txt",
            "/files/TeslaCam/SavedClips/event.json",
            "/files/TeslaCam/SentryClips/2026-12-07_15-41-12/event.json",
            "/files/loop/REAR_1.mp4",
            "/files//etc/passwd",
        ]
        for path in bad:
            self.assertEqual(404, self.put(path, b"x", 0, 1).status, path)
        self.assertEqual([], self.tree())
        self.assertEqual(401, self.put(self.DAY + "2026-12-07_15-37-00-front.mp4", b"x", 0, 1, token="wrong").status)

    def promote(self, body, token=TOKEN):
        resp, data = self.request("POST", "/promote", json.dumps(body).encode(), token=token)
        return resp.status, (json.loads(data) if resp.status == 200 else None)

    def test_promote_moves_recent_clips_into_the_event(self):
        self.put(self.DAY + "2026-12-07_15-40-00-front.mp4", b"front", 0, 5)
        self.put(self.DAY + "2026-12-07_15-40-00-back.mp4", b"back", 0, 4)
        names = ["2026-12-07_15-40-00-front.mp4", "2026-12-07_15-40-00-back.mp4", "2026-12-07_15-41-00-front.mp4"]
        status, reply = self.promote({"event": "2026-12-07_15-41-12", "files": names})
        self.assertEqual(200, status)
        self.assertEqual(["2026-12-07_15-41-00-front.mp4"], reply["missing"])
        self.assertEqual(["TeslaCam/SavedClips/2026-12-07_15-41-12/2026-12-07_15-40-00-back.mp4",
                          "TeslaCam/SavedClips/2026-12-07_15-41-12/2026-12-07_15-40-00-front.mp4"], self.tree())
        self.assertEqual([], os.listdir(os.path.join(self.tmp.name, "TeslaCam", "RecentClips")))
        # Asking again is harmless.
        self.assertEqual(["2026-12-07_15-41-00-front.mp4"],
                         self.promote({"event": "2026-12-07_15-41-12", "files": names})[1]["missing"])

    def test_promote_refuses_bad_requests(self):
        ok = "2026-12-07_15-40-00-front.mp4"
        self.assertEqual(401, self.promote({"event": "2026-12-07_15-41-12", "files": [ok]}, token="wrong")[0])
        self.assertEqual(400, self.promote({"event": "../x", "files": [ok]})[0])
        self.assertEqual(400, self.promote({"event": "2026-12-07_15-41-12", "files": ["../../x.mp4"]})[0])
        self.assertEqual(400, self.promote({"event": "2026-12-07_15-41-12"})[0])
        self.assertEqual(400, self.request("POST", "/promote", b"not json")[0].status)

    def test_recent_quota_drops_whole_segments_oldest_first_and_spares_events(self):
        self.tearDown_server_only()
        # Room for three 4-byte clips: the older two-camera segment has to go as a whole.
        self.start(quota=12)
        self.put(self.EVENT + "2026-12-07_15-30-00-front.mp4", b"x" * 9, 0, 9)
        for minute in ("37", "38"):
            for cam in ("front", "back"):
                self.put(f"{self.DAY}2026-12-07_15-{minute}-00-{cam}.mp4", b"x" * 4, 0, 4)
        self.put("/files/TeslaCam/RecentClips/2026-12-08/2026-12-08_00-00-00-front.mp4", b"x" * 4, 0, 4)
        self.assertEqual(["TeslaCam/RecentClips/2026-12-07/2026-12-07_15-38-00-back.mp4",
                          "TeslaCam/RecentClips/2026-12-07/2026-12-07_15-38-00-front.mp4",
                          "TeslaCam/RecentClips/2026-12-08/2026-12-08_00-00-00-front.mp4",
                          "TeslaCam/SavedClips/2026-12-07_15-41-12/2026-12-07_15-30-00-front.mp4"], self.tree())

    def tearDown_server_only(self):
        self.server.shutdown()
        self.server.server_close()


if __name__ == "__main__":
    unittest.main()
