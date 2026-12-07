//! The protocol, over real HTTP against a server on a random port.

use dashcam_clip_server::{Config, serve};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

const TOKEN: &str = "test-token-0123456789";
const DAY: &str = "/files/TeslaCam/RecentClips/2026-12-07/";
const EVENT: &str = "/files/TeslaCam/SavedClips/2026-12-07_15-41-12/";

struct Server {
    port: u16,
    dir: TempDir,
    task: JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Reply {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("JSON reply")
    }
}

async fn start(quota: u64) -> Server {
    let dir = tempfile::tempdir().expect("temp dir");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("address").port();
    let config = Config {
        data: dir.path().to_owned(),
        token: TOKEN.into(),
        loop_quota_bytes: quota,
    };
    let task = tokio::spawn(async move {
        serve(listener, config, std::future::pending())
            .await
            .expect("serve");
    });
    Server { port, dir, task }
}

impl Server {
    /// Sends the path exactly as given: no normalizing of "..", "//" or percent escapes.
    async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<&[u8]>,
        headers: &[(&str, &str)],
        token: Option<&str>,
    ) -> Reply {
        let mut stream = TcpStream::connect(("127.0.0.1", self.port))
            .await
            .expect("connect");
        let mut head =
            format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n");
        if let Some(token) = token {
            head += &format!("Authorization: Bearer {token}\r\n");
        }
        for (name, value) in headers {
            head += &format!("{name}: {value}\r\n");
        }
        // Like Python's http.client: PUT and POST always say how long the body is.
        if body.is_some() || matches!(method, "PUT" | "POST") {
            head += &format!("Content-Length: {}\r\n", body.map_or(0, <[u8]>::len));
        }
        head += "\r\n";
        stream.write_all(head.as_bytes()).await.expect("send head");
        if let Some(body) = body {
            stream.write_all(body).await.expect("send body");
        }
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.expect("read reply");
        parse(&raw)
    }

    async fn get(&self, path: &str) -> Reply {
        self.request("GET", path, None, &[], Some(TOKEN)).await
    }

    async fn head(&self, path: &str) -> Reply {
        self.request("HEAD", path, None, &[], Some(TOKEN)).await
    }

    async fn put_as(
        &self,
        path: &str,
        data: &[u8],
        offset: u64,
        total: u64,
        token: Option<&str>,
    ) -> Reply {
        let (offset, total) = (offset.to_string(), total.to_string());
        self.request(
            "PUT",
            path,
            Some(data),
            &[("Upload-Offset", &offset), ("Upload-Length", &total)],
            token,
        )
        .await
    }

    async fn put(&self, path: &str, data: &[u8], offset: u64, total: u64) -> Reply {
        self.put_as(path, data, offset, total, Some(TOKEN)).await
    }

    async fn post(&self, path: &str) -> Reply {
        self.request("POST", path, None, &[], Some(TOKEN)).await
    }

    async fn promote(&self, body: &Value, token: &str) -> Reply {
        self.request(
            "POST",
            "/promote",
            Some(body.to_string().as_bytes()),
            &[],
            Some(token),
        )
        .await
    }

    fn stored(&self, rel: &str) -> Vec<u8> {
        std::fs::read(self.dir.path().join(rel)).expect("stored clip")
    }

    fn exists(&self, rel: &str) -> bool {
        self.dir.path().join(rel).exists()
    }

    fn listdir(&self, rel: &str) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(self.dir.path().join(rel))
            .expect("folder")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    async fn tree(&self) -> Vec<String> {
        let listing = self.get("/files").await.json();
        listing
            .as_array()
            .expect("array")
            .iter()
            .map(|f| f["path"].as_str().expect("path").to_owned())
            .collect()
    }
}

fn parse(raw: &[u8]) -> Reply {
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("end of head");
    let head = std::str::from_utf8(&raw[..split]).expect("ASCII head");
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|l| l.split(' ').nth(1))
        .and_then(|s| s.parse().ok())
        .expect("status");
    let headers = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_owned(), v.trim().to_owned()))
        .collect();
    Reply {
        status,
        headers,
        body: raw[split + 4..].to_vec(),
    }
}

fn names(listing: &Value) -> Vec<&str> {
    listing
        .as_array()
        .expect("array")
        .iter()
        .map(|c| c["name"].as_str().expect("name"))
        .collect()
}

#[tokio::test]
async fn health_needs_no_token() {
    let s = start(0).await;
    let r = s.request("GET", "/healthz", None, &[], None).await;
    assert_eq!(200, r.status);
    assert_eq!(b"ok\n".to_vec(), r.body);
}

#[tokio::test]
async fn everything_else_needs_the_token() {
    let s = start(0).await;
    assert_eq!(
        401,
        s.request("GET", "/clips", None, &[], None).await.status
    );
    assert_eq!(
        401,
        s.request("HEAD", "/clips/loop/REAR_1.mp4", None, &[], Some("wrong"))
            .await
            .status
    );
    assert_eq!(
        401,
        s.put_as("/clips/loop/REAR_1.mp4", b"abc", 0, 3, Some("wrong"))
            .await
            .status
    );
    assert_eq!(
        401,
        s.request("POST", "/promote/REAR_1.mp4", None, &[], None)
            .await
            .status
    );
    assert!(s.listdir("loop").is_empty());
}

#[tokio::test]
async fn chunked_upload_completes_on_the_last_chunk() {
    let s = start(0).await;
    let path = "/clips/loop/REAR_20260101_000000.mp4";
    let first = s.put(path, b"hello ", 0, 11).await;
    assert_eq!(204, first.status);
    assert_eq!(Some("6"), first.header("Upload-Offset"));
    let head = s.head(path).await;
    assert_eq!(404, head.status);
    assert_eq!(Some("6"), head.header("Upload-Offset"));
    assert_eq!(201, s.put(path, b"world", 6, 11).await.status);
    assert_eq!(
        b"hello world".to_vec(),
        s.stored("loop/REAR_20260101_000000.mp4")
    );
    let head = s.head(path).await;
    assert_eq!(200, head.status);
    assert_eq!(Some("11"), head.header("Upload-Length"));
}

#[tokio::test]
async fn wrong_offset_reports_what_is_held() {
    let s = start(0).await;
    let path = "/clips/locked/REAR_20260101_000000.mp4";
    s.put(path, b"abc", 0, 10).await;
    let r = s.put(path, b"xyz", 7, 10).await;
    assert_eq!(409, r.status);
    assert_eq!(Some("3"), r.header("Upload-Offset"));
}

#[tokio::test]
async fn offset_zero_replaces_a_finished_clip() {
    let s = start(0).await;
    let path = "/clips/loop/REAR_20260101_000000.mp4";
    s.put(path, b"old", 0, 3).await;
    assert_eq!(201, s.put(path, b"newer", 0, 5).await.status);
    assert_eq!(b"newer".to_vec(), s.stored("loop/REAR_20260101_000000.mp4"));
}

#[tokio::test]
async fn bad_names_and_ranges_are_refused() {
    let s = start(0).await;
    assert_eq!(
        404,
        s.put("/clips/loop/..%2Fescape.mp4", b"x", 0, 1)
            .await
            .status
    );
    assert_eq!(
        404,
        s.put("/clips/loop/.hidden.mp4", b"x", 0, 1).await.status
    );
    assert_eq!(
        404,
        s.put("/clips/other/REAR_1.mp4", b"x", 0, 1).await.status
    );
    assert_eq!(
        404,
        s.put("/clips/loop/REAR_1.txt", b"x", 0, 1).await.status
    );
    assert_eq!(
        400,
        s.put("/clips/loop/REAR_1.mp4", b"toolong", 0, 3)
            .await
            .status
    );
    assert_eq!(
        400,
        s.request(
            "PUT",
            "/clips/loop/REAR_1.mp4",
            Some(b"x"),
            &[],
            Some(TOKEN)
        )
        .await
        .status
    );
}

#[tokio::test]
async fn promote_moves_a_loop_clip_to_locked() {
    let s = start(0).await;
    let name = "REAR_20260101_000000.mp4";
    s.put(&format!("/clips/loop/{name}"), b"clip", 0, 4).await;
    assert_eq!(200, s.post(&format!("/promote/{name}")).await.status);
    assert_eq!(b"clip".to_vec(), s.stored(&format!("locked/{name}")));
    assert!(!s.exists(&format!("loop/{name}")));
    assert_eq!(200, s.post(&format!("/promote/{name}")).await.status);
    assert_eq!(404, s.post("/promote/REAR_missing.mp4").await.status);
}

#[tokio::test]
async fn listing_is_in_capture_order() {
    let s = start(0).await;
    s.put("/clips/loop/REAR_20260101_000200.mp4", b"bb", 0, 2)
        .await;
    s.put("/clips/loop/FRONT_20260101_000100.mp4", b"a", 0, 1)
        .await;
    let listing = s.get("/clips").await.json();
    assert_eq!(
        vec!["FRONT_20260101_000100.mp4", "REAR_20260101_000200.mp4"],
        names(&listing["loop"])
    );
    assert_eq!(json!([]), listing["locked"]);
}

#[tokio::test]
async fn loop_quota_drops_the_oldest_and_spares_locked() {
    let s = start(10).await;
    s.put("/clips/locked/REAR_20260101_000000.mp4", &[b'x'; 8], 0, 8)
        .await;
    s.put("/clips/loop/REAR_20260101_000100.mp4", &[b'x'; 6], 0, 6)
        .await;
    s.put("/clips/loop/REAR_20260101_000200.mp4", &[b'x'; 6], 0, 6)
        .await;
    let listing = s.get("/clips").await.json();
    assert_eq!(vec!["REAR_20260101_000200.mp4"], names(&listing["loop"]));
    assert_eq!(1, listing["locked"].as_array().expect("array").len());
}

// --- TeslaCam tree ---

#[tokio::test]
async fn tree_upload_lands_at_its_path_only_when_complete() {
    let s = start(0).await;
    let path = format!("{DAY}2026-12-07_15-37-00-front.mp4");
    assert_eq!(204, s.put(&path, b"hello ", 0, 11).await.status);
    assert!(s.tree().await.is_empty());
    assert_eq!(Some("6"), s.head(&path).await.header("Upload-Offset"));
    assert_eq!(201, s.put(&path, b"world", 6, 11).await.status);
    assert_eq!(
        vec!["TeslaCam/RecentClips/2026-12-07/2026-12-07_15-37-00-front.mp4"],
        s.tree().await
    );
    assert_eq!(
        b"hello world".to_vec(),
        s.stored("TeslaCam/RecentClips/2026-12-07/2026-12-07_15-37-00-front.mp4")
    );
    assert_eq!(Some("11"), s.head(&path).await.header("Upload-Length"));
}

#[tokio::test]
async fn tree_takes_event_files() {
    let s = start(0).await;
    for name in ["2026-12-07_15-40-00-back.mp4", "event.json", "thumb.png"] {
        assert_eq!(
            201,
            s.put(&format!("{EVENT}{name}"), b"x", 0, 1).await.status,
            "{name}"
        );
    }
    assert_eq!(3, s.tree().await.len());
}

#[tokio::test]
async fn tree_refuses_paths_outside_the_layout() {
    let s = start(0).await;
    let bad = [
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
    ];
    for path in bad {
        assert_eq!(404, s.put(path, b"x", 0, 1).await.status, "{path}");
    }
    assert!(s.tree().await.is_empty());
    let good = format!("{DAY}2026-12-07_15-37-00-front.mp4");
    assert_eq!(401, s.put_as(&good, b"x", 0, 1, Some("wrong")).await.status);
}

#[tokio::test]
async fn promote_moves_recent_clips_into_the_event() {
    let s = start(0).await;
    s.put(
        &format!("{DAY}2026-12-07_15-40-00-front.mp4"),
        b"front",
        0,
        5,
    )
    .await;
    s.put(&format!("{DAY}2026-12-07_15-40-00-back.mp4"), b"back", 0, 4)
        .await;
    let body = json!({
        "event": "2026-12-07_15-41-12",
        "files": ["2026-12-07_15-40-00-front.mp4", "2026-12-07_15-40-00-back.mp4", "2026-12-07_15-41-00-front.mp4"],
    });
    let r = s.promote(&body, TOKEN).await;
    assert_eq!(200, r.status);
    assert_eq!(
        json!(["2026-12-07_15-41-00-front.mp4"]),
        r.json()["missing"]
    );
    assert_eq!(
        vec![
            "TeslaCam/SavedClips/2026-12-07_15-41-12/2026-12-07_15-40-00-back.mp4",
            "TeslaCam/SavedClips/2026-12-07_15-41-12/2026-12-07_15-40-00-front.mp4",
        ],
        s.tree().await
    );
    assert!(s.listdir("TeslaCam/RecentClips").is_empty());
    // Asking again is harmless.
    assert_eq!(
        json!(["2026-12-07_15-41-00-front.mp4"]),
        s.promote(&body, TOKEN).await.json()["missing"]
    );
}

#[tokio::test]
async fn promote_refuses_bad_requests() {
    let s = start(0).await;
    let ok = "2026-12-07_15-40-00-front.mp4";
    assert_eq!(
        401,
        s.promote(
            &json!({"event": "2026-12-07_15-41-12", "files": [ok]}),
            "wrong"
        )
        .await
        .status
    );
    assert_eq!(
        400,
        s.promote(&json!({"event": "../x", "files": [ok]}), TOKEN)
            .await
            .status
    );
    assert_eq!(
        400,
        s.promote(
            &json!({"event": "2026-12-07_15-41-12", "files": ["../../x.mp4"]}),
            TOKEN
        )
        .await
        .status
    );
    assert_eq!(
        400,
        s.promote(&json!({"event": "2026-12-07_15-41-12"}), TOKEN)
            .await
            .status
    );
    assert_eq!(
        400,
        s.request("POST", "/promote", Some(b"not json"), &[], Some(TOKEN))
            .await
            .status
    );
}

#[tokio::test]
async fn recent_quota_drops_whole_segments_oldest_first_and_spares_events() {
    // Room for three 4-byte clips: the older two-camera segment has to go as a whole.
    let s = start(12).await;
    s.put(
        &format!("{EVENT}2026-12-07_15-30-00-front.mp4"),
        &[b'x'; 9],
        0,
        9,
    )
    .await;
    for minute in ["37", "38"] {
        for cam in ["front", "back"] {
            s.put(
                &format!("{DAY}2026-12-07_15-{minute}-00-{cam}.mp4"),
                &[b'x'; 4],
                0,
                4,
            )
            .await;
        }
    }
    s.put(
        "/files/TeslaCam/RecentClips/2026-12-08/2026-12-08_00-00-00-front.mp4",
        &[b'x'; 4],
        0,
        4,
    )
    .await;
    assert_eq!(
        vec![
            "TeslaCam/RecentClips/2026-12-07/2026-12-07_15-38-00-back.mp4",
            "TeslaCam/RecentClips/2026-12-07/2026-12-07_15-38-00-front.mp4",
            "TeslaCam/RecentClips/2026-12-08/2026-12-08_00-00-00-front.mp4",
            "TeslaCam/SavedClips/2026-12-07_15-41-12/2026-12-07_15-30-00-front.mp4",
        ],
        s.tree().await
    );
}
