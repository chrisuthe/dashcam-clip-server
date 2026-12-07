//! Receives dash cam clips over HTTP in resumable chunks.
//!
//! Speaks plain HTTP and is meant to sit behind a TLS-terminating reverse proxy.
//!
//! ```text
//! GET  /healthz                 liveness, no auth
//! GET  /clips                   JSON list of stored clips
//! HEAD /clips/<kind>/<name>     200 + Upload-Length when complete, else 404;
//!                               Upload-Offset says how many bytes are held
//! PUT  /clips/<kind>/<name>     one chunk; Upload-Offset and Upload-Length headers.
//!                               204 while incomplete, 201 on the last chunk,
//!                               409 + Upload-Offset when the offset is wrong
//! POST /promote/<name>          move an already uploaded loop clip to locked
//! ```
//!
//! kind is "loop" or "locked". Everything but /healthz needs "Authorization: Bearer <token>".
//!
//! The TeslaCam layout uses the same HEAD and PUT under /files/<path>, where path is one of
//!
//! ```text
//! TeslaCam/RecentClips/<day>/<stamp>-<camera>.mp4
//! TeslaCam/SavedClips/<event>/<stamp>-<camera>.mp4
//! TeslaCam/SavedClips/<event>/event.json | thumb.png
//! ```
//!
//! so /data/TeslaCam mirrors the head unit and a TeslaCam viewer can be pointed at it.
//!
//! ```text
//! GET  /files                   JSON list of the TeslaCam tree
//! POST /promote                 {"event": <stamp>, "files": [names]}: move those recent clips
//!                               into the event folder; replies {"missing": [names not held]}
//! ```

use std::collections::BTreeMap;
use std::future::Future;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{ConnectInfo, DefaultBodyLimit, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::response::Response;
use http_body_util::BodyExt;
use regex::Regex;
use serde::Serialize;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, OwnedMutexGuard};
use tokio::time::timeout;

pub const MIN_TOKEN_CHARS: usize = 16;
const MAX_PROMOTE_BODY: i64 = 1 << 20;
const MIN_FREE_BYTES: u64 = 256 << 20;
/// A rejected chunk is read and dropped so the client sees the reply, up to this size.
const MAX_DRAIN_BYTES: i64 = 64 << 20;
/// Drops connections that stall mid-chunk.
const IDLE: Duration = Duration::from_secs(120);
/// Uploads of the same clip run one at a time. Clips share these locks by hash.
const LOCK_STRIPES: usize = 64;

const STAMP: &str = r"[0-9]{4}-[0-9]{2}-[0-9]{2}_[0-9]{2}-[0-9]{2}-[0-9]{2}";
/// Viewers drop a file whose camera suffix is not one of Tesla's own.
const CAMERA: &str = r"(?:front|back|left_repeater|right_repeater|left_pillar|right_pillar)";

fn re(pattern: &str) -> Regex {
    Regex::new(pattern).expect("built-in pattern")
}

static NAME: LazyLock<Regex> = LazyLock::new(|| re(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,120}\.mp4$"));
static CLIP_PATH: LazyLock<Regex> = LazyLock::new(|| re(r"^/clips/(loop|locked)/([^/]+)$"));
static PROMOTE_PATH: LazyLock<Regex> = LazyLock::new(|| re(r"^/promote/([^/]+)$"));
static EVENT: LazyLock<Regex> = LazyLock::new(|| re(&format!("^{STAMP}$")));
static TESLA_CLIP: LazyLock<Regex> = LazyLock::new(|| re(&format!(r"^({STAMP})-{CAMERA}\.mp4$")));
static TREE_PATH: LazyLock<Regex> = LazyLock::new(|| {
    re(&format!(
        r"^TeslaCam/(?:RecentClips/(?P<day>[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}})/(?P<recent>{STAMP}-{CAMERA}\.mp4)|SavedClips/{STAMP}/(?:{STAMP}-{CAMERA}\.mp4|event\.json|thumb\.png))$"
    ))
});

pub struct Config {
    pub data: PathBuf,
    pub token: String,
    /// Past this many bytes the oldest loop clips (and, separately, recent TeslaCam segments)
    /// are deleted. 0 means no limit.
    pub loop_quota_bytes: u64,
}

struct Server {
    data: PathBuf,
    /// "Bearer <token>", the whole Authorization header a request must carry.
    authorization: Vec<u8>,
    quota: u64,
    locks: Vec<Arc<Mutex<()>>>,
    /// Quota pruning runs one at a time.
    prune: Mutex<()>,
}

/// Where one clip URL lands on disk.
struct Target {
    lock: String,
    final_path: PathBuf,
    part: PathBuf,
    tree: bool,
}

#[derive(Serialize)]
struct Entry {
    name: String,
    size: u64,
}

#[derive(Serialize)]
struct TreeEntry {
    path: String,
    size: u64,
}

/// Creates the storage folders and returns the app.
pub fn router(config: Config) -> io::Result<Router> {
    for dir in [
        "loop",
        "locked",
        ".partial/loop",
        ".partial/locked",
        "TeslaCam/RecentClips",
        "TeslaCam/SavedClips",
    ] {
        std::fs::create_dir_all(config.data.join(dir))?;
    }
    let server = Server {
        data: config.data,
        authorization: format!("Bearer {}", config.token).into_bytes(),
        quota: config.loop_quota_bytes,
        locks: (0..LOCK_STRIPES)
            .map(|_| Arc::new(Mutex::new(())))
            .collect(),
        prune: Mutex::new(()),
    };
    Ok(Router::new()
        .fallback(handle)
        .with_state(Arc::new(server))
        // Chunks are streamed to disk, never held in memory.
        .layer(DefaultBodyLimit::disable()))
}

/// Serves until `shutdown` resolves.
pub async fn serve(
    listener: TcpListener,
    config: Config,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    let app = router(config)?;
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown)
    .await
}

async fn handle(
    State(server): State<Arc<Server>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    req: Request,
) -> Response {
    let method = req.method().clone();
    // The raw path: nothing is percent-decoded, so "%2F" can never become a separator.
    let path = req.uri().path().to_owned();
    let response = match method {
        Method::GET => get(&server, req.headers(), &path).await,
        Method::HEAD => head(&server, req.headers(), &path).await,
        Method::PUT => put(server.clone(), req).await,
        Method::POST if path == "/promote" => promote_event(&server, req).await,
        Method::POST => promote_clip(&server, req).await,
        _ => reply(StatusCode::NOT_IMPLEMENTED),
    };
    eprintln!("{peer} \"{method} {path}\" {}", response.status().as_u16());
    response
}

async fn get(server: &Server, headers: &HeaderMap, path: &str) -> Response {
    if path == "/healthz" {
        return Response::new(Body::from("ok\n"));
    }
    if !server.authed(headers) {
        return reply(StatusCode::UNAUTHORIZED);
    }
    let data = server.data.clone();
    let listing = match path {
        "/clips" => {
            blocking(move || {
                Ok(serde_json::json!({ "loop": list_clips(&data.join("loop"))?, "locked": list_clips(&data.join("locked"))? }))
            })
            .await
        }
        "/files" => blocking(move || Ok(serde_json::to_value(list_tree(&data))?)).await,
        _ => return reply(StatusCode::NOT_FOUND),
    };
    match listing {
        Ok(value) => json(&value),
        Err(_) => reply(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

async fn head(server: &Server, headers: &HeaderMap, path: &str) -> Response {
    let target = server.target(path);
    if !server.authed(headers) {
        return reply(StatusCode::UNAUTHORIZED);
    }
    let Some(target) = target else {
        return reply(StatusCode::NOT_FOUND);
    };
    let _guard = server.lock(&target.lock).await;
    match tokio::fs::metadata(&target.final_path).await {
        Ok(meta) if meta.is_file() => {
            let size = meta.len().to_string();
            with_headers(
                reply(StatusCode::OK),
                &[
                    ("upload-length", size.as_str()),
                    ("upload-offset", size.as_str()),
                ],
            )
        }
        _ => {
            let held = size_of(&target.part).await.to_string();
            with_headers(
                reply(StatusCode::NOT_FOUND),
                &[("upload-offset", held.as_str())],
            )
        }
    }
}

async fn put(server: Arc<Server>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let headers = &parts.headers;
    let (Some(length), Some(offset), Some(total)) = (
        int_header(headers, header::CONTENT_LENGTH),
        int_header(headers, "upload-offset"),
        int_header(headers, "upload-length"),
    ) else {
        return reject(body, headers, StatusCode::BAD_REQUEST, &[]).await;
    };
    let target = server.target(parts.uri.path());
    if !server.authed(headers) {
        return reject(body, headers, StatusCode::UNAUTHORIZED, &[]).await;
    }
    let Some(target) = target else {
        return reject(body, headers, StatusCode::NOT_FOUND, &[]).await;
    };
    if length <= 0 || offset < 0 || offset.checked_add(length).is_none_or(|end| end > total) {
        return reject(body, headers, StatusCode::BAD_REQUEST, &[]).await;
    }
    let (length, offset, total) = (length as u64, offset as u64, total as u64);
    let data = server.data.clone();
    match blocking(move || Ok(fs4::available_space(&data)?)).await {
        Ok(free) if free >= length.saturating_add(MIN_FREE_BYTES) => {}
        Ok(_) => return reject(body, headers, StatusCode::INSUFFICIENT_STORAGE, &[]).await,
        Err(_) => return reject(body, headers, StatusCode::INTERNAL_SERVER_ERROR, &[]).await,
    }
    // The chunk is received in its own task, so a client that goes away mid-chunk cannot cut the
    // write short: what arrived is flushed to the part file and a resume picks up from there.
    let headers = parts.headers;
    tokio::spawn(
        async move { receive(&server, target, body, &headers, length, offset, total).await },
    )
    .await
    .unwrap_or_else(|_| reply(StatusCode::INTERNAL_SERVER_ERROR))
}

async fn receive(
    server: &Server,
    target: Target,
    mut body: Body,
    headers: &HeaderMap,
    length: u64,
    offset: u64,
    total: u64,
) -> Response {
    let guard = server.lock(&target.lock).await;
    let held = size_of(&target.part).await;
    // Offset 0 always starts the clip over, which is how a client replaces a clip.
    if offset != 0 && offset != held {
        drop(guard);
        return reject(
            body,
            headers,
            StatusCode::CONFLICT,
            &[("upload-offset", held.to_string().as_str())],
        )
        .await;
    }
    let received = match write_chunk(&target.part, &mut body, offset == 0, length).await {
        Ok(received) => received,
        Err(_) => return closing(reply(StatusCode::INTERNAL_SERVER_ERROR)),
    };
    if received < length {
        // The client went away; what arrived stays in the part file for a resume.
        return closing(reply(StatusCode::BAD_REQUEST));
    }
    if offset + length < total {
        return with_headers(
            reply(StatusCode::NO_CONTENT),
            &[("upload-offset", (offset + length).to_string().as_str())],
        );
    }
    // The clip enters its folder only now, whole, so a viewer never lists a partial one.
    let placed = async {
        if let Some(parent) = target.final_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        tokio::fs::rename(&target.part, &target.final_path).await
    };
    if placed.await.is_err() {
        return reply(StatusCode::INTERNAL_SERVER_ERROR);
    }
    drop(guard);
    server.prune(target.tree).await;
    with_headers(
        reply(StatusCode::CREATED),
        &[("upload-offset", total.to_string().as_str())],
    )
}

/// Appends up to `length` bytes of the body to the part file and syncs it. Returns how many arrived.
async fn write_chunk(
    part: &Path,
    body: &mut Body,
    start_over: bool,
    length: u64,
) -> io::Result<u64> {
    if let Some(parent) = part.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let mut options = tokio::fs::OpenOptions::new();
    options.create(true);
    if start_over {
        options.write(true).truncate(true);
    } else {
        options.append(true);
    }
    let mut file = options.open(part).await?;
    let mut received = 0u64;
    while received < length {
        let Ok(Some(Ok(frame))) = timeout(IDLE, body.frame()).await else {
            break;
        };
        if let Ok(data) = frame.into_data() {
            let take = data.len().min((length - received) as usize);
            file.write_all(&data[..take]).await?;
            received += take as u64;
        }
    }
    file.flush().await?;
    file.sync_all().await?;
    Ok(received)
}

/// POST /promote/<name>: moves an uploaded loop clip to locked/.
async fn promote_clip(server: &Server, req: Request) -> Response {
    let path = req.uri().path().to_owned();
    let (parts, body) = req.into_parts();
    let close = !drain(body, &parts.headers).await;
    let response = 'reply: {
        if !server.authed(&parts.headers) {
            break 'reply reply(StatusCode::UNAUTHORIZED);
        }
        let Some(name) = PROMOTE_PATH
            .captures(&path)
            .map(|c| c[1].to_owned())
            .filter(|n| NAME.is_match(n))
        else {
            break 'reply reply(StatusCode::NOT_FOUND);
        };
        let _guard = server.lock(&name).await;
        let locked = server.data.join("locked").join(&name);
        let looped = server.data.join("loop").join(&name);
        if is_file(&locked).await {
            break 'reply reply(StatusCode::OK);
        }
        if !is_file(&looped).await {
            break 'reply reply(StatusCode::NOT_FOUND);
        }
        match tokio::fs::rename(&looped, &locked).await {
            Ok(()) => reply(StatusCode::OK),
            Err(_) => reply(StatusCode::INTERNAL_SERVER_ERROR),
        }
    };
    if close { closing(response) } else { response }
}

/// POST /promote: moves recent TeslaCam clips into an event folder.
async fn promote_event(server: &Server, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let length = match parts.headers.get(header::CONTENT_LENGTH) {
        None => 0,
        Some(_) => int_header(&parts.headers, header::CONTENT_LENGTH).unwrap_or(-1),
    };
    if !(0..=MAX_PROMOTE_BODY).contains(&length) {
        return closing(reply(StatusCode::BAD_REQUEST));
    }
    let raw = match timeout(IDLE, body.collect()).await {
        Ok(Ok(collected)) => collected.to_bytes(),
        _ => return closing(reply(StatusCode::BAD_REQUEST)),
    };
    if !server.authed(&parts.headers) {
        return reply(StatusCode::UNAUTHORIZED);
    }
    let Some((event, names)) = parse_promote(&raw) else {
        return reply(StatusCode::BAD_REQUEST);
    };
    let mut missing = Vec::new();
    for name in names {
        let _guard = server.lock(&name).await;
        let dest = server
            .data
            .join("TeslaCam/SavedClips")
            .join(&event)
            .join(&name);
        let src = server
            .data
            .join("TeslaCam/RecentClips")
            .join(&name[..10])
            .join(&name);
        if is_file(&dest).await {
            continue;
        }
        if !is_file(&src).await {
            missing.push(name);
            continue;
        }
        let moved = async {
            if let Some(parent) = dest.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            tokio::fs::rename(&src, &dest).await
        };
        if moved.await.is_err() {
            return reply(StatusCode::INTERNAL_SERVER_ERROR);
        }
    }
    let data = server.data.clone();
    let _ = blocking(move || {
        remove_empty_days(&data);
        Ok(())
    })
    .await;
    json(&serde_json::json!({ "missing": missing }))
}

/// `{"event": <stamp>, "files": [<stamp>-<camera>.mp4, ...]}`, or None if it is anything else.
fn parse_promote(raw: &[u8]) -> Option<(String, Vec<String>)> {
    let value: serde_json::Value = serde_json::from_slice(raw).ok()?;
    let event = value
        .get("event")?
        .as_str()
        .filter(|e| EVENT.is_match(e))?
        .to_owned();
    let names = value
        .get("files")?
        .as_array()?
        .iter()
        .map(|n| {
            n.as_str()
                .filter(|n| TESLA_CLIP.is_match(n))
                .map(str::to_owned)
        })
        .collect::<Option<Vec<_>>>()?;
    Some((event, names))
}

impl Server {
    fn authed(&self, headers: &HeaderMap) -> bool {
        let given = headers
            .get(header::AUTHORIZATION)
            .map(HeaderValue::as_bytes)
            .unwrap_or_default();
        constant_time_eq(given, &self.authorization)
    }

    fn target(&self, path: &str) -> Option<Target> {
        if let Some(c) = CLIP_PATH.captures(path) {
            let (kind, name) = (&c[1], &c[2]);
            if NAME.is_match(name) {
                return Some(Target {
                    lock: name.to_owned(),
                    final_path: self.data.join(kind).join(name),
                    part: self
                        .data
                        .join(".partial")
                        .join(kind)
                        .join(format!("{name}.part")),
                    tree: false,
                });
            }
        }
        let rel = path.strip_prefix("/files/")?;
        let c = TREE_PATH.captures(rel)?;
        // A recent clip lives in the day folder of its own stamp.
        if let (Some(day), Some(recent)) = (c.name("day"), c.name("recent"))
            && !recent.as_str().starts_with(&format!("{}_", day.as_str()))
        {
            return None;
        }
        Some(Target {
            lock: rel.rsplit('/').next().unwrap_or(rel).to_owned(),
            final_path: self.data.join(rel),
            part: self.data.join(".partial").join(format!("{rel}.part")),
            tree: true,
        })
    }

    async fn lock(&self, name: &str) -> OwnedMutexGuard<()> {
        let mut hasher = DefaultHasher::new();
        name.hash(&mut hasher);
        let stripe = (hasher.finish() % LOCK_STRIPES as u64) as usize;
        self.locks[stripe].clone().lock_owned().await
    }

    async fn prune(&self, tree: bool) {
        if self.quota == 0 {
            return;
        }
        let _guard = self.prune.lock().await;
        let (data, quota) = (self.data.clone(), self.quota);
        let _ = blocking(move || {
            if tree {
                prune_recent(&data, quota);
                Ok(())
            } else {
                Ok(prune_loop(&data, quota)?)
            }
        })
        .await;
    }
}

/// Clips sorted by capture time: they are named ROLE_yyyyMMdd_HHmmss.mp4, so the part after the
/// role sorts by it.
fn list_clips(dir: &Path) -> io::Result<Vec<Entry>> {
    let mut clips = Vec::new();
    for entry in std::fs::read_dir(dir)?.flatten() {
        // A clip deleted while this runs is left out, not an error.
        let Ok(meta) = std::fs::metadata(entry.path()) else {
            continue;
        };
        if let (true, Some(name)) = (meta.is_file(), entry.file_name().to_str()) {
            clips.push(Entry {
                name: name.to_owned(),
                size: meta.len(),
            });
        }
    }
    clips.sort_by(|a, b| {
        capture_key(&a.name)
            .cmp(capture_key(&b.name))
            .then_with(|| a.name.cmp(&b.name))
    });
    Ok(clips)
}

fn capture_key(name: &str) -> &str {
    name.split_once('_').map_or(name, |(_, rest)| rest)
}

/// Every file under TeslaCam/, by path relative to the data folder.
fn list_tree(data: &Path) -> Vec<TreeEntry> {
    let mut found = Vec::new();
    for (path, size) in walk(&data.join("TeslaCam")) {
        if let Some(rel) = path.strip_prefix(data).ok().and_then(Path::to_str) {
            found.push(TreeEntry {
                path: rel.replace('\\', "/"),
                size,
            });
        }
    }
    found.sort_by(|a, b| a.path.cmp(&b.path));
    found
}

/// Files under `dir`, recursively, with their sizes. Symbolic links to folders are not followed.
/// Like os.walk, a folder or file that cannot be read (a day folder removed meanwhile) is skipped.
fn walk(dir: &Path) -> Vec<(PathBuf, u64)> {
    let mut files = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return files;
    };
    for entry in entries.flatten() {
        if entry.file_type().is_ok_and(|t| t.is_dir()) {
            files.extend(walk(&entry.path()));
        } else if let Ok(meta) = std::fs::metadata(entry.path())
            && meta.is_file()
        {
            files.push((entry.path(), meta.len()));
        }
    }
    files
}

fn remove_empty_days(data: &Path) {
    let Ok(days) = std::fs::read_dir(data.join("TeslaCam/RecentClips")) else {
        return;
    };
    for day in days.flatten() {
        if day.file_type().is_ok_and(|t| t.is_dir()) {
            // Fails, and is meant to, while the day still holds clips.
            let _ = std::fs::remove_dir(day.path());
        }
    }
}

/// Deletes the oldest recent segments, every camera of a stamp, past the quota. Events are kept.
fn prune_recent(data: &Path, quota: u64) {
    let mut segments: BTreeMap<String, Vec<(PathBuf, u64)>> = BTreeMap::new();
    let mut total = 0u64;
    for (path, size) in walk(&data.join("TeslaCam/RecentClips")) {
        let stamp = path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| TESLA_CLIP.captures(n))
            .map(|c| c[1].to_owned());
        if let Some(stamp) = stamp {
            total += size;
            segments.entry(stamp).or_default().push((path, size));
        }
    }
    for files in segments.values() {
        if total <= quota {
            break;
        }
        for (path, size) in files {
            if std::fs::remove_file(path).is_ok() {
                total -= size;
            }
        }
    }
    remove_empty_days(data);
}

/// Deletes the oldest loop clips while they exceed the quota. Locked clips are kept.
fn prune_loop(data: &Path, quota: u64) -> io::Result<()> {
    let clips = list_clips(&data.join("loop"))?;
    let mut total: u64 = clips.iter().map(|c| c.size).sum();
    for clip in &clips {
        if total <= quota {
            break;
        }
        if std::fs::remove_file(data.join("loop").join(&clip.name)).is_ok() {
            total -= clip.size;
        }
    }
    Ok(())
}

/// Reads and drops the request body so the client sees the reply. False when the connection has
/// to close instead: the body is too big to drain, or its length is unknown or cut short.
async fn drain(mut body: Body, headers: &HeaderMap) -> bool {
    let declared = match headers.get(header::CONTENT_LENGTH) {
        None => Some(0),
        Some(_) => int_header(headers, header::CONTENT_LENGTH),
    };
    if !declared.is_some_and(|n| (0..=MAX_DRAIN_BYTES).contains(&n)) {
        return false;
    }
    loop {
        match timeout(IDLE, body.frame()).await {
            Ok(None) => return true,
            Ok(Some(Ok(_))) => {}
            _ => return false,
        }
    }
}

async fn reject(
    body: Body,
    headers: &HeaderMap,
    code: StatusCode,
    extra: &[(&str, &str)],
) -> Response {
    let response = with_headers(reply(code), extra);
    if drain(body, headers).await {
        response
    } else {
        closing(response)
    }
}

fn int_header(headers: &HeaderMap, name: impl axum::http::header::AsHeaderName) -> Option<i64> {
    headers.get(name)?.to_str().ok()?.trim().parse().ok()
}

fn reply(code: StatusCode) -> Response {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = code;
    response
}

fn json(value: &serde_json::Value) -> Response {
    let mut response = Response::new(Body::from(value.to_string()));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

fn with_headers(mut response: Response, headers: &[(&str, &str)]) -> Response {
    for (name, value) in headers {
        if let (Ok(name), Ok(value)) = (HeaderName::try_from(*name), HeaderValue::try_from(*value))
        {
            response.headers_mut().insert(name, value);
        }
    }
    response
}

fn closing(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
    response
}

async fn size_of(path: &Path) -> u64 {
    tokio::fs::metadata(path)
        .await
        .map(|m| m.len())
        .unwrap_or(0)
}

async fn is_file(path: &Path) -> bool {
    tokio::fs::metadata(path).await.is_ok_and(|m| m.is_file())
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, Box<dyn std::error::Error + Send + Sync>> + Send + 'static,
) -> Result<T, ()> {
    match tokio::task::spawn_blocking(f).await {
        Ok(Ok(value)) => Ok(value),
        _ => Err(()),
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}
