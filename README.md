# Dash cam clip server

A small server that receives dash cam clips over HTTP and keeps them on disk. It is the
upload target for the [WK2 dash cam](https://github.com/chrisuthe/wk2DashCam) app, and
any client that speaks the protocol below can use it.

One static Rust binary in a 4 MB `scratch` image. The container runs as uid 1000 and checks
its own health with `dashcam-server healthcheck`, since the image has no shell or curl.

## Run it

```sh
mkdir clips                                 # must be writable by uid 1000
DASHCAM_TOKEN=$(openssl rand -hex 24) docker compose up -d --build
```

The container speaks plain HTTP on port 8080. Put a reverse proxy in front of it and let
the proxy carry TLS; in Nginx Proxy Manager a proxy host to `<host>:8080` is enough.
Uploads arrive in 4 MB chunks, so the proxy's body-size limit does not need raising.

Every request except `/healthz` needs `Authorization: Bearer <token>`. The token travels
with each chunk, so use the `https://` address anywhere outside the LAN.

| Variable | Default | Meaning |
|---|---|---|
| `DASHCAM_TOKEN` | none, required | Shared secret, at least 16 characters. The server refuses to start without it. |
| `DASHCAM_DATA` | `/data` | Where clips are kept. |
| `DASHCAM_PORT` | `8080` | Listening port. |
| `DASHCAM_LOOP_QUOTA_GB` | `0` (no limit) | Past this size the oldest unlocked clips are deleted. Applied to `loop/` and to `TeslaCam/RecentClips/` separately. |

In the dash cam app, set **Server URL** and **Upload token** in the settings and pick
what to upload under **Upload to server**.

## What ends up on disk

The server stores one of two layouts, whichever the client uploads.

Plain layout:

```
clips/loop/REAR_20261207_153700.mp4       # pruned by the quota, oldest first
clips/locked/REAR_20261207_153900.mp4     # never deleted
```

TeslaCam layout, mirroring the head unit, so a TeslaCam viewer
([teslacam-browser](https://github.com/BobStrogg/teslacam-browser),
[Sentry Studio](https://github.com/Sentry-Six/Sentry-Six),
[tesla_dashcam](https://github.com/ehendrix23/tesla_dashcam)) can be pointed at
`clips/TeslaCam` read-only:

```
clips/TeslaCam/RecentClips/2026-12-07/2026-12-07_15-37-00-front.mp4    # pruned as whole segments
clips/TeslaCam/SavedClips/2026-12-07_15-41-12/{event.json, ...-front.mp4, ...}   # never deleted
```

A clip appears in these folders only once it is complete. Chunks received so far wait in
`clips/.partial/`, so a viewer never lists a half-uploaded file.

## Protocol

| Request | Purpose |
|---|---|
| `GET /healthz` | Liveness, no token. |
| `HEAD <clip>` | `200` with `Upload-Length` when the clip is complete, otherwise `404`. `Upload-Offset` says how many bytes are held. |
| `PUT <clip>` | One chunk, with `Upload-Offset` and `Upload-Length` (the clip's full size) headers. `204` while incomplete, `201` on the last chunk, `409` with `Upload-Offset` when the offset is not what the server holds. Offset `0` starts the clip over. |
| `GET /clips` | JSON list of the plain layout. |
| `GET /files` | JSON list of the TeslaCam tree. |
| `POST /promote/<name>` | Plain layout: move an uploaded loop clip to `locked/`. |
| `POST /promote` | TeslaCam layout: `{"event": "<stamp>", "files": ["<name>", ...]}` moves those recent clips into the event folder. Replies `{"missing": [...]}` with the names the server did not hold. |

`<clip>` is one of:

```
/clips/loop/<name>.mp4
/clips/locked/<name>.mp4
/files/TeslaCam/RecentClips/<YYYY-MM-DD>/<stamp>-<camera>.mp4
/files/TeslaCam/SavedClips/<stamp>/<stamp>-<camera>.mp4
/files/TeslaCam/SavedClips/<stamp>/event.json
/files/TeslaCam/SavedClips/<stamp>/thumb.png
```

where `<stamp>` is `YYYY-MM-DD_HH-MM-SS` and `<camera>` is one of `front`, `back`,
`left_repeater`, `right_repeater`, `left_pillar`, `right_pillar`. Any other path is
refused with `404`.

## Build and test

```sh
cargo test                  # the protocol, over real HTTP on a random port
cargo build --release       # target/release/dashcam-server
```

Without a Rust toolchain, `docker build .` compiles it in the builder stage.

## License

[MIT](LICENSE)
