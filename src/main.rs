use std::env;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use dashcam_clip_server::{Config, MIN_TOKEN_CHARS, serve};

fn main() -> ExitCode {
    let port = match env::var("DASHCAM_PORT").map_or(Ok(8080), |p| p.parse::<u16>()) {
        Ok(port) => port,
        Err(_) => return fail("DASHCAM_PORT must be a port number"),
    };
    if env::args().nth(1).as_deref() == Some("healthcheck") {
        return healthcheck(port);
    }
    let token = env::var("DASHCAM_TOKEN").unwrap_or_default();
    if token.chars().count() < MIN_TOKEN_CHARS {
        return fail(&format!(
            "DASHCAM_TOKEN must be set to at least {MIN_TOKEN_CHARS} characters"
        ));
    }
    let data = PathBuf::from(env::var("DASHCAM_DATA").unwrap_or_else(|_| "/data".into()));
    let quota_gb = match env::var("DASHCAM_LOOP_QUOTA_GB").map_or(Ok(0.0), |q| q.parse::<f64>()) {
        Ok(gb) => gb,
        Err(_) => return fail("DASHCAM_LOOP_QUOTA_GB must be a number"),
    };
    // Negative means no limit, like 0.
    let quota = (quota_gb * (1u64 << 30) as f64) as u64;

    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(e) => return fail(&format!("cannot start: {e}")),
    };
    let result = runtime.block_on(async {
        let listener =
            tokio::net::TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], port))).await?;
        let bound = listener.local_addr()?.port();
        let shown = if quota == 0 {
            "none".to_owned()
        } else {
            quota.to_string()
        };
        println!(
            "dashcam server on :{bound}, data in {}, loop quota {shown}",
            data.display()
        );
        serve(
            listener,
            Config {
                data,
                token,
                loop_quota_bytes: quota,
            },
            stop_signal(),
        )
        .await
    });
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => fail(&e.to_string()),
    }
}

/// `dashcam-server healthcheck`: exit 0 when /healthz answers 200. The image has no shell or curl.
fn healthcheck(port: u16) -> ExitCode {
    let ok = (|| -> std::io::Result<bool> {
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(3))?;
        stream.set_read_timeout(Some(Duration::from_secs(3)))?;
        stream
            .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
        let mut reply = String::new();
        stream.read_to_string(&mut reply)?;
        Ok(reply.starts_with("HTTP/1.1 200"))
    })();
    if ok.unwrap_or(false) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Resolves on SIGTERM (docker stop) or Ctrl-C.
async fn stop_signal() {
    #[cfg(unix)]
    {
        let mut term =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(term) => term,
                Err(_) => return std::future::pending().await,
            };
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn fail(message: &str) -> ExitCode {
    eprintln!("{message}");
    ExitCode::FAILURE
}
