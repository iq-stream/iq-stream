use std::collections::HashMap;
use std::io::ErrorKind;
use std::time::Duration;

use iq_stream::{Config, Server};
use tokio::signal::unix::{SignalKind, signal};
use tracing::Level;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::{fmt, prelude::*};

fn main() {
    // A variable already set in the environment wins over `.env`.
    let mut env = dotenv().unwrap_or_else(|error| exit(&error));
    env.extend(variables().unwrap_or_else(|error| exit(&error)));
    let config = Config::from_env(&env).unwrap_or_else(|error| exit(&error));
    // One JSON line per event. LOG_LEVEL applies to the server's own events; libraries only
    // report warnings, so `debug` stays readable.
    let filter = Targets::new()
        .with_default(Level::WARN)
        .with_target("iq_stream", config.log_level);
    tracing_subscriber::registry()
        .with(fmt::layer().json().flatten_event(true).with_target(false))
        .with(filter)
        .init();
    raise_open_files_limit();
    let mut runtime = match config.workers {
        1 => tokio::runtime::Builder::new_current_thread(),
        n => {
            let mut builder = tokio::runtime::Builder::new_multi_thread();
            builder.worker_threads(n);
            builder
        }
    };
    let runtime = runtime
        .enable_all()
        .build()
        .unwrap_or_else(|error| exit(&error.to_string()));
    runtime.block_on(async {
        // SIGHUP has certificate files checked at once. Without them, it must not stop the server
        // as it stops a process that does not listen for it.
        let _hangup = signal(SignalKind::hangup()).unwrap_or_else(|error| exit(&error.to_string()));
        let server = Server::start(config)
            .await
            .unwrap_or_else(|error| exit(&error));
        let mut terminate =
            signal(SignalKind::terminate()).unwrap_or_else(|error| exit(&error.to_string()));
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
        server.shutdown().await;
        // Lets the last terminal events reach their subscribers.
        tokio::time::sleep(Duration::from_millis(500)).await;
    });
}

/// The variables of the environment. One that is not UTF-8 stops startup, named but not shown,
/// as it may be a secret.
fn variables() -> Result<HashMap<String, String>, String> {
    std::env::vars_os()
        .map(|(name, value)| {
            let name = name.to_string_lossy().into_owned();
            match value.into_string() {
                Ok(value) => Ok((name, value)),
                Err(_) => Err(format!(
                    "{name} is not UTF-8, which every variable of the environment must be"
                )),
            }
        })
        .collect()
}

/// The variables of `.env` in the working directory, when there is one.
fn dotenv() -> Result<HashMap<String, String>, String> {
    let mut text = match std::fs::read_to_string(".env") {
        Ok(text) => text,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(error) => return Err(format!(".env: {error}")),
    };
    // dotenvy refuses a last line that ends in a space unless a newline follows it.
    text.push('\n');
    let text = text.strip_prefix('\u{feff}').unwrap_or(&text);
    let entries = dotenvy::from_read_iter(text.as_bytes());
    let entries = entries.map(|entry| {
        entry.map_err(|error| match error {
            // Not the line itself: .env holds secrets, and this goes to the logs.
            dotenvy::Error::LineParse(..) => {
                ".env: a line cannot be parsed: check its quotes, backslashes and spaces".to_owned()
            }
            error => format!(".env: {error}"),
        })
    });
    entries.collect()
}

/// Every connection takes a file descriptor: the default soft limit, often 1,024, would cap the
/// server at about that many subscribers.
fn raise_open_files_limit() {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit and setrlimit only read and write the struct they are given.
    unsafe {
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) == 0 && limit.rlim_cur < limit.rlim_max
        {
            limit.rlim_cur = limit.rlim_max;
            libc::setrlimit(libc::RLIMIT_NOFILE, &limit);
        }
    }
}

fn exit(error: &str) -> ! {
    eprintln!("{error}");
    std::process::exit(1)
}
