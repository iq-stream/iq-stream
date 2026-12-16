//! The binary reads `.env` from its working directory, under the variables already set, runs the
//! worker threads `WORKERS` asks for, and shuts down on SIGTERM or SIGINT, never on SIGHUP.

mod common;

use std::ffi::OsStr;
use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpListener};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use common::{health_credentials, send, subscribe};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::sleep;

const SECRET: &str = "file-app-secret-0123456789abcdef0123";

#[tokio::test]
async fn dotenv_in_the_working_directory_is_read_and_variables_already_set_win() {
    // The file names its own app, and a port the environment overrides: were the file to win,
    // the server could not listen on port 1.
    let dotenv = format!("# the app\nAPP_KEY=file-app\nAPP_SECRET='{SECRET}'\nPORT=1\n");
    let dir = WorkingDirectory::new("read", Some(&dotenv));
    let port = free_port().to_string();
    let settings = [("HOST", "127.0.0.1"), ("PORT", port.as_str())];
    let server = Running(iq_stream(&dir.0, &settings).spawn().unwrap());
    let addr = listening(&server, port.parse().unwrap()).await;
    let credentials = health_credentials("file-app", SECRET);
    let request =
        format!("GET /healthz HTTP/1.1\r\nHost: x\r\n{credentials}Connection: close\r\n\r\n");
    let answer = send(addr, request).await;
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert!(answer.contains(r#""app":"file-app""#), "{answer}");
}

#[test]
fn without_dotenv_the_environment_alone_configures_the_server() {
    let dir = WorkingDirectory::new("absent", None);
    let message = "no app credentials: set APP_KEY and APP_SECRET, or APPS_REPOSITORY\n";
    assert_eq!(startup_error(&dir.0), message);
}

#[test]
fn a_dotenv_that_cannot_be_parsed_stops_startup_without_quoting_the_line() {
    let dotenv = "APP_KEY=demo-app\nAPP_SECRET=not quoted but with spaces 0123456789\n";
    let dir = WorkingDirectory::new("unparsed", Some(dotenv));
    let message = ".env: a line cannot be parsed: check its quotes, backslashes and spaces\n";
    assert_eq!(startup_error(&dir.0), message);
}

#[test]
fn a_variable_that_is_not_utf8_stops_startup_named_but_not_shown() {
    let dir = WorkingDirectory::new("not-utf8", None);
    let latin1 = OsStr::from_bytes(b"latin-1-secret-0123456789abcdef-caf\xe9");
    let output = iq_stream(&dir.0, &[("APP_KEY", "demo-app")])
        .env("APP_SECRET", latin1)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8(output.stderr).unwrap(),
        "APP_SECRET is not UTF-8, which every variable of the environment must be\n"
    );
}

#[test]
fn a_last_line_may_end_in_a_space_without_a_newline() {
    let dir = WorkingDirectory::new("unterminated", Some("APP_KEY=file-app\nAPP_SECRET=short "));
    assert_eq!(
        startup_error(&dir.0),
        "APP_SECRET must be at least 32 bytes\n"
    );
}

#[test]
fn a_dotenv_that_cannot_be_read_stops_startup() {
    let dir = WorkingDirectory::new("unread", None);
    std::fs::create_dir(dir.0.join(".env")).unwrap();
    let error = startup_error(&dir.0);
    assert!(error.starts_with(".env: "), "{error}");
}

#[test]
fn the_example_file_loads_and_its_placeholder_secret_stops_the_server() {
    let example = include_str!("../.env.example");
    let dir = WorkingDirectory::new("example", Some(example));
    assert_eq!(
        startup_error(&dir.0),
        "APP_SECRET must be at least 32 bytes\n"
    );
    // Each commented example, uncommented, means exactly what it shows.
    let variable = |name: &str| {
        name.bytes()
            .all(|b| matches!(b, b'A'..=b'Z' | b'0'..=b'9' | b'_'))
    };
    let examples: Vec<(&str, &str)> = example
        .lines()
        .filter_map(|line| line.strip_prefix("# ")?.split_once('='))
        .filter(|(name, _)| variable(name))
        .collect();
    let query = "'SELECT app_secret, app_key FROM iq_apps WHERE app_key = $1'";
    assert!(examples.contains(&("APPS_DATABASE_QUERY", query)));
    for (name, value) in examples {
        let line = format!("{name}={value}");
        let parsed: Result<Vec<_>, _> = dotenvy::from_read_iter(line.as_bytes()).collect();
        let meant = (name.to_owned(), value.trim_matches('\'').to_owned());
        assert_eq!(parsed.unwrap(), [meant], "{line}");
    }
}

#[test]
fn the_server_runs_every_worker_thread_it_is_asked_for() {
    let (listening, next) = startup_log("16");
    assert_eq!(listening["workers"], 16);
    assert_eq!(next, None);
}

#[tokio::test]
async fn only_sigterm_or_sigint_stops_it_failing_what_runs_after_the_grace_period_with_code_0() {
    let dir = WorkingDirectory::new("signals", None);
    for signal in [libc::SIGTERM, libc::SIGINT] {
        let port = free_port().to_string();
        let settings = [
            ("APP_KEY", "demo-app"),
            ("APP_SECRET", common::SECRET),
            ("HOST", "127.0.0.1"),
            ("PORT", port.as_str()),
            ("SHUTDOWN_GRACE_MS", "300"),
            // A machine busy with the other tests must not make the server refuse the stream.
            ("MAX_LOOP_LAG_MS", "60000"),
        ];
        let mut server = Running(iq_stream(&dir.0, &settings).spawn().unwrap());
        let addr = listening(&server, port.parse().unwrap()).await;
        let mut subscriber = TcpStream::connect(addr).await.unwrap();
        let subscription = subscribe("signal-stream-0001", None);
        subscriber.write_all(subscription.as_bytes()).await.unwrap();
        let mut head = [0; 12];
        subscriber.read_exact(&mut head).await.unwrap();
        assert_eq!(&head, b"HTTP/1.1 200");
        // SAFETY: kill only sends a signal.
        unsafe { libc::kill(server.0.id() as i32, libc::SIGHUP) };
        sleep(Duration::from_millis(200)).await;
        assert!(server.0.try_wait().unwrap().is_none(), "SIGHUP stopped it");
        // SAFETY: kill only sends a signal.
        unsafe { libc::kill(server.0.id() as i32, signal) };
        let mut events = String::new();
        subscriber.read_to_string(&mut events).await.unwrap();
        let fail = "event: iq:fail\ndata: {\"reason\":\"server_shutdown\",\"lastEventId\":0}\n\n";
        assert!(events.contains(fail), "{signal}: {events}");
        assert_eq!(server.0.wait().unwrap().code(), Some(0), "{signal}");
    }
}

/// What the server started with `WORKERS` set to `workers` logs, without timestamps: the line that
/// says it listens, and the next one if it comes within a second.
fn startup_log(workers: &str) -> (Value, Option<Value>) {
    let dir = WorkingDirectory::new(&format!("workers-{workers}"), None);
    let port = free_port().to_string();
    let settings = [
        ("APP_KEY", "file-app"),
        ("APP_SECRET", SECRET),
        ("HOST", "127.0.0.1"),
        ("PORT", port.as_str()),
        ("WORKERS", workers),
    ];
    let mut command = iq_stream(&dir.0, &settings);
    let mut server = Running(command.stdout(Stdio::piped()).spawn().unwrap());
    let stdout = BufReader::new(server.0.stdout.take().unwrap());
    let (sender, lines) = mpsc::channel();
    std::thread::spawn(move || {
        let mut lines = stdout.lines().map_while(Result::ok);
        lines.try_for_each(|line| sender.send(line))
    });
    let next = |wait| {
        let line = lines.recv_timeout(wait).ok()?;
        let mut entry: Value = serde_json::from_str(&line).unwrap();
        entry.as_object_mut()?.remove("timestamp");
        Some(entry)
    };
    let listening = next(Duration::from_secs(10)).expect("the server never listened");
    assert_eq!(listening["message"], "listening");
    (listening, next(Duration::from_secs(1)))
}

/// An empty working directory, holding `dotenv` as its `.env` when given; removed when dropped.
struct WorkingDirectory(PathBuf);

impl WorkingDirectory {
    fn new(test: &str, dotenv: Option<&str>) -> Self {
        let dir = std::env::temp_dir().join(format!("iq-dotenv-{}-{test}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        if let Some(dotenv) = dotenv {
            std::fs::write(dir.join(".env"), dotenv).unwrap();
        }
        Self(dir)
    }
}

impl Drop for WorkingDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A server process, stopped when dropped.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The server binary in `dir`, with `settings` as its whole environment.
fn iq_stream(dir: &Path, settings: &[(&str, &str)]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_iq-stream"));
    command
        .current_dir(dir)
        .env_clear()
        .envs(settings.iter().copied());
    command.stdout(Stdio::null()).stderr(Stdio::piped());
    command
}

/// What the server in `dir` says as it fails to start.
fn startup_error(dir: &Path) -> String {
    let output = iq_stream(dir, &[]).output().unwrap();
    assert_eq!(output.status.code(), Some(1));
    String::from_utf8(output.stderr).unwrap()
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

/// The server's address once it accepts connections.
async fn listening(server: &Running, port: u16) -> SocketAddr {
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    for _ in 0..100 {
        if TcpStream::connect(addr).await.is_ok() {
            return addr;
        }
        sleep(Duration::from_millis(50)).await;
    }
    panic!("the server never listened: {:?}", server.0.id());
}
