use std::{path::PathBuf, process::Command};
use uuid::Uuid;
#[cfg(unix)]
#[path = "support/collector_process.rs"]
mod collector_process;

struct ConfigFile(PathBuf);
impl ConfigFile {
    fn new(config: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("metrics-collector-config-{}.toml", Uuid::new_v4()));
        std::fs::write(&path, config).unwrap();
        Self(path)
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_metrics-summary-collector"));
        command
            .arg("--config")
            .arg(&self.0)
            .env_remove("CLICKHOUSE_PASSWORD")
            .env_remove("METRICS_COLLECTOR_TOKEN");
        command
    }
}
impl Drop for ConfigFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn run_check(command: &mut Command, success: bool) -> String {
    let output = command
        .env("RUST_LOG", "info")
        .arg("--check-config")
        .output()
        .unwrap();
    let log = String::from_utf8([output.stdout, output.stderr].concat()).unwrap();
    assert_eq!(output.status.success(), success, "{log}");
    if success {
        assert!(log.contains("configuration valid"), "{log}");
    }
    log
}

fn check_config(config: &str, expected_error: Option<&str>) {
    let log = run_check(
        &mut ConfigFile::new(config).command(),
        expected_error.is_none(),
    );
    if let Some(expected) = expected_error {
        assert!(log.contains(expected), "unexpected error: {log}");
    }
}

#[test]
fn toml_credentials_are_validated_and_overridden_independently() {
    let file = ConfigFile::new(
        r#"
        listen = "127.0.0.1:9091"
        bearer_token = "file-token"
        [clickhouse]
        username = "writer"
        password = "file-password"
    "#,
    );
    let log = run_check(&mut file.command(), true);
    assert!(!log.contains("file-token") && !log.contains("file-password"));
    let log = run_check(file.command().env("METRICS_COLLECTOR_TOKEN", ""), false);
    assert!(log.contains("invalid bearer token"));
    assert!(!log.contains("CLICKHOUSE_PASSWORD"));
    let log = run_check(
        file.command().env("CLICKHOUSE_PASSWORD", "bad\npassword"),
        false,
    );
    assert!(log.contains("invalid HTTP credentials"));
    assert!(!log.contains("METRICS_COLLECTOR_TOKEN"));
    check_config(
        "listen = '127.0.0.1:9091'\n[clickhouse]\npassword = 'file-password'",
        Some("password requires username"),
    );
}

#[test]
fn overrides_are_logged_without_exposing_either_credential_source() {
    let file = ConfigFile::new(
        r#"
        listen = "127.0.0.1:9091"
        bearer_token = "invalid file-token"
        [clickhouse]
        username = "writer"
        password = "file-password\n"
    "#,
    );
    let log = run_check(
        file.command()
            .env("METRICS_COLLECTOR_TOKEN", "env-token")
            .env("CLICKHOUSE_PASSWORD", "env-password"),
        true,
    );
    for key in [
        "METRICS_COLLECTOR_TOKEN",
        "bearer_token",
        "CLICKHOUSE_PASSWORD",
        "clickhouse.password",
    ] {
        assert!(log.contains(key), "{log}");
    }
    assert_eq!(log.matches("overrides TOML credential").count(), 2);
    for secret in ["file-token", "file-password", "env-token", "env-password"] {
        assert!(!log.contains(secret));
    }
}

#[test]
fn toml_errors_do_not_echo_credentials() {
    for invalid in [
        "unknown = 1",
        "password = 'unterminated",
        "async_insert = 'wrong-type'",
    ] {
        let config = format!(
            "listen = '127.0.0.1:9091'\nbearer_token = 'file-token'\n[clickhouse]\n{invalid}"
        );
        let log = run_check(&mut ConfigFile::new(&config).command(), false);
        assert!(log.contains("line 4"), "{log}");
        for secret in ["file-token", "unterminated", "wrong-type"] {
            assert!(!log.contains(secret));
        }
    }
}

#[cfg(unix)]
#[test]
fn non_unicode_environment_credentials_do_not_fall_back_to_toml() {
    use std::os::unix::ffi::OsStrExt;
    let file = ConfigFile::new("listen = '127.0.0.1:9091'\nbearer_token = 'file-token'");
    let invalid = std::ffi::OsStr::from_bytes(b"env-secret\xff");
    let log = run_check(
        file.command().env("METRICS_COLLECTOR_TOKEN", invalid),
        false,
    );
    assert!(log.contains("METRICS_COLLECTOR_TOKEN must be valid UTF-8"));
    assert!(!log.contains("env-secret"));
}

#[test]
fn listener_accepts_ipv4_and_ipv6_in_every_build() {
    for address in [
        "127.0.0.1:9091",
        "0.0.0.0:9091",
        "10.20.30.40:9091",
        "[::]:9091",
        "[fd00::1]:9091",
    ] {
        check_config(&format!("listen = \"{address}\""), None);
    }
}

#[test]
fn async_insert_wait_requires_a_boolean_and_defaults_to_true() {
    let base = "listen = '127.0.0.1:9091'\n[clickhouse]\nasync_insert = true";
    let text = format!("{base}\nwait_for_async_insert = false");
    let log = run_check(&mut ConfigFile::new(&text).command(), true);
    assert!(log.contains("wait_for_async_insert = false disables ClickHouseConfirmed"));
    check_config(
        &format!("{text}\n[collector]\nallow_enqueued = false"),
        Some("allow_enqueued"),
    );
    for setting in ["", "wait_for_async_insert = true"] {
        check_config(
            &format!("{base}\n{setting}\n[collector]\nallow_enqueued = false"),
            None,
        );
    }
    check_config(
        "listen = '127.0.0.1:9091'\n[clickhouse]\nasync_insert = false\nwait_for_async_insert = false\n[collector]\nallow_enqueued = false",
        None,
    );
    for invalid in ["0", "1", "'true'", "'false'"] {
        check_config(
            &format!("{base}\nwait_for_async_insert = {invalid}"),
            Some("invalid TOML"),
        );
    }
}

#[test]
fn async_insert_timeouts_must_be_positive_when_supplied() {
    let config = "listen = '127.0.0.1:9091'\n[clickhouse]\nasync_insert = true";
    for key in [
        "async_insert_busy_timeout_ms",
        "wait_for_async_insert_timeout",
    ] {
        check_config(&format!("{config}\n{key} = 1"), None);
        check_config(&format!("{config}\n{key} = 0"), Some(key));
    }
}

#[test]
fn network_threads_range_is_validated_before_startup() {
    let config = "listen = \"127.0.0.1:9091\"";
    for valid in [1, 64] {
        check_config(&format!("{config}\nnetwork_threads = {valid}"), None);
    }
    for invalid in [0, 65] {
        check_config(
            &format!("{config}\nnetwork_threads = {invalid}"),
            Some("network_threads"),
        );
    }
}

#[test]
fn legacy_listener_keys_are_rejected() {
    for field in ["http_listen", "tcp_listen"] {
        check_config(
            &format!("listen = \"127.0.0.1:9091\"\n{field} = \"127.0.0.1:9092\""),
            Some(&format!("unknown field `{field}`")),
        );
    }
}

#[cfg(feature = "self-metrics")]
#[test]
fn self_metrics_interval_is_validated_without_connecting() {
    let config = "listen = \"127.0.0.1:9091\"\n[self_metrics]\nenabled = true";
    check_config(config, None);
    check_config(
        &format!("{config}\ninstance = \"\""),
        Some("source.instance"),
    );
    for valid in [1_000, 86_400_000] {
        check_config(&format!("{config}\ninterval_ms = {valid}"), None);
    }
    for invalid in [0, 1, 999, 86_400_001] {
        check_config(
            &format!("{config}\ninterval_ms = {invalid}"),
            Some("interval_ms"),
        );
    }
}

#[cfg(not(feature = "self-metrics"))]
#[test]
fn enabling_self_metrics_requires_the_feature() {
    check_config(
        "listen = \"127.0.0.1:9092\"\n[self_metrics]\nenabled = true",
        Some("rebuild with feature self-metrics"),
    );
}

#[test]
fn missing_listener_is_rejected() {
    check_config("", Some("missing field `listen`"));
}

#[cfg(unix)]
#[test]
fn configured_port_serves_native_tcp_and_http() {
    use collector_process::{Process, TOKEN};
    use std::{
        io::{Read, Write},
        net::{TcpListener, TcpStream},
        thread,
        time::{Duration, Instant},
    };

    let address = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let config = format!("listen = '{address}'\nnetwork_threads = 1\nbearer_token = '{TOKEN}'");
    let mut process = Process::launch(&config, None, None);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut handshake = metrics_summary_protocol::TCP_MAGIC.to_vec();
    handshake.extend_from_slice(&(TOKEN.len() as u16).to_be_bytes());
    handshake.extend_from_slice(TOKEN.as_bytes());
    let socket = loop {
        let connected = (|| -> std::io::Result<TcpStream> {
            let mut socket = TcpStream::connect_timeout(&address, Duration::from_millis(100))?;
            socket.set_read_timeout(Some(Duration::from_millis(100)))?;
            socket.set_write_timeout(Some(Duration::from_millis(100)))?;
            socket.write_all(&handshake)?;
            let mut hello = [0; 4];
            socket.read_exact(&mut hello)?;
            assert_eq!(&hello, metrics_summary_protocol::TCP_MAGIC);
            Ok(socket)
        })();
        match connected {
            Ok(socket) => break socket,
            Err(error) => assert!(
                Instant::now() < deadline,
                "TCP listener did not become ready: {error}"
            ),
        }
        assert!(
            process.child.try_wait().unwrap().is_none(),
            "service exited"
        );
        thread::sleep(Duration::from_millis(10));
    };
    // Keep the authenticated connection open while probing the same port.
    let response = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap()
        .get(format!("http://{address}/healthz"))
        .send();
    assert_eq!(response.unwrap().status(), 200);
    drop(socket);
    process.terminate();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = process.child.try_wait().unwrap() {
            assert!(status.success(), "service shutdown failed: {status}");
            break;
        }
        assert!(Instant::now() < deadline, "service did not shut down");
        thread::sleep(Duration::from_millis(10));
    }
}
