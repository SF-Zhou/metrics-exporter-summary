use std::{
    path::PathBuf,
    process::{Command, Output},
};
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

fn check_config(config: &str, expected_error: Option<&str>) {
    let file = ConfigFile::new(config);
    let Output {
        status,
        stdout,
        stderr,
    } = file.command().arg("--check-config").output().unwrap();
    let stderr = String::from_utf8(stderr).unwrap();
    if let Some(expected) = expected_error {
        assert!(
            !status.success(),
            "unsupported configuration was accepted: {config}"
        );
        assert!(stderr.contains(expected), "unexpected error: {stderr}");
    } else {
        assert!(
            status.success(),
            "configuration rejected ({config}): {stderr}"
        );
        assert!(String::from_utf8(stdout)
            .unwrap()
            .contains("configuration valid"));
    }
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
    let config = format!("listen = \"{address}\"\nnetwork_threads = 1");
    let mut process = Process::launch(&config, None);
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
