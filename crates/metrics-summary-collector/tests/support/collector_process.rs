use std::{
    path::PathBuf,
    process::{Child, Command, Stdio},
};
use uuid::Uuid;

pub const TOKEN: &str = "local-integration-test-token";

pub struct Process {
    pub child: Child,
    config: PathBuf,
}

impl Process {
    pub fn launch(config: &str, token: Option<&str>, password: Option<&str>) -> Self {
        let path = std::env::temp_dir().join(format!("metrics-collector-{}.toml", Uuid::new_v4()));
        std::fs::write(&path, config).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_metrics-summary-collector"));
        command
            .arg("--config")
            .arg(&path)
            .env_remove("METRICS_COLLECTOR_TOKEN")
            .env_remove("CLICKHOUSE_PASSWORD")
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if let Some(token) = token {
            command.env("METRICS_COLLECTOR_TOKEN", token);
        }
        if let Some(password) = password {
            command.env("CLICKHOUSE_PASSWORD", password);
        }
        Self {
            child: command.spawn().unwrap(),
            config: path,
        }
    }

    pub fn terminate(&self) {
        assert!(Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .unwrap()
            .success());
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.config);
    }
}
