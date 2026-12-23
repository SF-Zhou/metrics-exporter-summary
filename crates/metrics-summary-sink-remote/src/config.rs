use crate::{AckPolicy, ProtocolLimits, RemoteSink};
use metrics_summary_core::{BuiltSink, SinkFactory, ValidationLimits};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{io::Read, net::SocketAddr, path::PathBuf, time::Duration};

#[derive(Clone, Debug)]
/// Transport and destination for a remote collector.
///
/// Parse a full HTTP(S) URL or `tcp://IP:port` with [`str::parse`].
pub enum Endpoint {
    /// Full HTTP or HTTPS ingestion URL, such as `http://collector.example.com:9091/v1/batches`.
    Http(
        /// Full ingestion URL with no credentials, query string, or fragment.
        String,
    ),
    /// Direct TCP collector endpoint or endpoint of an optional TLS tunnel.
    Tcp(
        /// IPv4 or IPv6 socket address.
        SocketAddr,
    ),
}

impl Serialize for Endpoint {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Http(url) => serializer.serialize_str(url),
            Self::Tcp(addr) => serializer.collect_str(&format_args!("tcp://{addr}")),
        }
    }
}

impl<'de> Deserialize<'de> for Endpoint {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

impl std::str::FromStr for Endpoint {
    type Err = ConfigError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if let Some(address) = value.strip_prefix("tcp://") {
            return address.parse().map(Self::Tcp).map_err(|_| {
                ConfigError("TCP collector endpoint requires a numeric IP and port".into())
            });
        }
        let endpoint = Self::Http(value.into());
        endpoint.validated_url()?;
        Ok(endpoint)
    }
}

impl Endpoint {
    fn validated_url(&self) -> Result<Option<url::Url>, ConfigError> {
        if let Self::Http(endpoint) = self {
            let url = url::Url::parse(endpoint).map_err(|e| ConfigError(e.to_string()))?;
            if !matches!(url.scheme(), "http" | "https") || url.host().is_none() {
                return Err(ConfigError(
                    "HTTP or HTTPS endpoint with a host is required".into(),
                ));
            }
            if !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
            {
                return Err(ConfigError(
                    "endpoint must not contain credentials, query, or fragment".into(),
                ));
            }
            Ok(Some(url))
        } else {
            Ok(None)
        }
    }
}

/// Remote transport configuration, validated by [`RemoteSink::new`].
///
/// Use [`RemoteConfig::new`] or deserialize a configuration with a required
/// `endpoint` and optional transport settings. `Debug` redacts the endpoint
/// and token. Serialized output includes both and must be kept private.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteConfig {
    /// Transport destination; HTTP requires the full ingestion path.
    pub endpoint: Endpoint,
    /// Required completion boundary. Defaults to [`AckPolicy::Enqueued`].
    /// Serde accepts `"enqueued"` or `"clickhouse_confirmed"`.
    #[serde(default = "enqueued", with = "Policy")]
    pub ack_policy: AckPolicy,
    /// Optional shared token, containing 1..=4096 visible ASCII bytes when set.
    /// Production collectors require a token; the library also permits unauthenticated tests.
    pub bearer_token: Option<String>,
    /// PEM file with additional trust roots for HTTPS. Relative paths are
    /// resolved from the working directory when [`RemoteSink::new`] runs.
    pub ca_file: Option<PathBuf>,
    /// Programmatic alternative to [`Self::ca_file`]. Serde skips these bytes.
    /// A configured bundle must contain 1..=1,048,576 bytes and 1..=32 certificates.
    #[serde(skip)]
    pub tls_ca_pem: Option<Vec<u8>>,
    /// Connection establishment timeout. Defaults to 3 seconds; must be positive and at most one hour.
    #[serde(default = "connect_timeout", with = "humantime_serde")]
    pub connect_timeout: Duration,
    /// Maximum duration of one write attempt, further capped by the caller's deadline.
    /// Defaults to 10 seconds; must be positive and at most one hour.
    #[serde(default = "request_timeout", with = "humantime_serde")]
    pub request_timeout: Duration,
    /// Encoded message and model validation budgets; uses [`ProtocolLimits::default`].
    /// The encoded byte limit must be positive and fit in `u32`.
    /// Serde exposes only `max_encoded_bytes`. [`SinkFactory::build`] sets the
    /// validation limits from the recorder. Direct callers can set them here.
    #[serde(default, rename = "max_encoded_bytes", with = "encoded_limit")]
    pub limits: ProtocolLimits,
}
impl std::fmt::Debug for RemoteConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteConfig")
            .field("endpoint", &"[configured]")
            .field("ack_policy", &self.ack_policy)
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("request_timeout", &self.request_timeout)
            .finish_non_exhaustive()
    }
}
impl RemoteConfig {
    /// Configure an endpoint with Enqueued acknowledgment, default protocol
    /// limits, 3-second connect and 10-second request timeouts, and no token.
    /// The endpoint selects HTTP, HTTPS, or TCP. Validation happens in [`RemoteSink::new`].
    pub fn new(endpoint: Endpoint) -> Self {
        Self {
            endpoint,
            ack_policy: enqueued(),
            bearer_token: None,
            ca_file: None,
            tls_ca_pem: None,
            connect_timeout: connect_timeout(),
            request_timeout: request_timeout(),
            limits: ProtocolLimits::default(),
        }
    }

    pub(crate) fn prepare(mut self) -> Result<Self, ConfigError> {
        const MAX_CA_BYTES: usize = 1024 * 1024;
        self.limits
            .validation
            .validate()
            .map_err(|error| ConfigError(error.to_string()))?;
        if self.connect_timeout.is_zero()
            || self.request_timeout.is_zero()
            || self.connect_timeout > Duration::from_secs(3600)
            || self.request_timeout > Duration::from_secs(3600)
            || self.limits.max_encoded_bytes == 0
            || self.limits.max_encoded_bytes > u32::MAX as usize
        {
            return Err(ConfigError(
                "timeouts must be positive and at most one hour; encoded limits must be positive and fit u32".into(),
            ));
        }
        if self.bearer_token.as_ref().is_some_and(|v| {
            v.is_empty() || v.len() > 4096 || !v.bytes().all(|b| b.is_ascii_graphic())
        }) {
            return Err(ConfigError("invalid bearer token".into()));
        }
        let url = self.endpoint.validated_url()?;
        if let Some(path) = self.ca_file.take() {
            if self.tls_ca_pem.is_some() {
                return Err(ConfigError(
                    "choose only one of ca_file and tls_ca_pem".into(),
                ));
            }
            if !url.is_some_and(|url| url.scheme() == "https") {
                return Err(ConfigError("ca_file requires HTTPS".into()));
            }
            let mut pem = Vec::new();
            std::fs::File::open(path)
                .and_then(|file| file.take(MAX_CA_BYTES as u64 + 1).read_to_end(&mut pem))
                .map_err(|e| ConfigError(format!("cannot read ca_file: {e}")))?;
            self.tls_ca_pem = Some(pem);
        }
        if let Some(pem) = &self.tls_ca_pem {
            if pem.is_empty() || pem.len() > MAX_CA_BYTES {
                return Err(ConfigError(
                    "TLS CA bundle must contain 1..=1048576 bytes".into(),
                ));
            }
            let certificates = reqwest::Certificate::from_pem_bundle(pem)
                .map_err(|_| ConfigError("invalid TLS CA bundle".into()))?;
            if certificates.is_empty() || certificates.len() > 32 {
                return Err(ConfigError(
                    "TLS CA bundle must contain 1..=32 certificates".into(),
                ));
            }
        }
        Ok(self)
    }
}

impl SinkFactory for RemoteConfig {
    type Handle = ();
    type Error = ConfigError;

    fn build(
        mut self,
        validation: &ValidationLimits,
    ) -> Result<BuiltSink<Self::Handle>, Self::Error> {
        self.limits.validation = validation.clone();
        Ok((Box::new(RemoteSink::new(self)?), ()))
    }
}

fn connect_timeout() -> Duration {
    Duration::from_secs(3)
}

fn request_timeout() -> Duration {
    Duration::from_secs(10)
}

fn enqueued() -> AckPolicy {
    AckPolicy::Enqueued
}

// Keep configuration spelling independent of the protocol's Serde and wire formats.
#[derive(Serialize, Deserialize)]
#[serde(remote = "AckPolicy")]
enum Policy {
    #[serde(rename = "enqueued")]
    Enqueued,
    #[serde(rename = "clickhouse_confirmed")]
    ClickHouseConfirmed,
}

mod encoded_limit {
    use super::*;

    pub fn serialize<S: Serializer>(
        limits: &ProtocolLimits,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        limits.max_encoded_bytes.serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<ProtocolLimits, D::Error> {
        Ok(ProtocolLimits {
            max_encoded_bytes: usize::deserialize(deserializer)?,
            ..ProtocolLimits::default()
        })
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
/// Invalid endpoint, credentials, TLS roots, timeout, or resource limits.
pub struct ConfigError(
    /// Configuration failure description.
    pub String,
);
