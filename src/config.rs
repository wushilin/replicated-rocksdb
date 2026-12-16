//! Configuration shared by master and slave.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crate::clock::{Clock, SystemClock};
use crate::error::{Error, Result};
use crate::tuning::RocksTuning;

/// Changelog retention. Runs on every node; age is measured from the master's `ts_ms`.
#[derive(Clone, Debug)]
pub struct Retention {
    pub max_age: Option<Duration>,
    pub max_entries: Option<u64>,
    pub check_interval: Duration,
}

impl Default for Retention {
    fn default() -> Self {
        Retention {
            max_age: Some(Duration::from_secs(14 * 24 * 3600)),
            max_entries: None,
            check_interval: Duration::from_secs(600),
        }
    }
}

/// TTL reaper (master only).
#[derive(Clone, Debug)]
pub struct ReaperConfig {
    pub interval: Duration,
    pub max_deletes_per_entry: usize,
    pub max_deletes_per_round: usize,
}

impl Default for ReaperConfig {
    fn default() -> Self {
        ReaperConfig {
            interval: Duration::from_secs(30),
            max_deletes_per_entry: 1_000,
            max_deletes_per_round: 100_000,
        }
    }
}

/// How many in-sync replicas must acknowledge a write before it returns (addendum §2).
///
/// A direct replica of the master is *in sync* while its Tail stream is open, it follows the
/// master's current identity, and it has been fully caught up within
/// `ServeLimits::replica_lag_time_max` (default 10 s).
///
/// With `min_insync_replicas = N > 0` a write is refused with `Error::NotEnoughReplicas`
/// (nothing written, no seq consumed) if fewer than N replicas are in sync. Otherwise it is
/// committed and fsynced on the master as usual, and the call then waits for N in-sync replicas
/// to acknowledge it. **`Error::AckTimeout` does not undo the write**: the entry is committed
/// on the master and keeps replicating; the error only says that N acknowledgements were not
/// seen within `ack_timeout` (Kafka semantics).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteConcern {
    /// 0 = asynchronous replication (the default).
    pub min_insync_replicas: usize,
    pub ack_timeout: Duration,
}

impl Default for WriteConcern {
    fn default() -> Self {
        WriteConcern {
            min_insync_replicas: 0,
            ack_timeout: Duration::from_secs(5),
        }
    }
}

impl WriteConcern {
    /// Wait for `n` in-sync replicas, with the default 5 s timeout.
    pub fn in_sync(n: usize) -> Self {
        WriteConcern {
            min_insync_replicas: n,
            ..Self::default()
        }
    }
}

#[derive(Clone)]
pub struct MasterConfig {
    /// Unique within the topology: 1–128 characters of `[A-Za-z0-9._-]`.
    pub identifier: String,
    pub path: PathBuf,
    pub retention: Retention,
    pub reaper: ReaperConfig,
    /// Maximum encoded size of one log entry. Default 16 MiB.
    pub max_entry_bytes: u64,
    pub heartbeat: Duration,
    /// Redundant, kept for compatibility: every open of an existing master database starts a
    /// new epoch anyway (DESIGN.md §13), so a database restored from a backup never reuses the
    /// epoch its replicas may have followed past the restore point.
    pub bump_epoch_on_open: bool,
    pub rocksdb: RocksTuning,
    pub clock: Arc<dyn Clock>,
    /// Replication server. `None` runs an embedded, non-replicating master.
    pub serve: Option<ServeConfig>,
    /// Default write concern of every data write method (CF operations are exempt). Default:
    /// asynchronous (no acks awaited).
    pub write_concern: WriteConcern,
    /// The most entries one group commit may hold. Concurrent writers share one fsync; this
    /// only bounds how many (DESIGN.md §5.0). Group commit is always on; with 1 every write
    /// is its own group. Default 256.
    pub max_group_entries: usize,
}

impl MasterConfig {
    /// The configuration to promote a slave with: the same identifier, path, retention,
    /// heartbeat, RocksDB tuning and clock, and `serve` as given (usually the slave's own).
    /// Everything else is the default.
    pub fn from_slave_config(
        slave: &crate::slave::SlaveConfig,
        serve: Option<ServeConfig>,
    ) -> Self {
        MasterConfig {
            retention: slave.retention.clone(),
            heartbeat: slave.heartbeat,
            rocksdb: slave.rocksdb.clone(),
            clock: slave.clock.clone(),
            serve,
            ..MasterConfig::new(slave.identifier.clone(), slave.path.clone())
        }
    }

    pub fn new(identifier: impl Into<String>, path: impl Into<PathBuf>) -> Self {
        MasterConfig {
            identifier: identifier.into(),
            path: path.into(),
            retention: Retention::default(),
            reaper: ReaperConfig::default(),
            max_entry_bytes: 16 << 20,
            heartbeat: Duration::from_secs(5),
            bump_epoch_on_open: false,
            rocksdb: RocksTuning::default(),
            clock: Arc::new(SystemClock),
            serve: None,
            write_concern: WriteConcern::default(),
            max_group_entries: crate::slave::default_max_group_entries(),
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        validate_identifier(&self.identifier)?;
        if self.max_entry_bytes == 0 {
            return Err(Error::Config("max_entry_bytes must be positive".into()));
        }
        if self.max_group_entries == 0 {
            return Err(Error::Config("max_group_entries must be at least 1".into()));
        }
        if self.reaper.max_deletes_per_entry == 0 || self.reaper.max_deletes_per_round == 0 {
            return Err(Error::Config("reaper limits must be positive".into()));
        }
        if self.heartbeat.is_zero() {
            return Err(Error::Config("heartbeat must be positive".into()));
        }
        if self.retention.check_interval.is_zero() || self.reaper.interval.is_zero() {
            return Err(Error::Config(
                "maintenance intervals must be positive".into(),
            ));
        }
        if let Some(serve) = &self.serve {
            serve.validate()?;
            serve.check_heartbeat(self.heartbeat)?;
        }
        if self.write_concern.min_insync_replicas > 0 && self.write_concern.ack_timeout.is_zero() {
            return Err(Error::Config(
                "write_concern.ack_timeout must be positive".into(),
            ));
        }
        Ok(())
    }
}

pub(crate) fn validate_identifier(id: &str) -> Result<()> {
    let ok = (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if ok {
        Ok(())
    } else {
        Err(Error::Config(format!(
            "identifier {id:?} must be 1-128 characters of [A-Za-z0-9._-]"
        )))
    }
}

// ---------------- Replication serving and TLS (Plan 2) ----------------

/// PEM-encoded certificate chain and private key.
#[derive(Clone)]
pub struct TlsIdentity {
    pub cert_pem: Vec<u8>,
    pub key_pem: Vec<u8>,
}

impl std::fmt::Debug for TlsIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TlsIdentity(..)")
    }
}

/// TLS for a replication server. With `client_ca_pem`, clients must present a certificate
/// signed by that CA (mutual TLS); its subject CommonName becomes the peer id.
#[derive(Clone, Debug)]
pub struct TlsServerConfig {
    pub identity: TlsIdentity,
    pub client_ca_pem: Option<Vec<u8>>,
}

impl TlsServerConfig {
    pub(crate) fn to_tonic(&self) -> tonic::transport::ServerTlsConfig {
        use tonic::transport::{Certificate, Identity, ServerTlsConfig};
        let mut t = ServerTlsConfig::new().identity(Identity::from_pem(
            &self.identity.cert_pem,
            &self.identity.key_pem,
        ));
        if let Some(ca) = &self.client_ca_pem {
            t = t.client_ca_root(Certificate::from_pem(ca));
        }
        t
    }
}

/// TLS for connecting to an upstream.
#[derive(Clone, Debug)]
pub struct TlsClientConfig {
    /// PEM of the CA that signed the upstream's certificate.
    pub ca_pem: Vec<u8>,
    /// Name to verify the upstream certificate against; defaults to `UpstreamConfig::server`.
    pub domain_name: Option<String>,
    /// Client certificate for mutual TLS.
    pub identity: Option<TlsIdentity>,
}

impl TlsClientConfig {
    pub(crate) fn to_tonic(&self, default_domain: &str) -> tonic::transport::ClientTlsConfig {
        use tonic::transport::{Certificate, ClientTlsConfig, Identity};
        let mut t = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(&self.ca_pem))
            .domain_name(
                self.domain_name
                    .clone()
                    .unwrap_or_else(|| default_domain.to_string()),
            );
        if let Some(id) = &self.identity {
            t = t.identity(Identity::from_pem(&id.cert_pem, &id.key_pem));
        }
        t
    }
}

/// Server-side limits (PROTOCOL.md §12). Limits may be added, hence `non_exhaustive`: start
/// from `ServeLimits::default()` and set the fields.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ServeLimits {
    pub max_concurrent_bootstraps: usize,
    pub max_verify_sessions: usize,
    /// Soft encoded size of a bootstrap records chunk. A single record may exceed it.
    /// At most [`MAX_BOOTSTRAP_CHUNK_BYTES`].
    pub bootstrap_chunk_bytes: usize,
    pub bootstrap_lease_ttl: Duration,
    pub verify_session_timeout: Duration,
    /// Failed authentications per remote address within `auth_failure_window` before calls
    /// from that address are refused unchecked with `RESOURCE_EXHAUSTED` / `BUSY` (a
    /// retryable answer: a correctly configured replica behind the same address backs off and
    /// retries, it never halts as if its credentials were wrong).
    pub max_auth_failures_per_minute: u32,
    /// The window of `max_auth_failures_per_minute`. Default 60 s.
    pub auth_failure_window: Duration,
    /// Cap on a Tail client's `max_batch_bytes` (PROTOCOL.md §7.5).
    pub max_tail_batch_bytes: usize,
    /// A replica counts as in sync only if it was fully caught up within this long.
    pub replica_lag_time_max: Duration,
    /// Count only replicas with a verified mTLS subject CN toward write concern.
    /// Give each replica a distinct CN. Default: false, which also counts replicas
    /// identified by their self-reported node ID.
    pub require_verified_replica_ids: bool,
}

/// Upper bound for `bootstrap_chunk_bytes`; clients size their Bootstrap decode limit with it.
pub const MAX_BOOTSTRAP_CHUNK_BYTES: usize = 16 << 20;

impl Default for ServeLimits {
    fn default() -> Self {
        ServeLimits {
            max_concurrent_bootstraps: 2,
            max_verify_sessions: 4,
            bootstrap_chunk_bytes: 1 << 20,
            bootstrap_lease_ttl: Duration::from_secs(15 * 60),
            verify_session_timeout: Duration::from_secs(5 * 60),
            max_auth_failures_per_minute: 10,
            auth_failure_window: Duration::from_secs(60),
            max_tail_batch_bytes: 4 << 20,
            replica_lag_time_max: Duration::from_secs(10),
            require_verified_replica_ids: false,
        }
    }
}

/// gRPC message compression this side sends (PROTOCOL.md §3.4). Every node always accepts
/// zstd, so the settings of two peers never need to match.
///
/// gRPC does not negotiate request compression: a client that sends zstd to a server that
/// does not accept it fails. Upgrade every node to a build that accepts zstd before
/// configuring any node to send it. Leaving the setting at `None` is always safe.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WireCompression {
    /// Send uncompressed messages (the default).
    #[default]
    None,
    /// Compress sent messages with zstd.
    Zstd,
}

impl WireCompression {
    pub(crate) fn encoding(self) -> Option<tonic::codec::CompressionEncoding> {
        match self {
            WireCompression::None => None,
            WireCompression::Zstd => Some(tonic::codec::CompressionEncoding::Zstd),
        }
    }
}

/// Where and how a node serves replication to downstream replicas.
#[derive(Clone)]
pub struct ServeConfig {
    pub bind: std::net::IpAddr,
    /// 0 picks a free port; read it back with `serve_addr()`.
    pub port: u16,
    pub tls: Option<TlsServerConfig>,
    /// Serves over the self-contained encrypted transport of [`crate::secure`] instead of
    /// TLS: every node shares a cluster key and no certificates are involved. Replicas must
    /// set the same keys in `UpstreamConfig::secure`. Not combinable with `tls` or with
    /// `http_status` (the status endpoints would be unreachable to ordinary HTTP clients).
    pub secure: Option<crate::secure::ClusterKeys>,
    pub authenticator: Arc<dyn crate::auth::Authenticator>,
    /// Allows token authentication without TLS or `secure`. Loopback and tests only.
    pub allow_plaintext_token: bool,
    pub limits: ServeLimits,
    /// What the server compresses its responses with. Default `None`; see [`WireCompression`]
    /// for the upgrade-order rule.
    pub compression: WireCompression,
    /// Also serves the read-only HTTP endpoints `/v1/status`, `/v1/health`, `/v1/ready` and
    /// `/metrics` on this port (DESIGN.md §19.1), behind the same TLS and the same
    /// `authenticator` as replication (`authorization: Bearer <token>`, checked as the
    /// `Status` method, with the same failure limiter). Default `false`: gRPC only.
    pub http_status: bool,
}

impl ServeConfig {
    pub fn new(
        bind: std::net::IpAddr,
        port: u16,
        authenticator: Arc<dyn crate::auth::Authenticator>,
    ) -> Self {
        ServeConfig {
            bind,
            port,
            tls: None,
            secure: None,
            authenticator,
            allow_plaintext_token: false,
            limits: ServeLimits::default(),
            compression: WireCompression::None,
            http_status: false,
        }
    }

    /// A replica acks at least once per heartbeat of its server, and an idle replica stays in
    /// sync only through those acks: `heartbeat * 2 <= replica_lag_time_max` keeps a healthy
    /// idle replica in sync (PROTOCOL.md §7.6).
    pub(crate) fn check_heartbeat(&self, heartbeat: Duration) -> Result<()> {
        let lag_max = self.limits.replica_lag_time_max;
        if heartbeat.saturating_mul(2) > lag_max {
            return Err(Error::Config(format!(
                "heartbeat ({heartbeat:?}) must be at most half of serve.limits.replica_lag_time_max ({lag_max:?}): \
                 replicas ack once per heartbeat, so idle replicas would drop out of sync"
            )));
        }
        Ok(())
    }

    pub(crate) fn validate(&self) -> Result<()> {
        self.authenticator.validate()?;
        if self.limits.require_verified_replica_ids
            && self
                .tls
                .as_ref()
                .is_none_or(|tls| tls.client_ca_pem.is_none())
        {
            return Err(Error::Config(
                "require_verified_replica_ids requires TLS with a client CA".into(),
            ));
        }
        if self.secure.is_some() && self.tls.is_some() {
            return Err(Error::Config(
                "serve.secure and serve.tls are alternatives; configure only one".into(),
            ));
        }
        if self.secure.is_some() && self.http_status {
            return Err(Error::Config(
                "serve.http_status needs plain HTTP and cannot be combined with serve.secure"
                    .into(),
            ));
        }
        let encrypted = self.tls.is_some() || self.secure.is_some();
        if self.allow_plaintext_token && !encrypted && !self.bind.is_loopback() {
            tracing::warn!(bind = %self.bind, "allow_plaintext_token is set on a non-loopback address; tokens travel unencrypted");
        }
        if !encrypted && self.authenticator.uses_tokens() && !self.allow_plaintext_token {
            return Err(Error::Config(
                "token authentication without TLS is refused; configure tls or secure, or set allow_plaintext_token".into(),
            ));
        }
        let l = &self.limits;
        if l.max_concurrent_bootstraps == 0
            || l.max_verify_sessions == 0
            || l.max_auth_failures_per_minute == 0
            || l.max_tail_batch_bytes == 0
        {
            return Err(Error::Config("serve limits must be positive".into()));
        }
        if l.bootstrap_chunk_bytes == 0 || l.bootstrap_chunk_bytes > MAX_BOOTSTRAP_CHUNK_BYTES {
            return Err(Error::Config(format!(
                "bootstrap_chunk_bytes must be 1..={MAX_BOOTSTRAP_CHUNK_BYTES}"
            )));
        }
        if l.bootstrap_lease_ttl.is_zero()
            || l.verify_session_timeout.is_zero()
            || l.replica_lag_time_max.is_zero()
            || l.auth_failure_window.is_zero()
        {
            return Err(Error::Config("serve timeouts must be positive".into()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod serve_tests {
    use super::*;
    use crate::auth::{AllowAll, TokenAuthenticator};

    #[test]
    fn the_secure_transport_replaces_tls_and_excludes_http_status() {
        use crate::secure::{ClusterKey, ClusterKeys};
        let localhost = std::net::IpAddr::from([127, 0, 0, 1]);
        let keys = ClusterKeys::single(ClusterKey::generate());
        let mut cfg = ServeConfig::new(localhost, 0, Arc::new(AllowAll));
        cfg.secure = Some(keys.clone());
        cfg.validate().unwrap();
        cfg.http_status = true;
        assert!(
            cfg.validate().is_err(),
            "the status endpoints need plain HTTP"
        );
        cfg.http_status = false;
        // Token authentication is accepted without TLS once the transport is encrypted.
        let mut tok = ServeConfig::new(localhost, 0, Arc::new(TokenAuthenticator::new(["t"])));
        assert!(tok.validate().is_err());
        tok.secure = Some(keys);
        tok.validate().unwrap();
    }

    #[test]
    fn wire_compression_defaults_to_none() {
        let localhost = std::net::IpAddr::from([127, 0, 0, 1]);
        let cfg = ServeConfig::new(localhost, 0, Arc::new(AllowAll));
        assert_eq!(cfg.compression, WireCompression::None);
        let up = crate::slave::UpstreamConfig::new("h", 1);
        assert_eq!(up.compression, WireCompression::None);
    }

    #[test]
    fn token_auth_on_plaintext_is_refused_unless_allowed() {
        let localhost = std::net::IpAddr::from([127, 0, 0, 1]);
        let mut cfg = ServeConfig::new(localhost, 0, Arc::new(TokenAuthenticator::new(["t"])));
        assert!(matches!(cfg.validate(), Err(Error::Config(m)) if m.contains("without TLS")));
        cfg.allow_plaintext_token = true;
        cfg.validate().unwrap();
        ServeConfig::new(localhost, 0, Arc::new(AllowAll))
            .validate()
            .unwrap();
    }

    #[test]
    fn wrapped_token_auth_on_plaintext_is_refused() {
        let inner: Arc<dyn crate::auth::Authenticator> =
            Arc::new(crate::auth::TokenAuthenticator::new(["s3cret"]));
        let auth = Arc::new(crate::auth::AllowMethods::new(
            inner,
            &[crate::auth::Method::Status],
        ));
        let cfg = ServeConfig::new("10.0.0.1".parse().unwrap(), 0, auth);
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn limits_are_validated() {
        let mut cfg = ServeConfig::new(
            std::net::IpAddr::from([127, 0, 0, 1]),
            0,
            Arc::new(AllowAll),
        );
        cfg.limits.bootstrap_chunk_bytes = MAX_BOOTSTRAP_CHUNK_BYTES + 1;
        assert!(cfg.validate().is_err());
        cfg.limits.bootstrap_chunk_bytes = 1;
        cfg.validate().unwrap();
        cfg.limits.max_concurrent_bootstraps = 0;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn tls_identity_debug_hides_key_and_timeouts_are_validated() {
        let id = TlsIdentity {
            cert_pem: b"CERT".to_vec(),
            key_pem: b"SECRETKEY".to_vec(),
        };
        let d = format!(
            "{id:?} {:?}",
            TlsServerConfig {
                identity: id.clone(),
                client_ca_pem: None
            }
        );
        assert!(!d.contains("SECRETKEY") && !d.contains("CERT"));
        let new = || {
            ServeConfig::new(
                std::net::IpAddr::from([127, 0, 0, 1]),
                0,
                Arc::new(AllowAll),
            )
        };
        let mut cfg = new();
        cfg.limits.max_auth_failures_per_minute = 0;
        assert!(cfg.validate().is_err());
        let mut cfg = new();
        cfg.limits.bootstrap_lease_ttl = Duration::ZERO;
        assert!(cfg.validate().is_err());
        let mut cfg = new();
        cfg.limits.verify_session_timeout = Duration::ZERO;
        assert!(cfg.validate().is_err());
        let mut cfg = new();
        cfg.limits.auth_failure_window = Duration::ZERO;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn heartbeat_must_be_at_most_half_the_in_sync_window() {
        let mut m = MasterConfig::new("a", "/tmp/unused");
        m.validate().unwrap();
        m.serve = Some(ServeConfig::new(
            std::net::IpAddr::from([127, 0, 0, 1]),
            0,
            Arc::new(AllowAll),
        ));
        m.heartbeat = Duration::from_secs(5);
        m.validate().unwrap(); // 2 × 5 s = 10 s, the default window
        m.heartbeat = Duration::from_millis(5_001);
        assert!(
            matches!(m.validate(), Err(Error::Config(msg)) if msg.contains("replica_lag_time_max"))
        );
        m.serve.as_mut().unwrap().limits.replica_lag_time_max = Duration::from_secs(11);
        m.validate().unwrap();
        m.serve = None;
        m.heartbeat = Duration::from_secs(60);
        m.validate().unwrap(); // not serving: no constraint
    }

    #[test]
    fn invalid_token_secrets_are_refused() {
        let mut cfg = ServeConfig::new(
            std::net::IpAddr::from([127, 0, 0, 1]),
            0,
            Arc::new(TokenAuthenticator::new([""])),
        );
        cfg.allow_plaintext_token = true;
        assert!(matches!(cfg.validate(), Err(Error::Config(m)) if m.contains("b64token")));
    }
}
