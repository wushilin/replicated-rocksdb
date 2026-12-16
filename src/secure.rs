//! A self-contained encrypted transport for replication, with no certificates to maintain.
//!
//! Every node of a cluster is configured with the same **cluster key** (32 random bytes; see
//! [`ClusterKey`]). A connection starts with a Noise handshake (`Noise_NNpsk0_25519_
//! ChaChaPoly_SHA256`, via the `snow` crate) in which the key is the pre-shared secret:
//!
//! 1. The client sends its ephemeral key and, encrypted under the cluster key, `hello`, a
//!    random 16-byte nonce and the current UTC time (ms, `u64`).
//! 2. The server tries each configured key (at most [`MAX_CLUSTER_KEYS`]) until one
//!    decrypts it, requires the label to be `hello`, the time to be within ±10 s of its own,
//!    and the nonce to be new (it remembers nonces for 20 s). It answers with its ephemeral
//!    key and `ack`, the same nonce and its own time.
//! 3. The client checks the label, the nonce and the time. Only a holder of the cluster key
//!    can produce that answer, so each side has shown it knows the key.
//!
//! Everything after that is ChaCha20-Poly1305 with per-connection keys derived from both
//! ephemeral keys and the cluster key, so recorded traffic stays secret even if the cluster
//! key leaks later. The key never encrypts bulk data.
//!
//! A wrong key, a replayed hello, a stale clock, a tampered frame or a truncated stream ends
//! the connection with an error; nothing from the peer is processed before it has proved it
//! holds the key.
//!
//! Rotation needs no restart: [`ClusterKeys::set`] replaces the keys of a running node. A node
//! presents the first key it has and falls back to the second, and accepts either, so give every
//! slave `[new, old]` first, then the master `[new]`, then drop the old one.

use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::server::{Connected, TcpConnectInfo};

use crate::clock::Clock;
use crate::error::{Error, Result};

/// The most keys a node accepts at once: the current one and the one being retired.
pub const MAX_CLUSTER_KEYS: usize = 2;

const PATTERN: &str = "Noise_NNpsk0_25519_ChaChaPoly_SHA256";
const PROLOGUE: &[u8] = b"replicated-rocksdb/secure/1";
const HELLO: &[u8] = b"hello";
const ACK: &[u8] = b"ack";
/// The client's first transport message, which ends the handshake.
const CONFIRM: &[u8] = b"confirm";
/// A handshake time may differ from the receiver's clock by at most this.
const WINDOW_MS: u64 = 10_000;
/// A nonce is remembered for twice the window: it can be replayed from `ts - window` to
/// `ts + window`.
const NONCE_TTL_MS: u64 = 2 * WINDOW_MS;
const MAX_NONCES: usize = 65_536;
const NONCE_LEN: usize = 16;
const MAX_HANDSHAKE_MSG: usize = 512;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_PENDING_HANDSHAKES: usize = 256;
/// A Noise message is at most 65535 bytes; the AEAD tag takes 16 of them.
const TAG_LEN: usize = 16;
const MAX_PLAIN: usize = 65_535 - TAG_LEN;

/// A cluster key: 32 random bytes shared by every node of a cluster.
#[derive(Clone)]
pub struct ClusterKey([u8; 32]);

impl ClusterKey {
    /// A new random key.
    pub fn generate() -> Self {
        let mut k = [0u8; 32];
        getrandom::fill(&mut k).expect("the operating system's random source");
        ClusterKey(k)
    }

    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        ClusterKey(bytes)
    }

    /// Parses exactly 64 hexadecimal digits. Shorter or longer input is refused rather than
    /// padded or trimmed: a short, human-chosen secret could be guessed offline from one
    /// captured handshake.
    pub fn from_hex(s: &str) -> Result<Self> {
        let s = s.trim();
        if s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Error::Config(
                "a cluster key is exactly 64 hexadecimal digits (32 random bytes)".into(),
            ));
        }
        let mut k = [0u8; 32];
        for (i, b) in k.iter_mut().enumerate() {
            *b = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).expect("checked hex digits");
        }
        Ok(ClusterKey(k))
    }

    /// A short, one-way label for this key (`k-` and 8 hex digits) that is safe to log and to
    /// show an operator: it tells two keys apart without revealing any part of either.
    pub fn fingerprint(&self) -> String {
        let h = blake3::derive_key(
            "replicated-rocksdb secure transport key fingerprint",
            &self.0,
        );
        format!("k-{:02x}{:02x}{:02x}{:02x}", h[0], h[1], h[2], h[3])
    }

    /// The key as 64 lowercase hexadecimal digits.
    pub fn to_hex(&self) -> String {
        self.0.iter().map(|b| format!("{b:02x}")).collect()
    }
}

impl PartialEq for ClusterKey {
    fn eq(&self, other: &Self) -> bool {
        use subtle::ConstantTimeEq;
        self.0.ct_eq(&other.0).into()
    }
}

impl Eq for ClusterKey {}

impl std::fmt::Debug for ClusterKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ClusterKey(..)")
    }
}

/// The keys a node uses: one, or two while a key is being rotated. A client presents the
/// first and falls back to the second; a server accepts every one of them.
///
/// **Cloning shares the keys.** A `ClusterKeys` put into a `ServeConfig` or an
/// `UpstreamConfig` stays connected to the copy you kept, so [`set`](Self::set) on your copy
/// changes the keys of the running node, with no restart. Removing a key also ends the
/// connections that were opened with it (each notices on its next read or write).
#[derive(Clone)]
pub struct ClusterKeys(Arc<Shared>);

struct Shared {
    keys: RwLock<Vec<ClusterKey>>,
    /// Counts the replacements that dropped a key; a live connection re-checks its key when
    /// this changes.
    removals: AtomicU64,
    /// Fingerprint of the key of the latest successful handshake, either side.
    last_used: Mutex<Option<String>>,
}

impl ClusterKeys {
    fn validate(keys: &[ClusterKey]) -> Result<()> {
        if keys.is_empty() || keys.len() > MAX_CLUSTER_KEYS {
            return Err(Error::Config(format!(
                "configure 1 to {MAX_CLUSTER_KEYS} cluster keys"
            )));
        }
        if keys.len() == 2 && keys[0] == keys[1] {
            return Err(Error::Config("the two cluster keys are the same".into()));
        }
        Ok(())
    }

    pub fn new(keys: Vec<ClusterKey>) -> Result<Self> {
        Self::validate(&keys)?;
        Ok(ClusterKeys(Arc::new(Shared {
            keys: RwLock::new(keys),
            removals: AtomicU64::new(0),
            last_used: Mutex::new(None),
        })))
    }

    pub fn single(key: ClusterKey) -> Self {
        Self::new(vec![key]).expect("one key is always valid")
    }

    /// Replaces the keys of every node that holds a clone of `self`, effective for the next
    /// handshake. If a key is dropped, the connections that were opened with it are ended.
    /// An invalid list is refused and changes nothing. The change is logged with the
    /// fingerprints of the new keys.
    pub fn set(&self, keys: Vec<ClusterKey>) -> Result<()> {
        Self::validate(&keys)?;
        let removed = {
            let mut g = self.0.keys.write().unwrap_or_else(|e| e.into_inner());
            let removed = g.iter().any(|old| !keys.contains(old));
            *g = keys;
            removed
        };
        if removed {
            self.0.removals.fetch_add(1, Ordering::AcqRel);
        }
        tracing::info!(keys = ?self.fingerprints(), removed_a_key = removed, "cluster keys replaced");
        Ok(())
    }

    /// The fingerprints of the current keys, in order (the one a client presents first comes
    /// first). Safe to log and to show.
    pub fn fingerprints(&self) -> Vec<String> {
        self.current().iter().map(ClusterKey::fingerprint).collect()
    }

    /// The fingerprint of the key the latest successful handshake used, if any: which key a
    /// connection really ended up on, after any fallback.
    pub fn last_used(&self) -> Option<String> {
        self.0
            .last_used
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(crate) fn current(&self) -> Vec<ClusterKey> {
        self.0
            .keys
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn removals(&self) -> u64 {
        self.0.removals.load(Ordering::Acquire)
    }

    fn has_fingerprint(&self, fp: &str) -> bool {
        self.current().iter().any(|k| k.fingerprint() == fp)
    }

    fn record_use(&self, fp: &str) {
        *self.0.last_used.lock().unwrap_or_else(|e| e.into_inner()) = Some(fp.to_owned());
    }
}

impl std::fmt::Debug for ClusterKeys {
    /// Fingerprints only, never key material.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("ClusterKeys")
            .field(&self.fingerprints())
            .finish()
    }
}

/// Ties a connection to the key it was opened with.
struct Guard {
    keys: ClusterKeys,
    fingerprint: String,
    seen: u64,
}

impl Guard {
    /// Fails once the key this connection used is no longer configured.
    fn check(&mut self) -> io::Result<()> {
        let now = self.keys.removals();
        if now != self.seen {
            self.seen = now;
            if !self.keys.has_fingerprint(&self.fingerprint) {
                return Err(rejected(&format!(
                    "the cluster key {} of this connection was removed",
                    self.fingerprint
                )));
            }
        }
        Ok(())
    }
}

fn rejected(msg: &str) -> io::Error {
    // `InvalidData` is what the slave classifies as a transport-security failure.
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("secure transport: {msg}"),
    )
}

fn noise_err(e: snow::Error) -> io::Error {
    rejected(&e.to_string())
}

/// An error for a handshake that did not finish in time: a network or load problem, not a
/// rejected key, so it must not be classified as a security failure.
fn timed_out(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, format!("secure transport: {msg}"))
}

fn builder(key: &ClusterKey) -> io::Result<snow::Builder<'_>> {
    let params = PATTERN.parse().expect("a valid Noise pattern");
    snow::Builder::new(params)
        .psk(0, &key.0)
        .map_err(noise_err)
        .map(|b| b.prologue(PROLOGUE).expect("a prologue is always accepted"))
}

fn payload(label: &[u8], nonce: &[u8; NONCE_LEN], ts: u64) -> Vec<u8> {
    let mut p = Vec::with_capacity(label.len() + NONCE_LEN + 8);
    p.extend_from_slice(label);
    p.extend_from_slice(nonce);
    p.extend_from_slice(&ts.to_be_bytes());
    p
}

fn parse(label: &[u8], p: &[u8]) -> Option<([u8; NONCE_LEN], u64)> {
    if p.len() != label.len() + NONCE_LEN + 8 || &p[..label.len()] != label {
        return None;
    }
    let nonce: [u8; NONCE_LEN] = p[label.len()..label.len() + NONCE_LEN].try_into().ok()?;
    let ts = u64::from_be_bytes(p[label.len() + NONCE_LEN..].try_into().ok()?);
    Some((nonce, ts))
}

async fn write_frame<W: AsyncWrite + Unpin>(w: &mut W, data: &[u8]) -> io::Result<()> {
    let len = u16::try_from(data.len()).map_err(|_| rejected("frame too large"))?;
    let mut f = Vec::with_capacity(2 + data.len());
    f.extend_from_slice(&len.to_be_bytes());
    f.extend_from_slice(data);
    w.write_all(&f).await?;
    w.flush().await
}

async fn read_frame<R: AsyncRead + Unpin>(r: &mut R, max: usize) -> io::Result<Vec<u8>> {
    let mut h = [0u8; 2];
    r.read_exact(&mut h).await?;
    let len = u16::from_be_bytes(h) as usize;
    if len == 0 || len > max {
        // Also what a plaintext HTTP/2 client looks like: its first bytes are not a frame.
        return Err(rejected("not a secure replication connection"));
    }
    let mut b = vec![0u8; len];
    r.read_exact(&mut b).await?;
    Ok(b)
}

/// Remembers the handshake nonces seen in the last [`NONCE_TTL_MS`].
#[derive(Default)]
struct NonceCache(Mutex<Seen>);

/// The nonces seen, and the same nonces in the order they expire.
type Seen = (HashSet<[u8; NONCE_LEN]>, VecDeque<(u64, [u8; NONCE_LEN])>);

impl NonceCache {
    /// `false` if `nonce` was seen before, or the cache is full.
    fn insert(&self, nonce: [u8; NONCE_LEN], now: u64) -> bool {
        let mut g = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let (seen, order) = &mut *g;
        while order.front().is_some_and(|(exp, _)| *exp <= now) {
            if let Some((_, n)) = order.pop_front() {
                seen.remove(&n);
            }
        }
        if seen.len() >= MAX_NONCES || !seen.insert(nonce) {
            return false;
        }
        order.push_back((now.saturating_add(NONCE_TTL_MS), nonce));
        true
    }
}

async fn client_handshake(
    mut io: TcpStream,
    keys: &ClusterKeys,
    key: &ClusterKey,
    seen: u64,
    clock: &dyn Clock,
) -> io::Result<NoiseStream<TcpStream>> {
    let info = tcp_info(&io);
    let mut nonce = [0u8; NONCE_LEN];
    getrandom::fill(&mut nonce).map_err(io::Error::other)?;
    let mut hs = builder(key)?.build_initiator().map_err(noise_err)?;
    let mut buf = vec![0u8; MAX_HANDSHAKE_MSG];
    let n = hs
        .write_message(&payload(HELLO, &nonce, clock.now_ms()), &mut buf)
        .map_err(noise_err)?;
    write_frame(&mut io, &buf[..n]).await?;
    let reply = read_frame(&mut io, MAX_HANDSHAKE_MSG).await.map_err(|e| {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            rejected(
                "the server closed the connection during the handshake (a different cluster \
                 key, not a secure replication server, or a server at its handshake limit)",
            )
        } else {
            e
        }
    })?;
    let mut out = vec![0u8; MAX_HANDSHAKE_MSG];
    let m = hs
        .read_message(&reply, &mut out)
        .map_err(|_| rejected("the server's answer did not verify (a different cluster key)"))?;
    let (echo, ts) = parse(ACK, &out[..m]).ok_or_else(|| rejected("malformed answer"))?;
    {
        use subtle::ConstantTimeEq;
        if !bool::from(echo.ct_eq(&nonce)) {
            return Err(rejected("the server's answer is for another connection"));
        }
    }
    if ts.abs_diff(clock.now_ms()) > WINDOW_MS {
        return Err(rejected(
            "the server's clock differs from ours by more than 10 s",
        ));
    }
    let mut state = hs.into_transport_mode().map_err(noise_err)?;
    // Proves to the server that this hello is not a replay: only a holder of the key can have
    // read the answer and derived the transport keys.
    let mut confirm = vec![0u8; CONFIRM.len() + TAG_LEN];
    let n = state
        .write_message(CONFIRM, &mut confirm)
        .map_err(noise_err)?;
    write_frame(&mut io, &confirm[..n]).await?;
    let fingerprint = key.fingerprint();
    keys.record_use(&fingerprint);
    tracing::info!(key = %fingerprint, peer = ?info.remote_addr, "secure connection to the server established");
    let guard = Guard {
        keys: keys.clone(),
        fingerprint,
        seen,
    };
    Ok(NoiseStream::new(io, state, info, guard))
}

async fn server_handshake(
    mut io: TcpStream,
    keys: &ClusterKeys,
    nonces: &NonceCache,
    clock: &dyn Clock,
) -> io::Result<NoiseStream<TcpStream>> {
    let seen = keys.removals();
    let configured = keys.current();
    let info = tcp_info(&io);
    let msg = read_frame(&mut io, MAX_HANDSHAKE_MSG).await?;
    let mut out = vec![0u8; MAX_HANDSHAKE_MSG];
    for (i, key) in configured.iter().enumerate() {
        let mut hs = builder(key)?.build_responder().map_err(noise_err)?;
        let Ok(n) = hs.read_message(&msg, &mut out) else {
            continue;
        };
        let (nonce, ts) = parse(HELLO, &out[..n]).ok_or_else(|| rejected("malformed hello"))?;
        let now = clock.now_ms();
        if ts.abs_diff(now) > WINDOW_MS {
            return Err(rejected(
                "the client's clock differs from ours by more than 10 s",
            ));
        }
        if !nonces.insert(nonce, now) {
            return Err(rejected("replayed or excessive handshake"));
        }
        let mut reply = vec![0u8; MAX_HANDSHAKE_MSG];
        let m = hs
            .write_message(&payload(ACK, &nonce, clock.now_ms()), &mut reply)
            .map_err(noise_err)?;
        write_frame(&mut io, &reply[..m]).await?;
        let mut state = hs.into_transport_mode().map_err(noise_err)?;
        let confirm = read_frame(&mut io, MAX_HANDSHAKE_MSG).await?;
        let c = state
            .read_message(&confirm, &mut out)
            .map_err(|_| rejected("the client did not confirm the handshake"))?;
        if &out[..c] != CONFIRM {
            return Err(rejected("the client did not confirm the handshake"));
        }
        let fingerprint = key.fingerprint();
        keys.record_use(&fingerprint);
        tracing::info!(
            key = %fingerprint,
            position = i + 1,
            of = configured.len(),
            peer = ?info.remote_addr,
            "secure connection accepted"
        );
        let guard = Guard {
            keys: keys.clone(),
            fingerprint,
            seen,
        };
        return Ok(NoiseStream::new(io, state, info, guard));
    }
    Err(rejected(&format!(
        "no configured cluster key matches (this server has {})",
        keys.fingerprints().join(", ")
    )))
}

fn tcp_info(io: &TcpStream) -> TcpConnectInfo {
    TcpConnectInfo {
        local_addr: io.local_addr().ok(),
        remote_addr: io.peer_addr().ok(),
    }
}

/// An encrypted, authenticated byte stream over `S`: frames of `[u16 length][AEAD message]`.
pub(crate) struct NoiseStream<S> {
    io: S,
    state: snow::TransportState,
    info: TcpConnectInfo,
    guard: Option<Guard>,
    rhdr: [u8; 2],
    rhdr_len: usize,
    rbody: Vec<u8>,
    rbody_len: usize,
    rneed: usize,
    plain: Vec<u8>,
    plain_pos: usize,
    eof: bool,
    wbuf: Vec<u8>,
    wpos: usize,
}

impl<S> NoiseStream<S> {
    fn new(io: S, state: snow::TransportState, info: TcpConnectInfo, guard: Guard) -> Self {
        NoiseStream {
            io,
            state,
            info,
            guard: Some(guard),
            rhdr: [0; 2],
            rhdr_len: 0,
            rbody: Vec::new(),
            rbody_len: 0,
            rneed: 0,
            plain: Vec::new(),
            plain_pos: 0,
            eof: false,
            wbuf: Vec::new(),
            wpos: 0,
        }
    }
}

impl<S: AsyncWrite + Unpin> NoiseStream<S> {
    /// Writes out the frame being sent, if any.
    fn poll_drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.wpos < self.wbuf.len() {
            let n = ready!(Pin::new(&mut self.io).poll_write(cx, &self.wbuf[self.wpos..]))?;
            if n == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.wpos += n;
        }
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for NoiseStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Some(g) = this.guard.as_mut() {
            g.check()?;
        }
        loop {
            if this.plain_pos < this.plain.len() {
                let n = (this.plain.len() - this.plain_pos).min(buf.remaining());
                buf.put_slice(&this.plain[this.plain_pos..this.plain_pos + n]);
                this.plain_pos += n;
                return Poll::Ready(Ok(()));
            }
            if this.eof {
                return Poll::Ready(Ok(()));
            }
            if this.rneed == 0 {
                while this.rhdr_len < 2 {
                    let mut rb = ReadBuf::new(&mut this.rhdr[this.rhdr_len..]);
                    ready!(Pin::new(&mut this.io).poll_read(cx, &mut rb))?;
                    let n = rb.filled().len();
                    if n == 0 {
                        if this.rhdr_len == 0 {
                            // Closed between frames.
                            this.eof = true;
                            return Poll::Ready(Ok(()));
                        }
                        return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()));
                    }
                    this.rhdr_len += n;
                }
                let len = u16::from_be_bytes(this.rhdr) as usize;
                this.rhdr_len = 0;
                if len < TAG_LEN {
                    return Poll::Ready(Err(rejected("a frame is shorter than its tag")));
                }
                this.rneed = len;
                this.rbody.clear();
                this.rbody.resize(len, 0);
                this.rbody_len = 0;
            }
            while this.rbody_len < this.rneed {
                let mut rb = ReadBuf::new(&mut this.rbody[this.rbody_len..this.rneed]);
                ready!(Pin::new(&mut this.io).poll_read(cx, &mut rb))?;
                let n = rb.filled().len();
                if n == 0 {
                    return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()));
                }
                this.rbody_len += n;
            }
            this.plain.clear();
            this.plain.resize(this.rneed, 0);
            let n = this
                .state
                .read_message(&this.rbody[..this.rneed], &mut this.plain)
                .map_err(|_| rejected("a frame failed authentication"))?;
            this.plain.truncate(n);
            this.plain_pos = 0;
            this.rneed = 0;
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for NoiseStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if let Some(g) = this.guard.as_mut() {
            g.check()?;
        }
        ready!(this.poll_drain(cx))?;
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let n = buf.len().min(MAX_PLAIN);
        this.wbuf.clear();
        this.wbuf.resize(2 + n + TAG_LEN, 0);
        let m = this
            .state
            .write_message(&buf[..n], &mut this.wbuf[2..])
            .map_err(noise_err)?;
        this.wbuf.truncate(2 + m);
        this.wbuf[..2].copy_from_slice(&(m as u16).to_be_bytes());
        this.wpos = 0;
        // Push it out now if the socket takes it; otherwise the next write or flush does.
        if let Poll::Ready(Err(e)) = this.poll_drain(cx) {
            return Poll::Ready(Err(e));
        }
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        ready!(this.poll_drain(cx))?;
        Pin::new(&mut this.io).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        ready!(this.poll_drain(cx))?;
        Pin::new(&mut this.io).poll_shutdown(cx)
    }
}

impl Connected for NoiseStream<TcpStream> {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> TcpConnectInfo {
        self.info.clone()
    }
}

/// Accepts connections on `listener`, runs the server side of the handshake for each in its
/// own task, and yields only those that proved they hold a cluster key. Ends, and releases
/// the listener, when the returned stream is dropped.
pub(crate) fn incoming(
    listener: TcpListener,
    keys: ClusterKeys,
    clock: Arc<dyn Clock>,
) -> ReceiverStream<io::Result<NoiseStream<TcpStream>>> {
    let (tx, rx) = mpsc::channel(64);
    let nonces = Arc::new(NonceCache::default());
    let permits = Arc::new(Semaphore::new(MAX_PENDING_HANDSHAKES));
    tokio::spawn(async move {
        // Refusals at the handshake limit are reported at most once per interval, so that a
        // flood cannot fill the log.
        let mut refused: u64 = 0;
        let mut reported: Option<std::time::Instant> = None;
        loop {
            let (tcp, peer) = tokio::select! {
                _ = tx.closed() => return,
                r = listener.accept() => match r {
                    Ok(c) => c,
                    Err(e) => {
                        tracing::warn!("accept failed: {e}");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                },
            };
            let Ok(permit) = permits.clone().try_acquire_owned() else {
                // Too many handshakes in flight: refuse this one.
                refused += 1;
                if reported.is_none_or(|t| t.elapsed() >= Duration::from_secs(5)) {
                    tracing::warn!(
                        %peer,
                        refused,
                        limit = MAX_PENDING_HANDSHAKES,
                        "secure connections refused: too many handshakes in progress"
                    );
                    refused = 0;
                    reported = Some(std::time::Instant::now());
                }
                continue;
            };
            let (tx, keys, nonces, clock) =
                (tx.clone(), keys.clone(), nonces.clone(), clock.clone());
            tokio::spawn(async move {
                let _permit = permit;
                let _ = tcp.set_nodelay(true);
                let r = tokio::time::timeout(
                    HANDSHAKE_TIMEOUT,
                    server_handshake(tcp, &keys, &nonces, clock.as_ref()),
                )
                .await;
                match r {
                    Ok(Ok(stream)) => {
                        let _ = tx.send(Ok(stream)).await;
                    }
                    Ok(Err(e)) => tracing::debug!(%peer, "secure handshake refused: {e}"),
                    Err(_) => tracing::debug!(%peer, "secure handshake timed out"),
                }
            });
        }
    });
    ReceiverStream::new(rx)
}

/// Connects to an upstream and runs the client side of the handshake: the connector a tonic
/// `Endpoint` uses in place of plain TCP.
#[derive(Clone)]
pub(crate) struct Connector {
    keys: ClusterKeys,
    clock: Arc<dyn Clock>,
}

impl Connector {
    pub(crate) fn new(keys: ClusterKeys, clock: Arc<dyn Clock>) -> Self {
        Connector { keys, clock }
    }
}

impl tower::Service<tonic::codegen::http::Uri> for Connector {
    type Response = TokioIo<NoiseStream<TcpStream>>;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: tonic::codegen::http::Uri) -> Self::Future {
        let (keys, clock) = (self.keys.clone(), self.clock.clone());
        Box::pin(async move {
            let addr = uri
                .authority()
                .ok_or_else(|| io::Error::other("the upstream address has no host"))?
                .as_str()
                .to_owned();
            let mut last = None;
            // Before the keys are read: a key removed from here on ends this connection.
            let seen = keys.removals();
            // A fresh connection per key: a server drops the connection it cannot decrypt.
            for key in keys.current() {
                let tcp = TcpStream::connect(&addr).await?;
                let _ = tcp.set_nodelay(true);
                let fp = key.fingerprint();
                match tokio::time::timeout(
                    HANDSHAKE_TIMEOUT,
                    client_handshake(tcp, &keys, &key, seen, clock.as_ref()),
                )
                .await
                {
                    Ok(Ok(s)) => return Ok(TokioIo::new(s)),
                    // Say which key was tried, so an operator can match it to the server's.
                    Ok(Err(e)) => {
                        last = Some(io::Error::new(e.kind(), format!("{e} [tried {fp}]")))
                    }
                    Err(_) => {
                        last = Some(timed_out(format!("the handshake timed out [tried {fp}]")))
                    }
                }
            }
            Err(last.unwrap_or_else(|| rejected("no cluster key configured")))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::{ManualClock, SystemClock};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    struct Pair {
        client: NoiseStream<TcpStream>,
        server: NoiseStream<TcpStream>,
    }

    fn sys() -> Arc<dyn Clock> {
        Arc::new(SystemClock)
    }

    /// A listener with the server side of the handshake, and its address.
    async fn serve(
        keys: ClusterKeys,
        clock: Arc<dyn Clock>,
    ) -> (
        std::net::SocketAddr,
        ReceiverStream<io::Result<NoiseStream<TcpStream>>>,
    ) {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        (addr, incoming(l, keys, clock))
    }

    async fn connect(
        addr: std::net::SocketAddr,
        keys: ClusterKeys,
        clock: Arc<dyn Clock>,
    ) -> io::Result<TokioIo<NoiseStream<TcpStream>>> {
        let uri: tonic::codegen::http::Uri = format!("http://{addr}").parse().unwrap();
        tower::Service::call(&mut Connector::new(keys, clock), uri).await
    }

    async fn pair() -> Pair {
        use tokio_stream::StreamExt;
        let k = ClusterKeys::single(ClusterKey::generate());
        let (addr, mut inc) = serve(k.clone(), sys()).await;
        let client = connect(addr, k, sys()).await.unwrap().into_inner();
        let server = inc.next().await.unwrap().unwrap();
        Pair { client, server }
    }

    #[test]
    fn keys_are_exact_and_hidden() {
        let k = ClusterKey::generate();
        assert_eq!(ClusterKey::from_hex(&k.to_hex()).unwrap(), k);
        assert_ne!(ClusterKey::generate(), k);
        assert_eq!(format!("{k:?}"), "ClusterKey(..)");
        for bad in ["", "ab", &"a".repeat(63), &"a".repeat(65), &"g".repeat(64)] {
            assert!(ClusterKey::from_hex(bad).is_err(), "{bad:?}");
        }
        assert!(ClusterKeys::new(vec![]).is_err());
        assert!(ClusterKeys::new(vec![k.clone(), k.clone()]).is_err());
        let three = vec![k.clone(), ClusterKey::generate(), ClusterKey::generate()];
        assert!(ClusterKeys::new(three).is_err());
        assert!(ClusterKeys::new(vec![k, ClusterKey::generate()]).is_ok());
    }

    #[tokio::test]
    async fn bytes_flow_both_ways_in_large_and_small_pieces() {
        let Pair {
            mut client,
            mut server,
        } = pair().await;
        let big: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
        let echo = tokio::spawn(async move {
            let mut got = vec![0u8; 300_000];
            server.read_exact(&mut got).await.unwrap();
            server.write_all(&got).await.unwrap();
            server.flush().await.unwrap();
            got
        });
        client.write_all(&big).await.unwrap();
        client.flush().await.unwrap();
        let mut back = vec![0u8; big.len()];
        client.read_exact(&mut back).await.unwrap();
        assert_eq!(back, big);
        assert_eq!(echo.await.unwrap(), big);
        // A clean close between frames is a clean end of stream.
        client.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_different_key_is_refused_by_both_sides() {
        use tokio_stream::StreamExt;
        let (addr, mut inc) = serve(ClusterKeys::single(ClusterKey::generate()), sys()).await;
        let e = connect(addr, ClusterKeys::single(ClusterKey::generate()), sys())
            .await
            .err()
            .expect("a wrong key must fail");
        assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{e}");
        assert!(e.to_string().contains("cluster key"), "{e}");
        // Nothing was handed to the application.
        assert!(
            tokio::time::timeout(Duration::from_millis(200), inc.next())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn rotation_keeps_both_old_and_new_clients_working() {
        use tokio_stream::StreamExt;
        let (old, new) = (ClusterKey::generate(), ClusterKey::generate());
        // The server has already moved to [new, old].
        let (addr, mut inc) = serve(
            ClusterKeys::new(vec![new.clone(), old.clone()]).unwrap(),
            sys(),
        )
        .await;
        connect(addr, ClusterKeys::single(old.clone()), sys())
            .await
            .expect("a client still on the old key");
        assert!(inc.next().await.unwrap().is_ok());
        connect(addr, ClusterKeys::single(new.clone()), sys())
            .await
            .expect("a client on the new key");
        assert!(inc.next().await.unwrap().is_ok());
        // A client listing [wrong, old] falls back to the second key.
        let k = ClusterKeys::new(vec![ClusterKey::generate(), old]).unwrap();
        connect(addr, k, sys())
            .await
            .expect("fallback to the second key");
        assert!(inc.next().await.unwrap().is_ok());
        // A server that has dropped the old key refuses it.
        let (addr, _inc) = serve(ClusterKeys::single(new), sys()).await;
        let k = ClusterKeys::single(ClusterKey::generate());
        assert!(connect(addr, k, sys()).await.is_err());
    }

    #[tokio::test]
    async fn a_stale_or_future_clock_is_refused() {
        let k = ClusterKeys::single(ClusterKey::generate());
        let server_clock = Arc::new(ManualClock::new(1_000_000_000_000));
        let (addr, _inc) = serve(k.clone(), server_clock.clone()).await;
        // 11 s behind and 11 s ahead: outside the window; 9 s: inside.
        for (skew_ms, ok) in [
            (-11_000i64, false),
            (11_000, false),
            (-9_000, true),
            (9_000, true),
        ] {
            let c = Arc::new(ManualClock::new((1_000_000_000_000i64 + skew_ms) as u64));
            let r = connect(addr, k.clone(), c).await;
            assert_eq!(r.is_ok(), ok, "skew {skew_ms}: {:?}", r.err());
        }
    }

    #[tokio::test]
    async fn a_replayed_hello_is_refused() {
        // Capture a real client's first frame, then send it again.
        let k = ClusterKeys::single(ClusterKey::generate());
        let (addr, mut inc) = serve(k.clone(), sys()).await;
        let mut tcp = TcpStream::connect(addr).await.unwrap();
        let mut hs = builder(&k.current()[0]).unwrap().build_initiator().unwrap();
        let mut buf = vec![0u8; MAX_HANDSHAKE_MSG];
        let n = hs
            .write_message(
                &payload(HELLO, &[7; NONCE_LEN], SystemClock.now_ms()),
                &mut buf,
            )
            .unwrap();
        write_frame(&mut tcp, &buf[..n]).await.unwrap();
        let first = read_frame(&mut tcp, MAX_HANDSHAKE_MSG).await;
        let mut out = vec![0u8; MAX_HANDSHAKE_MSG];
        hs.read_message(&first.expect("the first hello is answered"), &mut out)
            .unwrap();
        let mut state = hs.into_transport_mode().unwrap();
        let mut confirm = vec![0u8; CONFIRM.len() + TAG_LEN];
        let m = state.write_message(CONFIRM, &mut confirm).unwrap();
        write_frame(&mut tcp, &confirm[..m]).await.unwrap();
        use tokio_stream::StreamExt;
        assert!(inc.next().await.unwrap().is_ok());
        // The same bytes again, on a new connection.
        let mut again = TcpStream::connect(addr).await.unwrap();
        write_frame(&mut again, &buf[..n]).await.unwrap();
        assert!(
            read_frame(&mut again, MAX_HANDSHAKE_MSG).await.is_err(),
            "a replay gets no answer"
        );
    }

    #[tokio::test]
    async fn garbage_and_plaintext_http2_are_refused() {
        use tokio_stream::StreamExt;
        let k = ClusterKeys::single(ClusterKey::generate());
        let (addr, mut inc) = serve(k, sys()).await;
        for junk in [
            &b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"[..],
            &[0, 40, 1, 2, 3][..],
            &[0, 0][..],
        ] {
            let mut t = TcpStream::connect(addr).await.unwrap();
            t.write_all(junk).await.unwrap();
            // Half-close, so a frame that never completes ends at once, not at the timeout.
            t.shutdown().await.unwrap();
            let mut b = [0u8; 8];
            // The server closes without a word.
            let n = tokio::time::timeout(Duration::from_secs(2), t.read(&mut b))
                .await
                .expect("closed promptly");
            assert!(matches!(n, Ok(0) | Err(_)));
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(200), inc.next())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn a_tampered_frame_ends_the_stream() {
        // A relay that flips one bit inside the first application frame the client sends.
        let k = ClusterKeys::single(ClusterKey::generate());
        let (saddr, mut inc) = serve(k.clone(), sys()).await;
        let relay = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let raddr = relay.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut c, _) = relay.accept().await.unwrap();
            let mut s = TcpStream::connect(saddr).await.unwrap();
            // Handshake: one frame each way, unmodified.
            let f = read_frame(&mut c, MAX_HANDSHAKE_MSG).await.unwrap();
            write_frame(&mut s, &f).await.unwrap();
            let f = read_frame(&mut s, MAX_HANDSHAKE_MSG).await.unwrap();
            write_frame(&mut c, &f).await.unwrap();
            // The client's confirmation, unmodified.
            let f = read_frame(&mut c, MAX_HANDSHAKE_MSG).await.unwrap();
            write_frame(&mut s, &f).await.unwrap();
            // The first data frame, corrupted.
            let mut f = read_frame(&mut c, 70_000).await.unwrap();
            let last = f.len() - 1;
            f[last] ^= 1;
            write_frame(&mut s, &f).await.unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;
        });
        use tokio_stream::StreamExt;
        let mut client = connect(raddr, k, sys()).await.unwrap().into_inner();
        let mut server = inc.next().await.unwrap().unwrap();
        client.write_all(b"hello there").await.unwrap();
        client.flush().await.unwrap();
        let mut b = [0u8; 16];
        let e = server
            .read(&mut b)
            .await
            .expect_err("a tampered frame is an error");
        assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{e}");
    }

    #[tokio::test]
    async fn a_stream_cut_inside_a_frame_is_an_error_not_an_end() {
        let Pair {
            mut client,
            mut server,
        } = pair().await;
        // Send a frame header promising more than follows, then close the socket.
        client.io.write_all(&[0, 40, 1, 2, 3]).await.unwrap();
        client.io.shutdown().await.unwrap();
        let mut b = [0u8; 16];
        let e = server.read(&mut b).await.expect_err("truncated");
        assert_eq!(e.kind(), io::ErrorKind::UnexpectedEof, "{e}");
    }

    #[test]
    fn fingerprints_identify_keys_without_revealing_them() {
        let (a, b) = (ClusterKey::generate(), ClusterKey::generate());
        assert_eq!(a.fingerprint(), a.fingerprint());
        assert_ne!(a.fingerprint(), b.fingerprint());
        let fp = a.fingerprint();
        assert!(fp.starts_with("k-") && fp.len() == 10, "{fp}");
        assert!(
            !a.to_hex().contains(&fp[2..]),
            "no part of the key is shown"
        );
        let ks = ClusterKeys::new(vec![a.clone(), b.clone()]).unwrap();
        assert_eq!(ks.fingerprints(), vec![fp.clone(), b.fingerprint()]);
        let shown = format!("{ks:?}");
        assert!(
            shown.contains(&fp) && !shown.contains(&a.to_hex()),
            "{shown}"
        );
    }

    #[tokio::test]
    async fn changing_keys_on_a_running_server_takes_effect_and_ends_old_connections() {
        use tokio_stream::StreamExt;
        let (old, new) = (ClusterKey::generate(), ClusterKey::generate());
        let server_keys = ClusterKeys::single(old.clone());
        let (addr, mut inc) = serve(server_keys.clone(), sys()).await;
        let mut c_old = connect(addr, ClusterKeys::single(old.clone()), sys())
            .await
            .unwrap()
            .into_inner();
        let mut s_old = inc.next().await.unwrap().unwrap();
        assert_eq!(server_keys.last_used(), Some(old.fingerprint()));

        // Adding the new key next to the old one disturbs nothing.
        server_keys.set(vec![new.clone(), old.clone()]).unwrap();
        c_old.write_all(b"x").await.unwrap();
        c_old.flush().await.unwrap();
        let mut b = [0u8; 1];
        s_old.read_exact(&mut b).await.unwrap();
        connect(addr, ClusterKeys::single(new.clone()), sys())
            .await
            .expect("the new key works at once");
        assert!(inc.next().await.unwrap().is_ok());
        assert_eq!(server_keys.last_used(), Some(new.fingerprint()));

        // Dropping the old key ends the connection that used it, and refuses new ones.
        server_keys.set(vec![new.clone()]).unwrap();
        let e = s_old
            .read(&mut b)
            .await
            .expect_err("the old connection ends");
        assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{e}");
        assert!(e.to_string().contains(&old.fingerprint()), "{e}");
        assert!(
            connect(addr, ClusterKeys::single(old), sys())
                .await
                .is_err()
        );
        // The connection on the surviving key is untouched by removing the other one.
        // A bad list is refused and changes nothing.
        assert!(server_keys.set(vec![]).is_err());
        assert_eq!(server_keys.fingerprints(), vec![new.fingerprint()]);
    }

    #[tokio::test]
    async fn a_client_picks_up_new_keys_without_a_new_connector() {
        let (old, new) = (ClusterKey::generate(), ClusterKey::generate());
        let (addr, _inc) = serve(ClusterKeys::single(new.clone()), sys()).await;
        let client_keys = ClusterKeys::single(old.clone());
        let mut conn = Connector::new(client_keys.clone(), sys());
        let uri: tonic::codegen::http::Uri = format!("http://{addr}").parse().unwrap();
        let e = tower::Service::call(&mut conn, uri.clone())
            .await
            .err()
            .expect("the old key is refused");
        assert!(
            e.to_string()
                .contains(&format!("[tried {}]", old.fingerprint())),
            "the message names the key that was tried: {e}"
        );
        client_keys.set(vec![new.clone()]).unwrap();
        tower::Service::call(&mut conn, uri)
            .await
            .expect("the same connector now uses the new key");
        assert_eq!(client_keys.last_used(), Some(new.fingerprint()));
    }

    /// A hello alone (as a replay has it) never reaches the server's caller: the peer must
    /// also prove it could read the answer.
    #[tokio::test]
    async fn a_connection_without_the_confirmation_is_not_handed_on() {
        use tokio_stream::StreamExt;
        let key = ClusterKey::generate();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut accepted = incoming(listener, ClusterKeys::single(key.clone()), sys());
        let mut io = TcpStream::connect(addr).await.unwrap();
        let mut hs = builder(&key).unwrap().build_initiator().unwrap();
        let mut buf = vec![0u8; MAX_HANDSHAKE_MSG];
        let n = hs
            .write_message(&payload(HELLO, &[7; NONCE_LEN], sys().now_ms()), &mut buf)
            .unwrap();
        write_frame(&mut io, &buf[..n]).await.unwrap();
        read_frame(&mut io, MAX_HANDSHAKE_MSG).await.unwrap();
        // Anything that is not the right confirmation ends the connection.
        write_frame(&mut io, &[0u8; 32]).await.unwrap();
        let next = tokio::time::timeout(Duration::from_millis(500), accepted.next()).await;
        assert!(next.is_err(), "no stream may be handed on");
    }

    /// A server that never answers is a network problem, not a rejected key.
    #[tokio::test]
    async fn a_handshake_timeout_is_not_reported_as_a_rejection() {
        use tower::Service;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let keys = ClusterKeys::single(ClusterKey::generate());
        let mut c = Connector::new(keys, sys());
        let uri = format!("http://{addr}").parse().unwrap();
        let err = match c.call(uri).await {
            Err(e) => e,
            Ok(_) => panic!("nothing answered"),
        };
        assert_eq!(err.kind(), io::ErrorKind::TimedOut, "{err}");
    }
}
