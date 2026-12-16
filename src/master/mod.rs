//! The writable master node.

mod committer;
mod pending;
mod maintenance;
mod reaper;
mod source;
mod write_concern;
pub(crate) mod writer;

pub use pending::PendingWrite;
pub use reaper::ReapStats;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::codec::validate_cf_name;
use crate::config::{MasterConfig, WriteConcern};
use crate::error::Error;
use crate::error::Result;
use crate::log::{EntryIter, LogApi};
use crate::read::{ReadApi, ReadSnapshot};
use crate::server::ServerHandle;
use crate::server::replicas::ReplicaStatus;
use crate::store::Store;
use crate::store::meta::{self, key};
use crate::store::read::DbIter;
use crate::types::{
    Batch, CfSpec, DbIdentity, Direction, EpochStart, IterMode, Op, Precondition, Retry, Role, Seq,
    Update, ValueMeta, expire_at,
};
use writer::Inner;

/// The single writable node. Every write is one fsynced log entry.
///
/// # Read-modify-write
///
/// Optimistic concurrency is built in: read a value with its `write_seq`
/// ([`get_with_meta`](ReadApi::get_with_meta)), compute with no lock held, and commit with
/// [`write_if`](Self::write_if), which fails with `Error::Conflict` if the key changed.
/// [`update`](Self::update) is that loop, with backoff, for one key. A plain `get` followed
/// by a plain `put` is not protected: **another writer can change the key in between, and
/// that change will be lost.** There is no merge. See DESIGN.md §5.1.
///
/// # Closing
///
/// Dropping the `Master` (or calling [`shutdown`](Self::shutdown)) releases the database once
/// no maintenance tick is running. Any [`ReadSnapshot`] still alive keeps the database open,
/// and its directory LOCK held, until that snapshot is dropped.
pub struct Master {
    inner: Arc<Inner>,
    task: Option<JoinHandle<()>>,
    server: Option<ServerHandle>,
}

impl Master {
    /// Opens or creates a master database. Must be called within a tokio runtime.
    ///
    /// Every open of an existing database starts a new epoch (a fresh nonce, starting at
    /// `last_seq + 1`) before the replication port opens: within one epoch there is exactly
    /// one writer process, so two histories can only differ from an epoch's start on, and a
    /// database restored from a backup is told apart from the history its replicas followed
    /// (DESIGN.md §13). Replicas continue across the restart with `EPOCH_ADVANCED`.
    pub async fn open(cfg: MasterConfig) -> Result<Self> {
        Self::open_with(cfg, true).await
    }

    /// Opens a database that a promotion just turned into a master: the promotion already
    /// started its epoch.
    pub(crate) async fn open_promoted(cfg: MasterConfig) -> Result<Self> {
        Self::open_with(cfg, false).await
    }

    async fn open_with(cfg: MasterConfig, new_epoch: bool) -> Result<Self> {
        cfg.validate()?;
        let (store, meta) = Store::open(&cfg.path, Role::Master, cfg.rocksdb.clone())?;
        let mut fresh = false;
        let (identity, history) = match meta.identity {
            Some(id) if !meta.epoch_history.is_empty() => (id, meta.epoch_history),
            Some(_) => {
                return Err(crate::Error::corrupt(
                    "origin_identity without epoch_history in __meta",
                ));
            }
            None => {
                let id = DbIdentity {
                    db_uuid: uuid::Uuid::new_v4(),
                    epoch: 1,
                };
                let history = vec![EpochStart::fresh(1, 1)];
                store.write_meta(
                    &[
                        (key::ORIGIN_IDENTITY, &meta::encode_identity(&id)),
                        (key::EPOCH_HISTORY, &meta::encode_epoch_history(&history)),
                    ],
                    true,
                )?;
                fresh = true;
                (id, history)
            }
        };
        let inner = Inner::new(store, cfg, meta.last_ts, identity, history);
        if new_epoch && !fresh {
            inner.bump_epoch()?;
        }
        // The new epoch above starts before the replication port opens (DESIGN.md §13).
        let server =
            crate::server::start_for(&inner, inner.cfg.serve.clone(), inner.replicas.clone())
                .await?;
        let task = maintenance::spawn(&inner);
        Ok(Master {
            inner,
            task: Some(task),
            server,
        })
    }

    /// The seq of the last committed entry (the same as `LogApi::last_seq`, without the
    /// import).
    pub fn last_seq(&self) -> Seq {
        self.inner.store.position().last_seq
    }

    /// Waits until at least `n` direct replicas are in sync (see [`replicas`](Self::replicas)),
    /// for example before writes with `min_insync_replicas = n`. `Err(Timeout)` after
    /// `timeout`; `Err(Config)` if `n > 0` and this master does not serve replication.
    pub async fn wait_in_sync(&self, n: usize, timeout: Duration) -> Result<()> {
        if n == 0 {
            return Ok(());
        }
        if self.server.is_none() {
            return Err(crate::Error::Config(
                "this master does not serve replication".into(),
            ));
        }
        let wait = async {
            loop {
                if self.replicas().iter().filter(|r| r.in_sync).count() >= n {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(timeout, wait)
            .await
            .map_err(|_| crate::Error::Timeout)
    }

    /// The origin identity (`db_uuid` and current epoch) stamped on every entry.
    pub fn identity(&self) -> DbIdentity {
        self.inner.identity()
    }

    /// One `{epoch, start_seq, nonce}` record per epoch, oldest first (PROTOCOL.md §5.5).
    pub fn epoch_history(&self) -> Vec<EpochStart> {
        self.inner.epoch_history()
    }

    /// Writes `value` under `key`, replacing any value and clearing any TTL.
    ///
    /// This is an absolute write. It is **not** safe to compute `value` from a previous
    /// [`get`](Self::get) without holding an application lock around both calls; see the
    /// [type-level docs](Self#read-modify-write).
    ///
    /// Blocks until the entry is fsynced. Async callers should use `spawn_blocking`.
    ///
    /// With a configured `MasterConfig::write_concern` it also waits for in-sync
    /// acknowledgements and can return `NotEnoughReplicas` or `AckTimeout` (an `AckTimeout` does
    /// not undo the write; see [`write_with`](Self::write_with)).
    pub fn put(&self, cf: &str, key: &[u8], value: &[u8]) -> Result<Seq> {
        let op = Op::Put {
            cf: cf.into(),
            key: key.into(),
            value: value.into(),
            expire_at_ms: None,
        };
        self.inner
            .commit_with(&self.inner.cfg.write_concern, |_| Ok(vec![op]))
    }

    /// Like [`put`](Self::put), with an expiry of commit time + `ttl`. Expired values are
    /// hidden from reads at once and deleted by the reaper later.
    ///
    /// Blocks until the entry is fsynced. Async callers should use `spawn_blocking`.
    ///
    /// With a configured `MasterConfig::write_concern` it also waits for in-sync
    /// acknowledgements and can return `NotEnoughReplicas` or `AckTimeout` (an `AckTimeout` does
    /// not undo the write; see [`write_with`](Self::write_with)).
    pub fn put_with_ttl(&self, cf: &str, key: &[u8], value: &[u8], ttl: Duration) -> Result<Seq> {
        let (cf, key, value) = (cf.to_string(), key.to_vec(), value.to_vec());
        self.inner.commit_with(&self.inner.cfg.write_concern, move |ts| {
            Ok(vec![Op::Put {
                cf,
                key,
                value,
                expire_at_ms: Some(expire_at(ts, ttl)),
            }])
        })
    }

    /// Deletes `key`. A no-op delete is still logged as an entry.
    ///
    /// Blocks until the entry is fsynced. Async callers should use `spawn_blocking`.
    ///
    /// With a configured `MasterConfig::write_concern` it also waits for in-sync
    /// acknowledgements and can return `NotEnoughReplicas` or `AckTimeout` (an `AckTimeout` does
    /// not undo the write; see [`write_with`](Self::write_with)).
    pub fn delete(&self, cf: &str, key: &[u8]) -> Result<Seq> {
        let op = Op::Delete {
            cf: cf.into(),
            key: key.into(),
        };
        self.inner
            .commit_with(&self.inner.cfg.write_concern, |_| Ok(vec![op]))
    }

    /// Deletes keys in `[start, end)` under the CF's comparator. `start` must sort before `end`.
    ///
    /// Blocks until the entry is fsynced. Async callers should use `spawn_blocking`.
    ///
    /// With a configured `MasterConfig::write_concern` it also waits for in-sync
    /// acknowledgements and can return `NotEnoughReplicas` or `AckTimeout` (an `AckTimeout` does
    /// not undo the write; see [`write_with`](Self::write_with)).
    pub fn delete_range(&self, cf: &str, start: &[u8], end: &[u8]) -> Result<Seq> {
        let op = Op::DeleteRange {
            cf: cf.into(),
            start: start.into(),
            end: end.into(),
        };
        self.inner
            .commit_with(&self.inner.cfg.write_concern, |_| Ok(vec![op]))
    }

    /// Commits all operations in `batch` atomically, as one log entry.
    ///
    /// A batch is not a transaction over reads: values computed from earlier reads can be
    /// stale by the time the batch commits unless the application holds its own lock; see
    /// the [type-level docs](Self#read-modify-write).
    ///
    /// Blocks until the entry is fsynced. Async callers should use `spawn_blocking`.
    ///
    /// With a configured `MasterConfig::write_concern` it also waits for in-sync
    /// acknowledgements and can return `NotEnoughReplicas` or `AckTimeout` (an `AckTimeout` does
    /// not undo the write; see [`write_with`](Self::write_with)).
    pub fn write(&self, batch: Batch) -> Result<Seq> {
        self.inner
            .commit_with(&self.inner.cfg.write_concern, |ts| Ok(batch.into_ops(ts)))
    }

    /// Queues `batch` and returns a [`PendingWrite`] **before the entry is durable**: the call
    /// waits only until the entry has its seq (microseconds, or about one fsync if the
    /// pipeline is full), not for the disk. Write as many entries as you like this way, then
    /// [`wait`](PendingWrite::wait) on the **last** handle (a disk-full or I/O failure shows
    /// up there, as `CommitFailed`, never at this call): entries become durable in seq
    /// order, so that waits for all of them, and the writes share fsyncs.
    ///
    /// Until a wait succeeds the entry is **provisional**: not visible to reads, not
    /// replicated, and lost if the process dies first (and, after a failed commit, the seq
    /// may go to another entry; check by value). A write that fails validation (`NoSuchCf`,
    /// `EntryTooLarge`, ...) fails here and gets no seq. No write concern applies; see
    /// [`PendingWrite::wait_with`]. Dropping the `Master` (or `shutdown`) flushes what was
    /// handed out.
    ///
    /// The read-modify-write caveat of [`write`](Self::write) applies unchanged. Async code
    /// should use [`write_nowait_async`](Self::write_nowait_async).
    pub fn write_nowait(&self, batch: Batch) -> Result<PendingWrite> {
        let seq = self
            .inner
            .submit_nowait(Vec::new(), Box::new(|ts| Ok(batch.into_ops(ts))))?;
        Ok(PendingWrite::new(seq, &self.inner))
    }

    /// [`write_nowait`](Self::write_nowait), awaiting the seq instead of blocking for it.
    pub async fn write_nowait_async(&self, batch: Batch) -> Result<PendingWrite> {
        let seq = self
            .inner
            .submit_nowait_async(Vec::new(), Box::new(|ts| Ok(batch.into_ops(ts))))
            .await?;
        Ok(PendingWrite::new(seq, &self.inner))
    }

    /// [`write_nowait`](Self::write_nowait) for one put.
    pub fn put_nowait(&self, cf: &str, key: &[u8], value: &[u8]) -> Result<PendingWrite> {
        let mut b = Batch::new();
        b.put(cf, key, value);
        self.write_nowait(b)
    }

    /// [`put_nowait`](Self::put_nowait), awaiting the seq.
    pub async fn put_nowait_async(
        &self,
        cf: &str,
        key: &[u8],
        value: &[u8],
    ) -> Result<PendingWrite> {
        let mut b = Batch::new();
        b.put(cf, key, value);
        self.write_nowait_async(b).await
    }

    /// [`write_nowait`](Self::write_nowait) for one delete.
    pub fn delete_nowait(&self, cf: &str, key: &[u8]) -> Result<PendingWrite> {
        let mut b = Batch::new();
        b.delete(cf, key);
        self.write_nowait(b)
    }

    /// [`delete_nowait`](Self::delete_nowait), awaiting the seq.
    pub async fn delete_nowait_async(&self, cf: &str, key: &[u8]) -> Result<PendingWrite> {
        let mut b = Batch::new();
        b.delete(cf, key);
        self.write_nowait_async(b).await
    }

    /// [`write_nowait`](Self::write_nowait) with preconditions (see
    /// [`write_if`](Self::write_if)). They also see entries that are handed out and not yet
    /// durable. A `Conflict` fails here and gets no seq. A precondition stamp is the
    /// [`seq`](PendingWrite::seq) of the write you build on.
    pub fn write_if_nowait(
        &self,
        batch: Batch,
        preconditions: &[Precondition],
    ) -> Result<PendingWrite> {
        let seq = self.inner.submit_nowait(
            preconditions.to_vec(),
            Box::new(|ts| Ok(batch.into_ops(ts))),
        )?;
        Ok(PendingWrite::new(seq, &self.inner))
    }

    /// [`write_if_nowait`](Self::write_if_nowait), awaiting the seq.
    pub async fn write_if_nowait_async(
        &self,
        batch: Batch,
        preconditions: &[Precondition],
    ) -> Result<PendingWrite> {
        let seq = self
            .inner
            .submit_nowait_async(
                preconditions.to_vec(),
                Box::new(|ts| Ok(batch.into_ops(ts))),
            )
            .await?;
        Ok(PendingWrite::new(seq, &self.inner))
    }

    /// Blocks until `seq` is durable. For a seq you only have as a number; a
    /// [`PendingWrite`] has [`wait`](PendingWrite::wait). `Err(CommitFailed)` if the commit
    /// failed first, `Err(WriterFenced)` if the writer was fenced or closed without a recorded
    /// cause, `Err(Config)` for a seq that was never handed out.
    pub fn wait_durable(&self, seq: Seq) -> Result<()> {
        self.inner
            .pipe
            .wait_durable(&self.inner.seq_tx.subscribe(), seq)
    }

    /// Like [`wait_durable`](Self::wait_durable), awaiting instead of blocking.
    pub async fn wait_durable_async(&self, seq: Seq) -> Result<()> {
        self.inner
            .pipe
            .wait_durable_async(self.inner.seq_tx.subscribe(), seq)
            .await
    }

    /// Like [`write`](Self::write), with an explicit write concern instead of
    /// `MasterConfig::write_concern`. With `min_insync_replicas = N > 0` it refuses with
    /// `NotEnoughReplicas` when fewer than N replicas are in sync (nothing written), and
    /// otherwise returns once N in-sync replicas acknowledged the entry. **On
    /// `Error::AckTimeout` the entry is committed and keeps replicating**; see
    /// [`WriteConcern`].
    ///
    /// The read-modify-write caveat of [`write`](Self::write) applies unchanged. Blocks while
    /// waiting for acknowledgements (without holding the writer lock); async callers should
    /// use `spawn_blocking`.
    pub fn write_with(&self, batch: Batch, concern: WriteConcern) -> Result<Seq> {
        self.inner
            .commit_with(&concern, |ts| Ok(batch.into_ops(ts)))
    }

    /// Like [`put`](Self::put), with an explicit write concern; see [`write_with`](Self::write_with).
    pub fn put_with(
        &self,
        cf: &str,
        key: &[u8],
        value: &[u8],
        concern: WriteConcern,
    ) -> Result<Seq> {
        let op = Op::Put {
            cf: cf.into(),
            key: key.into(),
            value: value.into(),
            expire_at_ms: None,
        };
        self.inner.commit_with(&concern, |_| Ok(vec![op]))
    }

    /// Like [`write`](Self::write), but commits only if every [`Precondition`] still holds,
    /// checked under the writer lock right before the commit: compare-and-set on the
    /// `write_seq` you read with [`get_with_meta`](ReadApi::get_with_meta). If one does not,
    /// fails with [`Error::Conflict`] and writes nothing (no seq consumed, writer not fenced).
    ///
    /// The lock is held only for the checks and the commit, so you may compute the batch for
    /// as long as you like (or across requests) between the read and this call. The preconditions
    /// may name several keys, which makes a multi-key read-modify-write atomic. Only the
    /// resulting absolute ops are logged; replicas never see the checks.
    pub fn write_if(&self, batch: Batch, preconditions: &[Precondition]) -> Result<Seq> {
        self.write_if_with(batch, preconditions, self.inner.cfg.write_concern)
    }

    /// Like [`write_if`](Self::write_if), with an explicit write concern; see
    /// [`write_with`](Self::write_with).
    pub fn write_if_with(
        &self,
        batch: Batch,
        preconditions: &[Precondition],
        concern: WriteConcern,
    ) -> Result<Seq> {
        self.inner
            .write_if(batch, preconditions.to_vec(), concern)
    }

    /// Read-modify-write of one key, optimistically: reads the value and its `write_seq`
    /// with no lock held, calls `f`, and commits what it returns with
    /// [`write_if`](Self::write_if) so that it lands only if the key is unchanged. On
    /// [`Error::Conflict`] it backs off and starts again, up to [`Retry::default`] attempts
    /// (see [`update_with`](Self::update_with)). Concurrent updates therefore lose nothing,
    /// and `f` never holds up other writers.
    ///
    /// `f` gets the current value (`None` if absent or expired) and its [`ValueMeta`], and
    /// returns an [`Update`]: one absolute `Put` or `Delete`, or [`Update::Skip`] to write
    /// nothing (then this returns `Ok(None)`, with no seq consumed). **`f` can run several
    /// times**, so it must be a pure function of its argument: no side effects.
    ///
    /// Async: `f` and the backoff sleeps run on the calling task, and the commit is awaited
    /// from the write pipeline, so no executor thread is held up (only a wait for replica
    /// acknowledgements uses tokio's blocking pool). Needs a tokio runtime. A write already
    /// queued still commits if the future is dropped.
    /// After `Error::AckTimeout` the entry stays committed (see [`put`](Self::put)); that
    /// error is returned, not retried.
    pub async fn update<F>(&self, cf: &str, key: &[u8], f: F) -> Result<Option<Seq>>
    where
        F: FnMut(Option<(Vec<u8>, ValueMeta)>) -> Update,
    {
        self.update_with(cf, key, Retry::default(), f).await
    }

    /// Like [`update`](Self::update), with an explicit retry policy. Returns the last
    /// `Error::Conflict` once `retry.max_attempts` attempts have all conflicted.
    pub async fn update_with<F>(
        &self,
        cf: &str,
        key: &[u8],
        retry: Retry,
        mut f: F,
    ) -> Result<Option<Seq>>
    where
        F: FnMut(Option<(Vec<u8>, ValueMeta)>) -> Update,
    {
        let attempts = retry.max_attempts.max(1);
        for attempt in 0..attempts {
            let current = self.get_with_meta(cf, key)?;
            let stamp = current.as_ref().map(|(_, m)| m.write_seq);
            let mut batch = Batch::new();
            match f(current) {
                Update::Skip => return Ok(None),
                Update::Put(v) => batch.put(cf, key, &v),
                Update::PutWithTtl(v, ttl) => batch.put_with_ttl(cf, key, &v, ttl),
                Update::Delete => batch.delete(cf, key),
            };
            let pre = vec![Precondition::unchanged(cf, key, stamp)];
            let committed = self
                .inner
                .write_if_async(batch, pre, self.inner.cfg.write_concern)
                .await;
            match committed {
                Ok(seq) => return Ok(Some(seq)),
                Err(Error::Conflict { .. }) if attempt + 1 < attempts => {
                    tokio::time::sleep(jittered_backoff(&retry, attempt)).await;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!("the last attempt returns")
    }

    /// Runs one reaper round now: logs `Delete`s for expired keys, in entries of at most
    /// `reaper.max_deletes_per_entry`, up to `reaper.max_deletes_per_round` deletes.
    pub fn reap_expired(&self) -> Result<ReapStats> {
        self.inner.reap_round()
    }

    /// Creates a column family. Fails with `AlreadyExists`, `InvalidCfName` or
    /// `UnknownComparator`. Logged as its own entry.
    ///
    /// Blocks until the entry is fsynced. Async callers should use `spawn_blocking`.
    ///
    /// **Exempt from `MasterConfig::write_concern`** (DESIGN.md §5.2): a CF operation carries
    /// no user data and converges once replicated, so it always commits asynchronously
    /// (fsynced on the master, no acks awaited). A fresh master configured with
    /// `min_insync_replicas = 1` can therefore create its CFs before any replica exists.
    pub fn create_cf(&self, spec: CfSpec) -> Result<Seq> {
        validate_cf_name(&spec.name)?;
        self.inner.commit_with(&WriteConcern::default(), |_| {
            Ok(vec![Op::CreateCf { spec }])
        })
    }

    /// Logically drops a column family. The physical drop is deferred while any snapshot or
    /// iterator still references it. Logged as its own entry.
    ///
    /// Blocks until the entry is fsynced. Async callers should use `spawn_blocking`.
    ///
    /// **Exempt from `MasterConfig::write_concern`**, like [`create_cf`](Self::create_cf).
    pub fn drop_cf(&self, name: &str) -> Result<Seq> {
        validate_cf_name(name)?;
        let op = Op::DropCf { name: name.into() };
        self.inner
            .commit_with(&WriteConcern::default(), |_| Ok(vec![op]))
    }

    /// Reads the current value of `key`, or `None` if absent or expired.
    ///
    /// The value can change as soon as this returns. To update a key based on its current
    /// value, hold an application lock around get → compute → put; see the
    /// [type-level docs](Self#read-modify-write).
    pub fn get(&self, cf: &str, key: &[u8]) -> Result<Option<Vec<u8>>> {
        ReadApi::get(self, cf, key)
    }

    /// A RocksDB property (for example `rocksdb.estimate-num-keys`). `cf = None` is
    /// DB-wide; `Some(name)` is a user column family. `Ok(None)` when RocksDB does not know
    /// the property. Internal column families (`__` prefix) and unknown or dropped ones are
    /// [`crate::Error::NoSuchCf`]. Read-only; never affects replication.
    pub fn property(&self, cf: Option<&str>, name: &str) -> Result<Option<String>> {
        Ok(match self.inner.store.property(cf, name, false)? {
            Some(crate::store::Prop::Text(s)) => Some(s),
            _ => None,
        })
    }

    /// Like [`property`](Self::property) for integer-valued properties.
    pub fn property_int(&self, cf: Option<&str>, name: &str) -> Result<Option<u64>> {
        Ok(match self.inner.store.property(cf, name, true)? {
            Some(crate::store::Prop::Int(n)) => Some(n),
            _ => None,
        })
    }

    /// A consistent point-in-time view; "now" for TTL is fixed when it is taken. Holding it
    /// keeps dropped column families on disk and the database open (see [`Master`] docs).
    pub fn snapshot(&self) -> Result<ReadSnapshot> {
        self.inner.store.read_snapshot(self.inner.now_ms())
    }

    /// Starts a new epoch (same db_uuid; seq continues). Use after restoring from a backup.
    pub fn bump_epoch(&self) -> Result<DbIdentity> {
        self.inner.bump_epoch()
    }

    /// The directory this master runs on.
    pub(crate) fn path(&self) -> &std::path::Path {
        &self.inner.cfg.path
    }

    /// The master as a replication source, for server tests.
    #[cfg(test)]
    pub(crate) fn log_source(&self) -> Arc<dyn crate::source::LogSource> {
        self.inner.clone()
    }

    /// Direct downstream replicas: what each was sent and acknowledged, its lag, and whether
    /// it is in sync. Empty when the master does not serve replication.
    pub fn replicas(&self) -> Vec<ReplicaStatus> {
        match &self.server {
            Some(s) => self.inner.replicas.status(
                &*self.inner,
                self.inner.now_ms(),
                s.replica_lag_time_max(),
            ),
            None => Vec::new(),
        }
    }

    /// The address the replication server listens on, if this master serves replication.
    pub fn serve_addr(&self) -> Option<SocketAddr> {
        self.server.as_ref().map(ServerHandle::addr)
    }

    /// The running replication server's state (unit tests of its surfaces).
    #[cfg(test)]
    pub(crate) fn server_state(&self) -> &Arc<crate::server::ServerState> {
        self.server.as_ref().expect("serving").state()
    }

    /// Whether [`demote`](Self::demote) would be allowed now: no entry was written since the
    /// promotion started (`last_seq <` the start of the first epoch the promotion added) and
    /// there is an earlier epoch to return to. Epochs that restarts of this master added after
    /// the promotion do not count: they are undone too. The record of the promotion stays after
    /// the first write, so a later epoch that is still empty (a restart after writes) is not
    /// demotable either: refused by default. `Err(Config)` says why not. The master keeps
    /// running either way.
    pub fn can_demote(&self) -> Result<()> {
        self.inner.store.check_demote()
    }

    /// Undoes a promotion of the wrong node (addendum §4): allowed only while no entry was
    /// written since the promotion started (restarts in between are undone too), so nothing is
    /// lost; once an entry was written, never again (see [`can_demote`](Self::can_demote)).
    /// Persists role = slave, restores the identity and epoch history from before the
    /// promotion, and opens the directory as a slave with `cfg` (`cfg.path` must be this
    /// master's path).
    ///
    /// Replicas that already followed the wrongly promoted master are refused by it with
    /// `STALE_EPOCH` after the demotion (they know the newer epoch) until they are repointed
    /// at the real master.
    ///
    /// **Refused by default:** when [`can_demote`](Self::can_demote) fails or `cfg.path`
    /// differs, the master is handed back untouched and still running
    /// ([`DemoteRefused::into_master`]). Only a failure after the master has started shutting
    /// down for the demotion loses the handle (`DemoteRefused::master` is `None`): an I/O
    /// error during shutdown, a `ReadSnapshot` that still holds the database (`Error::Config`;
    /// drop it and reopen the directory, which is unchanged, as the master), or a failure
    /// while rewriting it or opening the slave.
    pub async fn demote(
        self,
        cfg: crate::slave::SlaveConfig,
    ) -> Result<crate::slave::Slave, DemoteRefused> {
        let refusal = match self.can_demote() {
            Err(e) => Some(e),
            Ok(()) if cfg.path != self.inner.cfg.path => Some(crate::Error::Config(
                "SlaveConfig.path must be the master's path".into(),
            )),
            Ok(()) => None,
        };
        if let Some(error) = refusal {
            return Err(DemoteRefused {
                error,
                master: Some(Box::new(self)),
            });
        }
        let lost = |error| DemoteRefused {
            error,
            master: None,
        };
        let (path, tuning) = (cfg.path.clone(), cfg.rocksdb.clone());
        let db = Arc::downgrade(self.inner.store.db());
        self.shutdown().await.map_err(lost)?;
        if db.strong_count() > 0 {
            return Err(lost(crate::Error::Config(
                "a ReadSnapshot of this master is still open and keeps the database open; drop it first".into(),
            )));
        }
        crate::background::blocking(move || {
            let (store, _) = Store::open(&path, Role::Master, tuning)?;
            let identity = store.demote_to_slave()?;
            tracing::info!(epoch = identity.epoch, "master demoted to slave");
            Ok(())
        })
        .await
        .map_err(lost)?;
        crate::slave::Slave::open(cfg).await.map_err(lost)
    }

    /// [`shutdown`](Self::shutdown), then `Err(Config)` if a `ReadSnapshot` still holds the
    /// database (a role switch could not reopen the directory). Used by
    /// `Node::rejoin_as_slave`.
    pub(crate) async fn shutdown_released(self) -> Result<()> {
        let db = Arc::downgrade(self.inner.store.db());
        self.shutdown().await?;
        if db.strong_count() > 0 {
            return Err(crate::Error::Config(
                "a ReadSnapshot of this master is still open and keeps the database open; drop it first".into(),
            ));
        }
        Ok(())
    }

    /// Ends every replication stream with `SHUTTING_DOWN`, stops background work, and waits
    /// until the server and maintenance tasks are gone and every internal holder of the
    /// database has released it. `Err(Timeout)` if one still holds it after 10 s.
    ///
    /// `Ok` does not mean the database is closed: an outstanding [`ReadSnapshot`] (or an
    /// iterator borrowed from one) pins the database, and its directory LOCK, until it is
    /// dropped. Drop those first if the directory must be reopened at once.
    ///
    /// A bootstrap job or verify computation that cannot be stopped within 5 s makes this
    /// return `Err(Timeout)`; the rest of the shutdown still completes.
    pub async fn shutdown(mut self) -> Result<()> {
        // A server that could not stop its computations still lets the rest shut down, but
        // the result is an error: the database may still be referenced.
        let served = match self.server.take() {
            Some(server) => server.shutdown().await,
            None => Ok(()),
        };
        // Entries handed out by `*_nowait` and not yet flushed are committed first.
        let inner = self.inner.clone();
        let _ = tokio::task::spawn_blocking(move || inner.wait_idle()).await;
        self.inner.shutdown_tx.send_replace(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
        if crate::server::await_sole_owner(&self.inner, Duration::from_secs(10)).await {
            served
        } else {
            Err(crate::Error::Timeout)
        }
    }
}

#[cfg(test)]
impl Master {
    /// Waits until neither write pipeline thread holds the database, for tests that count
    /// references to it.
    pub(crate) async fn wait_pipeline_released(&self) {
        while self.inner.pipe.lock().holders > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }
}

impl Drop for Master {
    fn drop(&mut self) {
        // Entries handed out and not yet flushed are committed, and the pipeline threads let
        // go of the database, before this returns.
        self.inner.close_pipeline();
        self.inner.shutdown_tx.send_replace(true);
    }
}

/// A refused or failed [`Master::demote`]. `master` is the untouched, still-running master
/// for every refusal; it is `None` only when the demotion failed after the master had started
/// shutting down.
pub struct DemoteRefused {
    pub error: crate::Error,
    /// Boxed to keep the `Err` variant small.
    pub master: Option<Box<Master>>,
}

impl DemoteRefused {
    /// The master, still running, if the demotion was refused before it changed anything.
    pub fn into_master(self) -> Option<Master> {
        self.master.map(|m| *m)
    }

    /// The error and the master (if it was handed back), to keep the master while still
    /// propagating the error with `?`:
    ///
    /// ```no_run
    /// # use replicated_rocksdb::{Master, Result, Slave, SlaveConfig};
    /// # fn keep_serving(_: Option<Master>) {}
    /// # async fn f(master: Master, cfg: SlaveConfig) -> Result<Slave> {
    /// let slave = match master.demote(cfg).await {
    ///     Ok(slave) => slave,
    ///     Err(refused) => {
    ///         let (error, master) = refused.into_parts();
    ///         keep_serving(master);
    ///         return Err(error);
    ///     }
    /// };
    /// # Ok(slave) }
    /// ```
    pub fn into_parts(self) -> (crate::Error, Option<Master>) {
        (self.error, self.master.map(|m| *m))
    }
}

impl std::fmt::Debug for DemoteRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DemoteRefused")
            .field("error", &self.error)
            .field("master_returned", &self.master.is_some())
            .finish()
    }
}

impl std::fmt::Display for DemoteRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "demotion refused: {}", self.error)
    }
}

impl std::error::Error for DemoteRefused {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

impl ReadApi for Master {
    fn get_with_meta(&self, cf: &str, key: &[u8]) -> Result<Option<(Vec<u8>, ValueMeta)>> {
        self.inner.get_with_meta(cf, key)
    }

    fn multi_get(&self, cf: &str, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>> {
        // One CF lookup and one clock read for the whole call.
        let cf = self.inner.store.live_cf(cf)?;
        let ctx = self.inner.store.live_ctx(self.inner.now_ms());
        keys.iter()
            .map(|k| Ok(ctx.get(&cf, k)?.map(|(v, _)| v)))
            .collect()
    }

    fn iter(&self, cf: &str, mode: IterMode<'_>) -> Result<DbIter<'_>> {
        let cf = self.inner.store.live_cf(cf)?;
        self.inner
            .store
            .live_ctx(self.inner.now_ms())
            .iter(cf, mode, None)
    }

    fn prefix_iter(&self, cf: &str, prefix: &[u8]) -> Result<DbIter<'_>> {
        let cf = self.inner.store.live_cf(cf)?;
        self.inner.store.live_ctx(self.inner.now_ms()).iter(
            cf,
            IterMode::From(prefix, Direction::Forward),
            Some(prefix),
        )
    }

    fn list_cfs(&self) -> Vec<CfSpec> {
        self.inner
            .store
            .cfs
            .live_entries()
            .into_iter()
            .map(|e| e.spec)
            .collect()
    }
}

impl LogApi for Master {
    fn last_seq(&self) -> Seq {
        self.inner.store.position().last_seq
    }

    fn first_retained_seq(&self) -> Seq {
        self.inner.store.first_retained_seq()
    }

    fn entries_since(&self, seq: Seq) -> Result<EntryIter<'_>> {
        self.inner.store.entries_after(seq)
    }

    fn subscribe(&self) -> watch::Receiver<Seq> {
        self.inner.seq_tx.subscribe()
    }
}

const _: () = {
    fn assert<T: Send + Sync + 'static>() {}
    let _ = assert::<Master>;
    let _ = assert::<ReadSnapshot>;
};

impl Inner {
    /// The current value of `key` and its metadata; expired counts as absent.
    fn get_with_meta(&self, cf: &str, key: &[u8]) -> Result<Option<(Vec<u8>, ValueMeta)>> {
        let cf = self.store.live_cf(cf)?;
        self.store.live_ctx(self.now_ms()).get(&cf, key)
    }

    /// `Master::write_if_with`: queued for group commit with its preconditions, which the
    /// committer checks under the writer lock (also against earlier entries of its group).
    fn write_if(
        &self,
        batch: Batch,
        preconditions: Vec<Precondition>,
        concern: WriteConcern,
    ) -> Result<Seq> {
        self.commit_request(
            &concern,
            preconditions,
            Box::new(move |ts| Ok(batch.into_ops(ts))),
        )
    }

    /// Like [`write_if`](Self::write_if), awaiting the group commit instead of blocking. Only
    /// the wait for replica acknowledgements (if the concern asks for any) runs on the
    /// blocking pool.
    async fn write_if_async(
        self: &Arc<Self>,
        batch: Batch,
        preconditions: Vec<Precondition>,
        concern: WriteConcern,
    ) -> Result<Seq> {
        let build = Box::new(move |ts| Ok(batch.into_ops(ts)));
        let seq = self.submit_async(preconditions, build, &concern).await?;
        if concern.min_insync_replicas == 0 {
            return Ok(seq);
        }
        let this = self.clone();
        match tokio::task::spawn_blocking(move || this.await_acks(&concern, seq)).await {
            Ok(r) => r,
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(e) => Err(Error::Io(std::io::Error::other(e))),
        }
    }
}

/// A random duration in `[0, min(max_backoff, base * 2^attempt)]`. The randomness only has to
/// de-synchronise competing threads, so a clock-seeded xorshift is enough.
fn jittered_backoff(r: &Retry, attempt: u32) -> Duration {
    let cap = r
        .base
        .saturating_mul(1u32.checked_shl(attempt).unwrap_or(u32::MAX))
        .min(r.max_backoff);
    let mut x = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0x9E37_79B9, |d| d.subsec_nanos() as u64)
        ^ (u64::from(attempt) << 32)
        ^ {
            use std::hash::{Hash, Hasher};
            let mut h = std::collections::hash_map::DefaultHasher::new();
            std::thread::current().id().hash(&mut h);
            h.finish()
        };
    x |= 1; // xorshift must not start at zero
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    let nanos = u64::try_from(cap.as_nanos()).unwrap_or(u64::MAX).max(1);
    Duration::from_nanos(x % nanos)
}
