//! The writer state shared by the write pipeline (`committer`) and the entries that commit on
//! their own; every commit is fsynced (DESIGN.md §5).

use std::collections::VecDeque;
use std::sync::mpsc::Sender;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, RwLock};

use rocksdb::WriteBatch;
use tokio::sync::watch;

use crate::codec::encode_ops;
use crate::config::MasterConfig;
use crate::error::{Error, Result};
use crate::store::Store;
use crate::store::meta::{self, CF_META, key};
use crate::types::{DbIdentity, EpochStart, LogEntry, Op, Seq};

/// An entry that has its seq and has passed every check, and waits for the flusher to commit
/// it (DESIGN.md §5.0).
pub(crate) struct Ready {
    pub entry: LogEntry,
    pub ops: Vec<Op>,
    /// `__ttl_index` keys of its puts (master-local).
    pub ttl_keys: Vec<Vec<u8>>,
    pub size: usize,
    /// Told the outcome once the entry is durable; `None` for a write that asked only for its
    /// seq (`*_nowait`).
    pub waiter: Option<super::committer::Completion>,
}

pub(crate) struct PipeState {
    /// Seqs handed out, not yet committed, in seq order.
    pub ready: VecDeque<Ready>,
    /// The flusher took entries and is committing them.
    pub busy: bool,
    /// A commit failed: the seqs handed out and not yet durable will never be.
    pub fenced: bool,
    /// The last seq handed out.
    pub assigned: Seq,
    /// The master is gone: nothing more will become durable.
    pub closed: bool,
    /// The `Master` is being dropped: the pipeline threads take no new hold on the database.
    pub closing: bool,
    /// Pipeline threads that hold the database (an upgraded `Arc<Inner>`) right now.
    pub holders: usize,
    /// Why the pipeline was fenced, if a commit failed.
    pub failure: Option<String>,
}

impl PipeState {
    /// What a waiter for a seq that will never be confirmed is told.
    pub(crate) fn failed(&self) -> Error {
        match &self.failure {
            Some(cause) => Error::CommitFailed(cause.clone()),
            None => Error::WriterFenced,
        }
    }
}

/// The two stages of a master write. The preparer (one thread, under the writer lock, never
/// waiting for a disk) checks an entry and hands out its seq; the flusher (another thread)
/// commits whatever has been handed out with one fsync and only then publishes the seq. Both
/// stages and every waiter use this one lock and condition variable.
pub(crate) struct Pipe {
    pub state: Mutex<PipeState>,
    pub cv: Condvar,
    pub fence_tx: watch::Sender<bool>,
}

impl Pipe {
    pub(crate) fn new(last_seq: Seq) -> Arc<Self> {
        Arc::new(Pipe {
            state: Mutex::new(PipeState {
                ready: VecDeque::new(),
                busy: false,
                fenced: false,
                assigned: last_seq,
                closed: false,
                closing: false,
                holders: 0,
                failure: None,
            }),
            cv: Condvar::new(),
            fence_tx: watch::channel(false).0,
        })
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, PipeState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Blocks until `seq` is durable according to `durable` (the published seq). Race-free in
    /// both orders: the flusher publishes first and takes this lock before it notifies, so a
    /// waiter that has just checked is already asleep when the wake-up comes, and a seq that
    /// is durable already returns at once.
    pub(crate) fn wait_durable(&self, durable: &watch::Receiver<Seq>, seq: Seq) -> Result<()> {
        let mut s = self.lock();
        loop {
            if *durable.borrow() >= seq {
                return Ok(());
            }
            if s.fenced || s.closed {
                return Err(s.failed());
            }
            if seq > s.assigned {
                return Err(Error::Config(format!("seq {seq} has not been handed out")));
            }
            s = self.cv.wait(s).unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Like [`wait_durable`](Self::wait_durable), awaiting instead of blocking.
    pub(crate) async fn wait_durable_async(
        &self,
        mut durable: watch::Receiver<Seq>,
        seq: Seq,
    ) -> Result<()> {
        let mut fenced = self.fence_tx.subscribe();
        {
            let s = self.lock();
            if *durable.borrow() < seq && !s.fenced && !s.closed && seq > s.assigned {
                return Err(Error::Config(format!("seq {seq} has not been handed out")));
            }
        }
        // Whichever ends first; then the durable seq decides, because a failure or a close
        // may have come after the seq became durable.
        tokio::select! {
            _ = durable.wait_for(|d| *d >= seq) => {}
            _ = fenced.wait_for(|f| *f) => {}
        }
        if *durable.borrow() >= seq {
            Ok(())
        } else {
            Err(self.lock().failed())
        }
    }

    /// Marks the pipeline failed (with the cause, if known) and wakes everyone who waits on it.
    pub(crate) fn fence(&self) {
        self.lock().fenced = true;
        self.fence_tx.send_replace(true);
        self.cv.notify_all();
    }
}

pub(crate) struct WriterState {
    pub last_ts: u64,
    /// Set after a failed write: durability of that batch is unknown, so no more writes.
    pub fenced: bool,
}

pub(crate) struct Inner {
    pub store: Store,
    pub cfg: MasterConfig,
    writer: Mutex<WriterState>,
    // Identity and epoch history change together, under one lock.
    identity: RwLock<(DbIdentity, Vec<EpochStart>)>,
    pub seq_tx: watch::Sender<Seq>,
    pub shutdown_tx: watch::Sender<bool>,
    /// Bumped by `bump_epoch`: every served replication stream ends with `UPSTREAM_RESET`.
    pub reset_tx: watch::Sender<u64>,
    /// Downstream replicas served by this master (acks, in-sync state).
    pub(crate) replicas: Arc<crate::server::replicas::ReplicaRegistry>,
    /// Writes waiting for the committer thread (group commit, DESIGN.md §5.0).
    pub(crate) queue_tx: Sender<super::committer::Request>,
    /// Group commits completed (each is one fsync); tests read it.
    pub(crate) groups: std::sync::atomic::AtomicU64,
    pub(crate) pipe: Arc<Pipe>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        // Anyone still waiting for a seq learns that it will not become durable.
        self.pipe.lock().closed = true;
        self.pipe.fence_tx.send_replace(true);
        self.pipe.cv.notify_all();
    }
}

impl Inner {
    pub(crate) fn new(
        store: Store,
        cfg: MasterConfig,
        last_ts: u64,
        identity: DbIdentity,
        history: Vec<EpochStart>,
    ) -> Arc<Self> {
        let last_seq = store.position().last_seq;
        let (queue_tx, queue_rx) = super::committer::queue();
        let pipe = Pipe::new(last_seq);
        Arc::new_cyclic(|weak| {
            super::committer::spawn(weak.clone(), queue_rx, pipe.clone());
            super::committer::spawn_flusher(weak.clone(), pipe.clone());
            Inner {
                store,
                cfg,
                writer: Mutex::new(WriterState {
                    last_ts,
                    fenced: false,
                }),
                identity: RwLock::new((identity, history)),
                seq_tx: watch::channel(last_seq).0,
                shutdown_tx: watch::channel(false).0,
                reset_tx: watch::channel(0).0,
                replicas: Arc::default(),
                queue_tx,
                groups: Default::default(),
                pipe,
            }
        })
    }

    pub(crate) fn trim_changelog(&self) -> Result<u64> {
        self.store
            .trim_changelog(self.now_ms(), &self.cfg.retention)
    }

    pub(crate) fn now_ms(&self) -> u64 {
        self.cfg.clock.now_ms()
    }

    pub(crate) fn identity(&self) -> DbIdentity {
        self.identity
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .0
    }

    pub(crate) fn epoch_history(&self) -> Vec<EpochStart> {
        self.identity
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .1
            .clone()
    }

    /// Identity and epoch history, read under one lock.
    pub(crate) fn identity_and_history(&self) -> (DbIdentity, Vec<EpochStart>) {
        self.identity
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The writer lock, once every seq handed out has been committed: the caller then commits
    /// on top of the stored position. The preparer, which is what hands seqs out, uses
    /// [`lock_writer_pipelined`](Self::lock_writer_pipelined) instead.
    pub(crate) fn lock_writer(&self) -> Result<MutexGuard<'_, WriterState>> {
        let w = self.lock_writer_pipelined()?;
        self.wait_idle()?;
        Ok(w)
    }

    /// Waits until the flusher has committed everything handed out. Called with the writer
    /// lock held, so nothing new is handed out meanwhile.
    pub(crate) fn wait_idle(&self) -> Result<()> {
        let mut s = self.pipe.lock();
        while !(s.ready.is_empty() && !s.busy) {
            s = self.pipe.cv.wait(s).unwrap_or_else(PoisonError::into_inner);
        }
        if s.fenced {
            Err(Error::WriterFenced)
        } else {
            Ok(())
        }
    }

    /// Called when the `Master` is dropped: waits until everything handed out is committed
    /// and neither pipeline thread holds the database, so that the database really closes with
    /// the drop and can be opened again at once. From here on the threads take no new hold,
    /// except the flusher while entries are queued.
    pub(crate) fn close_pipeline(&self) {
        let mut s = self.pipe.lock();
        s.closing = true;
        while !(s.ready.is_empty() && !s.busy && s.holders == 0) {
            s = self.pipe.cv.wait(s).unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Publishes `seq` as durable and wakes whoever waits for it.
    pub(crate) fn publish(&self, seq: Seq) {
        self.seq_tx.send_replace(seq);
        drop(self.pipe.lock());
        self.pipe.cv.notify_all();
    }

    pub(crate) fn lock_writer_pipelined(&self) -> Result<MutexGuard<'_, WriterState>> {
        let w = match self.writer.lock() {
            Ok(w) => w,
            Err(poisoned) => {
                // A panic while holding the lock leaves durability unknown: fence.
                let mut w = poisoned.into_inner();
                w.fenced = true;
                self.pipe.fence();
                tracing::error!("writer mutex poisoned; writer fenced until reopen");
                return Err(Error::WriterFenced);
            }
        };
        let mut w = w;
        {
            let s = self.pipe.lock();
            if s.fenced {
                w.fenced = true;
                return Err(Error::WriterFenced);
            }
        }
        if w.fenced {
            Err(Error::WriterFenced)
        } else {
            Ok(w)
        }
    }

    /// Builds, validates and durably commits one entry on its own (outside the group commit
    /// queue, for the reaper and CF changes). `build` gets the entry's `ts_ms`; `extra` may
    /// add master-local writes (TTL index) to the same batch.
    pub(crate) fn commit_locked(
        &self,
        w: &mut WriterState,
        build: impl FnOnce(u64) -> Result<Vec<Op>>,
        extra: impl FnOnce(&mut WriteBatch, &Store) -> Result<()>,
    ) -> Result<Seq> {
        if w.fenced {
            return Err(Error::WriterFenced);
        }
        let ts = self.now_ms().max(w.last_ts);
        let ops = build(ts)?;
        let seq = self.store.position().last_seq + 1;
        let entry = LogEntry::new(seq, self.identity().epoch, ts, encode_ops(&ops));
        let size = entry.encoded_len() as u64;
        if size > self.cfg.max_entry_bytes {
            return Err(Error::EntryTooLarge {
                size,
                max: self.cfg.max_entry_bytes,
            });
        }
        let mut prepared = self.store.prepare(&entry, &ops)?;
        self.store.add_ttl_index(&mut prepared.batch, &ops)?;
        extra(&mut prepared.batch, &self.store)?;
        prepared
            .batch
            .put_cf(&self.store.cf(CF_META), key::LAST_TS, ts.to_be_bytes());
        if let Err(e) = self.store.commit(prepared, true) {
            w.fenced = true;
            self.pipe.lock().failure = Some(e.to_string());
            self.pipe.fence();
            tracing::error!(seq, error = %e, "master write failed; writer fenced until reopen");
            return Err(e);
        }
        w.last_ts = ts;
        self.pipe.lock().assigned = seq;
        self.publish(seq);
        Ok(seq)
    }

    /// New epoch, same db_uuid; seq numbering continues (DESIGN.md §13).
    /// Identity and history are written in one synced batch.
    pub(crate) fn bump_epoch(&self) -> Result<DbIdentity> {
        let mut w = self.lock_writer()?;
        let mut guard = self
            .identity
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let (mut id, mut history) = guard.clone();
        // `max_burned_epoch` needs no check here: a number is burned only by `demote` or
        // `Slave::rejoin`, which turn the node into a slave, and a slave becomes a master again
        // only through a promotion, which does honour it (`Store::promote_to_master`).
        id.epoch = history
            .iter()
            .map(|e| e.epoch)
            .max()
            .unwrap_or(id.epoch)
            .max(id.epoch)
            + 1;
        let start = self.store.position().last_seq + 1;
        history.push(EpochStart::fresh(id.epoch, start));
        let written = crate::failpoint::io_error("master-bump-epoch-write").and_then(|()| {
            self.store.write_meta(
                &[
                    (key::ORIGIN_IDENTITY, &meta::encode_identity(&id)),
                    (key::EPOCH_HISTORY, &meta::encode_epoch_history(&history)),
                ],
                true,
            )
        });
        if let Err(e) = written {
            w.fenced = true;
            tracing::error!(error = %e, "epoch bump failed; writer fenced until reopen");
            return Err(e);
        }
        *guard = (id, history);
        drop(guard);
        self.reset_tx.send_modify(|n| *n += 1);
        tracing::info!(epoch = id.epoch, start_seq = start, "epoch bumped");
        Ok(id)
    }
}
