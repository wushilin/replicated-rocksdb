//! Master group commit (DESIGN.md §5.0): concurrent writers share one fsync, and a writer can
//! have its seq before that fsync.
//!
//! A write goes through two stages on two threads:
//!
//! 1. **The preparer** (`rrdb-committer`) takes the writer lock for a short while per round,
//!    never across a disk operation. For each queued request it checks the preconditions,
//!    builds the ops, validates the entry, checks the in-sync replicas and hands out the next
//!    seq, then queues the entry for the flusher. A write that asked only for its seq
//!    (`*_nowait`) is answered here; the others wait for stage 2.
//! 2. **The flusher** (`rrdb-flusher`) takes every queued entry (bounded), builds one
//!    `WriteBatch`, commits it with a single fsync, publishes the last seq once and only then
//!    wakes the waiters. So nothing is acknowledged as durable, and no replica is told of a
//!    seq, before it is durable. While it waits for the disk the preparer keeps handing out
//!    seqs, so entries pile up behind one fsync and the next group is large.
//!
//! Everything that can reject an entry runs in stage 1, before the seq is handed out; stage 2
//! can fail only on the disk, and then the writer is fenced: every seq handed out and not yet
//! durable is unconfirmed for good (waiting for it reports `WriterFenced`; it may or may not
//! be on the disk, and a reopened master may give the seq to another entry). The log itself
//! cannot get a gap: groups commit in order and each is all or nothing.
//!
//! Anything else that commits on its own (a CF change, the reaper, `bump_epoch`) first waits
//! until the flusher has committed everything handed out (`Inner::lock_writer`), so it builds
//! on the stored position.
//!
//! The threads hold only a `Weak<Inner>`, upgraded while they work, so dropping the `Master`
//! still releases the database.

use std::collections::HashMap;
use std::sync::mpsc::{Receiver, Sender, SyncSender, TryRecvError, channel, sync_channel};
use std::sync::{Arc, Weak};
use std::time::Duration;

use tokio::sync::oneshot;

use super::writer::{Inner, Pipe, Ready, WriterState};
use crate::codec::encode_ops;
use crate::config::WriteConcern;
use crate::error::{Error, Result};
use crate::slave::MAX_GROUP_OPS_BYTES;
use crate::store::apply::{PreparedGroup, is_cf_entry};
use crate::store::meta::{CF_META, key};
use crate::types::{LogEntry, Op, Precondition, Seq};

/// Builds a request's ops once the committer knows the entry's timestamp.
pub(crate) type BuildFn = Box<dyn FnOnce(u64) -> Result<Vec<Op>> + Send>;

/// Where a waiter is told the outcome. A sync caller blocks on a channel (it may be inside a
/// runtime, so tokio's `blocking_recv` is not usable); an async caller awaits a oneshot.
pub(crate) enum Completion {
    Sync(SyncSender<Result<Seq>>),
    Async(oneshot::Sender<Result<Seq>>),
}

impl Completion {
    pub(crate) fn complete(self, r: Result<Seq>) {
        match self {
            Completion::Sync(tx) => drop(tx.send(r)),
            Completion::Async(tx) => drop(tx.send(r)),
        }
    }
}

pub(crate) struct Request {
    /// Checked under the writer lock, after every earlier write (also one that is handed out
    /// and not yet durable) is visible. A mismatch fails only this request, with `Conflict`.
    pub pre: Vec<Precondition>,
    pub build: BuildFn,
    /// The write concern's `min_insync_replicas`: checked before the seq is handed out.
    pub required: usize,
    /// Answer as soon as the seq is handed out, not when the entry is durable.
    pub nowait: bool,
    pub done: Completion,
}

pub(crate) fn queue() -> (Sender<Request>, Receiver<Request>) {
    channel()
}

pub(crate) fn sync_completion() -> (Completion, std::sync::mpsc::Receiver<Result<Seq>>) {
    let (tx, rx) = sync_channel(1);
    (Completion::Sync(tx), rx)
}

/// A pipeline thread's hold on the database. `Drop for Master` waits until there is none
/// (`Inner::close_pipeline`); without that, the thread could be the last owner and close the
/// database after the drop had returned.
struct Hold {
    inner: Option<Arc<Inner>>,
    pipe: Arc<Pipe>,
}

impl Hold {
    /// `None` if the master is gone or going. The flusher may still take a hold while the
    /// master is being dropped, as long as entries are queued.
    fn take(inner: &Weak<Inner>, pipe: &Arc<Pipe>, flusher: bool) -> Option<Hold> {
        {
            let mut s = pipe.lock();
            if s.closing && !(flusher && !s.ready.is_empty()) {
                return None;
            }
            s.holders += 1;
        }
        // From here `Drop` gives the count back, also if the upgrade fails.
        let hold = Hold {
            inner: inner.upgrade(),
            pipe: pipe.clone(),
        };
        hold.inner.is_some().then_some(hold)
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        // The database first, then the count: whoever waits for zero may open it again.
        self.inner = None;
        self.pipe.lock().holders -= 1;
        self.pipe.cv.notify_all();
    }
}

/// Lives on each pipeline thread. If the thread panics, the pipeline can no longer make
/// progress, so it is failed: every queued, pending and later operation gets an error instead
/// of waiting forever.
struct FailOnPanic {
    pipe: Arc<Pipe>,
    thread: &'static str,
    /// The thread that takes entries out of the queue and marks the pipeline busy.
    flusher: bool,
}

impl Drop for FailOnPanic {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            return;
        }
        tracing::error!(
            thread = self.thread,
            "a write pipeline thread panicked; writer fenced until reopen"
        );
        let cause = format!("the {} thread panicked", self.thread);
        fail_pipeline(&self.pipe, cause, self.flusher);
    }
}

/// Fences the pipeline and fails everything queued. `clear_busy`: the caller is the flusher,
/// and whatever it had taken is abandoned.
fn fail_pipeline(pipe: &Pipe, cause: String, clear_busy: bool) {
    let dropped: Vec<Ready> = {
        let mut s = pipe.lock();
        s.fenced = true;
        s.failure.get_or_insert(cause);
        if clear_busy {
            s.busy = false;
        }
        s.ready.drain(..).collect()
    };
    pipe.fence_tx.send_replace(true);
    for r in dropped {
        if let Some(done) = r.waiter {
            done.complete(Err(Error::WriterFenced));
        }
    }
    pipe.cv.notify_all();
}

/// Starts the preparer thread for `inner`'s queue. It ends when the queue's sender (held by
/// `Inner`) is dropped.
pub(crate) fn spawn(inner: Weak<Inner>, rx: Receiver<Request>, pipe: Arc<Pipe>) {
    std::thread::Builder::new()
        .name("rrdb-committer".into())
        .spawn(move || {
            let _fail = FailOnPanic {
                pipe: pipe.clone(),
                thread: "preparer",
                flusher: false,
            };
            let mut ov = Overlay::default();
            while let Ok(first) = rx.recv() {
                let Some(hold) = Hold::take(&inner, &pipe, false) else {
                    first.done.complete(Err(Error::WriterFenced));
                    continue;
                };
                if let Some(inner) = &hold.inner {
                    inner.prepare_requests(first, &rx, &mut ov);
                }
                // Callers are already answered: a `Master` they drop must still wait for us.
                crate::failpoint::fire("master-pipeline-before-release");
            }
        })
        .expect("spawn the committer thread");
}

/// Starts the flusher thread. It ends when the `Master` has been dropped.
pub(crate) fn spawn_flusher(inner: Weak<Inner>, pipe: Arc<Pipe>) {
    std::thread::Builder::new()
        .name("rrdb-flusher".into())
        .spawn(move || {
            let _fail = FailOnPanic {
                pipe: pipe.clone(),
                thread: "flusher",
                flusher: true,
            };
            loop {
                {
                    let mut s = pipe.lock();
                    while s.ready.is_empty() {
                        // Not `inner.strong_count() == 0`: this thread starts inside
                        // `Arc::new_cyclic`, where the count is 0 until construction ends,
                        // and a flusher that exits there would never flush anything.
                        // `Drop for Inner` sets `closed` and notifies.
                        if s.closed {
                            return;
                        }
                        s = pipe
                            .cv
                            .wait_timeout(s, Duration::from_millis(100))
                            .map(|r| r.0)
                            .unwrap_or_else(|e| e.into_inner().0);
                    }
                }
                let Some(hold) = Hold::take(&inner, &pipe, true) else {
                    return;
                };
                if let Some(inner) = &hold.inner {
                    inner.flush_ready();
                }
                crate::failpoint::fire("master-pipeline-before-release");
            }
        })
        .expect("spawn the flusher thread");
}

/// What a key was last written with: `Some((write_seq, expire_at))` after a put, `None`
/// after a delete.
type Written = Option<(Seq, Option<u64>)>;

/// What the entries handed out and not yet durable have written, so that a precondition on
/// a key sees them (they are not in RocksDB yet). Owned by the preparer.
#[derive(Default)]
struct Overlay {
    /// `key -> (seq of the entry, what it wrote)`.
    written: HashMap<(String, Vec<u8>), (Seq, Written)>,
    /// CFs with a `DeleteRange` handed out and not yet durable: the overlay cannot answer for
    /// them, only the committed state is exact. Value: the seq of the range delete.
    ranged: HashMap<String, Seq>,
}

impl Overlay {
    fn clear(&mut self) {
        self.written.clear();
        self.ranged.clear();
    }

    /// Forgets what is durable by now: RocksDB answers for it.
    fn prune(&mut self, durable: Seq) {
        self.written.retain(|_, (seq, _)| *seq > durable);
        self.ranged.retain(|_, seq| *seq > durable);
    }
}

/// The entries one round of the preparer has built and not yet queued for the flusher.
struct Round {
    ready: Vec<Ready>,
    /// `*_nowait` callers to answer: only once their entry is queued, so that waiting for the
    /// seq they get always finds it handed out.
    replies: Vec<(Completion, Seq)>,
    bytes: usize,
    /// The last seq handed out.
    tail: Seq,
}

impl Inner {
    /// Hands out seqs to `first` and whatever else is queued.
    fn prepare_requests(&self, first: Request, rx: &Receiver<Request>, ov: &mut Overlay) {
        // Back-pressure: do not run far ahead of the disk.
        self.wait_ready_below(self.cfg.max_group_entries.saturating_mul(4).max(1));
        let mut w = match self.lock_writer_pipelined() {
            Ok(w) => w,
            Err(_) => {
                first.done.complete(Err(Error::WriterFenced));
                while let Ok(r) = rx.try_recv() {
                    r.done.complete(Err(Error::WriterFenced));
                }
                return;
            }
        };
        // Requests that arrived while the lock was busy join this round.
        let mut reqs = vec![first];
        while reqs.len() < self.cfg.max_group_entries {
            match rx.try_recv() {
                Ok(r) => reqs.push(r),
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
            }
        }
        let mut round = self.begin_round(ov);
        for req in reqs {
            self.apply_request(&mut w, &mut round, ov, req);
        }
        self.push_round(&mut round);
    }

    fn wait_ready_below(&self, limit: usize) {
        let mut s = self.pipe.lock();
        while s.ready.len() >= limit && !s.fenced {
            s = self
                .pipe
                .cv
                .wait(s)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// Where the seqs continue: after the last one handed out, or, if everything is durable,
    /// after the stored position (another writer may have committed since).
    fn begin_round(&self, ov: &mut Overlay) -> Round {
        let mut s = self.pipe.lock();
        // Read under the lock: the flusher clears `busy` only after its commit, so with
        // nothing queued and nothing in flight this is the exact stored position. Read before
        // the lock, a commit that lands in between would leave a stale position and hand out
        // a seq that is already durable.
        let durable = self.store.position().last_seq;
        if s.ready.is_empty() && !s.busy {
            s.assigned = durable;
            ov.clear();
        } else {
            ov.prune(durable);
        }
        Round {
            ready: Vec::new(),
            replies: Vec::new(),
            bytes: 0,
            tail: s.assigned,
        }
    }

    /// Queues the round's entries for the flusher.
    fn push_round(&self, round: &mut Round) {
        if round.ready.is_empty() {
            return;
        }
        round.bytes = 0;
        {
            let mut s = self.pipe.lock();
            if s.fenced {
                // The pipeline failed while this round was being built: nothing may be
                // queued behind a failure, and nobody gets an `Ok`.
                let waiting: Vec<Completion> = round
                    .ready
                    .drain(..)
                    .filter_map(|r| r.waiter)
                    .chain(round.replies.drain(..).map(|(done, _)| done))
                    .collect();
                drop(s);
                for done in waiting {
                    done.complete(Err(Error::WriterFenced));
                }
                return;
            }
            s.assigned = round.tail;
            s.ready.extend(round.ready.drain(..));
        }
        self.pipe.cv.notify_all();
        for (done, seq) in round.replies.drain(..) {
            done.complete(Ok(seq));
        }
    }

    /// Queues what this round built and waits until everything handed out is durable, so
    /// that RocksDB is exact again. Needed before an entry that commits on its own, and when
    /// the overlay cannot answer.
    fn drain_pipe(&self, round: &mut Round, ov: &mut Overlay) -> Result<()> {
        self.push_round(round);
        self.wait_idle()?;
        round.tail = self.store.position().last_seq;
        self.pipe.lock().assigned = round.tail;
        ov.clear();
        Ok(())
    }

    /// What `key` was last written with, counting what is handed out and not yet durable.
    /// Expired reads as absent.
    fn stamp(&self, round: &mut Round, ov: &mut Overlay, p: &Precondition) -> Result<Option<Seq>> {
        if ov.ranged.contains_key(&p.cf) {
            self.drain_pipe(round, ov)?;
        }
        if let Some((_, hit)) = ov.written.get(&(p.cf.clone(), p.key.clone())) {
            let now = self.now_ms();
            return Ok(match hit {
                Some((seq, exp)) if !exp.is_some_and(|at| at <= now) => Some(*seq),
                _ => None,
            });
        }
        Ok(self
            .get_with_meta(&p.cf, &p.key)?
            .map(|(_, meta)| meta.write_seq))
    }

    fn apply_request(
        &self,
        w: &mut WriterState,
        round: &mut Round,
        ov: &mut Overlay,
        req: Request,
    ) {
        if w.fenced {
            req.done.complete(Err(Error::WriterFenced));
            return;
        }
        for p in &req.pre {
            match self.stamp(round, ov, p) {
                Ok(seen) if seen == p.write_seq => {}
                Ok(_) => {
                    let err = Error::Conflict {
                        cf: p.cf.clone(),
                        key: p.key.clone(),
                    };
                    return req.done.complete(Err(err));
                }
                Err(e) => return req.done.complete(Err(e)),
            }
        }
        crate::failpoint::fire("master-prepare");
        let ts = self.now_ms().max(w.last_ts);
        let ops = match (req.build)(ts) {
            Ok(ops) => ops,
            Err(e) => return req.done.complete(Err(e)),
        };

        // A CF change commits alone, holding the registry lock (never grouped).
        if is_cf_entry(&ops) {
            if let Err(e) = self.drain_pipe(round, ov) {
                return req.done.complete(Err(e));
            }
            let r = self.commit_locked(w, |_| Ok(ops), |_, _| Ok(()));
            round.tail = self.store.position().last_seq;
            return req.done.complete(r);
        }

        let seq = round.tail + 1;
        let entry = LogEntry::new(seq, self.identity().epoch, ts, encode_ops(&ops));
        let size = entry.encoded_len() as u64;
        if size > self.cfg.max_entry_bytes {
            return req.done.complete(Err(Error::EntryTooLarge {
                size,
                max: self.cfg.max_entry_bytes,
            }));
        }
        let size = size as usize;
        // Everything that can refuse the entry runs before its seq is handed out; the later
        // commit then cannot fail on its content. Invalid input reports its own error, never
        // `NotEnoughReplicas`.
        if let Err(e) = self.store.validate_ops(&ops) {
            return req.done.complete(Err(e));
        }
        if req.required > 0 {
            let (in_sync, _) = self.in_sync(Seq::MAX);
            if in_sync < req.required {
                return req.done.complete(Err(Error::NotEnoughReplicas {
                    required: req.required,
                    in_sync,
                }));
            }
        }
        let ttl_keys = match self.store.ttl_index_keys(&ops) {
            Ok(k) => k,
            Err(e) => return req.done.complete(Err(e)),
        };

        for op in &ops {
            match op {
                Op::Put {
                    cf,
                    key,
                    expire_at_ms,
                    ..
                } => {
                    ov.written
                        .insert((cf.clone(), key.clone()), (seq, Some((seq, *expire_at_ms))));
                }
                Op::Delete { cf, key } => {
                    ov.written.insert((cf.clone(), key.clone()), (seq, None));
                }
                Op::DeleteRange { cf, .. } => {
                    ov.ranged.insert(cf.clone(), seq);
                }
                Op::CreateCf { .. } | Op::DropCf { .. } => unreachable!("CF entries commit alone"),
            }
        }
        round.tail = seq;
        w.last_ts = ts;
        round.bytes += size;
        let waiter = if req.nowait {
            round.replies.push((req.done, seq));
            None
        } else {
            Some(req.done)
        };
        round.ready.push(Ready {
            entry,
            ops,
            ttl_keys,
            size,
            waiter,
        });
        if round.ready.len() >= self.cfg.max_group_entries || round.bytes >= MAX_GROUP_OPS_BYTES {
            self.push_round(round);
        }
    }

    /// The flusher's step: commits the queued entries (as many as fit in one group) with one
    /// fsync, publishes the last seq once, and wakes their waiters. A failed commit fences the
    /// writer: its durability is unknown, and reusing the seqs could make replicas diverge.
    fn flush_ready(&self) {
        let taken: Vec<Ready> = {
            let mut s = self.pipe.lock();
            if s.fenced {
                // Queued behind a failed commit: it chains on entries that are not durable.
                let dropped: Vec<Ready> = s.ready.drain(..).collect();
                drop(s);
                for r in dropped {
                    if let Some(done) = r.waiter {
                        done.complete(Err(Error::WriterFenced));
                    }
                }
                self.pipe.cv.notify_all();
                return;
            }
            let mut taken = Vec::new();
            let mut bytes = 0;
            while let Some(r) = s.ready.front() {
                if !taken.is_empty()
                    && (taken.len() >= self.cfg.max_group_entries
                        || bytes + r.size > MAX_GROUP_OPS_BYTES)
                {
                    break;
                }
                bytes += r.size;
                taken.extend(s.ready.pop_front());
            }
            if taken.is_empty() {
                return;
            }
            s.busy = true;
            taken
        };
        // Room for the preparer, which may be waiting for the queue to shrink.
        self.pipe.cv.notify_all();

        let mut group = PreparedGroup::after(self.store.position());
        let ttl_cf = self.store.cf(crate::store::meta::CF_TTL_INDEX);
        let mut waiters = Vec::new();
        let mut last_ts = 0;
        for r in taken {
            if let Err(e) = self.store.prepare_in_group(&mut group, &r.entry, &r.ops) {
                // Stage 1 validated this entry: only a bug or a damaged store gets here.
                if let Some(w) = r.waiter {
                    waiters.push((w, r.entry.seq));
                }
                return self.fail_flush(waiters, e);
            }
            for k in r.ttl_keys {
                group.batch_mut().put_cf(&ttl_cf, k, []);
            }
            last_ts = r.entry.ts_ms;
            if let Some(w) = r.waiter {
                waiters.push((w, r.entry.seq));
            }
        }
        group
            .batch_mut()
            .put_cf(&self.store.cf(CF_META), key::LAST_TS, last_ts.to_be_bytes());
        let last = group.position().last_seq;
        let committed = crate::failpoint::io_error("master-group-commit")
            .and_then(|()| self.store.commit_group(group, true));
        match committed {
            Ok(()) => {
                self.groups
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.publish(last);
                for (done, seq) in waiters {
                    done.complete(Ok(seq));
                }
                self.pipe.lock().busy = false;
                self.pipe.cv.notify_all();
            }
            Err(e) => self.fail_flush(waiters, e),
        }
    }

    /// The commit of the taken entries failed: they, and everything queued behind them
    /// (which chains on them), will never be durable.
    fn fail_flush(&self, waiters: Vec<(Completion, Seq)>, e: Error) {
        tracing::error!(error = %e, "master group commit failed; writer fenced until reopen");
        let rest: Vec<Ready> = {
            let mut s = self.pipe.lock();
            s.fenced = true;
            s.failure = Some(e.to_string());
            s.busy = false;
            s.ready.drain(..).collect()
        };
        self.pipe.fence_tx.send_replace(true);
        let mut first = Some(e);
        for (done, _) in waiters {
            done.complete(Err(first.take().unwrap_or(Error::WriterFenced)));
        }
        for r in rest {
            if let Some(done) = r.waiter {
                done.complete(Err(Error::WriterFenced));
            }
        }
        self.pipe.cv.notify_all();
    }
}

impl Inner {
    /// Queues a write and blocks until its group is committed (fsynced).
    pub(crate) fn submit(
        &self,
        pre: Vec<Precondition>,
        build: BuildFn,
        wc: &WriteConcern,
    ) -> Result<Seq> {
        self.submit_with(pre, build, wc.min_insync_replicas, false)
    }

    /// Queues a write and blocks only until its seq is handed out. The entry is **not yet
    /// durable**: [`wait_durable`](Self::wait_durable) says when it is.
    pub(crate) fn submit_nowait(&self, pre: Vec<Precondition>, build: BuildFn) -> Result<Seq> {
        self.submit_with(pre, build, 0, true)
    }

    fn submit_with(
        &self,
        pre: Vec<Precondition>,
        build: BuildFn,
        required: usize,
        nowait: bool,
    ) -> Result<Seq> {
        let (done, rx) = sync_completion();
        self.queue_tx
            .send(Request {
                pre,
                build,
                required,
                nowait,
                done,
            })
            .map_err(|_| Error::WriterFenced)?;
        rx.recv().unwrap_or(Err(Error::WriterFenced))
    }

    /// Like [`submit`](Self::submit), awaiting instead of blocking.
    pub(crate) async fn submit_async(
        &self,
        pre: Vec<Precondition>,
        build: BuildFn,
        wc: &WriteConcern,
    ) -> Result<Seq> {
        let (tx, rx) = oneshot::channel();
        self.queue_tx
            .send(Request {
                pre,
                build,
                required: wc.min_insync_replicas,
                nowait: false,
                done: Completion::Async(tx),
            })
            .map_err(|_| Error::WriterFenced)?;
        rx.await.unwrap_or(Err(Error::WriterFenced))
    }

    /// Like [`submit_nowait`](Self::submit_nowait), awaiting instead of blocking.
    pub(crate) async fn submit_nowait_async(
        &self,
        pre: Vec<Precondition>,
        build: BuildFn,
    ) -> Result<Seq> {
        let (tx, rx) = oneshot::channel();
        self.queue_tx
            .send(Request {
                pre,
                build,
                required: 0,
                nowait: true,
                done: Completion::Async(tx),
            })
            .map_err(|_| Error::WriterFenced)?;
        rx.await.unwrap_or(Err(Error::WriterFenced))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use crate::config::MasterConfig;
    use crate::error::Error;
    use crate::master::Master;
    use crate::read::ReadApi;
    use crate::types::{Batch, CfSpec, Precondition};

    async fn master(dir: &std::path::Path, max_group: usize) -> Arc<Master> {
        let mut cfg = MasterConfig::new("m", dir);
        cfg.max_group_entries = max_group;
        let m = Arc::new(Master::open(cfg).await.unwrap());
        m.create_cf(CfSpec::new("c")).unwrap();
        m
    }

    type Job<T> = Box<dyn FnOnce(&Master) -> T + Send>;

    fn groups(m: &Master) -> u64 {
        m.inner.groups.load(Ordering::Relaxed)
    }

    /// Runs `jobs` on their own threads while the writer lock is held, so they all queue, then
    /// releases it. Returns their results in order.
    fn queued<T: Send + 'static>(m: &Arc<Master>, jobs: Vec<Job<T>>) -> Vec<T> {
        let guard = m.inner.lock_writer().unwrap();
        let handles: Vec<_> = jobs
            .into_iter()
            .map(|job| {
                let m = m.clone();
                std::thread::spawn(move || job(&m))
            })
            .collect();
        std::thread::sleep(Duration::from_millis(300));
        drop(guard);
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    }

    /// Writers queued behind the lock commit as ONE group: one fsync, consecutive seqs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn queued_writers_share_one_group() {
        let dir = tempfile::tempdir().unwrap();
        let m = master(dir.path(), 256).await;
        let before = groups(&m);
        let jobs: Vec<Job<u64>> = (0..32)
            .map(|i| {
                Box::new(move |m: &Master| m.put("c", format!("k{i}").as_bytes(), b"v").unwrap())
                    as Job<u64>
            })
            .collect();
        let mut seqs = queued(&m, jobs);
        seqs.sort();
        assert_eq!(seqs, (2..=33).collect::<Vec<_>>());
        assert_eq!(groups(&m) - before, 1, "32 writes, one fsync");
        assert_eq!(m.get("c", b"k31").unwrap().unwrap(), b"v");
    }

    /// `max_group_entries` only bounds the group size.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_group_size_is_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let m = master(dir.path(), 4).await;
        let before = groups(&m);
        let jobs: Vec<Job<u64>> = (0..10)
            .map(|i| {
                Box::new(move |m: &Master| m.put("c", format!("k{i}").as_bytes(), b"v").unwrap())
                    as Job<u64>
            })
            .collect();
        queued(&m, jobs);
        assert_eq!(groups(&m) - before, 3, "10 writes in groups of at most 4");
    }

    /// Two writers holding the same stamp in the same group: the second sees the first's
    /// write (not yet in RocksDB), conflicts, and writes nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn preconditions_see_earlier_entries_of_the_group() {
        let dir = tempfile::tempdir().unwrap();
        let m = master(dir.path(), 256).await;
        let before = groups(&m);
        let jobs: Vec<Job<Result<u64, Error>>> = (0..2)
            .map(|i| {
                Box::new(move |m: &Master| {
                    let mut b = Batch::new();
                    b.put("c", b"k", format!("v{i}").as_bytes());
                    m.write_if(b, &[Precondition::unchanged("c", b"k", None)])
                }) as Job<Result<u64, Error>>
            })
            .collect();
        let r = queued(&m, jobs);
        assert_eq!(r.iter().filter(|r| r.is_ok()).count(), 1);
        assert!(r.iter().any(|r| matches!(r, Err(Error::Conflict { .. }))));
        assert_eq!(groups(&m) - before, 1, "both were in one group");
        assert_eq!(m.last_seq(), 2, "the loser consumed no seq");
    }

    /// A request that fails validation fails alone; its neighbours in the group commit.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failing_request_does_not_fail_its_group() {
        let dir = tempfile::tempdir().unwrap();
        let m = master(dir.path(), 256).await;
        let jobs: Vec<Job<Result<u64, Error>>> = vec![
            Box::new(|m| m.put("c", b"a", b"1")),
            Box::new(|m| m.put("nope", b"b", b"2")),
            Box::new(|m| m.put("c", b"c", b"3")),
        ];
        let r = queued(&m, jobs);
        assert!(r[0].is_ok() && r[2].is_ok());
        assert!(matches!(r[1], Err(Error::NoSuchCf(_))));
        assert_eq!(m.last_seq(), 3, "CreateCf plus the two good writes, no gap");
        assert_eq!(m.get("c", b"c").unwrap().unwrap(), b"3");
    }

    /// A CF change in the middle of a burst commits alone, and every write is applied in order.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cf_change_in_a_burst_commits_alone() {
        let dir = tempfile::tempdir().unwrap();
        let m = master(dir.path(), 256).await;
        let jobs: Vec<Job<Result<u64, Error>>> = vec![
            Box::new(|m| m.put("c", b"a", b"1")),
            Box::new(|m| m.create_cf(CfSpec::new("d"))),
            Box::new(|m| m.put("c", b"b", b"2")),
        ];
        let r = queued(&m, jobs);
        assert!(r.iter().all(Result::is_ok));
        let mut seqs: Vec<_> = r.into_iter().map(Result::unwrap).collect();
        seqs.sort();
        assert_eq!(seqs, vec![2, 3, 4]);
        assert!(m.list_cfs().iter().any(|c| c.name == "d"));
    }
}
