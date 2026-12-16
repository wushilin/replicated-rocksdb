//! The handle of a write that has its seq and is not yet durable.

use std::sync::{Arc, Weak};

use tokio::sync::watch;

use super::writer::{Inner, Pipe};
use crate::config::WriteConcern;
use crate::error::Result;
use crate::types::Seq;

/// A write handed out by one of the `*_nowait` calls of [`Master`](crate::Master): it has its
/// [`seq`](Self::seq) (it is in the log's order), but it may not be on the disk yet.
///
/// Wait for it with [`wait`](Self::wait) or [`wait_async`](Self::wait_async). The handle may
/// be waited on at any time, in any order relative to the flush: if the entry is durable
/// already, the wait returns at once; if not, it returns when the entry is. Handles can be
/// cloned, waited on from several threads, waited on again and again, or never (the write
/// commits anyway). Entries become durable in seq order, so waiting for the handle of the
/// **last** write of a burst waits for the whole burst.
///
/// The entry is **provisional** until a wait succeeds: not visible to reads, not replicated,
/// and lost if the process dies first. If the commit that would have made it durable fails
/// (disk full, an I/O error), every unconfirmed handle's wait returns the same
/// `Err(CommitFailed(cause))` and the writer is fenced; whether such an entry reached the disk
/// is then unknown, and if it did not, a reopened master gives its seq to another entry; so do
/// not use the seq to identify the write, and check by value.
#[derive(Clone)]
pub struct PendingWrite {
    seq: Seq,
    pipe: Arc<Pipe>,
    durable: watch::Receiver<Seq>,
    inner: Weak<Inner>,
}

impl PendingWrite {
    pub(super) fn new(seq: Seq, inner: &Arc<Inner>) -> Self {
        PendingWrite {
            seq,
            pipe: inner.pipe.clone(),
            durable: inner.seq_tx.subscribe(),
            inner: Arc::downgrade(inner),
        }
    }

    /// The seq of the entry in the log (a transaction number: ordered, but provisional until
    /// the write is durable).
    pub fn seq(&self) -> Seq {
        self.seq
    }

    /// Whether the entry is durable already (no waiting).
    pub fn is_durable(&self) -> bool {
        *self.durable.borrow() >= self.seq
    }

    /// Blocks until the entry is durable (fsynced and published to replication), and returns
    /// its seq. `Error::CommitFailed(cause)` if the commit failed first (the same answer for
    /// every waiter on this handle or a clone), `Error::WriterFenced` if the master was
    /// dropped or fenced without a recorded cause.
    pub fn wait(&self) -> Result<Seq> {
        self.pipe.wait_durable(&self.durable, self.seq)?;
        Ok(self.seq)
    }

    /// Like [`wait`](Self::wait), awaiting instead of blocking.
    pub async fn wait_async(&self) -> Result<Seq> {
        self.pipe
            .wait_durable_async(self.durable.clone(), self.seq)
            .await?;
        Ok(self.seq)
    }

    /// [`wait`](Self::wait), then waits for `concern.min_insync_replicas` in-sync replicas to
    /// acknowledge the entry (see [`Master::write_with`](crate::Master::write_with); an
    /// `AckTimeout` leaves the entry committed). Blocks.
    pub fn wait_with(&self, concern: WriteConcern) -> Result<Seq> {
        self.wait()?;
        match self.inner.upgrade() {
            Some(inner) => inner.await_acks(&concern, self.seq),
            None => Ok(self.seq),
        }
    }
}

impl std::fmt::Debug for PendingWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingWrite")
            .field("seq", &self.seq)
            .field("durable", &self.is_durable())
            .finish()
    }
}
