//! Test-only fault injection (feature `failpoints`). Without the feature every check is a
//! constant `false` and compiles away.
//!
//! Points: `slave-after-apply` (after an entry commits, before the listener),
//! `slave-bootstrap-after-chunk` (after a bootstrap records message is written),
//! `server-tail-after-entry` (the server ends the Tail stream after sending an entry),
//! `server-tail-skip-entry` (the server leaves the next entry out of the Tail stream: a gap),
//! `server-tail-corrupt-entry` (the server sends the next entry with a wrong CRC),
//! `slave-after-gap` (a slave saw a gap mid-stream and requested a bootstrap under
//! `GapPolicy::Rebootstrap`, before the session ends; `pause` or `cfg_callback`),
//! `slave-before-bootstrap-rpc` (a handshake decided to bootstrap, before the Bootstrap RPC; `pause`),
//! `slave-before-tail-rpc` (a slave is about to open its Tail stream; `pause`),
//! `master-bump-epoch-write` (the synced write of `bump_epoch` fails),
//! `master-group-commit` (the flusher's fsynced write of a group fails, as a full disk would;
//! `panic` kills the flusher thread),
//! `master-prepare` (`panic` kills the preparer thread),
//! `master-pipeline-before-release` (a pipeline thread, after answering its callers and before
//! letting go of the database; `sleep`),
//! `slave-commit-io` (a slave's commit of a received entry fails with an I/O error),
//! `verify-before-finish` (a slave's verify run, after the comparison, before its report is acted on; `pause`),
//! `server-verify-begin` (the server's VerifyBegin handler, before it answers; `pause`),
//! `server-verify-begin-busy` (the server's VerifyBegin handler answers `BUSY`; `return`),
//! `slave-before-apply` (before the commit of a group of received entries; `pause`),
//! `slave-before-halt` (a session ended in a halt, before it is persisted; use `cfg_callback`),
//! `slave-repair-before-fetch` (a repair's verify session is open, nothing fetched yet;
//! `pause` or `cfg_callback`),
//! `slave-repair-after-rewind` (a repair committed its rewind; `return` freezes the driver
//! until the test kills the node, `pause` holds it until the point is removed),
//! `slave-repair-before-finish` (replay committed the repair's target; `return` leaves the
//! target in place, as a crash before its removal would),
//! `slave-repair-before-fallback` (a repair fell back, before its bootstrap; `pause` or
//! `cfg_callback`),
//! `slave-promote-before-shutdown` (a promotion passed its checks, the slave still runs;
//! `pause` or `cfg_callback`),
//! `rejoin-after-rewrite` (`Slave::rejoin` committed its rewrite batch, before the slave
//! opens; `return` makes it fail with `Err(Io)`, as a crash there would),
//! `slave-snapshot-after-check` (`Slave::snapshot` checked readiness, before the snapshot;
//! `cfg_callback`).
//!
//! Configure with `fail::cfg(name, "1*return")` to make the point fire once, or
//! `fail::cfg(name, "pause")` to block the thread there until `fail::remove(name)`.

/// True when the named point is configured to fire (`return`). A `pause` action blocks the
/// calling thread until the point is removed, then returns false.
///
/// Never call this from async code at a point a test may block (`pause`, or a callback that
/// waits): it would park a runtime worker, and once every worker of the test's runtime is
/// parked nothing can release them. Use [`fire_async`] or [`pause`] there.
#[cfg(feature = "failpoints")]
pub(crate) fn fire(name: &str) -> bool {
    fail::eval(name, |_| ()).is_some()
}

#[cfg(not(feature = "failpoints"))]
#[inline(always)]
pub(crate) fn fire(_name: &str) -> bool {
    false
}

/// `Err(Io)` when the named point fires: injects a storage failure.
pub(crate) fn io_error(name: &str) -> crate::Result<()> {
    if fire(name) {
        Err(crate::Error::Io(std::io::Error::other(format!(
            "failpoint {name}"
        ))))
    } else {
        Ok(())
    }
}

/// Async pause point for tests: with a `pause` action configured the call waits (on a blocking
/// thread) until the point is removed. Without the feature it does nothing.
#[cfg(feature = "failpoints")]
pub(crate) async fn pause(name: &'static str) {
    let _ = tokio::task::spawn_blocking(move || fire(name)).await;
}

#[cfg(not(feature = "failpoints"))]
#[inline(always)]
pub(crate) async fn pause(_name: &'static str) {}

/// [`fire`] evaluated on a blocking thread, for async code: a `pause` action holds the caller
/// without blocking an async worker, then this returns false; `return` makes it true.
#[cfg(feature = "failpoints")]
pub(crate) async fn fire_async(name: &'static str) -> bool {
    tokio::task::spawn_blocking(move || fire(name))
        .await
        .unwrap_or(false)
}

#[cfg(not(feature = "failpoints"))]
#[inline(always)]
pub(crate) async fn fire_async(_name: &'static str) -> bool {
    false
}
