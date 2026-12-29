//! The one loop that takes the user's messages (`sending.rs`) and changes (`changing.rs`) from the
//! outbox to WhatsApp: while the connection is up, when something was stored, when a wait ends, and
//! on every connect, never on a timer of its own (REL-SEND-04). One loop for both, so that a fix to
//! how a dropped connection is handled lands once (BUILD-QA-06).
//!
//! A connection that goes puts back what waited for its ack, uncounted, to be written again on the
//! next one; so does a start, for what waited when the app closed.

use super::status::{Phase, Status};
use crate::engine::batch::Batch;
use crate::engine::ingest::{Ingest, now_ms, stopped};
use crate::engine::store::StoreError;
use diesel::sqlite::SqliteConnection;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::sleep;
use whatsapp_rust::async_trait;

/// The longest wait without a look, in case the clock jumped.
const LONGEST: Duration = Duration::from_secs(15 * 60);
/// Things are stored in bursts; one look after them is enough. Short: a message should leave soon
/// after the user sent it.
const AFTER_WRITES: Duration = Duration::from_millis(50);

/// What the loop asks of the store for one kind of item (`sends.rs`, `changes.rs`).
pub(super) struct Queue<T> {
    /// What waited for its ack goes again, uncounted.
    pub(super) connection_lost: fn(&mut Batch) -> Result<(), StoreError>,
    /// Whether anything can never go, which `drop_dead` takes out. Only a write with something to
    /// do: each write is a revision, which wakes this loop again.
    pub(super) any_dead: fn(&mut SqliteConnection) -> Result<bool, StoreError>,
    pub(super) drop_dead: fn(&mut Batch) -> Result<(), StoreError>,
    /// What is due now, in the order it goes.
    pub(super) due: fn(&mut SqliteConnection, i64) -> Result<Vec<T>, StoreError>,
    /// When the next wait ends.
    pub(super) next_due: fn(&mut SqliteConnection, i64) -> Result<Option<i64>, StoreError>,
    /// A line in the app's log for what is due, with counts only (SEC-LOG-01).
    pub(super) log_due: fn(&[T]),
}

/// One try of one item. `false`: the store can't be written; stop for now.
#[async_trait]
pub(super) trait Attempt<T: Sync>: Send + Sync {
    async fn one(&self, ingest: &Ingest, status: &watch::Receiver<Status>, item: &T, now: i64) -> bool;
}

pub(super) fn connected(status: &watch::Receiver<Status>) -> bool {
    status.borrow().phase == Phase::Connected
}

/// Runs until `stop`.
pub(super) async fn keep_going<T: Send + Sync + 'static>(
    ingest: &Ingest,
    queue: Queue<T>,
    tries: &impl Attempt<T>,
    status: watch::Receiver<Status>,
    stop: watch::Receiver<bool>,
) {
    // Every drop of the connection, also one that is over before the loop looks again (while it
    // writes, or waits for the store): the watch keeps only the newest state.
    let dropped = AtomicBool::new(false);
    let mut watched = status.clone();
    let drops = async {
        let status = &mut watched;
        loop {
            if status.wait_for(|status| status.phase != Phase::Connected).await.is_err() {
                return;
            }
            dropped.store(true, Ordering::Release);
            if status.wait_for(|status| status.phase == Phase::Connected).await.is_err() {
                return;
            }
        }
    };
    tokio::select! {
        () = while_connected(ingest, queue, tries, status, stop, &dropped) => {}
        () = drops => {}
    }
}

async fn while_connected<T: Send + Sync + 'static>(
    ingest: &Ingest,
    queue: Queue<T>,
    tries: &impl Attempt<T>,
    mut status: watch::Receiver<Status>,
    stop: watch::Receiver<bool>,
    dropped: &AtomicBool,
) {
    let mut committed = ingest.committed();
    // What waited for an ack before the app closed goes again on this run's first connection.
    let _ = ingest.write(queue.connection_lost).await;
    loop {
        if dropped.swap(false, Ordering::AcqRel) || !connected(&status) {
            // The connection went, maybe while a write ran or another wait won below, and maybe it
            // is back already: what waited for its ack goes again, uncounted.
            let _ = ingest.write(queue.connection_lost).await;
        }
        tokio::select! {
            up = status.wait_for(|status| status.phase == Phase::Connected) => {
                if up.is_err() {
                    return;
                }
            }
            () = stopped(stop.clone()) => return,
        }
        committed.borrow_and_update();
        if ingest.store().read(queue.any_dead).await.unwrap_or(false) {
            let _ = ingest.write(queue.drop_dead).await;
        }
        let now = now_ms();
        let due = ingest.store().read(move |c| (queue.due)(c, now)).await.unwrap_or_default();
        if !due.is_empty() {
            (queue.log_due)(&due);
        }
        for item in due {
            if !connected(&status) || !tries.one(ingest, &status, &item, now).await {
                break;
            }
        }
        let next = ingest.store().read(move |c| (queue.next_due)(c, now)).await.ok().flatten();
        let wait = next.map_or(LONGEST, |at| Duration::from_millis(u64::try_from(at - now_ms()).unwrap_or(0)).min(LONGEST));
        tokio::select! {
            changed = committed.changed() => {
                if changed.is_err() {
                    return;
                }
                sleep(AFTER_WRITES).await;
            }
            () = sleep(wait), if next.is_some() => {}
            // A bool, not the watch's guard, which can't be held over the write below.
            closed = async { status.wait_for(|status| status.phase != Phase::Connected).await.is_err() } => {
                if closed {
                    return;
                }
                // Uncounted: the wait for the ack ended with the connection.
                let _ = ingest.write(queue.connection_lost).await;
            }
            () = stopped(stop.clone()) => return,
        }
    }
}
