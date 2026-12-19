//! Delivery counters for today's bridge (plan-09 stage A2, the minimal form of `REL-OBS-01`).
//!
//! They answer "how many messages reach the PC, and how many could a crash lose": what the
//! library handed over, what the bridge kept, what reached `cache.json`, and what was sent and
//! acknowledged. They count this run only (since the DLL loaded) and are written to the log as
//! one line, never persisted. The engine (plan-09 phase B) replaces them with counters persisted
//! per day.
//!
//! Numbers only, never content, names or IDs (`SEC-LOG-01`).
//!
//! Without an `InboundDurabilityHook` the library acknowledges every decrypted message to
//! WhatsApp at once, before the bridge sees it (reliability review R1). So "received" is also
//! "acknowledged", and "received but not saved yet" is what a crash at that moment would lose.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

/// What is counted. The order is the order of the log line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Count {
    /// Messages the library decrypted and handed to the bridge (`on_message`). Each was already
    /// acknowledged to WhatsApp.
    Received,
    /// Status updates (`status@broadcast`): ignored on purpose.
    StatusBroadcast,
    /// Reactions: applied to the message they react to.
    Reaction,
    /// HD copies of a photo or video: applied to the standard copy (part 2e).
    HdCopy,
    /// Protocol messages and stubs with nothing to show (E2EE notices and the like).
    NothingToShow,
    /// Messages the user had already deleted for themselves, on the phone or here: not stored.
    DeletedForMe,
    /// Messages the bridge stored as new.
    StoredNew,
    /// Messages the bridge already had: a redelivery, an edit or a delete for everyone.
    StoredKnown,
    /// History sync chunks processed.
    HistoryChunks,
    /// Messages in those chunks.
    HistoryMessages,
    /// Sends WhatsApp's server accepted on the socket (the write, not yet the ack).
    SendWritten,
    /// Sends whose write failed; the app's outbox tries again.
    SendWriteFailed,
    /// Sends WhatsApp acknowledged (`ServerAck`, class `message`).
    ServerAcked,
    /// Sends WhatsApp rejected (an ack with an error code).
    ServerRejected,
    /// Written sends with no ack after 30 s on a connection that looked up.
    AckTimeout,
    /// Completed `cache.json` writes.
    CacheSaves,
}

const COUNT_KINDS: usize = 16;

impl Count {
    const fn index(self) -> usize {
        self as usize
    }
}

/// The counters and what the log has seen of them. One global instance, `COUNTERS`; tests make
/// their own.
pub(crate) struct Counters {
    values: [AtomicU64; COUNT_KINDS],
    /// `StoredNew` as it was when the newest completed `cache.json` write copied the messages.
    saved_upto: AtomicU64,
    last_save_ms: AtomicU64,
    last_save_kb: AtomicU64,
    log_state: Mutex<LogState>,
}

#[derive(Default)]
struct LogState {
    last_logged: Option<Snapshot>,
    last_logged_at_ms: u64,
}

/// A copy of the counters at one moment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Snapshot {
    values: [u64; COUNT_KINDS],
    saved_upto: u64,
}

impl Snapshot {
    pub(crate) fn get(&self, c: Count) -> u64 {
        self.values[c.index()]
    }

    /// Received messages that no counter explains. Should be 0; anything else is a path that
    /// drops a message without saying so.
    pub(crate) fn unexplained(&self) -> u64 {
        let explained = self.get(Count::StatusBroadcast)
            + self.get(Count::Reaction)
            + self.get(Count::HdCopy)
            + self.get(Count::NothingToShow)
            + self.get(Count::DeletedForMe)
            + self.get(Count::StoredNew)
            + self.get(Count::StoredKnown);
        self.get(Count::Received).saturating_sub(explained)
    }

    /// New messages not in `cache.json` yet: what a crash now would lose from the bridge's copy.
    pub(crate) fn not_saved_yet(&self) -> u64 {
        self.get(Count::StoredNew).saturating_sub(self.saved_upto)
    }
}

/// The least time between two log lines that aren't forced.
pub(crate) const LOG_INTERVAL_MS: u64 = 60_000;

impl Counters {
    pub(crate) const fn new() -> Self {
        Self {
            values: [const { AtomicU64::new(0) }; COUNT_KINDS],
            saved_upto: AtomicU64::new(0),
            last_save_ms: AtomicU64::new(0),
            last_save_kb: AtomicU64::new(0),
            log_state: Mutex::new(LogState { last_logged: None, last_logged_at_ms: 0 }),
        }
    }

    pub(crate) fn add(&self, c: Count) {
        self.add_n(c, 1);
    }

    pub(crate) fn add_n(&self, c: Count, n: u64) {
        self.values[c.index()].fetch_add(n, Ordering::Relaxed);
    }

    /// Read just before a cache write copies the messages, and passed to `cache_saved` once that
    /// write is on disk.
    pub(crate) fn stored_new_now(&self) -> u64 {
        self.values[Count::StoredNew.index()].load(Ordering::Relaxed)
    }

    /// A `cache.json` write finished. `stored_new_at_copy` is `stored_new_now()` from before its copy.
    pub(crate) fn cache_saved(&self, stored_new_at_copy: u64, took_ms: u64, bytes: u64) {
        self.saved_upto.fetch_max(stored_new_at_copy, Ordering::Relaxed);
        self.last_save_ms.store(took_ms, Ordering::Relaxed);
        self.last_save_kb.store(bytes / 1024, Ordering::Relaxed);
        self.add(Count::CacheSaves);
    }

    pub(crate) fn snapshot(&self) -> Snapshot {
        let mut values = [0u64; COUNT_KINDS];
        for (slot, v) in values.iter_mut().zip(self.values.iter()) {
            *slot = v.load(Ordering::Relaxed);
        }
        Snapshot { values, saved_upto: self.saved_upto.load(Ordering::Relaxed) }
    }

    /// The log line, if one is due: the counters changed since the last line, and either `force`
    /// is set or at least `LOG_INTERVAL_MS` passed. `now_ms` is any monotonic clock in ms.
    pub(crate) fn line_if_due(&self, now_ms: u64, force: bool, reason: &str) -> Option<String> {
        let snap = self.snapshot();
        let mut state = self.log_state.lock().unwrap_or_else(|p| p.into_inner());
        if state.last_logged == Some(snap) {
            return None;
        }
        if !force && state.last_logged.is_some() && now_ms.saturating_sub(state.last_logged_at_ms) < LOG_INTERVAL_MS {
            return None;
        }
        state.last_logged = Some(snap);
        state.last_logged_at_ms = now_ms;
        drop(state);
        Some(self.format_line(&snap, reason))
    }

    fn format_line(&self, s: &Snapshot, reason: &str) -> String {
        format!(
            "Delivery counters ({reason}, this run): received {} (acknowledged to WhatsApp on receipt), \
             stored new {}, already known {}, reactions {}, HD copies {}, nothing to show {}, deleted for me {}, status updates {}, \
             unexplained {}; cache.json writes {}, new messages not in cache.json yet {}, last write {} ms ({} KB); \
             history chunks {}, history messages {}; sends written {}, write failures {}, server acks {}, \
             rejected {}, no ack after 30 s {}.",
            s.get(Count::Received),
            s.get(Count::StoredNew),
            s.get(Count::StoredKnown),
            s.get(Count::Reaction),
            s.get(Count::HdCopy),
            s.get(Count::NothingToShow),
            s.get(Count::DeletedForMe),
            s.get(Count::StatusBroadcast),
            s.unexplained(),
            s.get(Count::CacheSaves),
            s.not_saved_yet(),
            self.last_save_ms.load(Ordering::Relaxed),
            self.last_save_kb.load(Ordering::Relaxed),
            s.get(Count::HistoryChunks),
            s.get(Count::HistoryMessages),
            s.get(Count::SendWritten),
            s.get(Count::SendWriteFailed),
            s.get(Count::ServerAcked),
            s.get(Count::ServerRejected),
            s.get(Count::AckTimeout),
        )
    }
}

/// The bridge's counters.
pub(crate) static COUNTERS: Counters = Counters::new();

/// Counts one event.
pub(crate) fn add(c: Count) {
    COUNTERS.add(c);
}

/// Counts `n` events.
pub(crate) fn add_n(c: Count, n: u64) {
    COUNTERS.add_n(c, n);
}

/// Monotonic ms since the first call, for the log interval.
fn monotonic_ms() -> u64 {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    START.get_or_init(std::time::Instant::now).elapsed().as_millis() as u64
}

/// Logs the counters if they changed and a line is due (see `Counters::line_if_due`).
/// `reason` is a fixed label such as "disconnected".
pub(crate) fn log_if_due(force: bool, reason: &str) {
    if let Some(line) = COUNTERS.line_if_due(monotonic_ms(), force, reason) {
        crate::bridge_log(crate::BRIDGE_LOG_INFO, &line);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_received_message_is_explained_by_one_outcome() {
        let c = Counters::new();
        for _ in 0..8 {
            c.add(Count::Received);
        }
        c.add(Count::StatusBroadcast);
        c.add(Count::Reaction);
        c.add(Count::HdCopy);
        c.add(Count::NothingToShow);
        c.add(Count::DeletedForMe);
        c.add_n(Count::StoredNew, 2);
        c.add(Count::StoredKnown);

        assert_eq!(c.snapshot().unexplained(), 0);

        c.add(Count::Received);
        assert_eq!(c.snapshot().unexplained(), 1);
    }

    #[test]
    fn not_saved_yet_counts_new_messages_after_the_last_completed_write() {
        let c = Counters::new();
        c.add_n(Count::StoredNew, 5);
        let at_copy = c.stored_new_now();
        c.add_n(Count::StoredNew, 3);
        assert_eq!(c.snapshot().not_saved_yet(), 8);

        c.cache_saved(at_copy, 40, 2_500_000);
        let s = c.snapshot();
        assert_eq!(s.not_saved_yet(), 3);
        assert_eq!(s.get(Count::CacheSaves), 1);

        // A write that copied earlier and finished later never moves the mark back.
        c.cache_saved(2, 10, 1024);
        assert_eq!(c.snapshot().not_saved_yet(), 3);
    }

    #[test]
    fn a_line_is_logged_only_when_something_changed_and_one_is_due() {
        let c = Counters::new();
        c.add(Count::Received);
        c.add(Count::StoredNew);

        assert!(c.line_if_due(1_000, false, "test").is_some(), "the first line is always due");
        assert!(c.line_if_due(2_000, true, "test").is_none(), "nothing changed");

        c.add(Count::Received);
        c.add(Count::StoredNew);
        assert!(c.line_if_due(2_000, false, "test").is_none(), "within the interval");
        assert!(c.line_if_due(2_000, true, "test").is_some(), "forced");

        c.add(Count::SendWritten);
        assert!(c.line_if_due(2_000 + LOG_INTERVAL_MS, false, "test").is_some(), "interval passed");
    }

    #[test]
    fn the_line_holds_numbers_and_labels_only() {
        let c = Counters::new();
        c.add_n(Count::Received, 1_234);
        c.add_n(Count::StoredNew, 1_200);
        c.add_n(Count::StoredKnown, 34);
        c.cache_saved(1_100, 85, 48 * 1024 * 1024);
        c.add_n(Count::HistoryMessages, 9_876_543);

        let line = c.line_if_due(0, true, "disconnected").expect("a line");

        assert!(line.starts_with("Delivery counters (disconnected, this run): received 1234 "), "{line}");
        assert!(line.contains("unexplained 0;"), "{line}");
        assert!(line.contains("new messages not in cache.json yet 100,"), "{line}");
        assert!(line.contains("last write 85 ms (49152 KB)"), "{line}");
        // The app's log redactor hashes runs of 8+ digits as phone numbers.
        let longest_digit_run = line
            .split(|ch: char| !ch.is_ascii_digit())
            .map(str::len)
            .max()
            .unwrap_or(0);
        assert!(longest_digit_run < 8, "{line}");
        assert!(line.is_ascii(), "{line}");
    }
}
