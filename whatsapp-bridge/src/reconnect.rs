//! Getting back online soon after the connection drops (plan-02 stage 2c retest, 2026-12-11).
//!
//! The library reconnects on its own, waiting between attempts on a Fibonacci backoff that grows
//! to 15 minutes, as WhatsApp Web does. WhatsApp Web also reconnects as soon as the browser says
//! it is online again. Nothing tells the library that here, and a network can come back without
//! Windows seeing any change (a phone hotspot whose mobile data is turned back on). In the 2c
//! retest the app stayed offline for minutes after the network was back, with two messages
//! waiting to go and new ones not arriving.
//!
//! So while the connection is down, the bridge watches the library's reconnect counters and cuts
//! a wait between two attempts short. It does that with `pause` and then `resume`, the library's
//! own way to end a backoff, which costs no penalty. A wait is cut:
//! - at once when the app asks (Windows reported a network change, or the user sent a message
//!   while offline);
//! - after `URGENT_WAIT_CAP_MS` while a message is waiting to be sent;
//! - otherwise after a limit that starts at `IDLE_WAIT_CAP_MIN_MS` and doubles after every cut
//!   that didn't bring the connection back, up to `IDLE_WAIT_CAP_MAX_MS`, so a PC that stays
//!   offline isn't kept busy.
//!
//! A connect attempt is never cut unless it has run far past the library's own connect timeout.
//! Cuts are at least `MIN_CUT_INTERVAL_MS` apart, and after the server asked the app to slow down
//! (stream error 429) nothing is cut until the next connection.
//!
//! Plain state, so it can be unit tested. The task that drives it is `spawn_reconnect_watch` in
//! lib.rs.

use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};

/// Longest wait between attempts while a message is waiting to be sent.
pub(crate) const URGENT_WAIT_CAP_MS: u64 = 15_000;
/// Longest wait between attempts with nothing waiting to be sent, at first and at most.
pub(crate) const IDLE_WAIT_CAP_MIN_MS: u64 = 30_000;
pub(crate) const IDLE_WAIT_CAP_MAX_MS: u64 = 120_000;
/// Shortest time between two cuts.
pub(crate) const MIN_CUT_INTERVAL_MS: u64 = 5_000;
/// An attempt still going after this long is treated as stuck and cut too. The library gives the
/// socket 20 s to open, and the handshake after it is quick.
pub(crate) const STUCK_ATTEMPT_MS: u64 = 60_000;

/// Reasons the app can give for a reconnect, as passed to `wa_reconnect_now`.
pub(crate) const REASON_NETWORK_CHANGED: i32 = 1;
pub(crate) const REASON_MESSAGE_WAITING: i32 = 2;

const REQUESTED: u8 = 1;
const REQUESTED_URGENT: u8 = 2;

/// Requests from the app not yet seen by the watch task.
static PENDING_REQUEST: AtomicU8 = AtomicU8::new(0);
/// Set when the server sends stream error 429, cleared by the next connection.
pub(crate) static SERVER_ASKED_TO_SLOW_DOWN: AtomicBool = AtomicBool::new(false);
/// Wakes the watch task: the connection dropped, or the app asked for a reconnect.
pub(crate) static WAKE: LazyLock<tokio::sync::Notify> = LazyLock::new(tokio::sync::Notify::new);

/// Records a request from the app and wakes the watch task. Returns false for an unknown reason.
pub(crate) fn request(reason: i32) -> bool {
    let bits = match reason {
        REASON_NETWORK_CHANGED => REQUESTED,
        REASON_MESSAGE_WAITING => REQUESTED | REQUESTED_URGENT,
        _ => return false,
    };
    PENDING_REQUEST.fetch_or(bits, Ordering::SeqCst);
    WAKE.notify_one();
    true
}

/// Takes the requests made since the last call: (requested, urgent).
pub(crate) fn take_request() -> (bool, bool) {
    let bits = PENDING_REQUEST.swap(0, Ordering::SeqCst);
    (bits & REQUESTED != 0, bits & REQUESTED_URGENT != 0)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    /// A connect attempt is running (or the watch doesn't know yet).
    Attempting,
    /// The library is waiting before its next attempt.
    Waiting,
}

/// Why a wait was cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cut {
    Requested,
    MessageWaiting,
    Idle,
    StuckAttempt,
}

impl Cut {
    pub(crate) fn describe(self) -> &'static str {
        match self {
            Cut::Requested => "the app asked",
            Cut::MessageWaiting => "a message is waiting to be sent",
            Cut::Idle => "the wait ran long",
            Cut::StuckAttempt => "a connect attempt ran far too long",
        }
    }
}

/// What the watch knows about one outage, from its first look while disconnected until the next
/// connection.
pub(crate) struct ReconnectWatch {
    /// The library's attempt counter (`StatsSnapshot::reconnects`): it goes up when an attempt
    /// starts.
    attempts: u64,
    /// The library's backoff step (`StatsSnapshot::reconnect_errors`): it changes when an attempt
    /// has failed and a wait starts.
    step: u32,
    phase: Phase,
    phase_since_ms: u64,
    last_cut_ms: Option<u64>,
    idle_cap_ms: u64,
    requested: bool,
    urgent: bool,
    started_ms: u64,
    cuts: u32,
}

impl ReconnectWatch {
    pub(crate) fn new(attempts: u64, step: u32, now_ms: u64) -> Self {
        Self {
            attempts,
            step,
            // Not known yet: the first change of either counter says which.
            phase: Phase::Attempting,
            phase_since_ms: now_ms,
            last_cut_ms: None,
            idle_cap_ms: IDLE_WAIT_CAP_MIN_MS,
            requested: false,
            urgent: false,
            started_ms: now_ms,
            cuts: 0,
        }
    }

    /// Takes in the library's counters. When both changed since the last look the order is not
    /// known; a wait is assumed, since every attempt that fails ends in one.
    pub(crate) fn observe(&mut self, attempts: u64, step: u32, now_ms: u64) {
        let attempt_started = attempts != self.attempts;
        let wait_started = step != self.step;
        self.attempts = attempts;
        self.step = step;
        if wait_started {
            self.phase = Phase::Waiting;
            self.phase_since_ms = now_ms;
        } else if attempt_started {
            self.phase = Phase::Attempting;
            self.phase_since_ms = now_ms;
        }
    }

    /// The app asked for a reconnect. A request about a waiting message also keeps the short
    /// limit for the rest of this outage.
    pub(crate) fn request(&mut self, urgent: bool) {
        self.requested = true;
        self.urgent |= urgent;
    }

    /// Whether to cut the current wait now. `message_waiting` is true while a written message
    /// has no ack yet.
    pub(crate) fn decide(&self, now_ms: u64, message_waiting: bool, slow_down: bool) -> Option<Cut> {
        if slow_down {
            return None;
        }
        if let Some(last) = self.last_cut_ms
            && now_ms.saturating_sub(last) < MIN_CUT_INTERVAL_MS
        {
            return None;
        }
        let elapsed = now_ms.saturating_sub(self.phase_since_ms);
        match self.phase {
            Phase::Attempting => (elapsed >= STUCK_ATTEMPT_MS).then_some(Cut::StuckAttempt),
            Phase::Waiting => {
                if self.requested {
                    Some(Cut::Requested)
                } else if (message_waiting || self.urgent) && elapsed >= URGENT_WAIT_CAP_MS {
                    Some(Cut::MessageWaiting)
                } else if elapsed >= self.idle_cap_ms {
                    Some(Cut::Idle)
                } else {
                    None
                }
            }
        }
    }

    /// Records a cut. The library starts an attempt right after it.
    pub(crate) fn cut(&mut self, now_ms: u64, cut: Cut) {
        self.last_cut_ms = Some(now_ms);
        self.requested = false;
        self.phase = Phase::Attempting;
        self.phase_since_ms = now_ms;
        self.cuts = self.cuts.saturating_add(1);
        if cut == Cut::Idle {
            self.idle_cap_ms = (self.idle_cap_ms * 2).min(IDLE_WAIT_CAP_MAX_MS);
        }
    }

    /// How long this outage has lasted, and how many waits were cut in it (for the log).
    pub(crate) fn summary(&self, now_ms: u64) -> (u64, u32) {
        (now_ms.saturating_sub(self.started_ms) / 1000, self.cuts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A watch that has just seen an attempt fail and a wait start, at time `t`.
    fn waiting_at(t: u64) -> ReconnectWatch {
        let mut w = ReconnectWatch::new(0, 0, 0);
        w.observe(1, 1, t);
        w
    }

    #[test]
    fn nothing_is_cut_before_the_first_change_or_during_an_attempt() {
        let mut w = ReconnectWatch::new(3, 0, 0);
        assert_eq!(w.decide(50_000, true, false), None);
        w.request(true);
        assert_eq!(w.decide(50_000, true, false), None, "a request waits for the attempt to end");
        w.observe(4, 0, 50_000);
        assert_eq!(w.decide(100_000, true, false), None);
    }

    #[test]
    fn a_request_cuts_the_next_wait_at_once() {
        let mut w = ReconnectWatch::new(0, 0, 0);
        w.request(false);
        w.observe(0, 1, 1_000);
        assert_eq!(w.decide(1_000, false, false), Some(Cut::Requested));
        w.cut(1_000, Cut::Requested);
        w.observe(1, 0, 2_000);
        w.observe(2, 1, 3_000);
        assert_eq!(w.decide(4_000, false, false), None, "the request is used up");
    }

    #[test]
    fn a_waiting_message_shortens_the_limit() {
        let w = waiting_at(10_000);
        assert_eq!(w.decide(10_000 + URGENT_WAIT_CAP_MS - 1, true, false), None);
        assert_eq!(w.decide(10_000 + URGENT_WAIT_CAP_MS, true, false), Some(Cut::MessageWaiting));
        assert_eq!(w.decide(10_000 + URGENT_WAIT_CAP_MS, false, false), None);
    }

    #[test]
    fn a_request_about_a_message_keeps_the_short_limit_for_the_outage() {
        let mut w = waiting_at(0);
        w.request(true);
        w.cut(0, Cut::Requested);
        w.observe(2, 2, 20_000);
        assert_eq!(w.decide(20_000 + URGENT_WAIT_CAP_MS, false, false), Some(Cut::MessageWaiting));
    }

    #[test]
    fn the_idle_limit_doubles_after_each_cut_up_to_the_most() {
        let mut w = waiting_at(0);
        let mut t = 0;
        let mut step = 1;
        let mut expected = IDLE_WAIT_CAP_MIN_MS;
        for _ in 0..6 {
            assert_eq!(w.decide(t + expected - 1, false, false), None);
            assert_eq!(w.decide(t + expected, false, false), Some(Cut::Idle));
            t += expected;
            w.cut(t, Cut::Idle);
            step += 1;
            w.observe(step as u64, step, t);
            expected = (expected * 2).min(IDLE_WAIT_CAP_MAX_MS);
        }
        assert_eq!(expected, IDLE_WAIT_CAP_MAX_MS);
    }

    #[test]
    fn cuts_are_spaced_and_a_429_stops_them() {
        let mut w = waiting_at(0);
        w.request(false);
        assert_eq!(w.decide(0, false, true), None, "the server asked to slow down");
        w.cut(0, Cut::Requested);
        w.observe(2, 2, 1_000);
        w.request(false);
        assert_eq!(w.decide(MIN_CUT_INTERVAL_MS - 1, false, false), None);
        assert_eq!(w.decide(MIN_CUT_INTERVAL_MS, false, false), Some(Cut::Requested));
    }

    #[test]
    fn an_attempt_that_never_ends_is_cut() {
        let mut w = waiting_at(0);
        w.observe(2, 1, 1_000);
        assert_eq!(w.decide(1_000 + STUCK_ATTEMPT_MS - 1, true, false), None);
        assert_eq!(w.decide(1_000 + STUCK_ATTEMPT_MS, true, false), Some(Cut::StuckAttempt));
    }

    #[test]
    fn only_known_reasons_are_accepted() {
        assert!(!request(0));
        assert!(!request(3));
        let _ = take_request();
        assert!(request(REASON_NETWORK_CHANGED));
        assert_eq!(take_request(), (true, false));
        assert!(request(REASON_MESSAGE_WAITING));
        assert_eq!(take_request(), (true, true));
        assert_eq!(take_request(), (false, false));
    }
}
