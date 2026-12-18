//! Timing of the sync stages (plan-09 stage A2, plan-05 lever 9): how long the phone takes to
//! send the first history after pairing, how long the bridge spends decoding and applying each
//! chunk, when the recent history is complete, how long the offline drain takes after a
//! reconnect, and when the initial sync is called done.
//!
//! Plan-05 measured 10 to 30 minutes for the first sync after a sign-in; these lines say which
//! stage takes the time (waiting for the phone, decoding, applying, or the app). Each function
//! returns the line to log, or `None`; the `note_*` wrappers log through `bridge_log`.
//!
//! Numbers and fixed labels only (`SEC-LOG-01`). Durations are ms, or seconds from 10,000,000 ms
//! on, because the app's log redactor hashes runs of 8 or more digits.

use std::sync::Mutex;
use std::time::Instant;

#[derive(Default)]
pub(crate) struct SyncTimeline {
    paired_at: Option<Instant>,
    connected_at: Option<Instant>,
    first_chunk_logged: bool,
    recent_logged: bool,
    sync_done_logged: bool,
    chunks: u64,
    messages: u64,
    decode_ms: u64,
    apply_ms: u64,
    offline: Option<(Instant, u64)>,
}

/// Formats a duration in ms so no number reaches 8 digits.
pub(crate) fn fmt_ms(ms: u128) -> String {
    if ms < 10_000_000 {
        format!("{ms} ms")
    } else {
        format!("{:.1} s", ms as f64 / 1000.0)
    }
}

fn since(start: Option<Instant>, now: Instant) -> Option<u128> {
    start.map(|s| now.saturating_duration_since(s).as_millis())
}

impl SyncTimeline {
    /// A new pairing (QR scanned): its history sync follows.
    pub(crate) fn paired(&mut self, now: Instant) {
        *self = SyncTimeline { paired_at: Some(now), connected_at: self.connected_at, ..Default::default() };
    }

    /// A connection came up. The offline drain and, on a launch, the initial sync are timed from here.
    /// A pairing whose sync isn't done keeps its own timeline: the library reconnects once right
    /// after a pairing, before the history arrives.
    pub(crate) fn connected(&mut self, now: Instant) {
        if self.paired_at.is_none() {
            *self = SyncTimeline::default();
        }
        self.connected_at = Some(now);
        self.sync_done_logged = false;
        self.offline = None;
    }

    /// The connection dropped. The offline preview of the next one arrives before `connected()`,
    /// so without this its time would count from the connection that is gone (Ashish's Wi-Fi test,
    /// 2026-12-18: "791937 ms after connecting"). A pairing keeps its own timeline, as above.
    pub(crate) fn disconnected(&mut self) {
        self.connected_at = None;
        self.offline = None;
    }

    /// The start of the sync the times refer to: the pairing if there is one, else the connection.
    fn origin(&self) -> (Option<Instant>, &'static str) {
        match self.paired_at {
            Some(p) => (Some(p), "pairing"),
            None => (self.connected_at, "connecting"),
        }
    }

    /// One history chunk processed. `decode_ms` is reading the chunk, `apply_ms` merging it into
    /// the bridge's maps. Returns the lines to log: the first chunk's arrival once, and the end
    /// of the recent history once.
    pub(crate) fn history_chunk(
        &mut self,
        now: Instant,
        sync_type: i32,
        progress: i32,
        messages: u64,
        decode_ms: u64,
        apply_ms: u64,
        is_on_demand: bool,
    ) -> Vec<String> {
        let mut lines = Vec::new();
        if is_on_demand {
            return lines;
        }
        self.chunks += 1;
        self.messages += messages;
        self.decode_ms += decode_ms;
        self.apply_ms += apply_ms;

        let (origin, label) = self.origin();
        if !self.first_chunk_logged {
            self.first_chunk_logged = true;
            if let Some(ms) = since(origin, now) {
                lines.push(format!("Sync timing: first history chunk {} after {label} (type {sync_type}).", fmt_ms(ms)));
            }
        }
        // As the bridge decides it (AWAITING_RECENT_HISTORY): RECENT at 100 %, or FULL started.
        let recent_complete = (sync_type == 3 && progress >= 100) || sync_type == 2;
        if recent_complete && !self.recent_logged {
            self.recent_logged = true;
            let after = since(origin, now).map(|ms| format!(" {} after {label}", fmt_ms(ms))).unwrap_or_default();
            lines.push(format!(
                "Sync timing: recent history complete{after}: {} chunks, {} messages, decoding {}, applying {}.",
                self.chunks,
                self.messages,
                fmt_ms(self.decode_ms as u128),
                fmt_ms(self.apply_ms as u128),
            ));
        }
        lines
    }

    /// WhatsApp announced `total` messages waiting since the last connection.
    /// It usually comes just before the connection is reported, so there is often no time to give.
    pub(crate) fn offline_preview(&mut self, now: Instant, total: u64) -> String {
        self.offline = Some((now, total));
        let after = since(self.connected_at, now)
            .map(|ms| format!(" {} after connecting", fmt_ms(ms)))
            .unwrap_or_default();
        format!("Sync timing: {total} offline messages announced{after}.")
    }

    /// The offline drain finished; `processed` is what the bridge handled meanwhile.
    pub(crate) fn offline_completed(&mut self, now: Instant, processed: u64) -> Option<String> {
        let (started, total) = self.offline.take()?;
        let drain = now.saturating_duration_since(started).as_millis();
        let after = since(self.connected_at, now)
            .map(|ms| format!(", {} after connecting", fmt_ms(ms)))
            .unwrap_or_default();
        Some(format!(
            "Sync timing: offline drain done in {} ({total} announced, {processed} handled by the bridge){after}.",
            fmt_ms(drain)
        ))
    }

    /// The bridge called the initial sync done (progress 100). Logged once per connection.
    pub(crate) fn initial_sync_done(&mut self, now: Instant) -> Option<String> {
        if self.sync_done_logged {
            return None;
        }
        self.sync_done_logged = true;
        let (origin, label) = self.origin();
        let ms = since(origin, now)?;
        let line = format!(
            "Sync timing: initial sync done {} after {label} ({} history chunks, {} messages).",
            fmt_ms(ms),
            self.chunks,
            self.messages
        );
        // History that keeps coming on this connection (the FULL sync runs on after the app is
        // usable) logs nothing more. The next sync is timed from its own connection.
        *self = SyncTimeline {
            connected_at: self.connected_at,
            sync_done_logged: true,
            first_chunk_logged: true,
            recent_logged: true,
            ..Default::default()
        };
        Some(line)
    }
}

static TIMELINE: Mutex<Option<SyncTimeline>> = Mutex::new(None);

fn with_timeline<R>(f: impl FnOnce(&mut SyncTimeline) -> R) -> R {
    let mut guard = TIMELINE.lock().unwrap_or_else(|p| p.into_inner());
    f(guard.get_or_insert_with(SyncTimeline::default))
}

fn log(line: Option<String>) {
    if let Some(line) = line {
        crate::bridge_log(crate::BRIDGE_LOG_INFO, &line);
    }
}

pub(crate) fn note_paired() {
    with_timeline(|t| t.paired(Instant::now()));
}

pub(crate) fn note_connected() {
    with_timeline(|t| t.connected(Instant::now()));
}

pub(crate) fn note_disconnected() {
    with_timeline(|t| t.disconnected());
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn note_history_chunk(sync_type: i32, progress: i32, messages: u64, decode_ms: u64, apply_ms: u64, is_on_demand: bool) {
    let lines = with_timeline(|t| t.history_chunk(Instant::now(), sync_type, progress, messages, decode_ms, apply_ms, is_on_demand));
    for line in lines {
        crate::bridge_log(crate::BRIDGE_LOG_INFO, &line);
    }
}

pub(crate) fn note_offline_preview(total: u64) {
    log(Some(with_timeline(|t| t.offline_preview(Instant::now(), total))));
}

pub(crate) fn note_offline_completed(processed: u64) {
    log(with_timeline(|t| t.offline_completed(Instant::now(), processed)));
}

pub(crate) fn note_initial_sync_done() {
    log(with_timeline(|t| t.initial_sync_done(Instant::now())));
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn at(start: Instant, ms: u64) -> Instant {
        start + Duration::from_millis(ms)
    }

    #[test]
    fn a_pairing_times_the_first_chunk_the_recent_history_and_the_end() {
        let t0 = Instant::now();
        let mut t = SyncTimeline::default();
        t.connected(t0);
        t.paired(at(t0, 2_000));

        let first = t.history_chunk(at(t0, 14_000), 0, 0, 120, 30, 20, false);
        assert_eq!(first, vec!["Sync timing: first history chunk 12000 ms after pairing (type 0).".to_string()]);

        assert!(t.history_chunk(at(t0, 20_000), 3, 40, 500, 100, 60, false).is_empty());
        // An on-demand chunk (older messages) doesn't count.
        assert!(t.history_chunk(at(t0, 21_000), 6, 0, 50, 5, 5, true).is_empty());

        let recent = t.history_chunk(at(t0, 32_000), 3, 100, 380, 70, 40, false);
        assert_eq!(
            recent,
            vec!["Sync timing: recent history complete 30000 ms after pairing: 3 chunks, 1000 messages, decoding 200 ms, applying 120 ms.".to_string()]
        );
        // Logged once.
        assert!(t.history_chunk(at(t0, 40_000), 2, 10, 10, 1, 1, false).is_empty());

        assert_eq!(
            t.initial_sync_done(at(t0, 62_000)).as_deref(),
            Some("Sync timing: initial sync done 60000 ms after pairing (4 history chunks, 1010 messages).")
        );
        assert!(t.initial_sync_done(at(t0, 63_000)).is_none());
        // FULL history still arriving on the same connection logs nothing.
        assert!(t.history_chunk(at(t0, 70_000), 2, 30, 900, 50, 40, false).is_empty());

        // After a reconnect, the next sync starts its own totals.
        t.connected(at(t0, 100_000));
        let next = t.history_chunk(at(t0, 100_500), 3, 100, 7, 1, 1, false);
        assert_eq!(next[0], "Sync timing: first history chunk 500 ms after connecting (type 3).");
        assert_eq!(
            next[1],
            "Sync timing: recent history complete 500 ms after connecting: 1 chunks, 7 messages, decoding 1 ms, applying 1 ms."
        );
    }

    #[test]
    fn a_launch_times_the_offline_drain_from_the_connection() {
        let t0 = Instant::now();
        let mut t = SyncTimeline::default();
        t.connected(t0);

        assert_eq!(
            t.offline_preview(at(t0, 900), 240),
            "Sync timing: 240 offline messages announced 900 ms after connecting."
        );
        assert_eq!(
            t.offline_completed(at(t0, 3_400), 238).as_deref(),
            Some("Sync timing: offline drain done in 2500 ms (240 announced, 238 handled by the bridge), 3400 ms after connecting.")
        );
        assert!(t.offline_completed(at(t0, 3_500), 238).is_none(), "one drain, one line");
        assert_eq!(
            t.initial_sync_done(at(t0, 4_000)).as_deref(),
            Some("Sync timing: initial sync done 4000 ms after connecting (0 history chunks, 0 messages).")
        );
    }

    #[test]
    fn a_preview_before_the_reconnect_is_reported_never_counts_from_the_old_connection() {
        let t0 = Instant::now();
        let mut t = SyncTimeline::default();
        t.connected(t0);
        t.initial_sync_done(at(t0, 1_000));

        t.disconnected();
        assert_eq!(t.offline_preview(at(t0, 800_000), 5), "Sync timing: 5 offline messages announced.");
        assert_eq!(
            t.offline_completed(at(t0, 800_006), 0).as_deref(),
            Some("Sync timing: offline drain done in 6 ms (5 announced, 0 handled by the bridge).")
        );
        t.connected(at(t0, 800_010));
        assert_eq!(
            t.initial_sync_done(at(t0, 801_310)).as_deref(),
            Some("Sync timing: initial sync done 1300 ms after connecting (0 history chunks, 0 messages).")
        );
    }

    #[test]
    fn the_reconnect_right_after_a_pairing_keeps_the_pairing_time() {
        let t0 = Instant::now();
        let mut t = SyncTimeline::default();
        t.paired(t0);
        t.disconnected();
        t.connected(at(t0, 2_000));
        let first = t.history_chunk(at(t0, 12_000), 0, 0, 120, 30, 20, false);
        assert_eq!(first, vec!["Sync timing: first history chunk 12000 ms after pairing (type 0).".to_string()]);
    }

    #[test]
    fn a_reconnect_logs_the_end_of_its_sync_again() {
        let t0 = Instant::now();
        let mut t = SyncTimeline::default();
        t.connected(t0);
        assert!(t.initial_sync_done(at(t0, 1_000)).is_some());
        t.connected(at(t0, 60_000));
        assert_eq!(
            t.initial_sync_done(at(t0, 61_500)).as_deref(),
            Some("Sync timing: initial sync done 1500 ms after connecting (0 history chunks, 0 messages).")
        );
    }

    #[test]
    fn long_durations_never_print_eight_digits() {
        assert_eq!(fmt_ms(9_999_999), "9999999 ms");
        assert_eq!(fmt_ms(12_345_678), "12345.7 s");
    }
}
