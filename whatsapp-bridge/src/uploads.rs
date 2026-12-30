//! Media uploads in flight (plan-02 stage 2b, UX-CHAT-32): progress events, cancel, the stall
//! watchdog, and the encrypted staging files kept between tries so an interrupted upload can
//! resume instead of starting over.
//!
//! Rules:
//! * One `UploadControl` per message ID while its upload runs. A second request for the same ID
//!   is refused, so one file is never uploaded twice at once.
//! * A stop (cancel, delete, sign-out, stall) sets a flag that the upload's readers check on
//!   every read. The library's blocking HTTP thread then gets an I/O error within one buffer and
//!   ends; dropping the upload future alone wouldn't stop it.
//! * A cancel is refused once the server has the file (`mark_uploaded`), so it can never stop a
//!   message the server may already have.
//! * Nothing here blocks, and no lock is held across an await or while calling out
//!   (ARCH-FFI-11, ARCH-FFI-15). `UPLOADS` and `STAGED` are small maps, never held together.

use std::collections::HashMap;
use std::io::Read;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;
// Tokio's clock, which is the system clock outside tests and can be paused in them.
use tokio::time::Instant;

/// An upload fails when no byte has moved for this long (counted from the start of each attempt
/// and from every read), so a slow upload that keeps moving never times out.
pub(crate) const STALL_TIMEOUT: Duration = Duration::from_secs(30);
/// Least time between two progress events for one upload (plus the first and last of a phase).
pub(crate) const PROGRESS_INTERVAL: Duration = Duration::from_millis(150);
/// A staging file kept for a retry is deleted after this long: the app's outbox gives up on the
/// message by then (ADR-P11).
pub(crate) const STAGED_MAX_AGE: Duration = Duration::from_secs(2 * 60 * 60);
/// How often the watchdog looks at an upload's last activity.
const WATCHDOG_INTERVAL: Duration = Duration::from_secs(1);

const STATE_RUNNING: u8 = 0;
const STATE_CANCELLED: u8 = 1;
const STATE_STALLED: u8 = 2;
const STATE_SHUTDOWN: u8 = 3;
const STATE_UPLOADED: u8 = 4;

/// Why an upload stopped before the server had the file.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Stop {
    /// The user cancelled it, or deleted the message.
    Cancelled,
    /// No byte moved for `STALL_TIMEOUT`.
    Stalled,
    /// Sign-out or quit.
    Shutdown,
}

/// What the progress event reports. Every attempt starts with `Preparing`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Phase {
    /// Waiting for the large-upload slot, or encrypting into the staging file.
    Preparing,
    /// `done` bytes of `total` handed to the HTTP client.
    Uploading,
    /// The server has the file; the message is being written.
    Uploaded,
    /// The attempt ended without the server having the file.
    Stopped,
}

impl Phase {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Phase::Preparing => "preparing",
            Phase::Uploading => "uploading",
            Phase::Uploaded => "uploaded",
            Phase::Stopped => "stopped",
        }
    }
}

/// How a failed upload ends, which decides what the app shows and whether the staging file is
/// kept for the next try.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Failure {
    /// Stopped by the user or a delete: "Not sent" with Retry.
    Cancelled,
    /// Sign-out or quit: the app keeps the message as it was.
    Shutdown,
    /// No byte moved for 30 s: it keeps the clock and goes again (ADR-P11).
    Stalled,
    /// A connection error: it keeps the clock and goes again (ADR-P11).
    Network,
    /// The media server answered with an error, or got the whole file and still didn't take it:
    /// "Not sent" with Retry.
    Refused,
}

impl Failure {
    pub(crate) fn from_stop(stop: Stop) -> Self {
        match stop {
            Stop::Cancelled => Failure::Cancelled,
            Stop::Stalled => Failure::Stalled,
            Stop::Shutdown => Failure::Shutdown,
        }
    }

    /// The status code the send completes with.
    pub(crate) fn status(self) -> std::ffi::c_int {
        match self {
            Failure::Cancelled => crate::WA_ERR_CANCELLED,
            // The client is going away. The app keeps the message as it was (the clock) and sends
            // it again after the next start, as for any send without a client.
            Failure::Shutdown => crate::WA_ERR_NO_CLIENT,
            Failure::Stalled => crate::WA_ERR_TIMEOUT,
            Failure::Network => crate::WA_ERR_NETWORK,
            Failure::Refused => crate::WA_ERR_REMOTE,
        }
    }

    /// True when the next try may resume from the same encrypted file.
    pub(crate) fn keeps_staging_file(self) -> bool {
        matches!(self, Failure::Stalled | Failure::Network)
    }

    pub(crate) fn describe(self) -> &'static str {
        match self {
            Failure::Cancelled => "cancelled",
            Failure::Shutdown => "stopped for sign-out or quit",
            Failure::Stalled => "no data moved for 30 s",
            Failure::Network => "connection error",
            Failure::Refused => "refused by the media server",
        }
    }
}

/// Sorts an upload error into a `Failure`. The server answered with an HTTP status, or the
/// attempt cap was reached after at least one attempt sent the whole body: it refused the file
/// (the library keeps only the last error, and the cap's own error hides the status before it).
/// Any other error is the network and the message goes again later: no connection, a reset, DNS,
/// a media-connection request that failed offline, a connection lost while waiting for the
/// answer to a whole body, or the cap reached by attempts that were all cut short.
pub(crate) fn classify(err: &(dyn std::error::Error + 'static), cap_hit_after_whole_body: bool) -> Failure {
    let mut next: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = next {
        if e.downcast_ref::<whatsapp_rust::http::HttpStatusError>().is_some() {
            return Failure::Refused;
        }
        next = e.source();
    }
    if cap_hit_after_whole_body { Failure::Refused } else { Failure::Network }
}

/// One upload while it runs. Shared by the send task, its readers on the HTTP thread, the
/// watchdog and `cancel`.
pub(crate) struct UploadControl {
    id: String,
    state: AtomicU8,
    started: Instant,
    /// Milliseconds after `started` when a byte last moved or an attempt began.
    last_activity_ms: AtomicU64,
    /// Milliseconds after `started` of the last progress event; `u64::MAX` before the first.
    last_report_ms: AtomicU64,
    wake: tokio::sync::Notify,
    /// Where its progress goes instead of an event of its own (`begin_reporting`).
    reporter: Option<Reporter>,
}

/// Takes an upload's progress: its phase and the bytes done.
pub(crate) type Reporter = Box<dyn Fn(Phase, u64) + Send + Sync>;

impl UploadControl {
    fn new(id: &str, reporter: Option<Reporter>) -> Self {
        Self {
            id: id.to_string(),
            state: AtomicU8::new(STATE_RUNNING),
            started: Instant::now(),
            last_activity_ms: AtomicU64::new(0),
            last_report_ms: AtomicU64::new(u64::MAX),
            wake: tokio::sync::Notify::new(),
            reporter,
        }
    }

    /// Why it was stopped, if it was.
    pub(crate) fn stopped(&self) -> Option<Stop> {
        match self.state.load(Ordering::SeqCst) {
            STATE_CANCELLED => Some(Stop::Cancelled),
            STATE_STALLED => Some(Stop::Stalled),
            STATE_SHUTDOWN => Some(Stop::Shutdown),
            _ => None,
        }
    }

    fn is_uploaded(&self) -> bool {
        self.state.load(Ordering::SeqCst) == STATE_UPLOADED
    }

    /// Stops a running upload. False when it had already stopped or the server has the file.
    pub(crate) fn request_stop(&self, why: Stop) -> bool {
        let to = match why {
            Stop::Cancelled => STATE_CANCELLED,
            Stop::Stalled => STATE_STALLED,
            Stop::Shutdown => STATE_SHUTDOWN,
        };
        let stopped = self.state.compare_exchange(STATE_RUNNING, to, Ordering::SeqCst, Ordering::SeqCst).is_ok();
        if stopped {
            self.wake.notify_one();
        }
        stopped
    }

    /// Records that the server has the file. False when a stop came first: then the message must
    /// not be written.
    pub(crate) fn mark_uploaded(&self) -> bool {
        self.state
            .compare_exchange(STATE_RUNNING, STATE_UPLOADED, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }

    fn elapsed_ms(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.started).as_millis() as u64
    }

    /// A byte moved, or an attempt began.
    pub(crate) fn note_activity(&self) {
        self.last_activity_ms.store(self.elapsed_ms(Instant::now()), Ordering::Relaxed);
    }

    fn idle_for(&self, now: Instant) -> Duration {
        let last = self.last_activity_ms.load(Ordering::Relaxed);
        Duration::from_millis(self.elapsed_ms(now).saturating_sub(last))
    }

    /// Sends a progress event, at most every `PROGRESS_INTERVAL` unless `force`.
    pub(crate) fn report(&self, phase: Phase, done: u64, total: u64, force: bool) {
        let now = self.elapsed_ms(Instant::now());
        let last = self.last_report_ms.load(Ordering::Relaxed);
        if !should_report(last, now, force) {
            return;
        }
        self.last_report_ms.store(now, Ordering::Relaxed);
        match &self.reporter {
            Some(reporter) => reporter(phase, done),
            None => crate::events::push_upload_progress(&self.id, phase.as_str(), done as i64, total as i64),
        }
    }
}

/// True when a progress event is due: the first one, a forced one, or `PROGRESS_INTERVAL` after
/// the last.
fn should_report(last_ms: u64, now_ms: u64, force: bool) -> bool {
    force || last_ms == u64::MAX || now_ms.saturating_sub(last_ms) >= PROGRESS_INTERVAL.as_millis() as u64
}

static UPLOADS: LazyLock<Mutex<HashMap<String, Arc<UploadControl>>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// Keeps an upload registered while it lives; dropping it unregisters the upload.
pub(crate) struct UploadGuard(Arc<UploadControl>);

impl UploadGuard {
    pub(crate) fn control(&self) -> &Arc<UploadControl> {
        &self.0
    }
}

impl Drop for UploadGuard {
    fn drop(&mut self) {
        let mut map = lock(&UPLOADS);
        if map.get(&self.0.id).is_some_and(|c| Arc::ptr_eq(c, &self.0)) {
            map.remove(&self.0.id);
        }
    }
}

/// Registers the upload of message `id`. `None` when that message is uploading already.
pub(crate) fn begin(id: &str) -> Option<UploadGuard> {
    begin_reporting(id, None)
}

/// As `begin`; its progress goes to `reporter`, which tells the app, instead of an event of its own.
pub(crate) fn begin_reporting(id: &str, reporter: Option<Reporter>) -> Option<UploadGuard> {
    let mut map = lock(&UPLOADS);
    if map.contains_key(id) {
        return None;
    }
    let control = Arc::new(UploadControl::new(id, reporter));
    map.insert(id.to_string(), Arc::clone(&control));
    Some(UploadGuard(control))
}

/// What `cancel` did.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum CancelResult {
    /// It was uploading and is stopped; its send completes with `WA_ERR_CANCELLED`.
    Stopped,
    /// The server already has the file; the message goes as sent and nothing changed.
    TooLate,
    /// No upload was running (a staging file kept for a retry is deleted). The app stops the
    /// message itself.
    NotRunning,
}

/// Stops the upload of message `id` and deletes a staging file kept for it. Returns at once.
pub(crate) fn cancel(id: &str) -> CancelResult {
    let running = lock(&UPLOADS).get(id).cloned();
    match running {
        Some(control) if control.is_uploaded() => CancelResult::TooLate,
        Some(control) => {
            // Already stopping for another reason (a stall) counts as stopped: the send is ending.
            control.request_stop(Stop::Cancelled);
            discard_staged(id);
            CancelResult::Stopped
        }
        None => {
            discard_staged(id);
            CancelResult::NotRunning
        }
    }
}

/// Stops every upload and deletes every kept staging file (sign-out, quit).
pub(crate) fn stop_all() {
    let running: Vec<Arc<UploadControl>> = lock(&UPLOADS).values().cloned().collect();
    for control in running {
        control.request_stop(Stop::Shutdown);
    }
    let staged: Vec<Staged> = lock(&STAGED).drain().map(|(_, s)| s).collect();
    // Deleting the files happens here, after the lock is released.
    drop(staged);
}

/// Whether message `id` is uploading now.
#[cfg(feature = "engine")]
pub(crate) fn is_running(id: &str) -> bool {
    lock(&UPLOADS).contains_key(id)
}

/// Stops the uploads of these messages, for a quit (the new core's, plan-09 D4b): their files stay.
#[cfg(feature = "engine")]
pub(crate) fn stop_running(ids: impl Iterator<Item = String>) {
    let running: Vec<Arc<UploadControl>> = {
        let map = lock(&UPLOADS);
        ids.filter_map(|id| map.get(&id).cloned()).collect()
    };
    for control in running {
        control.request_stop(Stop::Shutdown);
    }
}

/// How an awaited step of an upload ended.
pub(crate) enum Ended<T> {
    Done(T),
    Stopped(Stop),
}

/// Awaits `fut` until it finishes or the upload is stopped. With `stall`, it also stops the
/// upload when no byte has moved for `STALL_TIMEOUT`; waiting for the large-upload slot or for
/// the encryption doesn't count as stalling.
pub(crate) async fn watch<F: std::future::Future>(control: &UploadControl, fut: F, stall: bool) -> Ended<F::Output> {
    tokio::pin!(fut);
    if stall {
        control.note_activity();
    }
    loop {
        if let Some(stop) = control.stopped() {
            return Ended::Stopped(stop);
        }
        tokio::select! {
            biased;
            _ = control.wake.notified() => {}
            out = &mut fut => return Ended::Done(out),
            _ = tokio::time::sleep(WATCHDOG_INTERVAL) => {
                if stall && control.idle_for(Instant::now()) >= STALL_TIMEOUT {
                    control.request_stop(Stop::Stalled);
                }
            }
        }
    }
}

/// Counts the bytes read through it and fails every read once the upload is stopped, which is
/// what ends the library's blocking HTTP upload (or the encryption) within one buffer.
pub(crate) struct ProgressReader<R> {
    inner: R,
    control: Arc<UploadControl>,
    done: u64,
    total: u64,
    /// Set for an upload body: its byte counts are reported, and reaching `total` is counted
    /// there. `None` while encrypting, when the app shows an indeterminate ring (UX-CHAT-32).
    body: Option<Arc<AtomicU64>>,
}

impl<R> ProgressReader<R> {
    /// Reads the file being encrypted.
    pub(crate) fn for_encryption(inner: R, control: Arc<UploadControl>) -> Self {
        Self { inner, control, done: 0, total: 0, body: None }
    }

    /// Reads an upload body from byte `offset` of `total`. `full_bodies` counts the bodies read
    /// to the end.
    pub(crate) fn for_body(inner: R, control: Arc<UploadControl>, offset: u64, total: u64, full_bodies: Arc<AtomicU64>) -> Self {
        Self { inner, control, done: offset, total, body: Some(full_bodies) }
    }
}

impl<R: Read> Read for ProgressReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.control.stopped().is_some() {
            // Not `Interrupted`, which readers retry.
            return Err(std::io::Error::other("upload stopped"));
        }
        let n = self.inner.read(buf)?;
        let before = self.done;
        self.done += n as u64;
        self.control.note_activity();
        if let Some(full_bodies) = &self.body {
            self.control.report(Phase::Uploading, self.done, self.total, false);
            if before < self.total && self.done >= self.total {
                full_bodies.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(n)
    }
}

/// An encrypted staging file and what the upload needs to send it again.
pub(crate) struct Staged {
    /// Deletes the file when dropped.
    pub(crate) file: crate::StagingFile,
    pub(crate) info: whatsapp_rust::wacore::upload::EncryptedMediaInfo,
    pub(crate) ciphertext_len: u64,
    /// Size of the user's file when it was encrypted; a changed file is encrypted again.
    pub(crate) source_len: u64,
    saved: Instant,
}

impl Staged {
    pub(crate) fn new(
        file: crate::StagingFile,
        info: whatsapp_rust::wacore::upload::EncryptedMediaInfo,
        ciphertext_len: u64,
        source_len: u64,
    ) -> Self {
        Self { file, info, ciphertext_len, source_len, saved: Instant::now() }
    }

    /// The encryption details for `upload_stream`, which takes them by value. The library type
    /// isn't `Clone`; the same key and hashes are what let the server resume the upload.
    pub(crate) fn info_copy(&self) -> whatsapp_rust::wacore::upload::EncryptedMediaInfo {
        whatsapp_rust::wacore::upload::EncryptedMediaInfo {
            media_key: self.info.media_key,
            file_sha256: self.info.file_sha256,
            file_enc_sha256: self.info.file_enc_sha256,
            file_length: self.info.file_length,
            streaming_sidecar: self.info.streaming_sidecar.clone(),
        }
    }
}

/// Staging files kept after a stall or connection error, by message ID, for the next try.
static STAGED: LazyLock<Mutex<HashMap<String, Staged>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

/// Keeps `staged` for the next try of message `id`, and deletes kept files past `STAGED_MAX_AGE`.
pub(crate) fn keep_staged(id: &str, staged: Staged) {
    let removed = {
        let mut map = lock(&STAGED);
        let mut removed = expire(&mut map, Instant::now());
        if let Some(old) = map.insert(id.to_string(), staged) {
            removed.push(old);
        }
        removed
    };
    drop(removed);
}

/// The staging file kept for message `id`, if it is still fresh, its source file has the same
/// size, and the staging file is still whole (sign-out deletes the folder).
pub(crate) fn take_staged(id: &str, source_len: u64) -> Option<Staged> {
    let (taken, removed) = {
        let mut map = lock(&STAGED);
        let removed = expire(&mut map, Instant::now());
        (map.remove(id), removed)
    };
    drop(removed);
    taken.filter(|s| {
        s.source_len == source_len
            && std::fs::metadata(&s.file.path).is_ok_and(|m| m.len() == s.ciphertext_len)
    })
}

/// Deletes the staging file kept for message `id`. True when there was one.
pub(crate) fn discard_staged(id: &str) -> bool {
    let removed = lock(&STAGED).remove(id);
    removed.is_some()
}

fn expire(map: &mut HashMap<String, Staged>, now: Instant) -> Vec<Staged> {
    let old: Vec<String> = map
        .iter()
        .filter(|(_, s)| now.saturating_duration_since(s.saved) > STAGED_MAX_AGE)
        .map(|(id, _)| id.clone())
        .collect();
    old.into_iter().filter_map(|id| map.remove(&id)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The maps are process-wide, so tests that use them take this lock.
    static TEST_LOCK: Mutex<()> = Mutex::new(());

    fn staged_file(name: &str) -> (crate::StagingFile, std::path::PathBuf) {
        let dir = std::env::temp_dir().join("people-bridge-upload-tests");
        std::fs::create_dir_all(&dir).expect("test dir");
        let path = dir.join(format!("{}-{name}.enc", std::process::id()));
        std::fs::write(&path, b"ciphertext").expect("test file");
        (crate::StagingFile { path: path.clone() }, path)
    }

    fn info() -> whatsapp_rust::wacore::upload::EncryptedMediaInfo {
        whatsapp_rust::wacore::upload::EncryptedMediaInfo {
            media_key: [1; 32],
            file_sha256: [2; 32],
            file_enc_sha256: [3; 32],
            file_length: 4,
            streaming_sidecar: Some(vec![5]),
        }
    }

    #[test]
    fn progress_events_are_spaced_but_the_first_and_forced_ones_go() {
        assert!(should_report(u64::MAX, 0, false));
        assert!(!should_report(1000, 1100, false));
        assert!(should_report(1000, 1150, false));
        assert!(should_report(1000, 1001, true));
    }

    #[test]
    fn a_cancel_stops_a_running_upload_but_not_one_the_server_has() {
        let control = UploadControl::new("ID1", None);
        assert!(control.request_stop(Stop::Cancelled));
        assert_eq!(control.stopped(), Some(Stop::Cancelled));
        assert!(!control.mark_uploaded(), "a stopped upload must not be written");

        let control = UploadControl::new("ID2", None);
        assert!(control.mark_uploaded());
        assert!(!control.request_stop(Stop::Cancelled));
        assert!(!control.request_stop(Stop::Stalled));
        assert_eq!(control.stopped(), None);
    }

    #[test]
    fn a_stopped_upload_fails_every_read() {
        let control = Arc::new(UploadControl::new("ID3", None));
        let mut reader = ProgressReader::for_encryption(std::io::Cursor::new(vec![7u8; 100]), Arc::clone(&control));
        let mut buf = [0u8; 40];
        assert_eq!(reader.read(&mut buf).expect("first read"), 40);
        assert_eq!(reader.done, 40);
        control.request_stop(Stop::Cancelled);
        let err = reader.read(&mut buf).expect_err("stopped");
        assert_ne!(err.kind(), std::io::ErrorKind::Interrupted);
        assert_eq!(reader.done, 40);
    }

    #[test]
    fn a_body_read_to_the_end_is_counted_once() {
        let control = Arc::new(UploadControl::new("ID8", None));
        let full = Arc::new(AtomicU64::new(0));
        // Resumed from byte 60 of 100: 40 bytes left.
        let mut reader =
            ProgressReader::for_body(std::io::Cursor::new(vec![7u8; 40]), Arc::clone(&control), 60, 100, Arc::clone(&full));
        let mut buf = [0u8; 30];
        assert_eq!(reader.read(&mut buf).expect("read"), 30);
        assert_eq!(full.load(Ordering::Relaxed), 0);
        assert_eq!(reader.read(&mut buf).expect("read"), 10);
        assert_eq!(full.load(Ordering::Relaxed), 1);
        assert_eq!(reader.read(&mut buf).expect("end"), 0);
        assert_eq!(full.load(Ordering::Relaxed), 1, "the end is counted once");

        let mut cut_short =
            ProgressReader::for_body(std::io::Cursor::new(vec![7u8; 10]), Arc::clone(&control), 0, 100, Arc::clone(&full));
        while cut_short.read(&mut buf).expect("read") > 0 {}
        assert_eq!(full.load(Ordering::Relaxed), 1, "a body that ended early isn't counted");
    }

    #[test]
    fn idle_time_counts_from_the_last_activity() {
        let control = UploadControl::new("ID4", None);
        let start = control.started;
        assert_eq!(control.idle_for(start + Duration::from_secs(31)), Duration::from_secs(31));
        control.last_activity_ms.store(30_000, Ordering::Relaxed);
        assert_eq!(control.idle_for(start + Duration::from_secs(31)), Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn the_watchdog_stops_an_upload_with_no_bytes_for_30_s() {
        let control = UploadControl::new("ID5", None);
        let ended = watch(&control, std::future::pending::<()>(), true).await;
        assert!(matches!(ended, Ended::Stopped(Stop::Stalled)));
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_for_the_slot_is_not_a_stall_and_a_cancel_ends_it() {
        let control = Arc::new(UploadControl::new("ID6", None));
        let canceller = Arc::clone(&control);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(120)).await;
            canceller.request_stop(Stop::Cancelled);
        });
        let ended = watch(&control, std::future::pending::<()>(), false).await;
        assert!(matches!(ended, Ended::Stopped(Stop::Cancelled)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_finished_step_returns_its_output() {
        let control = UploadControl::new("ID7", None);
        let ended = watch(&control, async { 42 }, true).await;
        assert!(matches!(ended, Ended::Done(42)));
    }

    #[test]
    fn failures_are_sorted_by_who_gave_up() {
        let http = whatsapp_rust::http::HttpStatusError { status: 500 };
        assert_eq!(classify(&http, false), Failure::Refused);

        #[derive(Debug)]
        struct Wrapped(whatsapp_rust::http::HttpStatusError);
        impl std::fmt::Display for Wrapped {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("upload failed")
            }
        }
        impl std::error::Error for Wrapped {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        assert_eq!(classify(&Wrapped(http), false), Failure::Refused);

        let reset = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
        assert_eq!(classify(&reset, false), Failure::Network);
        // The cap was reached and a whole body had gone out: the servers keep refusing it.
        assert_eq!(classify(&std::io::Error::other("upload attempt limit reached"), true), Failure::Refused);
        // The cap reached by attempts cut short is the network.
        assert_eq!(classify(&std::io::Error::other("upload attempt limit reached"), false), Failure::Network);

        assert_eq!(Failure::Stalled.status(), crate::WA_ERR_TIMEOUT);
        assert_eq!(Failure::Network.status(), crate::WA_ERR_NETWORK);
        assert_eq!(Failure::Refused.status(), crate::WA_ERR_REMOTE);
        assert_eq!(Failure::Cancelled.status(), crate::WA_ERR_CANCELLED);
        // Quit or sign-out must not turn a waiting message into "Not sent".
        assert_eq!(Failure::Shutdown.status(), crate::WA_ERR_NO_CLIENT);
        assert!(Failure::Stalled.keeps_staging_file() && Failure::Network.keeps_staging_file());
        assert!(!Failure::Refused.keeps_staging_file() && !Failure::Cancelled.keeps_staging_file());
    }

    #[test]
    fn one_upload_per_message_and_cancel_answers() {
        let _g = lock(&TEST_LOCK);
        let guard = begin("UPLOADTEST1").expect("first");
        assert!(begin("UPLOADTEST1").is_none(), "the same message can't upload twice at once");
        assert_eq!(cancel("UPLOADTEST1"), CancelResult::Stopped);
        assert_eq!(guard.control().stopped(), Some(Stop::Cancelled));
        drop(guard);
        assert_eq!(cancel("UPLOADTEST1"), CancelResult::NotRunning);

        let guard = begin("UPLOADTEST1").expect("registered again after the first ended");
        assert!(guard.control().mark_uploaded());
        assert_eq!(cancel("UPLOADTEST1"), CancelResult::TooLate);
    }

    #[test]
    fn a_kept_staging_file_is_reused_once_and_deleted_otherwise() {
        let _g = lock(&TEST_LOCK);
        let (file, path) = staged_file("reuse");
        // The test file holds 10 bytes of "ciphertext".
        keep_staged("STAGEDTEST1", Staged::new(file, info(), 10, 4));
        let taken = take_staged("STAGEDTEST1", 4).expect("kept");
        assert_eq!(taken.info_copy().file_enc_sha256, [3; 32]);
        assert!(take_staged("STAGEDTEST1", 4).is_none(), "taken once");
        drop(taken);
        assert!(!path.exists(), "dropping it deletes the file");

        let (file, path) = staged_file("changed");
        keep_staged("STAGEDTEST2", Staged::new(file, info(), 10, 4));
        assert!(take_staged("STAGEDTEST2", 5).is_none(), "the file changed size");
        assert!(!path.exists());

        let (file, path) = staged_file("gone");
        keep_staged("STAGEDTEST5", Staged::new(file, info(), 10, 4));
        std::fs::remove_file(&path).expect("delete the staged file, as sign-out does");
        assert!(take_staged("STAGEDTEST5", 4).is_none(), "a staging file that is gone isn't reused");

        let (file, path) = staged_file("cancelled");
        keep_staged("STAGEDTEST3", Staged::new(file, info(), 10, 4));
        assert_eq!(cancel("STAGEDTEST3"), CancelResult::NotRunning, "nothing was uploading");
        assert!(!path.exists(), "a cancel deletes the kept file");
    }

    #[test]
    fn kept_staging_files_expire() {
        let mut map = HashMap::new();
        let (file, path) = staged_file("expire");
        let staged = Staged::new(file, info(), 10, 4);
        let now = staged.saved + STAGED_MAX_AGE + Duration::from_secs(1);
        map.insert("STAGEDTEST4".to_string(), staged);
        let removed = expire(&mut map, now);
        assert_eq!(removed.len(), 1);
        assert!(map.is_empty());
        drop(removed);
        assert!(!path.exists());
    }
}
