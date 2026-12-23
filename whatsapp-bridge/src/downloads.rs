//! Received media downloads (plan-02 stage 2d, UX-CHAT-34): what a download needs, the stall
//! watchdog, the re-upload request to the sender's phone, and the status the app gets.
//!
//! Rules:
//! * A download fails when no byte has moved for `STALL_TIMEOUT`, not after a fixed time, so a
//!   large video on a slow connection still finishes (the old limit was 90 s for any size).
//! * A stop (stall, sign-out, quit) sets a flag the download's writer checks on every write. The
//!   library's blocking download thread then gets an I/O error and ends; dropping the future
//!   alone wouldn't stop it.
//! * The re-upload request names the real chat, sender and from-me flag. Before, it always said
//!   "received, not in a group", which can't work for a group message or one sent from the
//!   user's phone.
//! * "The phone doesn't have it either" (`MediaRetryResult::NotFound`) is reported as
//!   `WA_ERR_NOT_FOUND`, so the app can say the file is gone instead of offering a retry.
//! * A whole file that fails its MAC or hash isn't fetched again from the other media hosts:
//!   they serve the same bytes (2d retest 4).
//! * The copy the phone sends again is fetched as it is and opened here with the message's key.
//!   One that the key can't open is `WA_ERR_REMOTE`: since late September 2026 an Android phone
//!   encrypts it with a new key it never shares, so no client can open it, WhatsApp Web included.
//! * No lock is held while logging: the log goes through a C# callback (ARCH-FFI-15).

use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
// Tokio's clock, which is the system clock outside tests and can be paused in them.
use tokio::time::Instant;
use whatsapp_rust::download::MediaType;
use whatsapp_rust::wacore::download::Downloadable;
use whatsapp_rust::wacore::media_retry::MediaRetryResult;

use crate::StoredDownloadParams;

/// A download fails when no byte has moved for this long, counted from its start and from every
/// write. The same value as uploads (uploads::STALL_TIMEOUT).
pub(crate) const STALL_TIMEOUT: Duration = Duration::from_secs(30);
/// How often the watchdog looks at a download's last activity.
const WATCHDOG_INTERVAL: Duration = Duration::from_secs(1);
/// How long the re-upload request waits for the phone's answer (the library's own request
/// waits 30 s; the phone may have to fetch the file from its storage first).
pub(crate) const REUPLOAD_TIMEOUT: Duration = Duration::from_secs(35);

/// Bumped by `stop_all` (sign-out, quit): every download started before it stops.
static GENERATION: AtomicU64 = AtomicU64::new(0);

/// Messages whose file is downloading now.
static IN_FLIGHT: std::sync::Mutex<Option<std::collections::HashSet<String>>> = std::sync::Mutex::new(None);

/// A message's claim on its download; dropping it (on every return path) frees the message.
pub(crate) struct InFlight(String);

impl InFlight {
    /// None when the same message is already downloading: both would write the same file.
    pub(crate) fn claim(message_id: &str) -> Option<Self> {
        let mut guard = IN_FLIGHT.lock().unwrap_or_else(|e| e.into_inner());
        guard.get_or_insert_with(Default::default).insert(message_id.to_string()).then(|| Self(message_id.to_string()))
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        let mut guard = IN_FLIGHT.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(set) = guard.as_mut() {
            set.remove(&self.0);
        }
    }
}

/// Where a download writes until the file checks out: "<target>.part", in the same folder, so
/// the rename into place is one step on the same volume.
pub(crate) fn part_path(target: &str) -> String {
    format!("{target}.part")
}

/// Stops every running download (sign-out, quit). Returns at once.
pub(crate) fn stop_all() {
    GENERATION.fetch_add(1, Ordering::SeqCst);
}

/// One download attempt's activity and stop flag, shared with its writer.
pub(crate) struct DownloadWatch {
    started: Instant,
    generation: u64,
    /// Milliseconds after `started` when a byte was last written.
    last_activity_ms: AtomicU64,
    stopped: AtomicBool,
    /// The most bytes written before the library started the file again, for the log.
    most_written: AtomicU64,
    /// The whole file arrived and the library refused it (MAC or hash), so the writer refused to
    /// start it again from the next media host (`ProgressFile::truncate`).
    whole_copy_refused: AtomicBool,
    /// The new core's stop for this one download (plan-09 C3a); the old core has none.
    cancel: Option<Arc<AtomicBool>>,
}

impl DownloadWatch {
    /// A watch without a cancel of its own; the tests use it.
    #[cfg(test)]
    pub(crate) fn new() -> Arc<Self> {
        Self::with_cancel(None)
    }

    /// A watch that also stops when cancel is set.
    pub(crate) fn with_cancel(cancel: Option<Arc<AtomicBool>>) -> Arc<Self> {
        Arc::new(Self {
            started: Instant::now(),
            generation: GENERATION.load(Ordering::SeqCst),
            last_activity_ms: AtomicU64::new(0),
            stopped: AtomicBool::new(false),
            most_written: AtomicU64::new(0),
            whole_copy_refused: AtomicBool::new(false),
            cancel,
        })
    }

    pub(crate) fn whole_copy_refused(&self) -> bool {
        self.whole_copy_refused.load(Ordering::SeqCst)
    }

    fn elapsed_ms(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.started).as_millis() as u64
    }

    /// Bytes were written.
    pub(crate) fn note_activity(&self) {
        self.last_activity_ms.store(self.elapsed_ms(Instant::now()), Ordering::Relaxed);
    }

    fn idle_for(&self, now: Instant) -> Duration {
        let last = self.last_activity_ms.load(Ordering::Relaxed);
        Duration::from_millis(self.elapsed_ms(now).saturating_sub(last))
    }

    pub(crate) fn note_written(&self, total: u64) {
        self.most_written.fetch_max(total, Ordering::Relaxed);
    }

    pub(crate) fn most_written(&self) -> u64 {
        self.most_written.load(Ordering::Relaxed)
    }

    /// True once stalled, or after a sign-out, quit or cancel.
    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst) || self.is_cancelled()
    }

    /// True after a sign-out, quit or cancel: the download isn't wanted any more.
    pub(crate) fn is_cancelled(&self) -> bool {
        GENERATION.load(Ordering::SeqCst) != self.generation || self.cancel.as_ref().is_some_and(|c| c.load(Ordering::SeqCst))
    }

    fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
    }
}

/// Why one download attempt failed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum AttemptFailure {
    /// No byte moved for `STALL_TIMEOUT`.
    Stalled,
    /// Stopped: the user cancelled it, the network went, or a sign-out or quit.
    Shutdown,
    /// The media server refused it, a hash didn't match, or the connection broke. An expired
    /// link looks like this too, which is when the re-upload request helps.
    Failed,
    /// The whole file arrived, but it didn't check out (its MAC or a hash). Every media host
    /// serves the same file, so it isn't fetched again from the others (2d retest 4).
    Refused,
    /// The copy the user's phone sent again can't be opened with the message's key: since late
    /// September 2026 an Android phone encrypts that copy with a new key it never shares, and
    /// WhatsApp Web can't open these either (whatsapp-rust #2133, wacli #462, zapo #286).
    Unreadable,
    /// The target file couldn't be created.
    Io,
}

impl AttemptFailure {
    /// The status the app gets when nothing else worked. Only `WA_ERR_NOT_FOUND` means "gone";
    /// everything here can work on another try. A stall is `WA_ERR_NETWORK`: for a download,
    /// `WA_ERR_TIMEOUT` means only that the phone didn't answer the re-upload request
    /// (`Reupload::NoAnswer`), which the app tells the user (2d retest 3).
    /// `WA_ERR_REMOTE` is kept for the phone's copy that can't be opened, which the app tells the
    /// user (retest 4).
    pub(crate) fn status(self) -> std::ffi::c_int {
        match self {
            AttemptFailure::Stalled => crate::WA_ERR_NETWORK,
            AttemptFailure::Shutdown => crate::WA_ERR_CANCELLED,
            AttemptFailure::Failed | AttemptFailure::Refused => crate::WA_ERR_NETWORK,
            AttemptFailure::Unreadable => crate::WA_ERR_REMOTE,
            AttemptFailure::Io => crate::WA_ERR_IO,
        }
    }

    pub(crate) fn describe(self) -> &'static str {
        match self {
            AttemptFailure::Stalled => "no data for 30 s",
            // C3b retest: a cancel read as a sign-out in the log.
            AttemptFailure::Shutdown => "stopped (cancelled, the network went, or a sign-out or quit)",
            AttemptFailure::Failed => "the download failed",
            AttemptFailure::Refused => "the whole file arrived, but it didn't check out",
            AttemptFailure::Unreadable => "it can't be opened with the message's key",
            AttemptFailure::Io => "could not create the target file",
        }
    }
}

/// Why the library's download failed, in words with no URL, hash or path (SEC-LOG-01). The
/// library tries each media host in turn and starts the file again for each, so this is the
/// last host's reason (2d retest 2: every host failed after the file had nearly all arrived).
pub(crate) fn failure_detail(e: &(dyn std::error::Error + 'static)) -> &'static str {
    use whatsapp_rust::wacore::download::MediaDecryptionError as D;
    for cause in std::iter::successors(Some(e), |c| c.source()) {
        if let Some(d) = cause.downcast_ref::<D>() {
            return match d {
                D::EncryptedSha256Mismatch => "the encrypted file's hash didn't match",
                D::PlaintextSha256Mismatch => "the decrypted file's hash didn't match",
                D::InvalidMac => "the file's MAC didn't match",
                D::PayloadTooShort => "the file was too short",
                _ => "the file couldn't be decrypted",
            };
        }
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            return match io.kind() {
                std::io::ErrorKind::TimedOut => "reading timed out",
                std::io::ErrorKind::UnexpectedEof => "the connection ended early",
                std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted => "the connection was reset",
                _ => "a read or write failed",
            };
        }
    }
    // Plain-text errors from the library's decryptor; compared, never logged.
    let text = e.to_string();
    if text.contains("MAC mismatch") {
        "the file's MAC didn't match"
    } else if text.contains("Invalid final media size") {
        "the file's size didn't fit"
    } else if text.contains("PKCS7") {
        "the file's padding was wrong"
    } else if text.contains("SHA-256 mismatch") {
        "the decrypted file's hash didn't match"
    } else {
        "another error"
    }
}

/// A stored download read as unencrypted: the library then hands over the encrypted file as it
/// is and checks it against the encrypted hash, which is the plain hash it sees here (the URL
/// token is the same hash either way). Used for the copy the phone sends again, which the bridge
/// checks itself (`open_reuploaded_copy`).
pub(crate) struct RawCiphertext<'a>(pub &'a StoredDownloadParams);

impl Downloadable for RawCiphertext<'_> {
    fn direct_path(&self) -> Option<&str> {
        self.0.direct_path()
    }

    fn media_key(&self) -> Option<&[u8]> {
        None
    }

    fn file_enc_sha256(&self) -> Option<&[u8]> {
        self.0.file_enc_sha256.as_deref()
    }

    fn file_sha256(&self) -> Option<&[u8]> {
        self.0.file_enc_sha256.as_deref()
    }

    fn file_length(&self) -> Option<u64> {
        None
    }

    fn app_info(&self) -> MediaType {
        self.0.app_info()
    }
}

/// Awaits `fut` until it finishes, the download stalls or a sign-out stops it.
pub(crate) async fn watch<F: std::future::Future>(watch: &DownloadWatch, fut: F) -> Result<F::Output, AttemptFailure> {
    tokio::pin!(fut);
    loop {
        if watch.is_stopped() {
            return Err(if watch.stopped.load(Ordering::SeqCst) { AttemptFailure::Stalled } else { AttemptFailure::Shutdown });
        }
        tokio::select! {
            biased;
            out = &mut fut => return Ok(out),
            _ = tokio::time::sleep(WATCHDOG_INTERVAL) => {
                if watch.idle_for(Instant::now()) >= STALL_TIMEOUT {
                    watch.stop();
                }
            }
        }
    }
}

/// The file being written: counts bytes for the progress events and fails every write once the
/// download is stopped, which is what ends the library's blocking download thread.
pub(crate) struct ProgressFile {
    file: std::fs::File,
    msg_id: String,
    total_len: u64,
    written: u64,
    watch: Arc<DownloadWatch>,
}

impl ProgressFile {
    pub(crate) fn new(file: std::fs::File, msg_id: &str, total_len: u64, watch: Arc<DownloadWatch>) -> Self {
        Self { file, msg_id: msg_id.to_string(), total_len, written: 0, watch }
    }
}

impl Write for ProgressFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if self.watch.is_stopped() {
            return Err(std::io::Error::other("download stopped"));
        }
        let n = self.file.write(buf)?;
        if n > 0 {
            self.watch.note_activity();
        }
        self.written += n as u64;
        self.watch.note_written(self.written);
        // Coalesced on the event stream: C# sees at most one update per batch.
        crate::events::push_download_progress(&self.msg_id, self.written as i64, self.total_len as i64);
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

impl std::io::Seek for ProgressFile {
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        // A retry inside the library starts the file again from zero.
        if let std::io::SeekFrom::Start(0) = pos {
            self.written = 0;
        }
        self.file.seek(pos)
    }
}

impl whatsapp_rust::wacore::download::DownloadWriter for ProgressFile {
    /// The library empties the writer before each media host and after the last failure. A pass
    /// that wrote the whole file failed its MAC or a hash, and every host serves the same file,
    /// so the writer refuses to start again: one bad copy costs one download, not one per host
    /// (2d retest 4: the ring started over several times per selection). The bytes stay in the
    /// file, where `open_reuploaded_copy` can check them; the library then fails every
    /// remaining host before sending it a request.
    fn truncate(&mut self, len: u64) -> std::io::Result<()> {
        if len == 0 && is_whole_copy(self.written, self.total_len) {
            self.watch.whole_copy_refused.store(true, Ordering::SeqCst);
            return Err(std::io::Error::other("the whole file was refused; not fetching it again"));
        }
        self.file.set_len(len)
    }
}

/// The library's decryptor holds back the last block and the MAC (at most 41 bytes) until the
/// file ends, so a pass that got the whole file wrote at least this close to its length.
const WHOLE_COPY_SLACK: u64 = 48;

/// Whether a pass that wrote `written` bytes of a file `total_len` long (0 = unknown) got all of it.
pub(crate) fn is_whole_copy(written: u64, total_len: u64) -> bool {
    total_len > 0 && written.saturating_add(WHOLE_COPY_SLACK) >= total_len
}

/// Where the copy the phone sent again is fetched as it is, before it is checked and opened into
/// the part file.
pub(crate) fn raw_path(target: &str) -> String {
    format!("{target}.raw")
}

/// Why the copy the phone sent again didn't open.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum CopyFailure {
    /// The message's key can't open it (MAC, padding, size or the original's plain hash), in
    /// words with no hash or path.
    Unreadable(&'static str),
    /// Reading the copy back or writing the file failed.
    Io,
}

/// Opens the copy the phone sent again (`raw`, fetched as it is) into `out` with the message's
/// key, which must pass the file's MAC (2d retest 4). `plain` is the original's plain hash, given
/// only when the copy is byte for byte the original. A copy that differs but passes the MAC was
/// made by someone holding the message's key and is accepted, as other clients do for an iPhone
/// that encrypts its copy again with the same key (go-whatsapp-web-multidevice #959,
/// whatsapp-cli #171). Blocking: run it on the blocking pool.
pub(crate) fn open_reuploaded_copy(
    raw: &std::path::Path,
    out: &std::path::Path,
    key: &[u8],
    kind: MediaType,
    plain: Option<&[u8]>,
) -> Result<u64, CopyFailure> {
    use whatsapp_rust::wacore::download::DownloadUtils;
    let input = std::fs::File::open(raw).map_err(|_| CopyFailure::Io)?;
    let output = std::fs::File::create(out).map_err(|_| CopyFailure::Io)?;
    let mut writer = std::io::BufWriter::new(output);
    let written = DownloadUtils::decrypt_stream_to_writer_with_hashes(std::io::BufReader::new(input), key, kind, None, plain, &mut writer)
        .map_err(|e| {
            let chain: &(dyn std::error::Error + 'static) = e.as_ref();
            if std::iter::successors(Some(chain), |c| c.source()).any(|c| c.is::<std::io::Error>()) {
                CopyFailure::Io
            } else {
                CopyFailure::Unreadable(failure_detail(chain))
            }
        })?;
    writer.flush().map_err(|_| CopyFailure::Io)?;
    Ok(written)
}

/// The path part of a media URL ("/v/t62...?ccb=..."), which is what a direct path is. A message
/// can carry only the URL, and before 2d the whole URL went where the library expects a path.
pub(crate) fn direct_path_from_url(url: &str) -> Option<&str> {
    let rest = url.split_once("://").map(|(_, r)| r)?;
    let slash = rest.find('/')?;
    let path = &rest[slash..];
    (path.len() > 1).then_some(path)
}

/// The direct path to use: the stored one, or the path of a stored URL (cache entries written
/// before 2d).
pub(crate) fn usable_direct_path(stored: &str) -> &str {
    if stored.contains("://") { direct_path_from_url(stored).unwrap_or(stored) } else { stored }
}

/// What a received media message needs to be downloaded, or `None` when it lacks something the
/// download can't do without: a direct path or URL, the media key, and the hash of the encrypted
/// file (the server's link token). The hash of the plain file is checked when present. Before
/// 2d the encrypted hash stood in for a missing plain one, which made the check fail every time.
pub(crate) fn stored_params(
    direct_path: Option<&str>,
    url: Option<&str>,
    media_key: Option<&[u8]>,
    file_sha256: Option<&[u8]>,
    file_enc_sha256: Option<&[u8]>,
    file_length: Option<u64>,
    media_type: u8,
) -> Option<StoredDownloadParams> {
    let path = direct_path
        .filter(|p| !p.is_empty())
        .or_else(|| url.and_then(direct_path_from_url))?;
    let key = media_key.filter(|k| !k.is_empty())?;
    let enc = file_enc_sha256.filter(|h| !h.is_empty())?;
    Some(StoredDownloadParams {
        direct_path: path.to_string(),
        media_key: Some(key.to_vec()),
        file_sha256: file_sha256.map(<[u8]>::to_vec).unwrap_or_default(),
        file_enc_sha256: Some(enc.to_vec()),
        file_length: file_length.unwrap_or(0),
        media_type,
        from_me: false,
        participant: None,
        chat_jid: None,
    })
}

impl StoredDownloadParams {
    /// Records where the message came from, for the re-upload request.
    pub(crate) fn with_origin(mut self, chat_jid: &str, from_me: bool, participant: Option<&str>) -> Self {
        self.chat_jid = Some(chat_jid.to_string()).filter(|c| !c.is_empty());
        self.from_me = from_me;
        self.participant = participant.map(str::to_string).filter(|p| !p.is_empty());
        self
    }
}

impl Downloadable for StoredDownloadParams {
    fn direct_path(&self) -> Option<&str> {
        Some(usable_direct_path(&self.direct_path))
    }

    fn media_key(&self) -> Option<&[u8]> {
        self.media_key.as_deref()
    }

    fn file_enc_sha256(&self) -> Option<&[u8]> {
        self.file_enc_sha256.as_deref()
    }

    fn file_sha256(&self) -> Option<&[u8]> {
        // Cache entries written before 2d can hold the encrypted hash here; it would never match.
        let plain = self.file_sha256.as_slice();
        (!plain.is_empty() && self.file_enc_sha256.as_deref() != Some(plain)).then_some(plain)
    }

    fn file_length(&self) -> Option<u64> {
        (self.file_length > 0).then_some(self.file_length)
    }

    fn app_info(&self) -> MediaType {
        match self.media_type {
            0 => MediaType::Image,
            1 => MediaType::Video,
            2 => MediaType::Audio,
            _ => MediaType::Document,
        }
    }
}

/// Who and where a message is, as the re-upload request names it.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) struct ReuploadOrigin {
    pub chat: String,
    pub from_me: bool,
    pub participant: Option<String>,
}

/// The chat, from-me flag and participant for a re-upload request. Entries cached before 2d
/// have no origin: then it comes from the copy of the message the bridge keeps
/// (`message` = its outgoing flag and sender ID), or the request would say "received, no
/// participant" for every message, which the phone can't match for the user's own messages
/// (2d retest 1). In a group the participant is always named, the user's own account for the
/// user's own messages, as whatsmeow does; in a direct chat never.
pub(crate) fn reupload_origin(
    params: &StoredDownloadParams,
    app_chat_id: &str,
    message: Option<(bool, &str)>,
    own_pn: Option<&str>,
) -> ReuploadOrigin {
    let chat = params
        .chat_jid
        .clone()
        .unwrap_or_else(|| app_chat_id.strip_prefix("wa_").unwrap_or(app_chat_id).to_string());
    let (from_me, sender) = if params.chat_jid.is_some() {
        (params.from_me, params.participant.clone())
    } else if let Some((outgoing, sender)) = message {
        (outgoing, Some(sender.to_string()))
    } else {
        (params.from_me, params.participant.clone())
    };
    // "me", "peer" and similar stand-ins aren't JIDs.
    let sender = sender.filter(|s| s.contains('@'));
    let participant = if !chat.ends_with("@g.us") {
        None
    } else if from_me {
        sender.or_else(|| own_pn.map(str::to_string))
    } else {
        sender
    };
    ReuploadOrigin { chat, from_me, participant }
}

/// What the sender's phone answered to the re-upload request.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) enum Reupload {
    /// It sent the file again; download from this path.
    NewPath(String),
    /// It doesn't have the file any more: nothing will bring it back.
    Gone,
    /// No answer in `REUPLOAD_TIMEOUT`: the phone is most likely off or offline
    /// (`WA_ERR_TIMEOUT`, so the app can say so).
    NoAnswer,
    /// An error: another try later may work.
    Failed,
}

/// The phone's answer, for the log (no path).
pub(crate) fn describe_reupload(answer: &MediaRetryResult) -> &'static str {
    match answer {
        MediaRetryResult::Success { .. } => "uploaded again",
        MediaRetryResult::NotFound => "it no longer has the file",
        MediaRetryResult::DecryptionError => "it couldn't read the request",
        _ => "an error",
    }
}

pub(crate) fn classify_reupload(result: Option<MediaRetryResult>) -> Reupload {
    match result {
        Some(MediaRetryResult::Success { direct_path }) if !direct_path.is_empty() => Reupload::NewPath(direct_path),
        Some(MediaRetryResult::NotFound) => Reupload::Gone,
        _ => Reupload::Failed,
    }
}

/// Received photos, videos, voice notes and files that came without what a download needs,
/// counted to answer plan-02's open question: do the photos that never download (often the ones
/// without a preview) lack them? Logged as counts only (SEC-LOG-01).
static MISSING: [AtomicU32; 4] = [AtomicU32::new(0), AtomicU32::new(0), AtomicU32::new(0), AtomicU32::new(0)];
static MISSING_NO_PREVIEW: [AtomicU32; 4] = [AtomicU32::new(0), AtomicU32::new(0), AtomicU32::new(0), AtomicU32::new(0)];
static SEEN: [AtomicU32; 4] = [AtomicU32::new(0), AtomicU32::new(0), AtomicU32::new(0), AtomicU32::new(0)];

fn kind_index(media_type: &str) -> Option<usize> {
    match media_type {
        "image" => Some(0),
        "video" => Some(1),
        "audio" => Some(2),
        "document" => Some(3),
        _ => None,
    }
}

/// Notes a received media message. Returns a line to log when the count of ones without download
/// details reaches 1, 10, 100 or 1000, or `None`.
pub(crate) fn note_media(media_type: &str, has_params: bool, has_preview: bool) -> Option<String> {
    let i = kind_index(media_type)?;
    SEEN[i].fetch_add(1, Ordering::Relaxed);
    if has_params {
        return None;
    }
    if !has_preview {
        MISSING_NO_PREVIEW[i].fetch_add(1, Ordering::Relaxed);
    }
    let missing = MISSING[i].fetch_add(1, Ordering::Relaxed) + 1;
    if !matches!(missing, 1 | 10 | 100 | 1000) {
        return None;
    }
    let names = ["photos", "videos", "audio", "files"];
    Some(format!(
        "Received {} without download details: {} of {} so far, {} of them without a preview",
        names[i],
        missing,
        SEEN[i].load(Ordering::Relaxed),
        MISSING_NO_PREVIEW[i].load(Ordering::Relaxed),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    // stop_all changes a global, so the tests that watch a download don't run beside it.
    static GENERATION_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn serial() -> std::sync::MutexGuard<'static, ()> {
        GENERATION_LOCK.lock().unwrap_or_else(|p| p.into_inner())
    }

    #[test]
    fn a_url_gives_its_path_as_the_direct_path() {
        assert_eq!(
            direct_path_from_url("https://mmg.whatsapp.net/v/t62.7118-24/abc.enc?ccb=11-4&oh=x&oe=y"),
            Some("/v/t62.7118-24/abc.enc?ccb=11-4&oh=x&oe=y")
        );
        assert_eq!(direct_path_from_url("https://mmg.whatsapp.net"), None);
        assert_eq!(direct_path_from_url("/v/already-a-path"), None);
        assert_eq!(usable_direct_path("https://mmg.whatsapp.net/v/p?x=1"), "/v/p?x=1");
        assert_eq!(usable_direct_path("/v/p?x=1"), "/v/p?x=1");
    }

    #[test]
    fn a_message_with_only_a_url_can_be_downloaded() {
        let p = stored_params(None, Some("https://mmg.whatsapp.net/v/t62/abc.enc?x=1"), Some(&[1; 32]), Some(&[2; 32]), Some(&[3; 32]), Some(10), 0)
            .expect("enough to download");
        assert_eq!(p.direct_path, "/v/t62/abc.enc?x=1");
        assert_eq!(Downloadable::direct_path(&p), Some("/v/t62/abc.enc?x=1"));
    }

    #[test]
    fn a_missing_plain_hash_is_not_replaced_by_the_encrypted_one() {
        let p = stored_params(Some("/v/p"), None, Some(&[1; 32]), None, Some(&[3; 32]), Some(10), 0).unwrap();
        assert_eq!(Downloadable::file_sha256(&p), None, "checked only when the message has it");
        assert_eq!(Downloadable::file_enc_sha256(&p), Some(&[3u8; 32][..]));

        // An entry cached before 2d, with the encrypted hash in the plain one's place.
        let mut old = p.clone();
        old.file_sha256 = vec![3; 32];
        assert_eq!(Downloadable::file_sha256(&old), None);

        let mut good = p;
        good.file_sha256 = vec![2; 32];
        assert_eq!(Downloadable::file_sha256(&good), Some(&[2u8; 32][..]));
    }

    #[test]
    fn without_a_key_path_or_encrypted_hash_there_is_nothing_to_download() {
        assert!(stored_params(None, None, Some(&[1; 32]), Some(&[2; 32]), Some(&[3; 32]), None, 0).is_none());
        assert!(stored_params(Some("/v/p"), None, None, Some(&[2; 32]), Some(&[3; 32]), None, 0).is_none());
        assert!(stored_params(Some("/v/p"), None, Some(&[1; 32]), Some(&[2; 32]), None, None, 0).is_none());
    }

    #[test]
    fn cached_params_without_an_origin_still_load() {
        let json = r#"{"direct_path":"/v/p","media_key":[1],"file_sha256":[2],"file_enc_sha256":[3],"file_length":5,"media_type":0}"#;
        let p: StoredDownloadParams = serde_json::from_str(json).expect("an entry from before 2d");
        assert!(!p.from_me);
        assert!(p.participant.is_none());
        assert!(p.chat_jid.is_none());
        let p = p.with_origin("120363000000000000@g.us", false, Some("15550000000@s.whatsapp.net"));
        assert_eq!(p.chat_jid.as_deref(), Some("120363000000000000@g.us"));
        assert_eq!(p.participant.as_deref(), Some("15550000000@s.whatsapp.net"));
    }

    fn params_without_origin() -> StoredDownloadParams {
        stored_params(Some("/v/p"), None, Some(&[1; 32]), None, Some(&[3; 32]), None, 0).unwrap()
    }

    const GROUP: &str = "120363000000000000@g.us";
    const ME: &str = "15550000001@s.whatsapp.net";
    const SAM: &str = "15550000002@s.whatsapp.net";

    #[test]
    fn an_old_entry_takes_its_origin_from_the_kept_message() {
        // The user's own photo in a group, cached before 2d (retest 1: never answered).
        let o = reupload_origin(&params_without_origin(), &format!("wa_{GROUP}"), Some((true, "me")), Some(ME));
        assert_eq!(o, ReuploadOrigin { chat: GROUP.into(), from_me: true, participant: Some(ME.into()) });

        // Someone else's photo in a group.
        let o = reupload_origin(&params_without_origin(), GROUP, Some((false, SAM)), Some(ME));
        assert_eq!(o, ReuploadOrigin { chat: GROUP.into(), from_me: false, participant: Some(SAM.into()) });
    }

    #[test]
    fn a_direct_chat_names_no_participant() {
        let o = reupload_origin(&params_without_origin(), SAM, Some((false, SAM)), Some(ME));
        assert_eq!(o, ReuploadOrigin { chat: SAM.into(), from_me: false, participant: None });
        let o = reupload_origin(&params_without_origin(), SAM, Some((true, "me")), Some(ME));
        assert_eq!(o.participant, None);
        assert!(o.from_me);
    }

    #[test]
    fn a_stored_origin_wins_over_the_kept_message() {
        let p = params_without_origin().with_origin(GROUP, false, Some("100000000000001@lid"));
        let o = reupload_origin(&p, "wa_something_else", Some((true, "me")), Some(ME));
        assert_eq!(o, ReuploadOrigin { chat: GROUP.into(), from_me: false, participant: Some("100000000000001@lid".into()) });

        // The user's own message stored without a participant names the user's account.
        let p = params_without_origin().with_origin(GROUP, true, None);
        assert_eq!(reupload_origin(&p, GROUP, None, Some(ME)).participant.as_deref(), Some(ME));
    }

    #[test]
    fn stand_in_sender_ids_are_not_sent() {
        let o = reupload_origin(&params_without_origin(), GROUP, Some((false, "peer")), Some(ME));
        assert_eq!(o.participant, None);
    }

    #[test]
    fn a_message_downloads_once_at_a_time() {
        let first = InFlight::claim("in-flight-test").expect("the first claim");
        assert!(InFlight::claim("in-flight-test").is_none(), "a second download of the same file waits its turn");
        assert!(InFlight::claim("in-flight-other").is_some(), "another message is free");
        drop(first);
        assert!(InFlight::claim("in-flight-test").is_some(), "free again once the first ends");
    }

    #[test]
    fn the_file_is_written_beside_its_target_until_it_checks_out() {
        assert_eq!(part_path(r"C:\Media\ID\IMG_ID.jpg"), r"C:\Media\ID\IMG_ID.jpg.part");
    }

    #[test]
    fn the_raw_check_reads_the_file_unencrypted_against_its_encrypted_hash() {
        let p = params_without_origin();
        let raw = RawCiphertext(&p);
        assert!(!raw.is_encrypted());
        assert_eq!(raw.file_sha256(), Some(&[3u8; 32][..]));
        assert_eq!(raw.direct_path(), Some("/v/p"));
    }

    /// A file in the temp folder, removed when dropped.
    struct TempFile(std::path::PathBuf);

    impl TempFile {
        fn new(name: &str) -> Self {
            Self(std::env::temp_dir().join(format!("people-bridge-test-{}-{name}", std::process::id())))
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    /// Opens `copy` (as the phone's copy) with `key`, as `download_reuploaded_copy` does. `name`
    /// keeps the files of tests running side by side apart.
    fn open_copy(name: &str, copy: &[u8], key: &[u8], plain: Option<&[u8]>) -> (Result<u64, CopyFailure>, Vec<u8>) {
        let raw = TempFile::new(&format!("{name}.raw"));
        let out = TempFile::new(&format!("{name}.out"));
        std::fs::write(&raw.0, copy).unwrap();
        let opened = open_reuploaded_copy(&raw.0, &out.0, key, MediaType::Image, plain);
        (opened, std::fs::read(&out.0).unwrap_or_default())
    }

    #[test]
    fn a_copy_the_phone_encrypted_with_a_new_key_does_not_open() {
        use whatsapp_rust::wacore::upload::encrypt_media;
        // Retest 4: the phone's copy is the same photo under a key it never shared.
        let photo = b"not a real photo, just test bytes".to_vec();
        let original = encrypt_media(&photo, MediaType::Image).unwrap();
        let rekeyed = encrypt_media(&photo, MediaType::Image).unwrap();
        assert_eq!(rekeyed.data_to_upload.len(), original.data_to_upload.len(), "same size, as in the logs");
        let (opened, _) = open_copy("rekeyed", &rekeyed.data_to_upload, &original.media_key, None);
        assert_eq!(opened, Err(CopyFailure::Unreadable("the file's MAC didn't match")));
    }

    #[test]
    fn the_original_copy_opens_and_is_checked_against_its_plain_hash() {
        use whatsapp_rust::wacore::upload::encrypt_media;
        let photo = b"not a real photo, just test bytes".to_vec();
        let original = encrypt_media(&photo, MediaType::Image).unwrap();
        let (opened, out) = open_copy("original", &original.data_to_upload, &original.media_key, Some(&original.file_sha256));
        assert_eq!(opened, Ok(photo.len() as u64));
        assert_eq!(out, photo);
        let (opened, _) = open_copy("original-other-hash", &original.data_to_upload, &original.media_key, Some(&[0; 32]));
        assert_eq!(opened, Err(CopyFailure::Unreadable("the decrypted file's hash didn't match")));
        let missing = TempFile::new("no-such-copy");
        let out = TempFile::new("no-such-copy.out");
        assert_eq!(open_reuploaded_copy(&missing.0, &out.0, &original.media_key, MediaType::Image, None), Err(CopyFailure::Io));
    }

    #[test]
    fn a_different_copy_under_the_messages_key_opens_by_its_mac() {
        use whatsapp_rust::wacore::upload::{encrypt_media, encrypt_media_with_key};
        // As reported for an iPhone: the copy is encrypted again with the same key, so its
        // hashes differ from the message's but its MAC checks out.
        let original = encrypt_media(b"the photo as first sent", MediaType::Image).unwrap();
        let again = encrypt_media_with_key(b"the photo as the phone sent it again", MediaType::Image, Some(&original.media_key)).unwrap();
        assert_ne!(again.file_enc_sha256, original.file_enc_sha256);
        let (opened, out) = open_copy("same-key", &again.data_to_upload, &original.media_key, None);
        assert!(opened.is_ok());
        assert_eq!(out, b"the photo as the phone sent it again");
    }

    #[test]
    fn a_pass_with_the_whole_file_is_not_fetched_again() {
        use whatsapp_rust::wacore::download::DownloadWriter;
        let _serial = serial();
        // The writer reports progress as events; collecting them keeps the event tests' counts
        // free of this test's.
        let _events = crate::events::tests::start_collecting();
        assert!(!is_whole_copy(10, 0), "unknown length");
        assert!(is_whole_copy(1000 - WHOLE_COPY_SLACK, 1000), "the decryptor held back the last block and MAC");
        assert!(!is_whole_copy(1000 - WHOLE_COPY_SLACK - 1, 1000), "cut short: another host may do better");
        assert!(is_whole_copy(1026, 1000), "a copy fetched as it is is longer than the plain file");

        let file = TempFile::new("whole-copy");
        let watch = DownloadWatch::new();
        let mut writer = ProgressFile::new(std::fs::File::create(&file.0).unwrap(), "whole-copy-test", 100, Arc::clone(&watch));
        // A pass cut short starts again from zero.
        writer.write_all(&[7; 40]).unwrap();
        writer.truncate(0).unwrap();
        std::io::Seek::rewind(&mut writer).unwrap();
        assert!(!watch.whole_copy_refused());
        // A pass with the whole file that the library then refused isn't started again.
        writer.write_all(&[7; 100]).unwrap();
        assert!(writer.truncate(0).is_err());
        assert!(watch.whole_copy_refused());
        assert!(writer.truncate(0).is_err(), "nor from any other host");
        drop(writer);
        assert_eq!(std::fs::metadata(&file.0).unwrap().len(), 100, "its bytes stay for the bridge's own check");
    }

    #[test]
    fn the_phones_copy_is_fetched_beside_the_target() {
        assert_eq!(raw_path(r"C:\Media\ID\IMG_ID.jpg"), r"C:\Media\ID\IMG_ID.jpg.raw");
    }

    #[test]
    fn only_not_found_means_the_file_is_gone() {
        assert_eq!(
            classify_reupload(Some(MediaRetryResult::Success { direct_path: "/v/new".into() })),
            Reupload::NewPath("/v/new".into())
        );
        assert_eq!(classify_reupload(Some(MediaRetryResult::NotFound)), Reupload::Gone);
        assert_eq!(classify_reupload(Some(MediaRetryResult::GeneralError)), Reupload::Failed);
        assert_eq!(classify_reupload(Some(MediaRetryResult::DecryptionError)), Reupload::Failed);
        assert_eq!(classify_reupload(None), Reupload::Failed, "an answer that couldn't be read");
    }

    #[test]
    fn failures_other_than_gone_can_be_tried_again() {
        assert_eq!(AttemptFailure::Stalled.status(), crate::WA_ERR_NETWORK, "a stall isn't the phone not answering");
        assert_eq!(AttemptFailure::Failed.status(), crate::WA_ERR_NETWORK);
        assert_eq!(AttemptFailure::Refused.status(), crate::WA_ERR_NETWORK);
        for f in [AttemptFailure::Stalled, AttemptFailure::Shutdown, AttemptFailure::Failed, AttemptFailure::Refused, AttemptFailure::Io] {
            assert_ne!(f.status(), crate::WA_ERR_NOT_FOUND);
            assert_ne!(f.status(), crate::WA_ERR_TIMEOUT, "WA_ERR_TIMEOUT is kept for a phone that didn't answer");
            assert_ne!(f.status(), crate::WA_ERR_REMOTE, "WA_ERR_REMOTE is kept for a copy that can't be opened");
        }
        assert_eq!(AttemptFailure::Unreadable.status(), crate::WA_ERR_REMOTE);
    }

    #[tokio::test(start_paused = true)]
    async fn a_download_that_keeps_moving_never_stalls() {
        let _serial = serial();
        let w = DownloadWatch::new();
        let w2 = Arc::clone(&w);
        let slow = async move {
            for _ in 0..5 {
                tokio::time::sleep(Duration::from_secs(20)).await;
                w2.note_activity();
            }
            "done"
        };
        assert_eq!(watch(&w, slow).await, Ok("done"), "100 s in all, but never 30 s without a byte");
    }

    #[tokio::test(start_paused = true)]
    async fn a_download_with_no_bytes_for_30_seconds_stalls_and_its_writer_stops() {
        let _serial = serial();
        let w = DownloadWatch::new();
        let stuck = std::future::pending::<()>();
        assert_eq!(watch(&w, stuck).await, Err(AttemptFailure::Stalled));
        assert!(w.is_stopped(), "the writer now fails, which ends the blocking thread");
    }

    #[test]
    fn sign_out_stops_downloads_already_running() {
        let _serial = serial();
        let w = DownloadWatch::new();
        assert!(!w.is_stopped());
        stop_all();
        assert!(w.is_stopped());
        assert!(!DownloadWatch::new().is_stopped(), "a download started afterwards runs");
    }

    #[test]
    fn missing_details_are_logged_at_1_10_and_100() {
        // Uses "document" only, so other tests' counts don't interfere.
        let mut logged = 0;
        for n in 1..=100 {
            if let Some(line) = note_media("document", false, n % 2 == 0) {
                logged += 1;
                assert!(line.starts_with("Received files without download details"));
            }
        }
        assert_eq!(logged, 3);
        assert!(note_media("document", true, true).is_none());
        assert!(note_media("text", false, false).is_none());
    }
}
