use std::collections::{HashMap, HashSet};
use std::ffi::{c_char, c_void, CStr, CString};
use std::os::raw::c_int;
use std::sync::{Arc, Mutex};
use tokio::runtime::Runtime;
use tokio::task::JoinHandle;
use whatsapp_rust::download::MediaType;
use whatsapp_rust::prelude::*;
use whatsapp_rust::wacore_binary::JidExt;
use whatsapp_rust::serde::{Deserialize, Serialize};
use whatsapp_rust::store::ProtocolStore;
use whatsapp_rust::wacore::store::device::default_history_sync_config;
use whatsapp_rust::wacore::store::DevicePropsOverride;
use whatsapp_rust::waproto::whatsapp as wa;
use whatsapp_rust::wacore::proto_helpers::MessageExt;
use whatsapp_rust::buffa::MessageField;

use whatsapp_rust::wacore::types::presence::ReceiptType;
use base64::Engine;

mod events;
use events::BridgeEvent;

mod pending_sends;
use pending_sends::{Claim, PENDING_SENDS, SOCKET_GENERATION, StoredClaim, TimeoutAction};

mod reconnect;

mod uploads;

mod downloads;

mod send_details;
use send_details::SendDetails;
mod hd_media;
mod deleted_for_me;

// Plan-09 stage A2: delivery counters and sync stage timing, numbers only (REL-OBS-01, SEC-LOG-01).
mod counters;
use counters::Count;
mod sync_timing;

// Plan-09 A3: records scrubbed events for replay tests. Not in the shipping DLL (SEC-REL-01).
#[cfg(any(test, feature = "fixture-recorder"))]
#[cfg_attr(not(feature = "fixture-recorder"), allow(dead_code))]
mod fixtures;

// Plan-09 phase B: the new core. The app doesn't call it yet.
#[cfg(feature = "engine")]
#[cfg_attr(not(test), allow(dead_code))]
mod engine;

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct StoredDownloadParams {
    pub direct_path: String,
    pub media_key: Option<Vec<u8>>,
    pub file_sha256: Vec<u8>,
    pub file_enc_sha256: Option<Vec<u8>>,
    pub file_length: u64,
    pub media_type: u8, // 0 = Image, 1 = Video, 2 = Audio, 3 = Document
    /// Where the message came from, for the re-upload request (plan-02 2d). Entries cached
    /// before 2d have none and fall back to the chat the app names.
    #[serde(default)]
    pub from_me: bool,
    #[serde(default)]
    pub participant: Option<String>,
    #[serde(default)]
    pub chat_jid: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[allow(non_snake_case)]
pub struct NativeReaction {
    pub emoji: String,
    pub senderId: String,
    pub senderName: Option<String>,
    pub isFromMe: bool,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[allow(non_snake_case)]
pub struct NativeMessage {
    pub id: String,
    pub chatId: String,
    pub senderId: String,
    pub senderName: String,
    pub isOutgoing: bool,
    pub text: String,
    pub mediaType: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quotedText: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quotedSender: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quotedParticipant: Option<String>,
    pub reactions: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reactionDetails: Option<Vec<NativeReaction>>,
    pub timestamp: i64,
    #[serde(default)]
    pub status: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mediaUrl: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fileName: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fileSize: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mimeType: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thumbnailBase64: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caption: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub durationSeconds: Option<u32>,
    #[serde(default)]
    pub isEdited: bool,
    #[serde(default)]
    pub isRevoked: bool,
    /// Part 2e: the sender sent this photo or video in HD and its HD copy arrived; its download
    /// parameters are now the HD file's. Never cleared once set, except by a revoke.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub isHd: bool,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[allow(non_snake_case)]
pub struct NativeChat {
    pub id: String,
    pub platformId: String,
    pub title: String,
    pub isGroup: bool,
    pub unreadCount: i32,
    pub lastMessageTimestamp: i64,
    pub lastMessage: Option<NativeMessage>,
    pub pictureUrl: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[allow(non_snake_case)]
pub struct NativeContact {
    pub id: String,
    pub name: String,
    pub phoneNumber: Option<String>,
    pub platformId: String,
}

#[derive(Serialize, Deserialize, Default)]
struct BridgeCache {
    chats: HashMap<String, NativeChat>,
    messages: HashMap<String, Vec<NativeMessage>>,
    pushnames: HashMap<String, String>,
    group_names: HashMap<String, String>,
    lid_mappings: HashMap<String, String>,
    #[serde(default)]
    contact_names: HashMap<String, String>,
    #[serde(default)]
    media_params: HashMap<String, StoredDownloadParams>,
}

// Lock order for the global maps below. A thread that holds one of them may only take one that
// comes later in this list, and never two of the name maps at once:
//   CHATS, MESSAGES, LID_MAPPINGS, PN_TO_LIDS, then at most one of PUSHNAMES, GROUP_NAMES or
//   CONTACT_NAMES, then the small maps (MEDIA_PARAMS, CHATS_SENT, FAILED_PICTURES,
//   pending_sends::PENDING_SENDS and so on), and LOG_CALLBACK last. The event queue in events.rs
//   takes no other lock, so an event may be pushed while holding any of these (status updates of
//   sent messages are pushed under MESSAGES, to keep them in order).
// Prefer copying what you need under one lock and releasing it before taking the next. Taking
// them in another order deadlocks the bridge: the cache save and the message reader did this in
// the 2026-12-10 sign-in retest and froze every bridge thread (plan-02 stage 2a report).
static CHATS: Mutex<Option<HashMap<String, NativeChat>>> = Mutex::new(None);
static MESSAGES: Mutex<Option<HashMap<String, Vec<NativeMessage>>>> = Mutex::new(None);
static PUSHNAMES: Mutex<Option<HashMap<String, String>>> = Mutex::new(None);
static GROUP_NAMES: Mutex<Option<HashMap<String, String>>> = Mutex::new(None);
static LID_MAPPINGS: Mutex<Option<HashMap<String, String>>> = Mutex::new(None);
static PN_TO_LIDS: Mutex<Option<HashMap<String, Vec<String>>>> = Mutex::new(None);
static CONTACT_NAMES: Mutex<Option<HashMap<String, String>>> = Mutex::new(None);
static MEDIA_PARAMS: Mutex<Option<HashMap<String, StoredDownloadParams>>> = Mutex::new(None);
static CACHE_PATH: Mutex<Option<String>> = Mutex::new(None);

// Sends waiting for their server ack live in pending_sends::PENDING_SENDS (plan-02 stage 2c),
// another of the small maps.
static PENDING_RECEIPTS: Mutex<Option<HashMap<String, i32>>> = Mutex::new(None);
/// Hash of each chat as last sent in a `chatsChanged` event, so the next event carries only
/// the chats that changed (plan-02 stage 2a). `None` until the first event after a reset,
/// which then carries the full list.
static CHATS_SENT: Mutex<Option<HashMap<String, u64>>> = Mutex::new(None);
static FAILED_PICTURES: Mutex<Option<HashMap<String, (std::time::Instant, bool)>>> = Mutex::new(None);
static PIC_RATE_LIMIT_UNTIL: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

static CONNECTION_EPOCH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static INITIAL_SYNC_DONE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static INITIAL_RECENT_SEEN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static LAST_HISTORY_EVENT_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static SYNC_LAST_EMITTED: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(-1);
static OFFLINE_BRIDGE_PROCESSED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static ACTIVE_HISTORY_HANDLERS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static ACTIVE_MESSAGE_HANDLERS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static LAST_HISTORY_PROGRESS: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(0);
static HAS_HISTORY_WORK: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
/// Set when a QR code is shown or a pairing succeeds, cleared by the first history chunk. While it
/// is set, the sync monitor doesn't call the sync done just because nothing is happening: right
/// after a pairing the offline queue is empty for a few seconds before the history starts, and
/// calling it done then hid all progress for the whole history sync (2026-12-10 sixth retest).
static AWAITING_FIRST_HISTORY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
/// How long the monitor waits for a new pairing's history to start before giving up (250 ms ticks).
const FIRST_HISTORY_WAIT_TICKS: u32 = 240;
/// Set with `AWAITING_FIRST_HISTORY` on a new pairing, cleared when the phone's RECENT history
/// reaches 100 % (or a FULL chunk shows it is done). While it is set, the initial sync isn't done:
/// the phone sends a chunk of about 5,000 messages every 15 to 20 s, and finishing in a gap opened
/// the chat list with only a fifth of the recent messages in (2026-12-10 seventh retest; plan-02,
/// sync screen option 1).
static AWAITING_RECENT_HISTORY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
/// If no history chunk arrives for this long while the recent history is awaited, the initial sync
/// finishes anyway and the rest arrives in the background, as before.
const RECENT_HISTORY_QUIET_LIMIT_MS: u64 = 60_000;
static HAD_OFFLINE_BACKLOG: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static OFFLINE_IB_COMPLETED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static SYNC_PAUSED_UI: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static SYNC_MONITOR_RUNNING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static INITIAL_GROUP_SYNC_ACTIVE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static CHATS_DIRTY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static CHATS_FLUSH_ACTIVE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static BRIDGE_RUNTIME: Mutex<Option<Arc<Runtime>>> = Mutex::new(None);

// ---------------------------------------------------------------------------
// FFI safety net (plan-01 §3; ARCH-FFI-08, ARCH-FFI-15, ARCH-FFI-16).
// Every `extern "C"` export runs its body inside `ffi_guard`, so a panic is
// logged and turned into an error value instead of aborting the host process.
// This needs `panic = "unwind"` in the release profile (Cargo.toml).
// ---------------------------------------------------------------------------

/// Locks a std mutex and recovers the data if a previous holder panicked,
/// instead of propagating the poison as a second panic.
trait LockOrRecover<T> {
    fn lock_or_recover(&self) -> std::sync::MutexGuard<'_, T>;
}

impl<T> LockOrRecover<T> for Mutex<T> {
    fn lock_or_recover(&self) -> std::sync::MutexGuard<'_, T> {
        self.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// Log level passed to the C# log callback. Values match
/// `Microsoft.Extensions.Logging.LogLevel` (4 = Error).
const BRIDGE_LOG_ERROR: c_int = 4;
const BRIDGE_LOG_WARNING: c_int = 3;
const BRIDGE_LOG_INFO: c_int = 2;

/// Optional C# sink for bridge diagnostics, set by `wa_register_log_callback`.
/// The string is borrowed for the duration of the call only.
static LOG_CALLBACK: Mutex<Option<extern "C" fn(c_int, *const c_char)>> = Mutex::new(None);
static PANIC_HOOK: std::sync::Once = std::sync::Once::new();

/// Writes a diagnostic line to stderr and, when registered, to the C# logger.
/// Callers must not pass message text, keys, phone numbers or names (SEC-LOG-01).
fn bridge_log(level: c_int, message: &str) {
    eprintln!("{message}");
    let callback = *LOG_CALLBACK.lock_or_recover();
    if let Some(callback) = callback {
        if let Ok(text) = CString::new(message.replace('\0', " ")) {
            callback(level, text.as_ptr());
        }
    }
}

/// How often the lock watchdog looks at the global map locks, how long each look watches a lock,
/// and after how many looks in a row that found a lock taken all along it reports it (about 30 s).
/// A busy but working lock is free at some moment of a look; a deadlocked one never is.
const LOCK_WATCH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);
const LOCK_WATCH_WINDOW: std::time::Duration = std::time::Duration::from_millis(200);
const LOCK_WATCH_REPORT_AFTER: u32 = 6;
static LOCK_WATCHDOG: std::sync::Once = std::sync::Once::new();

/// True if some thread holds the lock right now. Never blocks. When the lock is free this takes
/// it for a moment and releases it at once.
fn lock_is_taken<T>(lock: &Mutex<T>) -> bool {
    matches!(lock.try_lock(), Err(std::sync::TryLockError::WouldBlock))
}

/// True if the lock was taken at every try for the whole window (tries 5 ms apart). Returns as
/// soon as one try finds it free.
fn lock_stays_taken<T>(lock: &Mutex<T>, window: std::time::Duration) -> bool {
    let start = std::time::Instant::now();
    loop {
        if !lock_is_taken(lock) {
            return false;
        }
        if start.elapsed() >= window {
            return true;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

/// Starts (once per process) a thread that reports a global map lock that stayed taken through
/// every look for about 30 s: the bridge is then deadlocked or holding a lock far too long, which
/// before only a memory dump could show (2026-12-10 sign-in retest). It only uses try_lock, so
/// it can't take part in a deadlock, and it logs lock names only (SEC-LOG-01).
fn start_lock_watchdog() {
    LOCK_WATCHDOG.call_once(|| {
        let spawned = std::thread::Builder::new().name("wa-lock-watch".to_string()).spawn(|| {
            fn watch<T>(lock: &Mutex<T>) -> bool {
                lock_stays_taken(lock, LOCK_WATCH_WINDOW)
            }
            let checks: [(&str, fn() -> bool); 10] = [
                ("CHATS", || watch(&CHATS)),
                ("MESSAGES", || watch(&MESSAGES)),
                ("LID_MAPPINGS", || watch(&LID_MAPPINGS)),
                ("PN_TO_LIDS", || watch(&PN_TO_LIDS)),
                ("PUSHNAMES", || watch(&PUSHNAMES)),
                ("GROUP_NAMES", || watch(&GROUP_NAMES)),
                ("CONTACT_NAMES", || watch(&CONTACT_NAMES)),
                ("MEDIA_PARAMS", || watch(&MEDIA_PARAMS)),
                ("CHATS_SENT", || watch(&CHATS_SENT)),
                ("CACHE_PATH", || watch(&CACHE_PATH)),
            ];
            let mut taken_looks = [0u32; 10];
            loop {
                std::thread::sleep(LOCK_WATCH_INTERVAL);
                for (i, (name, is_taken)) in checks.iter().enumerate() {
                    if is_taken() {
                        taken_looks[i] += 1;
                        if taken_looks[i] == LOCK_WATCH_REPORT_AFTER {
                            bridge_log(
                                BRIDGE_LOG_ERROR,
                                &format!(
                                    "The bridge's {name} lock stayed taken through every check for about {} s; the bridge may be deadlocked.",
                                    LOCK_WATCH_INTERVAL.as_secs() * u64::from(LOCK_WATCH_REPORT_AFTER)
                                ),
                            );
                        }
                    } else {
                        if taken_looks[i] >= LOCK_WATCH_REPORT_AFTER {
                            bridge_log(
                                BRIDGE_LOG_WARNING,
                                &format!(
                                    "The bridge's {name} lock is free again after about {} s.",
                                    LOCK_WATCH_INTERVAL.as_secs() * u64::from(taken_looks[i])
                                ),
                            );
                        }
                        taken_looks[i] = 0;
                    }
                }
            }
        });
        if spawned.is_err() {
            bridge_log(BRIDGE_LOG_WARNING, "Could not start the bridge's lock watchdog thread.");
        }
    });
}

fn panic_payload_text(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

/// Installs a process-wide panic hook (once) that reports panics on any
/// bridge thread, including tokio tasks whose panics never reach an export.
fn install_panic_hook() {
    PANIC_HOOK.call_once(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let location = info
                .location()
                .map(|l| format!("{}:{}", l.file(), l.line()))
                .unwrap_or_else(|| "unknown location".to_string());
            let thread = std::thread::current().name().unwrap_or("unnamed").to_string();
            bridge_log(
                BRIDGE_LOG_ERROR,
                &format!(
                    "Rust panic on thread '{thread}' at {location}: {}",
                    panic_payload_text(info.payload())
                ),
            );
            previous(info);
        }));
    });
}

/// Runs an export body, catching any panic so it never unwinds into C#.
/// On panic the panic hook has already logged the details; this adds the
/// export name and returns `on_panic` (null, -1, 0 for "false", or unit).
fn ffi_guard<R>(export: &'static str, on_panic: R, body: impl FnOnce() -> R) -> R {
    install_panic_hook();
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(body)) {
        Ok(value) => value,
        Err(_) => {
            bridge_log(
                BRIDGE_LOG_ERROR,
                &format!("{export}: panic caught at the FFI boundary; returned an error value"),
            );
            on_panic
        }
    }
}

/// Registers the C# diagnostics sink. Pass a callback that copies the string
/// before returning; it may be called from any thread, including tokio
/// worker threads. Returns 0.
#[unsafe(no_mangle)]
pub extern "C" fn wa_register_log_callback(callback: extern "C" fn(c_int, *const c_char)) -> c_int {
    ffi_guard("wa_register_log_callback", -1, || {
        install_panic_hook();
        *LOG_CALLBACK.lock_or_recover() = Some(callback);
        0
    })
}

// ---------------------------------------------------------------------------
// FFI v2, stage 1: asynchronous commands (plan-02; ARCH-FFI-11, SEC-FFI-04,
// SEC-FFI-06, ARCH-FFI-13).
//
// A command export checks its arguments on the calling thread, copies every
// string it needs, starts the work on the bridge runtime and returns at once:
//
// * `WA_OK` means the request was accepted. The completion callback then runs
//   exactly once for `request_id`, on any thread, possibly before the export
//   has returned to C#.
// * Any other value is the error. No completion follows.
//
// The completion payload is UTF-8 text owned by the bridge and valid only
// during the callback, so C# copies it before returning. No lock is held
// while the callback runs (ARCH-FFI-15).
// ---------------------------------------------------------------------------

/// Version of the C ABI. C# refuses to start with a bridge that reports a
/// different value (ARCH-FFI-13). Bump it whenever an export's signature, a
/// status code or a payload format changes.
pub const WA_ABI_VERSION: u32 = 11;

/// Status codes shared by command exports and completions. They mirror
/// `People.Interop.BridgeStatus`; keep the two lists in step.
pub const WA_OK: c_int = 0;
pub const WA_ERR_INVALID_ARGUMENT: c_int = 1;
pub const WA_ERR_NO_CLIENT: c_int = 2;
pub const WA_ERR_NOT_CONNECTED: c_int = 3;
pub const WA_ERR_TIMEOUT: c_int = 4;
pub const WA_ERR_REMOTE: c_int = 5;
pub const WA_ERR_IO: c_int = 6;
pub const WA_ERR_NOT_FOUND: c_int = 7;
pub const WA_ERR_RATE_LIMITED: c_int = 8;
pub const WA_ERR_CANCELLED: c_int = 9;
pub const WA_ERR_PANIC: c_int = 10;
pub const WA_ERR_NOT_REGISTERED: c_int = 11;
pub const WA_ERR_BUSY: c_int = 12;
/// The file is over WhatsApp's limit for the media type it was sent as (UX-CHAT-33).
pub const WA_ERR_TOO_LARGE: c_int = 13;
/// A media send that a later try can finish (plan-02 stage 2b, ABI 7): the upload lost its
/// connection, or the message couldn't be written after the upload. Like `WA_ERR_TIMEOUT` (no
/// data moved for 30 s), the message keeps the clock and the app sends it again (ADR-P11).
pub const WA_ERR_NETWORK: c_int = 14;
/// The new core's store can't be opened without linking again: its key is gone, or it is damaged
/// (plan-09 C1, ABI 11).
pub const WA_ERR_KEY_LOST: c_int = 15;
/// A newer People made the new core's store (ABI 11).
pub const WA_ERR_TOO_NEW: c_int = 16;

/// Largest string the bridge accepts from C# (SEC-FFI-06). WhatsApp caps a
/// text message at 65,536 characters, so 1 MiB leaves ample room.
const MAX_INPUT_STRING_BYTES: usize = 1024 * 1024;
/// Largest file `wa_send_media` sends (WhatsApp's document limit).
const MAX_UPLOAD_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// Files above this size wait for `LARGE_UPLOAD_GATE`: at most `LARGE_UPLOADS_AT_ONCE` large
/// uploads run together, like the phone (Ashish, 2026-12-12). Each costs about 64 KiB of memory
/// and a staging file the size of its file, so the cap bounds the disk used, not the memory.
const LARGE_UPLOAD_BYTES: u64 = 16 * 1024 * 1024;
const LARGE_UPLOADS_AT_ONCE: usize = 3;
static LARGE_UPLOAD_GATE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(LARGE_UPLOADS_AT_ONCE);
/// Guards creating the staging folder; the first use per process also clears files that a
/// crash left behind.
static STAGING_DIR_READY: Mutex<bool> = Mutex::new(false);
static STAGING_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
/// Buffer size for reading the source file, writing the staging file and reading it back.
const STAGING_BUFFER_BYTES: usize = 64 * 1024;

/// Folder for encrypted upload staging files: `<session db>.upload`, next to the session
/// database in the app's own storage, never `%TEMP%` (SEC-DATA-08). Sign-out deletes it.
fn upload_staging_dir() -> Option<std::path::PathBuf> {
    let cache = CACHE_PATH.lock_or_recover().clone()?;
    let db = cache.strip_suffix(".cache.json")?;
    Some(std::path::PathBuf::from(format!("{db}.upload")))
}

/// Deletes its staging file when dropped, on success and on every error path.
struct StagingFile {
    path: std::path::PathBuf,
}

impl Drop for StagingFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Most times one media send transmits its body. The library tries every media host, and again
/// with fresh credentials after an auth error, sending the whole file each time; without a cap a
/// file the server keeps refusing is uploaded over and over (Ashish, 2026-12-09: a 302 MB video
/// used the network for 30 minutes and never sent).
const MAX_UPLOAD_ATTEMPTS: u32 = 3;

/// Feeds the upload from the encrypted staging file, reopened at the requested offset for each
/// attempt (host failover and server-driven resume read it more than once). The reader counts
/// the bytes for the progress event and fails once the upload is stopped (plan-02 stage 2b).
struct StagedUploadSource {
    path: std::path::PathBuf,
    len: u64,
    attempts: std::sync::atomic::AtomicU32,
    /// Bodies read to the end: the server got the whole file at least that many times.
    full_bodies: Arc<std::sync::atomic::AtomicU64>,
    control: Arc<uploads::UploadControl>,
    started: std::time::Instant,
}

impl StagedUploadSource {
    fn new(path: std::path::PathBuf, len: u64, control: Arc<uploads::UploadControl>) -> Self {
        Self {
            path,
            len,
            attempts: std::sync::atomic::AtomicU32::new(0),
            full_bodies: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            control,
            started: std::time::Instant::now(),
        }
    }

    /// True when the attempt cap was reached after at least one attempt sent the whole body:
    /// the servers got the file and didn't take it (see `uploads::classify`).
    fn cap_hit_after_whole_body(&self) -> bool {
        self.attempts.load(std::sync::atomic::Ordering::Relaxed) > MAX_UPLOAD_ATTEMPTS
            && self.full_bodies.load(std::sync::atomic::Ordering::Relaxed) > 0
    }
}

impl whatsapp_rust::wacore::upload::UploadSource for StagedUploadSource {
    fn len(&self) -> u64 {
        self.len
    }

    fn reader_from(&self, offset: u64) -> std::io::Result<Box<dyn std::io::Read + Send>> {
        use std::io::Seek;
        if self.control.stopped().is_some() {
            // Stopped: the library's failover to the next host ends here too.
            return Err(std::io::Error::other("upload stopped"));
        }
        let attempt = self.attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        if attempt > MAX_UPLOAD_ATTEMPTS {
            // The library treats a body error as "try the next host", so every remaining
            // host fails at once and the upload ends with an error.
            return Err(std::io::Error::other("upload attempt limit reached"));
        }
        // Each attempt starts the stall clock again (the library may have spent a while on the
        // resume check or a new media connection).
        self.control.note_activity();
        // Sizes, counts and times only: never the URL, which carries the media auth token.
        bridge_log(
            BRIDGE_LOG_INFO,
            &format!(
                "wa_send_media: upload attempt {attempt} of {MAX_UPLOAD_ATTEMPTS}, from byte {offset} of {}, {} s after the first",
                self.len,
                self.started.elapsed().as_secs()
            ),
        );
        let mut file = std::fs::File::open(&self.path)?;
        file.seek(std::io::SeekFrom::Start(offset))?;
        let buffered = std::io::BufReader::with_capacity(STAGING_BUFFER_BYTES, file);
        Ok(Box::new(uploads::ProgressReader::for_body(
            buffered,
            Arc::clone(&self.control),
            offset,
            self.len,
            Arc::clone(&self.full_bodies),
        )))
    }
}

/// Hands `upload_stream` a shared source, so the send can read the attempt count afterwards.
struct SharedUploadSource(Arc<StagedUploadSource>);

impl whatsapp_rust::wacore::upload::UploadSource for SharedUploadSource {
    fn len(&self) -> u64 {
        whatsapp_rust::wacore::upload::UploadSource::len(&*self.0)
    }

    fn reader_from(&self, offset: u64) -> std::io::Result<Box<dyn std::io::Read + Send>> {
        whatsapp_rust::wacore::upload::UploadSource::reader_from(&*self.0, offset)
    }
}

/// Logs why an upload failed without its message, which can hold the server's response body:
/// the HTTP status if the server answered, the I/O error kind if the connection failed.
fn log_upload_failure(
    err: &(dyn std::error::Error + Send + Sync + 'static),
    source_attempts: u32,
    elapsed: std::time::Duration,
) {
    let chain = || {
        std::iter::successors(Some(err as &(dyn std::error::Error + 'static)), |e| e.source())
    };
    let cause = if let Some(status) =
        chain().find_map(|e| e.downcast_ref::<whatsapp_rust::http::HttpStatusError>())
    {
        format!("the media server answered HTTP {}", status.status)
    } else if let Some(io) = chain().find_map(|e| e.downcast_ref::<std::io::Error>()) {
        format!("connection error ({:?})", io.kind())
    } else {
        "no HTTP status".to_string()
    };
    bridge_log(
        BRIDGE_LOG_WARNING,
        &format!(
            "wa_send_media upload failed after {source_attempts} attempt(s) and {} s: {cause}",
            elapsed.as_secs()
        ),
    );
}

/// The real type of a video file. Every video used to be labelled `video/mp4`, so a .mov or
/// .mkv arrived with the wrong type.
fn video_mimetype(path: &str) -> &'static str {
    let lower = path.to_ascii_lowercase();
    if lower.ends_with(".mov") {
        "video/quicktime"
    } else if lower.ends_with(".mkv") {
        "video/x-matroska"
    } else if lower.ends_with(".webm") {
        "video/webm"
    } else if lower.ends_with(".avi") {
        "video/x-msvideo"
    } else {
        "video/mp4"
    }
}

/// The real type of an audio file. Every audio file used to be labelled Opus, so an MP3 sent
/// from the audio picker arrived with the wrong type and wouldn't play.
fn audio_mimetype(path: &str) -> &'static str {
    let lower = path.to_ascii_lowercase();
    if lower.ends_with(".mp3") {
        "audio/mpeg"
    } else if lower.ends_with(".m4a") || lower.ends_with(".aac") {
        "audio/mp4"
    } else if lower.ends_with(".wav") {
        "audio/wav"
    } else if lower.ends_with(".flac") {
        "audio/flac"
    } else {
        "audio/ogg; codecs=opus"
    }
}

/// The mimetype of a document from its extension, for the common types people send. Anything
/// else is `application/octet-stream`.
fn document_mimetype(file_name: &str) -> &'static str {
    let ext = std::path::Path::new(file_name)
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        "pdf" => "application/pdf",
        "doc" => "application/msword",
        "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "xls" => "application/vnd.ms-excel",
        "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "ppt" => "application/vnd.ms-powerpoint",
        "pptx" => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "odt" => "application/vnd.oasis.opendocument.text",
        "ods" => "application/vnd.oasis.opendocument.spreadsheet",
        "odp" => "application/vnd.oasis.opendocument.presentation",
        "rtf" => "application/rtf",
        "txt" | "log" => "text/plain",
        "csv" => "text/csv",
        "json" => "application/json",
        "xml" => "application/xml",
        "html" | "htm" => "text/html",
        "epub" => "application/epub+zip",
        "zip" => "application/zip",
        "rar" => "application/vnd.rar",
        "7z" => "application/x-7z-compressed",
        "gz" => "application/gzip",
        "tar" => "application/x-tar",
        "apk" => "application/vnd.android.package-archive",
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "heic" => "image/heic",
        "bmp" => "image/bmp",
        "svg" => "image/svg+xml",
        "mp4" | "m4v" => "video/mp4",
        "mov" => "video/quicktime",
        "mkv" => "video/x-matroska",
        "webm" => "video/webm",
        "avi" => "video/x-msvideo",
        "3gp" => "video/3gpp",
        "mp3" => "audio/mpeg",
        "m4a" | "aac" => "audio/mp4",
        "wav" => "audio/wav",
        "flac" => "audio/flac",
        "ogg" | "opus" => "audio/ogg",
        _ => "application/octet-stream",
    }
}

/// WhatsApp's size limits per media type, in bytes (UX-CHAT-33). Serialised as the payload of
/// `wa_get_media_limits`.
#[derive(serde::Serialize, Clone, Copy, Debug, PartialEq, Eq)]
struct MediaLimits {
    image: u64,
    video: u64,
    audio: u64,
    document: u64,
    /// Whether WhatsApp has sent its image, video and audio limits. Until it has, the fallbacks
    /// stand in, and WhatsApp's own limit may be higher. Not part of the payload.
    #[serde(skip)]
    from_server: [bool; 3],
}

impl MediaLimits {
    fn for_type(&self, media_type: MediaType) -> u64 {
        match media_type {
            MediaType::Image => self.image,
            MediaType::Video => self.video,
            MediaType::Audio => self.audio,
            _ => self.document,
        }
    }

    /// Whether the limit for `media_type` is WhatsApp's own. The document limit is fixed.
    fn is_from_server(&self, media_type: MediaType) -> bool {
        match media_type {
            MediaType::Image => self.from_server[0],
            MediaType::Video => self.from_server[1],
            MediaType::Audio => self.from_server[2],
            _ => true,
        }
    }
}

/// UX-CHAT-33's backstop in `wa_send_media`. Over a limit WhatsApp sent: too large, for good. Over
/// a fallback before WhatsApp has sent its own limit: `WA_ERR_NOT_CONNECTED`, which the app's
/// outbox tries again with the clock (ADR-P11). Right after a start the outbox sent a 154 MiB
/// video, interrupted by a crash, before the limits arrived; the 64 MiB fallback refused it, and
/// it showed as "Not sent" (2b retest 3, 2026-12-12).
fn check_media_size(len: u64, limit: u64, limit_from_server: bool) -> Result<(), c_int> {
    if len <= limit {
        Ok(())
    } else if limit_from_server {
        Err(WA_ERR_TOO_LARGE)
    } else {
        Err(WA_ERR_NOT_CONNECTED)
    }
}

/// Limits used until the server has sent its own (A/B props arrive on every connect). The
/// registry default for video is 16 MB, but WhatsApp's help pages give 64 MB and a 50 MB video
/// sent fine in testing, so 64 MB is the floor for video.
const FALLBACK_IMAGE_LIMIT_MB: i64 = 16;
const FALLBACK_VIDEO_LIMIT_MB: i64 = 64;
const FALLBACK_AUDIO_LIMIT_MB: i64 = 16;

/// The server's value in MiB if it is sane.
fn sane_server_mb(server_mb: Option<i64>) -> Option<i64> {
    let max_mb = (MAX_UPLOAD_BYTES / (1024 * 1024)) as i64;
    server_mb.filter(|mb| *mb > 0 && *mb <= max_mb)
}

/// The server's value in MiB if it sent a sane one, otherwise the fallback, as bytes.
fn limit_bytes(server_mb: Option<i64>, fallback_mb: i64) -> u64 {
    let mb = sane_server_mb(server_mb).unwrap_or(fallback_mb);
    (mb as u64) * 1024 * 1024
}

async fn media_limits(client: Option<&Client>) -> MediaLimits {
    use whatsapp_rust::wacore::iq::abprops::web::{
        DEFAULT_AUDIO_LIMIT_MB, DEFAULT_MEDIA_LIMIT_MB, DEFAULT_VIDEO_LIMIT_MB,
    };
    let (image, video, audio) = match client {
        Some(c) => (
            c.ab_prop_int(DEFAULT_MEDIA_LIMIT_MB).await,
            c.ab_prop_int(DEFAULT_VIDEO_LIMIT_MB).await,
            c.ab_prop_int(DEFAULT_AUDIO_LIMIT_MB).await,
        ),
        None => (None, None, None),
    };
    MediaLimits {
        image: limit_bytes(image, FALLBACK_IMAGE_LIMIT_MB),
        video: limit_bytes(video, FALLBACK_VIDEO_LIMIT_MB),
        audio: limit_bytes(audio, FALLBACK_AUDIO_LIMIT_MB),
        document: MAX_UPLOAD_BYTES,
        from_server: [
            sane_server_mb(image).is_some(),
            sane_server_mb(video).is_some(),
            sane_server_mb(audio).is_some(),
        ],
    }
}

/// Reports WhatsApp's size limits per media type. Async command; the completion payload is
/// JSON `{"image","video","audio","document"}` in bytes. Server values are used once they have
/// arrived, fallbacks before that or with no client, so this never fails for a valid handle.
#[unsafe(no_mangle)]
pub extern "C" fn wa_get_media_limits(client_ptr: *mut c_void, request_id: u64) -> c_int {
    ffi_guard("wa_get_media_limits", WA_ERR_PANIC, || {
        let Some(state) = (unsafe { bridge_state(client_ptr) }) else { return WA_ERR_INVALID_ARGUMENT };
        let client_opt = state.client.lock_or_recover().clone();
        let completion = match Completion::try_new(request_id) {
            Ok(c) => c,
            Err(status) => return status,
        };
        spawn_request(&state.runtime, completion, async move {
            let limits = media_limits(client_opt.as_deref()).await;
            serde_json::to_string(&limits).map_err(|_| WA_ERR_PANIC)
        });
        WA_OK
    })
}

/// Encrypts `source_path` into a new staging file with constant memory. Returns the file's
/// guard, the encryption details for `upload_stream`, and the ciphertext length. A stop of
/// `control` ends the encryption within one buffer (its reads fail).
async fn stage_encrypted_upload(
    source_path: String,
    media_type: MediaType,
    control: Arc<uploads::UploadControl>,
) -> Result<(StagingFile, whatsapp_rust::wacore::upload::EncryptedMediaInfo, u64), c_int> {
    let Some(dir) = upload_staging_dir() else {
        bridge_log(BRIDGE_LOG_WARNING, "wa_send_media: no session folder for the upload staging file");
        return Err(WA_ERR_IO);
    };
    let staged = tokio::task::spawn_blocking(move || {
        {
            let mut ready = STAGING_DIR_READY.lock_or_recover();
            if !*ready {
                // Staging files from an earlier run are leftovers of a crash; nothing reads them.
                let _ = std::fs::remove_dir_all(&dir);
                *ready = true;
            }
            // Created every time: sign-out deletes the folder.
            std::fs::create_dir_all(&dir).map_err(|_| WA_ERR_IO)?;
        }
        let n = STAGING_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = dir.join(format!("{}-{n}.enc", std::process::id()));
        let source = std::fs::File::open(&source_path).map_err(|_| WA_ERR_IO)?;
        let target = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|_| WA_ERR_IO)?;
        let guard = StagingFile { path };
        let mut writer = std::io::BufWriter::with_capacity(STAGING_BUFFER_BYTES, target);
        let reader = uploads::ProgressReader::for_encryption(
            std::io::BufReader::with_capacity(STAGING_BUFFER_BYTES, source),
            Arc::clone(&control),
        );
        let info = whatsapp_rust::wacore::upload::encrypt_media_streaming(reader, &mut writer, media_type)
            .map_err(|_| if control.stopped().is_some() { WA_ERR_CANCELLED } else { WA_ERR_IO })?;
        // The file may have grown since the size check.
        if info.file_length > MAX_UPLOAD_BYTES {
            return Err(WA_ERR_INVALID_ARGUMENT);
        }
        let target = writer.into_inner().map_err(|_| WA_ERR_IO)?;
        let ciphertext_len = target.metadata().map_err(|_| WA_ERR_IO)?.len();
        drop(target);
        Ok((guard, info, ciphertext_len))
    })
    .await;
    match staged {
        Ok(Ok(staged)) => Ok(staged),
        Ok(Err(WA_ERR_CANCELLED)) => Err(WA_ERR_CANCELLED),
        Ok(Err(status)) => {
            bridge_log(BRIDGE_LOG_WARNING, "wa_send_media: could not read or encrypt the file to upload");
            Err(status)
        }
        Err(_) => Err(WA_ERR_PANIC),
    }
}
/// Most commands that may be in flight at once (SEC-FFI-06).
const MAX_IN_FLIGHT_REQUESTS: usize = 256;

type CompletionCallback = extern "C" fn(request_id: u64, status: c_int, payload: *const u8, payload_len: usize);

static COMPLETION_CALLBACK: Mutex<Option<CompletionCallback>> = Mutex::new(None);
static IN_FLIGHT_REQUESTS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Outcome of a command task: the UTF-8 payload, or a `WA_ERR_*` code.
type TaskResult = Result<String, c_int>;

/// Returns `WA_ABI_VERSION`. Safe to call before any other export.
#[unsafe(no_mangle)]
pub extern "C" fn wa_abi_version() -> u32 {
    WA_ABI_VERSION
}

/// Registers the completion callback for command exports. Call it once at
/// startup, before the first command. Returns `WA_OK`.
#[unsafe(no_mangle)]
pub extern "C" fn wa_register_completion_callback(callback: CompletionCallback) -> c_int {
    ffi_guard("wa_register_completion_callback", WA_ERR_PANIC, || {
        install_panic_hook();
        *COMPLETION_CALLBACK.lock_or_recover() = Some(callback);
        WA_OK
    })
}

/// One accepted request. It reports exactly once: through `finish`, or from
/// `Drop` with `WA_ERR_CANCELLED` when the runtime shuts down and drops the
/// task (client destroyed, app exiting).
struct Completion {
    request_id: u64,
    done: bool,
}

impl Completion {
    /// Reserves an in-flight slot, or returns the error code to give back to C#.
    fn try_new(request_id: u64) -> Result<Completion, c_int> {
        if COMPLETION_CALLBACK.lock_or_recover().is_none() {
            return Err(WA_ERR_NOT_REGISTERED);
        }
        let previous = IN_FLIGHT_REQUESTS.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        if previous >= MAX_IN_FLIGHT_REQUESTS {
            IN_FLIGHT_REQUESTS.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
            return Err(WA_ERR_BUSY);
        }
        Ok(Completion { request_id, done: false })
    }

    fn finish(mut self, result: TaskResult) {
        self.done = true;
        match result {
            Ok(payload) => deliver_completion(self.request_id, WA_OK, payload.as_bytes()),
            Err(status) => deliver_completion(self.request_id, status, &[]),
        }
    }
}

impl Drop for Completion {
    fn drop(&mut self) {
        if !self.done {
            deliver_completion(self.request_id, WA_ERR_CANCELLED, &[]);
        }
        IN_FLIGHT_REQUESTS.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

fn deliver_completion(request_id: u64, status: c_int, payload: &[u8]) {
    // Copy the function pointer out so no lock is held during the call.
    let callback = *COMPLETION_CALLBACK.lock_or_recover();
    if let Some(callback) = callback {
        callback(request_id, status, payload.as_ptr(), payload.len());
    }
}

/// Runs `task` on the bridge runtime and reports its outcome through
/// `completion`. A panic inside the task becomes `WA_ERR_PANIC` (the panic
/// hook has already logged it).
fn spawn_request<F>(runtime: &Runtime, completion: Completion, task: F)
where
    F: std::future::Future<Output = TaskResult> + Send + 'static,
{
    let inner = runtime.spawn(task);
    runtime.spawn(async move {
        let result = match inner.await {
            Ok(result) => result,
            Err(e) if e.is_panic() => Err(WA_ERR_PANIC),
            Err(_) => Err(WA_ERR_CANCELLED),
        };
        completion.finish(result);
    });
}

/// SAFETY: `client_ptr` must be null or a pointer returned by
/// `wa_create_client` that has not been passed to `wa_destroy_client`. C#
/// guarantees this with `WhatsAppClientHandle`, a SafeHandle that holds a
/// reference for the duration of every call.
unsafe fn bridge_state<'a>(client_ptr: *mut c_void) -> Option<&'a WhatsAppBridgeState> {
    if client_ptr.is_null() {
        None
    } else {
        Some(unsafe { &*(client_ptr as *const WhatsAppBridgeState) })
    }
}

/// Copies a C string into an owned `String`. Null, invalid UTF-8 and strings
/// over `MAX_INPUT_STRING_BYTES` give `None`.
///
/// SAFETY: `ptr` must be null or point to a NUL-terminated string that stays
/// valid for the duration of the call.
unsafe fn owned_str(ptr: *const c_char) -> Option<String> {
    if ptr.is_null() {
        return None;
    }
    let bytes = unsafe { CStr::from_ptr(ptr) }.to_bytes();
    if bytes.len() > MAX_INPUT_STRING_BYTES {
        return None;
    }
    std::str::from_utf8(bytes).ok().map(str::to_owned)
}

/// The client inside `state`, or `WA_ERR_NO_CLIENT` before authentication.
fn bridge_client(state: &WhatsAppBridgeState) -> Result<Arc<Client>, c_int> {
    state.client.lock_or_recover().clone().ok_or(WA_ERR_NO_CLIENT)
}

/// Maps the outcome of `tokio::time::timeout(.., op)` to a status code,
/// logging the error kind without its text (it can hold JIDs; SEC-LOG-01).
fn map_timed<T, E>(op: &str, res: Result<Result<T, E>, tokio::time::error::Elapsed>) -> Result<T, c_int> {
    match res {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(_)) => {
            bridge_log(BRIDGE_LOG_WARNING, &format!("{op}: the server or protocol layer returned an error"));
            Err(WA_ERR_REMOTE)
        }
        Err(_) => {
            bridge_log(BRIDGE_LOG_WARNING, &format!("{op}: timed out"));
            Err(WA_ERR_TIMEOUT)
        }
    }
}

fn is_valid_push_name_str(raw: &str) -> bool {
    let clean = raw.trim().trim_start_matches('~').trim();
    if clean.is_empty()
        || clean == "-"
        || clean.starts_with('+')
        || clean.contains('@')
        || clean.contains("..")
        || !clean.chars().any(|c| c.is_alphabetic() || (!c.is_ascii() && !c.is_control() && !c.is_whitespace()))
    {
        return false;
    }
    !clean.eq_ignore_ascii_case("WhatsApp Contact")
        && !clean.eq_ignore_ascii_case("Contact")
        && !clean.eq_ignore_ascii_case("Unknown")
        && !clean.eq_ignore_ascii_case("Unknown Contact")
        && !clean.eq_ignore_ascii_case("You")
        && !clean.eq_ignore_ascii_case("System")
        && !clean.eq_ignore_ascii_case("WhatsApp")
        && !clean.eq_ignore_ascii_case("Chat")
        && !clean.eq_ignore_ascii_case("Group Chat")
}

fn name_rank(name: &str) -> u8 {
    let t = name.trim();
    if t.is_empty()
        || t == "-"
        || t.contains('@')
        || t.eq_ignore_ascii_case("WhatsApp Contact")
        || t.eq_ignore_ascii_case("Contact")
        || t.eq_ignore_ascii_case("Unknown")
        || t.eq_ignore_ascii_case("Unknown Contact")
        || t.eq_ignore_ascii_case("You")
        || t.eq_ignore_ascii_case("System")
        || t.eq_ignore_ascii_case("WhatsApp")
        || t.eq_ignore_ascii_case("Chat")
        || t.eq_ignore_ascii_case("Group Chat")
    {
        return 0;
    }
    if t.starts_with('+')
        || (t.chars().all(|c| c.is_ascii_digit() || c == ' ' || c == '-' || c == '(' || c == ')')
            && t.chars().filter(|c| c.is_ascii_digit()).count() >= 5)
    {
        return 1;
    }
    if t.starts_with('~') {
        let stripped = t.trim_start_matches('~').trim();
        return if is_valid_push_name_str(stripped) { 2 } else { 0 };
    }
    3
}

fn should_upgrade_name(existing: &str, candidate: &str) -> bool {
    let cand_rank = name_rank(candidate);
    if cand_rank == 0 {
        return false;
    }
    let ex_rank = name_rank(existing);
    if cand_rank > ex_rank {
        return true;
    }
    if cand_rank == 3 && ex_rank == 3 && existing.trim() != candidate.trim() {
        return true;
    }
    false
}

fn bare_user_part(raw: &str) -> &str {
    raw.split('@').next().unwrap_or(raw).split(':').next().unwrap_or(raw)
}

fn build_reverse_lid_index(lid_mappings: &HashMap<String, String>) -> HashMap<String, Vec<String>> {
    let mut rev: HashMap<String, Vec<String>> = HashMap::new();
    for (lid_key, pn_val) in lid_mappings {
        let clean_lid = bare_user_part(lid_key);
        let clean_pn = bare_user_part(pn_val);
        if !clean_lid.is_empty() && !clean_pn.is_empty() {
            let entry = rev.entry(clean_pn.to_string()).or_default();
            if !entry.iter().any(|existing| existing == clean_lid) {
                entry.push(clean_lid.to_string());
            }
        }
    }
    rev
}

fn record_lid_pn_in_maps(
    lid_map: &mut HashMap<String, String>,
    rev_map: &mut HashMap<String, Vec<String>>,
    lid_raw: &str,
    pn_raw: &str,
) {
    let clean_lid = bare_user_part(lid_raw).to_string();
    let clean_pn = bare_user_part(pn_raw).to_string();
    if clean_lid.is_empty() || clean_pn.is_empty() {
        return;
    }
    lid_map.insert(clean_lid.clone(), clean_pn.clone());
    lid_map.insert(format!("{}@lid", clean_lid), format!("{}@s.whatsapp.net", clean_pn));
    let list = rev_map.entry(clean_pn).or_default();
    if !list.iter().any(|existing| existing == &clean_lid) {
        list.push(clean_lid);
    }
}

fn record_lid_pn_global(lid_raw: &str, pn_raw: &str) {
    let clean_lid = bare_user_part(lid_raw).to_string();
    let clean_pn = bare_user_part(pn_raw).to_string();
    if clean_lid.is_empty() || clean_pn.is_empty() {
        return;
    }
    if let Ok(mut lg) = LID_MAPPINGS.lock() {
        let lm = lg.get_or_insert_with(HashMap::new);
        lm.insert(clean_lid.clone(), clean_pn.clone());
        lm.insert(format!("{}@lid", clean_lid), format!("{}@s.whatsapp.net", clean_pn));
    }
    if let Ok(mut rg) = PN_TO_LIDS.lock() {
        let rm = rg.get_or_insert_with(HashMap::new);
        let list = rm.entry(clean_pn).or_default();
        if !list.iter().any(|existing| existing == &clean_lid) {
            list.push(clean_lid);
        }
    }
}

fn find_lids_for_pn_global(pn_bare: &str) -> Vec<String> {
    if pn_bare.is_empty() {
        return Vec::new();
    }
    if let Ok(rg) = PN_TO_LIDS.lock() {
        if let Some(ref map) = *rg {
            if let Some(list) = map.get(pn_bare) {
                return list.clone();
            }
        }
    }
    Vec::new()
}

fn notify_connection_state(state: c_int) {
    events::push(BridgeEvent::ConnectionState { state });
}

fn notify_history_chunk(chat_id: &str) {
    events::push(BridgeEvent::HistoryChunk { chat_id });
}

fn notify_chat_read(chat_id: &str) {
    events::push(BridgeEvent::ChatRead { chat_id });
}

fn notify_picture_updated(chat_id: &str, url: &str) {
    events::push(BridgeEvent::PictureUpdated { chat_id, url });
}

fn notify_error(message: &str) {
    events::push(BridgeEvent::Error { message });
}

/// Sends one serialized `NativeMessage` (new or changed) as a `message` event.
fn emit_message<T: Serialize>(message: &T) {
    if let Ok(json) = serde_json::to_string(message) {
        events::push_encoded(events::encode_message_json(&json));
    }
}

/// Chats per `chatsChanged` event, so one event stays well under the batch size limit.
const CHATS_PER_EVENT: usize = 100;

/// Forgets which chats C# has, so the next `chatsChanged` event carries the full list.
/// Called when a connection starts and when the session is cleared.
fn reset_chat_delta() {
    *CHATS_SENT.lock_or_recover() = None;
}

/// Sends the chats that changed since the last `chatsChanged` event (all of them, marked
/// `full`, after a reset), instead of telling C# to read the whole list again.
fn invoke_chats_updated_cb() {
    use std::hash::{Hash, Hasher};
    let chats = chat_list_snapshot();
    let mut encoded: Vec<(String, String, u64)> = Vec::with_capacity(chats.len());
    for chat in &chats {
        if let Ok(json) = serde_json::to_string(chat) {
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            json.hash(&mut hasher);
            encoded.push((chat.id.clone(), json, hasher.finish()));
        }
    }

    let (changed, removed, full) = {
        let mut sent_guard = CHATS_SENT.lock_or_recover();
        let full = sent_guard.is_none();
        let sent = sent_guard.get_or_insert_with(HashMap::new);
        let mut changed: Vec<usize> = Vec::new();
        let mut current: HashSet<&str> = HashSet::with_capacity(encoded.len());
        for (i, (id, _, hash)) in encoded.iter().enumerate() {
            current.insert(id.as_str());
            if full || sent.get(id) != Some(hash) {
                changed.push(i);
                sent.insert(id.clone(), *hash);
            }
        }
        let removed: Vec<String> = sent.keys().filter(|id| !current.contains(id.as_str())).cloned().collect();
        for id in &removed {
            sent.remove(id);
        }
        (changed, removed, full)
    };

    if changed.is_empty() && removed.is_empty() && !full {
        return;
    }
    if changed.is_empty() {
        events::push_encoded(events::encode_chats_changed(&[], &removed, full, false));
        return;
    }
    // A long list goes as several events (`more` on all but the last); the removed IDs ride
    // on the last.
    let chunks: Vec<&[usize]> = changed.chunks(CHATS_PER_EVENT).collect();
    let last = chunks.len() - 1;
    for (n, chunk) in chunks.into_iter().enumerate() {
        let jsons: Vec<&str> = chunk.iter().map(|&i| encoded[i].1.as_str()).collect();
        let removed_part: &[String] = if n == last { &removed } else { &[] };
        events::push_encoded(events::encode_chats_changed(&jsons, removed_part, full, n != last));
    }
}

fn schedule_chats_updated() {
    CHATS_DIRTY.store(true, std::sync::atomic::Ordering::SeqCst);
    if CHATS_FLUSH_ACTIVE
        .compare_exchange(
            false,
            true,
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
        )
        .is_err()
    {
        return;
    }

    let rt_opt = BRIDGE_RUNTIME.lock().ok().and_then(|g| g.clone());
    if let Some(rt) = rt_opt {
        rt.spawn(async {
            struct FlushGuard;
            impl Drop for FlushGuard {
                fn drop(&mut self) {
                    CHATS_FLUSH_ACTIVE.store(false, std::sync::atomic::Ordering::SeqCst);
                    if CHATS_DIRTY.load(std::sync::atomic::Ordering::SeqCst) {
                        schedule_chats_updated();
                    }
                }
            }
            let _guard = FlushGuard;
            tokio::time::sleep(std::time::Duration::from_millis(80)).await;
            loop {
                CHATS_DIRTY.store(false, std::sync::atomic::Ordering::SeqCst);
                invoke_chats_updated_cb();
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                if !CHATS_DIRTY.load(std::sync::atomic::Ordering::SeqCst) {
                    break;
                }
            }
        });
    } else {
        CHATS_DIRTY.store(false, std::sync::atomic::Ordering::SeqCst);
        CHATS_FLUSH_ACTIVE.store(false, std::sync::atomic::Ordering::SeqCst);
        invoke_chats_updated_cb();
    }
}

struct HandlerActiveGuard(&'static std::sync::atomic::AtomicUsize);
impl HandlerActiveGuard {
    fn new(counter: &'static std::sync::atomic::AtomicUsize) -> Self {
        counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Self(counter)
    }
}
impl Drop for HandlerActiveGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

fn now_unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn is_picture_rate_limited() -> bool {
    let until = PIC_RATE_LIMIT_UNTIL.load(std::sync::atomic::Ordering::Relaxed);
    until > 0 && now_unix_secs() < until
}

fn set_picture_rate_limited(backoff_secs: u64) {
    let until = now_unix_secs().saturating_add(backoff_secs);
    PIC_RATE_LIMIT_UNTIL.fetch_max(until, std::sync::atomic::Ordering::SeqCst);
}

fn is_picture_negatively_cached(jid: &str, canonical: &str) -> bool {
    let user = bare_user_part(jid);
    let now = std::time::Instant::now();
    if let Ok(mut guard) = FAILED_PICTURES.lock() {
        if let Some(ref mut map) = *guard {
            map.retain(|_, (ts, perm)| {
                let ttl = if *perm {
                    std::time::Duration::from_secs(12 * 3600)
                } else {
                    std::time::Duration::from_secs(30)
                };
                now.saturating_duration_since(*ts) < ttl
            });
            return map.contains_key(jid)
                || map.contains_key(canonical)
                || (!user.is_empty() && map.contains_key(user));
        }
    }
    false
}

fn record_picture_negative(jid: &str, canonical: &str, permanent: bool) {
    let user = bare_user_part(jid).to_string();
    let now = std::time::Instant::now();
    if let Ok(mut guard) = FAILED_PICTURES.lock() {
        let map = guard.get_or_insert_with(HashMap::new);
        if map.len() > 4000 {
            map.retain(|_, (ts, _)| now.saturating_duration_since(*ts) < std::time::Duration::from_secs(600));
        }
        map.insert(jid.to_string(), (now, permanent));
        map.insert(canonical.to_string(), (now, permanent));
        if !user.is_empty() {
            map.insert(user, (now, permanent));
        }
    }
}

fn clear_picture_negative(jid: &str, canonical: &str) {
    let user = bare_user_part(jid);
    if let Ok(mut guard) = FAILED_PICTURES.lock() {
        if let Some(ref mut map) = *guard {
            map.remove(jid);
            map.remove(canonical);
            if !user.is_empty() {
                map.remove(user);
            }
        }
    }
}

fn clear_transient_failed_pictures() {
    if let Ok(mut guard) = FAILED_PICTURES.lock() {
        if let Some(ref mut map) = *guard {
            map.retain(|_, (_, perm)| *perm);
        }
    }
    PIC_RATE_LIMIT_UNTIL.store(0, std::sync::atomic::Ordering::SeqCst);
}

fn invoke_sync_progress_cb(pct: i32) {
    events::push(BridgeEvent::SyncProgress { percent: pct });
}

fn now_unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn emit_sync_progress_monotonic(pct: i32, allow_complete: bool) {
    if pct < 0 {
        return;
    }
    let clamped = if allow_complete {
        pct.clamp(0, 100)
    } else {
        pct.clamp(0, 99)
    };
    if clamped == 100 {
        INITIAL_SYNC_DONE.store(true, std::sync::atomic::Ordering::SeqCst);
    }
    let prev = SYNC_LAST_EMITTED.load(std::sync::atomic::Ordering::SeqCst);
    if clamped == 100 && prev < 100 {
        // Plan-09 A2: when the sync was called done, and the counters at that point.
        sync_timing::note_initial_sync_done();
        counters::log_if_due(true, "initial sync done");
    }
    if clamped > prev || (prev == -1 && clamped >= 0) {
        SYNC_LAST_EMITTED.store(clamped, std::sync::atomic::Ordering::SeqCst);
        SYNC_PAUSED_UI.store(false, std::sync::atomic::Ordering::SeqCst);
        invoke_sync_progress_cb(clamped);
    }
}

/// The sync bar for a history-only sync, from `LAST_HISTORY_PROGRESS` (0 to 99): 12 to 83 %.
fn recent_wait_progress(hist_raw: i32) -> i32 {
    (12.0 + (hist_raw.clamp(0, 99) as f64) * 0.72).round() as i32
}

fn spawn_sync_progress_monitor(client: Arc<Client>, conn_epoch: u64) {
    if INITIAL_SYNC_DONE.load(std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    if SYNC_MONITOR_RUNNING
        .compare_exchange(
            false,
            true,
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
        )
        .is_err()
    {
        return;
    }

    let rt_opt = BRIDGE_RUNTIME.lock().ok().and_then(|g| g.clone());
    let Some(rt) = rt_opt else {
        SYNC_MONITOR_RUNNING.store(false, std::sync::atomic::Ordering::SeqCst);
        return;
    };

    let client_for_drop = client.clone();
    rt.spawn(async move {
        struct MonitorGuard {
            client: Arc<Client>,
            epoch: u64,
        }
        impl Drop for MonitorGuard {
            fn drop(&mut self) {
                SYNC_MONITOR_RUNNING.store(false, std::sync::atomic::Ordering::SeqCst);
                if !INITIAL_SYNC_DONE.load(std::sync::atomic::Ordering::SeqCst)
                    && CONNECTION_EPOCH.load(std::sync::atomic::Ordering::SeqCst) == self.epoch
                    && self.client.is_connected()
                    && (HAD_OFFLINE_BACKLOG.load(std::sync::atomic::Ordering::SeqCst)
                        || HAS_HISTORY_WORK.load(std::sync::atomic::Ordering::SeqCst))
                {
                    spawn_sync_progress_monitor(self.client.clone(), self.epoch);
                }
            }
        }
        let _guard = MonitorGuard {
            client: client_for_drop,
            epoch: conn_epoch,
        };

        let mut idle_ticks: u32 = 0;
        let mut no_work_ticks: u32 = 0;
        let mut saw_work = HAD_OFFLINE_BACKLOG.load(std::sync::atomic::Ordering::SeqCst)
            || HAS_HISTORY_WORK.load(std::sync::atomic::Ordering::SeqCst);

        loop {
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;

            if INITIAL_SYNC_DONE.load(std::sync::atomic::Ordering::SeqCst)
                || CONNECTION_EPOCH.load(std::sync::atomic::Ordering::SeqCst) != conn_epoch
            {
                break;
            }
            if !client.is_connected() {
                no_work_ticks += 1;
                if no_work_ticks > 24 {
                    break;
                }
                continue;
            }

            let st = client.sync_status();
            let active_hist = ACTIVE_HISTORY_HANDLERS.load(std::sync::atomic::Ordering::SeqCst);
            let active_msgs = ACTIVE_MESSAGE_HANDLERS.load(std::sync::atomic::Ordering::SeqCst);
            let ib_completed = OFFLINE_IB_COMPLETED.load(std::sync::atomic::Ordering::SeqCst);
            let offline_flag = HAD_OFFLINE_BACKLOG.load(std::sync::atomic::Ordering::SeqCst);
            let hist_flag = HAS_HISTORY_WORK.load(std::sync::atomic::Ordering::SeqCst);
            let recent_seen = INITIAL_RECENT_SEEN.load(std::sync::atomic::Ordering::SeqCst);

            let has_offline = st.offline_total > 0 || offline_flag;
            let has_history = st.history_tasks > 0 || active_hist > 0 || hist_flag;
            let has_pending_commits = st.commit_batch_pending > 0 || active_msgs > 0;
            let groups_active = INITIAL_GROUP_SYNC_ACTIVE.load(std::sync::atomic::Ordering::SeqCst);

            if has_offline || has_history || st.offline_active || has_pending_commits {
                saw_work = true;
                no_work_ticks = 0;
            } else if !saw_work {
                if !groups_active {
                    no_work_ticks += 1;
                }
                let awaiting_history = AWAITING_FIRST_HISTORY.load(std::sync::atomic::Ordering::SeqCst);
                if awaiting_history {
                    if no_work_ticks >= FIRST_HISTORY_WAIT_TICKS {
                        AWAITING_FIRST_HISTORY.store(false, std::sync::atomic::Ordering::SeqCst);
                        bridge_log(BRIDGE_LOG_WARNING, "No history arrived within 60 s of pairing; finishing the initial sync without it.");
                    } else {
                        // Creep from 15 to 25 while waiting, so the bar shows the app is alive.
                        let waiting_pct = 15 + ((no_work_ticks as i32) * 10) / (FIRST_HISTORY_WAIT_TICKS as i32);
                        emit_sync_progress_monotonic(waiting_pct, false);
                        continue;
                    }
                }
                let required_idle = if ib_completed { 3 } else { 14 };
                if no_work_ticks >= required_idle {
                    run_global_name_backfill(None);
                    INITIAL_SYNC_DONE.store(true, std::sync::atomic::Ordering::SeqCst);
                    save_global_cache_to_disk();
                    schedule_chats_updated();
                    emit_sync_progress_monotonic(100, true);
                    break;
                }
                let idle_pct = 15 + ((no_work_ticks as i32) * 75) / (required_idle as i32);
                emit_sync_progress_monotonic(idle_pct.clamp(15, 88), false);
                continue;
            }

            let offline_done = !has_offline || ((st.offline_completed || ib_completed) && !st.offline_active);
            let all_idle = offline_done && !has_pending_commits && !groups_active && st.history_tasks == 0 && active_hist == 0;

            if all_idle {
                idle_ticks += 1;
                let last_hist_ms = LAST_HISTORY_EVENT_MS.load(std::sync::atomic::Ordering::SeqCst);
                let quiet_ms = now_unix_millis().saturating_sub(last_hist_ms);
                // A new pairing: wait for the phone's recent history between its chunks.
                if !recent_seen && AWAITING_RECENT_HISTORY.load(std::sync::atomic::Ordering::SeqCst) {
                    if last_hist_ms != 0 && quiet_ms >= RECENT_HISTORY_QUIET_LIMIT_MS {
                        AWAITING_RECENT_HISTORY.store(false, std::sync::atomic::Ordering::SeqCst);
                        bridge_log(
                            BRIDGE_LOG_WARNING,
                            "No history chunk for 60 s while waiting for the recent history; finishing the initial sync without the rest of it.",
                        );
                    } else {
                        // Hold the bar at the history's progress, creeping by 1 % every 5 s
                        // (at most 6 %) so a long gap between chunks doesn't look stuck.
                        let hist_raw = LAST_HISTORY_PROGRESS.load(std::sync::atomic::Ordering::SeqCst).clamp(0, 99);
                        let creep = if last_hist_ms == 0 { 0 } else { ((quiet_ms / 5_000) as i32).min(6) };
                        let pct = recent_wait_progress(hist_raw) + creep;
                        emit_sync_progress_monotonic(pct.clamp(15, 85), false);
                        continue;
                    }
                }
                // Wait until trailing PUSH_NAME / RECENT chunks settle before completing sync
                let (required_ticks, required_quiet_ms) = if recent_seen {
                    (12u32, 2500u64)
                } else if hist_flag {
                    (40u32, 9000u64)
                } else {
                    (5u32, 1000u64)
                };

                if idle_ticks >= required_ticks && (last_hist_ms == 0 || quiet_ms >= required_quiet_ms) {
                    run_global_name_backfill(None);
                    INITIAL_SYNC_DONE.store(true, std::sync::atomic::Ordering::SeqCst);
                    HAD_OFFLINE_BACKLOG.store(false, std::sync::atomic::Ordering::SeqCst);
                    HAS_HISTORY_WORK.store(false, std::sync::atomic::Ordering::SeqCst);
                    OFFLINE_IB_COMPLETED.store(false, std::sync::atomic::Ordering::SeqCst);
                    OFFLINE_BRIDGE_PROCESSED.store(0, std::sync::atomic::Ordering::SeqCst);
                    LAST_HISTORY_PROGRESS.store(0, std::sync::atomic::Ordering::SeqCst);
                    SYNC_PAUSED_UI.store(false, std::sync::atomic::Ordering::SeqCst);
                    save_global_cache_to_disk();
                    schedule_chats_updated();
                    emit_sync_progress_monotonic(100, true);
                    break;
                }
                let prev_emitted = SYNC_LAST_EMITTED.load(std::sync::atomic::Ordering::SeqCst).clamp(15, 96);
                let ramp = 82 + ((idle_ticks.min(required_ticks) as i32) * 14) / (required_ticks as i32);
                emit_sync_progress_monotonic(prev_emitted.max(ramp).clamp(15, 96), false);
                continue;
            }

            idle_ticks = 0;

            let offline_pct = if has_offline {
                if !offline_done && st.offline_total > 0 {
                    let frac = (st.offline_arrived as f64 / st.offline_total as f64).clamp(0.0, 1.0);
                    10.0 + frac * 62.0
                } else if has_pending_commits {
                    let backlog = (st.commit_batch_pending + active_msgs).min(20) as f64;
                    82.0 - backlog * 0.5
                } else {
                    76.0
                }
            } else {
                0.0
            };

            let pct = if has_offline && has_history {
                let off_part = if !offline_done && st.offline_total > 0 {
                    8.0 + 34.0 * (st.offline_arrived as f64 / st.offline_total as f64).clamp(0.0, 1.0)
                } else {
                    42.0
                };
                let hist_raw = LAST_HISTORY_PROGRESS.load(std::sync::atomic::Ordering::SeqCst).clamp(0, 99) as f64;
                let hist_part = hist_raw * 0.42;
                (off_part + hist_part).round() as i32
            } else if has_history {
                recent_wait_progress(LAST_HISTORY_PROGRESS.load(std::sync::atomic::Ordering::SeqCst).clamp(0, 99))
            } else if groups_active {
                12
            } else {
                offline_pct.round() as i32
            };

            let bounded = pct.clamp(5, 85);
            if SYNC_PAUSED_UI.swap(false, std::sync::atomic::Ordering::SeqCst) {
                let target = bounded.max(SYNC_LAST_EMITTED.load(std::sync::atomic::Ordering::SeqCst).clamp(5, 99));
                SYNC_LAST_EMITTED.store(target, std::sync::atomic::Ordering::SeqCst);
                invoke_sync_progress_cb(target);
            } else {
                emit_sync_progress_monotonic(bounded, false);
            }
        }
    });
}

/// Message status codes shared with C# (`People.Core.Models.MessageStatus`):
/// 0 Sending, 1 Sent, 2 Delivered, 3 Read, 4 Failed.
/// Mirrors `MessageStatusRules.CanTransition` in People.Core (plan-01 §6, D7).
/// Status only moves forward; Failed comes only from Sending, and a Failed
/// message can be retried (Sending) or confirmed by a later ack or receipt.
/// A plain `>` comparison is wrong because Failed (4) sorts after Read (3).
fn status_can_transition(from: i32, to: i32) -> bool {
    const SENDING: i32 = 0;
    const FAILED: i32 = 4;
    fn rank(status: i32) -> i32 {
        match status {
            0..=3 => status,
            _ => -1,
        }
    }
    if from == to {
        return false;
    }
    if to == FAILED {
        return from == SENDING;
    }
    if to == SENDING {
        return from == FAILED;
    }
    if from == FAILED {
        return rank(to) >= 0;
    }
    rank(to) > rank(from)
}

fn update_chat_last_message_status(    chats_map: &mut HashMap<String, NativeChat>,
    chat_candidates: &[String],
    msg_id: &str,
    new_status: i32,
    lid_mappings: &HashMap<String, String>,
) -> bool {
    let mut updated = false;
    for (k, chat) in chats_map.iter_mut() {
        let key_matches = chat_candidates
            .iter()
            .any(|cand| !cand.is_empty() && chat_ids_match(k, cand, lid_mappings));
        if key_matches {
            if let Some(ref mut lm) = chat.lastMessage {
                if lm.id == msg_id && status_can_transition(lm.status, new_status) {
                    lm.status = new_status;
                    updated = true;
                }
            }
        }
    }
    updated
}

pub struct WhatsAppBridgeState {
    pub runtime: Arc<Runtime>,
    pub client: Arc<Mutex<Option<Arc<Client>>>>,
    pub runner: Mutex<Option<JoinHandle<()>>>,
}

fn migrate_lid_entries(
    chats_map: &mut HashMap<String, NativeChat>,
    msgs_map: &mut HashMap<String, Vec<NativeMessage>>,
    lid_mappings: &HashMap<String, String>,
    contact_names: &HashMap<String, String>,
    pushnames: &HashMap<String, String>,
) -> bool {
    let mut changed = false;
    let mut migrated_chats = Vec::new();
    let mut keys_to_remove = Vec::new();

    for (cid, chat) in chats_map.iter() {
        if cid.ends_with("@lid") {
            let canon = canonicalize_chat_id(cid, lid_mappings);
            if canon != *cid {
                let mut updated = chat.clone();
                updated.id = canon.clone();
                let updated_title = format_chat_title(&canon, None, contact_names, pushnames, &HashMap::new(), lid_mappings);
                if updated_title != "WhatsApp Contact" {
                    updated.title = updated_title;
                }
                migrated_chats.push((canon, updated));
                keys_to_remove.push(cid.clone());
                changed = true;
            }
        }
    }

    for key in keys_to_remove {
        chats_map.remove(&key);
    }
    for (canon, chat) in migrated_chats {
        if let Some(existing) = chats_map.get_mut(&canon) {
            if chat.lastMessageTimestamp > existing.lastMessageTimestamp {
                existing.lastMessageTimestamp = chat.lastMessageTimestamp;
                if chat.lastMessage.is_some() {
                    existing.lastMessage = chat.lastMessage;
                }
            }
            if existing.title == "WhatsApp Contact" && chat.title != "WhatsApp Contact" {
                existing.title = chat.title;
            }
            if existing.pictureUrl.is_none() && chat.pictureUrl.is_some() {
                existing.pictureUrl = chat.pictureUrl;
            }
        } else {
            chats_map.insert(canon, chat);
        }
    }

    let mut migrated_msgs = Vec::new();
    let mut msg_keys_to_remove = Vec::new();
    for (cid, list) in msgs_map.iter() {
        if cid.ends_with("@lid") {
            let canon = canonicalize_chat_id(cid, lid_mappings);
            if canon != *cid {
                let mut updated = list.clone();
                for m in &mut updated {
                    m.chatId = canon.clone();
                }
                migrated_msgs.push((canon, updated));
                msg_keys_to_remove.push(cid.clone());
                changed = true;
            }
        }
    }
    for key in msg_keys_to_remove {
        msgs_map.remove(&key);
    }
    for (canon, list) in migrated_msgs {
        let entry = msgs_map.entry(canon).or_default();
        for m in list {
            if !entry.iter().any(|ex| ex.id == m.id) {
                entry.push(m);
            }
        }
        entry.sort_by_key(|m| m.timestamp);
    }

    // Also canonicalize senderId / quotedParticipant on stored group & quoted messages once LID->PN arrives
    for list in msgs_map.values_mut() {
        for m in list.iter_mut() {
            if !m.isOutgoing && m.senderId.ends_with("@lid") {
                let canon_s = canonicalize_chat_id(&m.senderId, lid_mappings);
                if canon_s != m.senderId {
                    m.senderId = canon_s;
                    changed = true;
                }
            }
            if let Some(ref qp) = m.quotedParticipant {
                if qp.ends_with("@lid") {
                    let canon_q = canonicalize_chat_id(qp, lid_mappings);
                    if canon_q != *qp {
                        m.quotedParticipant = Some(canon_q);
                        changed = true;
                    }
                }
            }
        }
    }
    for chat in chats_map.values_mut() {
        if let Some(ref mut lm) = chat.lastMessage {
            if !lm.isOutgoing && lm.senderId.ends_with("@lid") {
                let canon_s = canonicalize_chat_id(&lm.senderId, lid_mappings);
                if canon_s != lm.senderId {
                    lm.senderId = canon_s;
                    changed = true;
                }
            }
        }
    }
    changed
}

fn load_cache_from_disk(cache_path: &str, force_reload: bool) {
    if let Ok(mut cp) = CACHE_PATH.lock() {
        *cp = Some(cache_path.to_string());
    }
    if !force_reload {
        if let Ok(g) = CHATS.lock() {
            if g.is_some() {
                return;
            }
        }
    }
    if let Ok(data) = std::fs::read_to_string(cache_path) {
        if let Ok(mut cache) = serde_json::from_str::<BridgeCache>(&data) {
            let rev_lids = build_reverse_lid_index(&cache.lid_mappings);

            // Sanitize pushnames cleanly without fabricating @s.whatsapp.net keys for LIDs
            let mut sanitized_pns = HashMap::new();
            for (k, v) in &cache.pushnames {
                let clean_k = k.replace("@s.whatsapp.net@s.whatsapp.net", "@s.whatsapp.net")
                               .replace("@lid@lid", "@lid");
                insert_pushname_expanded_with_rev(&mut sanitized_pns, &clean_k, v, &cache.lid_mappings, Some(&rev_lids));
            }
            cache.pushnames = sanitized_pns;

            let did_migrate = migrate_lid_entries(
                &mut cache.chats,
                &mut cache.messages,
                &cache.lid_mappings,
                &cache.contact_names,
                &cache.pushnames,
            );

            // Harvest valid push names from incoming cached messages (skip outgoing/placeholders)
            for (cid, msgs) in &cache.messages {
                for m in msgs {
                    if !m.isOutgoing && !m.senderName.is_empty() && is_valid_push_name_str(&m.senderName) {
                        let clean = m.senderName.trim().trim_start_matches('~').trim();
                        insert_pushname_expanded_with_rev(&mut cache.pushnames, &m.senderId, clean, &cache.lid_mappings, Some(&rev_lids));
                        if !cid.ends_with("@g.us") {
                            insert_pushname_expanded_with_rev(&mut cache.pushnames, cid, clean, &cache.lid_mappings, Some(&rev_lids));
                        }
                    }
                }
            }

            backfill_names_in_maps(
                &mut cache.chats,
                &mut cache.messages,
                &cache.contact_names,
                &cache.pushnames,
                &cache.lid_mappings,
                &rev_lids,
                None,
            );

            let healed = heal_chat_previews(&mut cache.chats, &cache.messages);
            if healed > 0 {
                bridge_log(BRIDGE_LOG_INFO, &format!("Chat cache: {healed} chats were dated ahead of their preview; repaired"));
            }

            if let Ok(mut g) = CHATS.lock() {
                *g = Some(cache.chats.clone());
            }
            if let Ok(mut g) = MESSAGES.lock() {
                *g = Some(cache.messages.clone());
            }
            if let Ok(mut g) = PUSHNAMES.lock() {
                *g = Some(cache.pushnames.clone());
            }
            if let Ok(mut g) = GROUP_NAMES.lock() {
                *g = Some(cache.group_names.clone());
            }
            if let Ok(mut g) = LID_MAPPINGS.lock() {
                *g = Some(cache.lid_mappings.clone());
            }
            if let Ok(mut g) = PN_TO_LIDS.lock() {
                *g = Some(rev_lids);
            }
            if let Ok(mut g) = CONTACT_NAMES.lock() {
                *g = Some(cache.contact_names.clone());
            }
            if let Ok(mut g) = MEDIA_PARAMS.lock() {
                *g = Some(cache.media_params.clone());
            }

            if did_migrate || healed > 0 {
                save_cache_to_disk(&cache_path, &cache.chats, &cache.messages, &cache.pushnames, &cache.group_names, &cache.lid_mappings, &cache.contact_names);
            }
        }
    }
}

static LAST_DISK_SAVE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn save_global_cache_to_disk() {
    save_global_cache_to_disk_throttled(true);
}

/// Saves the cache soon after a sent message changes (stored before its write, then Sent,
/// Failed or WhatsApp's time from its ack), coalescing a burst into one save. The 3 s throttle
/// drops a save instead of delaying it, and an ack usually lands within 3 s of the save made
/// when the message was stored, so it would leave the message on disk as still sending; C#
/// reads that copy back through `wa_get_messages` and the chat list (plan-02 stage 2c).
#[cfg_attr(test, allow(dead_code))]
static SEND_STATE_SAVE: CoalescedJob = CoalescedJob::new(
    "wa-send-state-save",
    std::time::Duration::from_millis(500),
    std::time::Duration::from_secs(3),
    save_global_cache_to_disk,
);

fn request_send_state_save() {
    // Tests never save: a late save could write into a cache file another test is checking.
    #[cfg(not(test))]
    SEND_STATE_SAVE.request();
}

fn save_global_cache_to_disk_throttled(force: bool) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let last = LAST_DISK_SAVE.load(std::sync::atomic::Ordering::Relaxed);
    if !force && now.saturating_sub(last) < 3000 {
        return;
    }
    LAST_DISK_SAVE.store(now, std::sync::atomic::Ordering::Relaxed);

    let Some(path) = CACHE_PATH.lock_or_recover().clone() else {
        return;
    };
    if !try_begin_cache_write() {
        return;
    }
    let _ = copy_and_write_cache(path);
}

/// Copies the bridge's live maps and writes them to `path` on the writer's own thread, which it
/// returns. The caller has claimed the writer.
fn copy_and_write_cache(path: String) -> std::thread::JoinHandle<()> {
    // One global lock at a time (see the lock order note at the statics): each map is copied
    // under its own lock, released at the end of its own statement, before the next is taken.
    // Holding all of them while copying deadlocked against readers that take two of them in
    // another order, which froze the bridge in the 2026-12-10 sign-in retest. The copies can be
    // a moment apart, which is fine for a cache that is rewritten every few seconds.
    // Read before MESSAGES is copied: every message counted so far is in the copy (plan-09 A2).
    let stored_new_at_copy = counters::COUNTERS.stored_new_now();
    let chats = CHATS.lock_or_recover().clone().unwrap_or_default();
    let messages = MESSAGES.lock_or_recover().clone().unwrap_or_default();
    let pushnames = PUSHNAMES.lock_or_recover().clone().unwrap_or_default();
    let group_names = GROUP_NAMES.lock_or_recover().clone().unwrap_or_default();
    let lid_mappings = LID_MAPPINGS.lock_or_recover().clone().unwrap_or_default();
    let contact_names = CONTACT_NAMES.lock_or_recover().clone().unwrap_or_default();
    let media_params = MEDIA_PARAMS.lock_or_recover().clone().unwrap_or_default();

    write_cache_in_background(
        path,
        BridgeCache { chats, messages, pushnames, group_names, lid_mappings, contact_names, media_params },
        Some(stored_new_at_copy),
    )
}

/// Claims the single cache writer without asking a running write to save again, as
/// `try_begin_cache_write` does.
fn claim_cache_writer() -> bool {
    IS_SAVING_DISK
        .compare_exchange(false, true, std::sync::atomic::Ordering::SeqCst, std::sync::atomic::Ordering::SeqCst)
        .is_ok()
}

/// The last cache write before the app exits: waits for a running write to end, then writes the
/// maps as they are now and returns once the file is in place. Blocks, so it runs on a blocking
/// thread. False when the writer stayed busy for `limit`. Writes nothing when the maps are empty
/// (nobody is signed in), so a quit right after a sign-out can't bring the deleted file back.
fn save_cache_before_exit(limit: std::time::Duration) -> bool {
    let Some(path) = CACHE_PATH.lock_or_recover().clone() else {
        return true;
    };
    let no_chats = CHATS.lock_or_recover().as_ref().is_none_or(|m| m.is_empty());
    let no_messages = MESSAGES.lock_or_recover().as_ref().is_none_or(|m| m.is_empty());
    if no_chats && no_messages {
        return true;
    }
    let deadline = std::time::Instant::now() + limit;
    while !claim_cache_writer() {
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    // The copy below is newer than any save asked for until now.
    NEEDS_SAVE_DISK.store(false, std::sync::atomic::Ordering::SeqCst);
    copy_and_write_cache(path).join().is_ok()
}

const MAX_CACHED_MESSAGES_PER_CHAT: usize = 500;

static IS_SAVING_DISK: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static NEEDS_SAVE_DISK: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn save_cache_to_disk(
    cache_path: &str,
    chats: &HashMap<String, NativeChat>,
    msgs: &HashMap<String, Vec<NativeMessage>>,
    pushnames: &HashMap<String, String>,
    group_names: &HashMap<String, String>,
    lid_mappings: &HashMap<String, String>,
    contact_names: &HashMap<String, String>,
) {
    if !try_begin_cache_write() {
        return;
    }
    let media_params = MEDIA_PARAMS.lock_or_recover().clone().unwrap_or_default();
    write_cache_in_background(
        cache_path.to_string(),
        BridgeCache {
            chats: chats.clone(),
            messages: msgs.clone(),
            pushnames: pushnames.clone(),
            group_names: group_names.clone(),
            lid_mappings: lid_mappings.clone(),
            contact_names: contact_names.clone(),
            media_params,
        },
        None,
    );
}

/// Claims the single cache writer. False if a write is already running: that write saves once
/// more when it ends, so no change is lost.
fn try_begin_cache_write() -> bool {
    if !claim_cache_writer() {
        NEEDS_SAVE_DISK.store(true, std::sync::atomic::Ordering::SeqCst);
        return false;
    }
    true
}

/// Writes a copy of the cache on its own thread. The caller has claimed the writer with
/// try_begin_cache_write; this releases it when the write ends. `stored_new_at_copy` is the
/// delivery counter read before the messages were copied (plan-09 A2), when the copy is of the
/// bridge's live maps.
fn write_cache_in_background(
    path: String,
    cache: BridgeCache,
    stored_new_at_copy: Option<u64>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let write_started = std::time::Instant::now();
        struct SaveGuard;
        impl Drop for SaveGuard {
            fn drop(&mut self) {
                IS_SAVING_DISK.store(false, std::sync::atomic::Ordering::SeqCst);
                if NEEDS_SAVE_DISK.swap(false, std::sync::atomic::Ordering::SeqCst) {
                    save_global_cache_to_disk();
                }
            }
        }
        let _guard = SaveGuard;

        let BridgeCache {
            chats: chats_c,
            messages: msgs_c,
            pushnames: pn_c,
            group_names: gn_c,
            lid_mappings: lm_c,
            contact_names: cn_c,
            media_params: mp_c,
        } = cache;

        let mut trimmed_msgs: HashMap<String, Vec<NativeMessage>> = HashMap::new();
        for (chat_id, mut sorted) in msgs_c {
            sorted.sort_by_key(|m| m.timestamp);
            if sorted.len() > MAX_CACHED_MESSAGES_PER_CHAT {
                sorted = sorted.split_off(sorted.len() - MAX_CACHED_MESSAGES_PER_CHAT);
            }
            trimmed_msgs.insert(chat_id, sorted);
        }

        let mut pruned_chats = chats_c;
        pruned_chats.retain(|_, c| {
            c.isGroup || c.lastMessage.as_ref().map_or(false, |m| {
                !m.text.trim().is_empty() || (!m.mediaType.is_empty() && m.mediaType != "text")
            })
        });
        for (gid, chat) in pruned_chats.iter_mut() {
            if chat.isGroup && (chat.title == "Group Chat" || chat.title.trim().is_empty()) {
                if let Some(subject) = gn_c.get(gid) {
                    let trimmed = subject.trim();
                    if !trimmed.is_empty() {
                        chat.title = trimmed.to_string();
                    }
                }
            }
        }

        let final_media_params = mp_c;

        let cache = BridgeCache {
            chats: pruned_chats,
            messages: trimmed_msgs,
            pushnames: pn_c,
            group_names: gn_c,
            lid_mappings: lm_c,
            contact_names: cn_c,
            media_params: final_media_params,
        };
        if let Ok(json) = serde_json::to_string(&cache) {
            let tmp_path = format!("{}.tmp", path);
            if std::fs::write(&tmp_path, json.as_bytes()).is_ok() {
                let mut in_place = std::fs::rename(&tmp_path, &path).is_ok();
                if !in_place {
                    let _ = std::fs::remove_file(&path);
                    in_place = std::fs::rename(&tmp_path, &path).is_ok();
                }
                // Plan-09 A2: only a write that reached cache.json moves the "saved" mark.
                if in_place && let Some(stored_new) = stored_new_at_copy {
                    counters::COUNTERS.cache_saved(
                        stored_new,
                        write_started.elapsed().as_millis() as u64,
                        json.len() as u64,
                    );
                    counters::log_if_due(false, "periodic");
                }
            }
        }
    })
}

#[derive(Clone, Debug)]
pub struct ExtractedMediaInfo {
    pub media_type: &'static str,
    pub text: String,
    pub file_name: Option<String>,
    pub file_size: Option<u64>,
    pub mime_type: Option<String>,
    pub thumbnail_base64: Option<String>,
    pub caption: Option<String>,
    pub duration_seconds: Option<u32>,
    pub download_params: Option<StoredDownloadParams>,
}

fn extract_full_media_info(raw_msg: &wa::Message) -> ExtractedMediaInfo {
    let msg = raw_msg.get_base_message();
    if let Some(text) = msg.conversation.as_deref() {
        let t = text.trim();
        if !t.is_empty() {
            return ExtractedMediaInfo {
                media_type: "text",
                text: t.to_string(),
                file_name: None,
                file_size: None,
                mime_type: None,
                thumbnail_base64: None,
                caption: None,
                duration_seconds: None,
                download_params: None,
            };
        }
    }
    if let Some(ext) = msg.extended_text_message.as_option() {
        if let Some(text) = ext.text.as_deref() {
            let t = text.trim();
            if !t.is_empty() {
                return ExtractedMediaInfo {
                    media_type: "text",
                    text: t.to_string(),
                    file_name: None,
                    file_size: None,
                    mime_type: None,
                    thumbnail_base64: None,
                    caption: None,
                    duration_seconds: None,
                    download_params: None,
                };
            }
        }
    }
    if let Some(img) = msg.image_message.as_option() {
        let caption = img.caption.as_deref().map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
        let desc = if let Some(ref c) = caption {
            format!("📷 Photo: {}", c)
        } else {
            "📷 Photo".to_string()
        };
        let thumb_b64 = img.jpeg_thumbnail.as_ref().filter(|b| !b.is_empty()).map(|bytes| {
            format!("data:image/jpeg;base64,{}", base64::engine::general_purpose::STANDARD.encode(bytes))
        });
        let download_params = downloads::stored_params(
            img.direct_path.as_deref(),
            img.url.as_deref(),
            img.media_key.as_deref(),
            img.file_sha256.as_deref(),
            img.file_enc_sha256.as_deref(),
            img.file_length,
            0,
        );
        return ExtractedMediaInfo {
            media_type: "image",
            text: desc,
            file_name: None,
            file_size: img.file_length,
            mime_type: img.mimetype.as_deref().map(|s| s.to_string()).or_else(|| Some("image/jpeg".to_string())),
            thumbnail_base64: thumb_b64,
            caption,
            duration_seconds: None,
            download_params,
        };
    }
    if let Some(vid) = msg.video_message.as_option().or_else(|| msg.ptv_message.as_option()) {
        let caption = vid.caption.as_deref().map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
        let desc = if let Some(ref c) = caption {
            format!("🎥 Video: {}", c)
        } else {
            "🎥 Video".to_string()
        };
        let thumb_b64 = vid.jpeg_thumbnail.as_ref().filter(|b| !b.is_empty()).map(|bytes| {
            format!("data:image/jpeg;base64,{}", base64::engine::general_purpose::STANDARD.encode(bytes))
        });
        let download_params = downloads::stored_params(
            vid.direct_path.as_deref(),
            vid.url.as_deref(),
            vid.media_key.as_deref(),
            vid.file_sha256.as_deref(),
            vid.file_enc_sha256.as_deref(),
            vid.file_length,
            1,
        );
        return ExtractedMediaInfo {
            media_type: "video",
            text: desc,
            file_name: None,
            file_size: vid.file_length,
            mime_type: vid.mimetype.as_deref().map(|s| s.to_string()).or_else(|| Some("video/mp4".to_string())),
            thumbnail_base64: thumb_b64,
            caption,
            duration_seconds: vid.seconds,
            download_params,
        };
    }
    if let Some(aud) = msg.audio_message.as_option() {
        let is_voice = aud.ptt.unwrap_or(false);
        let desc = if is_voice { "🎤 Voice message" } else { "🎵 Audio" };
        let download_params = downloads::stored_params(
            aud.direct_path.as_deref(),
            aud.url.as_deref(),
            aud.media_key.as_deref(),
            aud.file_sha256.as_deref(),
            aud.file_enc_sha256.as_deref(),
            aud.file_length,
            2,
        );
        return ExtractedMediaInfo {
            media_type: "audio",
            text: desc.to_string(),
            file_name: None,
            file_size: aud.file_length,
            mime_type: aud.mimetype.as_deref().map(|s| s.to_string()),
            thumbnail_base64: None,
            caption: None,
            duration_seconds: aud.seconds,
            download_params,
        };
    }
    if let Some(doc) = msg.document_message.as_option() {
        let file_name = doc.file_name.as_deref().or(doc.title.as_deref()).map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).unwrap_or_else(|| "Document".to_string());
        let desc = format!("📄 {}", file_name);
        let caption = doc.caption.as_deref().map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
        let thumb_b64 = doc.jpeg_thumbnail.as_ref().filter(|b| !b.is_empty()).map(|bytes| {
            format!("data:image/jpeg;base64,{}", base64::engine::general_purpose::STANDARD.encode(bytes))
        });
        let download_params = downloads::stored_params(
            doc.direct_path.as_deref(),
            doc.url.as_deref(),
            doc.media_key.as_deref(),
            doc.file_sha256.as_deref(),
            doc.file_enc_sha256.as_deref(),
            doc.file_length,
            3,
        );
        return ExtractedMediaInfo {
            media_type: "document",
            text: desc,
            file_name: Some(file_name),
            file_size: doc.file_length,
            mime_type: doc.mimetype.as_deref().map(|s| s.to_string()),
            thumbnail_base64: thumb_b64,
            caption,
            duration_seconds: None,
            download_params,
        };
    }
    if let Some(_stk) = msg.sticker_message.as_option() {
        return ExtractedMediaInfo {
            media_type: "sticker",
            text: "🎟️ Sticker".to_string(),
            file_name: None,
            file_size: None,
            mime_type: None,
            thumbnail_base64: None,
            caption: None,
            duration_seconds: None,
            download_params: None,
        };
    }
    if let Some(loc) = msg.location_message.as_option() {
        let name = loc.name.as_deref().unwrap_or("Location").trim();
        return ExtractedMediaInfo {
            media_type: "location",
            text: format!("📍 {}", name),
            file_name: None,
            file_size: None,
            mime_type: None,
            thumbnail_base64: None,
            caption: None,
            duration_seconds: None,
            download_params: None,
        };
    }
    if let Some(contact) = msg.contact_message.as_option() {
        let name = contact.display_name.as_deref().unwrap_or("Contact").trim();
        return ExtractedMediaInfo {
            media_type: "contact",
            text: format!("👤 {}", name),
            file_name: None,
            file_size: None,
            mime_type: None,
            thumbnail_base64: None,
            caption: None,
            duration_seconds: None,
            download_params: None,
        };
    }
    if let Some(poll) = msg.poll_creation_message.as_option()
        .or_else(|| msg.poll_creation_message_v2.as_option())
        .or_else(|| msg.poll_creation_message_v3.as_option())
    {
        let name = poll.name.as_deref().unwrap_or("Poll").trim();
        return ExtractedMediaInfo {
            media_type: "text",
            text: format!("📊 Poll: {}", name),
            file_name: None,
            file_size: None,
            mime_type: None,
            thumbnail_base64: None,
            caption: None,
            duration_seconds: None,
            download_params: None,
        };
    }
    if let Some(pm) = msg.protocol_message.as_option() {
        if pm.r#type == Some(wa::message::protocol_message::Type::Revoke) {
            return ExtractedMediaInfo {
                media_type: "text",
                text: "This message was deleted".to_string(),
                file_name: None,
                file_size: None,
                mime_type: None,
                thumbnail_base64: None,
                caption: None,
                duration_seconds: None,
                download_params: None,
            };
        }
    }
    ExtractedMediaInfo {
        media_type: "text",
        text: String::new(),
        file_name: None,
        file_size: None,
        mime_type: None,
        thumbnail_base64: None,
        caption: None,
        duration_seconds: None,
        download_params: None,
    }
}

fn extract_message_info(msg: &wa::Message) -> (&'static str, String) {
    let extracted = extract_full_media_info(msg);
    (extracted.media_type, extracted.text)
}

fn get_context_info(raw_m: &wa::Message) -> Option<&wa::ContextInfo> {
    let m = raw_m.get_base_message();
    if let Some(ext) = m.extended_text_message.as_option() {
        if let Some(ci) = ext.context_info.as_option() {
            return Some(ci);
        }
    }
    if let Some(img) = m.image_message.as_option() {
        if let Some(ci) = img.context_info.as_option() {
            return Some(ci);
        }
    }
    if let Some(vid) = m.video_message.as_option() {
        if let Some(ci) = vid.context_info.as_option() {
            return Some(ci);
        }
    }
    if let Some(doc) = m.document_message.as_option() {
        if let Some(ci) = doc.context_info.as_option() {
            return Some(ci);
        }
    }
    if let Some(aud) = m.audio_message.as_option() {
        if let Some(ci) = aud.context_info.as_option() {
            return Some(ci);
        }
    }
    if let Some(stk) = m.sticker_message.as_option() {
        if let Some(ci) = stk.context_info.as_option() {
            return Some(ci);
        }
    }
    None
}

fn normalize_destination_string(s: &str) -> Option<String> {
    let trimmed = s.trim().trim_start_matches('+');
    if trimmed.is_empty() {
        return None;
    }
    if let Some((user, "c.us")) = trimmed.split_once('@') {
        let u = user.split(':').next().unwrap_or(user);
        return Some(format!("{}@s.whatsapp.net", u));
    }
    if let Some((user, server)) = trimmed.split_once('@') {
        let u = user.split(':').next().unwrap_or(user);
        return Some(format!("{}@{}", u, server));
    }
    if trimmed.chars().all(|c| c.is_ascii_digit()) && trimmed.len() >= 7 {
        return Some(format!("{}@s.whatsapp.net", trimmed));
    }
    Some(trimmed.to_string())
}

fn extract_destination_jid_from_msg(msg: &wa::Message) -> Option<String> {
    if let Some(dsm) = msg.device_sent_message.as_option() {
        if let Some(ref dest) = dsm.destination_jid {
            if let Some(norm) = normalize_destination_string(dest) {
                return Some(norm);
            }
        }
        if let Some(inner) = dsm.message.as_option() {
            if let Some(dest) = extract_destination_jid_from_msg(inner) {
                return Some(dest);
            }
        }
    }
    if let Some(eph) = msg.ephemeral_message.as_option() {
        if let Some(inner) = eph.message.as_option() {
            if let Some(dest) = extract_destination_jid_from_msg(inner) {
                return Some(dest);
            }
        }
    }
    if let Some(doc) = msg.document_with_caption_message.as_option() {
        if let Some(inner) = doc.message.as_option() {
            if let Some(dest) = extract_destination_jid_from_msg(inner) {
                return Some(dest);
            }
        }
    }
    if let Some(vo) = msg.view_once_message.as_option() {
        if let Some(inner) = vo.message.as_option() {
            if let Some(dest) = extract_destination_jid_from_msg(inner) {
                return Some(dest);
            }
        }
    }
    if let Some(vo2) = msg.view_once_message_v2.as_option() {
        if let Some(inner) = vo2.message.as_option() {
            if let Some(dest) = extract_destination_jid_from_msg(inner) {
                return Some(dest);
            }
        }
    }
    if let Some(ed) = msg.edited_message.as_option() {
        if let Some(inner) = ed.message.as_option() {
            if let Some(dest) = extract_destination_jid_from_msg(inner) {
                return Some(dest);
            }
        }
    }
    None
}

fn canonicalize_chat_id(chat_id: &str, lid_mappings: &HashMap<String, String>) -> String {
    let clean = chat_id.strip_prefix("wa_").unwrap_or(chat_id);
    if clean.ends_with("@g.us") {
        return clean.to_string();
    }
    let parts: Vec<&str> = clean.split('@').collect();
    if parts.len() == 2 {
        let user_part = parts[0].split(':').next().unwrap_or(parts[0]);
        let server = parts[1];
        if server == "lid" {
            if let Some(phone) = lid_mappings.get(user_part) {
                let clean_phone = phone.split('@').next().unwrap_or(phone).split(':').next().unwrap_or(phone);
                return format!("{}@s.whatsapp.net", clean_phone);
            }
            return format!("{}@lid", user_part);
        }
        if server == "c.us" {
            return format!("{}@s.whatsapp.net", user_part);
        }
        return format!("{}@{}", user_part, server);
    }
    if parts.len() == 1 && clean.chars().all(|c| c.is_ascii_digit()) && clean.len() >= 7 {
        return format!("{}@s.whatsapp.net", clean);
    }
    clean.to_string()
}

pub fn chat_ids_match(id1: &str, id2: &str, lid_mappings: &HashMap<String, String>) -> bool {
    if id1.eq_ignore_ascii_case(id2) {
        return true;
    }

    let c1 = id1.strip_prefix("wa_").unwrap_or(id1);
    let c2 = id2.strip_prefix("wa_").unwrap_or(id2);
    if c1.eq_ignore_ascii_case(c2) {
        return true;
    }

    let canon1 = canonicalize_chat_id(c1, lid_mappings);
    let canon2 = canonicalize_chat_id(c2, lid_mappings);
    if canon1.eq_ignore_ascii_case(&canon2) || canon1.eq_ignore_ascii_case(c2) || canon2.eq_ignore_ascii_case(c1) {
        return true;
    }

    let u1 = bare_user_part(c1);
    let u2 = bare_user_part(c2);
    if !u1.is_empty() && u1.eq_ignore_ascii_case(u2) {
        return true;
    }

    let d1: String = u1.chars().filter(|c| c.is_ascii_digit()).collect();
    let d2: String = u2.chars().filter(|c| c.is_ascii_digit()).collect();
    if d1.len() >= 7 && d2.len() >= 7 && (d1.contains(&d2) || d2.contains(&d1)) {
        return true;
    }

    if let Some(mapped1) = lid_mappings.get(u1) {
        let clean_m1 = bare_user_part(mapped1);
        if clean_m1.eq_ignore_ascii_case(u2) {
            return true;
        }
    }
    if let Some(mapped2) = lid_mappings.get(u2) {
        let clean_m2 = bare_user_part(mapped2);
        if clean_m2.eq_ignore_ascii_case(u1) {
            return true;
        }
    }

    false
}

pub fn get_chat_candidate_keys(chat_id: &str, lid_mappings: &HashMap<String, String>) -> Vec<String> {
    let rg = PN_TO_LIDS.lock_or_recover();
    get_chat_candidate_keys_with_rev(chat_id, lid_mappings, rg.as_ref())
}

fn get_chat_candidate_keys_with_rev(
    chat_id: &str,
    lid_mappings: &HashMap<String, String>,
    pn_to_lids: Option<&HashMap<String, Vec<String>>>,
) -> Vec<String> {
    let mut candidates = Vec::with_capacity(8);
    let trimmed = chat_id.trim();
    if trimmed.is_empty() {
        return candidates;
    }
    candidates.push(trimmed.to_string());

    let clean = trimmed.strip_prefix("wa_").unwrap_or(trimmed);
    if clean != trimmed {
        candidates.push(clean.to_string());
    }

    let canon = canonicalize_chat_id(clean, lid_mappings);
    if !candidates.contains(&canon) {
        candidates.push(canon.clone());
    }

    let bare = bare_user_part(clean);
    if !bare.is_empty() {
        let pn_jid = format!("{}@s.whatsapp.net", bare);
        if !candidates.contains(&pn_jid) {
            candidates.push(pn_jid);
        }
        if let Some(mapped) = lid_mappings.get(bare) {
            let mapped_bare = bare_user_part(mapped);
            let mapped_jid = format!("{}@s.whatsapp.net", mapped_bare);
            if !candidates.contains(&mapped_jid) {
                candidates.push(mapped_jid);
            }
            if let Some(rev) = pn_to_lids {
                if let Some(lids) = rev.get(mapped_bare) {
                    for l in lids {
                        let lid_jid = format!("{}@lid", l);
                        if !candidates.contains(&lid_jid) {
                            candidates.push(lid_jid);
                        }
                    }
                }
            }
        }
        if let Some(rev) = pn_to_lids {
            if let Some(lids) = rev.get(bare) {
                for l in lids {
                    let lid_jid = format!("{}@lid", l);
                    if !candidates.contains(&lid_jid) {
                        candidates.push(lid_jid);
                    }
                }
            }
        }
    }
    candidates
}

pub fn format_phone_number(raw: &str) -> String {
    let digits: String = raw.chars().filter(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        return raw.to_string();
    }
    if digits.len() == 12 && digits.starts_with("91") {
        return format!("+91 {} {}", &digits[2..7], &digits[7..]);
    }
    if digits.len() == 11 && digits.starts_with("1") {
        return format!("+1 {} {} {}", &digits[1..4], &digits[4..7], &digits[7..]);
    }
    if digits.len() == 12 && digits.starts_with("44") {
        return format!("+44 {} {}", &digits[2..6], &digits[6..]);
    }
    if digits.len() == 10 {
        return format!("+{} {}", &digits[0..5], &digits[5..]);
    }
    if digits.len() > 10 {
        let cc_len = if digits.len() > 12 { 3 } else if digits.len() > 11 { 2 } else { 1 };
        let cc = &digits[0..cc_len];
        let rest = &digits[cc_len..];
        if rest.len() >= 6 {
            return format!("+{} {} {} {}", cc, &rest[0..3], &rest[3..6], &rest[6..]).trim_end().to_string();
        }
    }
    format!("+{}", digits)
}

fn insert_pushname_expanded_with_rev(
    pn_map: &mut HashMap<String, String>,
    raw_id: &str,
    pushname: &str,
    _lid_mappings: &HashMap<String, String>,
    _pn_to_lids: Option<&HashMap<String, Vec<String>>>,
) {
    let trimmed = pushname.trim();
    if trimmed.is_empty() || !is_valid_push_name_str(trimmed) {
        return;
    }
    let clean = trimmed.trim_start_matches('~').trim();
    let name_str = clean.to_string();

    let clean_raw = raw_id.strip_prefix("wa_").unwrap_or(raw_id);
    if clean_raw.is_empty() || clean_raw == "me" || clean_raw == "peer" || clean_raw.ends_with("@g.us") {
        return;
    }

    let parts: Vec<&str> = clean_raw.split('@').collect();
    let user_raw = parts.first().copied().unwrap_or(clean_raw);
    let domain = parts.get(1).copied().unwrap_or("");
    let user = user_raw.split(':').next().unwrap_or(user_raw);

    if !user.is_empty() {
        pn_map.insert(user.to_string(), name_str.clone());
        if !domain.is_empty() {
            let clean_jid = format!("{}@{}", user, domain);
            pn_map.insert(clean_jid, name_str);
        } else {
            pn_map.insert(clean_raw.to_string(), name_str);
        }
    }
}

fn record_pushname_global(ids: &[&str], candidate: &str) -> bool {
    let trimmed = candidate.trim();
    let stripped_handle = if trimmed.starts_with('@')
        && !trimmed.contains("@lid")
        && !trimmed.contains("@s.whatsapp.net")
        && !trimmed.contains("@g.us")
        && !trimmed.contains("@c.us")
        && !trimmed.contains("@broadcast")
    {
        trimmed.trim_start_matches('@').trim()
    } else {
        trimmed
    };
    if !is_valid_push_name_str(stripped_handle) {
        return false;
    }
    let clean_name = stripped_handle.trim_start_matches('~').trim();
    let lid_mappings = LID_MAPPINGS.lock().ok().and_then(|g| g.clone()).unwrap_or_default();
    let rev_lids = PN_TO_LIDS.lock().ok().and_then(|g| g.clone());
    let mut changed = false;
    if let Ok(mut pn_guard) = PUSHNAMES.lock() {
        let pn_map = pn_guard.get_or_insert_with(HashMap::new);
        let before_len = pn_map.len();
        let snapshot_check: Vec<String> = ids
            .iter()
            .filter_map(|id| {
                let u = bare_user_part(id.strip_prefix("wa_").unwrap_or(id));
                if u.is_empty() { None } else { pn_map.get(u).cloned() }
            })
            .collect();
        for id in ids {
            insert_pushname_expanded_with_rev(pn_map, id, clean_name, &lid_mappings, rev_lids.as_ref());
        }
        if pn_map.len() != before_len || snapshot_check.iter().all(|old| old != clean_name) {
            changed = true;
        }
    }
    changed
}

fn collect_lookup_keys(raw_id: &str, lid_map: &HashMap<String, String>, rev_map: &HashMap<String, Vec<String>>) -> Vec<String> {
    let mut keys = Vec::with_capacity(8);
    let clean = raw_id.strip_prefix("wa_").unwrap_or(raw_id).trim();
    if clean.is_empty() {
        return keys;
    }
    let mut push_unique = |val: String| {
        if !val.is_empty() && !keys.contains(&val) {
            keys.push(val);
        }
    };

    push_unique(clean.to_string());
    let bare = bare_user_part(clean);
    if !bare.is_empty() {
        let domain = clean.split('@').nth(1).unwrap_or("");
        if !domain.is_empty() {
            push_unique(format!("{}@{}", bare, domain));
        }
        push_unique(bare.to_string());

        if domain == "lid" || lid_map.contains_key(bare) {
            if let Some(pn) = lid_map.get(bare) {
                let clean_pn = bare_user_part(pn);
                push_unique(clean_pn.to_string());
                push_unique(format!("{}@s.whatsapp.net", clean_pn));
                if let Some(lids) = rev_map.get(clean_pn) {
                    for l in lids {
                        push_unique(l.clone());
                        push_unique(format!("{}@lid", l));
                    }
                }
            }
        }
        if domain != "lid" {
            if domain == "s.whatsapp.net" || domain == "c.us" || (domain.is_empty() && bare.chars().all(|c| c.is_ascii_digit())) {
                push_unique(format!("{}@s.whatsapp.net", bare));
            }
            if let Some(lids) = rev_map.get(bare) {
                for l in lids {
                    push_unique(l.clone());
                    push_unique(format!("{}@lid", l));
                }
            }
        }
    }
    keys
}

fn lookup_first_valid<'a>(
    keys: &[String],
    map: &'a HashMap<String, String>,
    require_push: bool,
) -> Option<&'a str> {
    for k in keys {
        if let Some(v) = map.get(k) {
            let trimmed = v.trim();
            if require_push {
                if is_valid_push_name_str(trimmed) {
                    return Some(trimmed.trim_start_matches('~').trim());
                }
            } else if name_rank(trimmed) == 3 {
                return Some(trimmed);
            }
        }
    }
    None
}

fn format_chat_title(
    chat_id: &str,
    conv_name: Option<&str>,
    contact_names: &HashMap<String, String>,
    _pushnames: &HashMap<String, String>,
    group_names: &HashMap<String, String>,
    lid_mappings: &HashMap<String, String>,
) -> String {
    // One-off callers only: this builds the reverse LID index from every mapping. Loops over
    // chats call format_chat_title_with_rev with an index built once (about 1 ms per build
    // with 4,642 mappings, which made each name backfill take 0.6 s; 2026-12-10 retest).
    if chat_id.ends_with("@g.us") {
        return format_chat_title_with_rev(chat_id, conv_name, contact_names, group_names, lid_mappings, &HashMap::new());
    }
    let rev_lids = build_reverse_lid_index(lid_mappings);
    format_chat_title_with_rev(chat_id, conv_name, contact_names, group_names, lid_mappings, &rev_lids)
}

fn format_chat_title_with_rev(
    chat_id: &str,
    conv_name: Option<&str>,
    contact_names: &HashMap<String, String>,
    group_names: &HashMap<String, String>,
    lid_mappings: &HashMap<String, String>,
    rev_lids: &HashMap<String, Vec<String>>,
) -> String {
    if chat_id.ends_with("@g.us") {
        if let Some(name) = conv_name {
            let trimmed = name.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        if let Some(gname) = group_names.get(chat_id) {
            let trimmed = gname.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        return "Group Chat".to_string();
    }

    let keys = collect_lookup_keys(chat_id, lid_mappings, rev_lids);
    if let Some(cname) = lookup_first_valid(&keys, contact_names, false) {
        return cname.to_string();
    }

    let user_part = bare_user_part(chat_id);
    if chat_id.ends_with("@lid") {
        if let Some(phone) = lid_mappings.get(user_part) {
            return format_phone_number(bare_user_part(phone));
        }
        return "WhatsApp Contact".to_string();
    }

    if !user_part.is_empty() && user_part.chars().all(|c| c.is_ascii_digit()) {
        return format_phone_number(user_part);
    }

    chat_id.to_string()
}

fn backfill_names_in_maps(
    chats_map: &mut HashMap<String, NativeChat>,
    msgs_map: &mut HashMap<String, Vec<NativeMessage>>,
    contact_names: &HashMap<String, String>,
    pushnames: &HashMap<String, String>,
    lid_mappings: &HashMap<String, String>,
    rev_lids: &HashMap<String, Vec<String>>,
    updated_chat_ids: Option<&mut Vec<String>>,
) {
    let mut dirty_cids: HashSet<String> = HashSet::new();

    for (cid, list) in msgs_map.iter_mut() {
        for msg in list.iter_mut() {
            if msg.isOutgoing || msg.mediaType == "system_notice" {
                continue;
            }
            if !msg.senderId.is_empty() && msg.senderId != "peer" {
                if msg.senderId.ends_with("@lid") {
                    let canon_s = canonicalize_chat_id(&msg.senderId, lid_mappings);
                    if canon_s != msg.senderId {
                        msg.senderId = canon_s;
                        dirty_cids.insert(cid.clone());
                    }
                }
                let resolved = resolve_sender_name_with_rev(&msg.senderId, None, contact_names, pushnames, lid_mappings, rev_lids);
                if should_upgrade_name(&msg.senderName, &resolved) {
                    msg.senderName = resolved;
                    dirty_cids.insert(cid.clone());
                }
            }
            if let Some(ref qp) = msg.quotedParticipant {
                if !qp.is_empty() && qp != "me" {
                    let canon_q = canonicalize_chat_id(qp, lid_mappings);
                    let effective_qp = if canon_q != *qp { canon_q.as_str() } else { qp.as_str() };
                    let resolved = resolve_sender_name_with_rev(effective_qp, None, contact_names, pushnames, lid_mappings, rev_lids);
                    let cur_q = msg.quotedSender.as_deref().unwrap_or("");
                    if should_upgrade_name(cur_q, &resolved) {
                        msg.quotedSender = Some(resolved);
                        dirty_cids.insert(cid.clone());
                    }
                    if canon_q != *qp {
                        msg.quotedParticipant = Some(canon_q);
                        dirty_cids.insert(cid.clone());
                    }
                }
            }
        }
    }

    for (cid, chat) in chats_map.iter_mut() {
        if !chat.isGroup {
            let new_title = format_chat_title_with_rev(cid, None, contact_names, &HashMap::new(), lid_mappings, rev_lids);
            if should_upgrade_name(&chat.title, &new_title) {
                chat.title = new_title;
                dirty_cids.insert(cid.clone());
            }
        }
        if let Some(ref mut lm) = chat.lastMessage {
            if !lm.isOutgoing && !lm.senderId.is_empty() && lm.senderId != "peer" {
                if lm.senderId.ends_with("@lid") {
                    let canon_s = canonicalize_chat_id(&lm.senderId, lid_mappings);
                    if canon_s != lm.senderId {
                        lm.senderId = canon_s;
                        dirty_cids.insert(cid.clone());
                    }
                }
                let resolved = resolve_sender_name_with_rev(&lm.senderId, None, contact_names, pushnames, lid_mappings, rev_lids);
                if should_upgrade_name(&lm.senderName, &resolved) {
                    lm.senderName = resolved;
                    dirty_cids.insert(cid.clone());
                }
            }
        }
    }

    if let Some(out) = updated_chat_ids {
        for cid in dirty_cids {
            if !out.contains(&cid) {
                out.push(cid);
            }
        }
    }
}

fn collect_lookup_keys_global(raw_id: &str) -> (String, Vec<String>) {
    let empty_lm = HashMap::new();
    let empty_rm = HashMap::new();
    let lg = LID_MAPPINGS.lock_or_recover();
    let lm = lg.as_ref().unwrap_or(&empty_lm);
    let rg = PN_TO_LIDS.lock_or_recover();
    let rm = rg.as_ref().unwrap_or(&empty_rm);
    let canon = canonicalize_chat_id(raw_id.strip_prefix("wa_").unwrap_or(raw_id).trim(), lm);
    let keys = collect_lookup_keys(raw_id, lm, rm);
    (canon, keys)
}

fn canonicalize_chat_id_global(raw_id: &str) -> String {
    let lg = LID_MAPPINGS.lock_or_recover();
    let empty = HashMap::new();
    canonicalize_chat_id(raw_id, lg.as_ref().unwrap_or(&empty))
}

fn run_global_name_backfill(updated_chat_ids: Option<&mut Vec<String>>) {
    let contact_names = CONTACT_NAMES.lock().ok().and_then(|g| g.clone()).unwrap_or_default();
    let pushnames = PUSHNAMES.lock().ok().and_then(|g| g.clone()).unwrap_or_default();
    let lid_mappings = LID_MAPPINGS.lock().ok().and_then(|g| g.clone()).unwrap_or_default();
    let rev_lids = PN_TO_LIDS.lock().ok().and_then(|g| g.clone()).unwrap_or_else(|| build_reverse_lid_index(&lid_mappings));

    let mut chats_guard = CHATS.lock_or_recover();
    let mut empty_chats = HashMap::new();
    let chats_map = chats_guard.as_mut().unwrap_or(&mut empty_chats);
    let mut msgs_guard = MESSAGES.lock_or_recover();
    let mut empty_msgs = HashMap::new();
    let msgs_map = msgs_guard.as_mut().unwrap_or(&mut empty_msgs);

    backfill_names_in_maps(chats_map, msgs_map, &contact_names, &pushnames, &lid_mappings, &rev_lids, updated_chat_ids);
}

// Name backfills asked for by events. A backfill walks every chat and message while holding
// CHATS and MESSAGES (0.06 to 0.2 s for a large account, `name_backfill_cost_probe`; 0.6 to 0.8 s
// before the chat titles shared one reverse LID index), and sign-in brings hundreds of contact,
// push name, presence and group events. Running one per event kept both locks taken for minutes
// in the 2026-12-10 retest, which stalled the sync bar, the sync screen and picture lookups. So
// events only ask for one, and a single worker runs it after a short settle time, at most about
// once a second; every request made before a run starts is covered by that run.
static NAME_BACKFILL: CoalescedJob = CoalescedJob::new(
    "wa-name-backfill",
    std::time::Duration::from_millis(250),
    std::time::Duration::from_secs(1),
    run_name_backfill_and_notify,
);

/// Asks for a name backfill. Returns at once; the chats whose names change are announced with
/// `historyChunk` and `chatsChanged` events when the backfill has run.
fn request_name_backfill() {
    NAME_BACKFILL.request();
}

/// A job that many callers can ask for and that one worker thread runs: after a request it waits
/// `settle` so a burst of requests is covered by one run, and it starts runs at most once per
/// `min_gap`. A request made while a run is going gets one more run after it.
struct CoalescedJob {
    name: &'static str,
    settle: std::time::Duration,
    min_gap: std::time::Duration,
    work: fn(),
    pending: std::sync::atomic::AtomicBool,
    worker: std::sync::OnceLock<Option<std::thread::Thread>>,
}

impl CoalescedJob {
    const fn new(name: &'static str, settle: std::time::Duration, min_gap: std::time::Duration, work: fn()) -> Self {
        Self {
            name,
            settle,
            min_gap,
            work,
            pending: std::sync::atomic::AtomicBool::new(false),
            worker: std::sync::OnceLock::new(),
        }
    }

    fn request(&'static self) {
        self.pending.store(true, std::sync::atomic::Ordering::SeqCst);
        let worker = self.worker.get_or_init(|| {
            match std::thread::Builder::new().name(self.name.to_string()).spawn(move || self.run_worker()) {
                Ok(handle) => Some(handle.thread().clone()),
                Err(_) => {
                    bridge_log(BRIDGE_LOG_WARNING, "Couldn't start a bridge worker thread; its job runs on the caller's thread.");
                    None
                }
            }
        });
        match worker {
            Some(thread) => thread.unpark(),
            None => {
                if self.pending.swap(false, std::sync::atomic::Ordering::SeqCst) {
                    (self.work)();
                }
            }
        }
    }

    fn run_worker(&'static self) {
        loop {
            if !self.pending.load(std::sync::atomic::Ordering::SeqCst) {
                std::thread::park();
                continue;
            }
            // Let the rest of a burst arrive, so one run covers it.
            std::thread::sleep(self.settle);
            let started = std::time::Instant::now();
            self.pending.store(false, std::sync::atomic::Ordering::SeqCst);
            if std::panic::catch_unwind(self.work).is_err() {
                bridge_log(BRIDGE_LOG_ERROR, "A bridge worker job failed; it runs again on the next request.");
            }
            if let Some(rest) = self.min_gap.checked_sub(started.elapsed() + self.settle) {
                std::thread::sleep(rest);
            }
        }
    }
}
fn run_name_backfill_and_notify() {
    let mut updated = Vec::new();
    run_global_name_backfill(Some(&mut updated));
    save_global_cache_to_disk_throttled(false);
    for cid in &updated {
        notify_history_chunk(cid);
    }
    if !updated.is_empty() {
        schedule_chats_updated();
    }
}

fn enrich_native_messages_from_globals(msgs: &mut [NativeMessage]) {
    if msgs.is_empty() {
        return;
    }

    let mut unique_ids: Vec<String> = Vec::new();
    for m in msgs.iter() {
        if !m.isOutgoing && !m.senderId.is_empty() && m.senderId != "peer" && name_rank(&m.senderName) < 3 {
            if !unique_ids.contains(&m.senderId) {
                unique_ids.push(m.senderId.clone());
            }
        }
        if let Some(ref qp) = m.quotedParticipant {
            if !qp.is_empty() && qp != "me" && m.quotedSender.as_deref().map(name_rank).unwrap_or(0) < 3 {
                if !unique_ids.contains(qp) {
                    unique_ids.push(qp.clone());
                }
            }
        }
    }
    if unique_ids.is_empty() {
        return;
    }

    // Borrow LID/PN maps briefly to build per-ID lookup keys and canonical @s.whatsapp.net IDs without cloning giant maps
    let mut canon_by_id: HashMap<String, String> = HashMap::with_capacity(unique_ids.len());
    let mut keys_by_id: HashMap<String, Vec<String>> = HashMap::with_capacity(unique_ids.len());
    {
        let empty_lm = HashMap::new();
        let empty_rm = HashMap::new();
        let lg = LID_MAPPINGS.lock_or_recover();
        let lm = lg.as_ref().unwrap_or(&empty_lm);
        let rg = PN_TO_LIDS.lock_or_recover();
        let rm = rg.as_ref().unwrap_or(&empty_rm);
        for id in &unique_ids {
            if id.ends_with("@lid") {
                let canon_s = canonicalize_chat_id(id, lm);
                if canon_s != *id {
                    canon_by_id.insert(id.clone(), canon_s);
                }
            }
            keys_by_id.insert(id.clone(), collect_lookup_keys(id, lm, rm));
        }
    }

    // One name map at a time (see the lock order note at the statics). Holding CONTACT_NAMES
    // while taking PUSHNAMES was the reverse of the cache save's order and deadlocked the
    // bridge in the 2026-12-10 sign-in retest.
    let mut contact_by_id: HashMap<String, String> = HashMap::new();
    {
        let cn_guard = CONTACT_NAMES.lock_or_recover();
        if let Some(cn_map) = cn_guard.as_ref() {
            for id in &unique_ids {
                if let Some(c) = lookup_first_valid(&keys_by_id[id], cn_map, false) {
                    contact_by_id.insert(id.clone(), c.to_string());
                }
            }
        }
    }
    let mut push_by_id: HashMap<String, String> = HashMap::new();
    {
        let pn_guard = PUSHNAMES.lock_or_recover();
        if let Some(pn_map) = pn_guard.as_ref() {
            for id in &unique_ids {
                if contact_by_id.contains_key(id) {
                    continue;
                }
                if let Some(p) = lookup_first_valid(&keys_by_id[id], pn_map, true) {
                    push_by_id.insert(id.clone(), p.to_string());
                }
            }
        }
    }

    let mut resolved_by_id: HashMap<String, String> = HashMap::with_capacity(unique_ids.len());
    for id in &unique_ids {
        let effective = canon_by_id.get(id).map(|s| s.as_str()).unwrap_or(id.as_str());
        let resolved = if let Some(c) = contact_by_id.remove(id) {
            c
        } else if let Some(p) = push_by_id.remove(id) {
            format!("~{}", p)
        } else {
            let bare = bare_user_part(effective);
            if !effective.ends_with("@lid") && bare.len() >= 5 && bare.chars().all(|ch| ch.is_ascii_digit()) {
                format!("+{}", bare)
            } else {
                String::new()
            }
        };
        if !resolved.is_empty() {
            resolved_by_id.insert(id.clone(), resolved);
        }
    }

    for m in msgs.iter_mut() {
        if !m.isOutgoing && !m.senderId.is_empty() && m.senderId != "peer" {
            let orig_id = m.senderId.clone();
            if let Some(canon_s) = canon_by_id.get(&orig_id) {
                m.senderId = canon_s.clone();
            }
            if let Some(cand) = resolved_by_id.get(&orig_id) {
                if should_upgrade_name(&m.senderName, cand) {
                    m.senderName = cand.clone();
                }
            }
        }
        if let Some(ref qp) = m.quotedParticipant {
            if let Some(cand) = resolved_by_id.get(qp) {
                let cur_q = m.quotedSender.as_deref().unwrap_or("");
                if should_upgrade_name(cur_q, cand) {
                    m.quotedSender = Some(cand.clone());
                }
            }
        }
    }
}

fn resolve_sender_name_with_rev(
    sender_id: &str,
    push_name: Option<&str>,
    contact_names: &HashMap<String, String>,
    pushnames: &HashMap<String, String>,
    lid_mappings: &HashMap<String, String>,
    rev_lids: &HashMap<String, Vec<String>>,
) -> String {
    let keys = collect_lookup_keys(sender_id, lid_mappings, rev_lids);

    if let Some(cname) = lookup_first_valid(&keys, contact_names, false) {
        return cname.to_string();
    }

    if let Some(inline_pn) = push_name.map(|s| s.trim().trim_start_matches('~').trim()).filter(|s| is_valid_push_name_str(s)) {
        return format!("~{}", inline_pn);
    }

    if let Some(pname) = lookup_first_valid(&keys, pushnames, true) {
        return format!("~{}", pname);
    }

    let user_part = bare_user_part(sender_id);
    if sender_id.ends_with("@lid") {
        if let Some(phone) = lid_mappings.get(user_part) {
            return format!("+{}", bare_user_part(phone));
        }
        return "WhatsApp Contact".to_string();
    }

    if !user_part.is_empty() && !sender_id.ends_with("@g.us") && user_part.chars().all(|c| c.is_ascii_digit()) {
        return format!("+{}", user_part);
    }

    "WhatsApp Contact".to_string()
}

fn resolve_sender_name(
    sender_id: &str,
    push_name: Option<&str>,
    contact_names: &HashMap<String, String>,
    pushnames: &HashMap<String, String>,
    lid_mappings: &HashMap<String, String>,
) -> String {
    // Reads PN_TO_LIDS in place: copying it took about 0.8 ms per call with 4,642 mappings, and
    // the history handler called this for every message while holding CHATS and MESSAGES, which
    // kept both taken for over 30 s at sign-in (2026-12-10 fifth retest). Callers may hold CHATS,
    // MESSAGES or LID_MAPPINGS (earlier in the lock order) but not PN_TO_LIDS or a name map.
    // Loops should call `resolve_sender_name_with_rev` with an index they already have.
    let guard = PN_TO_LIDS.lock_or_recover();
    match guard.as_ref() {
        Some(rev_lids) => resolve_sender_name_with_rev(sender_id, push_name, contact_names, pushnames, lid_mappings, rev_lids),
        None => {
            drop(guard);
            let rev_lids = build_reverse_lid_index(lid_mappings);
            resolve_sender_name_with_rev(sender_id, push_name, contact_names, pushnames, lid_mappings, &rev_lids)
        }
    }
}

fn expand_pushnames_with_rev(
    _pn_map: &mut HashMap<String, String>,
    _lid_mappings: &HashMap<String, String>,
    _rev_lids: &HashMap<String, Vec<String>>,
) {
    // Dynamic alias resolution via collect_lookup_keys handles LID <-> PN lookups without bloating map keys.
}

fn process_single_conversation(
    conv: &wa::Conversation,
    chats_map: &mut HashMap<String, NativeChat>,
    msgs_map: &mut HashMap<String, Vec<NativeMessage>>,
    contact_names: &HashMap<String, String>,
    pushnames: &HashMap<String, String>,
    group_names: &HashMap<String, String>,
    lid_mappings: &HashMap<String, String>,
    rev_lids: &HashMap<String, Vec<String>>,
) -> Option<(String, usize)> {
    let raw_chat_id = conv.id.clone();
    if raw_chat_id == "status@broadcast" || raw_chat_id.is_empty() {
        return None;
    }

    // Harvest LID mappings directly from conversation BEFORE canonicalizing raw_chat_id
    let pn_candidate = conv.pn_jid.as_ref().or_else(|| {
        if raw_chat_id.ends_with("@s.whatsapp.net") {
            Some(&raw_chat_id)
        } else {
            None
        }
    });
    let lid_candidate = conv.lid_jid.as_ref().or_else(|| {
        if raw_chat_id.ends_with("@lid") {
            Some(&raw_chat_id)
        } else {
            None
        }
    });
    let mut harvested_pn_user: Option<String> = None;
    if let (Some(pn), Some(lid)) = (pn_candidate, lid_candidate) {
        let pn_user = bare_user_part(pn);
        let lid_user = bare_user_part(lid);
        if !pn_user.is_empty() && !lid_user.is_empty() && pn_user.chars().all(|c| c.is_ascii_digit()) {
            harvested_pn_user = Some(pn_user.to_string());
            record_lid_pn_global(lid_user, pn_user);
        }
    }

    // Canonicalize LID chat IDs to phone number JID using either harvested PN or existing mappings
    let chat_id = if raw_chat_id.ends_with("@lid") {
        if let Some(ref pn_u) = harvested_pn_user {
            format!("{}@s.whatsapp.net", pn_u)
        } else {
            canonicalize_chat_id(&raw_chat_id, lid_mappings)
        }
    } else {
        canonicalize_chat_id(&raw_chat_id, lid_mappings)
    };

    let is_group = chat_id.ends_with("@g.us");

    let conv_name = conv.name.as_deref()
        .or(conv.display_name.as_deref())
        .or(conv.username.as_deref());

    if !is_group {
        if let Some(cn) = conv_name.map(|s| s.trim()).filter(|s| !s.is_empty()) {
            if let Ok(mut pn_guard) = PUSHNAMES.lock() {
                let pn_map = pn_guard.get_or_insert_with(HashMap::new);
                insert_pushname_expanded_with_rev(pn_map, &chat_id, cn, lid_mappings, Some(rev_lids));
                insert_pushname_expanded_with_rev(pn_map, &raw_chat_id, cn, lid_mappings, Some(rev_lids));
            }
        }
    }

    let title = format_chat_title_with_rev(&chat_id, conv_name, contact_names, group_names, lid_mappings, rev_lids);

    let mut chat_msgs = Vec::new();
    let mut latest_ts: i64 = 0;
    // Standard copies whose HD copy came in this batch (part 2e).
    let mut hd_parents: Vec<String> = Vec::new();

    for hmsg in &conv.messages {
        if let Some(wmsg) = hmsg.message.as_option() {
            let msg_id = wmsg.key.id.as_deref().unwrap_or("").to_string();
            let from_me = wmsg.key.from_me.unwrap_or(false);
            let ts = wmsg.message_timestamp.unwrap_or(0) as i64;

            if wmsg.message_stub_type.is_some() {
                let is_revoke = wmsg.message_stub_type.as_ref().map(|st| {
                    let s = format!("{:?}", st);
                    s.to_uppercase().contains("REVOKE")
                }).unwrap_or(false);

                if is_revoke && !msg_id.is_empty() {
                    chat_msgs.push(NativeMessage {
                        id: msg_id,
                        chatId: chat_id.clone(),
                        senderId: if from_me { "me".to_string() } else { "peer".to_string() },
                        senderName: if from_me { "You".to_string() } else { "Contact".to_string() },
                        isOutgoing: from_me,
                        text: if from_me { "You deleted this message".to_string() } else { "This message was deleted".to_string() },
                        mediaType: "revoked".to_string(),
                        quotedText: None,
                        quotedSender: None,
                        quotedParticipant: None,
                        reactions: Vec::new(),
                        reactionDetails: None,
                        timestamp: ts,
                        status: if from_me { 3 } else { 0 },
                        mediaUrl: None,
                        fileName: None,
                        fileSize: None,
                        mimeType: None,
                        thumbnailBase64: None,
                        caption: None,
                        durationSeconds: None,
                        isEdited: false,
                        isRevoked: true,
                        isHd: false,
                    });
                    continue;
                }

                let is_e2ee = wmsg.message_stub_type.as_ref().map(|st| {
                    let s = format!("{:?}", st);
                    s.contains("E2EE") || s.contains("CIPHERTEXT")
                }).unwrap_or(false);

                if is_e2ee && !msg_id.is_empty() {
                    chat_msgs.push(NativeMessage {
                        id: msg_id,
                        chatId: chat_id.clone(),
                        senderId: "system".to_string(),
                        senderName: "WhatsApp".to_string(),
                        isOutgoing: false,
                        text: "Messages and calls are end-to-end encrypted. No one outside of this chat, not even WhatsApp, can read or listen to them.".to_string(),
                        mediaType: "system_notice".to_string(),
                        quotedText: None,
                        quotedSender: None,
                        quotedParticipant: None,
                        reactions: Vec::new(),
                        reactionDetails: None,
                        timestamp: ts,
                        status: 0,
                        mediaUrl: None,
                        fileName: None,
                        fileSize: None,
                        mimeType: None,
                        thumbnailBase64: None,
                        caption: None,
                        durationSeconds: None,
                        isEdited: false,
                        isRevoked: false,
                        isHd: false,
                    });
                }
                continue;
            }
            let raw_sender_id = if from_me {
                "me".to_string()
            } else {
                wmsg.participant.as_deref()
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
                    .or_else(|| wmsg.key.participant.as_deref().map(|s| s.trim()).filter(|s| !s.is_empty()))
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| if is_group { "peer".to_string() } else { chat_id.clone() })
            };
            let sender_id = if from_me {
                "me".to_string()
            } else {
                canonicalize_chat_id(&raw_sender_id, lid_mappings)
            };

            let effective_push = wmsg.push_name.as_deref()
                .map(|s| s.trim())
                .filter(|s| is_valid_push_name_str(s))
                .or_else(|| {
                    wmsg.verified_biz_name.as_deref()
                        .map(|s| s.trim())
                        .filter(|s| is_valid_push_name_str(s))
                });

            if !from_me {
                if let Some(pn) = effective_push {
                    if let Ok(mut pn_guard) = PUSHNAMES.lock() {
                        let pn_map = pn_guard.get_or_insert_with(HashMap::new);
                        insert_pushname_expanded_with_rev(pn_map, &sender_id, pn, lid_mappings, Some(rev_lids));
                        insert_pushname_expanded_with_rev(pn_map, &raw_sender_id, pn, lid_mappings, Some(rev_lids));
                        if !is_group {
                            insert_pushname_expanded_with_rev(pn_map, &chat_id, pn, lid_mappings, Some(rev_lids));
                            insert_pushname_expanded_with_rev(pn_map, &raw_chat_id, pn, lid_mappings, Some(rev_lids));
                        }
                    }
                }
            }

            let sender_name = if from_me {
                "You".to_string()
            } else {
                resolve_sender_name_with_rev(&sender_id, effective_push, contact_names, pushnames, lid_mappings, rev_lids)
            };

            let extracted = if let Some(m) = wmsg.message.as_option() {
                extract_full_media_info(m)
            } else {
                ExtractedMediaInfo {
                    media_type: "text",
                    text: "".to_string(),
                    file_name: None,
                    file_size: None,
                    mime_type: None,
                    thumbnail_base64: None,
                    caption: None,
                    duration_seconds: None,
                    download_params: None,
                }
            };

            // Part 2e: the HD copy of a photo or video marks the standard copy HD instead of
            // showing as a message of its own (hd_media).
            if let Some(hd) = wmsg.message.as_option().and_then(hd_media::hd_copy) {
                let hd_extracted = extract_full_media_info(hd.media);
                if hd_extracted.media_type == hd.media_type {
                    if let Some(dp) = hd_extracted.download_params {
                        let participant = (is_group && !from_me && raw_sender_id != "peer").then_some(raw_sender_id.as_str());
                        let dp = dp.with_origin(&raw_chat_id, from_me, participant);
                        hd_media::register(&hd.parent_id, hd_media::HdInfo { file_size: hd_extracted.file_size });
                        MEDIA_PARAMS.lock_or_recover().get_or_insert_with(HashMap::new).insert(hd.parent_id.clone(), dp);
                        hd_parents.push(hd.parent_id);
                    }
                }
                continue;
            }

            // Skip empty protocol/stub messages (e.g. E2EE notices, ciphertext stubs)
            if extracted.media_type == "text" && extracted.text.trim().is_empty() {
                continue;
            }

            if let Some(line) = downloads::note_media(extracted.media_type, extracted.download_params.is_some(), extracted.thumbnail_base64.is_some()) {
                bridge_log(BRIDGE_LOG_INFO, &format!("History sync: {line}"));
            }
            // A standard copy whose HD copy is already known keeps the HD file's parameters.
            if let Some(dp) = extracted.download_params.filter(|_| hd_media::lookup(&msg_id).is_none()) {
                // The chat and sender as WhatsApp knows them, for a re-upload request.
                let participant = (is_group && !from_me && raw_sender_id != "peer").then_some(raw_sender_id.as_str());
                let dp = dp.with_origin(&raw_chat_id, from_me, participant);
                let mut mp_guard = MEDIA_PARAMS.lock_or_recover();
                let mp = mp_guard.get_or_insert_with(HashMap::new);
                mp.insert(msg_id.clone(), dp);
            }

            let ts = wmsg.message_timestamp.unwrap_or(0) as i64;
            if ts > latest_ts {
                latest_ts = ts;
            }

            // Extract quotes/replies
            let (quoted_text, quoted_sender, quoted_participant) = if let Some(m) = wmsg.message.as_option() {
                if let Some(ci) = get_context_info(m) {
                    let qtext = if let Some(qm) = ci.quoted_message.as_option() {
                        let (_, t) = extract_message_info(qm);
                        if !t.is_empty() { Some(t) } else { None }
                    } else {
                        None
                    };
                    let qparticipant = ci.participant.as_deref().map(|p| {
                        canonicalize_chat_id(p, lid_mappings)
                    });
                    let qsender = qparticipant.as_deref().map(|p| {
                        resolve_sender_name_with_rev(p, None, contact_names, pushnames, lid_mappings, rev_lids)
                    });
                    (qtext, qsender, qparticipant)
                } else {
                    (None, None, None)
                }
            } else {
                (None, None, None)
            };

            // Extract reactions
            let reaction_details: Vec<NativeReaction> = wmsg.reactions.iter()
                .filter_map(|r| {
                    let emoji = r.text.as_deref().unwrap_or("").trim().to_string();
                    if emoji.is_empty() {
                        return None;
                    }
                    let r_key = r.key.as_option();
                    let r_from_me = r_key.and_then(|k| k.from_me).unwrap_or(false);
                    let r_sender = if r_from_me {
                        "me".to_string()
                    } else {
                        r_key.and_then(|k| k.participant.as_deref())
                            .or_else(|| r_key.and_then(|k| k.remote_jid.as_deref()))
                            .unwrap_or("unknown")
                            .to_string()
                    };
                    let r_name = if r_from_me {
                        Some("You".to_string())
                    } else {
                        Some(resolve_sender_name_with_rev(&r_sender, None, contact_names, pushnames, lid_mappings, rev_lids))
                    };
                    Some(NativeReaction {
                        emoji,
                        senderId: r_sender,
                        senderName: r_name,
                        isFromMe: r_from_me,
                    })
                })
                .collect();

            let mut distinct_reactions = Vec::new();
            for r in &reaction_details {
                if !distinct_reactions.contains(&r.emoji) {
                    distinct_reactions.push(r.emoji.clone());
                }
            }

            let (edit_target_id, revoke_target_id) = if let Some(m) = wmsg.message.as_option() {
                if let Some(pm) = m.protocol_message.as_option() {
                    let target = pm.key.as_option().and_then(|k| k.id.as_deref()).map(|s| s.to_string());
                    if pm.r#type == Some(wa::message::protocol_message::Type::Revoke) {
                        (None, target)
                    } else if pm.r#type == Some(wa::message::protocol_message::Type::MessageEdit) || pm.edited_message.is_set() {
                        (target, None)
                    } else {
                        (None, None)
                    }
                } else {
                    (None, None)
                }
            } else {
                (None, None)
            };
            let is_edit = edit_target_id.is_some();
            let is_revoke = revoke_target_id.is_some();
            let effective_msg_id = if let Some(ref tid) = edit_target_id {
                tid.clone()
            } else if let Some(ref tid) = revoke_target_id {
                tid.clone()
            } else {
                msg_id
            };

            let (eff_text, eff_media_type) = if is_revoke {
                (if from_me { "You deleted this message".to_string() } else { "This message was deleted".to_string() }, "revoked".to_string())
            } else {
                (extracted.text, extracted.media_type.to_string())
            };

            if !effective_msg_id.is_empty() {
                chat_msgs.push(NativeMessage {
                    id: effective_msg_id,
                    chatId: chat_id.clone(),
                    senderId: sender_id,
                    senderName: sender_name,
                    isOutgoing: from_me,
                    text: eff_text,
                    mediaType: eff_media_type,
                    quotedText: quoted_text,
                    quotedSender: quoted_sender,
                    quotedParticipant: quoted_participant,
                    reactions: distinct_reactions,
                    reactionDetails: if reaction_details.is_empty() { None } else { Some(reaction_details) },
                    timestamp: ts,
                    status: if from_me { 3 } else { 0 },
                    mediaUrl: None,
                    fileName: extracted.file_name,
                    fileSize: extracted.file_size,
                    mimeType: extracted.mime_type,
                    thumbnailBase64: extracted.thumbnail_base64,
                    caption: extracted.caption,
                    durationSeconds: extracted.duration_seconds,
                    isEdited: is_edit,
                    isRevoked: is_revoke,
                    isHd: false,
                });
            }
        }
    }

    let mut touched_count: usize = 0;
    let existing_msgs = msgs_map.entry(chat_id.clone()).or_default();
    // Index the chat's messages by ID once, instead of a linear search per history message.
    let mut index_by_id: HashMap<String, usize> = existing_msgs.iter().enumerate().map(|(i, m)| (m.id.clone(), i)).collect();
    for mut m in chat_msgs {
        // The phone's copy of the chat from before the user deleted this one for themselves.
        if deleted_for_me::contains(&m.id) {
            continue;
        }
        hd_media::apply(&mut m);
        if let Some(pos) = index_by_id.get(&m.id).copied() {
            if m.isHd && hd_media::apply(&mut existing_msgs[pos]) {
                touched_count += 1;
            }
            if m.isRevoked {
                existing_msgs[pos].text = m.text;
                existing_msgs[pos].mediaType = "revoked".to_string();
                existing_msgs[pos].isRevoked = true;
                existing_msgs[pos].isEdited = false;
                existing_msgs[pos].isHd = false;
                existing_msgs[pos].caption = None;
                existing_msgs[pos].fileName = None;
                existing_msgs[pos].fileSize = None;
                existing_msgs[pos].mimeType = None;
                existing_msgs[pos].thumbnailBase64 = None;
                existing_msgs[pos].mediaUrl = None;
                existing_msgs[pos].durationSeconds = None;
                existing_msgs[pos].quotedText = None;
                existing_msgs[pos].quotedSender = None;
                existing_msgs[pos].quotedParticipant = None;
                existing_msgs[pos].reactions.clear();
                existing_msgs[pos].reactionDetails = None;
                touched_count += 1;
            } else if m.isEdited {
                existing_msgs[pos].text = m.text;
                existing_msgs[pos].mediaType = m.mediaType;
                existing_msgs[pos].caption = m.caption;
                existing_msgs[pos].isEdited = true;
                if m.thumbnailBase64.is_some() {
                    existing_msgs[pos].thumbnailBase64 = m.thumbnailBase64;
                    existing_msgs[pos].fileName = m.fileName;
                    existing_msgs[pos].fileSize = m.fileSize;
                    existing_msgs[pos].mimeType = m.mimeType;
                    existing_msgs[pos].durationSeconds = m.durationSeconds;
                }
                touched_count += 1;
            } else if existing_msgs[pos].mediaType == "text" && m.mediaType != "text" {
                existing_msgs[pos] = m;
                touched_count += 1;
            } else {
                if m.thumbnailBase64.is_some() && existing_msgs[pos].thumbnailBase64.is_none() {
                    existing_msgs[pos].thumbnailBase64 = m.thumbnailBase64;
                    existing_msgs[pos].mediaType = m.mediaType;
                    existing_msgs[pos].fileName = m.fileName;
                    existing_msgs[pos].fileSize = m.fileSize;
                    existing_msgs[pos].mimeType = m.mimeType;
                    existing_msgs[pos].caption = m.caption;
                    existing_msgs[pos].durationSeconds = m.durationSeconds;
                    touched_count += 1;
                }
                if !m.isOutgoing
                    && is_valid_push_name_str(&m.senderName)
                    && (existing_msgs[pos].senderName.eq_ignore_ascii_case("WhatsApp Contact")
                        || existing_msgs[pos].senderName.starts_with('+')
                        || existing_msgs[pos].senderName.is_empty())
                {
                    existing_msgs[pos].senderName = m.senderName.clone();
                    touched_count += 1;
                }
                if !m.reactions.is_empty() || m.reactionDetails.as_ref().map_or(false, |d| !d.is_empty()) {
                    existing_msgs[pos].reactions = m.reactions;
                    existing_msgs[pos].reactionDetails = m.reactionDetails;
                    touched_count += 1;
                }
            }
        } else {
            index_by_id.insert(m.id.clone(), existing_msgs.len());
            existing_msgs.push(m);
            touched_count += 1;
        }
    }
    // An HD copy in this batch whose standard copy came in an earlier one (part 2e).
    for parent_id in &hd_parents {
        if let Some(pos) = index_by_id.get(parent_id).copied() {
            if hd_media::apply(&mut existing_msgs[pos]) {
                touched_count += 1;
            }
        }
    }
    existing_msgs.sort_by_key(|m| m.timestamp);

    // The chat's time is its preview's (REL-TIME-01). The conversation's own timestamp moves with
    // activity that isn't a message the preview shows, so it dates only a chat with nothing to
    // show. Taking the later of the two dated a chat 22:24, when the app reconnected, beside a
    // 15:44 preview, and its 16:10 to 20:53 messages that arrived next never became the preview
    // (2d retest 4).
    let last_msg = preview_candidate(existing_msgs);
    let conv_ts = conv.conversation_timestamp
        .or(conv.last_msg_timestamp)
        .unwrap_or(0) as i64;
    let final_ts = last_msg.as_ref().map_or(conv_ts, |m| m.timestamp);

    let unread_count = conv.unread_count.unwrap_or(0) as i32;

    let entry = chats_map.entry(chat_id.clone()).or_insert_with(|| NativeChat {
        id: chat_id.clone(),
        platformId: "WhatsApp".to_string(),
        title: title.clone(),
        isGroup: is_group,
        unreadCount: unread_count,
        lastMessageTimestamp: final_ts,
        lastMessage: last_msg.clone(),
        pictureUrl: None,
    });

    if !is_group || (entry.title == "Group Chat" && title != "Group Chat") {
        entry.title = title;
    }
    entry.unreadCount = unread_count;
    match last_msg {
        Some(m) => {
            offer_preview(entry, m);
        }
        None if entry.lastMessage.is_none() && final_ts > entry.lastMessageTimestamp => entry.lastMessageTimestamp = final_ts,
        None => {}
    }

    Some((chat_id, touched_count))
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_create_client() -> *mut c_void {
    ffi_guard("wa_create_client", std::ptr::null_mut(), || {
    start_lock_watchdog();
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => Arc::new(rt),
        Err(_) => return std::ptr::null_mut(),
    };

    if let Ok(mut rt_guard) = BRIDGE_RUNTIME.lock() {
        *rt_guard = Some(rt.clone());
    }
    let state = Box::new(WhatsAppBridgeState {
        runtime: rt,
        client: Arc::new(Mutex::new(None)),
        runner: Mutex::new(None),
    });

    Box::into_raw(state) as *mut c_void
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_is_authenticated(db_path: *const c_char) -> c_int {
    ffi_guard("wa_is_authenticated", 0, || {
    let db_path_str = if db_path.is_null() {
        "whatsapp_session.db".to_string()
    } else {
        unsafe { CStr::from_ptr(db_path) }
            .to_string_lossy()
            .to_string()
    };

    let path = std::path::Path::new(&db_path_str);
    if !path.exists() {
        return 0;
    }

    unsafe {
        let c_path = match CString::new(db_path_str) {
            Ok(p) => p,
            Err(_) => return 0,
        };
        let mut db: *mut libsqlite3_sys::sqlite3 = std::ptr::null_mut();
        let flags = libsqlite3_sys::SQLITE_OPEN_READONLY | libsqlite3_sys::SQLITE_OPEN_URI;
        if libsqlite3_sys::sqlite3_open_v2(c_path.as_ptr(), &mut db, flags, std::ptr::null()) != libsqlite3_sys::SQLITE_OK {
            if !db.is_null() {
                libsqlite3_sys::sqlite3_close(db);
            }
            return 0;
        }

        let query = match CString::new("SELECT count(*) FROM device WHERE pn IS NOT NULL AND length(pn) > 0;") {
            Ok(q) => q,
            Err(_) => {
                libsqlite3_sys::sqlite3_close(db);
                return 0;
            }
        };
        let mut stmt: *mut libsqlite3_sys::sqlite3_stmt = std::ptr::null_mut();
        let mut is_auth = 0;
        if libsqlite3_sys::sqlite3_prepare_v2(db, query.as_ptr(), -1, &mut stmt, std::ptr::null_mut()) == libsqlite3_sys::SQLITE_OK {
            if libsqlite3_sys::sqlite3_step(stmt) == libsqlite3_sys::SQLITE_ROW {
                let count = libsqlite3_sys::sqlite3_column_int(stmt, 0);
                if count > 0 {
                    is_auth = 1;
                }
            }
            libsqlite3_sys::sqlite3_finalize(stmt);
        }
        libsqlite3_sys::sqlite3_close(db);
        is_auth
    }
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_clear_session(db_path: *const c_char) -> c_int {
    ffi_guard("wa_clear_session", -1, || {
    CONNECTION_EPOCH.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    NEEDS_SAVE_DISK.store(false, std::sync::atomic::Ordering::SeqCst);
    for _ in 0..30 {
        if !IS_SAVING_DISK.load(std::sync::atomic::Ordering::SeqCst) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }

    if let Ok(mut g) = CHATS.lock() { *g = Some(HashMap::new()); }
    if let Ok(mut g) = MESSAGES.lock() { *g = Some(HashMap::new()); }
    if let Ok(mut g) = PUSHNAMES.lock() { *g = Some(HashMap::new()); }
    if let Ok(mut g) = GROUP_NAMES.lock() { *g = Some(HashMap::new()); }
    if let Ok(mut g) = LID_MAPPINGS.lock() { *g = Some(HashMap::new()); }
    if let Ok(mut g) = PN_TO_LIDS.lock() { *g = Some(HashMap::new()); }
    if let Ok(mut g) = CONTACT_NAMES.lock() { *g = Some(HashMap::new()); }
    if let Ok(mut g) = MEDIA_PARAMS.lock() { *g = Some(HashMap::new()); }
    if let Ok(mut g) = PENDING_RECEIPTS.lock() { *g = Some(HashMap::new()); }
    if let Ok(mut g) = FAILED_PICTURES.lock() { *g = Some(HashMap::new()); }
    PENDING_SENDS.lock_or_recover().clear();
    deleted_for_me::clear();
    // Uploads stop and kept encrypted files go; the folder itself is deleted below.
    uploads::stop_all();
    downloads::stop_all();
    reset_chat_delta();

    PIC_RATE_LIMIT_UNTIL.store(0, std::sync::atomic::Ordering::Relaxed);
    AWAITING_FIRST_HISTORY.store(false, std::sync::atomic::Ordering::SeqCst);
    AWAITING_RECENT_HISTORY.store(false, std::sync::atomic::Ordering::SeqCst);
    INITIAL_SYNC_DONE.store(false, std::sync::atomic::Ordering::SeqCst);
    INITIAL_RECENT_SEEN.store(false, std::sync::atomic::Ordering::SeqCst);
    LAST_HISTORY_EVENT_MS.store(0, std::sync::atomic::Ordering::SeqCst);
    SYNC_LAST_EMITTED.store(-1, std::sync::atomic::Ordering::SeqCst);
    OFFLINE_BRIDGE_PROCESSED.store(0, std::sync::atomic::Ordering::SeqCst);
    ACTIVE_HISTORY_HANDLERS.store(0, std::sync::atomic::Ordering::SeqCst);
    ACTIVE_MESSAGE_HANDLERS.store(0, std::sync::atomic::Ordering::SeqCst);
    LAST_HISTORY_PROGRESS.store(0, std::sync::atomic::Ordering::SeqCst);
    HAS_HISTORY_WORK.store(false, std::sync::atomic::Ordering::SeqCst);
    HAD_OFFLINE_BACKLOG.store(false, std::sync::atomic::Ordering::SeqCst);
    OFFLINE_IB_COMPLETED.store(false, std::sync::atomic::Ordering::SeqCst);
    SYNC_PAUSED_UI.store(false, std::sync::atomic::Ordering::SeqCst);
    SYNC_MONITOR_RUNNING.store(false, std::sync::atomic::Ordering::SeqCst);
    INITIAL_GROUP_SYNC_ACTIVE.store(false, std::sync::atomic::Ordering::SeqCst);
    CHATS_DIRTY.store(false, std::sync::atomic::Ordering::SeqCst);
    CHATS_FLUSH_ACTIVE.store(false, std::sync::atomic::Ordering::SeqCst);

    let db_path_str = if db_path.is_null() {
        "whatsapp_session.db".to_string()
    } else {
        unsafe { CStr::from_ptr(db_path) }
            .to_string_lossy()
            .to_string()
    };

    let files = [
        format!("{}", db_path_str),
        format!("{}-wal", db_path_str),
        format!("{}-shm", db_path_str),
        format!("{}.cache.json", db_path_str),
        format!("{}.cache.json.tmp", db_path_str),
    ];

    for f in &files {
        let p = std::path::Path::new(f);
        if p.exists() {
            for _ in 0..30 {
                if std::fs::remove_file(p).is_ok() {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
        }
    }
    // Encrypted upload staging files (see upload_staging_dir); SEC-DATA-14.
    let _ = std::fs::remove_dir_all(format!("{}.upload", db_path_str));
    0
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_load_cache(db_path: *const c_char) -> c_int {
    ffi_guard("wa_load_cache", -1, || {
    let db_path_str = if db_path.is_null() {
        "whatsapp_session.db".to_string()
    } else {
        unsafe { CStr::from_ptr(db_path) }
            .to_string_lossy()
            .to_string()
    };
    let cache_path = format!("{}.cache.json", db_path_str);
    load_cache_from_disk(&cache_path, false);
    0
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_authenticate_qr(
    client_ptr: *mut c_void,
    db_path: *const c_char,
) -> c_int {
    // The QR code, "authenticated" and fatal errors arrive as `qr`, `authenticated` and
    // `error` events on the event stream (plan-02 stage 2a).
    ffi_guard("wa_authenticate_qr", -1, || {
    if client_ptr.is_null() {
        return -1;
    }

    let db_path_str = if db_path.is_null() {
        "whatsapp_session.db".to_string()
    } else {
        unsafe { CStr::from_ptr(db_path) }
            .to_string_lossy()
            .to_string()
    };

    let cache_path = format!("{}.cache.json", db_path_str);
    load_cache_from_disk(&cache_path, false);
    #[cfg(feature = "fixture-recorder")]
    fixtures::start_if_asked(&db_path_str, |line| bridge_log(BRIDGE_LOG_WARNING, line));

    let state = unsafe { &*(client_ptr as *mut WhatsAppBridgeState) };
    if let Ok(mut r) = state.runner.lock() {
        if let Some(h) = r.take() {
            h.abort();
        }
    }
    let conn_epoch = CONNECTION_EPOCH.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
    // The first chat list event of a connection carries the full list, so C# starts in step.
    reset_chat_delta();
    OFFLINE_IB_COMPLETED.store(false, std::sync::atomic::Ordering::SeqCst);
    SYNC_PAUSED_UI.store(false, std::sync::atomic::Ordering::SeqCst);
    INITIAL_SYNC_DONE.store(false, std::sync::atomic::Ordering::SeqCst);
    SYNC_LAST_EMITTED.store(-1, std::sync::atomic::Ordering::SeqCst);
    OFFLINE_BRIDGE_PROCESSED.store(0, std::sync::atomic::Ordering::SeqCst);
    ACTIVE_HISTORY_HANDLERS.store(0, std::sync::atomic::Ordering::SeqCst);
    ACTIVE_MESSAGE_HANDLERS.store(0, std::sync::atomic::Ordering::SeqCst);
    LAST_HISTORY_PROGRESS.store(0, std::sync::atomic::Ordering::SeqCst);
    HAS_HISTORY_WORK.store(false, std::sync::atomic::Ordering::SeqCst);
    HAD_OFFLINE_BACKLOG.store(false, std::sync::atomic::Ordering::SeqCst);
    SYNC_MONITOR_RUNNING.store(false, std::sync::atomic::Ordering::SeqCst);

    let rt = state.runtime.clone();
    if let Ok(mut g) = BRIDGE_RUNTIME.lock() {
        *g = Some(rt.clone());
    }
    let client_ref = state.client.clone();

    let runner = rt.spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let store = match SqliteStore::new(&db_path_str).await {
            Ok(s) => s,
            Err(e) => {
                let err_msg = format!("Failed to init SQLite store at '{}': {}", db_path_str, e);
                eprintln!("{err_msg}");
                notify_connection_state(-1);
                notify_error(&err_msg);
                return;
            }
        };

        // Warm up LID-PN mappings (forward and reverse) on startup from local database
        if let Ok(mappings) = store.get_all_lid_mappings().await {
            if let (Ok(mut g), Ok(mut rg)) = (LID_MAPPINGS.lock(), PN_TO_LIDS.lock()) {
                let map = g.get_or_insert_with(HashMap::new);
                let rev_map = rg.get_or_insert_with(HashMap::new);
                for m in mappings {
                    record_lid_pn_in_maps(map, rev_map, &m.lid, &m.phone_number);
                }
                if let Ok(mut pn_guard) = PUSHNAMES.lock() {
                    if let Some(pn_map) = pn_guard.as_mut() {
                        expand_pushnames_with_rev(pn_map, map, rev_map);
                    }
                }
            }
        }

        let cache_path_events = cache_path.clone();
        let cache_path_msg = cache_path.clone();
        let cache_path_conn = cache_path.clone();
        let store_conn = store.clone();
        let client_ref_conn = client_ref.clone();
        let client_ref_msg = client_ref.clone();

        let props = DevicePropsOverride::new()
            .with_os("Windows")
            .with_platform_type(wa::device_props::PlatformType::UWP)
            .with_require_full_sync(true)
            .with_history_sync_config(wa::device_props::HistorySyncConfig {
                full_sync_days_limit: Some(365),
                thumbnail_sync_days_limit: Some(365),
                on_demand_ready: Some(true),
                complete_on_demand_ready: Some(true),
                support_inline_contacts: Some(true),
                ..default_history_sync_config()
            });

        let bot = match Bot::builder()
            .with_backend(store)
            .with_device_props(props)
            // Kept so wa_get_media_limits can read the server's size limits (UX-CHAT-33).
            .with_watched_ab_props([
                whatsapp_rust::wacore::iq::abprops::web::DEFAULT_MEDIA_LIMIT_MB,
                whatsapp_rust::wacore::iq::abprops::web::DEFAULT_VIDEO_LIMIT_MB,
                whatsapp_rust::wacore::iq::abprops::web::DEFAULT_AUDIO_LIMIT_MB,
            ])
            .on_qr_code(move |code, _timeout| async move {
                // A QR code means a new pairing, which is always followed by a full history sync.
                AWAITING_FIRST_HISTORY.store(true, std::sync::atomic::Ordering::SeqCst);
                AWAITING_RECENT_HISTORY.store(true, std::sync::atomic::Ordering::SeqCst);
                events::push(BridgeEvent::Qr { code: &code });
            })
            .on_connected({
                let cache_path = cache_path_conn;
                let store = store_conn;
                let client_ref = client_ref_conn;
                move |client| {
                    let cache_path = cache_path.clone();
                    let store = store.clone();
                    let client_ref = client_ref.clone();
                    async move {
                        // A new socket: sends written on the old one lost their acks with it, so the
                        // app's outbox (run again on the Authenticated event below) may write them
                        // again (plan-02 stage 2c). Bumped before that event, so the outbox's writes
                        // see the new generation.
                        SOCKET_GENERATION.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        // Plan-09 A2: this connection's sync is timed from here.
                        sync_timing::note_connected();
                        reconnect::SERVER_ASKED_TO_SLOW_DOWN.store(false, std::sync::atomic::Ordering::SeqCst);
                        if let Ok(mut g) = client_ref.lock() {
                            *g = Some(client.clone());
                        }
                        events::push(BridgeEvent::Authenticated);
                        notify_connection_state(1);
                        clear_transient_failed_pictures();
                        if !INITIAL_SYNC_DONE.load(std::sync::atomic::Ordering::SeqCst) {
                            emit_sync_progress_monotonic(15, false);
                            spawn_sync_progress_monitor(client.clone(), conn_epoch);
                        }

                        // Sync regular_low immediately on connect and then every 60s scoped to this connection epoch
                        let client_periodic = client.clone();
                        tokio::spawn(async move {
                            if CONNECTION_EPOCH.load(std::sync::atomic::Ordering::Relaxed) == conn_epoch
                                && client_periodic.is_connected()
                            {
                                if let Err(e) = client_periodic.resync_app_state(
                                    [whatsapp_rust::WAPatchName::RegularLow],
                                    whatsapp_rust::AppStateResyncMode::Incremental,
                                ).await {
                                    eprintln!("Initial regular_low resync error (non-fatal): {:?}", e);
                                }
                            }
                            let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
                            interval.tick().await; // skip initial immediate tick
                            loop {
                                interval.tick().await;
                                if CONNECTION_EPOCH.load(std::sync::atomic::Ordering::Relaxed) != conn_epoch {
                                    break;
                                }
                                if !client_periodic.is_connected() {
                                    continue;
                                }
                                if let Err(e) = client_periodic.resync_app_state(
                                    [whatsapp_rust::WAPatchName::RegularLow],
                                    whatsapp_rust::AppStateResyncMode::Incremental,
                                ).await {
                                    eprintln!("Periodic regular_low resync error (non-fatal): {:?}", e);
                                }
                            }
                        });

                        // Refresh LID-PN mappings (forward and reverse) in memory and expand pushnames across aliases
                        if let Ok(mappings) = store.get_all_lid_mappings().await {
                            if let (Ok(mut g), Ok(mut rg)) = (LID_MAPPINGS.lock(), PN_TO_LIDS.lock()) {
                                let map = g.get_or_insert_with(HashMap::new);
                                let rev_map = rg.get_or_insert_with(HashMap::new);
                                for m in mappings {
                                    record_lid_pn_in_maps(map, rev_map, &m.lid, &m.phone_number);
                                }
                                if let Ok(mut pn_guard) = PUSHNAMES.lock() {
                                    let pn_map = pn_guard.get_or_insert_with(HashMap::new);
                                    expand_pushnames_with_rev(pn_map, map, rev_map);
                                }
                            }
                        }
                        request_name_backfill();

                        let lid_mappings = {
                            let g = LID_MAPPINGS.lock_or_recover();
                            g.clone().unwrap_or_default()
                        };

                        // Run group subject/metadata/avatar enrichment in background so launch check finishes fast without locking UI
                        let _ = &cache_path;
                        let client_bg = client.clone();
                        tokio::spawn(async move {
                        if CONNECTION_EPOCH.load(std::sync::atomic::Ordering::Relaxed) != conn_epoch
                            || !client_bg.is_connected()
                        {
                            return;
                        }
                        if let Ok(groups) = client_bg.groups().list_participating().await {
                            let mut gmap = HashMap::new();
                            for g in groups {
                                let gid = g.id.to_string();
                                if let Some(subj) = g.subject {
                                    let trimmed = subj.trim();
                                    if !trimmed.is_empty() {
                                        gmap.insert(gid, trimmed.to_string());
                                    }
                                }
                            }

                            {
                                let mut gn_guard = GROUP_NAMES.lock_or_recover();
                                let gn_map = gn_guard.get_or_insert_with(HashMap::new);
                                gn_map.extend(gmap.clone());
                            }

                            {
                                let mut chats_guard = CHATS.lock_or_recover();
                                let chats_map = chats_guard.get_or_insert_with(HashMap::new);

                                for (gid, subject) in &gmap {
                                    if let Some(chat) = chats_map.get_mut(gid) {
                                        chat.title = subject.clone();
                                        chat.isGroup = true;
                                    } else {
                                        chats_map.insert(gid.clone(), NativeChat {
                                            id: gid.clone(),
                                            platformId: "WhatsApp".to_string(),
                                            title: subject.clone(),
                                            isGroup: true,
                                            unreadCount: 0,
                                            lastMessageTimestamp: 0,
                                            lastMessage: None,
                                            pictureUrl: None,
                                        });
                                    }
                                }
                            }

                            request_name_backfill();
                            save_global_cache_to_disk_throttled(false);
                            schedule_chats_updated();

                            // Background group participant metadata resolution
                            let group_jids_for_meta: Vec<Jid> = gmap
                                .keys()
                                .filter_map(|k| k.parse::<Jid>().ok())
                                .collect();
                            if !group_jids_for_meta.is_empty() {
                                let mut learned_any_group_lids = false;
                                for chunk in group_jids_for_meta.chunks(50) {
                                    if CONNECTION_EPOCH.load(std::sync::atomic::Ordering::Relaxed) != conn_epoch
                                        || !client_bg.is_connected()
                                    {
                                        break;
                                    }
                                    if let Ok(Ok(results)) = tokio::time::timeout(
                                        std::time::Duration::from_secs(10),
                                        client_bg.groups().fetch_metadata_batch(chunk),
                                    )
                                    .await
                                    {
                                        for res in results {
                                            if let whatsapp_rust::GroupMetadataResult::Full(mut meta) = res {
                                                client_bg.groups().resolve_participant_addresses(&mut meta).await;
                                                for p in &meta.participants {
                                                    let lid_opt = p.lid.as_ref().or_else(|| if p.jid.is_lid() { Some(&p.jid) } else { None });
                                                    let pn_opt = p.phone_number.as_ref().or_else(|| if p.jid.is_pn() { Some(&p.jid) } else { None });
                                                    if let (Some(l), Some(pn)) = (lid_opt, pn_opt) {
                                                        let lu = bare_user_part(&l.user);
                                                        let pu = bare_user_part(&pn.user);
                                                        if !lu.is_empty() && !pu.is_empty() && pu.chars().all(|c| c.is_ascii_digit()) {
                                                            let _ = client_bg.add_lid_pn_mapping(lu, pu, whatsapp_rust::wacore::types::lid_pn::LearningSource::Other).await;
                                                            record_lid_pn_global(lu, pu);
                                                            learned_any_group_lids = true;
                                                        }
                                                    }
                                                    if let Some(ref uname) = p.username {
                                                        let jid_s = p.jid.to_string();
                                                        let lid_s = p.lid.as_ref().map(|j| j.to_string()).unwrap_or_default();
                                                        let pn_s = p.phone_number.as_ref().map(|j| j.to_string()).unwrap_or_default();
                                                        if record_pushname_global(&[&jid_s, &lid_s, &pn_s], uname.as_str()) {
                                                            learned_any_group_lids = true;
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                                if learned_any_group_lids {
                                    request_name_backfill();
                                }
                            }

                            let client = client_bg;

                            // Proactively batch-fetch group profile pictures for groups missing a pictureUrl
                            let missing_group_jids: Vec<(String, Jid)> = {
                                let guard = CHATS.lock_or_recover();
                                guard
                                    .as_ref()
                                    .map(|map| {
                                        map.iter()
                                            .filter(|(k, chat)| {
                                                chat.isGroup
                                                    && chat.pictureUrl.as_deref().unwrap_or("").is_empty()
                                                    && !is_picture_negatively_cached(k, k)
                                            })
                                            .filter_map(|(k, _)| {
                                                let clean = k.strip_prefix("wa_").unwrap_or(k);
                                                clean.parse::<Jid>().ok().map(|j| (k.clone(), j))
                                            })
                                            .collect()
                                    })
                                    .unwrap_or_default()
                            };

                            if !missing_group_jids.is_empty() && !is_picture_rate_limited() {
                                let client_pics = client.clone();
                                let lids_pics = lid_mappings.clone();
                                tokio::spawn(async move {
                                    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
                                    let mut unresolved: Vec<(String, Jid)> = Vec::new();
                                    let mut hit_rl = false;

                                    for (idx, chunk) in missing_group_jids.chunks(50).enumerate() {
                                        if CONNECTION_EPOCH.load(std::sync::atomic::Ordering::Relaxed) != conn_epoch
                                            || !client_pics.is_connected()
                                            || is_picture_rate_limited()
                                        {
                                            break;
                                        }
                                        if idx > 0 {
                                            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                                        }
                                        let jid_slice: Vec<Jid> = chunk.iter().map(|(_, j)| j.clone()).collect();
                                        let mut resolved_in_chunk: HashSet<String> = HashSet::new();
                                        if let Ok(Ok(pics)) = tokio::time::timeout(
                                            std::time::Duration::from_secs(12),
                                            client_pics.groups().get_profile_pictures(
                                                jid_slice,
                                                whatsapp_rust::wacore::iq::groups::PictureType::Preview,
                                            ),
                                        )
                                        .await
                                        {
                                            let mut found_chunk: Vec<(String, String)> = Vec::new();
                                            for pic in pics {
                                                let raw_g = pic.group_jid.to_string();
                                                let canon_g = canonicalize_chat_id(&raw_g, &lids_pics);
                                                match pic.outcome() {
                                                    whatsapp_rust::wacore::iq::groups::GroupProfilePictureOutcome::Found { url, .. } => {
                                                        clear_picture_negative(&raw_g, &canon_g);
                                                        resolved_in_chunk.insert(canon_g.clone());
                                                        resolved_in_chunk.insert(raw_g);
                                                        found_chunk.push((canon_g, url));
                                                    }
                                                    whatsapp_rust::wacore::iq::groups::GroupProfilePictureOutcome::Error { code: 429 } => {
                                                        set_picture_rate_limited(60);
                                                        hit_rl = true;
                                                    }
                                                    // w:g2 only handles community subgroups; non-community @g.us groups fall back to w:profile:picture below.
                                                    _ => {}
                                                }
                                            }
                                            apply_group_picture_results(&found_chunk, &lids_pics, true);
                                        }
                                        if hit_rl {
                                            break;
                                        }
                                        for (key, jid) in chunk {
                                            let raw = jid.to_string();
                                            let canon = canonicalize_chat_id(&raw, &lids_pics);
                                            if !resolved_in_chunk.contains(&canon) && !resolved_in_chunk.contains(&raw) {
                                                unresolved.push((key.clone(), jid.clone()));
                                            }
                                        }
                                    }

                                    if !unresolved.is_empty()
                                        && !hit_rl
                                        && !is_picture_rate_limited()
                                        && CONNECTION_EPOCH.load(std::sync::atomic::Ordering::Relaxed) == conn_epoch
                                        && client_pics.is_connected()
                                    {
                                        let mut found_batch: Vec<(String, String)> = Vec::new();
                                        for (batch_idx, subchunk) in unresolved.chunks(3).enumerate() {
                                            if CONNECTION_EPOCH.load(std::sync::atomic::Ordering::Relaxed) != conn_epoch
                                                || !client_pics.is_connected()
                                                || is_picture_rate_limited()
                                            {
                                                break;
                                            }
                                            if batch_idx > 0 {
                                                tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                                            }
                                            let mut handles = Vec::with_capacity(subchunk.len());
                                            for (raw_key, jid) in subchunk {
                                                if is_picture_negatively_cached(raw_key, raw_key) {
                                                    continue;
                                                }
                                                let c = client_pics.clone();
                                                let j = jid.clone();
                                                let rk = raw_key.clone();
                                                let lm = lids_pics.clone();
                                                handles.push(tokio::spawn(async move {
                                                    let (url_opt, rl) = lookup_single_group_picture(&c, &j, true, &lm).await;
                                                    let raw = j.to_string();
                                                    let canon = canonicalize_chat_id(&raw, &lm);
                                                    (rk, canon, url_opt, rl)
                                                }));
                                            }
                                            let mut rl_hit = false;
                                            for h in handles {
                                                if let Ok((_rk, canon, Some(url), _rl)) = h.await {
                                                    found_batch.push((canon, url));
                                                } else if is_picture_rate_limited() {
                                                    rl_hit = true;
                                                }
                                            }
                                            if found_batch.len() >= 10 {
                                                apply_group_picture_results(&found_batch, &lids_pics, true);
                                                found_batch.clear();
                                            }
                                            if rl_hit {
                                                break;
                                            }
                                        }
                                        if !found_batch.is_empty() {
                                            apply_group_picture_results(&found_batch, &lids_pics, true);
                                        }
                                    }
                                });
                            }
                        }
                        });
                    }
                }
            })
            .on_event({
                let cache_path = cache_path_events;
                move |event, client| {
                    let _cache_path = cache_path.clone();
                    #[cfg(feature = "fixture-recorder")]
                    fixtures::record(&event);
                    async move {
                        match &*event {
                            Event::HistorySync(lazy) => {
                                let st = lazy.sync_type();
                                let raw_progress = lazy.progress().unwrap_or(0);
                                let is_pdo = st == 6 || lazy.peer_data_request_session_id().is_some();
                                if !is_pdo && AWAITING_FIRST_HISTORY.swap(false, std::sync::atomic::Ordering::SeqCst)
                                    && INITIAL_SYNC_DONE.load(std::sync::atomic::Ordering::SeqCst)
                                {
                                    // Sync was called done before the pairing's history arrived; track it after all.
                                    bridge_log(BRIDGE_LOG_WARNING, "History arrived after the initial sync was marked done; tracking it again.");
                                    INITIAL_SYNC_DONE.store(false, std::sync::atomic::Ordering::SeqCst);
                                    SYNC_LAST_EMITTED.store(-1, std::sync::atomic::Ordering::SeqCst);
                                }
                                let track_initial_progress = !is_pdo && !INITIAL_SYNC_DONE.load(std::sync::atomic::Ordering::SeqCst);
                                let chunk_started = std::time::Instant::now();
                                let _hist_guard = if track_initial_progress {
                                    Some(HandlerActiveGuard::new(&ACTIVE_HISTORY_HANDLERS))
                                } else {
                                    None
                                };

                                if track_initial_progress {
                                    HAS_HISTORY_WORK.store(true, std::sync::atomic::Ordering::SeqCst);
                                    LAST_HISTORY_EVENT_MS.store(now_unix_millis(), std::sync::atomic::Ordering::SeqCst);
                                    if (st == 3 || st == 2) && raw_progress >= 100 {
                                        INITIAL_RECENT_SEEN.store(true, std::sync::atomic::Ordering::SeqCst);
                                    }
                                    // The recent history is in once RECENT reaches 100 % or FULL starts (option 1).
                                    if (st == 3 && raw_progress >= 100) || st == 2 {
                                        AWAITING_RECENT_HISTORY.store(false, std::sync::atomic::Ordering::SeqCst);
                                    }
                                    let mapped = match st {
                                        0 => 15,
                                        1 => 25,
                                        3 => 30 + ((raw_progress.min(100) as f32) * 0.50) as i32,
                                        2 => 60 + ((raw_progress.min(100) as f32) * 0.35) as i32,
                                        4 | 5 => LAST_HISTORY_PROGRESS.load(std::sync::atomic::Ordering::SeqCst).saturating_add(4).min(85),
                                        _ => LAST_HISTORY_PROGRESS.load(std::sync::atomic::Ordering::SeqCst),
                                    };
                                    LAST_HISTORY_PROGRESS.fetch_max(mapped.clamp(0, 99), std::sync::atomic::Ordering::SeqCst);
                                    spawn_sync_progress_monitor(client.clone(), conn_epoch);
                                }

                                let convs_vec;
                                let empty_pn = Vec::new();
                                let empty_lid = Vec::new();
                                let empty_ic = Vec::new();
                                let hs_holder;
                                let rem_holder;
                                let (convs_slice, pn_slice, lid_slice, ic_slice) = if let Some(hs) = lazy.get() {
                                    hs_holder = hs;
                                    (&hs_holder.conversations[..], &hs_holder.pushnames[..], &hs_holder.phone_number_to_lid_mappings[..], &hs_holder.inline_contacts[..])
                                } else {
                                    let mut stream = lazy.stream();
                                    let mut collected_convs = Vec::new();
                                    while let Ok(Some(conv)) = stream.next_conversation() {
                                        collected_convs.push(conv);
                                    }
                                    convs_vec = collected_convs;
                                    if let Ok(rem) = stream.remainder() {
                                        rem_holder = rem;
                                        (&convs_vec[..], &rem_holder.pushnames[..], &rem_holder.phone_number_to_lid_mappings[..], &rem_holder.inline_contacts[..])
                                    } else {
                                        (&convs_vec[..], &empty_pn[..], &empty_lid[..], &empty_ic[..])
                                    }
                                };

                                if !lid_slice.is_empty() || !ic_slice.is_empty() {
                                    let mut lid_guard = LID_MAPPINGS.lock_or_recover();
                                    let lid_map = lid_guard.get_or_insert_with(HashMap::new);
                                    let mut rev_guard = PN_TO_LIDS.lock_or_recover();
                                    let rev_map = rev_guard.get_or_insert_with(HashMap::new);
                                    for m in lid_slice {
                                        if let (Some(pn), Some(lid)) = (&m.pn_jid, &m.lid_jid) {
                                            record_lid_pn_in_maps(lid_map, rev_map, lid, pn);
                                        }
                                    }
                                    for ic in ic_slice {
                                        if let (Some(pn), Some(lid)) = (&ic.pn_jid, &ic.lid_jid) {
                                            record_lid_pn_in_maps(lid_map, rev_map, lid, pn);
                                        }
                                    }
                                }

                                if !ic_slice.is_empty() {
                                    let mut cn_guard = CONTACT_NAMES.lock_or_recover();
                                    let cn_map = cn_guard.get_or_insert_with(HashMap::new);
                                    for ic in ic_slice {
                                        let name = ic.full_name.as_deref()
                                            .or(ic.first_name.as_deref())
                                            .or(ic.username.as_deref())
                                            .map(|s| s.trim())
                                            .filter(|s| !s.is_empty());
                                        if let Some(n) = name {
                                            if let Some(pn) = &ic.pn_jid {
                                                cn_map.insert(pn.clone(), n.to_string());
                                                let user = bare_user_part(pn);
                                                if !user.is_empty() {
                                                    cn_map.insert(user.to_string(), n.to_string());
                                                    cn_map.insert(format!("{}@s.whatsapp.net", user), n.to_string());
                                                }
                                            }
                                            if let Some(lid) = &ic.lid_jid {
                                                cn_map.insert(lid.clone(), n.to_string());
                                                let user = bare_user_part(lid);
                                                if !user.is_empty() {
                                                    cn_map.insert(user.to_string(), n.to_string());
                                                }
                                            }
                                        }
                                    }
                                }

                                let lid_mappings = LID_MAPPINGS.lock_or_recover().clone().unwrap_or_default();
                                let rev_lids = PN_TO_LIDS.lock_or_recover().clone().unwrap_or_default();

                                if !pn_slice.is_empty() {
                                    let mut pn_guard = PUSHNAMES.lock_or_recover();
                                    let pn_map = pn_guard.get_or_insert_with(HashMap::new);
                                    for p in pn_slice {
                                        if let (Some(id), Some(name)) = (&p.id, &p.pushname) {
                                            insert_pushname_expanded_with_rev(pn_map, id, name, &lid_mappings, Some(&rev_lids));
                                        }
                                    }
                                }

                                let contact_names = CONTACT_NAMES.lock_or_recover().clone().unwrap_or_default();
                                let pushnames = PUSHNAMES.lock_or_recover().clone().unwrap_or_default();
                                let group_names = GROUP_NAMES.lock_or_recover().clone().unwrap_or_default();

                                let mut updated_chats: Vec<String> = Vec::new();
                                let chunk_messages: usize = convs_slice.iter().map(|c| c.messages.len()).sum();
                                let locks_taken = std::time::Instant::now();
                                {
                                    let mut chats_guard = CHATS.lock_or_recover();
                                    let chats_map = chats_guard.get_or_insert_with(HashMap::new);

                                    let mut msgs_guard = MESSAGES.lock_or_recover();
                                    let msgs_map = msgs_guard.get_or_insert_with(HashMap::new);

                                    for conv in convs_slice {
                                        if let Some((cid, touched)) = process_single_conversation(
                                            conv,
                                            chats_map,
                                            msgs_map,
                                            &contact_names,
                                            &pushnames,
                                            &group_names,
                                            &lid_mappings,
                                            &rev_lids,
                                        ) {
                                            if (is_pdo || touched > 0) && !updated_chats.contains(&cid) {
                                                updated_chats.push(cid);
                                            }
                                        }
                                    }
                                }
                                let decode_ms = locks_taken.saturating_duration_since(chunk_started).as_millis() as u64;
                                let apply_ms = locks_taken.elapsed().as_millis() as u64;
                                // Counts and times only (SEC-LOG-01). Tells a slow server from slow processing.
                                bridge_log(
                                    BRIDGE_LOG_INFO,
                                    &format!(
                                        "History chunk: type {}, progress {}, {} conversations, {} messages; processed in {} ms (decoding {} ms), chat and message locks held {} ms.",
                                        st,
                                        raw_progress,
                                        convs_slice.len(),
                                        chunk_messages,
                                        chunk_started.elapsed().as_millis(),
                                        decode_ms,
                                        apply_ms
                                    ),
                                );
                                // Plan-09 A2: delivery counters and sync-stage timing.
                                counters::add(Count::HistoryChunks);
                                counters::add_n(Count::HistoryMessages, chunk_messages as u64);
                                sync_timing::note_history_chunk(st as i32, raw_progress as i32, chunk_messages as u64, decode_ms, apply_ms, is_pdo);

                                // Run full backfill for history syncs or when new identity/pushname mappings arrived; skip full scan on routine PDO scroll chunks
                                if (!is_pdo && !convs_slice.is_empty()) || !pn_slice.is_empty() || !lid_slice.is_empty() || !ic_slice.is_empty() {
                                    request_name_backfill();
                                }

                                static LAST_HS_SAVE_TIME: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
                                let now_save = now_unix_millis();
                                let last_save = LAST_HS_SAVE_TIME.load(std::sync::atomic::Ordering::Relaxed);
                                if now_save.saturating_sub(last_save) >= 5000 {
                                    LAST_HS_SAVE_TIME.store(now_save, std::sync::atomic::Ordering::Relaxed);
                                    save_global_cache_to_disk_throttled(false);
                                }

                                for cid in &updated_chats {
                                    notify_history_chunk(cid);
                                }

                                schedule_chats_updated();
                            }
                            Event::ContactUpdate(u) => {
                                let jid_str = u.jid.to_string();
                                let lid_opt = u.action.lid_jid.as_deref()
                                    .or_else(|| if jid_str.ends_with("@lid") { Some(jid_str.as_str()) } else { None });
                                let pn_opt = u.action.pn_jid.as_deref()
                                    .or_else(|| if jid_str.ends_with("@s.whatsapp.net") { Some(jid_str.as_str()) } else { None });

                                if let (Some(l), Some(p)) = (lid_opt, pn_opt) {
                                    let lu = bare_user_part(l);
                                    let pu = bare_user_part(p);
                                    if !lu.is_empty() && !pu.is_empty() && pu.chars().all(|c| c.is_ascii_digit()) {
                                        let _ = client.add_lid_pn_mapping(lu, pu, whatsapp_rust::wacore::types::lid_pn::LearningSource::Other).await;
                                        record_lid_pn_global(lu, pu);
                                    }
                                }

                                let name = u.action.full_name.as_deref()
                                    .or(u.action.first_name.as_deref())
                                    .map(|s| s.trim())
                                    .filter(|s| !s.is_empty());

                                if let Some(n) = name {
                                    {
                                        let mut cn_guard = CONTACT_NAMES.lock_or_recover();
                                        let cn_map = cn_guard.get_or_insert_with(HashMap::new);
                                        cn_map.insert(jid_str.clone(), n.to_string());
                                        let user = bare_user_part(&jid_str);
                                        if !user.is_empty() {
                                            cn_map.insert(user.to_string(), n.to_string());
                                        }
                                        if let Some(p) = pn_opt {
                                            let pu = bare_user_part(p);
                                            if !pu.is_empty() {
                                                cn_map.insert(pu.to_string(), n.to_string());
                                                cn_map.insert(format!("{}@s.whatsapp.net", pu), n.to_string());
                                            }
                                        }
                                    }

                                    request_name_backfill();
                                } else if let Some(uname) = u.action.username.as_deref() {
                                    let lid_s = lid_opt.unwrap_or("");
                                    let pn_s = pn_opt.unwrap_or("");
                                    if record_pushname_global(&[&jid_str, lid_s, pn_s], uname) {
                                        request_name_backfill();
                                    }
                                }
                            }
                            Event::GroupUpdate(g) => {
                                let p_str = g.participant.as_ref().map(|j| j.to_string()).unwrap_or_default();
                                let pn_str = g.participant_pn.as_ref().map(|j| j.to_string()).unwrap_or_default();
                                let mut learned = false;
                                if let (Some(p), Some(pn)) = (&g.participant, &g.participant_pn) {
                                    if p.is_lid() && pn.is_pn() {
                                        let lu = bare_user_part(&p.user);
                                        let pu = bare_user_part(&pn.user);
                                        if !lu.is_empty() && !pu.is_empty() && pu.chars().all(|c| c.is_ascii_digit()) {
                                            let _ = client.add_lid_pn_mapping(lu, pu, whatsapp_rust::wacore::types::lid_pn::LearningSource::Other).await;
                                            record_lid_pn_global(lu, pu);
                                            learned = true;
                                        }
                                    }
                                }
                                if let Some(ref notify_name) = g.notify {
                                    if record_pushname_global(&[&p_str, &pn_str], notify_name) {
                                        learned = true;
                                    }
                                }
                                if let Some(ref uname) = g.participant_username {
                                    if record_pushname_global(&[&p_str, &pn_str], uname) {
                                        learned = true;
                                    }
                                }
                                if learned {
                                    request_name_backfill();
                                }
                            }
                            Event::BusinessStatusUpdate(b) => {
                                if let Some(ref vname) = b.verified_name {
                                    let jid_s = b.jid.to_string();
                                    let target_s = b.target_jid.as_ref().map(|j| j.to_string()).unwrap_or_default();
                                    if record_pushname_global(&[&jid_s, &target_s], vname) {
                                        request_name_backfill();
                                    }
                                }
                            }
                            Event::Presence(update) => {
                                if let Some(ref pn) = update.push_name {
                                    let trimmed = pn.trim();
                                    if is_valid_push_name_str(trimmed) {
                                        let jid_str = update.from.to_string();
                                        let lid_mappings = LID_MAPPINGS.lock().ok().and_then(|g| g.clone()).unwrap_or_default();
                                        let rev_lids = PN_TO_LIDS.lock().ok().and_then(|g| g.clone()).unwrap_or_default();
                                        {
                                            let mut pn_guard = PUSHNAMES.lock_or_recover();
                                            let pn_map = pn_guard.get_or_insert_with(HashMap::new);
                                            insert_pushname_expanded_with_rev(pn_map, &jid_str, trimmed, &lid_mappings, Some(&rev_lids));
                                        }
                                        request_name_backfill();
                                    }
                                }
                            }
                            Event::PairSuccess(_) => {
                                // A new pairing: its full history sync follows. Start the sync
                                // progress afresh in case anything called it done before.
                                AWAITING_FIRST_HISTORY.store(true, std::sync::atomic::Ordering::SeqCst);
                                AWAITING_RECENT_HISTORY.store(true, std::sync::atomic::Ordering::SeqCst);
                                INITIAL_SYNC_DONE.store(false, std::sync::atomic::Ordering::SeqCst);
                                INITIAL_RECENT_SEEN.store(false, std::sync::atomic::Ordering::SeqCst);
                                SYNC_LAST_EMITTED.store(-1, std::sync::atomic::Ordering::SeqCst);
                                LAST_HISTORY_PROGRESS.store(0, std::sync::atomic::Ordering::SeqCst);
                                LAST_HISTORY_EVENT_MS.store(0, std::sync::atomic::Ordering::SeqCst);
                                bridge_log(BRIDGE_LOG_INFO, "Paired; waiting for the history sync.");
                                sync_timing::note_paired();
                                spawn_sync_progress_monitor(client.clone(), conn_epoch);
                            }
                            Event::OfflineSyncPreview(p) => {
                                sync_timing::note_offline_preview(p.total as u64);
                                if !INITIAL_SYNC_DONE.load(std::sync::atomic::Ordering::SeqCst) {
                                    if p.total > 0 {
                                        HAD_OFFLINE_BACKLOG.store(true, std::sync::atomic::Ordering::SeqCst);
                                        OFFLINE_IB_COMPLETED.store(false, std::sync::atomic::Ordering::SeqCst);
                                        OFFLINE_BRIDGE_PROCESSED.store(0, std::sync::atomic::Ordering::SeqCst);
                                        emit_sync_progress_monotonic(10, false);
                                    } else {
                                        OFFLINE_IB_COMPLETED.store(true, std::sync::atomic::Ordering::SeqCst);
                                        emit_sync_progress_monotonic(35, false);
                                    }
                                    spawn_sync_progress_monitor(client.clone(), conn_epoch);
                                }
                            }
                            Event::OfflineSyncCompleted(_) => {
                                sync_timing::note_offline_completed(
                                    OFFLINE_BRIDGE_PROCESSED.load(std::sync::atomic::Ordering::SeqCst) as u64,
                                );
                                counters::log_if_due(true, "offline drain done");
                                OFFLINE_IB_COMPLETED.store(true, std::sync::atomic::Ordering::SeqCst);
                                request_name_backfill();
                                save_global_cache_to_disk_throttled(false);
                                schedule_chats_updated();
                                spawn_sync_progress_monitor(client.clone(), conn_epoch);
                            }
                            Event::OfflineSyncInterrupted(_) => {
                                eprintln!("WhatsApp offline sync interrupted.");
                                save_global_cache_to_disk_throttled(false);
                                schedule_chats_updated();
                            }
                            Event::Disconnected(d) => {
                                // The kind only: the reason text can carry server details.
                                let kind = match &d.reason {
                                    whatsapp_rust::wacore::net::DisconnectReason::ServerClose { code: Some(c), .. } => format!("server closed it, code {c}"),
                                    whatsapp_rust::wacore::net::DisconnectReason::ServerClose { code: None, .. } => "server closed it".to_string(),
                                    whatsapp_rust::wacore::net::DisconnectReason::StreamEnded => "stream ended".to_string(),
                                    whatsapp_rust::wacore::net::DisconnectReason::ReadError(_) => "read error".to_string(),
                                    _ => "unknown".to_string(),
                                };
                                bridge_log(BRIDGE_LOG_INFO, &format!("WhatsApp connection lost ({kind})."));
                                counters::log_if_due(true, "disconnected");
                                sync_timing::note_disconnected();
                                // The reconnect watch takes it from here (reconnect.rs).
                                reconnect::WAKE.notify_one();
                                INITIAL_SYNC_DONE.store(false, std::sync::atomic::Ordering::SeqCst);
                                INITIAL_RECENT_SEEN.store(false, std::sync::atomic::Ordering::SeqCst);
                                LAST_HISTORY_EVENT_MS.store(0, std::sync::atomic::Ordering::SeqCst);
                                SYNC_LAST_EMITTED.store(-1, std::sync::atomic::Ordering::SeqCst);
                                OFFLINE_BRIDGE_PROCESSED.store(0, std::sync::atomic::Ordering::SeqCst);
                                LAST_HISTORY_PROGRESS.store(0, std::sync::atomic::Ordering::SeqCst);
                                HAS_HISTORY_WORK.store(false, std::sync::atomic::Ordering::SeqCst);
                                HAD_OFFLINE_BACKLOG.store(false, std::sync::atomic::Ordering::SeqCst);
                                OFFLINE_IB_COMPLETED.store(false, std::sync::atomic::Ordering::SeqCst);
                                SYNC_PAUSED_UI.store(false, std::sync::atomic::Ordering::SeqCst);
                                save_global_cache_to_disk();
                                schedule_chats_updated();
                                notify_connection_state(0);
                            }
                            Event::ConnectFailure(_) => {
                                eprintln!("WhatsApp connect failure.");
                                notify_connection_state(0);
                            }
                            Event::PictureUpdate(u) => {
                                let raw_jid = u.jid.to_string();
                                let lid_mappings = LID_MAPPINGS.lock().ok().and_then(|g| g.clone()).unwrap_or_default();
                                let canon = canonicalize_chat_id(&raw_jid, &lid_mappings);
                                clear_picture_negative(&raw_jid, &canon);

                                if u.removed {
                                    let mut changed = false;
                                    if let Ok(mut chats_guard) = CHATS.lock() {
                                        if let Some(ref mut chats_map) = *chats_guard {
                                            for (k, chat) in chats_map.iter_mut() {
                                                if chat_ids_match(k, &raw_jid, &lid_mappings)
                                                    || chat_ids_match(k, &canon, &lid_mappings)
                                                {
                                                    chat.pictureUrl = None;
                                                    changed = true;
                                                }
                                            }
                                        }
                                    }
                                    if changed {
                                        save_global_cache_to_disk_throttled(false);
                                        notify_picture_updated(&canon, "");
                                        schedule_chats_updated();
                                    }
                                } else {
                                    let client_clone = client.clone();
                                    let jid = u.jid.clone();
                                    let raw_jid_c = raw_jid.clone();
                                    let canon_c = canon.clone();
                                    let lids_c = lid_mappings.clone();
                                    tokio::spawn(async move {
                                        use whatsapp_rust::wacore::iq::contacts::ProfilePictureLookup;
                                        let timeout_dur = std::time::Duration::from_secs(6);
                                        let found_url = if jid.is_group() {
                                            match tokio::time::timeout(
                                                timeout_dur,
                                                client_clone.groups().lookup_profile_picture(&jid, true, None),
                                            )
                                            .await
                                            {
                                                Ok(Ok(ProfilePictureLookup::Found(pic))) => Some(pic.url),
                                                _ => None,
                                            }
                                        } else {
                                            match tokio::time::timeout(
                                                timeout_dur,
                                                client_clone.contacts().lookup_profile_picture(&jid, true, None),
                                            )
                                            .await
                                            {
                                                Ok(Ok(ProfilePictureLookup::Found(pic))) => Some(pic.url),
                                                _ => None,
                                            }
                                        };

                                        if let Some(url) = found_url {
                                            let mut changed = false;
                                            if let Ok(mut chats_guard) = CHATS.lock() {
                                                if let Some(ref mut chats_map) = *chats_guard {
                                                    for (k, chat) in chats_map.iter_mut() {
                                                        if chat_ids_match(k, &raw_jid_c, &lids_c)
                                                            || chat_ids_match(k, &canon_c, &lids_c)
                                                        {
                                                            chat.pictureUrl = Some(url.clone());
                                                            changed = true;
                                                        }
                                                    }
                                                }
                                            }
                                            if changed {
                                                save_global_cache_to_disk_throttled(false);
                                            }
                                            notify_picture_updated(&canon_c, &url);
                                            schedule_chats_updated();
                                        }
                                    });
                                }
                            }
                            Event::LoggedOut(_) | Event::StreamReplaced(_) | Event::TemporaryBan(_) | Event::ClientOutdated(_) => {
                                let msg = match &*event {
                                    Event::LoggedOut(_) => "WhatsApp session logged out or unlinked.",
                                    Event::StreamReplaced(_) => "WhatsApp stream replaced by another connection.",
                                    Event::TemporaryBan(_) => "WhatsApp temporarily restricted this session.",
                                    Event::ClientOutdated(_) => "WhatsApp client version outdated.",
                                    _ => "WhatsApp session terminated.",
                                };
                                eprintln!("{}", msg);
                                save_global_cache_to_disk();
                                invoke_sync_progress_cb(-1);
                                notify_connection_state(-1);
                                notify_error(&msg);
                            }
                            Event::Receipt(r) => {
                                let raw_chat = r.source.chat.to_string();
                                let raw_recipient = r.source.recipient.as_ref().map(|j| j.to_string()).unwrap_or_default();
                                let raw_sender = r.source.sender.to_string();
                                let raw_sender_alt = r.source.sender_alt.as_ref().map(|j| j.to_string()).unwrap_or_default();

                                if let Some(ref salt) = r.source.sender_alt {
                                    if salt.is_pn() {
                                        let pn_u = salt.user.as_str();
                                        let lid_cand = if raw_sender.ends_with("@lid") {
                                            bare_user_part(&raw_sender)
                                        } else if raw_chat.ends_with("@lid") {
                                            bare_user_part(&raw_chat)
                                        } else {
                                            ""
                                        };
                                        if !lid_cand.is_empty() && !pn_u.is_empty() {
                                            record_lid_pn_global(lid_cand, pn_u);
                                        }
                                    } else if salt.is_lid() {
                                        let lid_u = salt.user.as_str();
                                        let pn_cand = if raw_sender.ends_with("@s.whatsapp.net") {
                                            bare_user_part(&raw_sender)
                                        } else if raw_chat.ends_with("@s.whatsapp.net") {
                                            bare_user_part(&raw_chat)
                                        } else {
                                            ""
                                        };
                                        if !lid_u.is_empty() && !pn_cand.is_empty() {
                                            record_lid_pn_global(lid_u, pn_cand);
                                        }
                                    }
                                }

                                let lid_mappings = {
                                    let g = LID_MAPPINGS.lock_or_recover();
                                    g.clone().unwrap_or_default()
                                };
                                let chat_id = canonicalize_chat_id(&raw_chat, &lid_mappings);
                                let mut changed = false;

                                let client_pn_user = client.pn().as_ref().map(|p| p.user.clone()).unwrap_or_default();
                                let client_lid_user = client.lid().as_ref().map(|l| l.user.clone()).unwrap_or_default();
                                let sender_user = r.source.sender.user.clone();
                                let is_from_self_account = (!client_pn_user.is_empty() && sender_user == client_pn_user)
                                    || (!client_lid_user.is_empty() && sender_user == client_lid_user);

                                let is_read_self = matches!(r.r#type, ReceiptType::ReadSelf)
                                    || (matches!(r.r#type, ReceiptType::Read) && (r.source.is_from_me || is_from_self_account));
                                let is_read = matches!(
                                    r.r#type,
                                    ReceiptType::Read | ReceiptType::ReadSelf | ReceiptType::Played | ReceiptType::PlayedSelf
                                );
                                let is_delivered = matches!(r.r#type, ReceiptType::Delivered)
                                    && !r.source.is_from_me
                                    && !is_from_self_account;

                                // Find all chat keys that match this receipt (by chat, recipient, sender_alt, or candidate keys)
                                let mut matched_chat_keys = HashSet::new();
                                for cand in get_chat_candidate_keys(&raw_chat, &lid_mappings) {
                                    matched_chat_keys.insert(cand);
                                }
                                for cand in get_chat_candidate_keys(&chat_id, &lid_mappings) {
                                    matched_chat_keys.insert(cand);
                                }
                                if !raw_recipient.is_empty() {
                                    for cand in get_chat_candidate_keys(&raw_recipient, &lid_mappings) {
                                        matched_chat_keys.insert(cand);
                                    }
                                }
                                if !raw_sender_alt.is_empty() {
                                    for cand in get_chat_candidate_keys(&raw_sender_alt, &lid_mappings) {
                                        matched_chat_keys.insert(cand);
                                    }
                                }

                                // If this is a read receipt for incoming messages (read on phone), match the containing chat
                                if is_read {
                                    if let Ok(msgs_guard) = MESSAGES.lock() {
                                        if let Some(ref msgs_map) = *msgs_guard {
                                            for (k, list) in msgs_map.iter() {
                                                if list.iter().any(|m| !m.isOutgoing && r.message_ids.iter().any(|mid| mid.as_str() == m.id.as_str())) {
                                                    for cand in get_chat_candidate_keys(k, &lid_mappings) {
                                                        matched_chat_keys.insert(cand);
                                                    }
                                                    matched_chat_keys.insert(k.clone());
                                                }
                                            }
                                        }
                                    }
                                }

                                if is_read_self || (!matched_chat_keys.is_empty() && is_read) {
                                    if let Ok(mut chats_guard) = CHATS.lock() {
                                        if let Some(ref mut chats_map) = *chats_guard {
                                            for (k, c) in chats_map.iter_mut() {
                                                if matched_chat_keys.contains(k)
                                                    || chat_ids_match(k, &raw_chat, &lid_mappings)
                                                    || chat_ids_match(k, &chat_id, &lid_mappings)
                                                    || (!raw_recipient.is_empty() && chat_ids_match(k, &raw_recipient, &lid_mappings))
                                                {
                                                    if c.unreadCount != 0 {
                                                        c.unreadCount = 0;
                                                        changed = true;
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    // Direct notification of read chat to C#
                                    notify_chat_read(&chat_id);
                                    notify_chat_read(&raw_chat);
                                    for k in &matched_chat_keys {
                                        notify_chat_read(k);
                                    }
                                }

                                let mut updated_messages = Vec::new();
                                if is_read || is_delivered {
                                    let target_status = if is_read { 3 } else { 2 };
                                    {
                                        if let Ok(mut pr_guard) = PENDING_RECEIPTS.lock() {
                                            let pr_map = pr_guard.get_or_insert_with(HashMap::new);
                                            for mid in &r.message_ids {
                                                let entry = pr_map.entry(mid.to_string()).or_insert(target_status);
                                                if *entry < target_status {
                                                    *entry = target_status;
                                                }
                                            }
                                            if pr_map.len() > 2000 {
                                                let drop_keys: Vec<String> = pr_map.keys().take(1000).cloned().collect();
                                                for k in drop_keys {
                                                    pr_map.remove(&k);
                                                }
                                            }
                                        }
                                    }
                                    if let Ok(mut msgs_guard) = MESSAGES.lock() {
                                        if let Some(ref mut msgs_map) = *msgs_guard {
                                            for (k, list) in msgs_map.iter_mut() {
                                                if matched_chat_keys.contains(k)
                                                    || chat_ids_match(k, &raw_chat, &lid_mappings)
                                                    || chat_ids_match(k, &chat_id, &lid_mappings)
                                                    || (!raw_recipient.is_empty() && chat_ids_match(k, &raw_recipient, &lid_mappings))
                                                    || list.iter().any(|m| r.message_ids.iter().any(|mid| mid.as_str() == m.id.as_str()))
                                                {
                                                    let canon_k = canonicalize_chat_id(k, &lid_mappings);
                                                    for m in list.iter_mut() {
                                                        if m.isOutgoing && r.message_ids.iter().any(|mid| mid.as_str() == m.id.as_str()) {
                                                            if status_can_transition(m.status, target_status) {
                                                                m.status = target_status;
                                                                changed = true;
                                                                let mut um = m.clone();
                                                                um.chatId = canon_k.clone();
                                                                updated_messages.push(um);
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                            // Sent while MESSAGES is still held, like the server ack's
                                            // update: a receipt can beat the ack, and C# must get the two
                                            // in the order they were made, or the ack's server time could
                                            // be overwritten by this copy's PC time (plan-02 stage 2c).
                                            for um in updated_messages.drain(..) {
                                                emit_message(&um);
                                            }
                                        }
                                    }

                                    // Propagate receipt status into CHATS[*].lastMessage so wa_get_chats never reverts preview ticks
                                    let mut cands = vec![raw_chat.clone(), chat_id.clone()];
                                    if !raw_recipient.is_empty() {
                                        cands.push(raw_recipient.clone());
                                    }
                                    if !raw_sender_alt.is_empty() {
                                        cands.push(raw_sender_alt.clone());
                                    }
                                    if let Ok(mut chats_guard) = CHATS.lock() {
                                        if let Some(ref mut chats_map) = *chats_guard {
                                            for mid in &r.message_ids {
                                                let mid_str = mid.as_str();
                                                if update_chat_last_message_status(chats_map, &cands, mid_str, target_status, &lid_mappings) {
                                                    changed = true;
                                                } else {
                                                    for (_ck, chat) in chats_map.iter_mut() {
                                                        if let Some(ref mut lm) = chat.lastMessage {
                                                            if lm.isOutgoing && lm.id == mid_str && status_can_transition(lm.status, target_status) {
                                                                lm.status = target_status;
                                                                changed = true;
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }

                                // The changed messages went to C# above, under the MESSAGES lock.
                                // Persist the new status (throttled) and refresh the chat list.
                                if changed {
                                    save_global_cache_to_disk_throttled(false);
                                    schedule_chats_updated();
                                }
                            }
                            Event::MarkChatAsReadUpdate(u) => {
                                let raw_chat = u.jid.to_string();
                                let lid_mappings = {
                                    let g = LID_MAPPINGS.lock_or_recover();
                                    g.clone().unwrap_or_default()
                                };
                                let chat_id = canonicalize_chat_id(&raw_chat, &lid_mappings);
                                let is_read = u.action.read.unwrap_or(true);

                                if is_read {
                                    let candidate_keys = get_chat_candidate_keys(&raw_chat, &lid_mappings);
                                    let bare_digits: String = raw_chat.chars().filter(|c| c.is_ascii_digit()).collect();
                                    if let Ok(mut guard) = CHATS.lock() {
                                        if let Some(ref mut map) = *guard {
                                            for (key, chat) in map.iter_mut() {
                                                if candidate_keys.contains(key)
                                                    || chat_ids_match(key, &raw_chat, &lid_mappings)
                                                    || chat_ids_match(key, &chat_id, &lid_mappings)
                                                    || (!bare_digits.is_empty() && bare_digits.len() >= 7 && key.contains(&bare_digits))
                                                {
                                                    chat.unreadCount = 0;
                                                }
                                            }
                                        }
                                    }
                                    save_global_cache_to_disk_throttled(false);
                                    // Direct notification of read chat to C#
                                    notify_chat_read(&chat_id);
                                    notify_chat_read(&raw_chat);
                                    for k in candidate_keys {
                                        notify_chat_read(&k);
                                    }
                                }
                            }
                            // Deleted for me on the phone or another linked device, or the echo
                            // of a delete made here (F-SYNC-07).
                            Event::DeleteMessageForMeUpdate(u) => {
                                deleted_for_me::on_remote(&u.chat_jid.to_string(), &u.message_id, u.from_me);
                            }
                            Event::DirtyState(ds) => {
                                if matches!(
                                    ds.dirty_type,
                                    whatsapp_rust::wacore::iq::dirty::DirtyType::SyncdAppState
                                        | whatsapp_rust::wacore::iq::dirty::DirtyType::AccountSync
                                ) {
                                    let client_clone = client.clone();
                                    tokio::spawn(async move {
                                        let _ = client_clone.resync_app_state(
                                            [whatsapp_rust::WAPatchName::RegularLow],
                                            whatsapp_rust::AppStateResyncMode::Incremental,
                                        ).await;
                                    });
                                }
                            }
                            Event::ServerAck(ack) => {
                                // Acks also cover receipts, notifications and calls, whose IDs
                                // can look like a message's (REL-SEND-02).
                                if ack.class.as_deref() == Some("message") {
                                    handle_message_ack(
                                        &ack.id,
                                        ack.timestamp.map(|t| t.timestamp()),
                                        ack.error.as_deref(),
                                    );
                                }
                            }
                            Event::StreamError(e) if e.code == "429" => {
                                // The server asked us to slow down: leave the library's longer
                                // backoff alone until the next connection (reconnect.rs).
                                reconnect::SERVER_ASKED_TO_SLOW_DOWN.store(true, std::sync::atomic::Ordering::SeqCst);
                                bridge_log(BRIDGE_LOG_WARNING, "WhatsApp asked the app to slow down (stream error 429); reconnecting on its schedule.");
                            }
                            _ => {}
                        }
                    }
                }
            })
            .on_message({
                let cache_path = cache_path_msg;
                let client_ref = client_ref_msg;
                move |ctx| {
                    let _cache_path = cache_path.clone();
                    let client_ref = client_ref.clone();
                    async move {
                        let _msg_guard = HandlerActiveGuard::new(&ACTIVE_MESSAGE_HANDLERS);
                        // Plan-09 A2: every live message the library hands over. With no
                        // durability hook it has already acknowledged it to WhatsApp (R1).
                        counters::add(Count::Received);
                        let (client_pn_user, client_lid_user) = if let Ok(guard) = client_ref.lock() {
                            if let Some(ref c) = *guard {
                                (
                                    c.pn().as_ref().map(|p| p.user.to_string()).unwrap_or_default(),
                                    c.lid().as_ref().map(|l| l.user.to_string()).unwrap_or_default(),
                                )
                            } else {
                                (String::new(), String::new())
                            }
                        } else {
                            (String::new(), String::new())
                        };

                        let is_self_or_broadcast = |s: &str| -> bool {
                            if s.is_empty() || s == "status@broadcast" {
                                return true;
                            }
                            let u = s.split('@').next().unwrap_or("").split(':').next().unwrap_or("");
                            (!client_pn_user.is_empty() && u == client_pn_user)
                                || (!client_lid_user.is_empty() && u == client_lid_user)
                        };

                        let mut raw_chat_id = ctx.info.source.chat.to_string();
                        if raw_chat_id == "status@broadcast" {
                            counters::add(Count::StatusBroadcast);
                            return;
                        }

                        // When is_from_me is true on an incoming sync stanza from primary phone,
                        // or if raw_chat_id is a self-fanout, resolve the destination chat ID
                        // from source.recipient, recursive device_sent_message, or context_info.
                        if is_self_or_broadcast(&raw_chat_id) || ctx.info.source.is_from_me {
                            let mut resolved_dest = None;
                            if let Some(ref r) = ctx.info.source.recipient {
                                let r_str = r.to_string();
                                if !is_self_or_broadcast(&r_str) {
                                    resolved_dest = normalize_destination_string(&r_str);
                                }
                            }
                            if resolved_dest.is_none() {
                                if let Some(d) = extract_destination_jid_from_msg(&ctx.message) {
                                    if !is_self_or_broadcast(&d) {
                                        resolved_dest = Some(d);
                                    }
                                }
                            }

                            // Check peer_recipient_pn from stanza envelope (present on mobile phone-sent DSM messages)
                            if let Some(ref peer_pn) = ctx.info.peer_recipient_pn {
                                let pn_str = peer_pn.to_string();
                                if let Some(norm_pn) = normalize_destination_string(&pn_str) {
                                    if norm_pn.ends_with("@s.whatsapp.net") {
                                        if let Some(ref d) = resolved_dest {
                                            if d.ends_with("@lid") {
                                                let lid_u = d.split('@').next().unwrap_or(d).split(':').next().unwrap_or(d);
                                                let pn_u = norm_pn.split('@').next().unwrap_or(&norm_pn).split(':').next().unwrap_or(&norm_pn);
                                                if !lid_u.is_empty() && !pn_u.is_empty() {
                                                    record_lid_pn_global(lid_u, pn_u);
                                                    if let Ok(guard) = client_ref.lock() {
                                                        if let Some(ref c) = *guard {
                                                            let c = c.clone();
                                                            let lu = lid_u.to_string();
                                                            let pu = pn_u.to_string();
                                                            tokio::spawn(async move {
                                                                let _ = c.add_lid_pn_mapping(&lu, &pu, whatsapp_rust::wacore::types::lid_pn::LearningSource::Other).await;
                                                            });
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        resolved_dest = Some(norm_pn);
                                    }
                                }
                            }

                            // If resolved_dest is missing or an unresolved LID, inspect context_info
                            // because mobile WhatsApp DSM often stores the real phone number in context_info.remote_jid
                            let needs_context_check = match resolved_dest.as_deref() {
                                None => true,
                                Some(d) => d.ends_with("@lid"),
                            };
                            if needs_context_check {
                                if let Some(ci) = get_context_info(&ctx.message) {
                                    if let Some(ref r) = ci.remote_jid {
                                        if !is_self_or_broadcast(r) {
                                            if let Some(norm) = normalize_destination_string(r) {
                                                if norm.ends_with("@s.whatsapp.net") {
                                                    // Learn and persist LID <-> PN mapping immediately
                                                    if let Some(ref d) = resolved_dest {
                                                        if d.ends_with("@lid") {
                                                            let lid_u = d.split('@').next().unwrap_or(d).split(':').next().unwrap_or(d);
                                                            let pn_u = norm.split('@').next().unwrap_or(&norm).split(':').next().unwrap_or(&norm);
                                                            if !lid_u.is_empty() && !pn_u.is_empty() {
                                                                record_lid_pn_global(lid_u, pn_u);
                                                                if let Ok(guard) = client_ref.lock() {
                                                                    if let Some(ref c) = *guard {
                                                                        let c = c.clone();
                                                                        let lu = lid_u.to_string();
                                                                        let pu = pn_u.to_string();
                                                                        tokio::spawn(async move {
                                                                            let _ = c.add_lid_pn_mapping(&lu, &pu, whatsapp_rust::wacore::types::lid_pn::LearningSource::Other).await;
                                                                        });
                                                                    }
                                                                }
                                                            }
                                                        }
                                                    }
                                                    resolved_dest = Some(norm);
                                                } else if resolved_dest.is_none() {
                                                    resolved_dest = Some(norm);
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            if let Some(dest) = resolved_dest {
                                raw_chat_id = dest;
                            }
                        }

                        // Harvest sender push name / verified business name on ALL incoming stanzas (including reactions & empty stubs)
                        let early_sender_str = ctx.info.source.sender.to_string();
                        let early_is_outgoing = ctx.info.source.is_from_me || is_self_or_broadcast(&early_sender_str);
                        let early_pn = {
                            let pn = ctx.info.push_name.as_str().trim();
                            if is_valid_push_name_str(pn) {
                                Some(pn.to_string())
                            } else {
                                ctx.info.verified_name.as_ref()
                                    .and_then(|v| v.name.as_deref())
                                    .map(|s| s.trim())
                                    .filter(|s| is_valid_push_name_str(s))
                                    .map(|s| s.to_string())
                            }
                        };
                        let mut early_learned_pushname = false;
                        if !early_is_outgoing {
                            if let Some(ref salt) = ctx.info.source.sender_alt {
                                if salt.is_pn() && early_sender_str.ends_with("@lid") {
                                    let lid_u = bare_user_part(&early_sender_str);
                                    let pn_u = bare_user_part(&salt.user);
                                    if !lid_u.is_empty() && !pn_u.is_empty() && pn_u.chars().all(|c| c.is_ascii_digit()) {
                                        record_lid_pn_global(lid_u, pn_u);
                                    }
                                } else if salt.is_lid() && !early_sender_str.ends_with("@lid") {
                                    let lid_u = bare_user_part(&salt.user);
                                    let pn_u = bare_user_part(&early_sender_str);
                                    if !lid_u.is_empty() && !pn_u.is_empty() && pn_u.chars().all(|c| c.is_ascii_digit()) {
                                        record_lid_pn_global(lid_u, pn_u);
                                    }
                                }
                            }
                            if let Some(ref pn_val) = early_pn {
                                let alt_s = ctx.info.source.sender_alt.as_ref().map(|j| j.to_string()).unwrap_or_default();
                                let chat_target = if !ctx.info.source.is_group { raw_chat_id.as_str() } else { "" };
                                if record_pushname_global(&[&early_sender_str, &alt_s, chat_target], pn_val) {
                                    early_learned_pushname = true;
                                }
                            }
                        }

                        // Handle incoming emoji reactions in real-time
                        if let Some(rm) = ctx.message.reaction_message.as_option() {
                            let target_key = rm.key.as_option();
                            let target_id = target_key.and_then(|k| k.id.as_deref());
                            let emoji = rm.text.as_deref().unwrap_or("").trim();
                            if let Some(tid) = target_id {
                                let lid_mappings = {
                                    let g = LID_MAPPINGS.lock_or_recover();
                                    g.clone().unwrap_or_default()
                                };
                                let raw_sender_jid = ctx.info.source.sender.to_string();
                                let mut lid_mappings = lid_mappings;
                                if let Some(ref sender_alt) = ctx.info.source.sender_alt {
                                    if sender_alt.is_pn() {
                                        let pn_u = sender_alt.user.to_string();
                                        let lid_u = if raw_sender_jid.ends_with("@lid") {
                                            raw_sender_jid.split('@').next().unwrap_or(&raw_sender_jid).split(':').next().unwrap_or(&raw_sender_jid)
                                        } else {
                                            raw_chat_id.split('@').next().unwrap_or(&raw_chat_id).split(':').next().unwrap_or(&raw_chat_id)
                                        };
                                        if !lid_u.is_empty() && !pn_u.is_empty() {
                                            lid_mappings.insert(lid_u.to_string(), pn_u.clone());
                                            lid_mappings.insert(format!("{}@lid", lid_u), format!("{}@s.whatsapp.net", pn_u));
                                            record_lid_pn_global(lid_u, &pn_u);
                                        }
                                    }
                                }
                                let chat_id = canonicalize_chat_id(&raw_chat_id, &lid_mappings);
                                let is_from_me = ctx.info.source.is_from_me || is_self_or_broadcast(&raw_sender_jid);
                                let sender_jid = if is_from_me {
                                    "me".to_string()
                                } else {
                                    canonicalize_chat_id(&raw_sender_jid, &lid_mappings)
                                };
                                let sender_name = if is_from_me {
                                    Some("You".to_string())
                                } else {
                                    let contact_names = {
                                        let guard = CONTACT_NAMES.lock_or_recover();
                                        guard.clone().unwrap_or_default()
                                    };
                                    let pushnames = {
                                        let guard = PUSHNAMES.lock_or_recover();
                                        guard.clone().unwrap_or_default()
                                    };
                                    let pn_str = early_pn.as_deref().unwrap_or("");
                                    let opt_pn = if !pn_str.is_empty() { Some(pn_str) } else { None };
                                    Some(resolve_sender_name(
                                        &sender_jid,
                                        opt_pn,
                                        &contact_names,
                                        &pushnames,
                                        &lid_mappings,
                                    ))
                                };

                                let mut updated_msg = None;
                                if let Ok(mut msgs_guard) = MESSAGES.lock() {
                                    if let Some(ref mut msgs_map) = *msgs_guard {
                                        let apply_to_list = |list: &mut Vec<NativeMessage>| -> Option<NativeMessage> {
                                            for m in list.iter_mut() {
                                                if m.id == tid {
                                                    let mut details = m.reactionDetails.take().unwrap_or_else(|| {
                                                        m.reactions.iter().map(|e| NativeReaction {
                                                            emoji: e.clone(),
                                                            senderId: "unknown".to_string(),
                                                            senderName: None,
                                                            isFromMe: false,
                                                        }).collect()
                                                    });

                                                    // Remove prior reaction by this participant (or 'me' if from me)
                                                    details.retain(|r| {
                                                        if is_from_me {
                                                            !r.isFromMe && r.senderId != "me" && r.senderId != raw_sender_jid && r.senderId != sender_jid
                                                        } else {
                                                            r.senderId != raw_sender_jid && r.senderId != sender_jid
                                                        }
                                                    });

                                                    if !emoji.is_empty() {
                                                        details.push(NativeReaction {
                                                            emoji: emoji.to_string(),
                                                            senderId: sender_jid.clone(),
                                                            senderName: sender_name.clone(),
                                                            isFromMe: is_from_me,
                                                        });
                                                    }

                                                    let mut distinct_emojis = Vec::new();
                                                    for r in &details {
                                                        if !distinct_emojis.contains(&r.emoji) {
                                                            distinct_emojis.push(r.emoji.clone());
                                                        }
                                                    }
                                                    m.reactions = distinct_emojis;
                                                    m.reactionDetails = Some(details);
                                                    return Some(m.clone());
                                                }
                                            }
                                            None
                                        };

                                        if let Some(list) = msgs_map.get_mut(&chat_id) {
                                            updated_msg = apply_to_list(list);
                                        }
                                        if updated_msg.is_none() {
                                            for (k, list) in msgs_map.iter_mut() {
                                                if chat_ids_match(k, &chat_id, &lid_mappings) || chat_ids_match(k, &raw_chat_id, &lid_mappings) {
                                                    if let Some(m) = apply_to_list(list) {
                                                        updated_msg = Some(m);
                                                        break;
                                                    }
                                                }
                                            }
                                        }
                                        if updated_msg.is_none() {
                                            for (_, list) in msgs_map.iter_mut() {
                                                if let Some(m) = apply_to_list(list) {
                                                    updated_msg = Some(m);
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                }
                                if let Some(m) = updated_msg {
                                    save_global_cache_to_disk_throttled(false);
                                    emit_message(&m);
                                }
                                if early_learned_pushname {
                                    request_name_backfill();
                                }
                            }
                            counters::add(Count::Reaction);
                            return;
                        }

                        // Part 2e: the HD copy of a photo or video marks the standard copy HD and
                        // gives it the HD file's download parameters; it never shows on its own.
                        if let Some(hd) = hd_media::hd_copy(&ctx.message) {
                            let hd_extracted = extract_full_media_info(hd.media);
                            let mut updated = None;
                            if hd_extracted.media_type == hd.media_type {
                                if let Some(dp) = hd_extracted.download_params {
                                    let source = &ctx.info.source;
                                    let sender = source.sender.to_string();
                                    let participant = (source.is_group && !source.is_from_me).then_some(sender.as_str());
                                    let dp = dp.with_origin(&source.chat.to_string(), source.is_from_me, participant);
                                    hd_media::register(&hd.parent_id, hd_media::HdInfo { file_size: hd_extracted.file_size });
                                    MEDIA_PARAMS.lock_or_recover().get_or_insert_with(HashMap::new).insert(hd.parent_id.clone(), dp);
                                    let mut msgs_guard = MESSAGES.lock_or_recover();
                                    if let Some(m) = msgs_guard
                                        .as_mut()
                                        .and_then(|map| map.values_mut().flat_map(|l| l.iter_mut()).find(|m| m.id == hd.parent_id))
                                    {
                                        if hd_media::apply(m) {
                                            updated = Some(m.clone());
                                        }
                                    }
                                }
                            }
                            // SEC-LOG-01: the kind and whether it matched, nothing else.
                            bridge_log(
                                BRIDGE_LOG_INFO,
                                &format!(
                                    "HD copy of a {} received; standard copy {}",
                                    hd.media_type,
                                    if updated.is_some() { "marked HD" } else { "not here yet, or the copy was unusable" }
                                ),
                            );
                            if let Some(m) = updated {
                                save_global_cache_to_disk_throttled(false);
                                emit_message(&m);
                            }
                            if early_learned_pushname {
                                request_name_backfill();
                            }
                            counters::add(Count::HdCopy);
                            return;
                        }

                        let extracted = extract_full_media_info(&ctx.message);
                        let is_real_media = !extracted.media_type.is_empty() && extracted.media_type != "text";
                        // Skip empty protocol, sync or stub messages (e.g. E2EE notices, security alerts)
                        if !is_real_media && extracted.text.trim().is_empty() {
                            if early_learned_pushname {
                                request_name_backfill();
                            }
                            counters::add(Count::NothingToShow);
                            return;
                        }

                        if let Some(line) = downloads::note_media(extracted.media_type, extracted.download_params.is_some(), extracted.thumbnail_base64.is_some()) {
                            bridge_log(BRIDGE_LOG_INFO, &line);
                        }
                        // A standard copy whose HD copy came first keeps the HD file's parameters.
                        if let Some(dp) = extracted.download_params.filter(|_| hd_media::lookup(&ctx.info.id.to_string()).is_none()) {
                            // The chat and sender as WhatsApp knows them, for a re-upload request.
                            let source = &ctx.info.source;
                            let sender = source.sender.to_string();
                            let participant = (source.is_group && !source.is_from_me).then_some(sender.as_str());
                            let dp = dp.with_origin(&source.chat.to_string(), source.is_from_me, participant);
                            let mut mp_guard = MEDIA_PARAMS.lock_or_recover();
                            let mp = mp_guard.get_or_insert_with(HashMap::new);
                            mp.insert(ctx.info.id.to_string(), dp);
                        }

                        let mut lid_mappings = {
                            let g = LID_MAPPINGS.lock_or_recover();
                            g.clone().unwrap_or_default()
                        };

                        let mut learned_lid = false;
                        if raw_chat_id.ends_with("@lid") {
                            let user_part = bare_user_part(&raw_chat_id).to_string();
                            if !lid_mappings.contains_key(&user_part) {
                                let client_opt = client_ref.lock().ok().and_then(|g| g.clone());
                                let mut pn_opt = None;
                                if let Some(ref c) = client_opt {
                                    // Fast local cache/DB lookup only; never block message pipeline on network usync IQ
                                    pn_opt = c.get_phone_number_for_lid(&user_part).await;
                                    if pn_opt.is_none() {
                                        if let Ok(lid_jid) = raw_chat_id.parse::<whatsapp_rust::wacore_binary::Jid>() {
                                            let c_bg = c.clone();
                                            let lid_str_bg = raw_chat_id.clone();
                                            let lid_user_bg = user_part.clone();
                                            tokio::spawn(async move {
                                                let sid = c_bg.generate_request_id();
                                                let spec = whatsapp_rust::wacore::iq::usync::LidQuerySpec::new(vec![lid_jid.to_non_ad()], sid);
                                                if let Ok(resp) = c_bg.execute(spec).await {
                                                    for mapping in resp.lid_mappings {
                                                        let clean_m = bare_user_part(&mapping.phone_number).to_string();
                                                        let _ = c_bg.add_lid_pn_mapping(&mapping.lid, &clean_m, whatsapp_rust::wacore::types::lid_pn::LearningSource::Usync).await;
                                                        record_lid_pn_global(&mapping.lid, &clean_m);
                                                        if bare_user_part(&mapping.lid) == lid_user_bg {
                                                            let canon_pn = format!("{}@s.whatsapp.net", clean_m);
                                                            notify_history_chunk(&lid_str_bg);
                                                            notify_history_chunk(&canon_pn);
                                                        }
                                                    }
                                                }
                                            });
                                        }
                                    }
                                }
                                if let Some(pn) = pn_opt {
                                    let clean_pn = bare_user_part(&pn).to_string();
                                    if !lid_mappings.contains_key(&user_part) {
                                        learned_lid = true;
                                    }
                                    lid_mappings.insert(user_part.clone(), clean_pn.clone());
                                    lid_mappings.insert(format!("{}@lid", user_part), format!("{}@s.whatsapp.net", clean_pn));
                                    record_lid_pn_global(&user_part, &clean_pn);
                                }
                            }
                        }

                        let contact_names = {
                            let g = CONTACT_NAMES.lock_or_recover();
                            g.clone().unwrap_or_default()
                        };

                        let mut chat_id = canonicalize_chat_id(&raw_chat_id, &lid_mappings);
                        if chat_id.ends_with("@lid") {
                            if let Ok(guard) = CHATS.lock() {
                                if let Some(ref map) = *guard {
                                    for (k, _) in map.iter() {
                                        if chat_ids_match(k, &chat_id, &lid_mappings) && k.ends_with("@s.whatsapp.net") {
                                            chat_id = k.clone();
                                            break;
                                        }
                                    }
                                }
                            }
                        }

                        let raw_sender_id = ctx.info.source.sender.to_string();
                        let is_outgoing = ctx.info.source.is_from_me || is_self_or_broadcast(&raw_sender_id);

                        // Also learn/resolve LID for incoming group participants
                        if !is_outgoing && raw_sender_id.ends_with("@lid") && !raw_chat_id.ends_with("@lid") {
                            let sender_u = bare_user_part(&raw_sender_id).to_string();
                            if !sender_u.is_empty() && !lid_mappings.contains_key(&sender_u) {
                                let client_opt = client_ref.lock().ok().and_then(|g| g.clone());
                                if let Some(ref c) = client_opt {
                                    if let Some(pn) = c.get_phone_number_for_lid(&sender_u).await {
                                        let clean_pn = bare_user_part(&pn).to_string();
                                        lid_mappings.insert(sender_u.clone(), clean_pn.clone());
                                        lid_mappings.insert(format!("{}@lid", sender_u), format!("{}@s.whatsapp.net", clean_pn));
                                        record_lid_pn_global(&sender_u, &clean_pn);
                                        learned_lid = true;
                                    } else if let Ok(s_jid) = raw_sender_id.parse::<whatsapp_rust::wacore_binary::Jid>() {
                                        let c_bg = c.clone();
                                        tokio::spawn(async move {
                                            if let Ok(info_map) = c_bg.contacts().get_user_info(&[s_jid.to_non_ad()]).await {
                                                let mut got = false;
                                                for ui in info_map.values() {
                                                    let lid_opt = ui.lid.as_ref().or_else(|| if ui.jid.is_lid() { Some(&ui.jid) } else { None });
                                                    let pn_opt = if ui.jid.is_pn() { Some(&ui.jid) } else { None };
                                                    if let (Some(l), Some(pn)) = (lid_opt, pn_opt) {
                                                        let lu = bare_user_part(&l.user);
                                                        let pu = bare_user_part(&pn.user);
                                                        if !lu.is_empty() && !pu.is_empty() && pu.chars().all(|c| c.is_ascii_digit()) {
                                                            let _ = c_bg.add_lid_pn_mapping(lu, pu, whatsapp_rust::wacore::types::lid_pn::LearningSource::Usync).await;
                                                            record_lid_pn_global(lu, pu);
                                                            got = true;
                                                        }
                                                    }
                                                    let j_s = ui.jid.to_string();
                                                    let l_s = ui.lid.as_ref().map(|j| j.to_string()).unwrap_or_default();
                                                    if let Some(vname) = ui.verified_name.as_ref().and_then(|v| v.name.as_deref()) {
                                                        if record_pushname_global(&[&j_s, &l_s], vname) {
                                                            got = true;
                                                        }
                                                    }
                                                    if let Some(ref uname) = ui.username {
                                                        if record_pushname_global(&[&j_s, &l_s], uname.as_str()) {
                                                            got = true;
                                                        }
                                                    }
                                                }
                                                if got {
                                                    // The backfill announces every chat whose names change.
                                                    request_name_backfill();
                                                }
                                            }
                                        });
                                    }
                                }
                            }
                        }

                        // Learn contact LID mapping on incoming messages from peer or sender_alt
                        if !is_outgoing {
                            if let Some(ref sender_alt) = ctx.info.source.sender_alt {
                                if sender_alt.is_pn() {
                                    let pn_u = sender_alt.user.to_string();
                                    let lid_u = if raw_sender_id.ends_with("@lid") {
                                        raw_sender_id.split('@').next().unwrap_or(&raw_sender_id).split(':').next().unwrap_or(&raw_sender_id)
                                    } else {
                                        raw_chat_id.split('@').next().unwrap_or(&raw_chat_id).split(':').next().unwrap_or(&raw_chat_id)
                                    };
                                    if !lid_u.is_empty() && !pn_u.is_empty() {
                                        if !lid_mappings.contains_key(lid_u) {
                                            learned_lid = true;
                                        }
                                        lid_mappings.insert(lid_u.to_string(), pn_u.clone());
                                        lid_mappings.insert(format!("{}@lid", lid_u), format!("{}@s.whatsapp.net", pn_u));
                                        record_lid_pn_global(lid_u, &pn_u);
                                        if raw_chat_id.ends_with("@lid") {
                                            raw_chat_id = format!("{}@s.whatsapp.net", pn_u);
                                            chat_id = raw_chat_id.clone();
                                        }
                                    }
                                } else if sender_alt.is_lid() && !raw_sender_id.ends_with("@lid") {
                                    let lid_u = bare_user_part(&sender_alt.user);
                                    let pn_u = bare_user_part(&raw_sender_id);
                                    if !lid_u.is_empty() && !pn_u.is_empty() && pn_u.chars().all(|c| c.is_ascii_digit()) {
                                        if !lid_mappings.contains_key(lid_u) {
                                            learned_lid = true;
                                        }
                                        lid_mappings.insert(lid_u.to_string(), pn_u.to_string());
                                        lid_mappings.insert(format!("{}@lid", lid_u), format!("{}@s.whatsapp.net", pn_u));
                                        record_lid_pn_global(lid_u, pn_u);
                                    }
                                }
                            }
                            if raw_sender_id.ends_with("@lid") && (chat_id.ends_with("@s.whatsapp.net") || raw_chat_id.ends_with("@s.whatsapp.net")) {
                                let sender_u = raw_sender_id.split('@').next().unwrap_or(&raw_sender_id).split(':').next().unwrap_or(&raw_sender_id);
                                let target_c = if chat_id.ends_with("@s.whatsapp.net") { &chat_id } else { &raw_chat_id };
                                let chat_u = target_c.split('@').next().unwrap_or(target_c).split(':').next().unwrap_or(target_c);
                                if !sender_u.is_empty() && !chat_u.is_empty() && chat_u.chars().all(|c| c.is_ascii_digit()) {
                                    if !lid_mappings.contains_key(sender_u) {
                                        learned_lid = true;
                                    }
                                    lid_mappings.insert(sender_u.to_string(), chat_u.to_string());
                                    lid_mappings.insert(format!("{}@lid", sender_u), format!("{}@s.whatsapp.net", chat_u));
                                    record_lid_pn_global(sender_u, chat_u);
                                }
                            }
                        }
                        let sender_id = if is_outgoing {
                            "me".to_string()
                        } else {
                            canonicalize_chat_id(&raw_sender_id, &lid_mappings)
                        };
                        let msg_id = ctx.info.id.to_string();
                        let is_group = chat_id.ends_with("@g.us");

                        let pn_str = early_pn.as_deref().unwrap_or("");
                        let mut learned_new_push = early_learned_pushname;
                        if !is_outgoing && !pn_str.is_empty() {
                            let alt_s = ctx.info.source.sender_alt.as_ref().map(|j| j.to_string()).unwrap_or_default();
                            let chat_t1 = if !is_group { chat_id.as_str() } else { "" };
                            let chat_t2 = if !is_group { raw_chat_id.as_str() } else { "" };
                            if record_pushname_global(&[&sender_id, &raw_sender_id, &alt_s, chat_t1, chat_t2], pn_str) {
                                learned_new_push = true;
                            }
                        }

                        let pushnames = {
                            let pn_guard = PUSHNAMES.lock_or_recover();
                            pn_guard.clone().unwrap_or_default()
                        };

                        let group_names = {
                            let gn_guard = GROUP_NAMES.lock_or_recover();
                            gn_guard.clone().unwrap_or_default()
                        };

                        let sender_name = if is_outgoing {
                            "You".to_string()
                        } else {
                            resolve_sender_name(&sender_id, Some(pn_str), &contact_names, &pushnames, &lid_mappings)
                        };

                        let (quoted_text, quoted_sender, quoted_participant) = if let Some(ci) = get_context_info(&ctx.message) {
                            let qtext = if let Some(qm) = ci.quoted_message.as_option() {
                                let (_, t) = extract_message_info(qm);
                                if !t.is_empty() { Some(t) } else { None }
                            } else {
                                None
                            };
                            let qparticipant = ci.participant.as_deref().map(|p| {
                                canonicalize_chat_id(p, &lid_mappings)
                            });
                            let qsender = qparticipant.as_deref().map(|p| {
                                resolve_sender_name(p, None, &contact_names, &pushnames, &lid_mappings)
                            });
                            (qtext, qsender, qparticipant)
                        } else {
                            (None, None, None)
                        };

                        let msg_ts = ctx.info.timestamp.timestamp();
                        let now_ts = if msg_ts > 0 { msg_ts } else {
                            std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .map(|d| d.as_secs() as i64)
                                .unwrap_or(0)
                        };

                        let raw_chat_user = raw_chat_id.split('@').next().unwrap_or("").split(':').next().unwrap_or("");
                        let is_self_chat = (!client_pn_user.is_empty() && raw_chat_user == client_pn_user)
                            || (!client_lid_user.is_empty() && raw_chat_user == client_lid_user);

                        let initial_status = if is_outgoing {
                            if is_self_chat {
                                3
                            } else {
                                let pending_status = {
                                    let pr_guard = PENDING_RECEIPTS.lock_or_recover();
                                    pr_guard.as_ref().and_then(|m| m.get(&msg_id).copied()).unwrap_or(1)
                                };
                                pending_status
                            }
                        } else {
                            0
                        };

                        let mut target_key = {
                            let mut key = None;
                            if let Ok(guard) = CHATS.lock() {
                                if let Some(ref map) = *guard {
                                    if let Some(k) = map.keys().find(|k| chat_ids_match(k, &chat_id, &lid_mappings)) {
                                        key = Some(k.clone());
                                    }
                                }
                            }
                            if key.is_none() {
                                if let Ok(guard) = MESSAGES.lock() {
                                    if let Some(ref map) = *guard {
                                        if let Some(k) = map.keys().find(|k| chat_ids_match(k, &chat_id, &lid_mappings)) {
                                            key = Some(k.clone());
                                        }
                                    }
                                }
                            }
                            key.unwrap_or_else(|| chat_id.clone())
                        };

                        if target_key.ends_with("@lid") {
                            let lid_user = target_key.split('@').next().unwrap_or(&target_key).split(':').next().unwrap_or(&target_key);
                            let matched_pn_chat = if let Ok(guard) = CHATS.lock() {
                                if let Some(ref map) = *guard {
                                    map.iter().find(|(k, c)| {
                                        k.ends_with("@s.whatsapp.net") && (
                                            (contact_names.contains_key(lid_user) && c.title == contact_names[lid_user])
                                            || (pushnames.contains_key(lid_user) && c.title == pushnames[lid_user])
                                        )
                                    }).map(|(k, _)| k.clone())
                                } else {
                                    None
                                }
                            } else {
                                None
                            };
                            if let Some(pn_chat) = matched_pn_chat {
                                let pn_u = pn_chat.split('@').next().unwrap_or(&pn_chat).split(':').next().unwrap_or(&pn_chat);
                                record_lid_pn_global(lid_user, pn_u);
                                learned_lid = true;
                                target_key = pn_chat;
                            }
                        }

                        let (edit_target_id, revoke_target_id) = if let Some(pm) = ctx.message.protocol_message.as_option() {
                            let target = pm.key.as_option().and_then(|k| k.id.as_deref()).map(|s| s.to_string());
                            if pm.r#type == Some(wa::message::protocol_message::Type::Revoke) {
                                (None, target)
                            } else if pm.r#type == Some(wa::message::protocol_message::Type::MessageEdit) || pm.edited_message.is_set() {
                                (target, None)
                            } else {
                                (None, None)
                            }
                        } else {
                            (None, None)
                        };
                        let is_edit = edit_target_id.is_some();
                        let is_revoke = revoke_target_id.is_some();
                        let final_msg_id = if let Some(ref tid) = edit_target_id {
                            tid.clone()
                        } else if let Some(ref tid) = revoke_target_id {
                            tid.clone()
                        } else {
                            msg_id.clone()
                        };
                        // The delete got here before its message, or this is a late edit or
                        // "delete for everyone" of a message deleted for me: don't bring it back.
                        if deleted_for_me::contains(&final_msg_id) {
                            if learned_lid || learned_new_push {
                                request_name_backfill();
                            }
                            counters::add(Count::DeletedForMe);
                            return;
                        }

                        let (eff_text, eff_media_type) = if is_revoke {
                            (if is_outgoing { "You deleted this message".to_string() } else { "This message was deleted".to_string() }, "revoked".to_string())
                        } else {
                            (extracted.text, extracted.media_type.to_string())
                        };

                        let mut native_msg = NativeMessage {
                            id: final_msg_id.clone(),
                            chatId: target_key.clone(),
                            senderId: sender_id.clone(),
                            senderName: sender_name,
                            isOutgoing: is_outgoing,
                            text: eff_text,
                            mediaType: eff_media_type,
                            quotedText: quoted_text,
                            quotedSender: quoted_sender,
                            quotedParticipant: quoted_participant,
                            reactions: Vec::new(),
                            reactionDetails: None,
                            timestamp: now_ts,
                            status: initial_status,
                            mediaUrl: None,
                            fileName: if is_revoke { None } else { extracted.file_name },
                            fileSize: if is_revoke { None } else { extracted.file_size },
                            mimeType: if is_revoke { None } else { extracted.mime_type },
                            thumbnailBase64: if is_revoke { None } else { extracted.thumbnail_base64 },
                            caption: if is_revoke { None } else { extracted.caption },
                            durationSeconds: if is_revoke { None } else { extracted.duration_seconds },
                            isEdited: is_edit,
                            isRevoked: is_revoke,
                            isHd: false,
                        };
                        if !is_edit && !is_revoke {
                            hd_media::apply(&mut native_msg);
                        }

                        // Add to messages map
                        {
                            let mut msgs_guard = MESSAGES.lock_or_recover();
                            let msgs_map = msgs_guard.get_or_insert_with(HashMap::new);
                            let list = msgs_map.entry(target_key.clone()).or_default();
                            // Plan-09 A2: counted inside the lock, so a cache copy taken after this
                            // point holds the message and counts it as saved.
                            let looked_up = if is_edit || is_revoke { &final_msg_id } else { &msg_id };
                            let known = list.iter().any(|m| &m.id == looked_up);
                            counters::add(if known { Count::StoredKnown } else { Count::StoredNew });
                            if is_edit {
                                if let Some(pos) = list.iter().position(|m| m.id == final_msg_id) {
                                    list[pos].text = native_msg.text.clone();
                                    list[pos].mediaType = native_msg.mediaType.clone();
                                    list[pos].caption = native_msg.caption.clone();
                                    list[pos].isEdited = true;
                                    native_msg = list[pos].clone();
                                } else {
                                    list.push(native_msg.clone());
                                    list.sort_by_key(|m| m.timestamp);
                                }
                            } else if is_revoke {
                                if let Some(pos) = list.iter().position(|m| m.id == final_msg_id) {
                                    list[pos].text = native_msg.text.clone();
                                    list[pos].mediaType = "revoked".to_string();
                                    list[pos].isRevoked = true;
                                    list[pos].isEdited = false;
                                    list[pos].isHd = false;
                                    list[pos].caption = None;
                                    list[pos].fileName = None;
                                    list[pos].fileSize = None;
                                    list[pos].mimeType = None;
                                    list[pos].thumbnailBase64 = None;
                                    list[pos].mediaUrl = None;
                                    list[pos].durationSeconds = None;
                                    list[pos].quotedText = None;
                                    list[pos].quotedSender = None;
                                    list[pos].quotedParticipant = None;
                                    list[pos].reactions.clear();
                                    list[pos].reactionDetails = None;
                                    native_msg = list[pos].clone();
                                } else {
                                    list.push(native_msg.clone());
                                    list.sort_by_key(|m| m.timestamp);
                                }
                            } else {
                                if let Some(pos) = list.iter().position(|m| m.id == msg_id) {
                                    if status_can_transition(list[pos].status, native_msg.status) {
                                        list[pos].status = native_msg.status;
                                    }
                                    if should_upgrade_name(&list[pos].senderName, &native_msg.senderName)
                                    {
                                        list[pos].senderName = native_msg.senderName.clone();
                                    }
                                    native_msg = list[pos].clone();
                                } else {
                                    list.push(native_msg.clone());
                                    list.sort_by_key(|m| m.timestamp);
                                }
                            }
                        }

                        // Update chats map
                        {
                            let mut chats_guard = CHATS.lock_or_recover();
                            let chats_map = chats_guard.get_or_insert_with(HashMap::new);
                            let user_digits = target_key.split('@').next().unwrap_or("").split(':').next().unwrap_or("");

                            let default_title = if is_group {
                                group_names.get(&target_key).cloned().unwrap_or_else(|| "Group Chat".to_string())
                            } else if let Some(cname) = contact_names.get(&target_key).or_else(|| contact_names.get(user_digits)) {
                                cname.clone()
                            } else {
                                format_chat_title(&target_key, None, &contact_names, &pushnames, &group_names, &lid_mappings)
                            };

                            let entry = chats_map.entry(target_key.clone()).or_insert_with(|| NativeChat {
                                id: target_key.clone(),
                                platformId: "WhatsApp".to_string(),
                                title: default_title.clone(),
                                isGroup: is_group,
                                unreadCount: 0,
                                lastMessageTimestamp: now_ts,
                                lastMessage: Some(native_msg.clone()),
                                pictureUrl: None,
                            });

                            if let Some(ref existing_lm) = entry.lastMessage {
                                if existing_lm.id == native_msg.id && !status_can_transition(existing_lm.status, native_msg.status) {
                                    native_msg.status = existing_lm.status;
                                }
                            }
                            // Against the preview's time, not the chat's (2d retest 4).
                            offer_preview(entry, native_msg.clone());
                            if !is_outgoing {
                                entry.unreadCount += 1;
                            }

                            if learned_lid {
                                let mut msgs_guard = MESSAGES.lock_or_recover();
                                if let Some(msgs_map) = msgs_guard.as_mut() {
                                    migrate_lid_entries(chats_map, msgs_map, &lid_mappings, &contact_names, &pushnames);
                                }
                            }
                        }

                        OFFLINE_BRIDGE_PROCESSED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

                        let mut notified_chats: Vec<String> = Vec::new();
                        if learned_lid || learned_new_push {
                            // Other chats whose names change are announced by the backfill.
                            request_name_backfill();
                        }
                        if (ctx.info.unavailable_request_id.is_some() || learned_lid || learned_new_push)
                            && !notified_chats.iter().any(|c| c == &target_key)
                        {
                            notified_chats.push(target_key.clone());
                        }

                        // Throttled cache write to prevent I/O disk thrashing during catch-up sync
                        save_global_cache_to_disk_throttled(false);

                        emit_message(&native_msg);

                        for cid in &notified_chats {
                            notify_history_chunk(cid);
                        }

                        // Coalesced chats updated notification
                        schedule_chats_updated();
                    }
                }
            })
            .build()
            .await
        {
            Ok(b) => b,
            Err(e) => {
                let err_msg = format!("Failed to build WhatsApp bot: {}", e);
                eprintln!("{err_msg}");
                notify_error(&err_msg);
                return;
            }
        };

        if let Ok(mut g) = client_ref.lock() {
            *g = Some(bot.client());
        }
        spawn_reconnect_watch(Arc::downgrade(&bot.client()), conn_epoch);

        bot.run().await;
        eprintln!("WhatsApp bot runner loop exited.");
        if let Ok(mut g) = client_ref.lock() {
            *g = None;
        }
        save_global_cache_to_disk();
        if CONNECTION_EPOCH.load(std::sync::atomic::Ordering::Relaxed) == conn_epoch {
            invoke_sync_progress_cb(-1);
            notify_connection_state(-1);
        }
    });

    if let Ok(mut r) = state.runner.lock() {
        *r = Some(runner);
    }

    0
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_is_client_ready(client_ptr: *mut c_void) -> c_int {
    ffi_guard("wa_is_client_ready", 0, || {
    if client_ptr.is_null() {
        return 0;
    }
    let state = unsafe { &*(client_ptr as *mut WhatsAppBridgeState) };
    match state.client.lock() {
        Ok(guard) => {
            if let Some(ref c) = *guard {
                if c.is_connected() { 1 } else { 0 }
            } else {
                0
            }
        }
        Err(_) => 0,
    }
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_is_runner_alive(client_ptr: *mut c_void) -> c_int {
    ffi_guard("wa_is_runner_alive", 0, || {
    if client_ptr.is_null() {
        return 0;
    }
    let state = unsafe { &*(client_ptr as *mut WhatsAppBridgeState) };
    match state.runner.lock() {
        Ok(guard) => match &*guard {
            Some(h) if !h.is_finished() => 1,
            _ => 0,
        },
        Err(_) => 0,
    }
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_get_chats(_client_ptr: *mut c_void) -> *mut c_char {
    ffi_guard("wa_get_chats", std::ptr::null_mut(), || {
    let chats_vec = chat_list_snapshot();
    let json = serde_json::to_string(&chats_vec).unwrap_or_else(|_| "[]".to_string());
    CString::new(json).unwrap_or_else(|_| CString::new("[]").unwrap()).into_raw()
    })
}

/// The chat list as C# shows it: chats with a message or a title, group subjects filled in,
/// previews enriched with names, newest first. Shared by `wa_get_chats` and the
/// `chatsChanged` event so both always agree.
fn chat_list_snapshot() -> Vec<NativeChat> {
    let mut chats_vec: Vec<NativeChat> = {
        let mut guard = CHATS.lock_or_recover();
        let map = guard.get_or_insert_with(HashMap::new);

        let group_names = {
            let gn_guard = GROUP_NAMES.lock_or_recover();
            gn_guard.clone().unwrap_or_default()
        };
        for (gid, chat) in map.iter_mut() {
            if chat.isGroup && (chat.title == "Group Chat" || chat.title.trim().is_empty()) {
                if let Some(subject) = group_names.get(gid) {
                    let trimmed = subject.trim();
                    if !trimmed.is_empty() {
                        chat.title = trimmed.to_string();
                    }
                }
            }
        }
        map.values().cloned().collect()
    };

    // Retain chats with a message timestamp or valid title, and enrich any stale names on the snapshot
    chats_vec.retain(|c| {
        c.lastMessageTimestamp > 0 || !c.title.trim().is_empty()
    });

    if !chats_vec.is_empty() {
        let mut previews: Vec<NativeMessage> = chats_vec.iter().filter_map(|c| c.lastMessage.clone()).collect();
        enrich_native_messages_from_globals(&mut previews);
        let mut preview_iter = previews.into_iter();
        for c in &mut chats_vec {
            if c.lastMessage.is_some() {
                c.lastMessage = preview_iter.next();
            }
        }
    }

    // Sort newest first
    chats_vec.sort_by(|a, b| b.lastMessageTimestamp.cmp(&a.lastMessageTimestamp));
    chats_vec
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_mark_chat_read(
    client_ptr: *mut c_void,
    chat_id: *const c_char,
) -> c_int {
    ffi_guard("wa_mark_chat_read", -1, || {
    if chat_id.is_null() {
        return -1;
    }

    let raw_chat_id = match unsafe { CStr::from_ptr(chat_id) }.to_str() {
        Ok(s) => s.trim().to_string(),
        Err(_) => return -2,
    };

    let lid_mappings = {
        let g = LID_MAPPINGS.lock_or_recover();
        g.clone().unwrap_or_default()
    };
    let clean_id = canonicalize_chat_id(&raw_chat_id, &lid_mappings);

    let mut changed = false;
    if let Ok(mut guard) = CHATS.lock() {
        if let Some(ref mut map) = *guard {
            for (key, chat) in map.iter_mut() {
                if chat_ids_match(key, &raw_chat_id, &lid_mappings) || chat_ids_match(key, &clean_id, &lid_mappings) {
                    if chat.unreadCount > 0 {
                        chat.unreadCount = 0;
                        changed = true;
                    }
                }
            }
        }
    }

    if changed {
        save_global_cache_to_disk_throttled(false);
    }

    if !client_ptr.is_null() {
        let state = unsafe { &*(client_ptr as *mut WhatsAppBridgeState) };
        let client_opt = match state.client.lock() {
            Ok(guard) => guard.clone(),
            Err(_) => None,
        };
        if let Some(client) = client_opt {
            let rt = state.runtime.clone();
            let clean_jid_str = if clean_id.contains('@') {
                let parts: Vec<&str> = clean_id.split('@').collect();
                let user_part = parts[0].split(':').next().unwrap_or(parts[0]);
                format!("{}@{}", user_part, parts[1])
            } else {
                let user_part = clean_id.split(':').next().unwrap_or(&clean_id);
                format!("{}@s.whatsapp.net", user_part)
            };

            let (unread_msg_ids, max_ts): (Vec<String>, i64) = {
                let msgs_guard = MESSAGES.lock_or_recover();
                let mut ids = Vec::new();
                let mut max_timestamp = 0i64;
                if let Some(ref msgs_map) = *msgs_guard {
                    for (k, list) in msgs_map.iter() {
                        if chat_ids_match(k, &clean_id, &lid_mappings) || chat_ids_match(k, &raw_chat_id, &lid_mappings) {
                            for m in list {
                                if m.timestamp > max_timestamp {
                                    max_timestamp = m.timestamp;
                                }
                                if !m.isOutgoing && m.status < 3 {
                                    ids.push(m.id.clone());
                                }
                            }
                        }
                    }
                }
                if ids.len() > 50 {
                    let split_idx = ids.len() - 50;
                    ids = ids.split_off(split_idx);
                }
                (ids, max_timestamp)
            };

            let alt_jid_str = {
                let u = bare_user_part(&clean_id);
                if clean_jid_str.ends_with("@s.whatsapp.net") {
                    find_lids_for_pn_global(u).into_iter().next().map(|l| format!("{}@lid", l))
                } else if clean_jid_str.ends_with("@lid") {
                    let lg = LID_MAPPINGS.lock_or_recover();
                    lg.as_ref().and_then(|lm| lm.get(u)).map(|p| format!("{}@s.whatsapp.net", bare_user_part(p)))
                } else {
                    None
                }
            };

            let max_ts_val = if max_ts > 0 {
                max_ts
            } else {
                std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
            };

            rt.spawn(async move {
                if let Ok(jid) = clean_jid_str.parse::<whatsapp_rust::wacore_binary::Jid>() {
                    let chat_jid = jid.to_non_ad();
                    let range = Some(whatsapp_rust::features::message_range(max_ts_val, None, Vec::new()));
                    let _ = client.chat_actions().mark_chat_as_read(&chat_jid, true, range.clone()).await;

                    if let Some(ref alt_str) = alt_jid_str {
                        if let Ok(alt_j) = alt_str.parse::<whatsapp_rust::wacore_binary::Jid>() {
                            let _ = client.chat_actions().mark_chat_as_read(&alt_j.to_non_ad(), true, range).await;
                        }
                    }

                    if !unread_msg_ids.is_empty() {
                        let id_refs: Vec<&str> = unread_msg_ids.iter().map(|s| s.as_str()).collect();
                        let _ = client.mark_as_read(&chat_jid, None, &id_refs).await;
                    }
                }
            });
        }
    }

    0
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_get_contacts(_client_ptr: *mut c_void) -> *mut c_char {
    ffi_guard("wa_get_contacts", std::ptr::null_mut(), || {
    let lid_mappings = LID_MAPPINGS.lock().ok().and_then(|g| g.clone()).unwrap_or_default();
    let contacts_vec: Vec<NativeContact> = {
        let cn_guard = CONTACT_NAMES.lock_or_recover();
        let map = cn_guard.as_ref().cloned().unwrap_or_default();
        let mut list = Vec::new();
        let mut seen = HashSet::new();

        for (key, name) in &map {
            let trimmed = name.trim();
            if name_rank(trimmed) != 3 {
                continue;
            }
            let canon = canonicalize_chat_id(key, &lid_mappings);
            if canon.ends_with("@s.whatsapp.net") {
                let user = bare_user_part(&canon);
                if !user.is_empty() && seen.insert(user.to_string()) {
                    list.push(NativeContact {
                        id: canon.clone(),
                        name: trimmed.to_string(),
                        phoneNumber: Some(format!("+{}", user)),
                        platformId: "WhatsApp".to_string(),
                    });
                }
            } else if canon.ends_with("@lid") && seen.insert(canon.clone()) {
                list.push(NativeContact {
                    id: canon,
                    name: trimmed.to_string(),
                    phoneNumber: None,
                    platformId: "WhatsApp".to_string(),
                });
            }
        }
        list.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));
        list
    };
    let json = serde_json::to_string(&contacts_vec).unwrap_or_else(|_| "[]".to_string());
    CString::new(json).unwrap_or_else(|_| CString::new("[]").unwrap()).into_raw()
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_get_contact_name(chat_id: *const c_char) -> *mut c_char {
    ffi_guard("wa_get_contact_name", std::ptr::null_mut(), || {
    if chat_id.is_null() {
        return std::ptr::null_mut();
    }
    let raw = unsafe { CStr::from_ptr(chat_id) }.to_string_lossy();
    let (_, keys) = collect_lookup_keys_global(&raw);

    if let Ok(guard) = CONTACT_NAMES.lock() {
        if let Some(map) = guard.as_ref() {
            if let Some(name) = lookup_first_valid(&keys, map, false) {
                if let Ok(c_str) = CString::new(name) {
                    return c_str.into_raw();
                }
            }
        }
    }
    std::ptr::null_mut()
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_get_push_name(chat_id: *const c_char) -> *mut c_char {
    ffi_guard("wa_get_push_name", std::ptr::null_mut(), || {
    if chat_id.is_null() {
        return std::ptr::null_mut();
    }
    let raw = unsafe { CStr::from_ptr(chat_id) }.to_string_lossy();
    let (_, keys) = collect_lookup_keys_global(&raw);

    if let Ok(guard) = PUSHNAMES.lock() {
        if let Some(map) = guard.as_ref() {
            if let Some(name) = lookup_first_valid(&keys, map, true) {
                if let Ok(c_str) = CString::new(name) {
                    return c_str.into_raw();
                }
            }
        }
    }
    std::ptr::null_mut()
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_get_phone_number(chat_id: *const c_char) -> *mut c_char {
    ffi_guard("wa_get_phone_number", std::ptr::null_mut(), || {
    if chat_id.is_null() {
        return std::ptr::null_mut();
    }
    let raw = unsafe { CStr::from_ptr(chat_id) }.to_string_lossy();
    let clean = raw.strip_prefix("wa_").unwrap_or(&raw);
    let canon = canonicalize_chat_id_global(clean);
    if canon.ends_with("@lid") || canon.ends_with("@g.us") {
        return std::ptr::null_mut();
    }
    let bare = canon.split('@').next().unwrap_or(&canon);

    let digits: String = bare.chars().filter(|c| c.is_ascii_digit()).collect();
    if digits.len() >= 5 {
        let phone = format!("+{}", digits);
        if let Ok(c_str) = CString::new(phone) {
            return c_str.into_raw();
        }
    }
    std::ptr::null_mut()
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_subscribe_presence(client_ptr: *mut c_void, chat_id: *const c_char) -> c_int {
    ffi_guard("wa_subscribe_presence", -1, || {
    if client_ptr.is_null() || chat_id.is_null() {
        return -1;
    }
    let raw = unsafe { CStr::from_ptr(chat_id) }.to_string_lossy();
    let clean = raw.strip_prefix("wa_").unwrap_or(&raw);
    let (canon, alt_jid): (String, Option<Jid>) = {
        let lg = LID_MAPPINGS.lock_or_recover();
        let empty = HashMap::new();
        let lm = lg.as_ref().unwrap_or(&empty);
        let canon = canonicalize_chat_id(clean, lm);
        let bare = bare_user_part(&canon);
        let alt = if canon.ends_with("@lid") {
            lm.get(bare).and_then(|pn| format!("{}@s.whatsapp.net", bare_user_part(pn)).parse().ok())
        } else {
            find_lids_for_pn_global(bare).into_iter().next().and_then(|l| format!("{}@lid", l).parse().ok())
        };
        (canon, alt)
    };
    let canonical_jid_str = if canon.contains('@') {
        canon.clone()
    } else {
        format!("{}@s.whatsapp.net", canon)
    };

    let jid: Jid = match canonical_jid_str.parse() {
        Ok(j) => j,
        Err(_) => return -2,
    };

    let state = unsafe { &*(client_ptr as *mut WhatsAppBridgeState) };
    let client_ref = state.client.clone();
    let rt = state.runtime.clone();

    rt.spawn(async move {
        let mut client_opt = None;
        for _ in 0..25 {
            if let Ok(guard) = client_ref.lock() {
                if let Some(ref c) = *guard {
                    client_opt = Some(c.clone());
                    break;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }

        let c = match client_opt {
            Some(c) => c,
            None => return,
        };

        let _ = c.presence().subscribe(jid.clone()).await;
        if let Some(ref alt) = alt_jid {
            let _ = c.presence().subscribe(alt.clone()).await;
        }
    });
    0
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_get_messages(_client_ptr: *mut c_void, chat_id: *const c_char) -> *mut c_char {
    ffi_guard("wa_get_messages", std::ptr::null_mut(), || {
    if chat_id.is_null() {
        return CString::new("[]").unwrap().into_raw();
    }
    let raw_chat_id = match unsafe { CStr::from_ptr(chat_id) }.to_str() {
        Ok(s) => s,
        Err(_) => return CString::new("[]").unwrap().into_raw(),
    };
    get_messages_paginated_impl(raw_chat_id, 0, i32::MAX, None)
    })
}

/// Returns messages for a chat, paginated.
/// `before_ts`: only return messages with timestamp < before_ts (or before `exclude_id` if same second). 0 means "from the end" (newest).
/// `limit`: max number of messages to return.
/// Returns the messages sorted ascending by timestamp (oldest first within the page).
fn get_messages_paginated_impl(raw_chat_id: &str, before_ts: i64, limit: c_int, exclude_id: Option<&str>) -> *mut c_char {
    let lim = if limit <= 0 { 30 } else { limit as usize };

    // Snapshot candidate keys in O(1) without cloning the full 20k+ LID_MAPPINGS HashMap
    let candidates: Vec<String> = {
        let lg = LID_MAPPINGS.lock_or_recover();
        let rg = PN_TO_LIDS.lock_or_recover();
        let empty = HashMap::new();
        get_chat_candidate_keys_with_rev(raw_chat_id, lg.as_ref().unwrap_or(&empty), rg.as_ref())
    };

    let mut msgs_vec: Vec<NativeMessage> = {
        let guard = MESSAGES.lock_or_recover();
        if let Some(map) = guard.as_ref() {
            let mut refs: Vec<&NativeMessage> = Vec::new();
            let mut matched = false;
            for cand in &candidates {
                if let Some(list) = map.get(cand) {
                    refs.extend(list.iter());
                    matched = true;
                }
            }
            if !matched {
                let lg = LID_MAPPINGS.lock_or_recover();
                let empty = HashMap::new();
                let lid_ref = lg.as_ref().unwrap_or(&empty);
                for (k, list) in map.iter() {
                    if chat_ids_match(k, raw_chat_id, lid_ref) {
                        refs.extend(list.iter());
                    }
                }
            }

            let mut seen = HashSet::new();
            refs.retain(|m| seen.insert(m.id.as_str()));
            refs.sort_by_key(|m| m.timestamp);

            if before_ts > 0 {
                if let Some(ex) = exclude_id.filter(|s| !s.is_empty()) {
                    if let Some(pos) = refs.iter().position(|m| m.id == ex) {
                        refs.truncate(pos);
                    } else {
                        refs.retain(|m| m.timestamp < before_ts || (m.timestamp == before_ts && m.id != ex));
                    }
                } else {
                    refs.retain(|m| m.timestamp < before_ts);
                }
            }

            let start = if refs.len() > lim { refs.len() - lim } else { 0 };
            refs[start..].iter().map(|m| (*m).clone()).collect()
        } else {
            Vec::new()
        }
    };

    enrich_native_messages_from_globals(&mut msgs_vec);

    let json = serde_json::to_string(&msgs_vec).unwrap_or_else(|_| "[]".to_string());
    CString::new(json).unwrap_or_else(|_| CString::new("[]").unwrap()).into_raw()
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_get_messages_paginated(
    _client_ptr: *mut c_void,
    chat_id: *const c_char,
    before_ts: i64,
    limit: c_int,
) -> *mut c_char {
    ffi_guard("wa_get_messages_paginated", std::ptr::null_mut(), || {
    if chat_id.is_null() {
        return CString::new("[]").unwrap().into_raw();
    }
    let raw_chat_id = match unsafe { CStr::from_ptr(chat_id) }.to_str() {
        Ok(s) => s,
        Err(_) => return CString::new("[]").unwrap().into_raw(),
    };
    get_messages_paginated_impl(raw_chat_id, before_ts, limit, None)
    })
}

/// Paginate messages strictly before `before_ts` / `exclude_id` (handles same-second timestamp ties).
#[unsafe(no_mangle)]
pub extern "C" fn wa_get_messages_paginated_before(
    _client_ptr: *mut c_void,
    chat_id: *const c_char,
    before_ts: i64,
    exclude_id: *const c_char,
    limit: c_int,
) -> *mut c_char {
    ffi_guard("wa_get_messages_paginated_before", std::ptr::null_mut(), || {
    if chat_id.is_null() {
        return CString::new("[]").unwrap().into_raw();
    }
    let raw_chat_id = match unsafe { CStr::from_ptr(chat_id) }.to_str() {
        Ok(s) => s,
        Err(_) => return CString::new("[]").unwrap().into_raw(),
    };
    let ex_opt = if exclude_id.is_null() {
        None
    } else {
        unsafe { CStr::from_ptr(exclude_id) }.to_str().ok()
    };
    get_messages_paginated_impl(raw_chat_id, before_ts, limit, ex_opt)
    })
}

/// Returns the total count of locally-cached messages for a chat.
#[unsafe(no_mangle)]
pub extern "C" fn wa_get_message_count(
    _client_ptr: *mut c_void,
    chat_id: *const c_char,
) -> c_int {
    ffi_guard("wa_get_message_count", 0, || {
    if chat_id.is_null() {
        return 0;
    }
    let raw_chat_id = match unsafe { CStr::from_ptr(chat_id) }.to_str() {
        Ok(s) => s,
        Err(_) => return 0,
    };

    let candidates = {
        let lg = LID_MAPPINGS.lock_or_recover();
        let rg = PN_TO_LIDS.lock_or_recover();
        let empty = HashMap::new();
        get_chat_candidate_keys_with_rev(raw_chat_id, lg.as_ref().unwrap_or(&empty), rg.as_ref())
    };
    let guard = MESSAGES.lock_or_recover();
    if let Some(map) = guard.as_ref() {
        let mut count = 0;
        let mut seen = HashSet::new();
        let mut matched = false;
        for cand in &candidates {
            if let Some(list) = map.get(cand) {
                for m in list {
                    if seen.insert(m.id.as_str()) {
                        count += 1;
                    }
                }
                matched = true;
            }
        }
        if !matched {
            let lg = LID_MAPPINGS.lock_or_recover();
            let empty = HashMap::new();
            let lid_ref = lg.as_ref().unwrap_or(&empty);
            for (k, list) in map.iter() {
                if chat_ids_match(k, raw_chat_id, lid_ref) {
                    for m in list {
                        if seen.insert(m.id.as_str()) {
                            count += 1;
                        }
                    }
                }
            }
        }
        count as c_int
    } else {
        0
    }
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_is_self_chat(client_ptr: *mut c_void, chat_id: *const c_char) -> c_int {
    ffi_guard("wa_is_self_chat", 0, || {
    if client_ptr.is_null() || chat_id.is_null() {
        return 0;
    }
    let state = unsafe { &*(client_ptr as *mut WhatsAppBridgeState) };
    let raw_chat_id = match unsafe { CStr::from_ptr(chat_id) }.to_str() {
        Ok(s) => s,
        Err(_) => return 0,
    };
    let lid_mappings = LID_MAPPINGS.lock_or_recover().clone().unwrap_or_default();
    let chat_id_str = canonicalize_chat_id(raw_chat_id, &lid_mappings);
    let jid: Jid = match chat_id_str.parse() {
        Ok(j) => j,
        Err(_) => return 0,
    };
    if let Ok(guard) = state.client.lock() {
        if let Some(ref c) = *guard {
            let pn = c.pn();
            let lid = c.lid();
            if pn.as_ref().is_some_and(|p| p.is_same_chat_as(&jid))
                || lid.as_ref().is_some_and(|l| l.is_same_chat_as(&jid))
            {
                return 1;
            }
        }
    }
    0
    })
}

/// A new WhatsApp message ID (`3EB0` and 18 hex digits, the format WhatsApp
/// Web uses) for a message the app is about to commit and send (REL-SEND-01).
/// Synchronous; free the result with `wa_free_string`. Needs no client, so a
/// message written while offline gets its ID straight away. Null only if the
/// bridge failed.
#[unsafe(no_mangle)]
pub extern "C" fn wa_new_message_id() -> *mut c_char {
    ffi_guard("wa_new_message_id", std::ptr::null_mut(), || {
        let id = whatsapp_rust::wacore::request::RequestUtils::message_id_at(
            None,
            whatsapp_rust::wacore::time::now_secs_u64(),
        );
        CString::new(id).map(CString::into_raw).unwrap_or(std::ptr::null_mut())
    })
}

/// Reads the optional `message_id` argument of the send exports: null means
/// "make one" (an outbox row from before stage 2c); anything else must be an
/// ID the app committed the message under. `Err` is the status to return.
///
/// SAFETY: as for `owned_str`.
unsafe fn optional_message_id(ptr: *const c_char) -> Result<Option<String>, c_int> {
    if ptr.is_null() {
        return Ok(None);
    }
    match unsafe { owned_str(ptr) } {
        Some(id) if pending_sends::is_valid_outgoing_message_id(&id) => Ok(Some(id)),
        _ => Err(WA_ERR_INVALID_ARGUMENT),
    }
}

/// Sends a text message, optionally quoting another one, under `message_id`
/// (the ID the app committed it with; null makes a new one). Async command
/// (see the FFI v2 notes above): on success the completion payload is the
/// message ID, and success means the message was written to WhatsApp, not that
/// WhatsApp accepted it. The stored copy stays Sending (0) until the server's
/// ack, which arrives as a `message` event with status Sent (1) and WhatsApp's
/// time, or Failed (4) after a rejection (plan-02 stage 2c). A failed write or
/// a missing ack leaves it Sending, for the app to write again (Ashish,
/// 2026-12-11). Asking again for an ID that is still in flight writes nothing;
/// asking again for one the server already confirmed sends its `message` event
/// again instead.
#[unsafe(no_mangle)]
pub extern "C" fn wa_send_message(
    client_ptr: *mut c_void,
    request_id: u64,
    chat_id: *const c_char,
    text: *const c_char,
    quoted_id: *const c_char,
    quoted_text: *const c_char,
    quoted_sender: *const c_char,
    message_id: *const c_char,
) -> c_int {
    ffi_guard("wa_send_message", WA_ERR_PANIC, || {
        let Some(state) = (unsafe { bridge_state(client_ptr) }) else { return WA_ERR_INVALID_ARGUMENT };
        let Some(chat_id) = (unsafe { owned_str(chat_id) }) else { return WA_ERR_INVALID_ARGUMENT };
        let Some(text) = (unsafe { owned_str(text) }) else { return WA_ERR_INVALID_ARGUMENT };
        let quoted_id = unsafe { owned_str(quoted_id) };
        let quoted_text = unsafe { owned_str(quoted_text) };
        let quoted_sender = unsafe { owned_str(quoted_sender) };
        let message_id = match unsafe { optional_message_id(message_id) } {
            Ok(id) => id,
            Err(status) => return status,
        };
        let client_arc = match bridge_client(state) {
            Ok(c) => c,
            Err(status) => return status,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(c) => c,
            Err(status) => return status,
        };
        spawn_request(
            &state.runtime,
            completion,
            send_text_task(client_arc, chat_id, text, quoted_id, quoted_text, quoted_sender, message_id),
        );
        WA_OK
    })
}

async fn send_text_task(
    client_arc: Arc<Client>,
    raw_chat_id: String,
    text_owned: String,
    quoted_id: Option<String>,
    quoted_text: Option<String>,
    quoted_sender: Option<String>,
    message_id: Option<String>,
) -> TaskResult {
    if !client_arc.is_connected() {
        return Err(WA_ERR_NOT_CONNECTED);
    }

    let lid_mappings = LID_MAPPINGS.lock_or_recover().clone().unwrap_or_default();
    let chat_id_str = canonicalize_chat_id(&raw_chat_id, &lid_mappings);

    let jid: Jid = chat_id_str.parse().map_err(|_| WA_ERR_INVALID_ARGUMENT)?;

    let id = message_id.unwrap_or_else(|| client_arc.generate_message_id());
    if resend_confirmation_if_acked(&chat_id_str, &id) {
        return Ok(id);
    }

    let now_ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);

    let quoted_id_opt = quoted_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.starts_with("pending_"));

    let (q_text_opt, q_sender_opt, q_media_msg) = if let Some(q_id) = quoted_id_opt {
        let qt = quoted_text.clone();

        // Resolve real quoted participant JID for WhatsApp mobile/web client protocol compatibility.
        // WhatsApp mobile drops quote banners if participant is an invalid JID (e.g. "me@s.whatsapp.net", "peer@s.whatsapp.net", or "@g.us").
        let my_jid_str = client_arc.pn().map(|p| p.to_non_ad().to_string())
            .or_else(|| client_arc.lid().map(|l| l.to_non_ad().to_string()));

        let found_cached = {
            let g = MESSAGES.lock_or_recover();
            g.as_ref().and_then(|map| {
                map.get(&chat_id_str).and_then(|list| list.iter().find(|m| m.id == q_id)).cloned()
            })
        };

        let raw_qs = quoted_sender.as_deref().unwrap_or("").trim();

        let resolved_participant = if let Some(ref m) = found_cached {
            if m.isOutgoing {
                my_jid_str.clone()
            } else if !jid.is_group() {
                Some(jid.to_non_ad().to_string())
            } else if m.senderId.contains('@') {
                Some(m.senderId.clone())
            } else if !m.senderId.is_empty() && m.senderId != "peer" && m.senderId != "me" {
                Some(format!("{}@s.whatsapp.net", m.senderId))
            } else {
                my_jid_str.clone()
            }
        } else if raw_qs == "me" || raw_qs == "You" {
            my_jid_str.clone()
        } else if raw_qs.contains('@') {
            Some(raw_qs.to_string())
        } else if !raw_qs.is_empty() && raw_qs != "peer" && raw_qs != "Contact" {
            Some(format!("{}@s.whatsapp.net", raw_qs))
        } else if !jid.is_group() {
            Some(jid.to_non_ad().to_string())
        } else {
            my_jid_str.clone()
        };

        // Build proper matching wa::Message for quoted_message based on mediaType
        let inner_quoted_msg = if let Some(ref target) = found_cached {
            match target.mediaType.as_str() {
                "image" => wa::Message {
                    image_message: MessageField::some(wa::message::ImageMessage {
                        caption: if target.text.is_empty() { None } else { Some(target.text.clone()) },
                        mimetype: target.mimeType.clone().or_else(|| Some("image/jpeg".to_string())),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                "video" => wa::Message {
                    video_message: MessageField::some(wa::message::VideoMessage {
                        caption: if target.text.is_empty() { None } else { Some(target.text.clone()) },
                        mimetype: target.mimeType.clone().or_else(|| Some("video/mp4".to_string())),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                "audio" => wa::Message {
                    audio_message: MessageField::some(wa::message::AudioMessage {
                        mimetype: target.mimeType.clone().or_else(|| Some("audio/ogg; codecs=opus".to_string())),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                "document" => wa::Message {
                    document_message: MessageField::some(wa::message::DocumentMessage {
                        file_name: target.fileName.clone(),
                        title: target.fileName.clone(),
                        mimetype: target.mimeType.clone().or_else(|| Some("application/octet-stream".to_string())),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                _ => wa::Message {
                    conversation: Some(if !target.text.is_empty() { target.text.clone() } else { " ".to_string() }),
                    ..Default::default()
                }
            }
        } else {
            let fallback_text = qt.as_deref().filter(|t| !t.trim().is_empty()).unwrap_or(" ");
            wa::Message {
                conversation: Some(fallback_text.to_string()),
                ..Default::default()
            }
        };

        (qt, resolved_participant, Some(inner_quoted_msg))
    } else {
        (None, None, None)
    };

    let msg = if let (Some(q_id), Some(q_msg)) = (quoted_id_opt, q_media_msg) {
        let mut ci = wa::ContextInfo::default();
        ci.stanza_id = Some(q_id.to_string());
        ci.participant = q_sender_opt.clone();
        ci.quoted_message = MessageField::some(q_msg);

        wa::Message {
            extended_text_message: MessageField::some(wa::message::ExtendedTextMessage {
                text: Some(text_owned.clone()),
                context_info: MessageField::some(ci),
                ..Default::default()
            }),
            ..Default::default()
        }
    } else {
        wa::Message::text(text_owned.clone())
    };

    let is_self = is_own_chat(&client_arc, &jid);
    let message = Arc::new(msg);
    let claim = PENDING_SENDS.lock_or_recover().claim(
        &id,
        &chat_id_str,
        &jid,
        Arc::clone(&message),
        is_self,
        current_socket_generation(),
    );
    let attempt = match claim {
        // Written already and waiting for its ack (the outbox asked again after a reconnect
        // that hadn't happened yet, or twice in a row): the ack settles it.
        Claim::InFlight => return Ok(id),
        Claim::Write { attempt } => attempt,
    };

    // REL-TIME-01: the PC's time until the ack replaces it with WhatsApp's.
    let native_msg = NativeMessage {
        id: id.clone(),
        chatId: chat_id_str.clone(),
        senderId: "me".to_string(),
        senderName: "You".to_string(),
        isOutgoing: true,
        text: text_owned,
        mediaType: "text".to_string(),
        quotedText: q_text_opt,
        quotedSender: q_sender_opt.clone(),
        quotedParticipant: q_sender_opt,
        reactions: Vec::new(),
        reactionDetails: None,
        timestamp: now_ts,
        status: 0,
        mediaUrl: None,
        fileName: None,
        fileSize: None,
        mimeType: None,
        thumbnailBase64: None,
        caption: None,
        durationSeconds: None,
        isEdited: false,
        isRevoked: false,
        isHd: false,
    };
    store_pending_outgoing(&chat_id_str, native_msg, &lid_mappings);

    write_claimed_send(
        &client_arc,
        &id,
        jid,
        (*message).clone(),
        attempt,
        std::time::Duration::from_secs(10),
        "wa_send_message",
    )
    .await?;
    Ok(id)
}

// ---------------------------------------------------------------------------
// Sent only after the server's ack (plan-02 stage 2c; REL-SEND-01, REL-SEND-02,
// REL-TIME-01). The send exports store the message as Sending, claim its ID in
// pending_sends::PENDING_SENDS and write it under that ID; the ack or nack then
// settles the stored copy and tells C# with a `message` event. Until then it
// shows as sending, also when the write fails or no ack comes (Ashish's choice
// after the third 2c retest, 2026-12-11): the app's outbox writes it again.
// ---------------------------------------------------------------------------

/// How a tracked send ended.
enum SendOutcome {
    /// The server accepted it. `server_ts` is the ack's `t` attribute (Unix
    /// seconds), WhatsApp's time for the message.
    Acked { server_ts: Option<i64> },
    /// The server rejected it.
    Failed,
}

fn current_socket_generation() -> u64 {
    SOCKET_GENERATION.load(std::sync::atomic::Ordering::SeqCst)
}

/// True when `jid` is the user's own chat ("Message yourself").
fn is_own_chat(client: &Client, jid: &Jid) -> bool {
    client.pn().as_ref().is_some_and(|p| p.is_same_chat_as(jid))
        || client.lid().as_ref().is_some_and(|l| l.is_same_chat_as(jid))
}

/// Position of the user's own message `id` in `list`, newest first (a send is
/// near the end of its chat's list).
fn position_of_outgoing(list: &[NativeMessage], id: &str) -> Option<usize> {
    list.iter().rposition(|m| m.isOutgoing && m.id == id)
}

/// The MESSAGES key that holds the user's own message `id`. Looks in
/// `chat_key` first; only if it isn't there does it search every chat, which
/// happens when a chat moved between its LID and phone number keys while the
/// send waited for its ack.
fn find_outgoing_key(map: &HashMap<String, Vec<NativeMessage>>, chat_key: &str, id: &str) -> Option<String> {
    if map.get(chat_key).is_some_and(|list| position_of_outgoing(list, id).is_some()) {
        return Some(chat_key.to_string());
    }
    map.iter()
        .find(|(_, list)| position_of_outgoing(list, id).is_some())
        .map(|(key, _)| key.clone())
}

/// Updates the chat preview whose last message is `id`: `status` if it may
/// move there, and the server's time on both the preview and the chat. Looks at
/// `chat_key` first, then at every chat's preview (a cheap ID comparison, no
/// chat ID matching). Returns true when something changed.
fn update_preview_of(chat_key: &str, id: &str, status: Option<i32>, server_ts: Option<i64>) -> bool {
    let mut guard = CHATS.lock_or_recover();
    let Some(chats) = guard.as_mut() else { return false };
    let is_preview = |chat: &NativeChat| chat.lastMessage.as_ref().is_some_and(|lm| lm.isOutgoing && lm.id == id);
    let chat = if chats.get(chat_key).is_some_and(|c| is_preview(c)) {
        chats.get_mut(chat_key)
    } else {
        chats.values_mut().find(|c| is_preview(c))
    };
    let Some(chat) = chat else { return false };
    let mut changed = false;
    if let Some(lm) = chat.lastMessage.as_mut() {
        if let Some(to) = status
            && status_can_transition(lm.status, to)
        {
            lm.status = to;
            changed = true;
        }
        if let Some(ts) = server_ts
            && lm.timestamp != ts
        {
            lm.timestamp = ts;
            changed = true;
        }
    }
    if let Some(ts) = server_ts
        && chat.lastMessageTimestamp != ts
    {
        chat.lastMessageTimestamp = ts;
        changed = true;
    }
    changed
}

/// Stores a message that is about to be written, as Sending with the PC's time
/// (REL-SEND-01; the ack replaces the time, REL-TIME-01), before the write, so
/// an ack that arrives before the write returns always finds it. A message
/// written again (the outbox after a reconnect, or Retry) keeps its stored copy,
/// which goes back to Sending if it had failed.
fn store_pending_outgoing(chat_key: &str, mut native_msg: NativeMessage, lid_mappings: &HashMap<String, String>) {
    let id = native_msg.id.clone();
    // A receipt that came before this bridge knew the message (REL-TIME-04).
    let parked_status = PENDING_RECEIPTS
        .lock()
        .ok()
        .and_then(|mut g| g.as_mut().and_then(|m| m.remove(&id)));

    let mut stored_before = false;
    let mut retried = false;
    {
        let mut guard = MESSAGES.lock_or_recover();
        let map = guard.get_or_insert_with(HashMap::new);
        let list = map.entry(chat_key.to_string()).or_default();
        if let Some(pos) = position_of_outgoing(list, &id) {
            stored_before = true;
            let stored = &mut list[pos];
            if status_can_transition(stored.status, 0) {
                stored.status = 0;
                retried = true;
            }
        } else {
            if let Some(status) = parked_status
                && status_can_transition(native_msg.status, status)
            {
                native_msg.status = status;
            }
            list.push(native_msg.clone());
        }
    }

    if !stored_before {
        let ts = native_msg.timestamp;
        upsert_outgoing_message_chat(chat_key, native_msg, ts, lid_mappings);
        schedule_chats_updated();
    } else if retried && update_preview_of(chat_key, &id, Some(0), None) {
        schedule_chats_updated();
    }
    request_send_state_save();
}

/// True when the stored copy of the user's message `id` is already confirmed
/// (Sent, Delivered or Read). The app asked to send it again because it missed
/// that update, so the update is sent again instead of writing the message.
fn resend_confirmation_if_acked(chat_key: &str, id: &str) -> bool {
    let guard = MESSAGES.lock_or_recover();
    let Some(stored) = guard
        .as_ref()
        .and_then(|map| map.get(chat_key))
        .and_then(|list| position_of_outgoing(list, id).map(|pos| &list[pos]))
    else {
        return false;
    };
    if !(1..=3).contains(&stored.status) {
        return false;
    }
    // Under the lock, like every status update of a sent message (see apply_send_outcome).
    emit_message(stored);
    true
}

/// Applies how a tracked send ended to its stored copy and its chat preview,
/// and tells C# (REL-SEND-02). An ack also replaces the PC's time with
/// WhatsApp's (REL-TIME-01), even when a receipt already moved the status past
/// Sent. `notify` is false only for a failed write, which C# learns about from
/// the command's result.
fn apply_send_outcome(chat_key: &str, id: &str, is_self: bool, outcome: &SendOutcome, notify: bool) {
    let (target, server_ts) = match outcome {
        // A message to the user's own chat shows as read once acked, as before stage 2c.
        SendOutcome::Acked { server_ts } => (if is_self { 3 } else { 1 }, server_ts.filter(|ts| *ts > 0)),
        SendOutcome::Failed => (4, None),
    };

    let mut stored_key = None;
    let mut changed = false;
    {
        let mut guard = MESSAGES.lock_or_recover();
        if let Some(map) = guard.as_mut()
            && let Some(key) = find_outgoing_key(map, chat_key, id)
            && let Some(list) = map.get_mut(&key)
            && let Some(pos) = position_of_outgoing(list, id)
        {
            let stored = &mut list[pos];
            if status_can_transition(stored.status, target) {
                stored.status = target;
                changed = true;
            }
            if let Some(ts) = server_ts
                && stored.timestamp != ts
            {
                stored.timestamp = ts;
                changed = true;
            }
            // An ack is always reported, even when nothing changed here, so an app that
            // missed an earlier update catches up. Pushed while MESSAGES is held: every
            // status update of a sent message is, so C# gets them in the order they were made.
            if notify && (changed || matches!(outcome, SendOutcome::Acked { .. })) {
                emit_message(&*stored);
            }
            stored_key = Some(key);
        }
    }

    let preview_key = stored_key.as_deref().unwrap_or(chat_key);
    if update_preview_of(preview_key, id, Some(target), server_ts) {
        changed = true;
        schedule_chats_updated();
    }
    if changed {
        request_send_state_save();
    }
}

/// A server ack or nack for a message stanza. Only sends this bridge is
/// tracking change anything: acks for reactions, edits and revokes, and for
/// sends from before a restart, are ignored (the app's outbox writes a message
/// that is still sending again, under the same ID, and that write is tracked).
fn handle_message_ack(id: &str, server_ts: Option<i64>, error: Option<&str>) {
    let Some(send) = PENDING_SENDS.lock_or_recover().take(id) else { return };
    counters::add(if error.is_none() { Count::ServerAcked } else { Count::ServerRejected });
    let outcome = match error {
        None => SendOutcome::Acked { server_ts },
        Some(code) => {
            // Only the code, which is a number such as 479 (SEC-LOG-01).
            let code: String = code.chars().filter(char::is_ascii_alphanumeric).take(8).collect();
            bridge_log(
                BRIDGE_LOG_WARNING,
                &format!("WhatsApp rejected a sent message (code {code}); it shows as not sent"),
            );
            SendOutcome::Failed
        }
    };
    apply_send_outcome(&send.chat_key, id, send.is_self, &outcome, true);
}

/// Writes a claimed send under its ID and, once written, starts its ack timer.
/// A write error goes back to C# with the command, and the stored copy keeps
/// showing as sending: the app's outbox writes the message again, a media
/// message from what was stored, without uploading it again (ADR-P11).
async fn write_claimed_send(
    client: &Arc<Client>,
    id: &str,
    to: Jid,
    message: wa::Message,
    attempt: u32,
    write_timeout: std::time::Duration,
    op: &'static str,
) -> Result<(), c_int> {
    let options = SendOptions::default().with_message_id(id.to_string());
    let sent = tokio::time::timeout(write_timeout, client.send_message_with_options(to, message, options)).await;
    match map_timed(op, sent) {
        Ok(_) => {
            counters::add(Count::SendWritten);
            if PENDING_SENDS.lock_or_recover().mark_written(id, attempt) {
                spawn_ack_timer(client, id.to_string(), attempt);
            }
            Ok(())
        }
        Err(status) => {
            counters::add(Count::SendWriteFailed);
            record_write_failure(id, attempt);
            Err(status)
        }
    }
}

/// Records that the write of `attempt` failed. The stored copy keeps showing as
/// sending, and no event goes out: C# learns it from the command's result.
fn record_write_failure(id: &str, attempt: u32) {
    PENDING_SENDS.lock_or_recover().write_failed(id, attempt);
}

/// Logs a written send that gets no ack within `ACK_TIMEOUT` on a connection
/// that still looks up (REL-SEND-02). It keeps showing as sending, as in
/// WhatsApp (Ashish's choice, 2026-12-11): the library drops a dead connection
/// itself (20 s without data after a send), and the app's outbox writes the
/// message again after the reconnect. Holds the client weakly, so a timer never
/// keeps a torn-down client alive.
fn spawn_ack_timer(client: &Arc<Client>, id: String, attempt: u32) {
    let client = Arc::downgrade(client);
    tokio::spawn(async move {
        tokio::time::sleep(pending_sends::ACK_TIMEOUT).await;
        let Some(connected) = client.upgrade().map(|c| c.is_connected()) else { return };
        let action = PENDING_SENDS.lock_or_recover().on_ack_timeout(&id, attempt, current_socket_generation(), connected);
        if action == TimeoutAction::StillWaiting {
            counters::add(Count::AckTimeout);
            bridge_log(
                BRIDGE_LOG_WARNING,
                "a sent message had no reply from WhatsApp after 30 s; it keeps showing as sending until WhatsApp confirms it",
            );
        }
    });
}

/// Keeps the wait between reconnect attempts short while the connection is down (reconnect.rs).
/// One task for each `wa_authenticate_qr`; while connected it sleeps until the connection drops
/// or the app asks for a reconnect.
fn spawn_reconnect_watch(client: std::sync::Weak<Client>, conn_epoch: u64) {
    tokio::spawn(async move {
        let clock = std::time::Instant::now();
        let now_ms = move || clock.elapsed().as_millis() as u64;
        let mut watch: Option<reconnect::ReconnectWatch> = None;
        loop {
            if CONNECTION_EPOCH.load(std::sync::atomic::Ordering::SeqCst) != conn_epoch {
                // A newer watch may have lost this wake to this one.
                reconnect::WAKE.notify_one();
                return;
            }
            let Some(c) = client.upgrade() else { return };
            // Logged out, replaced or banned: the library won't reconnect, and neither may this.
            if !c.enable_auto_reconnect.load(std::sync::atomic::Ordering::Relaxed) {
                return;
            }
            if c.is_connected() {
                drop(c);
                if let Some(w) = watch.take() {
                    let (secs, cuts) = w.summary(now_ms());
                    bridge_log(
                        BRIDGE_LOG_INFO,
                        &format!("WhatsApp connection back after {secs} s offline ({cuts} reconnect waits cut short)."),
                    );
                }
                // A request made while connected needs nothing.
                let _ = reconnect::take_request();
                // The Disconnected event wakes it; the timeout covers a drop that reported none.
                let _ = tokio::time::timeout(std::time::Duration::from_secs(60), reconnect::WAKE.notified()).await;
                continue;
            }

            let stats = c.stats();
            let now = now_ms();
            let w = watch.get_or_insert_with(|| {
                reconnect::ReconnectWatch::new(stats.reconnects, stats.reconnect_errors, now)
            });
            w.observe(stats.reconnects, stats.reconnect_errors, now);
            let (requested, urgent) = reconnect::take_request();
            if requested {
                w.request(urgent);
            }
            let message_waiting = PENDING_SENDS.lock_or_recover().has_unconfirmed();
            let slow_down = reconnect::SERVER_ASKED_TO_SLOW_DOWN.load(std::sync::atomic::Ordering::SeqCst);
            if let Some(cut) = w.decide(now, message_waiting, slow_down) {
                w.cut(now, cut);
                bridge_log(
                    BRIDGE_LOG_INFO,
                    &format!("Trying to reconnect now instead of waiting: {}.", cut.describe()),
                );
                // The library's own way to end a backoff early, with no penalty: the attempt
                // after a resume starts at once.
                c.pause().await;
                c.resume();
            }
            drop(c);
            // A look every second for the first two minutes of an outage, then every 5 s. A
            // request from the app wakes it at once.
            let poll_secs = if w.summary(now).0 < 120 { 1 } else { 5 };
            let _ = tokio::time::timeout(std::time::Duration::from_secs(poll_secs), reconnect::WAKE.notified()).await;
        }
    });
}

/// Asks the bridge to try to reconnect now instead of waiting out the library's backoff
/// (plan-02 stage 2c retest). `reason` is 1 when Windows reported a network change and 2 when a
/// message is waiting to be sent. Returns at once: `WA_OK` when the request was taken (it does
/// nothing while connected), `WA_ERR_INVALID_ARGUMENT` for an unknown reason and
/// `WA_ERR_NO_CLIENT` with no client.
#[unsafe(no_mangle)]
pub extern "C" fn wa_reconnect_now(client_ptr: *mut c_void, reason: c_int) -> c_int {
    ffi_guard("wa_reconnect_now", WA_ERR_PANIC, || {
        if client_ptr.is_null() {
            return WA_ERR_NO_CLIENT;
        }
        if reconnect::request(reason) { WA_OK } else { WA_ERR_INVALID_ARGUMENT }
    })
}

/// Sends an already serialized message as a `message` event.
fn emit_message_json(json_str: String) {
    events::push_encoded(events::encode_message_json(&json_str));
}

/// Sends (or, with an empty `emoji`, removes) a reaction. Async command; the
/// completion payload is empty.
#[unsafe(no_mangle)]
pub extern "C" fn wa_send_reaction(
    client_ptr: *mut c_void,
    request_id: u64,
    chat_id: *const c_char,
    message_id: *const c_char,
    sender_id: *const c_char,
    from_me: c_int,
    emoji: *const c_char,
) -> c_int {
    ffi_guard("wa_send_reaction", WA_ERR_PANIC, || {
        let Some(state) = (unsafe { bridge_state(client_ptr) }) else { return WA_ERR_INVALID_ARGUMENT };
        let Some(chat_id) = (unsafe { owned_str(chat_id) }) else { return WA_ERR_INVALID_ARGUMENT };
        let Some(message_id) = (unsafe { owned_str(message_id) }) else { return WA_ERR_INVALID_ARGUMENT };
        let Some(emoji) = (unsafe { owned_str(emoji) }) else { return WA_ERR_INVALID_ARGUMENT };
        let sender_id = unsafe { owned_str(sender_id) };
        let client_arc = match bridge_client(state) {
            Ok(c) => c,
            Err(status) => return status,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(c) => c,
            Err(status) => return status,
        };
        spawn_request(
            &state.runtime,
            completion,
            send_reaction_task(client_arc, chat_id, message_id, sender_id, from_me != 0, emoji),
        );
        WA_OK
    })
}

async fn send_reaction_task(
    client_arc: Arc<Client>,
    raw_chat_id: String,
    msg_id_str: String,
    sender_id_str: Option<String>,
    is_from_me: bool,
    emoji_owned: String,
) -> TaskResult {
    if !client_arc.is_connected() {
        return Err(WA_ERR_NOT_CONNECTED);
    }

    let lid_mappings = LID_MAPPINGS.lock_or_recover().clone().unwrap_or_default();
    let chat_id_str = canonicalize_chat_id(&raw_chat_id, &lid_mappings);

    let jid: Jid = chat_id_str.parse().map_err(|_| WA_ERR_INVALID_ARGUMENT)?;

    let target_key = wa::MessageKey {
        remote_jid: Some(chat_id_str.clone()),
        from_me: Some(is_from_me),
        id: Some(msg_id_str.clone()),
        participant: if jid.is_group() && !is_from_me {
            sender_id_str
        } else {
            None
        },
    };

    let send_res = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        client_arc.send_reaction(jid.clone(), target_key, &emoji_owned),
    )
    .await;
    let raw_chat_id = raw_chat_id.as_str();

    match map_timed("wa_send_reaction", send_res) {
        Ok(_) => {
            // Update local memory cache and notify callbacks
            let mut updated_msg = None;
            if let Ok(mut msgs_guard) = MESSAGES.lock() {
                if let Some(ref mut msgs_map) = *msgs_guard {
                    let apply_to_list = |list: &mut Vec<NativeMessage>| -> Option<NativeMessage> {
                        for m in list.iter_mut() {
                            if m.id == msg_id_str {
                                let mut details = m.reactionDetails.take().unwrap_or_else(|| {
                                    m.reactions.iter().map(|e| NativeReaction {
                                        emoji: e.clone(),
                                        senderId: "unknown".to_string(),
                                        senderName: None,
                                        isFromMe: false,
                                    }).collect()
                                });

                                details.retain(|r| !r.isFromMe && r.senderId != "me");

                                if !emoji_owned.is_empty() {
                                    details.push(NativeReaction {
                                        emoji: emoji_owned.clone(),
                                        senderId: "me".to_string(),
                                        senderName: Some("You".to_string()),
                                        isFromMe: true,
                                    });
                                }

                                let mut distinct_emojis = Vec::new();
                                for r in &details {
                                    if !distinct_emojis.contains(&r.emoji) {
                                        distinct_emojis.push(r.emoji.clone());
                                    }
                                }
                                m.reactions = distinct_emojis;
                                m.reactionDetails = Some(details);
                                return Some(m.clone());
                            }
                        }
                        None
                    };

                    if let Some(list) = msgs_map.get_mut(&chat_id_str) {
                        updated_msg = apply_to_list(list);
                    }
                    if updated_msg.is_none() {
                        for (k, list) in msgs_map.iter_mut() {
                            if chat_ids_match(k, &chat_id_str, &lid_mappings) || chat_ids_match(k, raw_chat_id, &lid_mappings) {
                                if let Some(m) = apply_to_list(list) {
                                    updated_msg = Some(m);
                                    break;
                                }
                            }
                        }
                    }
                    if updated_msg.is_none() {
                        for (_, list) in msgs_map.iter_mut() {
                            if let Some(m) = apply_to_list(list) {
                                updated_msg = Some(m);
                                break;
                            }
                        }
                    }
                }
            }
            if let Some(m) = updated_msg {
                save_global_cache_to_disk();
                if let Ok(json) = serde_json::to_string(&m) {
                    emit_message_json(json);
                }
            }
            Ok(String::new())
        }
        Err(status) => Err(status),
    }
}

/// Uploads a file and sends it as an image (0), video (1), audio (2) or
/// document (any other value), under `message_id` (null makes a new one).
/// Async command; the completion payload is the message ID, and the server's
/// ack settles the status as for `wa_send_message`. Asking again for an ID that
/// was written before (the socket dropped before its ack, or it failed) writes
/// the same message again without uploading the file again. The file is read on
/// the runtime, not on the calling thread.
///
/// ABI 8 (plan-02 part 2e): a photo or video can carry a JPEG preview
/// (`thumbnail`, `thumbnail_len` bytes, copied before the export returns), its
/// `width` and `height`, and a video's length in `seconds`. Null, 0 or an empty
/// preview means "not known". Each value is checked (`send_details`) and dropped
/// on its own if it fails; that never stops the send. Ignored for audio and
/// documents.
#[unsafe(no_mangle)]
pub extern "C" fn wa_send_media(
    client_ptr: *mut c_void,
    request_id: u64,
    chat_id: *const c_char,
    file_path: *const c_char,
    media_type: c_int,
    caption: *const c_char,
    file_name: *const c_char,
    message_id: *const c_char,
    thumbnail: *const u8,
    thumbnail_len: usize,
    width: u32,
    height: u32,
    seconds: u32,
) -> c_int {
    ffi_guard("wa_send_media", WA_ERR_PANIC, || {
        let Some(state) = (unsafe { bridge_state(client_ptr) }) else { return WA_ERR_INVALID_ARGUMENT };
        let Some(chat_id) = (unsafe { owned_str(chat_id) }) else { return WA_ERR_INVALID_ARGUMENT };
        let Some(file_path) = (unsafe { owned_str(file_path) }) else { return WA_ERR_INVALID_ARGUMENT };
        let caption = unsafe { owned_str(caption) };
        let file_name = unsafe { owned_str(file_name) };
        let message_id = match unsafe { optional_message_id(message_id) } {
            Ok(id) => id,
            Err(status) => return status,
        };
        // SEC-FFI-06: a length over the cap is never read; it is dropped like a bad preview.
        let thumbnail_bytes: Option<&[u8]> = if thumbnail.is_null() || thumbnail_len == 0 {
            None
        } else if thumbnail_len > send_details::MAX_THUMBNAIL_BYTES {
            Some(&[0u8][..])
        } else {
            // SAFETY: C# passes a pinned buffer of `thumbnail_len` bytes, valid for this call;
            // it is copied by `checked` before the export returns.
            Some(unsafe { std::slice::from_raw_parts(thumbnail, thumbnail_len) })
        };
        let (details, dropped) = match media_type {
            0 | 1 => SendDetails::checked(thumbnail_bytes, width, height, if media_type == 1 { seconds } else { 0 }),
            _ => (SendDetails::default(), Default::default()),
        };
        if dropped.any() {
            bridge_log(
                BRIDGE_LOG_WARNING,
                &format!("wa_send_media: sending without the {} the app gave, which failed its check", dropped.describe()),
            );
        }
        let client_arc = match bridge_client(state) {
            Ok(c) => c,
            Err(status) => return status,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(c) => c,
            Err(status) => return status,
        };
        spawn_request(
            &state.runtime,
            completion,
            send_media_task(client_arc, chat_id, file_path, media_type, caption, file_name, message_id, details),
        );
        WA_OK
    })
}

#[allow(clippy::too_many_arguments)]
async fn send_media_task(
    client_arc: Arc<Client>,
    raw_chat_id: String,
    path_owned: String,
    media_type: c_int,
    caption_str: Option<String>,
    file_name_str: Option<String>,
    message_id: Option<String>,
    details: SendDetails,
) -> TaskResult {
    if !client_arc.is_connected() {
        return Err(WA_ERR_NOT_CONNECTED);
    }
    let path_str = path_owned.as_str();

    // SEC-FFI-06: refuse files over WhatsApp's own limit before touching them.
    let source_len = match tokio::fs::metadata(path_str).await {
        Ok(meta) if meta.is_file() && meta.len() <= MAX_UPLOAD_BYTES => meta.len(),
        Ok(meta) if meta.is_file() => {
            bridge_log(BRIDGE_LOG_WARNING, &format!("wa_send_media: refused a {} byte file, over the document limit", meta.len()));
            return Err(WA_ERR_TOO_LARGE);
        }
        Ok(_) => return Err(WA_ERR_INVALID_ARGUMENT),
        Err(_) => return Err(WA_ERR_IO),
    };

    let target_media_type = match media_type {
        0 => MediaType::Image,
        1 => MediaType::Video,
        2 => MediaType::Audio,
        _ => MediaType::Document,
    };

    // UX-CHAT-33: the app checks this when the file is attached; this is the backstop, so a file
    // the server would refuse is never uploaded at all.
    let limits = media_limits(Some(&client_arc)).await;
    let limit = limits.for_type(target_media_type);
    if let Err(status) = check_media_size(source_len, limit, limits.is_from_server(target_media_type)) {
        let detail = if status == WA_ERR_TOO_LARGE {
            format!("wa_send_media: refused a {source_len} byte {target_media_type:?}, over the {limit} byte limit")
        } else {
            format!(
                "wa_send_media: a {source_len} byte {target_media_type:?} is over the {limit} byte fallback, \
                 and WhatsApp hasn't sent its own limit yet; try again later"
            )
        };
        bridge_log(BRIDGE_LOG_WARNING, &detail);
        return Err(status);
    }

    let lid_mappings = LID_MAPPINGS.lock_or_recover().clone().unwrap_or_default();
    let chat_id_str = canonicalize_chat_id(&raw_chat_id, &lid_mappings);

    let jid: Jid = chat_id_str.parse().map_err(|_| WA_ERR_INVALID_ARGUMENT)?;

    let id = message_id.unwrap_or_else(|| client_arc.generate_message_id());
    if resend_confirmation_if_acked(&chat_id_str, &id) {
        return Ok(id);
    }

    let now_ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);

    let file_len = source_len;
    let actual_filename = file_name_str.or_else(|| {
        std::path::Path::new(path_str)
            .file_name()
            .and_then(|f| f.to_str())
            .map(|s| s.to_string())
    });

    let is_self = is_own_chat(&client_arc, &jid);
    let (m_type_str, display_text) = match media_type {
        0 => ("image", caption_str.as_deref().map(|c| format!("📷 Photo: {}", c)).unwrap_or_else(|| "📷 Photo".to_string())),
        1 => ("video", caption_str.as_deref().map(|c| format!("🎥 Video: {}", c)).unwrap_or_else(|| "🎥 Video".to_string())),
        2 => ("audio", "🎵 Audio".to_string()),
        _ => ("document", format!("📄 {}", actual_filename.as_deref().unwrap_or("Document"))),
    };
    // REL-TIME-01: the PC's time until the ack replaces it with WhatsApp's.
    let mut native_msg = NativeMessage {
        id: id.clone(),
        chatId: chat_id_str.clone(),
        senderId: "me".to_string(),
        senderName: "You".to_string(),
        isOutgoing: true,
        text: display_text,
        mediaType: m_type_str.to_string(),
        quotedText: None,
        quotedSender: None,
        quotedParticipant: None,
        reactions: Vec::new(),
        reactionDetails: None,
        timestamp: now_ts,
        status: 0,
        mediaUrl: Some(path_str.to_string()),
        fileName: actual_filename.clone(),
        fileSize: Some(file_len),
        mimeType: None,
        // Part 2e: the same preview and length the phone gets, so this PC's bubble shows them
        // before its own file loads.
        thumbnailBase64: details.thumbnail_data_uri(),
        caption: caption_str.clone(),
        durationSeconds: details.seconds,
        isEdited: false,
        isRevoked: false,
        isHd: false,
    };

    // Written before, and the upload is still on WhatsApp's servers: write the same message
    // again instead of uploading the file again (the outbox after a reconnect, or Retry).
    let stored = PENDING_SENDS.lock_or_recover().claim_stored(&id, current_socket_generation());
    match stored {
        StoredClaim::InFlight => return Ok(id),
        StoredClaim::Write(write) => {
            // Nothing to upload: the app's ring for this message goes (UX-CHAT-32).
            events::push_upload_progress(&id, uploads::Phase::Uploaded.as_str(), file_len as i64, file_len as i64);
            native_msg.chatId = write.chat_key.clone();
            store_pending_outgoing(&write.chat_key, native_msg, &lid_mappings);
            write_claimed_send(
                &client_arc,
                &id,
                write.to,
                (*write.message).clone(),
                write.attempt,
                std::time::Duration::from_secs(15),
                "wa_send_media send",
            )
            .await
            .map_err(media_write_status)?;
            return Ok(id);
        }
        StoredClaim::None => {}
    }

    let built: Result<(wa::Message, uploads::UploadGuard), c_int> = async {
        let (upload, upload_guard) =
            upload_media_file(&client_arc, &id, path_owned.clone(), target_media_type, source_len).await?;

        let msg = match media_type {
            0 => {
                let lower = path_str.to_lowercase();
                let img_mime = if lower.ends_with(".png") {
                    "image/png"
                } else if lower.ends_with(".webp") {
                    "image/webp"
                } else if lower.ends_with(".gif") {
                    "image/gif"
                } else {
                    "image/jpeg"
                };
                let mut msg = whatsapp_rust::media::image_message(
                    upload,
                    whatsapp_rust::media::ImageOptions {
                        caption: caption_str.clone(),
                        mimetype: Some(img_mime.to_string()),
                        jpeg_thumbnail: details.thumbnail.clone(),
                        ..Default::default()
                    },
                );
                apply_media_size(&mut msg, &details);
                msg
            },
            1 => {
                let mut msg = whatsapp_rust::media::video_message(
                    upload,
                    whatsapp_rust::media::VideoOptions {
                        caption: caption_str.clone(),
                        mimetype: Some(video_mimetype(path_str).to_string()),
                        jpeg_thumbnail: details.thumbnail.clone(),
                        duration_seconds: details.seconds,
                        ..Default::default()
                    },
                );
                apply_media_size(&mut msg, &details);
                msg
            },
            2 => whatsapp_rust::media::audio_message(
                upload,
                whatsapp_rust::media::AudioOptions {
                    mimetype: Some(audio_mimetype(path_str).to_string()),
                    ..Default::default()
                },
            ),
            _ => {
                // The real type: phones name a received document from its mimetype, so the old
                // application/octet-stream for anything but PDF, ZIP and TXT turned an .mkv into
                // a .bin file on the phone (Ashish, 2026-12-09).
                let type_source = actual_filename.as_deref().unwrap_or(path_str);
                let mime = document_mimetype(type_source).to_string();

                whatsapp_rust::media::document_message(
                    upload,
                    whatsapp_rust::media::DocumentOptions {
                        file_name: actual_filename.clone(),
                        caption: caption_str.clone(),
                        mimetype: Some(mime),
                        ..Default::default()
                    },
                )
            }
        };
        Ok((msg, upload_guard))
    }
    .await;

    // Held until the write below ends (see `upload_media_file`).
    let (message, _upload_guard) = built?;
    let message = Arc::new(message);
    let claim = PENDING_SENDS.lock_or_recover().claim(
        &id,
        &chat_id_str,
        &jid,
        Arc::clone(&message),
        is_self,
        current_socket_generation(),
    );
    let attempt = match claim {
        // Another request for the same ID wrote it while this one uploaded.
        Claim::InFlight => return Ok(id),
        Claim::Write { attempt } => attempt,
    };
    store_pending_outgoing(&chat_id_str, native_msg, &lid_mappings);

    // A failed write keeps the clock, as for a text (ADR-P11): the app's next request writes
    // the stored message without uploading the file again (`claim_stored` above).
    write_claimed_send(
        &client_arc,
        &id,
        jid,
        (*message).clone(),
        attempt,
        std::time::Duration::from_secs(15),
        "wa_send_media send",
    )
    .await
    .map_err(media_write_status)?;
    Ok(id)
}

/// Puts the width and height on a built photo or video message. The library's options have no
/// size fields, but the phone uses them to give the bubble its shape before the file loads.
fn apply_media_size(msg: &mut wa::Message, details: &SendDetails) {
    let (Some(width), Some(height)) = (details.width, details.height) else { return };
    if let Some(img) = msg.image_message.as_option_mut() {
        img.width = Some(width);
        img.height = Some(height);
    }
    if let Some(vid) = msg.video_message.as_option_mut() {
        vid.width = Some(width);
        vid.height = Some(height);
    }
}

/// The status a media send reports when writing its message failed after the upload. Every
/// such failure is worth another try, as the app treats a text's (ADR-P11): a timeout stays
/// `WA_ERR_TIMEOUT`, anything else becomes `WA_ERR_NETWORK`, so the app never takes it for
/// the media server refusing the file (`WA_ERR_REMOTE`, "Not sent").
fn media_write_status(status: c_int) -> c_int {
    if status == WA_ERR_TIMEOUT { status } else { WA_ERR_NETWORK }
}

/// Uploads the file of media message `id` (plan-02 stage 2b, UX-CHAT-32), with progress events,
/// Cancel and the 30 s stall timeout. After a stall or a lost connection it keeps the encrypted
/// file and its keys for the next try, so a large upload resumes where the server stopped.
/// Errors: `WA_ERR_CANCELLED` (Cancel or delete; the app knows which messages the user
/// cancelled), `WA_ERR_NO_CLIENT` (sign-out or quit), `WA_ERR_TIMEOUT` (stalled) and
/// `WA_ERR_NETWORK` (lost connection) keep the clock in the app; `WA_ERR_REMOTE` (the server
/// refused the file), `WA_ERR_IO` and `WA_ERR_BUSY` (already uploading) come back as before.
///
/// On success it also returns the upload's registration: hold it until the message is written,
/// so a Cancel in between answers `WA_ERR_BUSY` instead of reporting nothing running.
async fn upload_media_file(
    client: &Arc<Client>,
    id: &str,
    path: String,
    media_type: MediaType,
    source_len: u64,
) -> Result<(whatsapp_rust::upload::UploadResponse, uploads::UploadGuard), c_int> {
    let Some(guard) = uploads::begin(id) else {
        bridge_log(BRIDGE_LOG_INFO, "wa_send_media: that message is already uploading");
        return Err(WA_ERR_BUSY);
    };
    let control = Arc::clone(guard.control());
    let size = source_len as i64;
    control.report(uploads::Phase::Preparing, 0, source_len, true);
    match upload_with_control(client, id, path, media_type, source_len, &control).await {
        Ok(upload) => {
            events::push_upload_progress(id, uploads::Phase::Uploaded.as_str(), size, size);
            Ok((upload, guard))
        }
        Err(status) => {
            events::push_upload_progress(id, uploads::Phase::Stopped.as_str(), 0, size);
            Err(status)
        }
    }
}

async fn upload_with_control(
    client: &Arc<Client>,
    id: &str,
    path: String,
    media_type: MediaType,
    source_len: u64,
    control: &Arc<uploads::UploadControl>,
) -> Result<whatsapp_rust::upload::UploadResponse, c_int> {
    use uploads::{Ended, Failure};
    let stopped = |stop: uploads::Stop| {
        let failure = Failure::from_stop(stop);
        bridge_log(BRIDGE_LOG_INFO, &format!("wa_send_media: upload {} before it started", failure.describe()));
        failure.status()
    };

    // At most three large files upload at once; small ones (photos, voice notes) never wait.
    let _large_upload_permit = if source_len > LARGE_UPLOAD_BYTES {
        match uploads::watch(control, LARGE_UPLOAD_GATE.acquire(), false).await {
            Ended::Done(Ok(permit)) => Some(permit),
            Ended::Done(Err(_)) => return Err(WA_ERR_CANCELLED),
            Ended::Stopped(stop) => return Err(stopped(stop)),
        }
    } else {
        None
    };

    // Encrypt from disk into a staging file, then upload from that file, so memory stays at a few
    // buffers whatever the file size. A try after a stall or a lost connection reuses the file and
    // its keys: the server resumes only the same ciphertext (its upload token is its hash).
    let staged = match uploads::take_staged(id, source_len) {
        Some(staged) => {
            bridge_log(
                BRIDGE_LOG_INFO,
                &format!("wa_send_media: reusing the encrypted file of the last try ({} bytes)", staged.ciphertext_len),
            );
            staged
        }
        None => match uploads::watch(control, stage_encrypted_upload(path, media_type, Arc::clone(control)), false).await {
            Ended::Done(Ok((file, info, ciphertext_len))) => uploads::Staged::new(file, info, ciphertext_len, source_len),
            Ended::Done(Err(status)) => return Err(control.stopped().map_or(status, stopped)),
            Ended::Stopped(stop) => return Err(stopped(stop)),
        },
    };

    let source = Arc::new(StagedUploadSource::new(staged.file.path.clone(), staged.ciphertext_len, Arc::clone(control)));
    let upload_started = std::time::Instant::now();
    let ended = uploads::watch(
        control,
        client.upload_stream(SharedUploadSource(Arc::clone(&source)), staged.info_copy(), media_type),
        true,
    )
    .await;
    let failure = match ended {
        // `staged` drops on return: the staging file is deleted.
        Ended::Done(Ok(upload)) if control.mark_uploaded() => return Ok(upload),
        // Stopped just as the server took the file: the message isn't written.
        Ended::Done(Ok(_)) => Failure::from_stop(control.stopped().unwrap_or(uploads::Stop::Cancelled)),
        Ended::Done(Err(err)) => {
            let attempts = source.attempts.load(std::sync::atomic::Ordering::Relaxed);
            log_upload_failure(err.as_ref(), attempts.min(MAX_UPLOAD_ATTEMPTS), upload_started.elapsed());
            uploads::classify(err.as_ref(), source.cap_hit_after_whole_body())
        }
        // The library's upload thread ends at its next read, which fails.
        Ended::Stopped(stop) => Failure::from_stop(stop),
    };
    let kept = failure.keeps_staging_file();
    // Sizes and times only (SEC-LOG-01).
    bridge_log(
        BRIDGE_LOG_INFO,
        &format!(
            "wa_send_media: upload of {} bytes ended after {} s: {}{}",
            staged.ciphertext_len,
            upload_started.elapsed().as_secs(),
            failure.describe(),
            if kept { "; the encrypted file is kept for the next try" } else { "" }
        ),
    );
    if kept {
        uploads::keep_staged(id, staged);
    }
    Err(failure.status())
}

/// Stops the upload of media message `message_id` (plan-02 stage 2b, ABI 7). Returns at once
/// and never blocks (ARCH-FFI-11):
/// * `WA_OK`: it was uploading and stops within one buffer; its `wa_send_media` completes with
///   `WA_ERR_CANCELLED`.
/// * `WA_ERR_NOT_FOUND`: no upload was running (one kept for a retry is deleted); the app stops
///   the message itself.
/// * `WA_ERR_BUSY`: the server already has the file and the message is being written; nothing
///   changes.
/// * `WA_ERR_INVALID_ARGUMENT`: not a message ID this app sends under.
#[unsafe(no_mangle)]
pub extern "C" fn wa_cancel_upload(message_id: *const c_char) -> c_int {
    ffi_guard("wa_cancel_upload", WA_ERR_PANIC, || {
        let Some(id) = (unsafe { owned_str(message_id) }) else { return WA_ERR_INVALID_ARGUMENT };
        if !pending_sends::is_valid_outgoing_message_id(&id) {
            return WA_ERR_INVALID_ARGUMENT;
        }
        match uploads::cancel(&id) {
            uploads::CancelResult::Stopped => WA_OK,
            uploads::CancelResult::NotRunning => WA_ERR_NOT_FOUND,
            uploads::CancelResult::TooLate => WA_ERR_BUSY,
        }
    })
}

/// Downloads a received attachment to `output_path`. Async command; the
/// completion payload is the path written. Progress is reported as
/// `downloadProgress` events.
#[unsafe(no_mangle)]
pub extern "C" fn wa_download_media(
    client_ptr: *mut c_void,
    request_id: u64,
    chat_id: *const c_char,
    message_id: *const c_char,
    output_path: *const c_char,
) -> c_int {
    ffi_guard("wa_download_media", WA_ERR_PANIC, || {
        let Some(state) = (unsafe { bridge_state(client_ptr) }) else { return WA_ERR_INVALID_ARGUMENT };
        let Some(message_id) = (unsafe { owned_str(message_id) }) else { return WA_ERR_INVALID_ARGUMENT };
        let Some(output_path) = (unsafe { owned_str(output_path) }) else { return WA_ERR_INVALID_ARGUMENT };
        let chat_id = unsafe { owned_str(chat_id) }.unwrap_or_default();
        let client_arc = match bridge_client(state) {
            Ok(c) => c,
            Err(status) => return status,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(c) => c,
            Err(status) => return status,
        };
        spawn_request(
            &state.runtime,
            completion,
            download_media_task(client_arc, chat_id, message_id, output_path),
        );
        WA_OK
    })
}

async fn download_media_task(
    client_arc: Arc<Client>,
    chat_id_str: String,
    msg_id_str: String,
    out_path_str: String,
) -> TaskResult {
    // A non-empty file at the target path is an earlier, finished download.
    if let Ok(metadata) = tokio::fs::metadata(&out_path_str).await {
        if metadata.len() > 0 {
            return Ok(out_path_str);
        }
    }

    // The lock is released before logging: the log goes through a C# callback (ARCH-FFI-15).
    let params = MEDIA_PARAMS.lock_or_recover().as_ref().and_then(|m| m.get(&msg_id_str)).cloned();
    let Some(params) = params else {
        bridge_log(BRIDGE_LOG_WARNING, "wa_download_media: no download parameters for this message");
        return Err(WA_ERR_NOT_FOUND);
    };

    // One download per message at a time: a second one would write the same file.
    let Some(_in_flight) = downloads::InFlight::claim(&msg_id_str) else {
        bridge_log(BRIDGE_LOG_WARNING, "wa_download_media: this file is already downloading");
        return Err(WA_ERR_BUSY);
    };

    // Ensure parent directory exists
    if let Some(parent) = std::path::Path::new(&out_path_str).parent() {
        let _ = tokio::fs::create_dir_all(parent).await;
    }

    // The bytes go to "<target>.part" and are renamed into place once the file checks out, so a
    // file at the target path is always a finished one. Before, a half-written file there was
    // taken as finished by a second request, and the bubble showed an empty photo with no
    // download button (2d retest 3, 2026-12-13).
    let part_path = downloads::part_path(&out_path_str);
    let outcome = match download_attempt(&client_arc, &params, &msg_id_str, &part_path).await {
        Ok(()) => Ok(()),
        // A sign-out or quit: no re-upload request.
        Err(downloads::AttemptFailure::Shutdown) => Err(WA_ERR_CANCELLED),
        Err(downloads::AttemptFailure::Io) => {
            bridge_log(BRIDGE_LOG_WARNING, "wa_download_media: could not create the target file");
            Err(WA_ERR_IO)
        }
        Err(first) => {
            // The link may have expired: ask the sender's phone to upload it again.
            bridge_log(
                BRIDGE_LOG_WARNING,
                &format!("wa_download_media: {}; asking the sender's phone to upload it again", first.describe()),
            );
            // Back to an empty ring, which the app draws as indeterminate while the phone answers
            // (MessageContent.IsProgressIndeterminate), instead of the last attempt's percentage.
            events::push_download_progress(&msg_id_str, 0, params.file_length as i64);
            match request_reupload(&client_arc, &params, &chat_id_str, &msg_id_str).await {
                downloads::Reupload::NewPath(direct_path) => {
                    let fresh = StoredDownloadParams { direct_path, ..params.clone() };
                    let raw_path = downloads::raw_path(&out_path_str);
                    match download_reuploaded_copy(&client_arc, &fresh, &msg_id_str, &raw_path, &part_path).await {
                        Ok(()) => {
                            // Kept only once it opened: a copy that can't be opened would cost a
                            // whole download before every later request (retest 4).
                            if let Some(p) = MEDIA_PARAMS.lock_or_recover().as_mut().and_then(|m| m.get_mut(&msg_id_str)) {
                                p.direct_path = fresh.direct_path.clone();
                            }
                            Ok(())
                        }
                        Err(again) => {
                            bridge_log(
                                BRIDGE_LOG_WARNING,
                                &format!("wa_download_media: the phone uploaded it again, but {}", again.describe()),
                            );
                            Err(again.status())
                        }
                    }
                }
                downloads::Reupload::Gone => {
                    bridge_log(BRIDGE_LOG_WARNING, "wa_download_media: the sender's phone no longer has the file");
                    Err(WA_ERR_NOT_FOUND)
                }
                // The phone is off or offline: the app says so (UX-CHAT-34, retest 3).
                downloads::Reupload::NoAnswer => Err(WA_ERR_TIMEOUT),
                // request_reupload logged why.
                downloads::Reupload::Failed => Err(first.status()),
            }
        }
    };

    if let Err(status) = outcome {
        let _ = tokio::fs::remove_file(&part_path).await;
        return Err(status);
    }
    if tokio::fs::rename(&part_path, &out_path_str).await.is_err() {
        let _ = tokio::fs::remove_file(&part_path).await;
        bridge_log(BRIDGE_LOG_WARNING, "wa_download_media: could not move the finished file into place");
        return Err(WA_ERR_IO);
    }

    // Update in-memory message mediaUrl
    if !chat_id_str.is_empty() {
        if let Ok(mut msgs_guard) = MESSAGES.lock() {
            if let Some(ref mut map) = *msgs_guard {
                if let Some(list) = map.get_mut(&chat_id_str) {
                    if let Some(m) = list.iter_mut().find(|m| m.id == msg_id_str) {
                        m.mediaUrl = Some(out_path_str.clone());
                    }
                }
            }
        }
        save_global_cache_to_disk();
    }

    Ok(out_path_str)
}

/// One download into `out_path`, stopped when no byte has moved for 30 s (plan-02 2d).
async fn download_attempt(
    client: &Client,
    params: &StoredDownloadParams,
    msg_id: &str,
    out_path: &str,
) -> Result<(), downloads::AttemptFailure> {
    use whatsapp_rust::ErrorChainExt;
    let file = create_std_file(out_path).await.map_err(|_| downloads::AttemptFailure::Io)?;
    let watch = downloads::DownloadWatch::new();
    let writer = downloads::ProgressFile::new(file, msg_id, params.file_length, Arc::clone(&watch));
    match downloads::watch(&watch, client.download_to_writer(params, writer)).await? {
        Ok(mut written) => {
            use std::io::Write;
            let _ = written.flush();
            Ok(())
        }
        // The writer refuses bytes once the watch stopped it, so the download ends with an error.
        Err(_) if watch.is_stopped() => Err(downloads::AttemptFailure::Stalled),
        // A whole file that didn't check out: the writer refused to fetch it again from the other
        // hosts (retest 4). The library's own reason went with the first host when others came
        // after it.
        Err(e) if watch.whole_copy_refused() => {
            let detail = downloads::failure_detail(e.as_ref());
            let why = if detail == "a read or write failed" { "its MAC or a hash didn't match" } else { detail };
            bridge_log(BRIDGE_LOG_WARNING, &format!("wa_download_media: the whole file arrived, but {why}"));
            Err(downloads::AttemptFailure::Refused)
        }
        Err(e) => {
            // The media server's HTTP status (404 or 410 = the link expired), or why the file was
            // refused and how much of it had arrived; never the URL.
            let answer = match e.http_status() {
                Some(status) => format!("the media server answered {status}"),
                None => {
                    let got = watch.most_written();
                    let share = if params.file_length > 0 { got.saturating_mul(100) / params.file_length } else { 0 };
                    format!("{} ({share}% of the file had arrived)", downloads::failure_detail(e.as_ref()))
                }
            };
            bridge_log(BRIDGE_LOG_WARNING, &format!("wa_download_media: {answer}"));
            Err(downloads::AttemptFailure::Failed)
        }
    }
}

/// Fetches the copy the phone sent again (`params` holds its new path) once, as it is, into
/// `raw_path`, then opens it into `part_path` with the message's key (2d retest 4).
///
/// Since late September 2026 an Android phone encrypts this copy with a new key it never
/// shares: it arrives whole, the same size as the original, and fails its MAC under the
/// message's key for every media type. Other projects found no way to open it, and report that
/// WhatsApp Web can't either (whatsapp-rust #2133, wacli #462, zapo #286). That is `Unreadable`,
/// which the app tells the user. Fetched through `RawCiphertext`, which the library checks
/// against the original's encrypted hash, so a success there means the copy is the original
/// byte for byte. Logs kinds only, never hashes, keys or paths (SEC-LOG-01).
async fn download_reuploaded_copy(
    client: &Client,
    params: &StoredDownloadParams,
    msg_id: &str,
    raw_path: &str,
    part_path: &str,
) -> Result<(), downloads::AttemptFailure> {
    use whatsapp_rust::ErrorChainExt;
    use whatsapp_rust::wacore::download::Downloadable;
    let Some(key) = params.media_key.clone() else { return Err(downloads::AttemptFailure::Failed) };
    let file = create_std_file(raw_path).await.map_err(|_| downloads::AttemptFailure::Io)?;
    let watch = downloads::DownloadWatch::new();
    let writer = downloads::ProgressFile::new(file, msg_id, params.file_length, Arc::clone(&watch));
    let fetched = downloads::watch(&watch, client.download_to_writer(&downloads::RawCiphertext(params), writer)).await;
    let is_original = match fetched {
        Ok(Ok(writer)) => {
            drop(writer);
            true
        }
        // A whole copy whose bytes aren't the original's, kept by the writer for the check below.
        Ok(Err(_)) if watch.whole_copy_refused() && !watch.is_stopped() => false,
        Ok(Err(e)) => {
            let _ = tokio::fs::remove_file(raw_path).await;
            if watch.is_stopped() {
                return Err(downloads::AttemptFailure::Stalled);
            }
            let answer = match e.http_status() {
                Some(status) => format!("the media server answered {status}"),
                None => downloads::failure_detail(e.as_ref()).to_string(),
            };
            bridge_log(BRIDGE_LOG_WARNING, &format!("wa_download_media: the phone's new copy: {answer}"));
            return Err(downloads::AttemptFailure::Failed);
        }
        Err(stopped) => {
            let _ = tokio::fs::remove_file(raw_path).await;
            return Err(stopped);
        }
    };

    let kind = params.app_info();
    let plain = if is_original { params.file_sha256().map(<[u8]>::to_vec) } else { None };
    let (raw, out) = (std::path::PathBuf::from(raw_path), std::path::PathBuf::from(part_path));
    let opened = tokio::task::spawn_blocking(move || downloads::open_reuploaded_copy(&raw, &out, &key, kind, plain.as_deref())).await;
    let _ = tokio::fs::remove_file(raw_path).await;
    match opened {
        Ok(Ok(_)) => {
            if !is_original {
                bridge_log(
                    BRIDGE_LOG_INFO,
                    "wa_download_media: the phone's new copy differs from the original but opens with the message's key (accepted by its MAC)",
                );
            }
            Ok(())
        }
        Ok(Err(downloads::CopyFailure::Unreadable(why))) => {
            bridge_log(
                BRIDGE_LOG_WARNING,
                &format!("wa_download_media: the phone's new copy can't be opened with the message's key ({why}); the phone most likely encrypted it with a new key it didn't share"),
            );
            Err(downloads::AttemptFailure::Unreadable)
        }
        Ok(Err(downloads::CopyFailure::Io)) => Err(downloads::AttemptFailure::Io),
        Err(_) => Err(downloads::AttemptFailure::Failed),
    }
}

/// Asks the sender's phone to upload the file again (plan-02 2d), naming the chat, sender and
/// from-me flag as WhatsApp knows them.
///
/// Built here from the library's parts instead of `client.media_reupload()`, which addresses
/// the request to this PC's own device (`to` = the account JID with this device's number).
/// WhatsApp Web, whatsmeow and the library's own history-sync request send it to the account
/// (`to_non_ad`), and in the 2d retest no request of ours was ever answered, not even with
/// "not found" for a photo the phone no longer has.
async fn request_reupload(client: &Client, params: &StoredDownloadParams, chat_id: &str, msg_id: &str) -> downloads::Reupload {
    use whatsapp_rust::wacore::media_retry::{
        build_media_retry_receipt, encrypt_media_retry_receipt, parse_media_retry_notification,
    };
    let Some(key) = params.media_key.as_deref() else { return downloads::Reupload::Failed };
    let Some(own) = client.pn().map(|j| j.to_non_ad()) else { return downloads::Reupload::Failed };
    let own_text = own.to_string();

    // The bridge's copy of the message, for entries cached before 2d (no origin stored).
    let kept = if params.chat_jid.is_none() {
        let key = chat_id.strip_prefix("wa_").unwrap_or(chat_id);
        MESSAGES.lock_or_recover().as_ref().and_then(|map| {
            map.get(key)
                .and_then(|list| list.iter().find(|m| m.id == msg_id))
                .map(|m| (m.isOutgoing, m.senderId.clone()))
        })
    } else {
        None
    };
    let origin = downloads::reupload_origin(
        params,
        chat_id,
        kept.as_ref().map(|(out, sender)| (*out, sender.as_str())),
        Some(&own_text),
    );
    let Ok(chat_jid) = origin.chat.parse::<Jid>() else {
        bridge_log(BRIDGE_LOG_WARNING, "wa_download_media: the chat ID isn't a JID; no re-upload request");
        return downloads::Reupload::Failed;
    };
    let participant: Option<Jid> = origin.participant.as_deref().and_then(|p| p.parse::<Jid>().ok()).map(|j| j.to_non_ad());
    let Ok((ciphertext, iv)) = encrypt_media_retry_receipt(key, msg_id) else { return downloads::Reupload::Failed };

    // Registered before sending, so an early answer isn't missed.
    let waiter = client.wait_for_node(
        whatsapp_rust::NodeFilter::tag("notification").attr("type", "mediaretry").attr("id", msg_id),
    );
    let receipt = build_media_retry_receipt(&own, msg_id, &chat_jid, origin.from_me, participant.as_ref(), &ciphertext, &iv);
    if client.send_node(receipt).await.is_err() {
        bridge_log(BRIDGE_LOG_WARNING, "wa_download_media: the re-upload request couldn't be sent");
        return downloads::Reupload::Failed;
    }
    // Kinds only (SEC-LOG-01): whether it was a group and the user's own message.
    let kind = format!(
        "{}{}",
        if chat_jid.to_string().ends_with("@g.us") { "group" } else { "direct chat" },
        if origin.from_me { ", own message" } else { "" }
    );
    match tokio::time::timeout(downloads::REUPLOAD_TIMEOUT, waiter).await {
        Ok(Ok(node)) => match parse_media_retry_notification(&node.get(), key) {
            Ok(answer) => {
                bridge_log(BRIDGE_LOG_INFO, &format!("wa_download_media: the phone answered the re-upload request ({kind}): {}", downloads::describe_reupload(&answer)));
                downloads::classify_reupload(Some(answer))
            }
            Err(_) => {
                bridge_log(BRIDGE_LOG_WARNING, &format!("wa_download_media: the phone's answer ({kind}) couldn't be read"));
                downloads::Reupload::Failed
            }
        },
        Ok(Err(_)) => {
            bridge_log(BRIDGE_LOG_WARNING, &format!("wa_download_media: stopped waiting for the phone's answer ({kind})"));
            downloads::Reupload::Failed
        }
        Err(_) => {
            bridge_log(BRIDGE_LOG_WARNING, &format!("wa_download_media: no answer to the re-upload request in 35 s ({kind})"));
            downloads::Reupload::NoAnswer
        }
    }
}

/// Creates (or truncates) a file without blocking a runtime worker thread.
async fn create_std_file(path: &str) -> std::io::Result<std::fs::File> {
    Ok(tokio::fs::File::create(path).await?.into_std().await)
}

/// Deletes one of the user's own messages for everyone. Async command; the
/// completion payload is empty.
#[unsafe(no_mangle)]
pub extern "C" fn wa_revoke_message(
    client_ptr: *mut c_void,
    request_id: u64,
    chat_id: *const c_char,
    message_id: *const c_char,
) -> c_int {
    ffi_guard("wa_revoke_message", WA_ERR_PANIC, || {
        let Some(state) = (unsafe { bridge_state(client_ptr) }) else { return WA_ERR_INVALID_ARGUMENT };
        let Some(chat_id) = (unsafe { owned_str(chat_id) }) else { return WA_ERR_INVALID_ARGUMENT };
        let Some(message_id) = (unsafe { owned_str(message_id) }) else { return WA_ERR_INVALID_ARGUMENT };
        let client_arc = match bridge_client(state) {
            Ok(c) => c,
            Err(status) => return status,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(c) => c,
            Err(status) => return status,
        };
        spawn_request(&state.runtime, completion, revoke_message_task(client_arc, chat_id, message_id));
        WA_OK
    })
}

async fn revoke_message_task(client_arc: Arc<Client>, raw_chat_id: String, msg_id_str: String) -> TaskResult {
    if !client_arc.is_connected() {
        return Err(WA_ERR_NOT_CONNECTED);
    }

    let lid_mappings = LID_MAPPINGS.lock_or_recover().clone().unwrap_or_default();
    let chat_id_str = canonicalize_chat_id(&raw_chat_id, &lid_mappings);
    let jid: Jid = chat_id_str.parse().map_err(|_| WA_ERR_INVALID_ARGUMENT)?;

    let msg_id_for_async = msg_id_str.clone();
    let res = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        client_arc.revoke_message(jid, msg_id_for_async, whatsapp_rust::send::RevokeType::Sender),
    )
    .await;

    match map_timed("wa_revoke_message", res) {
        Ok(_) => {
            // The chat's preview is a separate copy: without this it kept showing the video after
            // a restart, "You: Video" in the app's chat list (Ashish, 2026-12-12).
            let preview_changed = {
                let mut guard = CHATS.lock_or_recover();
                guard.as_mut().is_some_and(|chats| revoke_preview_in(chats, &chat_id_str, &msg_id_str))
            };
            if preview_changed {
                schedule_chats_updated();
            }
            // Update local in-memory message to revoked placeholder
            if let Ok(mut msgs_guard) = MESSAGES.lock() {
                if let Some(ref mut map) = *msgs_guard {
                    if let Some(list) = map.get_mut(&chat_id_str) {
                        if let Some(m) = list.iter_mut().find(|m| m.id == msg_id_str) {
                            m.text = "You deleted this message".to_string();
                            m.mediaType = "revoked".to_string();
                            m.isRevoked = true;
                            m.isEdited = false;
                            m.caption = None;
                            m.fileName = None;
                            m.fileSize = None;
                            m.mimeType = None;
                            m.thumbnailBase64 = None;
                            m.mediaUrl = None;
                            m.durationSeconds = None;
                            m.isHd = false;
                            m.quotedText = None;
                            m.quotedSender = None;
                            m.reactions.clear();
                            m.reactionDetails = None;
                        }
                    }
                }
            }
            save_global_cache_to_disk();
            Ok(String::new())
        }
        Err(status) => Err(status),
    }
}

/// Deletes a message from this device and syncs the deletion to the user's
/// other devices. Async command; the completion payload is empty. The local
/// copy is removed even when the sync fails, so the completion is `WA_OK`
/// unless the arguments are invalid.
#[unsafe(no_mangle)]
pub extern "C" fn wa_delete_message_for_me(
    client_ptr: *mut c_void,
    request_id: u64,
    chat_id: *const c_char,
    message_id: *const c_char,
    from_me: bool,
    timestamp_ms: i64,
) -> c_int {
    ffi_guard("wa_delete_message_for_me", WA_ERR_PANIC, || {
        let Some(state) = (unsafe { bridge_state(client_ptr) }) else { return WA_ERR_INVALID_ARGUMENT };
        let Some(chat_id) = (unsafe { owned_str(chat_id) }) else { return WA_ERR_INVALID_ARGUMENT };
        let Some(message_id) = (unsafe { owned_str(message_id) }) else { return WA_ERR_INVALID_ARGUMENT };
        let client_arc = match bridge_client(state) {
            Ok(c) => c,
            Err(status) => return status,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(c) => c,
            Err(status) => return status,
        };
        spawn_request(
            &state.runtime,
            completion,
            delete_message_for_me_task(client_arc, chat_id, message_id, from_me, timestamp_ms),
        );
        WA_OK
    })
}

async fn delete_message_for_me_task(
    client_arc: Arc<Client>,
    raw_chat_id: String,
    msg_id_str: String,
    from_me: bool,
    timestamp_ms: i64,
) -> TaskResult {
    let lid_mappings = LID_MAPPINGS.lock_or_recover().clone().unwrap_or_default();
    let chat_id_str = canonicalize_chat_id(&raw_chat_id, &lid_mappings);
    let jid: Jid = chat_id_str.parse().map_err(|_| WA_ERR_INVALID_ARGUMENT)?;

    let ts_opt = if timestamp_ms > 0 { Some(timestamp_ms) } else { None };

    // The local copies go first, whatever the server says, so an ack that lands during the
    // network call below can't bring back a message deleted while it was still sending. That
    // includes the chat's preview: the app stores a preview it doesn't have as a message, and
    // after a restart its outbox sent one that had been deleted while sending (2c retest 2).
    deleted_for_me::apply(&raw_chat_id, &msg_id_str, from_me);
    save_global_cache_to_disk();

    let res = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        client_arc.chat_actions().delete_message_for_me(&jid, None, &msg_id_str, from_me, true, ts_opt),
    )
    .await;

    // Still a local success when the app-state sync fails (map_timed logs it).
    let _ = map_timed("wa_delete_message_for_me", res);
    Ok(String::new())
}

/// A message a chat's preview may show: not a system notice, and with text or media (the rule
/// the history sync uses to pick a chat's preview).
fn is_preview_worthy(m: &NativeMessage) -> bool {
    m.mediaType != "system_notice" && (!m.text.trim().is_empty() || (!m.mediaType.is_empty() && m.mediaType != "text"))
}

/// The message a chat's preview shows: the newest one that may be shown there.
fn preview_candidate(list: &[NativeMessage]) -> Option<NativeMessage> {
    list.iter().filter(|m| is_preview_worthy(m)).max_by_key(|m| m.timestamp).cloned()
}

/// Shows `candidate` as `chat`'s preview when it is at least as new as the preview shown, and
/// dates the chat by it (REL-TIME-01). Compared with the shown preview's time, not the chat's: a
/// chat time that had run ahead of its preview kept every newer message out of it (2d retest 4).
/// True when the preview changed.
fn offer_preview(chat: &mut NativeChat, candidate: NativeMessage) -> bool {
    if chat.lastMessage.as_ref().is_some_and(|shown| candidate.timestamp < shown.timestamp) {
        return false;
    }
    if candidate.timestamp > 0 {
        chat.lastMessageTimestamp = candidate.timestamp;
    }
    chat.lastMessage = Some(candidate);
    true
}

/// Repairs chats saved with a time ahead of their preview (2d retest 4): the history sync dated a
/// chat by its conversation timestamp, which moves with activity that isn't a message, and newer
/// messages then never became its preview. Each such chat shows its newest stored message that
/// may be shown, at that message's time, or keeps its preview at the preview's time
/// (pitfalls: only a message bumps a chat). Returns how many chats changed.
fn heal_chat_previews(chats: &mut HashMap<String, NativeChat>, msgs: &HashMap<String, Vec<NativeMessage>>) -> usize {
    let mut healed = 0;
    for (key, chat) in chats.iter_mut() {
        let Some(shown_ts) = chat.lastMessage.as_ref().map(|m| m.timestamp).filter(|ts| *ts > 0) else { continue };
        if chat.lastMessageTimestamp <= shown_ts {
            continue;
        }
        match msgs.get(key).and_then(|list| preview_candidate(list)).filter(|m| m.timestamp > shown_ts) {
            Some(newest) => {
                offer_preview(chat, newest);
            }
            None => chat.lastMessageTimestamp = shown_ts,
        }
        healed += 1;
    }
    healed
}

/// Removes the message `id` the user deleted for themselves from its chat in `map`. The chat is
/// stored under `chat_key`, or, for the user's own message, possibly under the chat's other ID
/// (LID or phone number), as `find_outgoing_key` allows. Returns that key and the message the
/// chat's preview should show now. The key is `None` when the message isn't stored; the chat's
/// preview can still show it.
fn remove_deleted_for_me(
    map: &mut HashMap<String, Vec<NativeMessage>>,
    chat_key: &str,
    id: &str,
    from_me: bool,
) -> (Option<String>, Option<NativeMessage>) {
    let key = if map.get(chat_key).is_some_and(|list| list.iter().any(|m| m.id == id && m.isOutgoing == from_me)) {
        Some(chat_key.to_string())
    } else if from_me {
        find_outgoing_key(map, chat_key, id)
    } else {
        None
    };
    let Some(list) = key.as_ref().and_then(|k| map.get_mut(k)) else {
        return (None, map.get(chat_key).and_then(|list| preview_candidate(list)));
    };
    list.retain(|m| m.id != id || m.isOutgoing != from_me);
    let preview = preview_candidate(list);
    (key, preview)
}

/// Where the deleted message `id` is a chat's preview, shows `replacement` (the chat's newest
/// remaining message, or nothing) instead, and moves the chat to that message's time, as the app
/// does on its side. Looks at `chat_key` first, then at every chat's preview (a cheap ID
/// comparison; the preview may sit under the chat's other ID). True when a preview changed.
fn replace_deleted_preview(chat_key: &str, id: &str, from_me: bool, replacement: Option<NativeMessage>) -> bool {
    let mut guard = CHATS.lock_or_recover();
    let Some(chats) = guard.as_mut() else { return false };
    replace_preview_in(chats, chat_key, id, from_me, replacement)
}

/// Where the user's own message `id`, just deleted for everyone, is a chat's preview, shows it as
/// deleted. Looks at `chat_key` first, then at every chat's preview, as `replace_preview_in` does.
/// True when a preview changed.
fn revoke_preview_in(chats: &mut HashMap<String, NativeChat>, chat_key: &str, id: &str) -> bool {
    let shows_it = |chat: &NativeChat| {
        chat.lastMessage.as_ref().is_some_and(|lm| lm.id == id && lm.isOutgoing && !lm.isRevoked)
    };
    let key = if chats.get(chat_key).is_some_and(|c| shows_it(c)) {
        Some(chat_key.to_string())
    } else {
        chats.iter().find(|(_, c)| shows_it(c)).map(|(k, _)| k.clone())
    };
    let Some(lm) = key.and_then(|k| chats.get_mut(&k)).and_then(|c| c.lastMessage.as_mut()) else { return false };
    lm.text = "You deleted this message".to_string();
    lm.mediaType = "revoked".to_string();
    lm.isRevoked = true;
    lm.isEdited = false;
    lm.caption = None;
    lm.fileName = None;
    lm.fileSize = None;
    lm.mimeType = None;
    lm.thumbnailBase64 = None;
    lm.mediaUrl = None;
    lm.durationSeconds = None;
    lm.isHd = false;
    lm.quotedText = None;
    lm.quotedSender = None;
    lm.quotedParticipant = None;
    lm.reactions.clear();
    lm.reactionDetails = None;
    true
}

fn replace_preview_in(
    chats: &mut HashMap<String, NativeChat>,
    chat_key: &str,
    id: &str,
    from_me: bool,
    replacement: Option<NativeMessage>,
) -> bool {
    let shows_it = |chat: &NativeChat| {
        chat.lastMessage.as_ref().is_some_and(|lm| lm.id == id && lm.isOutgoing == from_me)
    };
    let key = if chats.get(chat_key).is_some_and(|c| shows_it(c)) {
        Some(chat_key.to_string())
    } else {
        chats.iter().find(|(_, c)| shows_it(c)).map(|(k, _)| k.clone())
    };
    let Some(chat) = key.and_then(|k| chats.get_mut(&k)) else { return false };
    if let Some(ts) = replacement.as_ref().map(|m| m.timestamp).filter(|ts| *ts > 0) {
        chat.lastMessageTimestamp = ts;
    }
    chat.lastMessage = replacement;
    true
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_fetch_older_messages(
    client_ptr: *mut c_void,
    chat_id: *const c_char,
    count: c_int,
    anchor_id: *const c_char,
    anchor_from_me: bool,
    anchor_ts_ms: i64,
) -> c_int {
    ffi_guard("wa_fetch_older_messages", -1, || {
    if client_ptr.is_null() || chat_id.is_null() {
        return -1;
    }

    let state = unsafe { &*(client_ptr as *mut WhatsAppBridgeState) };
    let raw_chat_id = match unsafe { CStr::from_ptr(chat_id) }.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => return -2,
    };

    let candidates: Vec<String> = {
        let empty_lm = HashMap::new();
        let empty_rm = HashMap::new();
        let lg = LID_MAPPINGS.lock_or_recover();
        let rg = PN_TO_LIDS.lock_or_recover();
        get_chat_candidate_keys_with_rev(&raw_chat_id, lg.as_ref().unwrap_or(&empty_lm), rg.as_ref().or(Some(&empty_rm)))
    };
    let chat_id_str = canonicalize_chat_id_global(&raw_chat_id);

    let client_arc = match state.client.lock() {
        Ok(g) => match &*g {
            Some(c) => c.clone(),
            None => return -3,
        },
        Err(_) => return -4,
    };

    let anchor_str = if anchor_id.is_null() {
        String::new()
    } else {
        unsafe { CStr::from_ptr(anchor_id) }.to_str().unwrap_or("").to_string()
    };

    // Find the oldest message in memory or use provided anchor (keep lock scopes disjoint to prevent AB-BA deadlock)
    let (oldest_id, oldest_from_me, oldest_ts_ms) = if !anchor_str.is_empty() && anchor_ts_ms > 0 {
        (anchor_str, anchor_from_me, anchor_ts_ms)
    } else {
        let from_messages = {
            let msgs_guard = MESSAGES.lock_or_recover();
            msgs_guard.as_ref().and_then(|map| {
                for cand in &candidates {
                    if let Some(list) = map.get(cand) {
                        if let Some(first_msg) = list.iter().min_by_key(|m| m.timestamp) {
                            return Some((first_msg.id.clone(), first_msg.isOutgoing, first_msg.timestamp * 1000));
                        }
                    }
                }
                None
            })
        };

        if let Some(res) = from_messages {
            res
        } else {
            let from_chat = {
                let chats_guard = CHATS.lock_or_recover();
                chats_guard.as_ref().and_then(|map| {
                    for cand in &candidates {
                        if let Some(chat) = map.get(cand) {
                            if let Some(ref lm) = chat.lastMessage {
                                return Some((lm.id.clone(), lm.isOutgoing, lm.timestamp * 1000));
                            }
                        }
                    }
                    None
                })
            };

            if let Some(res) = from_chat {
                res
            } else {
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as i64)
                    .unwrap_or(0);
                (String::new(), false, now_ms)
            }
        }
    };

    let jid_target = if chat_id_str.contains('@') {
        chat_id_str.clone()
    } else {
        format!("{}@s.whatsapp.net", chat_id_str)
    };
    let jid_res: Result<Jid, _> = jid_target.parse();
    let jid = match jid_res {
        Ok(j) => j.to_non_ad(),
        Err(_) => return -5,
    };

    let fetch_count = if count <= 0 { 25 } else { count };

    eprintln!(
        "Requesting older messages for {} (count={}, anchor_id='{}', anchor_ts={})",
        chat_id_str, fetch_count, oldest_id, oldest_ts_ms
    );

    state.runtime.spawn(async move {
        let res = client_arc.fetch_message_history(
            &jid,
            &oldest_id,
            oldest_from_me,
            oldest_ts_ms,
            fetch_count,
        ).await;
        if let Err(e) = res {
            eprintln!("Failed to fetch older message history for {}: {}", chat_id_str, e);
            notify_history_chunk(&chat_id_str);
        }
    });

    0
    })
}

/// Registers the callback for the event stream (plan-02 stage 2a), replacing the eight
/// per-kind callbacks of ABI 3. Call it once at startup. `user_data` is passed back
/// unchanged on every call. The callback receives a UTF-8 JSON array of events, borrowed
/// for the call only, on the bridge's `wa-events` thread; it must copy the bytes and return
/// without calling back into the bridge. Pass a null callback to stop delivery. Returns
/// `WA_OK`.
#[unsafe(no_mangle)]
pub extern "C" fn wa_register_event_callback(
    callback: Option<events::EventCallback>,
    user_data: *mut c_void,
) -> c_int {
    ffi_guard("wa_register_event_callback", WA_ERR_PANIC, || {
        install_panic_hook();
        events::register(callback, user_data);
        WA_OK
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_get_sync_status(client_ptr: *mut c_void) -> *mut c_char {
    ffi_guard("wa_get_sync_status", std::ptr::null_mut(), || {
    if client_ptr.is_null() {
        let s = serde_json::json!({
            "isSyncing": false,
            "progress": -1,
            "offlineTotal": 0,
            "offlineProcessed": 0,
            "offlineArrived": 0,
            "offlineCompleted": true,
            "historyTasks": 0,
            "commitPending": 0,
            "activeHandlers": 0
        });
        return CString::new(s.to_string())
            .map(|c| c.into_raw())
            .unwrap_or(std::ptr::null_mut());
    }

    let state = unsafe { &*(client_ptr as *const WhatsAppBridgeState) };
    let client_opt = state.client.lock().ok().and_then(|g| g.clone());

    let active_hist = ACTIVE_HISTORY_HANDLERS.load(std::sync::atomic::Ordering::SeqCst);
    let active_msgs = ACTIVE_MESSAGE_HANDLERS.load(std::sync::atomic::Ordering::SeqCst);
    let active_handlers = active_hist + active_msgs;
    let init_done = INITIAL_SYNC_DONE.load(std::sync::atomic::Ordering::SeqCst);
    let last_emitted = SYNC_LAST_EMITTED.load(std::sync::atomic::Ordering::SeqCst);
    let offline_processed = OFFLINE_BRIDGE_PROCESSED.load(std::sync::atomic::Ordering::SeqCst);
    let had_offline = HAD_OFFLINE_BACKLOG.load(std::sync::atomic::Ordering::SeqCst);
    let has_hist = HAS_HISTORY_WORK.load(std::sync::atomic::Ordering::SeqCst);
    let ib_completed = OFFLINE_IB_COMPLETED.load(std::sync::atomic::Ordering::SeqCst);

    let (offline_active, offline_completed, offline_total, offline_arrived, history_tasks, commit_pending) =
        if let Some(ref c) = client_opt {
            let st = c.sync_status();
            (
                st.offline_active,
                st.offline_completed || ib_completed,
                st.offline_total,
                st.offline_arrived,
                st.history_tasks,
                st.commit_batch_pending,
            )
        } else {
            (false, true, 0, 0, 0, 0)
        };

    let monitor_running = SYNC_MONITOR_RUNNING.load(std::sync::atomic::Ordering::SeqCst);
    let groups_active = INITIAL_GROUP_SYNC_ACTIVE.load(std::sync::atomic::Ordering::SeqCst);
    let has_offline_work = (offline_total > 0 || had_offline) && (!offline_completed || offline_active);
    let is_syncing = !init_done
        && (monitor_running
            || groups_active
            || has_offline_work
            || history_tasks > 0
            || active_handlers > 0
            || commit_pending > 0
            || has_hist);

    let json = serde_json::json!({
        "isSyncing": is_syncing,
        "progress": last_emitted,
        "offlineTotal": offline_total,
        "offlineProcessed": offline_processed,
        "offlineArrived": offline_arrived,
        "offlineCompleted": offline_completed,
        "historyTasks": history_tasks,
        "commitPending": commit_pending,
        "activeHandlers": active_handlers
    });

    CString::new(json.to_string())
        .map(|c| c.into_raw())
        .unwrap_or(std::ptr::null_mut())
    })
}

fn apply_group_picture_results(
    found: &[(String, String)],
    lid_mappings: &HashMap<String, String>,
    emit_events: bool,
) {
    if found.is_empty() {
        return;
    }
    let mut any_saved = false;
    if let Ok(mut cg) = CHATS.lock() {
        if let Some(ref mut cmap) = *cg {
            for (cgid, url) in found {
                for (k, chat) in cmap.iter_mut() {
                    if chat_ids_match(k, cgid, lid_mappings) {
                        chat.pictureUrl = Some(url.clone());
                        any_saved = true;
                    }
                }
            }
        }
    }
    if any_saved {
        save_global_cache_to_disk();
        if emit_events {
            for (cgid, url) in found {
                notify_picture_updated(cgid, url);
            }
            schedule_chats_updated();
        }
    }
}

async fn lookup_single_group_picture(
    client: &Client,
    jid: &Jid,
    preview: bool,
    lid_mappings: &HashMap<String, String>,
) -> (Option<String>, bool) {
    use whatsapp_rust::wacore::iq::contacts::ProfilePictureLookup;
    let raw = jid.to_string();
    let canon = canonicalize_chat_id(&raw, lid_mappings);
    let timeout_dur = std::time::Duration::from_secs(6);

    let direct_res = tokio::time::timeout(
        timeout_dur,
        client.groups().lookup_profile_picture(jid, preview, None),
    )
    .await;

    let mut perm_direct = false;
    match direct_res {
        Ok(Ok(ProfilePictureLookup::Found(pic))) => {
            clear_picture_negative(&raw, &canon);
            return (Some(pic.url), false);
        }
        Ok(Ok(ProfilePictureLookup::RateOverlimit)) => {
            set_picture_rate_limited(60);
            return (None, true);
        }
        Ok(Ok(ProfilePictureLookup::NotFound | ProfilePictureLookup::NotAuthorized)) => {
            perm_direct = true;
        }
        _ => {}
    }

    let comm_res = tokio::time::timeout(
        timeout_dur,
        client.groups().lookup_community_profile_picture(jid, preview, None),
    )
    .await;

    match comm_res {
        Ok(Ok(ProfilePictureLookup::Found(pic))) => {
            clear_picture_negative(&raw, &canon);
            (Some(pic.url), false)
        }
        Ok(Ok(ProfilePictureLookup::RateOverlimit)) => {
            set_picture_rate_limited(60);
            (None, true)
        }
        Ok(Ok(ProfilePictureLookup::NotFound | ProfilePictureLookup::NotAuthorized)) => {
            record_picture_negative(&raw, &canon, true);
            (None, false)
        }
        _ => {
            if perm_direct {
                record_picture_negative(&raw, &canon, true);
            }
            (None, false)
        }
    }
}

fn upsert_outgoing_message_chat(
    chat_id_str: &str,
    native_msg: NativeMessage,
    now_ts: i64,
    lid_mappings: &HashMap<String, String>,
) {
    let contact_names = CONTACT_NAMES.lock().ok().and_then(|g| g.clone()).unwrap_or_default();
    let pushnames = PUSHNAMES.lock().ok().and_then(|g| g.clone()).unwrap_or_default();
    let group_names = GROUP_NAMES.lock().ok().and_then(|g| g.clone()).unwrap_or_default();

    let mut chats_guard = CHATS.lock_or_recover();
    let chats_map = chats_guard.get_or_insert_with(HashMap::new);
    if let Some((_, chat)) = chats_map
        .iter_mut()
        .find(|(k, _)| chat_ids_match(k, chat_id_str, lid_mappings))
    {
        chat.lastMessageTimestamp = now_ts;
        chat.lastMessage = Some(native_msg);
    } else {
        let is_group = chat_id_str.ends_with("@g.us");
        let default_title = format_chat_title(
            chat_id_str,
            None,
            &contact_names,
            &pushnames,
            &group_names,
            lid_mappings,
        );
        chats_map.insert(
            chat_id_str.to_string(),
            NativeChat {
                id: chat_id_str.to_string(),
                platformId: "WhatsApp".to_string(),
                title: default_title,
                isGroup: is_group,
                unreadCount: 0,
                lastMessageTimestamp: now_ts,
                lastMessage: Some(native_msg),
                pictureUrl: None,
            },
        );
    }
}

/// Looks up preview pictures for a JSON array of group JIDs. Async command;
/// the completion payload is a JSON array of `{ "chatId", "url" }` objects
/// for the groups that have one (possibly `[]`).
#[unsafe(no_mangle)]
pub extern "C" fn wa_get_group_profile_pictures(
    client_ptr: *mut c_void,
    request_id: u64,
    jids_json: *const c_char,
) -> c_int {
    ffi_guard("wa_get_group_profile_pictures", WA_ERR_PANIC, || {
        let Some(state) = (unsafe { bridge_state(client_ptr) }) else { return WA_ERR_INVALID_ARGUMENT };
        let Some(raw_json) = (unsafe { owned_str(jids_json) }) else { return WA_ERR_INVALID_ARGUMENT };
        let client_arc = match bridge_client(state) {
            Ok(c) => c,
            Err(status) => return status,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(c) => c,
            Err(status) => return status,
        };
        spawn_request(&state.runtime, completion, group_profile_pictures_task(client_arc, raw_json));
        WA_OK
    })
}

/// Most group JIDs one `wa_get_group_profile_pictures` call accepts (SEC-FFI-06).
const MAX_GROUP_PICTURE_JIDS: usize = 1000;

async fn group_profile_pictures_task(client_arc: Arc<Client>, raw_json: String) -> TaskResult {
    let empty_arr = || -> TaskResult { Ok("[]".to_string()) };
    if is_picture_rate_limited() || !client_arc.is_connected() {
        return empty_arr();
    }

    let raw_jids: Vec<String> = serde_json::from_str(&raw_json).map_err(|_| WA_ERR_INVALID_ARGUMENT)?;
    if raw_jids.len() > MAX_GROUP_PICTURE_JIDS {
        return Err(WA_ERR_INVALID_ARGUMENT);
    }
    if raw_jids.is_empty() {
        return empty_arr();
    }

    let lid_mappings = LID_MAPPINGS
        .lock()
        .ok()
        .and_then(|g| g.clone())
        .unwrap_or_default();

    let mut parsed: Vec<(String, Jid)> = Vec::new();
    let mut seen = HashSet::new();
    for raw in raw_jids {
        let clean = raw.trim().strip_prefix("wa_").unwrap_or(raw.trim());
        let canon = canonicalize_chat_id(clean, &lid_mappings);
        if !canon.ends_with("@g.us") || is_picture_negatively_cached(clean, &canon) {
            continue;
        }
        if !seen.insert(canon.clone()) {
            continue;
        }
        if let Ok(jid) = canon.parse::<Jid>() {
            parsed.push((canon, jid));
        }
    }

    if parsed.is_empty() {
        return empty_arr();
    }

    let mut found_results: Vec<(String, String)> = Vec::new();
    let mut unresolved: Vec<(String, Jid)> = Vec::new();
    let total_chunks = (parsed.len() + 49) / 50;

    {
        let mut hit_rate_limit = false;
        for (idx, chunk) in parsed.chunks(50).enumerate() {
            if is_picture_rate_limited() {
                break;
            }
            if idx > 0 && idx < total_chunks {
                tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            }
            let jid_slice: Vec<Jid> = chunk.iter().map(|(_, j)| j.clone()).collect();
            let mut resolved_in_chunk: HashSet<String> = HashSet::new();
            match tokio::time::timeout(
                std::time::Duration::from_secs(12),
                client_arc.groups().get_profile_pictures(
                    jid_slice,
                    whatsapp_rust::wacore::iq::groups::PictureType::Preview,
                ),
            )
            .await
            {
                Ok(Ok(pics)) => {
                    for pic in pics {
                        let raw_g = pic.group_jid.to_string();
                        let canon_g = canonicalize_chat_id(&raw_g, &lid_mappings);
                        match pic.outcome() {
                            whatsapp_rust::wacore::iq::groups::GroupProfilePictureOutcome::Found {
                                url,
                                ..
                            } => {
                                clear_picture_negative(&raw_g, &canon_g);
                                resolved_in_chunk.insert(canon_g.clone());
                                resolved_in_chunk.insert(raw_g);
                                found_results.push((canon_g, url));
                            }
                            whatsapp_rust::wacore::iq::groups::GroupProfilePictureOutcome::Error {
                                code: 429,
                            } => {
                                set_picture_rate_limited(60);
                                hit_rate_limit = true;
                            }
                            // w:g2 only handles community subgroups; non-community groups fall back to w:profile:picture below.
                            _ => {}
                        }
                    }
                    if hit_rate_limit {
                        break;
                    }
                }
                Ok(Err(e)) => {
                    eprintln!("wa_get_group_profile_pictures batch error: {:?}", e);
                }
                Err(_) => {
                    eprintln!("wa_get_group_profile_pictures batch timed out");
                }
            }
            for (raw_g, jid) in chunk {
                let canon_g = canonicalize_chat_id(raw_g, &lid_mappings);
                if !resolved_in_chunk.contains(&canon_g) && !resolved_in_chunk.contains(raw_g) {
                    unresolved.push((raw_g.clone(), jid.clone()));
                }
            }
        }

        // Fallback via w:profile:picture for regular standalone @g.us groups (bounded per FFI call).
        if !unresolved.is_empty() && !hit_rate_limit && !is_picture_rate_limited() {
            let cap = unresolved.len().min(30);
            for (batch_idx, subchunk) in unresolved[..cap].chunks(3).enumerate() {
                if is_picture_rate_limited() {
                    break;
                }
                if batch_idx > 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
                }
                let mut handles = Vec::with_capacity(subchunk.len());
                for (raw_g, jid) in subchunk {
                    if is_picture_negatively_cached(raw_g, raw_g) {
                        continue;
                    }
                    let c = client_arc.clone();
                    let j = jid.clone();
                    let lm = lid_mappings.clone();
                    handles.push(tokio::spawn(async move {
                        let (url_opt, rl) = lookup_single_group_picture(&c, &j, true, &lm).await;
                        let canon = canonicalize_chat_id(&j.to_string(), &lm);
                        (canon, url_opt, rl)
                    }));
                }
                for h in handles {
                    if let Ok((canon, Some(url), _rl)) = h.await {
                        found_results.push((canon, url));
                    }
                }
            }
        }
    }

    if !found_results.is_empty() {
        apply_group_picture_results(&found_results, &lid_mappings, false);
    }

    let json_items: Vec<serde_json::Value> = found_results
        .into_iter()
        .map(|(chat_id, url)| serde_json::json!({ "chatId": chat_id, "url": url }))
        .collect();
    Ok(serde_json::Value::Array(json_items).to_string())
}

/// Looks up the profile picture URL of a contact or group (`"self"` for the
/// signed-in user). Async command; the completion payload is the URL, or
/// `WA_ERR_NOT_FOUND` / `WA_ERR_RATE_LIMITED`. Answers that the bridge
/// already knows complete on the calling thread, before this returns.
#[unsafe(no_mangle)]
pub extern "C" fn wa_get_profile_picture(
    client_ptr: *mut c_void,
    request_id: u64,
    jid_str: *const c_char,
    preview: bool,
) -> c_int {
    ffi_guard("wa_get_profile_picture", WA_ERR_PANIC, || {
        let Some(state) = (unsafe { bridge_state(client_ptr) }) else { return WA_ERR_INVALID_ARGUMENT };
        let Some(raw_input) = (unsafe { owned_str(jid_str) }) else { return WA_ERR_INVALID_ARGUMENT };
        let raw_input = raw_input.trim();
        let clean_input = raw_input.strip_prefix("wa_").unwrap_or(raw_input).trim();
        if clean_input.is_empty() {
            return WA_ERR_INVALID_ARGUMENT;
        }
        let client_opt = state.client.lock_or_recover().clone();
        let completion = match Completion::try_new(request_id) {
            Ok(c) => c,
            Err(status) => return status,
        };
        match prepare_profile_picture_lookup(client_opt, clean_input) {
            PictureLookup::Done(result) => completion.finish(result),
            PictureLookup::Network(lookup) => {
                spawn_request(&state.runtime, completion, profile_picture_task(lookup, preview));
            }
        }
        WA_OK
    })
}

/// What a network lookup for one profile picture needs.
struct PictureNetworkLookup {
    client: Arc<Client>,
    jid: Jid,
    jid_string: String,
    canonical: String,
}

enum PictureLookup {
    /// Answered from memory (cached URL, negative cache, rate limit or bad input).
    Done(TaskResult),
    Network(PictureNetworkLookup),
}

fn prepare_profile_picture_lookup(client_opt: Option<Arc<Client>>, clean_input: &str) -> PictureLookup {
    let jid_string = if clean_input.eq_ignore_ascii_case("self") {
        let Some(ref c) = client_opt else {
            return PictureLookup::Done(Err(WA_ERR_NO_CLIENT));
        };
        if let Some(pn) = c.pn() {
            pn.to_string()
        } else if let Some(lid) = c.lid() {
            lid.to_string()
        } else {
            return PictureLookup::Done(Err(WA_ERR_NOT_FOUND));
        }
    } else {
        clean_input.to_string()
    };

    // 1. Check in-memory CHATS map fast-path (0ms). This runs on the caller's (C#) thread, so it
    // never waits for the CHATS lock: when another thread holds it (a name backfill, a history
    // chunk), the lookup goes to the network instead. Waiting here stalled every avatar lookup for
    // minutes in the 2026-12-10 sign-in retest. LID_MAPPINGS is read in place, after CHATS (the
    // documented lock order), instead of copying every mapping for each lookup.
    let (canonical, cached_url) = {
        let chats_guard = CHATS.try_lock().ok();
        let lid_guard = LID_MAPPINGS.lock_or_recover();
        let no_mappings = HashMap::new();
        let lid_mappings = lid_guard.as_ref().unwrap_or(&no_mappings);
        let canonical = canonicalize_chat_id(&jid_string, lid_mappings);
        let cached_url = chats_guard.as_ref().and_then(|g| g.as_ref()).and_then(|map| {
            map.iter().find_map(|(k, chat)| {
                let matches = chat_ids_match(k, &jid_string, lid_mappings) || chat_ids_match(k, &canonical, lid_mappings);
                chat.pictureUrl.as_ref().filter(|url| matches && !url.is_empty()).cloned()
            })
        });
        (canonical, cached_url)
    };
    if let Some(url) = cached_url {
        return PictureLookup::Done(Ok(url));
    }
    let canonical_jid_str = if canonical.contains('@') {
        canonical.clone()
    } else {
        format!("{}@s.whatsapp.net", canonical)
    };

    // 2. Check rate limit & typed negative cache fast-path (0ms)
    if is_picture_rate_limited() {
        return PictureLookup::Done(Err(WA_ERR_RATE_LIMITED));
    }
    if is_picture_negatively_cached(&jid_string, &canonical) {
        return PictureLookup::Done(Err(WA_ERR_NOT_FOUND));
    }

    let jid: Jid = match canonical_jid_str.parse() {
        Ok(j) => j,
        Err(_) => return PictureLookup::Done(Err(WA_ERR_INVALID_ARGUMENT)),
    };

    let Some(client) = client_opt else {
        return PictureLookup::Done(Err(WA_ERR_NO_CLIENT));
    };
    if !client.is_connected() {
        return PictureLookup::Done(Err(WA_ERR_NOT_CONNECTED));
    }

    PictureLookup::Network(PictureNetworkLookup { client, jid, jid_string, canonical })
}

async fn profile_picture_task(lookup: PictureNetworkLookup, preview: bool) -> TaskResult {
    let PictureNetworkLookup { client, jid, jid_string, canonical } = lookup;
    let timeout_dur = std::time::Duration::from_secs(6);
    let (pic_res, perm_fail, rate_limited): (Option<String>, bool, bool) = async {
        use whatsapp_rust::wacore::iq::contacts::ProfilePictureLookup;
        if jid.is_group() {
            let mut perm = false;
            let mut rl = false;
            let mut found: Option<String> = None;

            match tokio::time::timeout(timeout_dur, client.groups().lookup_profile_picture(&jid, preview, None)).await {
                Ok(Ok(ProfilePictureLookup::Found(pic))) => {
                    found = Some(pic.url);
                }
                Ok(Ok(ProfilePictureLookup::NotFound | ProfilePictureLookup::NotAuthorized)) => {
                    perm = true;
                }
                Ok(Ok(ProfilePictureLookup::RateOverlimit)) => {
                    rl = true;
                }
                Ok(Ok(ProfilePictureLookup::Unchanged)) => {}
                Ok(Ok(_)) => {}
                Ok(Err(_)) | Err(_) => {}
            }

            // Only query w:g2 batch / community lookups if direct w:profile:picture didn't find a photo.
            // Do not skip community fallback when `perm` is true, in case a community subgroup uses `parent_group_jid`.
            if found.is_none() && !perm && !rl {
                let pic_type = if preview {
                    whatsapp_rust::wacore::iq::groups::PictureType::Preview
                } else {
                    whatsapp_rust::wacore::iq::groups::PictureType::Image
                };
                if let Ok(Ok(pics)) = tokio::time::timeout(
                    timeout_dur,
                    client.groups().get_profile_pictures(vec![jid.clone()], pic_type),
                )
                .await
                {
                    if let Some(first) = pics.into_iter().next() {
                        match first.outcome() {
                            whatsapp_rust::wacore::iq::groups::GroupProfilePictureOutcome::Found { url, .. } => {
                                found = Some(url);
                                perm = false;
                            }
                            whatsapp_rust::wacore::iq::groups::GroupProfilePictureOutcome::Error { code: 429 } => {
                                rl = true;
                            }
                            _ => {}
                        }
                    }
                }
            }

            if found.is_none() && !rl {
                if let Ok(Ok(lookup)) = tokio::time::timeout(
                    timeout_dur,
                    client.groups().lookup_community_profile_picture(&jid, preview, None),
                )
                .await
                {
                    match lookup {
                        ProfilePictureLookup::Found(pic) => {
                            found = Some(pic.url);
                            perm = false;
                        }
                        ProfilePictureLookup::NotFound | ProfilePictureLookup::NotAuthorized => perm = true,
                        ProfilePictureLookup::RateOverlimit => rl = true,
                        ProfilePictureLookup::Unchanged => {}
                        _ => {}
                    }
                }
            }

            (found, perm, rl)
        } else {
            let mut perm = false;
            let mut rl = false;
            let mut found: Option<String> = None;

            match tokio::time::timeout(
                timeout_dur,
                client.contacts().lookup_profile_picture(&jid, preview, None),
            )
            .await
            {
                Ok(Ok(ProfilePictureLookup::Found(pic))) => found = Some(pic.url),
                Ok(Ok(ProfilePictureLookup::NotFound | ProfilePictureLookup::NotAuthorized)) => perm = true,
                Ok(Ok(ProfilePictureLookup::RateOverlimit)) => rl = true,
                Ok(Ok(ProfilePictureLookup::Unchanged)) => {}
                Ok(Ok(_)) => {}
                Ok(Err(_)) | Err(_) => {}
            }

            if found.is_none() && !perm && !rl {
                let user_digits = bare_user_part(&canonical);
                if let Some(lid) = find_lids_for_pn_global(user_digits).into_iter().next() {
                    if let Ok(lid_jid) = format!("{}@lid", lid).parse::<Jid>() {
                        match tokio::time::timeout(
                            timeout_dur,
                            client.contacts().lookup_profile_picture(&lid_jid, preview, None),
                        )
                        .await
                        {
                            Ok(Ok(ProfilePictureLookup::Found(pic))) => found = Some(pic.url),
                            Ok(Ok(ProfilePictureLookup::NotFound | ProfilePictureLookup::NotAuthorized)) => perm = true,
                            Ok(Ok(ProfilePictureLookup::RateOverlimit)) => rl = true,
                            _ => {}
                        }
                    }
                }
            }

            (found, perm, rl)
        }
    }
    .await;

    if rate_limited {
        set_picture_rate_limited(60);
        return Err(WA_ERR_RATE_LIMITED);
    }

    if let Some(url) = pic_res {
        let url = &url;
        clear_picture_negative(&jid_string, &canonical);
        let mut changed = false;
        if let Ok(mut chats_guard) = CHATS.lock() {
            // CHATS, then LID_MAPPINGS: the documented lock order.
            let lid_guard = LID_MAPPINGS.lock_or_recover();
            let no_mappings = HashMap::new();
            let lid_mappings = lid_guard.as_ref().unwrap_or(&no_mappings);
            if let Some(chats_map) = chats_guard.as_mut() {
                for (cid, c) in chats_map.iter_mut() {
                    if chat_ids_match(cid, &jid_string, lid_mappings)
                        || chat_ids_match(cid, &canonical, lid_mappings)
                    {
                        c.pictureUrl = Some(url.clone());
                        changed = true;
                    }
                }
            }
        }
        if changed {
            save_global_cache_to_disk_throttled(false);
        }
        return Ok(url.clone());
    }

    record_picture_negative(&jid_string, &canonical, perm_fail);
    Err(WA_ERR_NOT_FOUND)
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_chat_ids_match(id1: *const c_char, id2: *const c_char) -> c_int {
    ffi_guard("wa_chat_ids_match", 0, || {
    if id1.is_null() || id2.is_null() { return 0; }
    let s1 = unsafe { CStr::from_ptr(id1) }.to_string_lossy();
    let s2 = unsafe { CStr::from_ptr(id2) }.to_string_lossy();
    let lg = LID_MAPPINGS.lock_or_recover();
    let empty = HashMap::new();
    if chat_ids_match(&s1, &s2, lg.as_ref().unwrap_or(&empty)) { 1 } else { 0 }
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_canonicalize_chat_id(chat_id: *const c_char) -> *mut c_char {
    ffi_guard("wa_canonicalize_chat_id", std::ptr::null_mut(), || {
    if chat_id.is_null() { return std::ptr::null_mut(); }
    let s = unsafe { CStr::from_ptr(chat_id) }.to_string_lossy();
    let lg = LID_MAPPINGS.lock_or_recover();
    let empty = HashMap::new();
    let canon = canonicalize_chat_id(&s, lg.as_ref().unwrap_or(&empty));
    match CString::new(canon) {
        Ok(cs) => cs.into_raw(),
        Err(_) => std::ptr::null_mut(),
    }
    })
}

/// Longest wait for each step of `wa_prepare_quit`. A normal quit takes a fraction of a second;
/// these only bound a dead connection or a stuck step.
const QUIT_DISCONNECT_LIMIT: std::time::Duration = std::time::Duration::from_secs(2);
const QUIT_RUNNER_LIMIT: std::time::Duration = std::time::Duration::from_secs(1);
const QUIT_HANDLERS_LIMIT: std::time::Duration = std::time::Duration::from_secs(1);
const QUIT_SAVE_LIMIT: std::time::Duration = std::time::Duration::from_secs(2);
const QUIT_EVENTS_LIMIT: std::time::Duration = std::time::Duration::from_secs(1);

/// Gets the client ready for the app to exit (plan-09 A2, 2026-12-18). Async command with an
/// empty payload: it disconnects from WhatsApp, lets the message handlers still running finish,
/// writes `cache.json` and delivers the last events, so nothing the bridge received is lost with
/// the process. `WA_ERR_TIMEOUT` means a step ran out of time; the others were still done.
/// The client can't connect again afterwards: the app calls `wa_destroy_client` next and exits.
/// Not for sign-out, which deletes the cache this writes.
#[unsafe(no_mangle)]
pub extern "C" fn wa_prepare_quit(client_ptr: *mut c_void, request_id: u64) -> c_int {
    ffi_guard("wa_prepare_quit", WA_ERR_PANIC, || {
        let Some(state) = (unsafe { bridge_state(client_ptr) }) else { return WA_ERR_INVALID_ARGUMENT };
        let completion = match Completion::try_new(request_id) {
            Ok(c) => c,
            Err(status) => return status,
        };
        // Sends stopped here keep their clock and go out on the next start (ADR-P11).
        uploads::stop_all();
        downloads::stop_all();
        let client = state.client.lock_or_recover().clone();
        let runner = state.runner.lock_or_recover().take();
        spawn_request(&state.runtime, completion, prepare_quit(client, runner));
        WA_OK
    })
}

async fn prepare_quit(client: Option<Arc<Client>>, runner: Option<JoinHandle<()>>) -> TaskResult {
    let started = std::time::Instant::now();

    let mut disconnected = true;
    let has_client = client.is_some();
    if let Some(client) = client {
        disconnected = tokio::time::timeout(QUIT_DISCONNECT_LIMIT, client.disconnect()).await.is_ok();
    }
    // The runner ends by itself once its client has disconnected. With no client it is still
    // starting one, which must not connect now.
    if let Some(mut runner) = runner {
        if !has_client || tokio::time::timeout(QUIT_RUNNER_LIMIT, &mut runner).await.is_err() {
            runner.abort();
        }
    }
    let handled = wait_for_handlers(QUIT_HANDLERS_LIMIT).await;
    let saved = tokio::task::spawn_blocking(|| save_cache_before_exit(QUIT_SAVE_LIMIT)).await.unwrap_or(false);
    let delivered =
        tokio::task::spawn_blocking(|| events::wait_until_delivered(QUIT_EVENTS_LIMIT)).await.unwrap_or(false);

    #[cfg(feature = "fixture-recorder")]
    let _ = tokio::task::spawn_blocking(|| fixtures::finish(std::time::Duration::from_secs(3))).await;

    let complete = disconnected && handled && saved && delivered;
    bridge_log(
        if complete { BRIDGE_LOG_INFO } else { BRIDGE_LOG_WARNING },
        &format!(
            "Ready to quit after {} ms (disconnected: {disconnected}, messages handled: {handled}, cache saved: {saved}, events delivered: {delivered}).",
            started.elapsed().as_millis()
        ),
    );
    if complete { Ok(String::new()) } else { Err(WA_ERR_TIMEOUT) }
}

/// Waits until no message or history handler has been running for two looks in a row.
async fn wait_for_handlers(limit: std::time::Duration) -> bool {
    let deadline = tokio::time::Instant::now() + limit;
    let mut quiet_looks = 0;
    loop {
        let running = ACTIVE_HISTORY_HANDLERS.load(std::sync::atomic::Ordering::SeqCst)
            + ACTIVE_MESSAGE_HANDLERS.load(std::sync::atomic::Ordering::SeqCst);
        quiet_looks = if running == 0 { quiet_looks + 1 } else { 0 };
        if quiet_looks >= 2 {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// Starts tearing down a client and returns at once (ARCH-FFI-11). The
/// disconnect and the runtime shutdown run on a background thread
/// (`wa-teardown`); commands still in flight complete with
/// `WA_ERR_CANCELLED`. Call it once per pointer, after the last call that uses
/// it (C# does this from `WhatsAppClientHandle.ReleaseHandle`).
#[unsafe(no_mangle)]
pub extern "C" fn wa_destroy_client(client_ptr: *mut c_void) {
    ffi_guard("wa_destroy_client", (), || {
        if client_ptr.is_null() {
            return;
        }
        // Plan-09 A2: this run's totals, once more before the client goes.
        counters::log_if_due(true, "closing");
        CONNECTION_EPOCH.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        NEEDS_SAVE_DISK.store(false, std::sync::atomic::Ordering::SeqCst);
        *BRIDGE_RUNTIME.lock_or_recover() = None;
        // Uploads in flight stop at their next read, so their blocking threads don't keep the
        // runtime's shutdown waiting (plan-02 stage 2b).
        uploads::stop_all();
        downloads::stop_all();

        // SAFETY: `client_ptr` came from `wa_create_client` (Box::into_raw) and
        // C# passes it here exactly once, after every other call has returned.
        let state = unsafe { Box::from_raw(client_ptr as *mut WhatsAppBridgeState) };
        let spawned = std::thread::Builder::new()
            .name("wa-teardown".to_string())
            .spawn(move || teardown_client(*state));
        if spawned.is_err() {
            // The closure, and with it the state, was dropped on this thread.
            bridge_log(BRIDGE_LOG_ERROR, "wa_destroy_client: could not start the teardown thread");
        }
    })
}

/// Disconnects the client and shuts its runtime down. Runs on the
/// `wa-teardown` thread, which is not a runtime thread, so `block_on` and
/// dropping the runtime are allowed here.
fn teardown_client(state: WhatsAppBridgeState) {
    install_panic_hook();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        for _ in 0..20 {
            if !IS_SAVING_DISK.load(std::sync::atomic::Ordering::SeqCst) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }

        let client_opt = state.client.lock_or_recover().take();
        let runner_opt = state.runner.lock_or_recover().take();

        state.runtime.block_on(async {
            if let Some(c) = client_opt {
                c.signal_shutdown_sync();
                let _ = tokio::time::timeout(std::time::Duration::from_millis(1200), c.disconnect()).await;
                drop(c);
            }
            if let Some(h) = runner_opt {
                h.abort();
                let _ = tokio::time::timeout(std::time::Duration::from_millis(1500), h).await;
            }
        });

        // A runtime task can hold a clone of the runtime for a moment (for
        // example `schedule_chats_updated`). Wait for it, so the runtime is
        // shut down here and never dropped on one of its own worker threads.
        let mut rt_arc = state.runtime;
        for _ in 0..40 {
            match Arc::try_unwrap(rt_arc) {
                Ok(rt) => {
                    rt.shutdown_timeout(std::time::Duration::from_millis(1200));
                    return;
                }
                Err(shared) => {
                    rt_arc = shared;
                    std::thread::sleep(std::time::Duration::from_millis(50));
                }
            }
        }
        bridge_log(
            BRIDGE_LOG_WARNING,
            "wa_destroy_client: the runtime was still shared after 2 s; its last owner will drop it",
        );
    }));
    if result.is_err() {
        bridge_log(BRIDGE_LOG_ERROR, "wa_destroy_client: panic during teardown");
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn wa_free_string(s: *mut c_char) {
    ffi_guard("wa_free_string", (), || {
    if s.is_null() {
        return;
    }
    unsafe {
        let _ = CString::from_raw(s);
    }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_chat(id: &str, title: &str, ts: i64) -> NativeChat {
        NativeChat {
            id: id.to_string(),
            platformId: "WhatsApp".to_string(),
            title: title.to_string(),
            isGroup: false,
            unreadCount: 0,
            lastMessageTimestamp: ts,
            lastMessage: None,
            pictureUrl: None,
        }
    }

    #[test]
    fn chat_list_events_carry_only_what_changed() {
        let _events = events::tests::start_collecting();
        let previous_chats = CHATS.lock_or_recover().take();
        {
            let mut chats = CHATS.lock_or_recover();
            let map = chats.get_or_insert_with(HashMap::new);
            map.insert("1@s.whatsapp.net".into(), test_chat("1@s.whatsapp.net", "Ana", 100));
            map.insert("2@s.whatsapp.net".into(), test_chat("2@s.whatsapp.net", "Ben", 200));
        }
        reset_chat_delta();

        // First event after a reset: the full list.
        invoke_chats_updated_cb();
        // Nothing changed: no event at all.
        invoke_chats_updated_cb();
        // One chat changes and one leaves the list.
        {
            let mut chats = CHATS.lock_or_recover();
            let map = chats.get_or_insert_with(HashMap::new);
            map.get_mut("1@s.whatsapp.net").expect("chat 1").unreadCount = 3;
            map.remove("2@s.whatsapp.net");
        }
        invoke_chats_updated_cb();

        let got = events::tests::collected_events(2);
        let chat_events: Vec<_> = got.iter().filter(|e| e["type"] == "chatsChanged").collect();
        assert_eq!(chat_events.len(), 2, "no event when nothing changed");
        assert_eq!(chat_events[0]["full"], true);
        assert_eq!(chat_events[0]["chats"].as_array().expect("chats").len(), 2);
        assert_eq!(chat_events[1]["full"], false);
        let changed = chat_events[1]["chats"].as_array().expect("chats");
        assert_eq!(changed.len(), 1);
        assert_eq!(changed[0]["id"], "1@s.whatsapp.net");
        assert_eq!(changed[0]["unreadCount"], 3);
        assert_eq!(chat_events[1]["removed"][0], "2@s.whatsapp.net");

        *CHATS.lock_or_recover() = previous_chats;
        reset_chat_delta();
        events::register(None, std::ptr::null_mut());
    }

    #[test]
    fn a_long_chat_list_is_split_into_parts() {
        let _events = events::tests::start_collecting();
        let previous_chats = CHATS.lock_or_recover().take();
        {
            let mut chats = CHATS.lock_or_recover();
            let map = chats.get_or_insert_with(HashMap::new);
            for i in 0..(CHATS_PER_EVENT + 50) {
                let id = format!("{i}@s.whatsapp.net");
                map.insert(id.clone(), test_chat(&id, "Chat", i as i64 + 1));
            }
        }
        reset_chat_delta();
        invoke_chats_updated_cb();

        let got = events::tests::collected_events(2);
        let parts: Vec<_> = got.iter().filter(|e| e["type"] == "chatsChanged").collect();
        assert_eq!(parts.len(), 2);
        assert!(parts.iter().all(|p| p["full"] == true));
        assert_eq!(parts[0]["more"], true);
        assert_eq!(parts[1]["more"], false);
        let total: usize = parts.iter().map(|p| p["chats"].as_array().expect("chats").len()).sum();
        assert_eq!(total, CHATS_PER_EVENT + 50);

        *CHATS.lock_or_recover() = previous_chats;
        reset_chat_delta();
        events::register(None, std::ptr::null_mut());
    }

    // Plan-02 stage 2c: a sent message is Sent only once the server acks it, with WhatsApp's time.

    const SEND_TEST_CHAT: &str = "15550002222@s.whatsapp.net";
    const SEND_TEST_ID: &str = "3EB0A1B2C3D4E5F6A7B8C9";

    fn test_outgoing(id: &str, status: i32, ts: i64) -> NativeMessage {
        NativeMessage {
            id: id.to_string(),
            chatId: SEND_TEST_CHAT.to_string(),
            senderId: "me".to_string(),
            senderName: "You".to_string(),
            isOutgoing: true,
            text: "test".to_string(),
            mediaType: "text".to_string(),
            quotedText: None,
            quotedSender: None,
            quotedParticipant: None,
            reactions: Vec::new(),
            reactionDetails: None,
            timestamp: ts,
            status,
            mediaUrl: None,
            fileName: None,
            fileSize: None,
            mimeType: None,
            thumbnailBase64: None,
            caption: None,
            durationSeconds: None,
            isEdited: false,
            isRevoked: false,
            isHd: false,
        }
    }

    /// The bridge state a send test runs against: only `stored` (if any), in SEND_TEST_CHAT,
    /// whose chat preview it is. Holds the event test lock, since the event stream and these
    /// maps are process-wide, and puts the previous state back when dropped.
    struct SendTestState {
        _events: std::sync::MutexGuard<'static, ()>,
        chats: Option<HashMap<String, NativeChat>>,
        messages: Option<HashMap<String, Vec<NativeMessage>>>,
        receipts: Option<HashMap<String, i32>>,
    }

    impl SendTestState {
        fn new(stored: Option<NativeMessage>) -> Self {
            let events = events::tests::start_collecting();
            let chats = CHATS.lock_or_recover().take();
            let messages = MESSAGES.lock_or_recover().take();
            let receipts = PENDING_RECEIPTS.lock_or_recover().take();
            PENDING_SENDS.lock_or_recover().clear();
            deleted_for_me::clear();
            if let Some(message) = stored {
                let mut chat = test_chat(SEND_TEST_CHAT, "Ana", message.timestamp);
                chat.lastMessage = Some(message.clone());
                CHATS.lock_or_recover().get_or_insert_with(HashMap::new).insert(SEND_TEST_CHAT.into(), chat);
                MESSAGES.lock_or_recover().get_or_insert_with(HashMap::new).insert(SEND_TEST_CHAT.into(), vec![message]);
            }
            reset_chat_delta();
            Self { _events: events, chats, messages, receipts }
        }

        fn stored(&self) -> Vec<NativeMessage> {
            MESSAGES.lock_or_recover().as_ref().and_then(|m| m.get(SEND_TEST_CHAT)).cloned().unwrap_or_default()
        }

        /// (status, time) of the stored copy.
        fn stored_state(&self) -> (i32, i64) {
            let stored = self.stored();
            assert_eq!(stored.len(), 1, "one stored copy");
            (stored[0].status, stored[0].timestamp)
        }

        fn set_stored_status(&self, status: i32) {
            let mut guard = MESSAGES.lock_or_recover();
            let list = guard.as_mut().and_then(|m| m.get_mut(SEND_TEST_CHAT)).expect("stored");
            list[0].status = status;
        }

        /// (preview status, preview time, chat time) of the test chat.
        fn preview(&self) -> (i32, i64, i64) {
            let guard = CHATS.lock_or_recover();
            let chat = guard.as_ref().and_then(|c| c.get(SEND_TEST_CHAT)).expect("chat");
            let preview = chat.lastMessage.as_ref().expect("preview");
            (preview.status, preview.timestamp, chat.lastMessageTimestamp)
        }
    }

    impl Drop for SendTestState {
        fn drop(&mut self) {
            *CHATS.lock_or_recover() = self.chats.take();
            *MESSAGES.lock_or_recover() = self.messages.take();
            *PENDING_RECEIPTS.lock_or_recover() = self.receipts.take();
            PENDING_SENDS.lock_or_recover().clear();
            deleted_for_me::clear();
            reset_chat_delta();
            events::register(None, std::ptr::null_mut());
        }
    }

    /// Tracks SEND_TEST_ID as written on the current socket; returns its attempt.
    fn track_written_send() -> u32 {
        let attempt = track_send();
        assert!(PENDING_SENDS.lock_or_recover().mark_written(SEND_TEST_ID, attempt));
        attempt
    }

    /// Tracks SEND_TEST_ID as being written; returns its attempt.
    fn track_send() -> u32 {
        let to: Jid = SEND_TEST_CHAT.parse().expect("test jid");
        let claim = PENDING_SENDS.lock_or_recover().claim(
            SEND_TEST_ID,
            SEND_TEST_CHAT,
            &to,
            Arc::new(wa::Message::default()),
            false,
            current_socket_generation(),
        );
        match claim {
            Claim::Write { attempt } => attempt,
            Claim::InFlight => panic!("already in flight"),
        }
    }

    /// The `message` events pushed so far, as (status, time) pairs. Waits for a marker event
    /// pushed now, so every earlier event has arrived (events keep their order).
    fn message_events_so_far() -> Vec<(i64, i64)> {
        events::push(BridgeEvent::ChatRead { chat_id: "end-of-test-events" });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let got = events::tests::collected_events(0);
            if got.iter().any(|e| e["chatId"] == "end-of-test-events") {
                return got
                    .iter()
                    .filter(|e| e["type"] == "message")
                    .map(|e| {
                        assert_eq!(e["message"]["id"], SEND_TEST_ID);
                        (e["message"]["status"].as_i64().expect("status"), e["message"]["timestamp"].as_i64().expect("time"))
                    })
                    .collect();
            }
            assert!(std::time::Instant::now() < deadline, "the events did not arrive");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    #[test]
    fn an_ack_makes_a_send_sent_with_whatsapps_time() {
        let state = SendTestState::new(Some(test_outgoing(SEND_TEST_ID, 0, 1_000)));
        track_written_send();

        handle_message_ack(SEND_TEST_ID, Some(1_234), None);

        assert_eq!(state.stored_state(), (1, 1_234));
        assert_eq!(state.preview(), (1, 1_234, 1_234));
        assert_eq!(message_events_so_far(), vec![(1, 1_234)]);
        assert!(PENDING_SENDS.lock_or_recover().take(SEND_TEST_ID).is_none(), "the ack ends the tracking");
    }

    #[test]
    fn an_ack_that_beats_the_end_of_the_write_still_confirms_it() {
        let state = SendTestState::new(Some(test_outgoing(SEND_TEST_ID, 0, 1_000)));
        let attempt = track_send();

        handle_message_ack(SEND_TEST_ID, Some(1_234), None);

        assert!(!PENDING_SENDS.lock_or_recover().mark_written(SEND_TEST_ID, attempt), "no ack timer once acked");
        assert_eq!(state.stored_state(), (1, 1_234));
    }

    #[test]
    fn an_ack_after_a_delivery_receipt_keeps_delivered_and_takes_whatsapps_time() {
        let state = SendTestState::new(Some(test_outgoing(SEND_TEST_ID, 2, 1_000)));
        track_written_send();

        handle_message_ack(SEND_TEST_ID, Some(1_234), None);

        assert_eq!(state.stored_state(), (2, 1_234));
        assert_eq!(state.preview(), (2, 1_234, 1_234));
        assert_eq!(message_events_so_far(), vec![(2, 1_234)]);
    }

    #[test]
    fn a_rejected_send_fails_and_keeps_the_pc_time() {
        let state = SendTestState::new(Some(test_outgoing(SEND_TEST_ID, 0, 1_000)));
        track_written_send();

        handle_message_ack(SEND_TEST_ID, Some(1_234), Some("479"));
        assert_eq!(state.stored_state(), (4, 1_000));
        assert_eq!(state.preview().0, 4);

        // A rejection is final: nothing tracks the ID any more, so a later ack changes nothing.
        handle_message_ack(SEND_TEST_ID, Some(1_300), None);
        assert_eq!(state.stored_state(), (4, 1_000));
        assert_eq!(message_events_so_far(), vec![(4, 1_000)]);
    }

    #[test]
    fn a_send_with_no_ack_keeps_showing_as_sending_until_the_ack_comes() {
        let state = SendTestState::new(Some(test_outgoing(SEND_TEST_ID, 0, 1_000)));
        let attempt = track_written_send();

        // Ashish, 2026-12-11: the timer only logs; the message keeps the clock.
        let action = PENDING_SENDS.lock_or_recover().on_ack_timeout(SEND_TEST_ID, attempt, current_socket_generation(), true);
        assert_eq!(action, TimeoutAction::StillWaiting);
        assert_eq!(state.stored_state(), (0, 1_000));
        assert_eq!(state.preview().0, 0);

        handle_message_ack(SEND_TEST_ID, Some(1_234), None);
        assert_eq!(state.stored_state(), (1, 1_234));
        assert_eq!(state.preview(), (1, 1_234, 1_234));
        assert_eq!(message_events_so_far(), vec![(1, 1_234)]);
    }

    #[test]
    fn acks_for_sends_the_bridge_is_not_tracking_change_nothing() {
        let state = SendTestState::new(Some(test_outgoing(SEND_TEST_ID, 0, 1_000)));

        handle_message_ack(SEND_TEST_ID, Some(1_234), None);

        assert_eq!(state.stored_state(), (0, 1_000));
        assert_eq!(message_events_so_far(), Vec::<(i64, i64)>::new());
    }

    #[test]
    fn a_media_message_whose_write_failed_is_reported_as_worth_another_try() {
        // ADR-P11: after the upload, a failed write keeps the clock. The app retries on
        // TIMEOUT and NETWORK; REMOTE would show "Not sent".
        assert_eq!(media_write_status(WA_ERR_TIMEOUT), WA_ERR_TIMEOUT);
        for status in [WA_ERR_REMOTE, WA_ERR_NOT_CONNECTED, WA_ERR_NO_CLIENT, WA_ERR_IO] {
            assert_eq!(media_write_status(status), WA_ERR_NETWORK);
        }
    }

    #[test]
    fn a_message_whose_write_failed_keeps_showing_as_sending() {
        let state = SendTestState::new(Some(test_outgoing(SEND_TEST_ID, 0, 1_000)));
        let attempt = track_send();

        record_write_failure(SEND_TEST_ID, attempt);

        // The 2c retests showed "Not sent" here and then sent it anyway (2026-12-11). Since
        // stage 2b a media message keeps the clock too (ADR-P11).
        assert_eq!(state.stored_state(), (0, 1_000));
        assert_eq!(state.preview().0, 0);
        assert_eq!(message_events_so_far(), Vec::<(i64, i64)>::new(), "C# learns it from the command's result");
        // The outbox's next request writes it again, a media message from what was stored.
        assert!(matches!(
            PENDING_SENDS.lock_or_recover().claim_stored(SEND_TEST_ID, current_socket_generation()),
            StoredClaim::Write(_)
        ));
    }

    #[test]
    fn cancel_upload_answers_by_what_the_upload_is_doing() {
        let id = "3EB0CANCEL0000000001";
        let id_c = CString::new(id).unwrap();
        assert_eq!(wa_cancel_upload(id_c.as_ptr()), WA_ERR_NOT_FOUND, "nothing uploading");
        let guard = uploads::begin(id).expect("registered");
        assert_eq!(wa_cancel_upload(id_c.as_ptr()), WA_OK);
        assert!(guard.control().stopped().is_some());
        drop(guard);

        let guard = uploads::begin(id).expect("registered again");
        assert!(guard.control().mark_uploaded());
        assert_eq!(wa_cancel_upload(id_c.as_ptr()), WA_ERR_BUSY, "the server has the file");
        assert!(guard.control().stopped().is_none());
        drop(guard);

        let bad = CString::new("not an id").unwrap();
        assert_eq!(wa_cancel_upload(bad.as_ptr()), WA_ERR_INVALID_ARGUMENT);
        assert_eq!(wa_cancel_upload(std::ptr::null()), WA_ERR_INVALID_ARGUMENT);
    }

    #[test]
    fn storing_a_send_takes_an_early_receipt_and_a_retry_resets_a_failed_copy() {
        let state = SendTestState::new(None);
        PENDING_RECEIPTS.lock_or_recover().get_or_insert_with(HashMap::new).insert(SEND_TEST_ID.into(), 2);

        store_pending_outgoing(SEND_TEST_CHAT, test_outgoing(SEND_TEST_ID, 0, 1_000), &HashMap::new());
        assert_eq!(state.stored_state(), (2, 1_000), "a receipt that came first is applied");
        assert_eq!(state.preview(), (2, 1_000, 1_000));

        // Retry after a failure: back to Sending, still one stored copy, the PC time kept.
        state.set_stored_status(4);
        store_pending_outgoing(SEND_TEST_CHAT, test_outgoing(SEND_TEST_ID, 0, 1_100), &HashMap::new());
        assert_eq!(state.stored_state(), (0, 1_000));
        // Nothing is sent to C# while the message is only being stored.
        assert_eq!(message_events_so_far(), Vec::<(i64, i64)>::new());
    }

    #[test]
    fn a_send_request_for_a_confirmed_message_repeats_its_update_instead_of_writing_it() {
        let state = SendTestState::new(Some(test_outgoing(SEND_TEST_ID, 1, 1_234)));
        assert!(resend_confirmation_if_acked(SEND_TEST_CHAT, SEND_TEST_ID));
        assert_eq!(message_events_so_far(), vec![(1, 1_234)]);

        for unconfirmed in [0, 4] {
            state.set_stored_status(unconfirmed);
            assert!(!resend_confirmation_if_acked(SEND_TEST_CHAT, SEND_TEST_ID), "status {unconfirmed} is written");
        }
    }

    #[test]
    fn send_exports_accept_only_a_well_formed_message_id() {
        // SAFETY: every pointer below is null or a NUL-terminated buffer that outlives the call.
        unsafe {
            assert_eq!(optional_message_id(std::ptr::null()), Ok(None));
            let good = CString::new(SEND_TEST_ID).unwrap();
            assert_eq!(optional_message_id(good.as_ptr()), Ok(Some(SEND_TEST_ID.to_string())));
            for bad in ["", "pending_1234567890abcdef", "3EB0 A1B2", "3EB0\u{00e9}A1B2C3D4"] {
                let bad = CString::new(bad).unwrap();
                assert_eq!(optional_message_id(bad.as_ptr()), Err(WA_ERR_INVALID_ARGUMENT));
            }
        }
    }

    #[test]
    fn new_message_ids_look_like_whatsapp_web_ids() {
        let first = wa_new_message_id();
        let second = wa_new_message_id();
        assert!(!first.is_null() && !second.is_null());
        // SAFETY: both came from wa_new_message_id and are freed once, below.
        let (a, b) = unsafe {
            (
                std::ffi::CStr::from_ptr(first).to_str().unwrap().to_owned(),
                std::ffi::CStr::from_ptr(second).to_str().unwrap().to_owned(),
            )
        };
        wa_free_string(first);
        wa_free_string(second);
        assert!(a.starts_with("3EB0") && a.len() == 22, "unexpected ID format");
        assert!(pending_sends::is_valid_outgoing_message_id(&a));
        assert_ne!(a, b);
    }

    #[test]
    fn staged_upload_encrypts_to_disk_and_cleans_up() {
        use std::io::Read;
        use whatsapp_rust::wacore::upload::UploadSource;

        let _serial = CACHE_TEST_LOCK.lock_or_recover();
        let dir = std::env::temp_dir().join(format!("wa-bridge-staging-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("session.db");
        *CACHE_PATH.lock_or_recover() = Some(format!("{}.cache.json", db.display()));

        // 1 MiB + 5 bytes: not block-aligned, and bigger than every staging buffer.
        let plaintext: Vec<u8> = (0..(1024 * 1024 + 5)).map(|i| (i % 251) as u8).collect();
        let source = dir.join("video.mp4");
        std::fs::write(&source, &plaintext).unwrap();

        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let control = Arc::clone(uploads::begin("3EB0STAGINGTEST00001").expect("registered").control());
        let (guard, info, ciphertext_len) = rt
            .block_on(stage_encrypted_upload(source.display().to_string(), MediaType::Video, Arc::clone(&control)))
            .unwrap();

        assert_eq!(info.file_length, plaintext.len() as u64);
        assert_eq!(
            ciphertext_len,
            whatsapp_rust::wacore::upload::encrypted_len(plaintext.len()) as u64
        );
        assert!(info.streaming_sidecar.is_some(), "video gets a streaming sidecar");
        assert!(guard.path.starts_with(dir.join("session.db.upload")));

        // The upload source reads the staged ciphertext from any offset, and counts a body read
        // to the end.
        let staged_bytes = std::fs::read(&guard.path).unwrap();
        let src = StagedUploadSource::new(guard.path.clone(), ciphertext_len, Arc::clone(&control));
        let mut tail = Vec::new();
        src.reader_from(1000).unwrap().read_to_end(&mut tail).unwrap();
        assert_eq!(tail, staged_bytes[1000..]);
        assert_eq!(src.full_bodies.load(std::sync::atomic::Ordering::Relaxed), 1);

        // The body is sent at most MAX_UPLOAD_ATTEMPTS times; the next attempt fails at once.
        for _ in 1..MAX_UPLOAD_ATTEMPTS {
            src.reader_from(0).unwrap();
        }
        assert!(!src.cap_hit_after_whole_body());
        assert!(src.reader_from(0).is_err(), "attempts past the cap fail without reading");
        assert!(src.cap_hit_after_whole_body(), "the cap after a whole body means the server refused it");
        assert_ne!(&staged_bytes[..64], &plaintext[..64], "staged bytes are ciphertext");

        // A stopped upload's source refuses new attempts, and its open readers fail.
        let stopped_src = StagedUploadSource::new(guard.path.clone(), ciphertext_len, Arc::clone(&control));
        let mut open_reader = stopped_src.reader_from(0).unwrap();
        control.request_stop(uploads::Stop::Cancelled);
        assert!(stopped_src.reader_from(0).is_err());
        assert!(open_reader.read(&mut [0u8; 16]).is_err());
        drop(open_reader);
        drop(stopped_src);

        let staged_path = guard.path.clone();
        drop(src);
        drop(guard);
        assert!(!staged_path.exists(), "dropping the guard deletes the staging file");

        *CACHE_PATH.lock_or_recover() = None;
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Manual memory check: stages a large file (`WA_STAGING_PROBE_MB`, default 400) so the
    /// process's working set can be watched from outside. Run with `--ignored`.
    #[test]
    #[ignore]
    fn staging_memory_probe() {
        use std::io::Write;
        let mb: usize = std::env::var("WA_STAGING_PROBE_MB").ok().and_then(|v| v.parse().ok()).unwrap_or(400);
        let _serial = CACHE_TEST_LOCK.lock_or_recover();
        let dir = std::env::temp_dir().join(format!("wa-bridge-staging-probe-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        *CACHE_PATH.lock_or_recover() = Some(format!("{}.cache.json", dir.join("session.db").display()));
        let source = dir.join("big.mp4");
        {
            let mut f = std::io::BufWriter::new(std::fs::File::create(&source).unwrap());
            let chunk = vec![0x5Au8; 1024 * 1024];
            for _ in 0..mb {
                f.write_all(&chunk).unwrap();
            }
        }
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let upload = uploads::begin("3EB0STAGINGPROBE0001").expect("registered");
        let (guard, info, _) = rt
            .block_on(stage_encrypted_upload(source.display().to_string(), MediaType::Video, Arc::clone(upload.control())))
            .unwrap();
        assert_eq!(info.file_length, (mb * 1024 * 1024) as u64);
        drop(guard);
        *CACHE_PATH.lock_or_recover() = None;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn media_size_over_a_fallback_is_tried_again_not_refused() {
        const MIB: u64 = 1024 * 1024;
        assert_eq!(check_media_size(10 * MIB, 64 * MIB, false), Ok(()));
        assert_eq!(check_media_size(64 * MIB, 64 * MIB, true), Ok(()), "at the limit is fine");
        assert_eq!(check_media_size(200 * MIB, 180 * MIB, true), Err(WA_ERR_TOO_LARGE));
        // Retest 3: a 154 MiB video right after a start, before WhatsApp's 180 MiB limit arrived.
        assert_eq!(check_media_size(154 * MIB, 64 * MIB, false), Err(WA_ERR_NOT_CONNECTED));
    }

    #[test]
    fn media_limits_prefer_sane_server_values() {
        const MIB: u64 = 1024 * 1024;
        assert_eq!(limit_bytes(None, 64), 64 * MIB);
        assert_eq!(limit_bytes(Some(100), 64), 100 * MIB);
        assert_eq!(limit_bytes(Some(16), 64), 16 * MIB, "a lower server value wins");
        assert_eq!(limit_bytes(Some(0), 64), 64 * MIB);
        assert_eq!(limit_bytes(Some(-5), 64), 64 * MIB);
        assert_eq!(limit_bytes(Some(1_000_000), 64), 64 * MIB, "above the document limit is not sane");

        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let limits = rt.block_on(media_limits(None));
        assert_eq!(limits.video, 64 * MIB);
        assert_eq!(limits.image, 16 * MIB);
        assert_eq!(limits.audio, 16 * MIB);
        assert_eq!(limits.document, MAX_UPLOAD_BYTES);
        assert_eq!(limits.for_type(MediaType::Video), limits.video);
        assert_eq!(limits.for_type(MediaType::Document), MAX_UPLOAD_BYTES);
        assert!(!limits.is_from_server(MediaType::Video), "no client: the fallbacks stand in");
        assert!(!limits.is_from_server(MediaType::Image));
        assert!(limits.is_from_server(MediaType::Document), "the document limit is fixed");
        assert_eq!(
            serde_json::to_string(&limits).unwrap(),
            format!(r#"{{"image":{},"video":{},"audio":{},"document":{}}}"#, 16 * MIB, 64 * MIB, 16 * MIB, MAX_UPLOAD_BYTES)
        );
    }

    #[test]
    fn media_mimetypes_follow_the_extension() {
        assert_eq!(video_mimetype(r"C:\v\clip.MP4"), "video/mp4");
        assert_eq!(video_mimetype("clip.mov"), "video/quicktime");
        assert_eq!(video_mimetype("clip.mkv"), "video/x-matroska");
        assert_eq!(audio_mimetype("song.mp3"), "audio/mpeg");
        assert_eq!(audio_mimetype("note.m4a"), "audio/mp4");
        assert_eq!(audio_mimetype("voice.ogg"), "audio/ogg; codecs=opus");
        assert_eq!(document_mimetype("Holiday Film.MKV"), "video/x-matroska");
        assert_eq!(document_mimetype("report.docx"), "application/vnd.openxmlformats-officedocument.wordprocessingml.document");
        assert_eq!(document_mimetype("notes.txt"), "text/plain");
        assert_eq!(document_mimetype("archive.tar.gz"), "application/gzip");
        assert_eq!(document_mimetype("README"), "application/octet-stream");
        assert_eq!(document_mimetype("odd.xyz"), "application/octet-stream");
    }

    #[test]
    fn the_recent_history_wait_keeps_the_bar_below_the_finish() {
        // The bar rises with the history and stays short of the sync screen's last steps.
        assert_eq!(recent_wait_progress(0), 12);
        assert!(recent_wait_progress(55) > recent_wait_progress(30));
        assert_eq!(recent_wait_progress(99), 83);
        assert_eq!(recent_wait_progress(500), 83);
        assert_eq!(recent_wait_progress(-4), 12);
    }

    #[test]
    fn canonicalize_and_match_handles_prefixes_devices_and_lid_mappings() {
        let mut lids = HashMap::new();
        lids.insert("1234567890".to_string(), "15551234567".to_string());
        lids.insert("1234567890@lid".to_string(), "15551234567@s.whatsapp.net".to_string());

        assert_eq!(
            canonicalize_chat_id("wa_15551234567:2@s.whatsapp.net", &lids),
            "15551234567@s.whatsapp.net"
        );
        assert_eq!(
            canonicalize_chat_id("1234567890:1@lid", &lids),
            "15551234567@s.whatsapp.net"
        );
        assert!(chat_ids_match(
            "wa_1234567890@lid",
            "15551234567@s.whatsapp.net",
            &lids
        ));
    }

    #[test]
    fn update_chat_last_message_status_is_monotonic_and_alias_aware() {
        let mut lids = HashMap::new();
        lids.insert("777888999".to_string(), "15559876543".to_string());

        let mut chats = HashMap::new();
        chats.insert(
            "15559876543@s.whatsapp.net".to_string(),
            NativeChat {
                id: "15559876543@s.whatsapp.net".to_string(),
                platformId: "WhatsApp".to_string(),
                title: "Test".to_string(),
                isGroup: false,
                unreadCount: 0,
                lastMessageTimestamp: 100,
                lastMessage: Some(NativeMessage {
                    id: "MSG_1".to_string(),
                    chatId: "15559876543@s.whatsapp.net".to_string(),
                    senderId: "me".to_string(),
                    senderName: "You".to_string(),
                    isOutgoing: true,
                    text: "hi".to_string(),
                    mediaType: "text".to_string(),
                    quotedText: None,
                    quotedSender: None,
                    quotedParticipant: None,
                    reactions: Vec::new(),
                    reactionDetails: None,
                    timestamp: 100,
                    status: 1,
                    mediaUrl: None,
                    fileName: None,
                    fileSize: None,
                    mimeType: None,
                    thumbnailBase64: None,
                    caption: None,
                    durationSeconds: None,
                    isEdited: false,
                    isRevoked: false,
                    isHd: false,
                }),
                pictureUrl: None,
            },
        );

        let cands = vec!["777888999@lid".to_string()];
        assert!(update_chat_last_message_status(&mut chats, &cands, "MSG_1", 2, &lids));
        assert_eq!(chats["15559876543@s.whatsapp.net"].lastMessage.as_ref().unwrap().status, 2);

        assert!(update_chat_last_message_status(&mut chats, &cands, "MSG_1", 3, &lids));
        assert_eq!(chats["15559876543@s.whatsapp.net"].lastMessage.as_ref().unwrap().status, 3);

        // Must never downgrade Read (3) back to Delivered (2) or Sent (1)
        assert!(!update_chat_last_message_status(&mut chats, &cands, "MSG_1", 1, &lids));
        assert_eq!(chats["15559876543@s.whatsapp.net"].lastMessage.as_ref().unwrap().status, 3);
    }

    #[test]
    fn picture_negative_cache_respects_clear_and_transient_reset() {
        let jid_perm = "999888777001@g.us";
        let jid_temp = "999888777002@s.whatsapp.net";

        clear_picture_negative(jid_perm, jid_perm);
        clear_picture_negative(jid_temp, jid_temp);

        record_picture_negative(jid_perm, jid_perm, true);
        record_picture_negative(jid_temp, jid_temp, false);

        assert!(is_picture_negatively_cached(jid_perm, jid_perm));
        assert!(is_picture_negatively_cached(jid_temp, jid_temp));

        clear_transient_failed_pictures();
        assert!(is_picture_negatively_cached(jid_perm, jid_perm));
        assert!(!is_picture_negatively_cached(jid_temp, jid_temp));

        clear_picture_negative(jid_perm, jid_perm);
        assert!(!is_picture_negatively_cached(jid_perm, jid_perm));
    }

    #[test]
    fn record_pushname_global_handles_handles_and_lid_pn_aliases() {
        record_lid_pn_global("888777666555", "15550001122");
        let changed = record_pushname_global(&["888777666555@lid"], "@alice.handle");
        assert!(changed);

        let lm = LID_MAPPINGS.lock_or_recover().clone().unwrap_or_default();
        let rm = PN_TO_LIDS.lock_or_recover().clone().unwrap_or_default();
        let pn = PUSHNAMES.lock_or_recover().clone().unwrap_or_default();
        let cn = HashMap::new();

        assert_eq!(
            resolve_sender_name_with_rev("15550001122@s.whatsapp.net", None, &cn, &pn, &lm, &rm),
            "~alice.handle"
        );
        // Raw JID strings must never be accepted as push names
        assert!(!record_pushname_global(&["15550001122@s.whatsapp.net"], "15550001122@s.whatsapp.net"));
    }

    #[test]
    fn status_transitions_only_move_forward() {
        // 0 Sending, 1 Sent, 2 Delivered, 3 Read, 4 Failed
        assert!(status_can_transition(0, 1));
        assert!(status_can_transition(0, 4));
        assert!(status_can_transition(0, 3)); // receipt before ack
        assert!(status_can_transition(1, 2));
        assert!(status_can_transition(2, 3));
        assert!(status_can_transition(4, 0)); // retry
        assert!(status_can_transition(4, 1)); // retry succeeded
        assert!(!status_can_transition(3, 4)); // a read message never shows Failed
        assert!(!status_can_transition(1, 4));
        assert!(!status_can_transition(3, 2));
        assert!(!status_can_transition(1, 0));
        assert!(!status_can_transition(2, 2));
    }

    #[test]
    fn ffi_guard_turns_a_panic_into_the_error_value() {
        let value: i32 = ffi_guard("test_export", -1, || panic!("boom"));
        assert_eq!(value, -1);
        let ptr: *mut c_char = ffi_guard("test_export", std::ptr::null_mut(), || panic!("boom"));
        assert!(ptr.is_null());
        assert_eq!(ffi_guard("test_export", -1, || 7), 7);
    }

    #[test]
    fn lock_or_recover_survives_a_poisoned_mutex() {
        let m = std::sync::Arc::new(Mutex::new(5));
        let m2 = m.clone();
        let _ = std::thread::spawn(move || {
            let _g = m2.lock().unwrap();
            panic!("poison");
        })
        .join();
        assert!(m.is_poisoned());
        assert_eq!(*m.lock_or_recover(), 5);
    }

    /// Serialises the tests that point CACHE_PATH at a temporary file.
    static CACHE_TEST_LOCK: Mutex<()> = Mutex::new(());

    fn wait_for_cache_writer_to_finish() {
        for _ in 0..500 {
            if !IS_SAVING_DISK.load(std::sync::atomic::Ordering::SeqCst) {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        panic!("the cache writer did not finish within 5 s");
    }

    #[test]
    fn the_cache_save_does_not_hold_a_name_map_while_waiting_for_another() {
        // The 2026-12-10 sign-in hang: the save held PUSHNAMES (and four more maps) while it
        // waited for CONTACT_NAMES, and the message reader held CONTACT_NAMES while it waited for
        // PUSHNAMES. Re-create the reader's half and check that PUSHNAMES stays free.
        let _serial = CACHE_TEST_LOCK.lock_or_recover();
        wait_for_cache_writer_to_finish();
        let dir = std::env::temp_dir().join(format!("wa-bridge-lock-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let cache_file = dir.join("cache.json");
        let previous_path = CACHE_PATH.lock_or_recover().replace(cache_file.to_string_lossy().into_owned());

        let contact_names = CONTACT_NAMES.lock_or_recover();
        let saver = std::thread::spawn(|| save_global_cache_to_disk_throttled(true));
        // Let the save copy the maps it can and reach CONTACT_NAMES.
        std::thread::sleep(std::time::Duration::from_millis(300));

        let mut pushnames_free = false;
        for _ in 0..50 {
            if let Ok(g) = PUSHNAMES.try_lock() {
                drop(g);
                pushnames_free = true;
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let save_was_waiting = !saver.is_finished();
        drop(contact_names);

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = saver.join();
            let _ = done_tx.send(());
        });
        let save_finished = done_rx.recv_timeout(std::time::Duration::from_secs(5)).is_ok();

        wait_for_cache_writer_to_finish();
        *CACHE_PATH.lock_or_recover() = previous_path;
        let _ = std::fs::remove_dir_all(&dir);

        assert!(save_was_waiting, "the save should have been waiting for CONTACT_NAMES");
        assert!(pushnames_free, "the save held PUSHNAMES while it waited for CONTACT_NAMES");
        assert!(save_finished, "the save did not finish once CONTACT_NAMES was free");
    }

    /// Points the cache at a temporary file for one test. Take CACHE_TEST_LOCK first.
    /// Holds the event test lock, as `SendTestState` does: both swap the process-wide MESSAGES.
    fn with_temp_cache_file(name: &str, test: impl FnOnce(&std::path::Path)) {
        let _events = events::tests::EVENT_TEST_LOCK.lock_or_recover();
        wait_for_cache_writer_to_finish();
        let dir = std::env::temp_dir().join(format!("wa-bridge-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("cache.json");
        let previous_path = CACHE_PATH.lock_or_recover().replace(file.to_string_lossy().into_owned());
        let previous_messages = MESSAGES.lock_or_recover().take();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| test(&file)));
        IS_SAVING_DISK.store(false, std::sync::atomic::Ordering::SeqCst);
        *MESSAGES.lock_or_recover() = previous_messages;
        *CACHE_PATH.lock_or_recover() = previous_path;
        let _ = std::fs::remove_dir_all(&dir);
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }

    #[test]
    fn the_save_before_exit_waits_for_a_running_write_and_is_on_disk_when_it_returns() {
        let _serial = CACHE_TEST_LOCK.lock_or_recover();
        with_temp_cache_file("exit-save", |file| {
            *MESSAGES.lock_or_recover() = Some(HashMap::from([("quit-test-chat".to_string(), Vec::new())]));
            // Another write is running.
            assert!(claim_cache_writer());
            assert!(!save_cache_before_exit(std::time::Duration::from_millis(50)));
            assert!(!file.exists());

            let saver = std::thread::spawn(|| save_cache_before_exit(std::time::Duration::from_secs(5)));
            std::thread::sleep(std::time::Duration::from_millis(50));
            assert!(!saver.is_finished());
            IS_SAVING_DISK.store(false, std::sync::atomic::Ordering::SeqCst);
            assert!(saver.join().unwrap());
            let json = std::fs::read_to_string(file).expect("cache.json is in place");
            assert!(json.contains("quit-test-chat"));
        });
    }

    #[test]
    fn preparing_to_quit_with_no_connection_saves_and_stops_a_starting_runner() {
        let _serial = CACHE_TEST_LOCK.lock_or_recover();
        with_temp_cache_file("prepare-quit", |file| {
            *MESSAGES.lock_or_recover() = Some(HashMap::from([("quit-test-chat".to_string(), Vec::new())]));
            test_runtime().block_on(async {
                let runner = tokio::spawn(std::future::pending::<()>());
                let still_running = runner.abort_handle();
                let _ = prepare_quit(None, Some(runner)).await;
                for _ in 0..100 {
                    if still_running.is_finished() {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                assert!(still_running.is_finished());
            });
            assert!(std::fs::read_to_string(file).expect("cache.json is in place").contains("quit-test-chat"));
        });
    }

    #[test]
    fn preparing_to_quit_rejects_a_null_client() {
        let _completions = setup_completions();
        let id = next_request_id();
        assert_eq!(wa_prepare_quit(std::ptr::null_mut(), id), WA_ERR_INVALID_ARGUMENT);
        assert!(completions_for(id).is_empty());
    }

    #[test]
    fn the_lock_watchdog_sees_a_taken_lock() {
        let m = Mutex::new(0);
        assert!(!lock_is_taken(&m));
        let g = m.lock().unwrap();
        let taken = std::thread::scope(|s| s.spawn(|| lock_is_taken(&m)).join().unwrap());
        drop(g);
        assert!(taken);
        assert!(!lock_is_taken(&m));
    }

    #[test]
    fn the_lock_watchdog_ignores_a_lock_that_is_freed_during_its_look() {
        let window = std::time::Duration::from_millis(400);
        let m = Mutex::new(0);
        let g = m.lock().unwrap();
        // Held for the whole look: reported.
        let held_all_along = std::thread::scope(|s| {
            s.spawn(|| lock_stays_taken(&m, std::time::Duration::from_millis(50))).join().unwrap()
        });
        assert!(held_all_along);
        // Freed partway through the look: not reported, and the look ends early.
        let (freed_during_look, look_took) = std::thread::scope(|s| {
            let probe = s.spawn(|| {
                let started = std::time::Instant::now();
                (lock_stays_taken(&m, window), started.elapsed())
            });
            std::thread::sleep(std::time::Duration::from_millis(60));
            drop(g);
            probe.join().unwrap()
        });
        assert!(!freed_during_look);
        assert!(look_took < window, "the look should end as soon as the lock is free");
    }

    // --- FFI v2 completions (plan-02 stage 1) ---------------------------------

    /// Completions seen by `record_completion`: (request ID, status, payload).
    static COMPLETIONS_SEEN: Mutex<Vec<(u64, c_int, Vec<u8>)>> = Mutex::new(Vec::new());
    /// Serialises the completion tests: they share the global callback and in-flight count.
    static COMPLETION_TEST_LOCK: Mutex<()> = Mutex::new(());
    static NEXT_TEST_REQUEST: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1_000_000);

    pub(crate) extern "C" fn record_completion(request_id: u64, status: c_int, payload: *const u8, len: usize) {
        // SAFETY: the bridge passes a buffer of `len` bytes that is valid during this call.
        let bytes = unsafe { std::slice::from_raw_parts(payload, len) }.to_vec();
        COMPLETIONS_SEEN.lock_or_recover().push((request_id, status, bytes));
    }

    pub(crate) fn next_request_id() -> u64 {
        NEXT_TEST_REQUEST.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn completions_for(request_id: u64) -> Vec<(c_int, Vec<u8>)> {
        COMPLETIONS_SEEN
            .lock_or_recover()
            .iter()
            .filter(|(id, _, _)| *id == request_id)
            .map(|(_, status, payload)| (*status, payload.clone()))
            .collect()
    }

    pub(crate) fn setup_completions() -> std::sync::MutexGuard<'static, ()> {
        let guard = COMPLETION_TEST_LOCK.lock_or_recover();
        assert_eq!(wa_register_completion_callback(record_completion), WA_OK);
        guard
    }

    pub(crate) fn wait_for_completion(request_id: u64) -> Vec<(c_int, Vec<u8>)> {
        for _ in 0..200 {
            let seen = completions_for(request_id);
            if !seen.is_empty() {
                // Give a wrongly duplicated completion a moment to show up.
                std::thread::sleep(std::time::Duration::from_millis(20));
                return completions_for(request_id);
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        Vec::new()
    }

    fn test_runtime() -> Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("test runtime")
    }

    #[test]
    fn abi_version_is_reported() {
        assert_eq!(wa_abi_version(), WA_ABI_VERSION);
    }

    #[test]
    fn the_hd_mark_applies_to_photos_and_videos_only_and_brings_the_hd_size() {
        hd_media::register("hd-test-photo", hd_media::HdInfo { file_size: Some(4_000_000) });
        let mut photo = test_outgoing("hd-test-photo", 3, 1);
        photo.mediaType = "image".to_string();
        photo.fileSize = Some(300_000);
        assert!(hd_media::apply(&mut photo));
        assert!(photo.isHd);
        assert_eq!(photo.fileSize, Some(4_000_000));
        assert!(!hd_media::apply(&mut photo), "applying twice changes nothing");

        hd_media::register("hd-test-text", hd_media::HdInfo::default());
        let mut text = test_outgoing("hd-test-text", 3, 1);
        assert!(!hd_media::apply(&mut text));
        assert!(!text.isHd);

        // The mark is left out of the JSON when false, so older messages read the same.
        let json = serde_json::to_string(&text).unwrap();
        assert!(!json.contains("isHd"));
        assert!(serde_json::to_string(&photo).unwrap().contains("\"isHd\":true"));
    }

    #[test]
    fn media_size_goes_on_photos_and_videos_only_when_both_are_known() {
        let details = SendDetails { width: Some(1080), height: Some(1920), ..Default::default() };
        let mut photo = wa::Message {
            image_message: MessageField::some(wa::message::ImageMessage::default()),
            ..Default::default()
        };
        apply_media_size(&mut photo, &details);
        let img = photo.image_message.as_option().unwrap();
        assert_eq!((img.width, img.height), (Some(1080), Some(1920)));

        let mut video = wa::Message {
            video_message: MessageField::some(wa::message::VideoMessage::default()),
            ..Default::default()
        };
        apply_media_size(&mut video, &details);
        let vid = video.video_message.as_option().unwrap();
        assert_eq!((vid.width, vid.height), (Some(1080), Some(1920)));

        let mut unknown = wa::Message {
            video_message: MessageField::some(wa::message::VideoMessage::default()),
            ..Default::default()
        };
        apply_media_size(&mut unknown, &SendDetails::default());
        assert_eq!(unknown.video_message.as_option().unwrap().width, None);
    }

    #[test]
    fn a_finished_request_completes_once_with_its_payload() {
        let _guard = setup_completions();
        let rt = test_runtime();
        let id = next_request_id();
        let completion = Completion::try_new(id).expect("slot");
        spawn_request(&rt, completion, async { Ok("3EB0ABC".to_string()) });
        assert_eq!(wait_for_completion(id), vec![(WA_OK, b"3EB0ABC".to_vec())]);
    }

    #[test]
    fn a_failed_request_completes_once_with_its_status() {
        let _guard = setup_completions();
        let rt = test_runtime();
        let id = next_request_id();
        let completion = Completion::try_new(id).expect("slot");
        spawn_request(&rt, completion, async { Err(WA_ERR_TIMEOUT) });
        assert_eq!(wait_for_completion(id), vec![(WA_ERR_TIMEOUT, Vec::new())]);
    }

    #[test]
    fn a_panicking_request_completes_with_the_panic_status() {
        let _guard = setup_completions();
        let rt = test_runtime();
        let id = next_request_id();
        let completion = Completion::try_new(id).expect("slot");
        spawn_request(&rt, completion, async {
            if next_request_id() > 0 {
                panic!("boom in a command task");
            }
            Ok(String::new())
        });
        assert_eq!(wait_for_completion(id), vec![(WA_ERR_PANIC, Vec::new())]);
    }

    #[test]
    fn shutting_the_runtime_down_cancels_pending_requests_once() {
        let _guard = setup_completions();
        let rt = test_runtime();
        let id = next_request_id();
        let completion = Completion::try_new(id).expect("slot");
        spawn_request(&rt, completion, async {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            Ok(String::new())
        });
        rt.shutdown_timeout(std::time::Duration::from_millis(500));
        assert_eq!(wait_for_completion(id), vec![(WA_ERR_CANCELLED, Vec::new())]);
    }

    #[test]
    fn a_dropped_completion_reports_cancelled() {
        let _guard = setup_completions();
        let id = next_request_id();
        drop(Completion::try_new(id).expect("slot"));
        assert_eq!(completions_for(id), vec![(WA_ERR_CANCELLED, Vec::new())]);
    }

    #[test]
    fn requests_over_the_in_flight_limit_are_refused() {
        let _guard = setup_completions();
        let mut held = Vec::new();
        let refused = loop {
            match Completion::try_new(next_request_id()) {
                Ok(c) => held.push(c),
                Err(status) => break status,
            }
            assert!(held.len() <= MAX_IN_FLIGHT_REQUESTS, "the limit was not enforced");
        };
        assert_eq!(refused, WA_ERR_BUSY);
        drop(held);
        assert!(Completion::try_new(next_request_id()).is_ok());
    }

    #[test]
    fn owned_str_rejects_null_bad_utf8_and_oversized_input() {
        // SAFETY: every pointer below is null or a NUL-terminated buffer that outlives the call.
        unsafe {
            assert_eq!(owned_str(std::ptr::null()), None);
            let ok = CString::new("chat@s.whatsapp.net").unwrap();
            assert_eq!(owned_str(ok.as_ptr()).as_deref(), Some("chat@s.whatsapp.net"));
            let bad = CString::new(vec![0xff, 0xfe]).unwrap();
            assert_eq!(owned_str(bad.as_ptr()), None);
            let big = CString::new(vec![b'a'; MAX_INPUT_STRING_BYTES + 1]).unwrap();
            assert_eq!(owned_str(big.as_ptr()), None);
        }
    }

    #[test]
    fn command_exports_reject_a_null_client_without_completing() {
        let _guard = setup_completions();
        let id = next_request_id();
        let chat = CString::new("1@s.whatsapp.net").unwrap();
        let text = CString::new("hi").unwrap();
        let status = wa_send_message(
            std::ptr::null_mut(),
            id,
            chat.as_ptr(),
            text.as_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            std::ptr::null(),
            std::ptr::null(),
        );
        assert_eq!(status, WA_ERR_INVALID_ARGUMENT);
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(completions_for(id).is_empty());
    }

    static COALESCE_TEST_RUNS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

    fn coalesce_test_work() {
        COALESCE_TEST_RUNS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        std::thread::sleep(std::time::Duration::from_millis(50));
    }

    static COALESCE_TEST_JOB: CoalescedJob = CoalescedJob::new(
        "wa-test-coalesced-job",
        std::time::Duration::from_millis(100),
        std::time::Duration::from_millis(300),
        coalesce_test_work,
    );

    fn coalesce_test_runs() -> usize {
        COALESCE_TEST_RUNS.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[test]
    fn a_burst_of_requests_runs_a_coalesced_job_once() {
        for _ in 0..200 {
            COALESCE_TEST_JOB.request();
        }
        std::thread::sleep(std::time::Duration::from_millis(700));
        let after_burst = coalesce_test_runs();
        assert!((1..=2).contains(&after_burst), "200 requests at once ran the job {after_burst} times");

        // Requests spread over about a second run at most once per 300 ms gap.
        let started = std::time::Instant::now();
        for _ in 0..100 {
            COALESCE_TEST_JOB.request();
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let spread_for = started.elapsed();
        std::thread::sleep(std::time::Duration::from_millis(900));
        let spread_runs = coalesce_test_runs() - after_burst;
        let most = (spread_for.as_millis() / 300) as usize + 2;
        assert!(spread_runs >= 1 && spread_runs <= most, "100 requests over {spread_for:?} ran the job {spread_runs} times (at most {most})");

        // A request after the worker went idle still runs the job.
        let before = coalesce_test_runs();
        COALESCE_TEST_JOB.request();
        std::thread::sleep(std::time::Duration::from_millis(700));
        assert_eq!(coalesce_test_runs(), before + 1);
    }

    #[test]
    fn a_history_chunk_merges_messages_by_id() {
        fn history_message(id: &str, text: &str, ts: u64) -> wa::HistorySyncMsg {
            wa::HistorySyncMsg {
                message: MessageField::some(wa::WebMessageInfo {
                    key: MessageField::some(wa::MessageKey {
                        id: Some(id.to_string()),
                        from_me: Some(false),
                        remote_jid: Some("15550001111@s.whatsapp.net".to_string()),
                        ..Default::default()
                    }),
                    message: MessageField::some(wa::Message::text(text.to_string())),
                    message_timestamp: Some(ts),
                    ..Default::default()
                }),
                ..Default::default()
            }
        }
        let conv = wa::Conversation {
            id: "15550001111@s.whatsapp.net".to_string(),
            messages: vec![history_message("A1", "one", 10), history_message("B2", "two", 20), history_message("A1", "one", 10)],
            ..Default::default()
        };
        let mut chats = HashMap::new();
        let mut messages = HashMap::new();
        let empty: HashMap<String, String> = HashMap::new();
        let no_rev: HashMap<String, Vec<String>> = HashMap::new();
        for _ in 0..2 {
            process_single_conversation(&conv, &mut chats, &mut messages, &empty, &empty, &empty, &empty, &no_rev);
        }
        let list = &messages["15550001111@s.whatsapp.net"];
        assert_eq!(list.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(), vec!["A1", "B2"]);
    }

    // 2d retest 4: after hours offline, a chat showed 22:24 (when the app reconnected) beside a
    // 15:44 preview, while its 20:53 message and three before it were stored.

    #[test]
    fn a_conversation_timestamp_never_dates_a_chat_past_its_last_message() {
        let chat_id = SEND_TEST_CHAT;
        let shown = test_outgoing("3EB0000000000000000020", 3, 2000);
        let mut chat = test_chat(chat_id, "Ana", 2000);
        chat.lastMessage = Some(shown.clone());
        let mut chats = HashMap::from([(chat_id.to_string(), chat)]);
        let mut messages = HashMap::from([(chat_id.to_string(), vec![shown])]);
        // The phone's history names the chat's activity at 5000, after its last message.
        let conv = wa::Conversation {
            id: chat_id.to_string(),
            conversation_timestamp: Some(5000),
            ..Default::default()
        };
        let empty: HashMap<String, String> = HashMap::new();
        let no_rev: HashMap<String, Vec<String>> = HashMap::new();
        process_single_conversation(&conv, &mut chats, &mut messages, &empty, &empty, &empty, &empty, &no_rev);
        assert_eq!(chats[chat_id].lastMessageTimestamp, 2000, "dated by its last message");

        // So a message that arrives next, sent before the reconnect, still becomes the preview.
        let next = test_outgoing("3EB0000000000000000030", 0, 3000);
        assert!(offer_preview(chats.get_mut(chat_id).unwrap(), next));
        assert_eq!(chats[chat_id].lastMessage.as_ref().map(|m| m.timestamp), Some(3000));
        assert_eq!(chats[chat_id].lastMessageTimestamp, 3000);
    }

    #[test]
    fn a_chat_with_nothing_to_show_is_dated_by_its_conversation() {
        let conv = wa::Conversation {
            id: SEND_TEST_CHAT.to_string(),
            conversation_timestamp: Some(5000),
            ..Default::default()
        };
        let mut chats = HashMap::new();
        let mut messages = HashMap::new();
        let empty: HashMap<String, String> = HashMap::new();
        let no_rev: HashMap<String, Vec<String>> = HashMap::new();
        process_single_conversation(&conv, &mut chats, &mut messages, &empty, &empty, &empty, &empty, &no_rev);
        assert_eq!(chats[SEND_TEST_CHAT].lastMessageTimestamp, 5000);
        assert!(chats[SEND_TEST_CHAT].lastMessage.is_none());
    }

    #[test]
    fn an_older_message_never_replaces_a_newer_preview() {
        let mut chat = test_chat(SEND_TEST_CHAT, "Ana", 3000);
        chat.lastMessage = Some(test_outgoing("3EB0000000000000000030", 3, 3000));
        assert!(!offer_preview(&mut chat, test_outgoing("3EB0000000000000000020", 3, 2000)), "a late copy of an older message");
        assert_eq!(chat.lastMessageTimestamp, 3000);
        assert_eq!(chat.lastMessage.as_ref().map(|m| m.timestamp), Some(3000));
    }

    #[test]
    fn chats_saved_ahead_of_their_preview_are_repaired_at_load() {
        let stale = test_outgoing("3EB0000000000000000010", 3, 1000);
        let newest = test_outgoing("3EB0000000000000000020", 3, 2000);
        let mut notice = test_outgoing("3EB0000000000000000025", 3, 2500);
        notice.mediaType = "system_notice".to_string();

        // Stored newer messages: the newest that may be shown becomes the preview.
        let mut behind = test_chat("15550000001@s.whatsapp.net", "Ana", 5000);
        behind.lastMessage = Some(stale.clone());
        // Nothing newer stored: the chat goes back to its preview's time.
        let mut ahead = test_chat("15550000002@s.whatsapp.net", "Ben", 5000);
        ahead.lastMessage = Some(stale.clone());
        // Already right.
        let mut fine = test_chat("15550000003@s.whatsapp.net", "Cy", 2000);
        fine.lastMessage = Some(newest.clone());
        let mut chats = HashMap::from([
            (behind.id.clone(), behind),
            (ahead.id.clone(), ahead),
            (fine.id.clone(), fine),
        ]);
        let messages = HashMap::from([
            ("15550000001@s.whatsapp.net".to_string(), vec![stale.clone(), newest.clone(), notice]),
            ("15550000002@s.whatsapp.net".to_string(), vec![stale.clone()]),
            ("15550000003@s.whatsapp.net".to_string(), vec![newest.clone()]),
        ]);

        assert_eq!(heal_chat_previews(&mut chats, &messages), 2);
        let behind = &chats["15550000001@s.whatsapp.net"];
        assert_eq!(behind.lastMessage.as_ref().map(|m| m.id.as_str()), Some(newest.id.as_str()), "never the system notice");
        assert_eq!(behind.lastMessageTimestamp, 2000);
        let ahead = &chats["15550000002@s.whatsapp.net"];
        assert_eq!(ahead.lastMessage.as_ref().map(|m| m.id.as_str()), Some(stale.id.as_str()));
        assert_eq!(ahead.lastMessageTimestamp, 1000);
        assert_eq!(chats["15550000003@s.whatsapp.net"].lastMessageTimestamp, 2000);
        assert_eq!(heal_chat_previews(&mut chats, &messages), 0, "once is enough");
    }

    #[test]
    fn chat_titles_are_the_same_with_a_shared_reverse_index() {
        let mut lid_mappings: HashMap<String, String> = HashMap::new();
        lid_mappings.insert("200000000000001".to_string(), "919000000001".to_string());
        let rev_lids = build_reverse_lid_index(&lid_mappings);
        let mut contact_names: HashMap<String, String> = HashMap::new();
        contact_names.insert("200000000000001@lid".to_string(), "Asha".to_string());
        let mut group_names: HashMap<String, String> = HashMap::new();
        group_names.insert("120363000000000001@g.us".to_string(), "Family".to_string());
        for id in ["919000000001@s.whatsapp.net", "200000000000001@lid", "919000000002@s.whatsapp.net", "120363000000000001@g.us", "120363000000000002@g.us"] {
            assert_eq!(
                format_chat_title(id, None, &contact_names, &HashMap::new(), &group_names, &lid_mappings),
                format_chat_title_with_rev(id, None, &contact_names, &group_names, &lid_mappings, &rev_lids),
                "title for {id}"
            );
        }
        assert_eq!(format_chat_title_with_rev("919000000001@s.whatsapp.net", None, &contact_names, &group_names, &lid_mappings, &rev_lids), "Asha");
    }

    #[test]
    fn a_picture_lookup_does_not_wait_for_a_taken_chats_lock() {
        let held = CHATS.lock_or_recover();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let answered = matches!(prepare_profile_picture_lookup(None, "15551230000@s.whatsapp.net"), PictureLookup::Done(_));
            let _ = tx.send(answered);
        });
        let answer = rx.recv_timeout(std::time::Duration::from_secs(3));
        drop(held);
        assert_eq!(answer, Ok(true), "the lookup waited for the chats lock");
    }

    /// Times one full name backfill (what every contact, push name, group and history event
    /// runs while holding CHATS and MESSAGES) with made-up data at the sizes of a real account:
    /// 518 chats, 4,642 LID mappings, 704 contact name keys, 1,886 push name keys.
    /// Run with `cargo test --release name_backfill_cost_probe -- --ignored --nocapture`;
    /// WA_BACKFILL_PROBE_MSGS sets the messages per chat (default 100).
    #[test]
    #[ignore]
    fn name_backfill_cost_probe() {
        let per_chat: usize = std::env::var("WA_BACKFILL_PROBE_MSGS").ok().and_then(|v| v.parse().ok()).unwrap_or(100);
        let mut lid_mappings: HashMap<String, String> = HashMap::new();
        for i in 0..4642u64 {
            lid_mappings.insert(format!("{}", 200_000_000_000_000u64 + i), format!("{}", 919_000_000_000u64 + i));
        }
        let rev_lids = build_reverse_lid_index(&lid_mappings);
        let mut contact_names: HashMap<String, String> = HashMap::new();
        for i in 0..176u64 {
            let pn = 919_000_000_000u64 + i;
            contact_names.insert(format!("{}", pn), format!("Contact {}", i));
            contact_names.insert(format!("{}@s.whatsapp.net", pn), format!("Contact {}", i));
            contact_names.insert(format!("{}", 200_000_000_000_000u64 + i), format!("Contact {}", i));
            contact_names.insert(format!("{}@lid", 200_000_000_000_000u64 + i), format!("Contact {}", i));
        }
        let mut pushnames: HashMap<String, String> = HashMap::new();
        for i in 0..943u64 {
            let lid = 200_000_000_000_000u64 + 1000 + i;
            pushnames.insert(format!("{}", lid), format!("Push {}", i));
            pushnames.insert(format!("{}@lid", lid), format!("Push {}", i));
        }
        let mut chats: HashMap<String, NativeChat> = HashMap::new();
        let mut messages: HashMap<String, Vec<NativeMessage>> = HashMap::new();
        for c in 0..518u64 {
            let is_group = c >= 450;
            let cid = if is_group { format!("120363{:012}@g.us", c) } else { format!("{}@s.whatsapp.net", 919_000_000_000u64 + c) };
            let mut chat = test_chat(&cid, "", 1_700_000_000 + c as i64);
            chat.isGroup = is_group;
            chats.insert(cid.clone(), chat);
            let mut list = Vec::with_capacity(per_chat);
            for m in 0..per_chat as u64 {
                let sender = if is_group { format!("{}@lid", 200_000_000_000_000u64 + (c * 37 + m) % 4642) } else { cid.clone() };
                list.push(NativeMessage {
                    id: format!("M{}_{}", c, m),
                    chatId: cid.clone(),
                    senderId: sender,
                    senderName: String::new(),
                    isOutgoing: m % 3 == 0,
                    text: String::new(),
                    mediaType: "text".to_string(),
                    quotedText: None,
                    quotedSender: None,
                    quotedParticipant: if m % 10 == 0 { Some(format!("{}@lid", 200_000_000_000_000u64 + (c * 11 + m) % 4642)) } else { None },
                    reactions: Vec::new(),
                    reactionDetails: None,
                    timestamp: 1_700_000_000 + m as i64,
                    status: 0,
                    mediaUrl: None,
                    fileName: None,
                    fileSize: None,
                    mimeType: None,
                    thumbnailBase64: None,
                    caption: None,
                    durationSeconds: None,
                    isEdited: false,
                    isRevoked: false,
                    isHd: false,
                });
            }
            messages.insert(cid, list);
        }
        for pass in 1..=2 {
            let mut updated = Vec::new();
            let start = std::time::Instant::now();
            backfill_names_in_maps(&mut chats, &mut messages, &contact_names, &pushnames, &lid_mappings, &rev_lids, Some(&mut updated));
            println!("pass {pass}: {} messages per chat, backfill took {:?}, {} chats updated", per_chat, start.elapsed(), updated.len());
        }
        let start = std::time::Instant::now();
        let _ = build_reverse_lid_index(&lid_mappings);
        println!("one build_reverse_lid_index: {:?}", start.elapsed());

        // The history handler names each message's sender while it holds CHATS and MESSAGES.
        // `resolve_sender_name` copies PN_TO_LIDS on every call; `_with_rev` uses a shared index.
        *PN_TO_LIDS.lock_or_recover() = Some(rev_lids.clone());
        let senders: Vec<String> = (0..1000u64).map(|i| format!("{}@lid", 200_000_000_000_000u64 + i * 4)).collect();
        let start = std::time::Instant::now();
        for s in &senders {
            let _ = resolve_sender_name(s, None, &contact_names, &pushnames, &lid_mappings);
        }
        println!("1000 senders, copying PN_TO_LIDS each time: {:?}", start.elapsed());
        let start = std::time::Instant::now();
        for s in &senders {
            let _ = resolve_sender_name_with_rev(s, None, &contact_names, &pushnames, &lid_mappings, &rev_lids);
        }
        println!("1000 senders, shared index: {:?}", start.elapsed());
        *PN_TO_LIDS.lock_or_recover() = None;
    }

    // 2c retest 2: a message deleted for me must leave the chat preview too, or the app stores
    // it again from there (and its outbox sends it after a restart if it was still sending).

    #[test]
    fn deleting_the_last_message_moves_the_preview_to_the_one_before() {
        let older = test_outgoing("3EB0000000000000000001", 1, 100);
        let mut notice = test_outgoing("3EB0000000000000000002", 1, 150);
        notice.mediaType = "system_notice".to_string();
        let deleted = test_outgoing(SEND_TEST_ID, 0, 200);
        let mut messages = HashMap::from([(SEND_TEST_CHAT.to_string(), vec![older.clone(), notice, deleted.clone()])]);
        let mut chat = test_chat(SEND_TEST_CHAT, "Ana", 200);
        chat.lastMessage = Some(deleted);
        let mut chats = HashMap::from([(SEND_TEST_CHAT.to_string(), chat)]);

        let (key, preview) = remove_deleted_for_me(&mut messages, SEND_TEST_CHAT, SEND_TEST_ID, true);
        assert_eq!(key.as_deref(), Some(SEND_TEST_CHAT));
        assert_eq!(messages[SEND_TEST_CHAT].len(), 2, "only the deleted message goes");
        assert_eq!(preview.as_ref().map(|m| m.id.as_str()), Some(older.id.as_str()), "a system notice is never the preview");

        assert!(replace_preview_in(&mut chats, SEND_TEST_CHAT, SEND_TEST_ID, true, preview));
        let chat = &chats[SEND_TEST_CHAT];
        assert_eq!(chat.lastMessage.as_ref().map(|m| m.id.as_str()), Some(older.id.as_str()));
        assert_eq!(chat.lastMessageTimestamp, 100, "the chat moves to its new last message's time");
    }

    // 2026-12-12: a video deleted for everyone came back as "You: Video" in the chat list after
    // a restart, because only the message list was updated.
    #[test]
    fn deleting_for_everyone_shows_the_preview_as_deleted() {
        let mut video = test_outgoing(SEND_TEST_ID, 3, 200);
        video.mediaType = "video".to_string();
        video.fileName = Some("clip.mp4".to_string());
        let lid_chat = "123456789012345@lid";
        let mut chat = test_chat(lid_chat, "Ana", 200);
        chat.lastMessage = Some(video);
        let mut chats = HashMap::from([(lid_chat.to_string(), chat)]);

        assert!(revoke_preview_in(&mut chats, SEND_TEST_CHAT, SEND_TEST_ID), "found under the chat's other ID");
        let chat = &chats[lid_chat];
        let lm = chat.lastMessage.as_ref().expect("the preview stays, as deleted");
        assert!(lm.isRevoked);
        assert_eq!(lm.mediaType, "revoked");
        assert!(lm.fileName.is_none());
        assert_eq!(chat.lastMessageTimestamp, 200, "the chat keeps its place");
        assert!(!revoke_preview_in(&mut chats, SEND_TEST_CHAT, SEND_TEST_ID), "only once");
    }

    #[test]
    fn the_preview_is_found_under_the_chat_s_other_id() {
        let lid_chat = "123456789012345@lid";
        let deleted = test_outgoing(SEND_TEST_ID, 0, 200);
        // Stored under the phone number, previewed under the LID.
        let mut messages = HashMap::from([(SEND_TEST_CHAT.to_string(), vec![deleted.clone()])]);
        let mut chat = test_chat(lid_chat, "Ana", 200);
        chat.lastMessage = Some(deleted);
        let mut chats = HashMap::from([(lid_chat.to_string(), chat)]);

        let (key, preview) = remove_deleted_for_me(&mut messages, lid_chat, SEND_TEST_ID, true);
        assert_eq!(key.as_deref(), Some(SEND_TEST_CHAT), "the user's own message is found under the other ID");
        assert!(messages[SEND_TEST_CHAT].is_empty());
        assert!(preview.is_none());

        assert!(replace_preview_in(&mut chats, SEND_TEST_CHAT, SEND_TEST_ID, true, preview));
        let chat = &chats[lid_chat];
        assert!(chat.lastMessage.is_none(), "nothing left to show");
        assert_eq!(chat.lastMessageTimestamp, 200, "an emptied chat keeps its place");
    }

    #[test]
    fn other_previews_are_left_alone() {
        let kept = test_outgoing("3EB0000000000000000003", 1, 300);
        let mut chat = test_chat(SEND_TEST_CHAT, "Ana", 300);
        chat.lastMessage = Some(kept.clone());
        let mut chats = HashMap::from([(SEND_TEST_CHAT.to_string(), chat)]);
        let mut messages = HashMap::from([(SEND_TEST_CHAT.to_string(), vec![kept.clone()])]);

        // Not stored, and not the preview: nothing changes.
        let (key, preview) = remove_deleted_for_me(&mut messages, SEND_TEST_CHAT, SEND_TEST_ID, true);
        assert!(key.is_none());
        assert_eq!(preview.as_ref().map(|m| m.id.as_str()), Some(kept.id.as_str()), "only for a preview that shows the deleted one");
        assert!(!replace_preview_in(&mut chats, SEND_TEST_CHAT, SEND_TEST_ID, true, preview));
        // Someone else's message with the same ID is not the user's deleted one.
        assert!(!replace_preview_in(&mut chats, SEND_TEST_CHAT, &kept.id, false, None));
        assert_eq!(chats[SEND_TEST_CHAT].lastMessage.as_ref().map(|m| m.id.as_str()), Some(kept.id.as_str()));
        assert_eq!(messages[SEND_TEST_CHAT].len(), 1);
    }

    // 2026-12-19 (F-SYNC-07): "Delete for me" on the phone left the message on this PC, because
    // the event handler's catch-all arm dropped `DeleteMessageForMeUpdate`.

    fn test_incoming(id: &str, chat: &str, ts: i64) -> NativeMessage {
        let mut m = test_outgoing(id, 0, ts);
        m.chatId = chat.to_string();
        m.senderId = "15550003333@s.whatsapp.net".to_string();
        m.senderName = "Ben".to_string();
        m.isOutgoing = false;
        m
    }

    /// Stores `list` as the only messages of `chat`, with the last one as its preview.
    fn store_chat(chat: &str, list: Vec<NativeMessage>) {
        let last = list.last().cloned().expect("a message");
        let mut c = test_chat(chat, "Test", last.timestamp);
        c.lastMessage = Some(last);
        CHATS.lock_or_recover().get_or_insert_with(HashMap::new).insert(chat.to_string(), c);
        MESSAGES.lock_or_recover().get_or_insert_with(HashMap::new).insert(chat.to_string(), list);
    }

    fn stored_ids(chat: &str) -> Vec<String> {
        let guard = MESSAGES.lock_or_recover();
        guard.as_ref().and_then(|m| m.get(chat)).map(|l| l.iter().map(|m| m.id.clone()).collect()).unwrap_or_default()
    }

    fn preview_id(chat: &str) -> Option<String> {
        let guard = CHATS.lock_or_recover();
        guard.as_ref().and_then(|c| c.get(chat)).and_then(|c| c.lastMessage.as_ref()).map(|m| m.id.clone())
    }

    /// The `messageDeleted` events that reached the app so far, as (chat, message).
    fn deleted_events() -> Vec<(String, String)> {
        assert!(events::wait_until_delivered(std::time::Duration::from_secs(5)));
        events::tests::collected_events(0)
            .iter()
            .filter(|e| e["type"] == "messageDeleted")
            .map(|e| (e["chatId"].as_str().unwrap_or_default().to_string(), e["messageId"].as_str().unwrap_or_default().to_string()))
            .collect()
    }

    #[test]
    fn a_phone_delete_removes_own_and_received_messages_and_moves_the_preview() {
        let _state = SendTestState::new(None);
        let group = "120363000000000077@g.us";
        store_chat(
            group,
            vec![
                test_incoming("DFM-G1", group, 100),
                test_incoming("DFM-G2", group, 200),
                test_outgoing("DFM-G3", 3, 300),
            ],
        );

        deleted_for_me::on_remote(group, "DFM-G3", true);
        assert_eq!(stored_ids(group), ["DFM-G1", "DFM-G2"]);
        assert_eq!(preview_id(group).as_deref(), Some("DFM-G2"), "the preview moves to the one before");

        deleted_for_me::on_remote(group, "DFM-G2", false);
        // The same delete again, as a resync sends it.
        deleted_for_me::on_remote(group, "DFM-G2", false);
        assert_eq!(stored_ids(group), ["DFM-G1"]);
        assert_eq!(preview_id(group).as_deref(), Some("DFM-G1"));

        // The other direction names another message: nothing goes.
        deleted_for_me::apply(group, "DFM-G1", true);
        assert_eq!(stored_ids(group), ["DFM-G1"]);

        // The app hears of each one, since its database can hold more than the bridge does.
        let expected = ["DFM-G3", "DFM-G2", "DFM-G2"].map(|id| (group.to_string(), id.to_string()));
        assert_eq!(deleted_events(), expected);
    }

    #[test]
    fn a_phone_delete_finds_a_chat_stored_under_its_other_id() {
        let _state = SendTestState::new(None);
        let previous_lids = LID_MAPPINGS.lock_or_recover().take();
        let lid = "987650000000001";
        *LID_MAPPINGS.lock_or_recover() = Some(HashMap::from([
            (lid.to_string(), "15550002222".to_string()),
            (format!("{lid}@lid"), SEND_TEST_CHAT.to_string()),
        ]));
        store_chat(
            SEND_TEST_CHAT,
            vec![test_incoming("DFM-L1", SEND_TEST_CHAT, 100), test_incoming("DFM-L2", SEND_TEST_CHAT, 200)],
        );

        // The phone names the chat by its LID.
        deleted_for_me::on_remote(&format!("{lid}@lid"), "DFM-L2", false);
        *LID_MAPPINGS.lock_or_recover() = previous_lids;

        assert_eq!(stored_ids(SEND_TEST_CHAT), ["DFM-L1"]);
        assert_eq!(preview_id(SEND_TEST_CHAT).as_deref(), Some("DFM-L1"));
        assert_eq!(deleted_events(), [(SEND_TEST_CHAT.to_string(), "DFM-L2".to_string())]);
    }

    #[test]
    fn a_preview_whose_message_is_not_stored_is_replaced_by_the_newest_stored_one() {
        let _state = SendTestState::new(None);
        store_chat(
            SEND_TEST_CHAT,
            vec![test_incoming("DFM-P1", SEND_TEST_CHAT, 100), test_incoming("DFM-P2", SEND_TEST_CHAT, 200)],
        );
        MESSAGES.lock_or_recover().as_mut().and_then(|m| m.get_mut(SEND_TEST_CHAT)).expect("chat").pop();

        deleted_for_me::on_remote(SEND_TEST_CHAT, "DFM-P2", false);

        assert_eq!(preview_id(SEND_TEST_CHAT).as_deref(), Some("DFM-P1"));
    }

    #[test]
    fn a_message_deleted_before_it_arrived_stays_away_from_history_too() {
        const CHAT: &str = "15550001111@s.whatsapp.net";
        let _state = SendTestState::new(None);
        // Deleted on the phone while this PC was off: the delete comes first.
        deleted_for_me::on_remote(CHAT, "DFM-H2", false);
        assert!(deleted_for_me::contains("DFM-H2"), "on_message checks this before it stores a message");
        assert!(!deleted_for_me::contains("DFM-H1"));

        let history_message = |id: &str, ts: u64| wa::HistorySyncMsg {
            message: MessageField::some(wa::WebMessageInfo {
                key: MessageField::some(wa::MessageKey {
                    id: Some(id.to_string()),
                    from_me: Some(false),
                    remote_jid: Some(CHAT.to_string()),
                    ..Default::default()
                }),
                message: MessageField::some(wa::Message::text(id.to_string())),
                message_timestamp: Some(ts),
                ..Default::default()
            }),
            ..Default::default()
        };
        let conv = wa::Conversation {
            id: CHAT.to_string(),
            messages: vec![history_message("DFM-H1", 10), history_message("DFM-H2", 20)],
            ..Default::default()
        };
        let (mut chats, mut messages) = (HashMap::new(), HashMap::new());
        let empty: HashMap<String, String> = HashMap::new();
        let no_rev: HashMap<String, Vec<String>> = HashMap::new();
        process_single_conversation(&conv, &mut chats, &mut messages, &empty, &empty, &empty, &empty, &no_rev);

        assert_eq!(messages[CHAT].iter().map(|m| m.id.as_str()).collect::<Vec<_>>(), ["DFM-H1"]);
        assert_eq!(chats[CHAT].lastMessage.as_ref().map(|m| m.id.as_str()), Some("DFM-H1"));
    }

    /// Plan-09 A3: replays this PC's recordings (`native\fixtures-local`, never committed,
    /// SEC-REL-03) as far as today's bridge allows. Every line parses, every message and history
    /// chunk decodes with the library's decoder, and the recorded deletes run through the code the
    /// app uses. The receive path itself sits inside the client's closure, so the messages are
    /// stored here directly; the engine (phase B) replays them through its one ingest path.
    /// Passes when there are no recordings.
    #[test]
    fn local_recordings_replay() {
        let native = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).parent().expect("native folder");
        let Ok(runs) = std::fs::read_dir(native.join("fixtures-local")) else { return };
        let address = |jid: &serde_json::Value| {
            format!("{}@{}", jid["user"].as_str().expect("user"), jid["server"].as_str().expect("server"))
        };
        for run in runs.flatten().filter(|r| r.path().join("events.jsonl").is_file()) {
            let _state = SendTestState::new(None);
            let text = std::fs::read_to_string(run.path().join("events.jsonl")).expect("recording");
            let mut lines = text.lines().map(|l| serde_json::from_str::<serde_json::Value>(l).expect("a JSON line"));
            let header = lines.next().expect("header");
            assert_eq!(header["format"], 1);
            assert_eq!(header["scrubbed"], true);

            let (mut events, mut messages, mut stored, mut deletes, mut removed) = (0, 0, 0, 0, 0);
            for line in lines {
                events += 1;
                let data = &line["data"];
                assert_ne!(data["dropped"], true, "a record was dropped");
                match line["kind"].as_str().expect("kind") {
                    "Messages" => {
                        for m in data["messages"].as_array().expect("messages") {
                            messages += 1;
                            let proto = base64::engine::general_purpose::STANDARD
                                .decode(m["message"].as_str().expect("message"))
                                .expect("base64");
                            let message = whatsapp_rust::waproto::codec::message_decode(&proto).expect("decodes");
                            let extracted = extract_full_media_info(&message);
                            if message.protocol_message.is_set() || (extracted.text.is_empty() && extracted.media_type == "text") {
                                continue;
                            }
                            let source = &m["info"]["source"];
                            let chat = address(&source["chat"]);
                            let mut native = test_outgoing(m["info"]["id"].as_str().expect("id"), 3, 1_000 + events);
                            native.chatId = chat.clone();
                            native.isOutgoing = source["is_from_me"].as_bool().expect("is_from_me");
                            native.text = extracted.text;
                            native.mediaType = extracted.media_type.to_string();
                            MESSAGES.lock_or_recover().get_or_insert_with(HashMap::new).entry(chat).or_default().push(native);
                            stored += 1;
                        }
                    }
                    "HistorySync" => {
                        let raw = std::fs::read(run.path().join(data["file"].as_str().expect("file"))).expect("chunk");
                        whatsapp_rust::waproto::codec::history_sync_decode(&raw).expect("the chunk decodes");
                    }
                    "DeleteMessageForMeUpdate" => {
                        deletes += 1;
                        let (chat, id) = (address(&data["chat_jid"]), data["message_id"].as_str().expect("id"));
                        let had = stored_ids(&chat).iter().any(|s| s == id);
                        deleted_for_me::on_remote(&chat, id, data["from_me"].as_bool().expect("from_me"));
                        assert!(!stored_ids(&chat).iter().any(|s| s == id), "a deleted message is still stored");
                        assert!(deleted_for_me::contains(id));
                        removed += usize::from(had);
                    }
                    _ => {}
                }
            }
            assert_eq!(deleted_events().len(), deletes);
            println!(
                "recording: {events} events, {messages} messages ({stored} stored), {deletes} deletes ({removed} of a stored message)"
            );
        }
    }
}
