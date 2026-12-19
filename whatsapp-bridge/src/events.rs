//! One batched event stream from the bridge to C# (plan-02 stage 2a).
//!
//! Every event the bridge reports (new or changed messages, chat list changes, reads,
//! history chunks, connection state, avatars, progress, pairing) is encoded as one JSON
//! object at the moment it happens and queued here. A single `wa-events` thread hands the
//! queue to C# in batches: a JSON array of events, flushed `BATCH_WINDOW` after the first
//! queued event, or sooner when a batch is full. C# copies the bytes and returns, so the
//! callback never runs C# work on a bridge thread.
//!
//! Rules:
//! * Events keep their order. Progress events are the exception: only the latest one per
//!   key is kept, and they go at the end of a batch (they are droppable by design).
//! * No lock is held while the callback runs (ARCH-FFI-15).
//! * The batch is borrowed for the duration of the callback only; C# copies it.
//! * The encoding lives in `encode_*` and `batch_json` only, so a binary format can replace
//!   JSON later without touching the callers (Ashish, 2026-12-09: JSON for now, measured).

use serde::Serialize;
use std::collections::HashMap;
use std::ffi::c_void;
use std::sync::{Condvar, LazyLock, Mutex};
use std::time::{Duration, Instant};

/// `void (*)(void* user_data, const uint8_t* batch, size_t len)`. `batch` is UTF-8 JSON (an
/// array of event objects), valid only during the call.
pub type EventCallback = extern "C" fn(user_data: *mut c_void, batch: *const u8, len: usize);

/// How long the flusher waits after the first queued event before it delivers the batch.
pub const BATCH_WINDOW: Duration = Duration::from_millis(16);
/// Most events in one batch.
pub const MAX_BATCH_EVENTS: usize = 256;
/// Most bytes in one batch (a single larger event still goes, alone).
pub const MAX_BATCH_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Copy)]
struct Sink {
    callback: EventCallback,
    user_data: usize,
}

#[derive(Default)]
struct Queue {
    events: std::collections::VecDeque<String>,
    bytes: usize,
    /// Latest progress event per key, in first-seen order.
    progress: HashMap<String, String>,
    progress_order: Vec<String>,
    /// The flusher has taken a batch and C# hasn't returned from it yet.
    delivering: bool,
}

impl Queue {
    fn is_empty(&self) -> bool {
        self.events.is_empty() && self.progress.is_empty()
    }

    fn is_full(&self) -> bool {
        self.events.len() + self.progress.len() >= MAX_BATCH_EVENTS || self.bytes >= MAX_BATCH_BYTES
    }

    /// Takes the next batch: events in order up to the size limits, then every pending
    /// progress event.
    fn take_batch(&mut self) -> Vec<String> {
        let mut batch = Vec::new();
        let mut bytes = 0usize;
        while let Some(next) = self.events.front() {
            if !batch.is_empty() && (batch.len() >= MAX_BATCH_EVENTS || bytes + next.len() > MAX_BATCH_BYTES) {
                break;
            }
            let event = self.events.pop_front().unwrap_or_default();
            bytes += event.len();
            self.bytes = self.bytes.saturating_sub(event.len());
            batch.push(event);
        }
        if self.events.is_empty() {
            self.bytes = 0;
        }
        for key in self.progress_order.drain(..) {
            if let Some(event) = self.progress.remove(&key) {
                batch.push(event);
            }
        }
        batch
    }
}

static SINK: Mutex<Option<Sink>> = Mutex::new(None);
static QUEUE: LazyLock<(Mutex<Queue>, Condvar)> = LazyLock::new(|| (Mutex::new(Queue::default()), Condvar::new()));
static FLUSHER: std::sync::Once = std::sync::Once::new();

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// Sets (or, with `None`, clears) the event callback and starts the flusher thread once.
pub fn register(callback: Option<EventCallback>, user_data: *mut c_void) {
    *lock(&SINK) = callback.map(|callback| Sink { callback, user_data: user_data as usize });
    if callback.is_none() {
        let (queue, _) = &*QUEUE;
        *lock(queue) = Queue::default();
        return;
    }
    FLUSHER.call_once(|| {
        let spawned = std::thread::Builder::new()
            .name("wa-events".to_string())
            .spawn(flush_loop);
        if spawned.is_err() {
            crate::bridge_log(crate::BRIDGE_LOG_ERROR, "wa-events: could not start the event thread");
        }
    });
}

fn is_registered() -> bool {
    lock(&SINK).is_some()
}

/// Queues one encoded event. Dropped when no callback is registered, as the old
/// per-kind callbacks did.
pub fn push_encoded(event: String) {
    if !is_registered() {
        return;
    }
    let (queue, wake) = &*QUEUE;
    let mut q = lock(queue);
    q.bytes += event.len();
    q.events.push_back(event);
    wake.notify_one();
}

/// Queues a progress event, replacing any pending one with the same key.
pub fn push_progress(key: String, event: String) {
    if !is_registered() {
        return;
    }
    let (queue, wake) = &*QUEUE;
    let mut q = lock(queue);
    if q.progress.insert(key.clone(), event).is_none() {
        q.progress_order.push(key);
    }
    wake.notify_one();
}

fn flush_loop() {
    loop {
        let batch = {
            let (queue, wake) = &*QUEUE;
            let mut q = lock(queue);
            while q.is_empty() {
                q = wake.wait(q).unwrap_or_else(|p| p.into_inner());
            }
            let deadline = Instant::now() + BATCH_WINDOW;
            while !q.is_full() {
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                q = wake.wait_timeout(q, deadline - now).unwrap_or_else(|p| p.into_inner()).0;
            }
            q.delivering = true;
            q.take_batch()
        };
        if batch.is_empty() {
            lock(&QUEUE.0).delivering = false;
            continue;
        }
        let sink = *lock(&SINK);
        if let Some(sink) = sink {
            let json = batch_json(&batch);
            // A panic here must not end the thread, or every later event would be lost.
            let delivered = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                (sink.callback)(sink.user_data as *mut c_void, json.as_ptr(), json.len());
            }));
            if delivered.is_err() {
                crate::bridge_log(crate::BRIDGE_LOG_ERROR, "wa-events: panic while delivering a batch");
            }
        }
        lock(&QUEUE.0).delivering = false;
    }
}

/// Waits until every event queued so far has reached C# (quit). Blocks the calling thread for at
/// most `limit`; false when events were still waiting then.
pub fn wait_until_delivered(limit: Duration) -> bool {
    let deadline = Instant::now() + limit;
    loop {
        {
            let q = lock(&QUEUE.0);
            if q.is_empty() && !q.delivering {
                return true;
            }
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Joins encoded events into one JSON array.
pub fn batch_json(events: &[String]) -> String {
    let len = events.iter().map(|e| e.len() + 1).sum::<usize>() + 2;
    let mut out = String::with_capacity(len);
    out.push('[');
    for (i, event) in events.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(event);
    }
    out.push(']');
    out
}

/// Events with a fixed shape. Messages and chat list changes carry bridge structs and are
/// encoded by `encode_message_json` and `encode_chats_changed`.
#[derive(Serialize)]
#[serde(tag = "type", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum BridgeEvent<'a> {
    /// Initial sync progress, 0 to 100, or -1 when the sync stopped with an error.
    SyncProgress { percent: i32 },
    /// The user read a chat on another device.
    ChatRead { chat_id: &'a str },
    /// The user deleted this message for themselves, on another device or here. Sent whether or
    /// not the bridge still had the message (ABI 10).
    MessageDeleted { chat_id: &'a str, message_id: &'a str },
    /// Messages were added to this chat by history sync or a name backfill.
    HistoryChunk { chat_id: &'a str },
    /// 1 connected, 0 reconnecting, -1 failed or logged out.
    ConnectionState { state: i32 },
    /// A chat's avatar changed; `url` is empty when it was removed.
    PictureUpdated { chat_id: &'a str, url: &'a str },
    /// Bytes written so far for a media download.
    DownloadProgress { message_id: &'a str, written: i64, total: i64 },
    /// A media upload's progress (plan-02 stage 2b): `phase` is `preparing`, `uploading` (`done`
    /// of `total` bytes sent), `uploaded` (the server has the file) or `stopped`.
    UploadProgress { message_id: &'a str, phase: &'a str, done: i64, total: i64 },
    /// A pairing QR code to show.
    Qr { code: &'a str },
    /// The client connected with a valid session.
    Authenticated,
    /// A fatal connection error (developer-facing text, no message content).
    Error { message: &'a str },
}

pub fn encode(event: &BridgeEvent<'_>) -> Option<String> {
    serde_json::to_string(event).ok()
}

pub fn push(event: BridgeEvent<'_>) {
    if let Some(encoded) = encode(&event) {
        push_encoded(encoded);
    }
}

/// Coalesced: only the latest progress per message reaches C#.
pub fn push_download_progress(message_id: &str, written: i64, total: i64) {
    if !is_registered() {
        return;
    }
    if let Some(encoded) = encode(&BridgeEvent::DownloadProgress { message_id, written, total }) {
        push_progress(format!("download:{message_id}"), encoded);
    }
}

/// Byte counts (`uploading`) are coalesced like download progress, so only the latest per
/// message reaches C#. The other phases are queued in order and never dropped, and each one
/// drops that message's byte count still waiting, which belongs to the attempt it ends or
/// follows. A count the upload thread reports just after its attempt ended can still arrive
/// after `stopped`; C# ignores it until the next `preparing`.
pub fn push_upload_progress(message_id: &str, phase: &str, done: i64, total: i64) {
    if !is_registered() {
        return;
    }
    let Some(encoded) = encode(&BridgeEvent::UploadProgress { message_id, phase, done, total }) else { return };
    let key = format!("upload:{message_id}");
    if phase == "uploading" {
        push_progress(key, encoded);
        return;
    }
    let (queue, wake) = &*QUEUE;
    let mut q = lock(queue);
    if q.progress.remove(&key).is_some() {
        q.progress_order.retain(|k| k != &key);
    }
    q.bytes += encoded.len();
    q.events.push_back(encoded);
    wake.notify_one();
}

/// Wraps an already serialized `NativeMessage` as a `message` event.
pub fn encode_message_json(message_json: &str) -> String {
    format!("{{\"type\":\"message\",\"message\":{message_json}}}")
}

/// A chat list change: `chats` are serialized `NativeChat` objects that changed since the
/// last event, `removed` the IDs that left the list. A long list is split into several
/// events; `more` is true on all but the last. `full` (on every part) means the parts together
/// are the complete list (the first change after a reset), so C# drops any chat they don't
/// contain once the last part arrives.
pub fn encode_chats_changed(chats: &[&str], removed: &[String], full: bool, more: bool) -> String {
    let removed_json = serde_json::to_string(removed).unwrap_or_else(|_| "[]".to_string());
    let mut out = String::with_capacity(chats.iter().map(|c| c.len() + 1).sum::<usize>() + removed_json.len() + 80);
    out.push_str("{\"type\":\"chatsChanged\",\"full\":");
    out.push_str(if full { "true" } else { "false" });
    out.push_str(",\"more\":");
    out.push_str(if more { "true" } else { "false" });
    out.push_str(",\"chats\":[");
    for (i, chat) in chats.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(chat);
    }
    out.push_str("],\"removed\":");
    out.push_str(&removed_json);
    out.push('}');
    out
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// The event stream is process-wide, so its tests take this lock.
    pub(crate) static EVENT_TEST_LOCK: Mutex<()> = Mutex::new(());
    static BATCHES: Mutex<Vec<String>> = Mutex::new(Vec::new());
    static CALLS: AtomicUsize = AtomicUsize::new(0);

    extern "C" fn collect(user_data: *mut c_void, batch: *const u8, len: usize) {
        assert_eq!(user_data as usize, 0x5eed);
        let bytes = unsafe { std::slice::from_raw_parts(batch, len) };
        lock(&BATCHES).push(String::from_utf8(bytes.to_vec()).expect("utf-8"));
        CALLS.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn start_collecting() -> std::sync::MutexGuard<'static, ()> {
        let guard = lock(&EVENT_TEST_LOCK);
        register(None, std::ptr::null_mut());
        lock(&BATCHES).clear();
        register(Some(collect), 0x5eed as *mut c_void);
        guard
    }

    pub(crate) fn collected_events(expected: usize) -> Vec<serde_json::Value> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let events: Vec<serde_json::Value> = lock(&BATCHES)
                .iter()
                .flat_map(|b| serde_json::from_str::<Vec<serde_json::Value>>(b).expect("batch is a JSON array"))
                .collect();
            if events.len() >= expected || Instant::now() > deadline {
                return events;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn events_arrive_in_order_in_few_batches() {
        let _g = start_collecting();
        let calls_before = CALLS.load(Ordering::SeqCst);
        for i in 0..50 {
            push(BridgeEvent::SyncProgress { percent: i });
        }
        push(BridgeEvent::ChatRead { chat_id: "123@s.whatsapp.net" });
        let events = collected_events(51);
        assert_eq!(events.len(), 51);
        for (i, e) in events.iter().take(50).enumerate() {
            assert_eq!(e["type"], "syncProgress");
            assert_eq!(e["percent"], i as i64);
        }
        assert_eq!(events[50]["type"], "chatRead");
        assert_eq!(events[50]["chatId"], "123@s.whatsapp.net");
        // 51 events pushed within one window must not mean 51 calls into C#.
        assert!(CALLS.load(Ordering::SeqCst) - calls_before <= 3);
        register(None, std::ptr::null_mut());
    }

    #[test]
    fn waiting_for_delivery_returns_once_csharp_has_every_event() {
        let _g = start_collecting();
        for i in 0..(MAX_BATCH_EVENTS as i32 * 3) {
            push(BridgeEvent::SyncProgress { percent: i });
        }
        assert!(wait_until_delivered(Duration::from_secs(5)));
        let received: usize = lock(&BATCHES)
            .iter()
            .map(|b| serde_json::from_str::<Vec<serde_json::Value>>(b).expect("batch is a JSON array").len())
            .sum();
        assert_eq!(received, MAX_BATCH_EVENTS * 3);
        register(None, std::ptr::null_mut());
    }

    #[test]
    fn progress_is_coalesced_to_the_latest_value() {
        let _g = start_collecting();
        // The three pushes take microseconds, well inside one 16 ms batch window.
        for written in [10, 20, 30] {
            push_download_progress("ABC", written, 30);
        }
        push(BridgeEvent::ConnectionState { state: 1 });
        let events = collected_events(2);
        let progress: Vec<_> = events.iter().filter(|e| e["type"] == "downloadProgress").collect();
        assert!(!progress.is_empty());
        assert_eq!(progress.last().expect("progress")["written"], 30);
        assert!(progress.len() < 3, "progress events were not coalesced");
        assert!(events.iter().any(|e| e["type"] == "connectionState" && e["state"] == 1));
        register(None, std::ptr::null_mut());
    }

    #[test]
    fn upload_phases_are_never_coalesced_and_byte_counts_are() {
        let _g = start_collecting();
        push_upload_progress("UP1", "preparing", 0, 100);
        push_upload_progress("UP1", "uploading", 10, 100);
        push_upload_progress("UP1", "uploading", 20, 100);
        push_upload_progress("UP1", "stopped", 20, 100);
        push_upload_progress("UP1", "preparing", 0, 100);
        push_upload_progress("UP1", "uploading", 30, 100);
        let events = collected_events(4);
        let phases: Vec<(String, i64)> = events
            .iter()
            .filter(|e| e["type"] == "uploadProgress")
            .map(|e| (e["phase"].as_str().unwrap_or_default().to_string(), e["done"].as_i64().unwrap_or(-1)))
            .collect();
        // Every phase change arrives, in order. The first attempt's byte counts went with its
        // `stopped`; only the latest count of the second attempt follows.
        assert_eq!(
            phases,
            [
                ("preparing".to_string(), 0),
                ("stopped".to_string(), 20),
                ("preparing".to_string(), 0),
                ("uploading".to_string(), 30)
            ]
        );
        register(None, std::ptr::null_mut());
    }

    #[test]
    fn events_without_a_callback_are_dropped() {
        let _g = lock(&EVENT_TEST_LOCK);
        register(None, std::ptr::null_mut());
        push(BridgeEvent::Authenticated);
        let (queue, _) = &*QUEUE;
        assert!(lock(queue).is_empty());
    }

    #[test]
    fn a_full_batch_is_split_by_size() {
        let mut q = Queue::default();
        for _ in 0..(MAX_BATCH_EVENTS + 10) {
            q.bytes += 2;
            q.events.push_back("{}".to_string());
        }
        assert_eq!(q.take_batch().len(), MAX_BATCH_EVENTS);
        assert_eq!(q.take_batch().len(), 10);
        let big = "x".repeat(MAX_BATCH_BYTES);
        q.events.push_back(big.clone());
        q.events.push_back("{}".to_string());
        assert_eq!(q.take_batch().len(), 1, "an oversized event goes alone");
        assert_eq!(q.take_batch().len(), 1);
    }

    #[test]
    fn encodings_are_valid_json() {
        let msg = encode_message_json("{\"id\":\"A1\",\"text\":\"hi \\\"there\\\"\"}");
        let v: serde_json::Value = serde_json::from_str(&msg).expect("message event");
        assert_eq!(v["type"], "message");
        assert_eq!(v["message"]["id"], "A1");

        let chats = encode_chats_changed(&["{\"id\":\"1\"}", "{\"id\":\"2\"}"], &["gone\"id".to_string()], true, false);
        let v: serde_json::Value = serde_json::from_str(&chats).expect("chats event");
        assert_eq!(v["type"], "chatsChanged");
        assert_eq!(v["full"], true);
        assert_eq!(v["more"], false);
        assert_eq!(v["chats"].as_array().expect("chats").len(), 2);
        assert_eq!(v["removed"][0], "gone\"id");

        let all = [
            encode(&BridgeEvent::PictureUpdated { chat_id: "1", url: "" }),
            encode(&BridgeEvent::Qr { code: "2@abc,def" }),
            encode(&BridgeEvent::Authenticated),
            encode(&BridgeEvent::Error { message: "x" }),
            encode(&BridgeEvent::HistoryChunk { chat_id: "g@g.us" }),
            encode(&BridgeEvent::DownloadProgress { message_id: "M", written: 1, total: 2 }),
            encode(&BridgeEvent::UploadProgress { message_id: "U", phase: "uploading", done: 3, total: 4 }),
            encode(&BridgeEvent::MessageDeleted { chat_id: "g@g.us", message_id: "D" }),
        ];
        let batch: Vec<String> = all.into_iter().map(|e| e.expect("encodes")).collect();
        let parsed: Vec<serde_json::Value> = serde_json::from_str(&batch_json(&batch)).expect("batch");
        let types: Vec<&str> = parsed.iter().map(|e| e["type"].as_str().expect("type")).collect();
        assert_eq!(
            types,
            [
                "pictureUpdated",
                "qr",
                "authenticated",
                "error",
                "historyChunk",
                "downloadProgress",
                "uploadProgress",
                "messageDeleted"
            ]
        );
        assert_eq!(parsed[0]["chatId"], "1");
        assert_eq!(parsed[5]["messageId"], "M");
        assert_eq!(parsed[6]["messageId"], "U");
        assert_eq!(parsed[6]["phase"], "uploading");
        assert_eq!(parsed[6]["done"], 3);
        assert_eq!(parsed[6]["total"], 4);
        assert_eq!(parsed[7]["chatId"], "g@g.us");
        assert_eq!(parsed[7]["messageId"], "D");
        // The type tag comes first, which the C# polymorphic reader relies on.
        assert!(batch.iter().all(|e| e.starts_with("{\"type\":")));
    }
}
