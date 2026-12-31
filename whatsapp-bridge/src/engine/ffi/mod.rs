//! The new core's exports to the app (plan-09 stages C1 and C2; the open chat's are in `messages.rs`). They follow the bridge's conventions
//! (plan-02): every export runs inside `ffi_guard`, checks and copies its arguments on the calling
//! thread, and answers a request through the completion callback, exactly once. Events (the
//! connection and the store's revision) go through the bridge's batched event stream.
//!
//! One engine runs one account. `pe_create` makes it, `pe_start` opens the account in a folder and
//! connects, the queries read the store, `pe_shut_down` closes it, and `pe_destroy` frees it.
//! `pe_forget` deletes the account's files after the phone removed this device.

mod account;
mod changes;
mod media_sending;
mod message_rows;
mod messages;
mod rows;
mod sending;
#[cfg(test)]
mod tests;

use super::query::chats::{self, Folder, Place};
use super::session::Network;
use crate::{
    Completion, LockOrRecover, WA_ERR_BUSY, WA_ERR_INVALID_ARGUMENT, WA_ERR_IO, WA_ERR_NO_CLIENT, WA_ERR_PANIC, WA_OK,
    ffi_guard, spawn_request,
};
use account::{Engine, Running, Slot, folder_path, forget, start};
#[cfg(test)]
pub(super) use account::forget as forget_account;
use std::ffi::{c_char, c_int, c_void};
use std::sync::Arc;
use std::time::Duration;

mod forwarding;
mod members;

/// The version of the `pe_` exports and their JSON. The app refuses another one (ARCH-FFI-13).
// 2: `archivedUnread` in `pe_unread` (C1 retest). 3: the open chat's exports and `firstName` (C2).
// 4: `pe_download` and `pe_cancel_download` (C3a). 5: `pe_network` (C3a retest) and C3b's exports.
// 6: `again` in `pe_download` (C3b retest 3). 7: `pe_frame_kept` (plan-09 performance, 2026-12-23).
// 8: `pe_person_picture` and `pe_chat` (C3c). 9: sending (D1): `pe_send_text`, `pe_unsent`,
// `pe_save_draft`, a chat's `writing` and an opened chat's `draft`. 10: replies and listed drafts
// (D2): `quoted` in `pe_send_text` and `pe_save_draft`, `leaving` in `pe_save_draft`, a chat's
// `draft`, an opened chat's `draftQuoted`. 11: typing and link previews (D2 part 2): `pe_present`,
// `pe_typing`, the `engineTyping` event, and a link's preview in `pe_send_text`. 12: changes to a
// message (D2b): `pe_react`, `pe_edit`, `pe_delete`, `pe_undo_delete`, `pe_star`, `pe_pin`, `pe_unpin`,
// the `engineRefused` event, a message's `pending`, and an opened chat's `pins`, `admin`, `canPin`
// and `editLimitS` (`pins` in changes too). 13: `pe_message_info` (D3).
// 14: sending files (D4b): `pe_send_media`, `pe_new_album`, `pe_cancel_upload`, `pe_media_limits`,
// and a file's `uploading` in a message's `media`. 15: whole albums pinned (joined-build test):
// `pe_pin_album`, and a pin's `album`. 16: notifications (D5a, D5b): the `engineIncoming` event with
// reactions, and `pe_sending`; forwarding (D5c): `pe_forward`; Add to group (D6): `pe_is_member` and
// `pe_add_member` (built as 15 in people11-d7, renumbered when joined); the forward picker's
// `pe_frequent_chats` (fix 5). 17: a photo's or video's bubble before its copies (d9 retest):
// `pe_start_media` and `pe_media_ready`; a whole grid's reaction, `pe_react_album`; message info's `hd`.
// 18: chat changes from the PC (E1): `pe_mute`, and `engineRefused`'s "mute" and "unmute" with message 0.
// 19: Keep and Unkeep on a disappearing message (E2): `pe_keep`, and `engineRefused`'s "keep" and "unkeep".
// 20: an HD copy made after its message went on its way (31 Dec): `pe_hd_ready`.
// 21: older messages from the phone on a click (E3): `pe_request_older`.
pub const PE_ABI_VERSION: u32 = 21;

/// Chats or messages one page may ask for.
const MAX_PAGE: c_int = 500;

/// How long `pe_destroy` waits for the engine's threads.
const STOPPING: Duration = Duration::from_secs(2);

/// SAFETY: `engine` must be null or a pointer from `pe_create` that `pe_destroy` hasn't freed. C#
/// guarantees it with a SafeHandle that holds a reference during every call.
unsafe fn engine<'a>(engine: *mut c_void) -> Option<&'a Engine> {
    (!engine.is_null()).then(|| unsafe { &*(engine as *const Engine) })
}

fn folder_of(value: c_int) -> Option<Folder> {
    match value {
        1 => Some(Folder::Chats),
        2 => Some(Folder::Archived),
        3 => Some(Folder::Locked),
        _ => None,
    }
}

/// Returns `PE_ABI_VERSION`. Safe to call before any other export.
#[unsafe(no_mangle)]
pub extern "C" fn pe_abi_version() -> u32 {
    PE_ABI_VERSION
}

/// Makes an engine, with its own threads. Null if they can't be made.
#[unsafe(no_mangle)]
pub extern "C" fn pe_create() -> *mut c_void {
    ffi_guard("pe_create", std::ptr::null_mut(), || {
        let Ok(runtime) = tokio::runtime::Builder::new_multi_thread().thread_name("people-engine").enable_all().build()
        else {
            return std::ptr::null_mut();
        };
        let engine = Engine { runtime, slot: Arc::default() };
        Box::into_raw(Box::new(engine)) as *mut c_void
    })
}

/// Opens the account in `folder` (an absolute path; made if it isn't there) and connects. The
/// completion says whether the store opened: `WA_ERR_KEY_LOST` means this PC has to be linked
/// again, `WA_ERR_TOO_NEW` that a newer People made it. After that, events tell the rest.
///
/// SAFETY: see `engine`; `folder` is null or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_start(engine: *mut c_void, folder: *const c_char, request_id: u64) -> c_int {
    ffi_guard("pe_start", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let Some(folder) = (unsafe { folder_path(folder) }) else { return WA_ERR_INVALID_ARGUMENT };
        if std::fs::create_dir_all(&folder).is_err() {
            return WA_ERR_IO;
        }
        let mut slot = engine.slot.lock_or_recover();
        if !matches!(*slot, Slot::Idle) {
            return WA_ERR_BUSY;
        }
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        *slot = Slot::Starting;
        drop(slot);
        spawn_request(&engine.runtime, completion, start(folder, Network::real(), engine.slot.clone()));
        WA_OK
    })
}

/// A page of chats in `folder` (1 chat list, 2 archived, 3 locked): pinned first, then the newest.
/// With `has_after`, the chats after the one at (`pinned_ts_ms`, `last_ts_ms`, `chat_id`).
///
/// SAFETY: see `engine`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_chat_page(
    engine: *mut c_void,
    folder: c_int,
    has_after: c_int,
    pinned_ts_ms: i64,
    last_ts_ms: i64,
    chat_id: i64,
    count: c_int,
    request_id: u64,
) -> c_int {
    ffi_guard("pe_chat_page", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let (Some(folder), 1..=MAX_PAGE) = (folder_of(folder), count) else { return WA_ERR_INVALID_ARGUMENT };
        let after = (has_after != 0).then_some(Place { pinned_ts_ms, last_ts_ms, id: chat_id });
        engine.read(request_id, move |c| {
            let rev = chats::rev(c)?;
            Ok(rows::page(rev, &chats::page(c, folder, after, i64::from(count))?))
        })
    })
}

/// One chat by its ID, in any folder (C3c: a contact card's "Message" opens a chat that isn't loaded
/// in the list, archived ones too): `{rev, chats}` as a page, with that chat, or the one it became part
/// of, or none.
///
/// SAFETY: see `engine`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_chat(engine: *mut c_void, chat: i64, request_id: u64) -> c_int {
    ffi_guard("pe_chat", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        if chat <= 0 {
            return WA_ERR_INVALID_ARGUMENT;
        }
        engine.read(request_id, move |c| {
            let rev = chats::rev(c)?;
            Ok(rows::page(rev, chats::by_id(c, chat)?.as_slice()))
        })
    })
}

/// Everything that changed after `rev`, and the revision to ask from next time.
///
/// SAFETY: see `engine`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_changes(engine: *mut c_void, rev: i64, request_id: u64) -> c_int {
    ffi_guard("pe_changes", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        if rev < 0 {
            return WA_ERR_INVALID_ARGUMENT;
        }
        engine.read(request_id, move |c| {
            let changes = chats::changes(c, rev)?;
            Ok(rows::changes(&changes, chats::history_waiting(c)?))
        })
    })
}

/// What is unread in the chat list, for the badges (UX-NOTIF-12), how many chats are archived, and
/// how many of those have something unread (the Archived row's number).
///
/// SAFETY: see `engine`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_unread(engine: *mut c_void, request_id: u64) -> c_int {
    ffi_guard("pe_unread", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let now_ms = super::ingest::now_ms();
        engine.read(request_id, move |c| {
            let archived = (chats::count(c, Folder::Archived)?, chats::count_unread(c, Folder::Archived)?);
            Ok(rows::unread(chats::unread(c, now_ms)?, archived.0, archived.1))
        })
    })
}

/// The user's messages and changes still on their way to WhatsApp, which go at the next start: for
/// the question before quitting (`UX-NOTIF-15`, D5b).
///
/// SAFETY: see `engine`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_sending(engine: *mut c_void, request_id: u64) -> c_int {
    ffi_guard("pe_sending", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        engine.read(request_id, move |c| {
            let (messages, changes, preparing) = crate::engine::query::sending::sending(c)?;
            Ok(serde_json::json!({ "messages": messages, "changes": changes, "preparing": preparing }).to_string())
        })
    })
}

/// Tries to connect now instead of at the next try: the network is back, or the PC woke up.
///
/// SAFETY: see `engine`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_reconnect_now(engine: *mut c_void) -> c_int {
    ffi_guard("pe_reconnect_now", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        match engine.slot.lock_or_recover().running() {
            Some(running) => {
                running.session.reconnect_now();
                WA_OK
            }
            None => WA_ERR_NO_CLIENT,
        }
    })
}

/// Windows' network changed: `has_network` 0 when this PC has none at all (downloads end at once and
/// the connection is dropped), else 1 (connect now if not connected, or check the connection).
/// Returns at once; the work runs on the engine's threads.
///
/// SAFETY: see `engine`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_network(engine: *mut c_void, has_network: c_int) -> c_int {
    ffi_guard("pe_network", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let change = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.network_changed(has_network != 0),
            None => return WA_ERR_NO_CLIENT,
        };
        engine.runtime.spawn(change);
        WA_OK
    })
}

/// Disconnects, stores what has come and closes the files. Completes also when nothing ran.
///
/// SAFETY: see `engine`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_shut_down(engine: *mut c_void, request_id: u64) -> c_int {
    ffi_guard("pe_shut_down", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let mut slot = engine.slot.lock_or_recover();
        if matches!(*slot, Slot::Starting) {
            return WA_ERR_BUSY;
        }
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        let running = std::mem::take(&mut *slot);
        drop(slot);
        spawn_request(&engine.runtime, completion, async move {
            if let Slot::Running(Running { session, telling, .. }) = running {
                session.shut_down().await;
                telling.abort();
            }
            Ok(String::new())
        });
        WA_OK
    })
}

/// Deletes the account's files in `folder`, after the phone removed this device (`SEC-DATA-04`).
/// Only while nothing runs: `WA_ERR_BUSY` otherwise. The next `pe_start` shows a new code.
///
/// SAFETY: see `engine`; `folder` is null or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_forget(engine: *mut c_void, folder: *const c_char, request_id: u64) -> c_int {
    ffi_guard("pe_forget", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let Some(folder) = (unsafe { folder_path(folder) }) else { return WA_ERR_INVALID_ARGUMENT };
        // Held until the files are gone, so that no start opens them meanwhile.
        let slot = engine.slot.lock_or_recover();
        if !matches!(*slot, Slot::Idle) {
            return WA_ERR_BUSY;
        }
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        let result = forget(&folder, account::ENTROPY);
        drop(slot);
        spawn_request(&engine.runtime, completion, async move { result });
        WA_OK
    })
}

/// Frees the engine. Call `pe_shut_down` first and wait for it: whatever still runs is ended here.
///
/// SAFETY: `engine` is null or a pointer from `pe_create`, passed here once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_destroy(engine: *mut c_void) {
    ffi_guard("pe_destroy", (), || {
        if engine.is_null() {
            return;
        }
        let engine = unsafe { Box::from_raw(engine as *mut Engine) };
        let Engine { runtime, slot } = *engine;
        drop(std::mem::take(&mut *slot.lock_or_recover()));
        runtime.shutdown_timeout(STOPPING);
    })
}
