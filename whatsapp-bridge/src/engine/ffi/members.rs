//! "Add to group" exports (plan-09 D6), and older messages from the phone (E3). The same conventions as
//! `mod.rs`. Nothing of the person or the chat is logged.

use super::account::failed;
use super::engine;
use crate::engine::members;
use crate::{Completion, LockOrRecover, WA_ERR_INVALID_ARGUMENT, WA_ERR_NO_CLIENT, WA_ERR_PANIC, WA_OK, ffi_guard, owned_str, spawn_request};
use serde_json::json;
use std::ffi::{c_char, c_int, c_void};

/// `jid` as a phone number's JID, or `None`.
unsafe fn number_jid(jid: *const c_char) -> Option<String> {
    (unsafe { owned_str(jid) }).filter(|jid| members::is_number_jid(jid))
}

/// Whether the person known by `jid` (a phone number's JID, as a contact card gives it) is in group
/// `chat` now, as `{"member": …}`.
///
/// SAFETY: see `engine` in `mod.rs`; `jid` is a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_is_member(engine: *mut c_void, chat: i64, jid: *const c_char, request_id: u64) -> c_int {
    ffi_guard("pe_is_member", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let Some(jid) = (unsafe { number_jid(jid) }).filter(|_| chat > 0) else { return WA_ERR_INVALID_ARGUMENT };
        let asking = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.is_member(chat, jid),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move {
            asking.await.map(|member| json!({ "member": member }).to_string()).map_err(failed)
        });
        WA_OK
    })
}

/// Asks the phone for the 50 messages before chat `chat`'s oldest one (E3, `UX-CHAT-45`) and answers
/// once they are stored: `{"older": "got" | "none" | "noAnswer" | "waiting" | "tooSoon" | "offline" |
/// "noChat", "added": n}`. "none": the phone has nothing older, and the chat's `historyComplete` is set
/// when the phone said so. Nothing is asked offline or kept for later.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_request_older(engine: *mut c_void, chat: i64, request_id: u64) -> c_int {
    ffi_guard("pe_request_older", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        if chat <= 0 {
            return WA_ERR_INVALID_ARGUMENT;
        }
        let asking = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.request_older(chat),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move {
            let answer = asking.await.map_err(failed)?;
            let added = if let crate::engine::session::older::Answer::Got { added } = answer { added } else { 0 };
            Ok(json!({ "older": answer.name(), "added": added }).to_string())
        });
        WA_OK
    })
}

/// "Add to group": asks WhatsApp to add the person known by `jid` to group `chat`, as
/// `{"added": "done" | "already" | "privacy" | "left" | "full" | "offline" | "notAdmin" | "failed"}`.
/// Nothing is kept for later: offline, nothing is asked.
///
/// SAFETY: see `engine` in `mod.rs`; `jid` is a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_add_member(engine: *mut c_void, chat: i64, jid: *const c_char, request_id: u64) -> c_int {
    ffi_guard("pe_add_member", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let Some(jid) = (unsafe { number_jid(jid) }).filter(|_| chat > 0) else { return WA_ERR_INVALID_ARGUMENT };
        let adding = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.add_member(chat, jid),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move {
            adding.await.map(|added| json!({ "added": added.name() }).to_string()).map_err(failed)
        });
        WA_OK
    })
}