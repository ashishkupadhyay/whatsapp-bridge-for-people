//! Forwarding's exports (plan-09 D5c, UX-CHAT-42): one message to up to five chats, and the chats the
//! picker shows first (fix 5). The same
//! conventions as `mod.rs`: the arguments are checked and copied here, and the answer comes through
//! the completion, once. Nothing of the message is logged.

use super::account::failed;
use super::engine;
use crate::engine::forward::{MOST_CHATS, NotForwarded};
use crate::engine::sends::Refused;
use crate::{
    Completion, LockOrRecover, WA_ERR_INVALID_ARGUMENT, WA_ERR_NO_CLIENT, WA_ERR_NOT_FOUND, WA_ERR_PANIC, WA_ERR_REMOTE, WA_OK,
    ffi_guard, spawn_request,
};
use serde_json::json;
use std::ffi::{c_int, c_void};

/// The user forwarded message `msg` to the `count` chats at `chats`: a new message in each, marked
/// forwarded, stored at once and sent while the connection is up. Answers
/// `{"sent": [{"chat", "id"} or {"chat", "refused": "no_chat" | "cant_write"}]}`, in the order given.
/// `WA_ERR_NOT_FOUND`: no such message; `WA_ERR_REMOTE`: it can't be forwarded (deleted, view-once, a
/// notice, not sent yet, or a kind this core can't send); `WA_ERR_INVALID_ARGUMENT`: no chat, a chat
/// twice, more than five, or more than one for a message forwarded many times.
///
/// SAFETY: see `engine` in `mod.rs`; `chats` is `count` readable `i64`s.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_forward(engine: *mut c_void, msg: i64, chats: *const i64, count: usize, request_id: u64) -> c_int {
    ffi_guard("pe_forward", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        if msg <= 0 || chats.is_null() || !(1..=MOST_CHATS).contains(&count) {
            return WA_ERR_INVALID_ARGUMENT;
        }
        // SAFETY: the caller's promise above; the length is bounded.
        let chats = unsafe { std::slice::from_raw_parts(chats, count) }.to_vec();
        let forwarding = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.forward(msg, chats),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move {
            match forwarding.await {
                Ok(Ok(sent)) => Ok(answer(&sent)),
                Ok(Err(NotForwarded::NoMessage)) => Err(WA_ERR_NOT_FOUND),
                Ok(Err(NotForwarded::CantForward)) => Err(WA_ERR_REMOTE),
                Ok(Err(NotForwarded::Chats)) => Err(WA_ERR_INVALID_ARGUMENT),
                Err(error) => Err(failed(error)),
            }
        });
        WA_OK
    })
}

/// "Frequently contacted" in the forward picker (fix 5): the chats the user wrote to most in the last
/// 30 days, most first, as `{"chats": [id, …]}`, at most five. Only IDs: the picker has the names.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_frequent_chats(engine: *mut c_void, request_id: u64) -> c_int {
    ffi_guard("pe_frequent_chats", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        engine.read(request_id, move |c| {
            let chats = crate::engine::query::frequent::frequent(c, crate::engine::ingest::now_ms())?;
            Ok(json!({ "chats": chats }).to_string())
        })
    })
}

pub(super) fn answer(sent: &[(i64, Result<i64, Refused>)]) -> String {
    let sent: Vec<_> = sent
        .iter()
        .map(|(chat, one)| match one {
            Ok(id) => json!({ "chat": chat, "id": id }),
            Err(Refused::NoChat) => json!({ "chat": chat, "refused": "no_chat" }),
            Err(Refused::CantWrite) => json!({ "chat": chat, "refused": "cant_write" }),
        })
        .collect();
    json!({ "sent": sent }).to_string()
}