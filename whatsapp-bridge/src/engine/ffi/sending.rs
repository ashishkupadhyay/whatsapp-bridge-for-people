//! Sending's exports (plan-09 stage D1): a text, "Try again" and "Delete" on one that wasn't sent,
//! and the message box's draft. The same conventions as `mod.rs`: the arguments are checked and
//! copied here, and the answer comes through the completion, once. Nothing of the text is logged.

use super::account::failed;
use super::engine;
use super::message_rows as rows;
use crate::engine::sends::{self, Refused};
use crate::{
    Completion, LockOrRecover, WA_ERR_INVALID_ARGUMENT, WA_ERR_NO_CLIENT, WA_ERR_NOT_FOUND, WA_ERR_PANIC, WA_ERR_REMOTE,
    WA_ERR_TOO_LARGE, WA_OK, ffi_guard, owned_str, spawn_request,
};
use serde_json::json;
use std::ffi::{c_char, c_int, c_void};

/// The text of `text` as it is stored (`sends::clean_text`), or the status that refuses it: none,
/// not UTF-8, only spaces and control characters, or too long.
unsafe fn text_of(text: *const c_char, most: usize, empty_ok: bool) -> Result<String, c_int> {
    let text = sends::clean_text(&(unsafe { owned_str(text) }).ok_or(WA_ERR_INVALID_ARGUMENT)?);
    if !empty_ok && text.trim().is_empty() {
        return Err(WA_ERR_INVALID_ARGUMENT);
    }
    if text.chars().count() > most {
        return Err(WA_ERR_TOO_LARGE);
    }
    Ok(text)
}

/// The user sent `text` (UTF-8) in `chat`, answering message `quoted` (0: none; D2): stored at once,
/// and sent while the connection is up, as `{"id": …}`, the message's ID. `WA_ERR_NOT_FOUND`: no such
/// chat; `WA_ERR_REMOTE`: the user can't write there (the chat row's `writing`); `WA_ERR_TOO_LARGE`:
/// longer than WhatsApp takes. A `quoted` that went meanwhile is left out.
///
/// SAFETY: see `engine` in `mod.rs`; `text` is null or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_send_text(engine: *mut c_void, chat: i64, text: *const c_char, quoted: i64, request_id: u64) -> c_int {
    ffi_guard("pe_send_text", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        if chat <= 0 || quoted < 0 {
            return WA_ERR_INVALID_ARGUMENT;
        }
        let text = match unsafe { text_of(text, sends::MAX_TEXT_CHARS, false) } {
            Ok(text) => text,
            Err(status) => return status,
        };
        let sending = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.send_text(chat, text, (quoted > 0).then_some(quoted)),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move {
            match sending.await {
                Ok(Ok(id)) => Ok(json!({ "id": id }).to_string()),
                Ok(Err(Refused::NoChat)) => Err(WA_ERR_NOT_FOUND),
                Ok(Err(Refused::CantWrite)) => Err(WA_ERR_REMOTE),
                Err(error) => Err(failed(error)),
            }
        });
        WA_OK
    })
}

/// "Try again" (`again` 1) or "Delete" (0) on message `id` that wasn't sent (UX-CHAT-29), as
/// `{"marked": …}`; `false`: it isn't such a message.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_unsent(engine: *mut c_void, id: i64, again: c_int, request_id: u64) -> c_int {
    ffi_guard("pe_unsent", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        if id <= 0 || !(0..=1).contains(&again) {
            return WA_ERR_INVALID_ARGUMENT;
        }
        let doing = match engine.slot.lock_or_recover().running() {
            Some(running) if again == 1 => futures_either(running.session.try_again(id)),
            Some(running) => futures_either(running.session.delete_unsent(id)),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move { doing.await.map(rows::marked).map_err(failed) });
        WA_OK
    })
}

/// Either of the two calls, as one type.
fn futures_either(
    doing: impl Future<Output = Result<bool, crate::engine::store::StoreError>> + Send + 'static,
) -> std::pin::Pin<Box<dyn Future<Output = Result<bool, crate::engine::store::StoreError>> + Send>> {
    Box::pin(doing)
}

/// The text left in `chat`'s message box (UX-CHAT-22) and the message its reply bar answers
/// (`quoted`, 0: none; D2); both empty forget it. It comes back with `pe_open_chat` as `draft` and
/// `draftQuoted`. `leaving` 1: the user left the chat, or People closes: the chat list shows it now;
/// 0: a save while typing, which the list doesn't show yet.
///
/// SAFETY: see `engine` in `mod.rs`; `text` is null or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_save_draft(
    engine: *mut c_void,
    chat: i64,
    text: *const c_char,
    quoted: i64,
    leaving: c_int,
    request_id: u64,
) -> c_int {
    ffi_guard("pe_save_draft", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        if chat <= 0 || quoted < 0 || !(0..=1).contains(&leaving) {
            return WA_ERR_INVALID_ARGUMENT;
        }
        let text = match unsafe { text_of(text, sends::MAX_DRAFT_CHARS, true) } {
            Ok(text) => text,
            Err(status) => return status,
        };
        let saving = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.save_draft(chat, text, (quoted > 0).then_some(quoted), leaving == 1),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move { saving.await.map(|()| rows::marked(true)).map_err(failed) });
        WA_OK
    })
}

#[cfg(test)]
mod tests {
    use super::super::{pe_create, pe_destroy};
    use super::*;
    use std::ffi::CString;

    #[test]
    fn the_send_exports_check_their_arguments_first() {
        let text = CString::new("made up").expect("text");
        let spaces = CString::new(" \n ").expect("text");
        let long = CString::new("a".repeat(sends::MAX_TEXT_CHARS + 1)).expect("text");
        let null = std::ptr::null_mut();
        // SAFETY: every pointer is null, a live engine, or a NUL-terminated string that outlives the call.
        unsafe {
            assert_eq!(pe_send_text(null, 1, text.as_ptr(), 0, 1), WA_ERR_NO_CLIENT);
            assert_eq!(pe_unsent(null, 1, 1, 1), WA_ERR_NO_CLIENT);
            assert_eq!(pe_save_draft(null, 1, text.as_ptr(), 0, 0, 1), WA_ERR_NO_CLIENT);
        }
        let engine = pe_create();
        assert!(!engine.is_null());
        unsafe {
            assert_eq!(pe_send_text(engine, 0, text.as_ptr(), 0, 1), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_send_text(engine, 1, std::ptr::null(), 0, 1), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_send_text(engine, 1, spaces.as_ptr(), 0, 1), WA_ERR_INVALID_ARGUMENT, "nothing to send");
            assert_eq!(pe_send_text(engine, 1, long.as_ptr(), 0, 1), WA_ERR_TOO_LARGE);
            assert_eq!(pe_unsent(engine, 0, 1, 1), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_unsent(engine, 1, 2, 1), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_save_draft(engine, 0, text.as_ptr(), 0, 0, 1), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_save_draft(engine, 1, long.as_ptr(), 0, 0, 1), WA_ERR_TOO_LARGE);
            assert_eq!(pe_save_draft(engine, 1, text.as_ptr(), -1, 0, 1), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_save_draft(engine, 1, text.as_ptr(), 0, 2, 1), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_send_text(engine, 1, text.as_ptr(), -1, 1), WA_ERR_INVALID_ARGUMENT);
            // Not started yet; an empty draft is a draft to forget.
            assert_eq!(pe_send_text(engine, 1, text.as_ptr(), 0, 1), WA_ERR_NO_CLIENT);
            assert_eq!(pe_unsent(engine, 1, 0, 1), WA_ERR_NO_CLIENT);
            assert_eq!(pe_save_draft(engine, 1, spaces.as_ptr(), 0, 1, 1), WA_ERR_NO_CLIENT);
            pe_destroy(engine);
        }
    }
}