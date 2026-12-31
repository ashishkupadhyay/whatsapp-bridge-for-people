//! Changes to a message (plan-09 stage D2b): react, edit, delete for everyone or for me with its
//! Undo, star, pin and unpin, keep and unkeep (E2); and to a chat (E1): mute. Each is stored at once
//! and answers `{"done": …}`
//! (`false`: the message or chat can't take it); it goes while the connection is up, and a refusal
//! comes as an `engineRefused` event (`account.rs`). The same conventions as `mod.rs`. Nothing of the
//! text is logged.

use super::account::failed;
use super::engine;
use super::message_rows as rows;
use crate::engine::batch::Batch;
use crate::engine::{changes, chat_changes, keeps};
use crate::engine::sends::{self, MAX_TEXT_CHARS};
use crate::engine::store::StoreError;
use crate::{
    Completion, LockOrRecover, WA_ERR_INVALID_ARGUMENT, WA_ERR_NO_CLIENT, WA_ERR_PANIC, WA_ERR_TOO_LARGE, WA_OK, ffi_guard, owned_str,
    spawn_request,
};
use std::ffi::{c_char, c_int, c_void};

/// The longest an Undo may hold a delete for me, in ms.
const LONGEST_UNDO_MS: i64 = 60_000;

/// WhatsApp's times a change is checked against: for an edit and for an Unkeep, in ms (`session::Limits`).
#[derive(Clone, Copy)]
struct Windows {
    edit_ms: i64,
    unkeep_ms: i64,
}

/// Stores one change to message `id` and answers with `answer`'s JSON.
///
/// SAFETY: see `engine` in `mod.rs`.
unsafe fn change<T: Send + 'static>(
    name: &'static str,
    engine: *mut c_void,
    id: i64,
    request_id: u64,
    work: impl FnOnce(&mut Batch, Windows) -> Result<T, StoreError> + Send + 'static,
    answer: fn(T) -> String,
) -> c_int {
    ffi_guard(name, WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        if id <= 0 {
            return WA_ERR_INVALID_ARGUMENT;
        }
        let storing = match engine.slot.lock_or_recover().running() {
            Some(running) => {
                let limits = running.session.limits();
                let windows = Windows { edit_ms: limits.edit_window_ms(), unkeep_ms: limits.unkeep_window_ms() };
                running.session.change(move |b| work(b, windows))
            }
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move { storing.await.map(answer).map_err(failed) });
        WA_OK
    })
}

/// The user's reaction `emoji` (UTF-8, at most 64 characters; empty: take it back) to message `id`.
///
/// SAFETY: see `engine` in `mod.rs`; `emoji` is a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_react(engine: *mut c_void, id: i64, emoji: *const c_char, request_id: u64) -> c_int {
    let Some(emoji) = (unsafe { owned_str(emoji) }).filter(|emoji| emoji.chars().count() <= 64) else { return WA_ERR_INVALID_ARGUMENT };
    unsafe { change("pe_react", engine, id, request_id, move |b, _| changes::react(b, id, &emoji), rows::done) }
}

/// The user's reaction to the whole album photo or video `id` is in, by its header as the phone does
/// (d9 retest), as `pe_react` reacts to one message.
///
/// SAFETY: see `engine` in `mod.rs`; `emoji` is a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_react_album(engine: *mut c_void, id: i64, emoji: *const c_char, request_id: u64) -> c_int {
    let Some(emoji) = (unsafe { owned_str(emoji) }).filter(|emoji| emoji.chars().count() <= 64) else { return WA_ERR_INVALID_ARGUMENT };
    unsafe { change("pe_react_album", engine, id, request_id, move |b, _| changes::react_album(b, id, &emoji), rows::done) }
}

/// The user's new words `text` for their own text message `id`, as `{"done": true}` or `{"done":
/// false, "why": …}`: "tooLate" past WhatsApp's window, "notEditable", "badText". `WA_ERR_TOO_LARGE`:
/// longer than WhatsApp takes.
///
/// SAFETY: see `engine` in `mod.rs`; `text` is a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_edit(engine: *mut c_void, id: i64, text: *const c_char, request_id: u64) -> c_int {
    let Some(text) = (unsafe { owned_str(text) }).map(|text| sends::clean_text(&text)) else { return WA_ERR_INVALID_ARGUMENT };
    if text.chars().count() > MAX_TEXT_CHARS {
        return WA_ERR_TOO_LARGE;
    }
    unsafe { change("pe_edit", engine, id, request_id, move |b, windows| changes::edit(b, id, &text, windows.edit_ms), rows::edited) }
}

/// Deletes message `id`: for everyone with `scope` 1 (the user's own, or anyone's for a group's
/// admin), for the user with `scope` 2, which reaches the phone after `undo_ms` unless
/// `pe_undo_delete` comes first.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_delete(engine: *mut c_void, id: i64, scope: c_int, undo_ms: i64, request_id: u64) -> c_int {
    let undo_ms = undo_ms.clamp(0, LONGEST_UNDO_MS);
    match scope {
        1 => unsafe { change("pe_delete", engine, id, request_id, move |b, _| changes::delete_for_everyone(b, id), rows::done) },
        2 => unsafe { change("pe_delete", engine, id, request_id, move |b, _| changes::delete_for_me(b, id, undo_ms), rows::done) },
        _ => WA_ERR_INVALID_ARGUMENT,
    }
}

/// The user's Undo of a delete for me of message `id` (`undo` 1): it comes back. `undo` 0: the Undo
/// time is over (its notice closed), so the delete goes now.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_undo_delete(engine: *mut c_void, id: i64, undo: c_int, request_id: u64) -> c_int {
    let undo = undo == 1;
    unsafe { change("pe_undo_delete", engine, id, request_id, move |b, _| changes::undo_delete(b, id, undo), rows::done) }
}

/// Stars message `id` (`starred` 1) or unstars it (0).
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_star(engine: *mut c_void, id: i64, starred: c_int, request_id: u64) -> c_int {
    let starred = starred == 1;
    unsafe { change("pe_star", engine, id, request_id, move |b, _| changes::star(b, id, starred), rows::done) }
}

/// Pins message `id` for everyone for `duration_s` (the phone's choices: a day, 7 days, or 0 for
/// "Always"). With four pins already, the oldest is unpinned first.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_pin(engine: *mut c_void, id: i64, duration_s: i64, request_id: u64) -> c_int {
    if duration_s < 0 {
        return WA_ERR_INVALID_ARGUMENT;
    }
    unsafe { change("pe_pin", engine, id, request_id, move |b, _| changes::pin(b, id, duration_s), rows::done) }
}

/// Pins the whole album photo or video `id` is in, by its header as the phone does (joined-build test),
/// as `pe_pin` pins one message.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_pin_album(engine: *mut c_void, id: i64, duration_s: i64, request_id: u64) -> c_int {
    if duration_s < 0 {
        return WA_ERR_INVALID_ARGUMENT;
    }
    unsafe { change("pe_pin_album", engine, id, request_id, move |b, _| changes::pin_album(b, id, duration_s), rows::done) }
}

/// Unpins message `id` for everyone.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_unpin(engine: *mut c_void, id: i64, request_id: u64) -> c_int {
    unsafe { change("pe_unpin", engine, id, request_id, move |b, _| changes::unpin(b, id), rows::done) }
}

/// Keeps disappearing message `id` (`kept` 1) or undoes the user's keep (0) for everyone (E2). Shown at
/// once; it goes while the connection is up, and a refusal comes as an `engineRefused` event ("keep" or
/// "unkeep"). Answers `{"done": …}`; `false`: it can't be (`keeps::may`): no timer or ended, kept
/// already, someone else's message, or past WhatsApp's time for an Unkeep.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_keep(engine: *mut c_void, id: i64, kept: c_int, request_id: u64) -> c_int {
    let kept = match kept {
        0 => false,
        1 => true,
        _ => return WA_ERR_INVALID_ARGUMENT,
    };
    unsafe { change("pe_keep", engine, id, request_id, move |b, windows| keeps::keep(b, id, kept, windows.unkeep_ms), rows::done) }
}

/// Mutes chat `chat` until `until_ms` (Unix ms; -1: always) or unmutes it (0), on this PC (E1). It
/// shows at once and goes to the phone while the connection is up; given up after the outbox's limits,
/// the chat gets back what it had and an `engineRefused` event says so ("mute" or "unmute", with
/// message 0). An Undo is the same call with the earlier end. Answers `{"done": …}`; `false`: no such
/// chat.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_mute(engine: *mut c_void, chat: i64, until_ms: i64, request_id: u64) -> c_int {
    if until_ms < chat_changes::ALWAYS {
        return WA_ERR_INVALID_ARGUMENT;
    }
    unsafe { change("pe_mute", engine, chat, request_id, move |b, _| chat_changes::mute(b, chat, until_ms), rows::done) }
}
