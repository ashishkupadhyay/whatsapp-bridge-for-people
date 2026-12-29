//! An open chat's exports (plan-09 stages C2 and C3a): the chat as it opens, older pages, what changed
//! in the part on the screen, the small pictures, marking it read, and received files. The same
//! conventions as the chat list's in `mod.rs`.

use super::account::{failed, folder_path};
use super::message_rows as rows;
use super::{MAX_PAGE, engine};
use crate::engine::query::chats;
use crate::engine::query::messages::{self, Part, Place};
use crate::{
    Completion, LockOrRecover, WA_ERR_INVALID_ARGUMENT, WA_ERR_NO_CLIENT, WA_ERR_NOT_FOUND, WA_ERR_PANIC, WA_OK, ffi_guard, spawn_request,
};
use std::ffi::{c_char, c_int, c_void};

fn place(ts_ms: i64, id: i64) -> Option<Place> {
    (ts_ms >= 0 && id >= 0).then_some(Place { ts_ms, id })
}

/// The chat `chat` as it opens: where it was read up to, how much is unread, a group's members,
/// and its newest `count` messages. `movedTo`: the chat became part of that one; open it instead.
/// Ask for changes from the returned `rev`.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_open_chat(engine: *mut c_void, chat: i64, count: c_int, request_id: u64) -> c_int {
    ffi_guard("pe_open_chat", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        if chat <= 0 || !(1..=MAX_PAGE).contains(&count) {
            return WA_ERR_INVALID_ARGUMENT;
        }
        // Old "Someone" notices of a group the user opens (UX-CHAT-68): asked about in the background.
        let (opened, edit_limit_s) = match engine.slot.lock_or_recover().running() {
            Some(running) => (Some(running.session.chat_opened(chat)), running.session.limits().edit_menu_s()),
            None => (None, 0),
        };
        if let Some(opened) = opened {
            engine.runtime.spawn(opened);
        }
        engine.read(request_id, move |c| {
            let rev = chats::rev(c)?;
            let Some(opening) = messages::opening(c, chat)? else { return Ok(String::new()) };
            let page = messages::page(c, chat, Part::Newest, i64::from(count))?;
            let named = crate::engine::query::mentions::named(c, &page.messages)?;
            let draft = crate::engine::sends::draft(c, chat)?;
            let quoted = match draft.as_ref().and_then(|draft| draft.quoted) {
                Some(id) => messages::by_id(c, chat, id)?,
                None => None,
            };
            let pins = messages::pins(c, chat, crate::engine::ingest::now_ms())?;
            let draft = (draft.as_ref().map(|draft| draft.text.as_str()), quoted.as_ref());
            Ok(rows::opened(rev, &opening, &page, &named, draft, &pins, edit_limit_s))
        })
    })
}

/// `count` messages of `chat` before the one at (`ts_ms`, `id`) with `part` 1, or from it on, that
/// one too, with `part` 2 (to read again what is on the screen).
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_message_page(
    engine: *mut c_void,
    chat: i64,
    part: c_int,
    ts_ms: i64,
    id: i64,
    count: c_int,
    request_id: u64,
) -> c_int {
    ffi_guard("pe_message_page", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let part = match (part, place(ts_ms, id)) {
            (1, Some(place)) => Part::Before(place),
            (2, Some(place)) => Part::From(place),
            _ => return WA_ERR_INVALID_ARGUMENT,
        };
        if chat <= 0 || !(1..=MAX_PAGE).contains(&count) {
            return WA_ERR_INVALID_ARGUMENT;
        }
        engine.read(request_id, move |c| {
            let rev = chats::rev(c)?;
            let page = messages::page(c, chat, part, i64::from(count))?;
            let named = crate::engine::query::mentions::named(c, &page.messages)?;
            Ok(rows::page(rev, &page, &named))
        })
    })
}

/// What changed after `rev` in `chat` from the message at (`ts_ms`, `id`) on: new and changed
/// messages, those deleted for the user, how many there are now (another number than the app's
/// means: read the part again), people with a new name, and where the chat went if it is gone.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_message_changes(
    engine: *mut c_void,
    chat: i64,
    ts_ms: i64,
    id: i64,
    rev: i64,
    request_id: u64,
) -> c_int {
    ffi_guard("pe_message_changes", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let (Some(from), true, true) = (place(ts_ms, id), chat > 0, rev >= 0) else { return WA_ERR_INVALID_ARGUMENT };
        engine.read(request_id, move |c| {
            let changes = messages::changes(c, chat, from, rev)?;
            let named = crate::engine::query::mentions::named(c, &changes.messages)?;
            let pins = messages::pins(c, chat, crate::engine::ingest::now_ms())?;
            Ok(rows::changes(&changes, &named, &pins))
        })
    })
}

/// The small picture that message `id` carries, as base64, or null.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_thumbnail(engine: *mut c_void, id: i64, request_id: u64) -> c_int {
    ffi_guard("pe_thumbnail", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        if id <= 0 {
            return WA_ERR_INVALID_ARGUMENT;
        }
        engine.read(request_id, move |c| Ok(rows::thumbnail(messages::thumbnail(c, id)?.as_deref())))
    })
}

/// The user read `chat` on this PC up to the message at (`ts_ms`, `id`): its counts clear now, and
/// WhatsApp hears of it when the connection is up (UX-CHAT-13).
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_mark_read(engine: *mut c_void, chat: i64, ts_ms: i64, id: i64, request_id: u64) -> c_int {
    ffi_guard("pe_mark_read", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let (Some(to), true) = (place(ts_ms, id), chat > 0) else { return WA_ERR_INVALID_ARGUMENT };
        let marking = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.mark_read(chat, to),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move { marking.await.map(rows::marked).map_err(failed) });
        WA_OK
    })
}

/// The user played received voice or video note `id` on this PC: it shows played now, and its sender
/// hears of it when the connection is up (plan C3 decision 4), as `{"marked": …}`; `false`: played
/// already, or not such a note.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_mark_played(engine: *mut c_void, id: i64, request_id: u64) -> c_int {
    ffi_guard("pe_mark_played", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        if id <= 0 {
            return WA_ERR_INVALID_ARGUMENT;
        }
        let marking = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.mark_played(id),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move { marking.await.map(rows::marked).map_err(failed) });
        WA_OK
    })
}
/// Message `id`'s file in the media folder `folder` (absolute), as `{"path": …}`: at once when it is
/// here, else once it has come. Progress comes as `downloadProgress` events with the ID as text.
/// Fails with `WA_ERR_NOT_FOUND` when the file can't be had (the sender's phone no longer has it, or
/// the message lacks what a download needs), `WA_ERR_TIMEOUT` when the phone didn't answer the request
/// to upload it again, `WA_ERR_REMOTE` when the phone's new copy can't be opened, `WA_ERR_CANCELLED`
/// after `pe_cancel_download` or a stop, and `WA_ERR_NETWORK` or `WA_ERR_IO` otherwise. The first two
/// and `WA_ERR_REMOTE` are remembered: they come again at once, after a restart too, unless `again`
/// is 1, the user's "Try again" (C3b retest 3).
///
/// SAFETY: see `engine` in `mod.rs`; `folder` is null or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_download(engine: *mut c_void, id: i64, folder: *const c_char, again: c_int, request_id: u64) -> c_int {
    ffi_guard("pe_download", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let (Some(folder), true) = (unsafe { folder_path(folder) }, id > 0) else { return WA_ERR_INVALID_ARGUMENT };
        let downloading = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.download(id, folder, again == 1),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move { downloading.await.map(|path| rows::downloaded(&path)) });
        WA_OK
    })
}

/// Message `id`'s larger preview, a link's picture or a document's first page, as `{"path": …}` in the
/// media folder `folder`: at once when it is here, else once it has come. `WA_ERR_NOT_FOUND` when the
/// message has none or WhatsApp no longer has it: then the small picture in the message is all there is.
/// No progress events; `pe_cancel_download` with `-id` stops it.
///
/// SAFETY: see `engine` in `mod.rs`; `folder` is null or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_preview(engine: *mut c_void, id: i64, folder: *const c_char, request_id: u64) -> c_int {
    ffi_guard("pe_preview", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let (Some(folder), true) = (unsafe { folder_path(folder) }, id > 0) else { return WA_ERR_INVALID_ARGUMENT };
        let fetching = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.preview(id, folder),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move { fetching.await.map(|path| rows::downloaded(&path)) });
        WA_OK
    })
}

/// Chat `chat`'s profile photo as `{"path": …}` in the avatars folder `folder`, or `{"path": null}`
/// when it has none to show (C3b). It is asked for from WhatsApp when due, at most once a day unless
/// WhatsApp said it changed; until then the one here comes at once.
///
/// SAFETY: see `engine` in `mod.rs`; `folder` is null or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_picture(engine: *mut c_void, chat: i64, folder: *const c_char, request_id: u64) -> c_int {
    ffi_guard("pe_picture", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let (Some(folder), true) = (unsafe { folder_path(folder) }, chat > 0) else { return WA_ERR_INVALID_ARGUMENT };
        let fetching = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.picture(chat, folder),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move { fetching.await.map(|path| rows::picture(path.as_deref())) });
        WA_OK
    })
}

/// The photo of the person WhatsApp knows by `jid` (a phone number's or a LID; C3c), as `{"path": …,
/// "chat": …}`: a group's sender, or a shared contact's number, which becomes a person if new.
/// Asked for when due, as `pe_picture`; `chat` is their chat with the user, or null.
///
/// SAFETY: see `engine` in `mod.rs`; `jid` and `folder` are null or NUL-terminated strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_person_picture(engine: *mut c_void, jid: *const c_char, folder: *const c_char, request_id: u64) -> c_int {
    ffi_guard("pe_person_picture", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let jid = (unsafe { crate::owned_str(jid) }).filter(|jid| jid.len() <= MAX_JID && jid.contains('@'));
        let (Some(jid), Some(folder)) = (jid, unsafe { folder_path(folder) }) else { return WA_ERR_INVALID_ARGUMENT };
        let fetching = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.person_picture(jid, folder),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move { fetching.await.map(|picture| rows::person_picture(&picture)) });
        WA_OK
    })
}

/// A JID is short: a number or a LID, and the server's name.
const MAX_JID: usize = 128;

/// The user's own message `id`'s info (D3, F-MSG-08): `{"group": …, "sentMs": …, "people": [{"person": …,
/// "deliveredMs": …, "readMs": …, "playedMs": …}]}`, each time null while it hasn't come; `null` for
/// another's message or one that isn't here. `hd`: `{"width", "height", "size"}` of the HD copy that went with a photo or video from this PC, else null.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_message_info(engine: *mut c_void, id: i64, request_id: u64) -> c_int {
    ffi_guard("pe_message_info", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        if id <= 0 {
            return WA_ERR_INVALID_ARGUMENT;
        }
        engine.read(request_id, move |c| Ok(rows::message_info(crate::engine::query::info::info(c, id)?.as_ref())))
    })
}

/// Chat `chat`'s downloaded files, as `{"files": …, "bytes": …}`: what "Free up space" frees.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_chat_media(engine: *mut c_void, chat: i64, request_id: u64) -> c_int {
    ffi_guard("pe_chat_media", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        if chat <= 0 {
            return WA_ERR_INVALID_ARGUMENT;
        }
        let reading = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.chat_media(chat),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move { reading.await.map(rows::chat_media) });
        WA_OK
    })
}

/// The app kept received video `id`'s first frame beside it in the media folder `folder`
/// ("<file>.frame.jpg"), `bytes` long (plan-09 performance, 2026-12-23): it counts towards the folder's
/// limit and goes with the video. Answers `{"marked": …}`; `false`: the video is no longer here, so
/// the app deletes the frame.
///
/// SAFETY: see `engine` in `mod.rs`; `folder` is null or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_frame_kept(engine: *mut c_void, id: i64, bytes: i64, folder: *const c_char, request_id: u64) -> c_int {
    ffi_guard("pe_frame_kept", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let (Some(folder), true) = (unsafe { folder_path(folder) }, id > 0 && bytes > 0) else { return WA_ERR_INVALID_ARGUMENT };
        let keeping = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.frame_kept(id, bytes, folder),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move { keeping.await.map(rows::marked) });
        WA_OK
    })
}

/// Free up space (UX-CHAT-52): deletes chat `chat`'s downloaded files from the media folder `folder`
/// and answers what went, as `pe_chat_media` does. The messages stay; the files download again when
/// shown, while WhatsApp or the phone has them.
///
/// SAFETY: see `engine` in `mod.rs`; `folder` is null or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_free_chat_media(engine: *mut c_void, chat: i64, folder: *const c_char, request_id: u64) -> c_int {
    ffi_guard("pe_free_chat_media", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let (Some(folder), true) = (unsafe { folder_path(folder) }, chat > 0) else { return WA_ERR_INVALID_ARGUMENT };
        let freeing = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.free_chat_media(chat, folder),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move { freeing.await.map(rows::chat_media) });
        WA_OK
    })
}

/// Stops message `id`'s download, waiting or running; its `pe_download` ends with
/// `WA_ERR_CANCELLED`. `WA_ERR_NOT_FOUND` when none was running.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_cancel_download(engine: *mut c_void, id: i64) -> c_int {
    ffi_guard("pe_cancel_download", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        match engine.slot.lock_or_recover().running() {
            Some(running) if running.session.cancel_download(id) => WA_OK,
            Some(_) => WA_ERR_NOT_FOUND,
            None => WA_ERR_NO_CLIENT,
        }
    })
}