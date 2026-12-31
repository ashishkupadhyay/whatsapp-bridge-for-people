//! Sending files' exports (plan-09 stage D4b): a photo, video, document or voice note, an album's
//! header, Cancel on an upload, and WhatsApp's size limits. The same conventions as `mod.rs`: the
//! arguments are checked and copied here, and the answer comes through the completion, once. Nothing
//! of a caption, a name or a path is logged (SEC-LOG-01).

use super::account::{failed, folder_path};
use super::engine;
use crate::engine::outgoing::{self, MOST_IN_ALBUM};
use crate::engine::sends::{self, Refused};
use crate::engine::session::uploading::{HdRequest, NotStored, Request};
use crate::{
    Completion, LockOrRecover, WA_ERR_INVALID_ARGUMENT, WA_ERR_IO, WA_ERR_NO_CLIENT, WA_ERR_NOT_FOUND, WA_ERR_PANIC, WA_ERR_REMOTE,
    WA_ERR_TOO_LARGE, WA_ERR_UNCLEAN, WA_OK, ffi_guard, owned_str, spawn_request,
};
use base64::Engine as _;
use serde_json::{Value, json};
use std::ffi::{c_char, c_int, c_void};

/// The longest document name kept, in characters.
const MAX_FILE_NAME: usize = 240;
/// The longest album ID the app may give back.
const MAX_ALBUM_ID: usize = 64;
/// A voice note's waveform: WhatsApp's has 64 bars.
const MAX_WAVEFORM: usize = 64;
/// The longest side, and the longest length, as the old core checks them (`send_details`).
const MAX_SIDE: i64 = crate::send_details::MAX_DIMENSION as i64;
const MAX_DURATION_MS: i64 = crate::send_details::MAX_SECONDS as i64 * 1000;

/// A document's name as the user sees it: its last part only, without control characters.
fn file_name_of(name: &str) -> Option<String> {
    let last = name.rsplit(['\\', '/']).next().unwrap_or_default();
    let clean: String = last.chars().filter(|c| !c.is_control()).take(MAX_FILE_NAME).collect();
    let clean = clean.trim().to_owned();
    (!clean.is_empty()).then_some(clean)
}

/// A number in `range`, or `None` when it is missing; `Err` when it is there and wrong.
fn number_in(value: &Value, range: std::ops::RangeInclusive<i64>) -> Result<Option<i64>, ()> {
    match value {
        Value::Null => Ok(None),
        value => value.as_i64().filter(|n| range.contains(n)).map(Some).ok_or(()),
    }
}

/// The app's options for one file, checked (`pe_send_media`).
pub(super) fn request_of(options: &str, source: std::path::PathBuf, folder: std::path::PathBuf, thumbnail: Option<Vec<u8>>) -> Result<Request, c_int> {
    let bad = WA_ERR_INVALID_ARGUMENT;
    let options: Value = serde_json::from_str(options).map_err(|_| bad)?;
    let (kind, media_type) = outgoing::kind_of(options["kind"].as_str().unwrap_or_default()).ok_or(bad)?;
    let caption = match options["caption"].as_str() {
        Some(text) => {
            let text = sends::clean_text(text);
            if text.chars().count() > sends::MAX_TEXT_CHARS {
                return Err(WA_ERR_TOO_LARGE);
            }
            Some(text).filter(|text| !text.trim().is_empty())
        }
        None => None,
    };
    let quoted = number_in(&options["quoted"], 0..=i64::MAX).map_err(|()| bad)?.filter(|id| *id > 0);
    let file_name = options["fileName"].as_str().and_then(file_name_of);
    let width = number_in(&options["width"], 1..=MAX_SIDE).map_err(|()| bad)?;
    let height = number_in(&options["height"], 1..=MAX_SIDE).map_err(|()| bad)?;
    let duration_ms = number_in(&options["durationMs"], 0..=MAX_DURATION_MS).map_err(|()| bad)?;
    let waveform = match options["waveform"].as_str() {
        Some(text) => Some(base64::engine::general_purpose::STANDARD.decode(text).map_err(|_| bad)?).filter(|bars| bars.len() <= MAX_WAVEFORM),
        None => None,
    };
    let album = match options["album"].as_str() {
        Some(id) if (1..=MAX_ALBUM_ID).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_alphanumeric()) => Some(id.to_owned()),
        Some(_) => return Err(bad),
        None => None,
    };
    // Only a photo or video is in an album, and only a voice note has a waveform.
    if album.is_some() && ![outgoing::IMAGE, outgoing::VIDEO].contains(&kind) {
        return Err(bad);
    }
    let waveform = waveform.filter(|_| kind == outgoing::VOICE);
    // A photo's or video's HD copy (UX-CHAT-35): an absolute path, only read, and its sides.
    let hd = match options["hdPath"].as_str() {
        Some(path) => {
            let path = std::path::PathBuf::from(path);
            let width = number_in(&options["hdWidth"], 1..=MAX_SIDE).map_err(|()| bad)?.ok_or(bad)?;
            let height = number_in(&options["hdHeight"], 1..=MAX_SIDE).map_err(|()| bad)?.ok_or(bad)?;
            if !path.is_absolute() || ![outgoing::IMAGE, outgoing::VIDEO].contains(&kind) {
                return Err(bad);
            }
            Some(HdRequest { source: path, width, height })
        }
        None => None,
    };
    // A photo or video People itself sends as a document (31 Dec): where it was taken comes out of it.
    let clean = kind == outgoing::DOCUMENT && options["clean"].as_bool() == Some(true);
    Ok(Request { source, folder, kind, media_type, caption, quoted, file_name, width, height, duration_ms, waveform, thumbnail, album, hd, clean })
}

/// Whether the file at `path` (absolute; only read) says where it was taken (31 Dec): `*found` is 1 when
/// it does, 0 when it doesn't. For the panel's line on a photo or video sent as a document, which goes
/// as it is unless the user removes it. `WA_ERR_UNCLEAN`: People can't read its structure, so it can't
/// tell; `WA_ERR_IO`: it can't be opened. Only its headers are read, a few KB, never its picture
/// (`location`). Blocking and without an engine: the app calls it off its UI thread.
///
/// SAFETY: `path` is null or a NUL-terminated string; `found` is null or points to a writable `c_int`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_where_taken(path: *const c_char, found: *mut c_int) -> c_int {
    ffi_guard("pe_where_taken", WA_ERR_PANIC, || {
        let Some(path) = (unsafe { owned_str(path) }).map(std::path::PathBuf::from).filter(|path| path.is_absolute()) else {
            return WA_ERR_INVALID_ARGUMENT;
        };
        if found.is_null() {
            return WA_ERR_INVALID_ARGUMENT;
        }
        let Ok(mut file) = std::fs::File::open(&path) else { return WA_ERR_IO };
        let Ok(len) = file.metadata().map(|meta| meta.len()) else { return WA_ERR_IO };
        match crate::engine::session::location::patches(&mut file, len) {
            Ok(patches) => {
                // SAFETY: checked above; the app's own int.
                unsafe { *found = c_int::from(!patches.is_empty()) };
                WA_OK
            }
            Err(_) => WA_ERR_UNCLEAN,
        }
    })
}

/// The status a file that wasn't stored answers with.
fn not_stored(why: NotStored) -> c_int {
    match why {
        NotStored::Refused(Refused::NoChat) => WA_ERR_NOT_FOUND,
        NotStored::Refused(Refused::CantWrite) => WA_ERR_REMOTE,
        NotStored::TooLarge => WA_ERR_TOO_LARGE,
        NotStored::NoFile | NotStored::Io => WA_ERR_IO,
        NotStored::Unclean => WA_ERR_UNCLEAN,
        NotStored::Store(error) => failed(error),
    }
}

/// The user sent the file at `path` (absolute; only read) in `chat`, as `{"id": …}`, the message's ID:
/// copied into the media folder `folder` and encrypted at once, off the app's threads, then uploaded
/// and sent while the connection is up. Progress comes as `uploadProgress` events with the ID as text.
///
/// `options` is JSON: `"kind"` (`image`, `video`, `gif`, `audio`, `voice` or `document`), and if they
/// apply `"caption"`, `"quoted"` (the message it answers), `"fileName"` (a document's), `"width"`,
/// `"height"`, `"durationMs"`, `"waveform"` (a voice note's, base64), `"album"` (from
/// `pe_new_album`) and a photo's or video's HD copy, `"hdPath"` (absolute; only read), `"hdWidth"` and
/// `"hdHeight"`. `thumbnail` is the small JPEG the app made (`thumbnail_len` bytes; null and 0: none). `WA_ERR_TOO_LARGE`: over WhatsApp's limit for its kind; `WA_ERR_IO`: the file can't be read
/// or copied; `WA_ERR_NOT_FOUND`: no such chat; `WA_ERR_REMOTE`: the user can't write there.
///
/// SAFETY: see `engine` in `mod.rs`; `path`, `folder` and `options` are null or NUL-terminated
/// strings, and `thumbnail` is null or that many readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_send_media(
    engine: *mut c_void,
    chat: i64,
    path: *const c_char,
    folder: *const c_char,
    options: *const c_char,
    thumbnail: *const u8,
    thumbnail_len: usize,
    request_id: u64,
) -> c_int {
    ffi_guard("pe_send_media", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        // SAFETY: the caller's promise above.
        let request = match unsafe { request_from(chat, path, folder, options, thumbnail, thumbnail_len) } {
            Ok(request) => request,
            Err(status) => return status,
        };
        let sending = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.send_media(chat, request),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move {
            match sending.await {
                Ok(id) => Ok(json!({ "id": id }).to_string()),
                Err(why) => Err(not_stored(why)),
            }
        });
        WA_OK
    })
}

/// The arguments `pe_send_media`, `pe_start_media` and `pe_media_ready` share, checked. `owner` is the
/// chat's or the message's ID.
///
/// SAFETY: as `pe_send_media`'s.
unsafe fn request_from(
    owner: i64,
    path: *const c_char,
    folder: *const c_char,
    options: *const c_char,
    thumbnail: *const u8,
    thumbnail_len: usize,
) -> Result<Request, c_int> {
    if owner <= 0 || (thumbnail.is_null() && thumbnail_len > 0) {
        return Err(WA_ERR_INVALID_ARGUMENT);
    }
    let (Some(source), Some(folder), Some(options)) = (unsafe { folder_path(path) }, unsafe { folder_path(folder) }, unsafe { owned_str(options) }) else {
        return Err(WA_ERR_INVALID_ARGUMENT);
    };
    // A picture that isn't a small JPEG is left out: the file matters more.
    let small = (!thumbnail.is_null() && (3..=crate::engine::links::MAX_THUMBNAIL).contains(&thumbnail_len))
        // SAFETY: the caller's promise above; the length is bounded.
        .then(|| unsafe { std::slice::from_raw_parts(thumbnail, thumbnail_len) }.to_vec())
        .filter(|jpeg| jpeg.starts_with(&[0xFF, 0xD8, 0xFF]));
    request_of(&options, source, folder, small)
}

/// A photo or video the user sent in `chat`, stored at once while the app makes its copies (d9 test:
/// its bubble took about 3 s), as `{"id": …}`: its bubble shows with the ring, and Cancel and Delete
/// work meanwhile. `path` is the user's own file, only named for its type and never read; `options`
/// as `pe_send_media`'s, without the HD copy. The file follows with `pe_media_ready`.
///
/// SAFETY: as `pe_send_media`'s.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_start_media(
    engine: *mut c_void,
    chat: i64,
    path: *const c_char,
    folder: *const c_char,
    options: *const c_char,
    thumbnail: *const u8,
    thumbnail_len: usize,
    request_id: u64,
) -> c_int {
    ffi_guard("pe_start_media", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        // SAFETY: the caller's promise above.
        let request = match unsafe { request_from(chat, path, folder, options, thumbnail, thumbnail_len) } {
            Ok(request) if [outgoing::IMAGE, outgoing::VIDEO].contains(&request.kind) && request.hd.is_none() => request,
            Ok(_) => return WA_ERR_INVALID_ARGUMENT,
            Err(status) => return status,
        };
        let starting = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.start_media(chat, request),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move {
            match starting.await {
                Ok(id) => Ok(json!({ "id": id }).to_string()),
                Err(why) => Err(not_stored(why)),
            }
        });
        WA_OK
    })
}

/// The file of message `id`, which `pe_start_media` stored, as `{"stored": …}`: `true` it was copied
/// and encrypted and goes; `false` the user deleted the message meanwhile. The arguments and failures
/// as `pe_send_media`'s; a photo Windows couldn't read comes as a `document`. After a failure the
/// message is gone again, as a file that was never stored.
///
/// SAFETY: as `pe_send_media`'s.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_media_ready(
    engine: *mut c_void,
    id: i64,
    path: *const c_char,
    folder: *const c_char,
    options: *const c_char,
    thumbnail: *const u8,
    thumbnail_len: usize,
    request_id: u64,
) -> c_int {
    ffi_guard("pe_media_ready", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        // SAFETY: the caller's promise above.
        let request = match unsafe { request_from(id, path, folder, options, thumbnail, thumbnail_len) } {
            Ok(request) => request,
            Err(status) => return status,
        };
        let filling = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.media_ready(id, request),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move {
            match filling.await {
                Ok(stored) => Ok(json!({ "stored": stored }).to_string()),
                Err(why) => Err(not_stored(why)),
            }
        });
        WA_OK
    })
}

/// The HD copy of photo or video `id`, made after its message went on its way (ABI 20; 31 Dec: a video's
/// message waited for both its copies), as `{"stored": …}`: `true` it was copied and encrypted and goes
/// after the message's ack; `false` the message can't take it any more (deleted, cancelled, it has one,
/// or the copy is over WhatsApp's limit). `path` (absolute; only read) is the copy, `width` and `height`
/// its sides. The message itself never changes here. `WA_ERR_IO`: the copy can't be read or written.
///
/// SAFETY: see `engine` in `mod.rs`; `path` and `folder` are null or NUL-terminated strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_hd_ready(
    engine: *mut c_void,
    id: i64,
    path: *const c_char,
    folder: *const c_char,
    width: i64,
    height: i64,
    request_id: u64,
) -> c_int {
    ffi_guard("pe_hd_ready", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        if id <= 0 || !(1..=MAX_SIDE).contains(&width) || !(1..=MAX_SIDE).contains(&height) {
            return WA_ERR_INVALID_ARGUMENT;
        }
        // SAFETY: the caller's promise above.
        let (Some(source), Some(folder)) = (unsafe { folder_path(path) }, unsafe { folder_path(folder) }) else { return WA_ERR_INVALID_ARGUMENT };
        let filling = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.hd_ready(id, HdRequest { source, width, height }, folder),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move {
            match filling.await {
                Ok(stored) => Ok(json!({ "stored": stored }).to_string()),
                Err(why) => Err(not_stored(why)),
            }
        });
        WA_OK
    })
}

/// A new album in `chat` of `images` photos and `videos` videos, two or more and at most 30, as
/// `{"album": …}`: the ID each of its files gives `pe_send_media`. Its header goes before them.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_new_album(engine: *mut c_void, chat: i64, images: c_int, videos: c_int, request_id: u64) -> c_int {
    ffi_guard("pe_new_album", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let (Ok(images), Ok(videos)) = (u32::try_from(images), u32::try_from(videos)) else { return WA_ERR_INVALID_ARGUMENT };
        if chat <= 0 || !(2..=MOST_IN_ALBUM).contains(&(images + videos)) {
            return WA_ERR_INVALID_ARGUMENT;
        }
        let making = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.new_album(chat, images, videos),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move {
            match making.await {
                Ok(Ok(album)) => Ok(json!({ "album": album }).to_string()),
                Ok(Err(Refused::NoChat)) => Err(WA_ERR_NOT_FOUND),
                Ok(Err(Refused::CantWrite)) => Err(WA_ERR_REMOTE),
                Err(error) => Err(failed(error)),
            }
        });
        WA_OK
    })
}

/// Cancel on file `id`'s upload (UX-CHAT-32), as `{"stopped": …}`: `true` it stopped, and the message
/// shows "Not sent" with "Try again" and "Delete"; `false` too late, the server has the file and the
/// message goes; `null` it isn't a file on its way.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_cancel_upload(engine: *mut c_void, id: i64, request_id: u64) -> c_int {
    ffi_guard("pe_cancel_upload", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        if id <= 0 {
            return WA_ERR_INVALID_ARGUMENT;
        }
        let stopping = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.cancel_upload(id),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move {
            stopping.await.map(|stopped| json!({ "stopped": stopped }).to_string()).map_err(failed)
        });
        WA_OK
    })
}

/// WhatsApp's size limits, as `{"image", "video", "audio", "document"}` in bytes (UX-CHAT-33): the
/// server's once it has sent them, the old core's fallbacks before.
///
/// SAFETY: see `engine` in `mod.rs`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pe_media_limits(engine: *mut c_void, request_id: u64) -> c_int {
    ffi_guard("pe_media_limits", WA_ERR_PANIC, || {
        let Some(engine) = (unsafe { self::engine(engine) }) else { return WA_ERR_NO_CLIENT };
        let asking = match engine.slot.lock_or_recover().running() {
            Some(running) => running.session.media_limits(),
            None => return WA_ERR_NO_CLIENT,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&engine.runtime, completion, async move { Ok::<_, c_int>(asking.await) });
        WA_OK
    })
}

#[cfg(test)]
mod tests {
    use super::super::{pe_create, pe_destroy};
    use super::*;
    use std::ffi::CString;
    use std::path::PathBuf;

    fn checked(options: &str) -> Result<Request, c_int> {
        request_of(options, PathBuf::from(r"C:\made\up.jpg"), PathBuf::from(r"C:\media"), None)
    }

    #[test]
    fn a_files_options_are_checked() {
        let photo = checked(r#"{"kind":"image","caption":" a\r\nb ","width":1600,"height":900,"quoted":0}"#).expect("a photo");
        assert_eq!((photo.kind, photo.media_type), (outgoing::IMAGE, 0));
        assert_eq!(photo.caption.as_deref(), Some(" a\nb "), "cleaned as a text is");
        assert_eq!((photo.width, photo.height, photo.quoted), (Some(1600), Some(900), None));
        let document = checked(r#"{"kind":"document","fileName":"C:\\folder\\made up.pdf"}"#).expect("a document");
        assert_eq!(document.file_name.as_deref(), Some("made up.pdf"), "its last part only");
        assert_eq!(checked(r#"{"kind":"image","caption":"  "}"#).expect("a photo").caption, None, "only spaces: none");
        assert_eq!(checked(r#"{"kind":"sticker"}"#).err(), Some(WA_ERR_INVALID_ARGUMENT));
        assert_eq!(checked(r#"{"kind":"image","width":0}"#).err(), Some(WA_ERR_INVALID_ARGUMENT));
        assert_eq!(checked(r#"{"kind":"image","width":"wide"}"#).err(), Some(WA_ERR_INVALID_ARGUMENT));
        assert_eq!(checked(r#"{"kind":"document","album":"3EB0A"}"#).err(), Some(WA_ERR_INVALID_ARGUMENT), "a document isn't in an album");
        assert_eq!(checked(r#"{"kind":"image","album":"3EB0 A"}"#).err(), Some(WA_ERR_INVALID_ARGUMENT));
        assert_eq!(checked(r#"{"kind":"image","album":"3EB0A"}"#).expect("in an album").album.as_deref(), Some("3EB0A"));
        assert_eq!(checked("not json").err(), Some(WA_ERR_INVALID_ARGUMENT));
        let long = format!(r#"{{"kind":"image","caption":"{}"}}"#, "a".repeat(sends::MAX_TEXT_CHARS + 1));
        assert_eq!(checked(&long).err(), Some(WA_ERR_TOO_LARGE));
        let voice = checked(r#"{"kind":"voice","waveform":"AAEC","durationMs":4000}"#).expect("a voice note");
        assert_eq!((voice.waveform.as_deref(), voice.duration_ms), (Some(&[0, 1, 2][..]), Some(4000)));
        assert_eq!(checked(r#"{"kind":"image","waveform":"AAEC"}"#).expect("a photo").waveform, None, "a waveform is a voice note's only");
        let hd = checked(r#"{"kind":"image","hdPath":"C:\\made\\up-hd.jpg","hdWidth":4000,"hdHeight":3000}"#).expect("an HD photo");
        assert_eq!(hd.hd.map(|hd| (hd.width, hd.height)), Some((4000, 3000)));
        assert_eq!(checked(r#"{"kind":"image","hdPath":"made\\up-hd.jpg","hdWidth":4000,"hdHeight":3000}"#).err(), Some(WA_ERR_INVALID_ARGUMENT), "not absolute");
        assert_eq!(checked(r#"{"kind":"image","hdPath":"C:\\made\\up-hd.jpg"}"#).err(), Some(WA_ERR_INVALID_ARGUMENT), "without its sides");
        assert_eq!(checked(r#"{"kind":"document","hdPath":"C:\\made\\up-hd.jpg","hdWidth":4,"hdHeight":3}"#).err(), Some(WA_ERR_INVALID_ARGUMENT), "a photo's or video's only");
        assert!(checked(r#"{"kind":"video","hdPath":"C:\\made\\up-hd.mp4","hdWidth":1920,"hdHeight":1080}"#).expect("an HD video").hd.is_some());
    }

    #[test]
    fn the_file_exports_check_their_arguments_first() {
        let (path, folder, options) = (CString::new(r"C:\made\up.jpg").expect("path"), CString::new(r"C:\media").expect("folder"), CString::new(r#"{"kind":"image"}"#).expect("options"));
        let relative = CString::new(r"made\up.jpg").expect("path");
        let null = std::ptr::null_mut();
        // SAFETY: every pointer is null, a live engine, or a NUL-terminated string that outlives the call.
        unsafe {
            assert_eq!(pe_send_media(null, 1, path.as_ptr(), folder.as_ptr(), options.as_ptr(), std::ptr::null(), 0, 1), WA_ERR_NO_CLIENT);
            assert_eq!(pe_new_album(null, 1, 2, 0, 1), WA_ERR_NO_CLIENT);
            assert_eq!(pe_cancel_upload(null, 1, 1), WA_ERR_NO_CLIENT);
            assert_eq!(pe_media_limits(null, 1), WA_ERR_NO_CLIENT);
            assert_eq!(pe_start_media(null, 1, path.as_ptr(), folder.as_ptr(), options.as_ptr(), std::ptr::null(), 0, 1), WA_ERR_NO_CLIENT);
            assert_eq!(pe_media_ready(null, 1, path.as_ptr(), folder.as_ptr(), options.as_ptr(), std::ptr::null(), 0, 1), WA_ERR_NO_CLIENT);
            assert_eq!(pe_hd_ready(null, 1, path.as_ptr(), folder.as_ptr(), 1280, 720, 1), WA_ERR_NO_CLIENT);
        }
        let engine = pe_create();
        assert!(!engine.is_null());
        unsafe {
            assert_eq!(pe_send_media(engine, 0, path.as_ptr(), folder.as_ptr(), options.as_ptr(), std::ptr::null(), 0, 1), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_send_media(engine, 1, relative.as_ptr(), folder.as_ptr(), options.as_ptr(), std::ptr::null(), 0, 1), WA_ERR_INVALID_ARGUMENT, "a path that isn't absolute");
            assert_eq!(pe_send_media(engine, 1, path.as_ptr(), std::ptr::null(), options.as_ptr(), std::ptr::null(), 0, 1), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_send_media(engine, 1, path.as_ptr(), folder.as_ptr(), options.as_ptr(), std::ptr::null(), 5, 1), WA_ERR_INVALID_ARGUMENT, "a length without bytes");
            assert_eq!(pe_new_album(engine, 1, 1, 0, 1), WA_ERR_INVALID_ARGUMENT, "an album has two or more");
            assert_eq!(pe_new_album(engine, 1, 20, 11, 1), WA_ERR_INVALID_ARGUMENT, "at most 30");
            assert_eq!(pe_new_album(engine, 1, -1, 3, 1), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_cancel_upload(engine, 0, 1), WA_ERR_INVALID_ARGUMENT);
            let document = CString::new(r#"{"kind":"document"}"#).expect("options");
            assert_eq!(pe_start_media(engine, 1, path.as_ptr(), folder.as_ptr(), document.as_ptr(), std::ptr::null(), 0, 1), WA_ERR_INVALID_ARGUMENT, "photos and videos only");
            assert_eq!(pe_start_media(engine, 0, path.as_ptr(), folder.as_ptr(), options.as_ptr(), std::ptr::null(), 0, 1), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_media_ready(engine, 0, path.as_ptr(), folder.as_ptr(), options.as_ptr(), std::ptr::null(), 0, 1), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_media_ready(engine, 1, relative.as_ptr(), folder.as_ptr(), options.as_ptr(), std::ptr::null(), 0, 1), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_hd_ready(engine, 0, path.as_ptr(), folder.as_ptr(), 1280, 720, 1), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_hd_ready(engine, 1, relative.as_ptr(), folder.as_ptr(), 1280, 720, 1), WA_ERR_INVALID_ARGUMENT, "a path that isn't absolute");
            assert_eq!(pe_hd_ready(engine, 1, path.as_ptr(), folder.as_ptr(), 0, 720, 1), WA_ERR_INVALID_ARGUMENT, "without its sides");
            // Not started yet.
            assert_eq!(pe_send_media(engine, 1, path.as_ptr(), folder.as_ptr(), options.as_ptr(), std::ptr::null(), 0, 1), WA_ERR_NO_CLIENT);
            assert_eq!(pe_new_album(engine, 1, 2, 2, 1), WA_ERR_NO_CLIENT);
            assert_eq!(pe_cancel_upload(engine, 1, 1), WA_ERR_NO_CLIENT);
            assert_eq!(pe_media_limits(engine, 1), WA_ERR_NO_CLIENT);
            assert_eq!(pe_start_media(engine, 1, path.as_ptr(), folder.as_ptr(), options.as_ptr(), std::ptr::null(), 0, 1), WA_ERR_NO_CLIENT);
            assert_eq!(pe_media_ready(engine, 1, path.as_ptr(), folder.as_ptr(), options.as_ptr(), std::ptr::null(), 0, 1), WA_ERR_NO_CLIENT);
            assert_eq!(pe_hd_ready(engine, 1, path.as_ptr(), folder.as_ptr(), 1280, 720, 1), WA_ERR_NO_CLIENT);
            pe_destroy(engine);
        }
    }

    #[test]
    fn where_a_file_was_taken_is_asked_without_an_engine() {
        let folder = crate::engine::testing::Folder::new("ffi-where-taken");
        let ask = |path: &std::path::Path| {
            let path = CString::new(path.to_string_lossy().as_bytes()).expect("path");
            let mut found = -1;
            // SAFETY: a NUL-terminated string and an int of this test's.
            let status = unsafe { pe_where_taken(path.as_ptr(), &mut found) };
            (status, found)
        };
        let plain = folder.0.join("made-up.jpg");
        std::fs::write(&plain, [0xFF, 0xD8, 0xFF, 0xDA, 0x00, 0x02, 0x11, 0x11, 0xFF, 0xD9]).expect("plain");
        assert_eq!(ask(&plain), (WA_OK, 0), "a photo that says nothing of where it was taken");
        let text = folder.0.join("made-up.txt");
        std::fs::write(&text, b"made-up text").expect("text");
        assert_eq!(ask(&text).0, WA_ERR_UNCLEAN, "People can't tell");
        assert_eq!(ask(&folder.0.join("gone.jpg")).0, WA_ERR_IO);
        assert_eq!(ask(std::path::Path::new(r"made\up.jpg")).0, WA_ERR_INVALID_ARGUMENT, "a path that isn't absolute");
        // SAFETY: null pointers, which it refuses.
        unsafe {
            let path = CString::new(plain.to_string_lossy().as_bytes()).expect("path");
            assert_eq!(pe_where_taken(std::ptr::null(), &mut 0), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_where_taken(path.as_ptr(), std::ptr::null_mut()), WA_ERR_INVALID_ARGUMENT);
        }
    }

    #[test]
    fn a_turned_document_asks_to_be_cleaned_and_a_chosen_one_doesnt() {
        assert!(checked(r#"{"kind":"document","clean":true}"#).expect("turned").clean, "People turned a photo or video into a document");
        assert!(!checked(r#"{"kind":"document"}"#).expect("chosen").clean, "the user chose a document: it goes byte for byte");
        assert!(!checked(r#"{"kind":"image","clean":true}"#).expect("a photo").clean, "a photo is always cleaned, without the flag");
    }
}
