//! Files the user sends from this PC, in the store (plan-09 stage D4b): photos, videos, documents and
//! voice notes. A file's message is stored with its `media` row, its `upload` row and its outbox row
//! in one transaction (REL-SEND-01), after its file was copied into the media folder and encrypted
//! into the outgoing folder (`session::uploading::prepare`). `session::uploading` takes the encrypted
//! file to WhatsApp's media server, then the message is due as a text is and `session::sending`
//! writes it under its stored ID. This file says what is due and what became of a try.
//!
//! "Not sent" as for a text (REL-SEND-02): the user's Cancel, the media server's refusal, or tries
//! that failed on an up connection. Time offline doesn't count. "Try again" uploads the same
//! encrypted file again, or writes the message again if the server had it lately.
//!
//! An album (D4a, choice D) is a header that goes first, kind `ALBUM`, without a message row of its
//! own, and its photos and videos, each with the header's ID in its details as received ones have.

use super::batch::Batch;
use super::query::messages::Place;
use super::sends::{GAVE_UP, MOST_TRIES, Refused, Writing};
use super::store::StoreError;
use super::store::sql::{row, rows, sql};
use diesel::sql_types::{BigInt, Binary, Nullable, Text};
use diesel::sqlite::SqliteConnection;

/// `outbox.kind` of a file's message, of an album's header and of an HD copy (1 to 10 are receipts,
/// texts and changes).
pub(crate) const MEDIA: i64 = 11;
pub(crate) const ALBUM: i64 = 12;
pub(crate) const HD_COPY: i64 = 13;
/// `upload.stopped`.
pub(crate) const CANCELLED: i64 = 1;
pub(crate) const REFUSED: i64 = 2;
/// The wait after a failed upload on an up connection, then doubled, at most `LONGEST_WAIT_MS`.
const FIRST_WAIT_MS: i64 = 30_000;
const LONGEST_WAIT_MS: i64 = 10 * 60_000;
/// "Try again" on a file the media server had this lately writes the message again without a new
/// upload. The server keeps a file much longer; a day is on the safe side.
pub(crate) const REUSE_UPLOAD_MS: i64 = 24 * 60 * 60 * 1000;
/// The most photos and videos in one album, as the phone sends.
pub(crate) const MOST_IN_ALBUM: u32 = 30;
/// `upload.enc_len` of a photo or video whose copies the app is still making (d9 test of 2026-12-29:
/// its bubble took about 3 s, the time Windows took to make them). Its message is stored first, so the
/// bubble shows at once with the ring, and its order, Cancel and Delete work as for any upload; the
/// file comes with `ready_media`, and only then is it uploaded.
pub(crate) const PREPARING: i64 = -1;

/// What the user sends, as the app said it and the preparation made it.
#[derive(Clone, Debug, Default)]
pub(crate) struct Prepared {
    /// `ingest::content::Kind`: Image, Video, Gif, Audio, Voice or Document.
    pub(crate) kind: i64,
    /// The library's kind of file: 0 image, 1 video, 2 audio, 3 document.
    pub(crate) media_type: i64,
    pub(crate) mime: String,
    /// A document's own name; a photo or video has none (SEC-FILE-04).
    pub(crate) file_name: Option<String>,
    pub(crate) caption: Option<String>,
    pub(crate) width: Option<i64>,
    pub(crate) height: Option<i64>,
    pub(crate) duration_ms: Option<i64>,
    pub(crate) waveform: Option<Vec<u8>>,
    /// The small JPEG the app made with Windows' decoders.
    pub(crate) thumbnail: Option<Vec<u8>>,
    pub(crate) file_len: i64,
    pub(crate) enc_len: i64,
    pub(crate) media_key: Vec<u8>,
    pub(crate) file_sha256: Vec<u8>,
    pub(crate) file_enc_sha256: Vec<u8>,
    pub(crate) sidecar: Option<Vec<u8>>,
    /// The file's extension in the media folder (`media::files::extension`).
    pub(crate) extension: String,
    /// Its encrypted copy in the outgoing folder.
    pub(crate) enc_name: String,
    /// A photo's HD copy (UX-CHAT-35), which goes as a second message once the first is acked.
    pub(crate) hd: Option<HdCopy>,
}

/// A photo's or video's HD copy as the preparation made it: its encrypted file in the outgoing folder,
/// and its copy in the media folder under `hd_name`, which the message takes once the HD copy went
/// (d12, 29 Dec retest: the message kept only the standard copy, so Message info, the viewer, Save and
/// Forward showed and gave that one, as the phone doesn't). One that can't go leaves the standard copy.
#[derive(Clone, Debug, Default)]
pub(crate) struct HdCopy {
    /// Its own message's WhatsApp ID.
    pub(crate) wa_id: String,
    pub(crate) enc_name: String,
    pub(crate) file_len: i64,
    pub(crate) enc_len: i64,
    pub(crate) media_key: Vec<u8>,
    pub(crate) file_sha256: Vec<u8>,
    pub(crate) file_enc_sha256: Vec<u8>,
    /// A video's streaming sidecar, as its standard copy has one.
    pub(crate) sidecar: Option<Vec<u8>>,
    pub(crate) width: i64,
    pub(crate) height: i64,
}

/// The kind the app names, as `(ingest::content::Kind, the library's kind)`.
pub(crate) fn kind_of(name: &str) -> Option<(i64, i64)> {
    Some(match name {
        "image" => (IMAGE, 0),
        "video" => (VIDEO, 1),
        "gif" => (GIF, 1),
        "audio" => (AUDIO, 2),
        "voice" => (VOICE, 2),
        "document" => (DOCUMENT, 3),
        _ => return None,
    })
}

/// `ingest::content::Kind` of the files the user can send.
pub(crate) const IMAGE: i64 = 2;
pub(crate) const VIDEO: i64 = 3;
pub(crate) const GIF: i64 = 5;
pub(crate) const AUDIO: i64 = 6;
pub(crate) const VOICE: i64 = 7;
pub(crate) const DOCUMENT: i64 = 8;

/// The file's name in the media folder: the message's ID and an extension, as a received one's.
pub(crate) fn local_name(id: i64, extension: &str) -> String {
    format!("{id}.{extension}")
}

/// Its HD copy's name there, beside it until it went.
pub(crate) fn hd_name(id: i64, extension: &str) -> String {
    format!("{id}.hd.{extension}")
}

/// The user sent `file` in `chat` under the WhatsApp ID `wa_id`: the message, its file and its outbox
/// row, as `sends::send_text_with` stores a text. `name_file` gives the copied file its name in the
/// media folder once the message has its ID, inside the transaction, so that a row never names a file
/// that isn't there, and its HD copy's, if it is kept (`hd_name`). `album`: the header this photo or video belongs to (`new_album`). Returns the
/// message's ID.
pub(crate) fn send_media(
    b: &mut Batch,
    chat: i64,
    wa_id: &str,
    file: &Prepared,
    quoted: Option<i64>,
    album: Option<&str>,
    name_file: impl FnOnce(&str, Option<&str>) -> std::io::Result<()>,
) -> Result<Result<i64, Refused>, StoreError> {
    match super::sends::writing(b.c, chat)? {
        None => return Ok(Err(Refused::NoChat)),
        Some(can) if can == Writing::Yes as i64 => {}
        Some(_) => return Ok(Err(Refused::CantWrite)),
    }
    let (expiry_s, unread): (i64, bool) =
        row!(b.c, (BigInt, diesel::sql_types::Bool), "SELECT ephemeral_expiry_s, unread > 0 OR marked_unread <> 0 FROM chat WHERE chat_id = ?", chat)?
            .unwrap_or((0, false));
    let (id, now) = (b.new_msg_id(), b.now_ms);
    let expires_ms = if expiry_s > 0 { now + expiry_s * 1000 } else { 0 };
    let name = local_name(id, &file.extension);
    let hd = file.hd.as_ref().map(|hd| (hd, hd_name(id, &file.extension)));
    if let Err(error) = name_file(&name, hd.as_ref().map(|(_, name)| name.as_str())) {
        return Err(StoreError::File(error.kind()));
    }
    let details = album.map(|album| serde_json::json!({ "album": album }).to_string());
    sql!(
        b.c,
        "INSERT INTO message (msg_id, chat_id, sender_key, wa_id, ts_ms, ts_source, local_ts_ms, kind, caption, details, ack, expires_ms, rev)
         VALUES (?, ?, 0, ?, ?, 1, ?, ?, ?, ?, 0, ?, ?)",
        id,
        chat,
        wa_id,
        now,
        now,
        file.kind,
        file.caption.as_deref(),
        details.as_deref(),
        expires_ms,
        b.rev,
    )?;
    sql!(
        b.c,
        "INSERT INTO media (msg_id, mime, file_name, size, width, height, duration_ms, waveform, hd,
                            media_key, file_sha256, file_enc_sha256, local_path, state, used_ms)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?)",
        id,
        file.mime.as_str(),
        file.file_name.as_deref(),
        file.file_len,
        file.width,
        file.height,
        file.duration_ms,
        file.waveform.as_deref(),
        Some(&file.media_key[..]),
        Some(&file.file_sha256[..]),
        Some(&file.file_enc_sha256[..]),
        name.as_str(),
        super::media::files::HERE,
        now,
    )?;
    if let Some(jpeg) = &file.thumbnail {
        sql!(b.c, "INSERT OR REPLACE INTO thumbnail (msg_id, jpeg) VALUES (?, ?)", id, Some(&jpeg[..]))?;
    }
    sql!(
        b.c,
        "INSERT INTO upload (msg_id, copy, wa_id, media_type, local_name, enc_name, file_len, enc_len, media_key, file_sha256, file_enc_sha256, sidecar)
         VALUES (?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        id,
        wa_id,
        file.media_type,
        name.as_str(),
        file.enc_name.as_str(),
        file.file_len,
        file.enc_len,
        Some(&file.media_key[..]),
        Some(&file.file_sha256[..]),
        Some(&file.file_enc_sha256[..]),
        file.sidecar.as_deref(),
    )?;
    sql!(
        b.c,
        "INSERT INTO outbox (wa_id, chat_id, kind, payload, created_ms, msg_id) VALUES (?, ?, ?, ?, ?, ?)",
        wa_id,
        chat,
        MEDIA,
        Some(&[][..]),
        now,
        id,
    )?;
    crate::engine::ingest::receipts::keep_recipients(b, chat, wa_id)?;
    if let Some((hd, hd_name)) = &hd {
        keep_hd_copy(b, id, chat, file.media_type, hd, hd_name)?;
    }
    if let Some(quoted) = quoted {
        let answered = super::replies::answer(b, id, chat, quoted)?;
        b.count(if answered { "replies_stored" } else { "replies_without_their_message" });
    }
    if unread {
        super::outbox::mark_read(b, chat, Place { ts_ms: now, id })?;
    }
    b.touch(chat);
    b.count("files_sent_here_stored");
    Ok(Ok(id))
}

/// The photo or video `msg_id` that `send_media` stored while it was prepared (`PREPARING`) has its file:
/// the copy the app made, encrypted, and its HD copy. A picture Windows couldn't read comes as a
/// document. `false`: it isn't waiting for its file any more (deleted meanwhile): the caller deletes
/// the files. One cancelled meanwhile takes its file all the same, so that "Try again" can send it;
/// its HD copy stays out, as a stop leaves it: `name_file` gets no name for it then, and deletes it.
pub(crate) fn ready_media(
    b: &mut Batch,
    msg_id: i64,
    file: &Prepared,
    name_file: impl FnOnce(&str, Option<&str>) -> std::io::Result<()>,
) -> Result<bool, StoreError> {
    let found: Option<(i64, i64)> = row!(
        b.c,
        (BigInt, BigInt),
        "SELECT m.chat_id, u.stopped FROM message AS m JOIN upload AS u ON u.msg_id = m.msg_id AND u.copy = 0
         WHERE m.msg_id = ? AND m.sender_key = 0 AND m.deleted_for_me = 0 AND m.revoked = 0 AND u.enc_len = ?",
        msg_id,
        PREPARING,
    )?;
    let Some((chat, stopped)) = found else { return Ok(false) };
    let name = local_name(msg_id, &file.extension);
    let hd = file.hd.as_ref().filter(|_| stopped == 0).map(|hd| (hd, hd_name(msg_id, &file.extension)));
    if let Err(error) = name_file(&name, hd.as_ref().map(|(_, name)| name.as_str())) {
        return Err(StoreError::File(error.kind()));
    }
    // A document isn't in an album, as one sent at once isn't.
    sql!(
        b.c,
        "UPDATE message SET kind = ?, details = iif(? = ?, NULL, details), rev = ? WHERE msg_id = ?",
        file.kind,
        file.kind,
        DOCUMENT,
        b.rev,
        msg_id,
    )?;
    sql!(
        b.c,
        "UPDATE media SET mime = ?, file_name = ?, size = ?, width = coalesce(?, width), height = coalesce(?, height),
                          duration_ms = coalesce(?, duration_ms), media_key = ?, file_sha256 = ?, file_enc_sha256 = ?,
                          local_path = ?, state = ?, used_ms = ?
         WHERE msg_id = ?",
        file.mime.as_str(),
        file.file_name.as_deref(),
        file.file_len,
        file.width,
        file.height,
        file.duration_ms,
        Some(&file.media_key[..]),
        Some(&file.file_sha256[..]),
        Some(&file.file_enc_sha256[..]),
        name.as_str(),
        super::media::files::HERE,
        b.now_ms,
        msg_id,
    )?;
    if let Some(jpeg) = &file.thumbnail {
        sql!(b.c, "INSERT OR REPLACE INTO thumbnail (msg_id, jpeg) VALUES (?, ?)", msg_id, Some(&jpeg[..]))?;
    }
    sql!(
        b.c,
        "UPDATE upload SET media_type = ?, local_name = ?, enc_name = ?, file_len = ?, enc_len = ?, media_key = ?, file_sha256 = ?,
                           file_enc_sha256 = ?, sidecar = ?
         WHERE msg_id = ? AND copy = 0",
        file.media_type,
        name.as_str(),
        file.enc_name.as_str(),
        file.file_len,
        file.enc_len,
        Some(&file.media_key[..]),
        Some(&file.file_sha256[..]),
        Some(&file.file_enc_sha256[..]),
        file.sidecar.as_deref(),
        msg_id,
    )?;
    if let Some((hd, hd_name)) = &hd {
        keep_hd_copy(b, msg_id, chat, file.media_type, hd, hd_name)?;
    }
    b.touch(chat);
    b.count("files_ready_after_their_bubble");
    Ok(true)
}

/// The HD copy of photo or video `msg_id` in `chat`, in the media folder as `name`: its upload and its
/// own outbox row, which goes after its message's ack (D4b).
fn keep_hd_copy(b: &mut Batch, msg_id: i64, chat: i64, media_type: i64, hd: &HdCopy, name: &str) -> Result<(), StoreError> {
    sql!(
        b.c,
        "INSERT INTO upload (msg_id, copy, wa_id, media_type, local_name, enc_name, file_len, enc_len, media_key, file_sha256,
                             file_enc_sha256, sidecar, width, height)
         VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        msg_id,
        hd.wa_id.as_str(),
        media_type,
        name,
        hd.enc_name.as_str(),
        hd.file_len,
        hd.enc_len,
        Some(&hd.media_key[..]),
        Some(&hd.file_sha256[..]),
        Some(&hd.file_enc_sha256[..]),
        hd.sidecar.as_deref(),
        hd.width,
        hd.height,
    )?;
    sql!(
        b.c,
        "INSERT INTO outbox (wa_id, chat_id, kind, payload, created_ms, msg_id) VALUES (?, ?, ?, ?, ?, ?)",
        hd.wa_id.as_str(),
        chat,
        HD_COPY,
        Some(&[][..]),
        b.now_ms,
        msg_id,
    )?;
    b.count("hd_copies_stored");
    Ok(())
}

/// Whether photo or video `msg_id` can still take an HD copy made after its message went on its way
/// (31 Dec: a video's message waited for both its copies, minutes for a long one). It is the
/// user's own, still there, not cancelled, refused or "Not sent", past `PREPARING`, and has none yet. Its chat, its
/// kind, and its file's extension in the media folder, when it can.
pub(crate) fn wants_hd(c: &mut SqliteConnection, msg_id: i64) -> Result<Option<(i64, i64, String)>, StoreError> {
    let found: Option<(i64, i64, String)> = row!(
        c,
        (BigInt, BigInt, Text),
        "SELECT m.chat_id, m.kind, f.local_path FROM message AS m JOIN media AS f ON f.msg_id = m.msg_id
         WHERE m.msg_id = ? AND m.sender_key = 0 AND m.deleted_for_me = 0 AND m.revoked = 0 AND m.send_error IS NULL AND m.kind IN (?, ?)
           AND f.local_path IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM upload AS u WHERE u.msg_id = m.msg_id AND (u.copy = 1 OR u.stopped <> 0 OR u.enc_len = ?))
           AND (m.ack > 0 OR EXISTS (SELECT 1 FROM upload AS u WHERE u.msg_id = m.msg_id AND u.copy = 0))",
        msg_id,
        IMAGE,
        VIDEO,
        PREPARING,
    )?;
    Ok(found.map(|(chat, kind, local)| (chat, kind, local.rsplit('.').next().unwrap_or_default().to_owned())))
}

/// The HD copy of photo or video `msg_id`, made after its message went on its way (`wants_hd`): kept as
/// one made with the message is (`keep_hd_copy`), so it goes after the message's ack, or as soon as it is
/// uploaded when the ack came already. Receivers link it to the message by its ID, as the phone's.
/// `false`: the message can't take it any more (deleted, revoked, cancelled, or it has one): the caller
/// deletes the files.
pub(crate) fn ready_hd(
    b: &mut Batch,
    msg_id: i64,
    hd: &HdCopy,
    name_file: impl FnOnce(&str) -> std::io::Result<()>,
) -> Result<bool, StoreError> {
    let Some((chat, kind, extension)) = wants_hd(b.c, msg_id)? else { return Ok(false) };
    let name = hd_name(msg_id, &extension);
    if let Err(error) = name_file(&name) {
        return Err(StoreError::File(error.kind()));
    }
    let media_type = if kind == IMAGE { 0 } else { 1 };
    keep_hd_copy(b, msg_id, chat, media_type, hd, &name)?;
    b.touch(chat);
    b.count("hd_copies_after_their_message");
    Ok(true)
}

/// Photos and videos whose preparing a quit cut off (`PREPARING` at a start): the app's copies are
/// gone and nothing of them was kept, so they leave their chats as "Delete" would take them. Counted
/// in the log.
pub(crate) fn drop_unprepared(b: &mut Batch) -> Result<(), StoreError> {
    let ids = rows::<(BigInt,), (i64,)>(
        b.c,
        "SELECT u.msg_id FROM upload AS u JOIN message AS m ON m.msg_id = u.msg_id
         WHERE u.copy = 0 AND u.enc_len = ? AND m.deleted_for_me = 0 AND m.ack = 0",
        &[PREPARING.into()],
    )?;
    for (id,) in ids {
        sql!(b.c, "UPDATE message SET send_error = ? WHERE msg_id = ?", GAVE_UP, id)?;
        if super::sends::delete_unsent(b, id)? {
            b.count("unprepared_files_dropped");
        }
    }
    Ok(())
}

/// A new album of `images` photos and `videos` videos in `chat`, under the header's WhatsApp ID
/// `wa_id`: its header waits in the outbox before its items, which name it (`send_media`'s `album`).
pub(crate) fn new_album(b: &mut Batch, chat: i64, wa_id: &str, images: u32, videos: u32) -> Result<Result<(), Refused>, StoreError> {
    match super::sends::writing(b.c, chat)? {
        None => return Ok(Err(Refused::NoChat)),
        Some(can) if can == Writing::Yes as i64 => {}
        Some(_) => return Ok(Err(Refused::CantWrite)),
    }
    let payload = serde_json::json!({ "images": images, "videos": videos }).to_string();
    sql!(
        b.c,
        "INSERT INTO outbox (wa_id, chat_id, kind, payload, created_ms) VALUES (?, ?, ?, ?, ?)",
        wa_id,
        chat,
        ALBUM,
        Some(payload.as_bytes()),
        b.now_ms,
    )?;
    b.count("albums_sent_here_stored");
    Ok(Ok(()))
}

/// An album header's counts, from its outbox row's payload.
pub(crate) fn album_counts(payload: Option<&[u8]>) -> (u32, u32) {
    let value: serde_json::Value = payload.and_then(|bytes| serde_json::from_slice(bytes).ok()).unwrap_or_default();
    let count = |key: &str| value[key].as_u64().and_then(|n| u32::try_from(n).ok()).unwrap_or(0).min(MOST_IN_ALBUM);
    (count("images"), count("videos"))
}

/// WhatsApp's ack of a header or an HD copy, which have no message row of their own. True when it
/// was one.
pub(crate) fn acked_without_message(b: &mut Batch, chat: i64, wa_id: &str) -> Result<bool, StoreError> {
    // An HD copy that went: its photo or video shows "HD" (UX-CHAT-35) and is the HD copy from now
    // on, as a received pair is (`ingest::messages::add_media`); the standard copy leaves the media
    // folder with its video frame (`left_file`). One stored before its copy was kept here (local name
    // empty) keeps its file.
    let hd_of: Option<i64> = row!(b.c, BigInt, "SELECT msg_id FROM outbox WHERE kind = ? AND chat_id = ? AND wa_id = ?", HD_COPY, chat, wa_id)?;
    if let Some(msg_id) = hd_of {
        sql!(
            b.c,
            "INSERT OR IGNORE INTO left_file (name)
             SELECT f.local_path FROM media AS f JOIN upload AS u ON u.msg_id = f.msg_id AND u.copy = 1
             WHERE f.msg_id = ? AND f.local_path IS NOT NULL AND u.local_name <> '' AND f.local_path <> u.local_name",
            msg_id,
        )?;
        sql!(
            b.c,
            "UPDATE media SET hd = 1, size = u.file_len, width = coalesce(u.width, media.width), height = coalesce(u.height, media.height),
                 media_key = u.media_key, file_sha256 = u.file_sha256, file_enc_sha256 = u.file_enc_sha256,
                 direct_path = coalesce(u.direct_path, media.direct_path), local_path = u.local_name, state = ?, frame_size = 0, used_ms = ?
             FROM upload AS u WHERE u.msg_id = media.msg_id AND u.copy = 1 AND u.local_name <> '' AND media.msg_id = ?",
            super::media::files::HERE,
            b.now_ms,
            msg_id,
        )?;
        sql!(b.c, "UPDATE media SET hd = 1 WHERE msg_id = ?", msg_id)?;
        // Its receipts name the copy: they count for the photo or video (`receipts::received`).
        super::ingest::messages::keep_id(b, msg_id, super::ingest::messages::HD_ID, wa_id)?;
        sql!(b.c, "UPDATE message SET rev = ? WHERE msg_id = ?", b.rev, msg_id)?;
        b.touch(chat);
    }
    let gone = sql!(b.c, "DELETE FROM outbox WHERE kind IN (?, ?) AND chat_id = ? AND wa_id = ?", ALBUM, HD_COPY, chat, wa_id)?;
    if gone > 0 {
        b.count("headers_and_copies_acked");
    }
    Ok(gone > 0)
}

/// An upload to do now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Waiting {
    pub(crate) msg_id: i64,
    pub(crate) copy: i64,
    pub(crate) media_type: i64,
    pub(crate) local_name: String,
    pub(crate) enc_name: String,
    pub(crate) file_len: i64,
    pub(crate) enc_len: i64,
    pub(crate) media_key: Vec<u8>,
    pub(crate) file_sha256: Vec<u8>,
    pub(crate) file_enc_sha256: Vec<u8>,
    pub(crate) sidecar: Option<Vec<u8>>,
    /// Its message's copies, this one too, that go (an HD copy goes with its photo or video): their
    /// encrypted bytes, those of the ones on the server already, and how many aren't there yet. The
    /// bubble counts them as one (UX-CHAT-32).
    pub(crate) together: Together,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Together {
    pub(crate) len: i64,
    pub(crate) uploaded_len: i64,
    pub(crate) left: i64,
}

/// Uploads that are due, oldest first: not on the server yet, not stopped, their wait over, their
/// message still there and still in the outbox.
pub(crate) fn waiting(c: &mut SqliteConnection, now_ms: i64) -> Result<Vec<Waiting>, StoreError> {
    type Columns = ((BigInt, BigInt, BigInt, Text, Text, BigInt, BigInt, Binary, Binary, Binary, Nullable<Binary>), (BigInt, BigInt, BigInt));
    type Found = ((i64, i64, i64, String, String, i64, i64, Vec<u8>, Vec<u8>, Vec<u8>, Option<Vec<u8>>), (i64, i64, i64));
    let found = rows::<Columns, Found>(
        c,
        "SELECT u.msg_id, u.copy, u.media_type, u.local_name, u.enc_name, u.file_len, u.enc_len, u.media_key, u.file_sha256,
                u.file_enc_sha256, u.sidecar,
                (SELECT coalesce(sum(max(z.enc_len, 0)), 0) FROM upload AS z WHERE z.msg_id = u.msg_id AND z.stopped = 0),
                (SELECT coalesce(sum(max(z.enc_len, 0)), 0) FROM upload AS z WHERE z.msg_id = u.msg_id AND z.stopped = 0 AND z.uploaded_ms > 0),
                (SELECT count(*) FROM upload AS z WHERE z.msg_id = u.msg_id AND z.stopped = 0 AND z.uploaded_ms = 0)
         FROM upload AS u
         JOIN message AS m ON m.msg_id = u.msg_id
         WHERE u.uploaded_ms = 0 AND u.stopped = 0 AND u.next_ms <= ? AND u.enc_len >= 0 AND m.revoked = 0 AND m.deleted_for_me = 0
           AND EXISTS (SELECT 1 FROM outbox AS o WHERE o.kind IN (?, ?) AND o.chat_id = m.chat_id AND o.wa_id = u.wa_id)
           AND NOT EXISTS (SELECT 1 FROM upload AS z WHERE z.msg_id = u.msg_id AND z.copy = 0 AND z.stopped <> 0)
         ORDER BY u.msg_id, u.copy",
        &[now_ms.into(), MEDIA.into(), HD_COPY.into()],
    )?;
    Ok(found
        .into_iter()
        .map(|((msg_id, copy, media_type, local_name, enc_name, file_len, enc_len, media_key, file_sha256, file_enc_sha256, sidecar), (len, uploaded_len, left))| Waiting {
            msg_id,
            copy,
            media_type,
            local_name,
            enc_name,
            file_len,
            enc_len,
            media_key,
            file_sha256,
            file_enc_sha256,
            sidecar,
            together: Together { len, uploaded_len, left },
        })
        .collect())
}

/// When the next upload is due after `now_ms`, if one waits for a time.
pub(crate) fn next_waiting(c: &mut SqliteConnection, now_ms: i64) -> Result<Option<i64>, StoreError> {
    row!(c, Nullable<BigInt>, "SELECT min(next_ms) FROM upload WHERE uploaded_ms = 0 AND stopped = 0 AND next_ms > ?", now_ms)
        .map(Option::flatten)
}

/// The media server has the file: its message is due now, as a text. The media row keeps its key time, for a forward.
pub(crate) fn uploaded(b: &mut Batch, msg_id: i64, copy: i64, url: &str, direct_path: &str, key_at_s: i64) -> Result<(), StoreError> {
    let wa_id: Option<String> = row!(
        b.c,
        Text,
        "UPDATE upload SET uploaded_ms = ?, url = ?, direct_path = ?, key_at_s = ?, tries = 0, next_ms = 0
         WHERE msg_id = ? AND copy = ? RETURNING wa_id",
        b.now_ms,
        url,
        direct_path,
        key_at_s,
        msg_id,
        copy,
    )?;
    let Some(wa_id) = wa_id else { return Ok(()) };
    if copy == 0 {
        sql!(b.c, "UPDATE media SET direct_path = ?, key_at_s = ? WHERE msg_id = ?", direct_path, key_at_s, msg_id)?;
        sql!(b.c, "UPDATE message SET rev = ? WHERE msg_id = ?", b.rev, msg_id)?;
    }
    sql!(b.c, "UPDATE outbox SET next_attempt_ms = 0 WHERE kind IN (?, ?) AND wa_id = ?", MEDIA, HD_COPY, &wa_id)?;
    b.count("files_uploaded");
    Ok(())
}

/// The upload didn't get through: a lost connection, a stall, or the network. `connected`: the
/// connection was up all along, so the try counts; otherwise it waits for the next one uncounted.
pub(crate) fn upload_failed(b: &mut Batch, msg_id: i64, copy: i64, connected: bool) -> Result<(), StoreError> {
    if !connected {
        sql!(b.c, "UPDATE upload SET next_ms = 0 WHERE msg_id = ? AND copy = ?", msg_id, copy)?;
        b.count("uploads_waiting_for_a_connection");
        return Ok(());
    }
    let tries: i64 = row!(b.c, BigInt, "SELECT tries + 1 FROM upload WHERE msg_id = ? AND copy = ?", msg_id, copy)?.unwrap_or(1);
    if tries >= MOST_TRIES {
        return stopped(b, msg_id, copy, REFUSED);
    }
    let wait = (FIRST_WAIT_MS << (tries - 1).clamp(0, 16)).min(LONGEST_WAIT_MS);
    sql!(b.c, "UPDATE upload SET tries = ?, next_ms = ? WHERE msg_id = ? AND copy = ?", tries, b.now_ms + wait, msg_id, copy)?;
    b.count("uploads_failed_while_connected");
    Ok(())
}

/// The user cancelled the upload (`CANCELLED`), or the media server refused the file (`REFUSED`):
/// "Not sent", with "Try again" and "Delete" (UX-CHAT-29, UX-CHAT-32). An HD copy that can't go
/// leaves its message as it is: the standard copy went.
pub(crate) fn stopped(b: &mut Batch, msg_id: i64, copy: i64, why: i64) -> Result<(), StoreError> {
    let wa_id: Option<String> =
        row!(b.c, Text, "UPDATE upload SET stopped = ? WHERE msg_id = ? AND copy = ? RETURNING wa_id", why, msg_id, copy)?;
    let Some(wa_id) = wa_id else { return Ok(()) };
    sql!(b.c, "DELETE FROM outbox WHERE kind IN (?, ?) AND wa_id = ?", MEDIA, HD_COPY, &wa_id)?;
    if copy == 0 {
        let chat: Option<i64> = row!(
            b.c,
            BigInt,
            "UPDATE message SET send_error = ?, rev = ? WHERE msg_id = ? AND ack = 0 RETURNING chat_id",
            GAVE_UP,
            b.rev,
            msg_id,
        )?;
        if let Some(chat) = chat {
            b.touch(chat);
        }
    }
    b.count(if why == CANCELLED { "uploads_cancelled" } else { "uploads_refused" });
    Ok(())
}

/// The user's Cancel on message `msg_id` while its upload isn't running (it waits for a connection or
/// its turn), or its file is on the server and its message not written yet; or, once it went, its HD
/// copy that waits, which then doesn't go. False when there is nothing to stop: it went, or wasn't a
/// file of the user's.
pub(crate) fn cancel(b: &mut Batch, msg_id: i64) -> Result<bool, StoreError> {
    let waiting: Option<i64> = row!(
        b.c,
        BigInt,
        "SELECT u.copy FROM upload AS u JOIN message AS m ON m.msg_id = u.msg_id
         WHERE u.msg_id = ? AND u.copy = 0 AND u.stopped = 0 AND m.ack = 0 AND m.send_error IS NULL
           AND EXISTS (SELECT 1 FROM outbox AS o WHERE o.kind = ? AND o.chat_id = m.chat_id AND o.wa_id = m.wa_id AND o.state = 0)",
        msg_id,
        MEDIA,
    )?;
    if waiting.is_some() {
        stopped(b, msg_id, 0, CANCELLED)?;
        return Ok(true);
    }
    let hd = row!(b.c, BigInt, "SELECT count(*) FROM upload WHERE msg_id = ? AND copy = 1 AND uploaded_ms = 0 AND stopped = 0", msg_id)?;
    if hd.unwrap_or(0) == 0 {
        return Ok(false);
    }
    stopped(b, msg_id, 1, CANCELLED)?;
    Ok(true)
}

/// The user's "Try again" on a file's message that wasn't sent (`sends::try_again`): back in the
/// outbox under the same ID. The same encrypted file goes again, or, if the server had it lately,
/// only the message; a forwarded file (D5c), which has no encrypted copy here, always only the
/// message. Like a text's, it counts as sent now (`sends::try_again`). One cancelled while its copies are
/// made (`PREPARING`) waits in the outbox for them, HD copy and all, as if it hadn't been cancelled (d15,
/// Ashish: after a Cancel there was no Try again). `false`: it isn't such a message.
pub(crate) fn try_again(b: &mut Batch, msg_id: i64) -> Result<bool, StoreError> {
    let found: Option<(i64, String)> = row!(
        b.c,
        (BigInt, Text),
        "UPDATE message SET send_error = NULL, ts_ms = ?, local_ts_ms = ?, ts_source = 1, rev = ? WHERE msg_id = ? AND sender_key = 0 AND ack = 0
             AND send_error IS NOT NULL AND revoked = 0 AND deleted_for_me = 0
             AND EXISTS (SELECT 1 FROM upload WHERE upload.msg_id = message.msg_id AND copy = 0)
         RETURNING chat_id, wa_id",
        b.now_ms,
        b.now_ms,
        b.rev,
        msg_id,
    )?;
    let Some((chat, wa_id)) = found else { return Ok(false) };
    sql!(
        b.c,
        "UPDATE upload SET stopped = 0, tries = 0, next_ms = 0,
             uploaded_ms = iif(uploaded_ms > ? OR enc_name = '', uploaded_ms, 0)
         WHERE msg_id = ? AND copy = 0",
        b.now_ms - REUSE_UPLOAD_MS,
        msg_id,
    )?;
    sql!(
        b.c,
        "INSERT OR IGNORE INTO outbox (wa_id, chat_id, kind, payload, created_ms, msg_id) VALUES (?, ?, ?, ?, ?, ?)",
        &wa_id,
        chat,
        MEDIA,
        Some(&[][..]),
        b.now_ms,
        msg_id,
    )?;
    b.touch(chat);
    b.count("files_tried_again");
    Ok(true)
}

/// What a file's message needs when it goes (`session::sending`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Ready {
    pub(crate) kind: i64,
    pub(crate) mime: Option<String>,
    pub(crate) file_name: Option<String>,
    pub(crate) caption: Option<String>,
    pub(crate) width: Option<i64>,
    pub(crate) height: Option<i64>,
    pub(crate) duration_ms: Option<i64>,
    pub(crate) waveform: Option<Vec<u8>>,
    pub(crate) thumbnail: Option<Vec<u8>>,
    /// The album's header, if it is in one.
    pub(crate) album: Option<String>,
    /// How many forwards a forwarded file counts (D5c); 0: it wasn't forwarded.
    pub(crate) forwarded: i64,
    pub(crate) upload: Uploaded,
}

/// Where copy `copy` of a file is on the media server, and its keys.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Uploaded {
    pub(crate) url: String,
    pub(crate) direct_path: String,
    pub(crate) media_key: Vec<u8>,
    pub(crate) file_sha256: Vec<u8>,
    pub(crate) file_enc_sha256: Vec<u8>,
    pub(crate) file_len: i64,
    pub(crate) key_at_s: i64,
    pub(crate) sidecar: Option<Vec<u8>>,
    /// An HD copy's own sides; none: the message's.
    pub(crate) width: Option<i64>,
    pub(crate) height: Option<i64>,
}

fn uploaded_copy(c: &mut SqliteConnection, msg_id: i64, copy: i64) -> Result<Option<Uploaded>, StoreError> {
    type Columns = (Text, Text, Binary, Binary, Binary, BigInt, BigInt, Nullable<Binary>, Nullable<BigInt>, Nullable<BigInt>);
    let found = rows::<Columns, (String, String, Vec<u8>, Vec<u8>, Vec<u8>, i64, i64, Option<Vec<u8>>, Option<i64>, Option<i64>)>(
        c,
        "SELECT url, direct_path, media_key, file_sha256, file_enc_sha256, file_len, key_at_s, sidecar, width, height
         FROM upload WHERE msg_id = ? AND copy = ? AND uploaded_ms > 0 AND url IS NOT NULL AND direct_path IS NOT NULL",
        &[msg_id.into(), copy.into()],
    )?;
    Ok(found.into_iter().next().map(|(url, direct_path, media_key, file_sha256, file_enc_sha256, file_len, key_at_s, sidecar, width, height)| Uploaded {
        url,
        direct_path,
        media_key,
        file_sha256,
        file_enc_sha256,
        file_len,
        key_at_s,
        sidecar,
        width,
        height,
    }))
}

/// Message `msg_id`'s file as it goes (copy 0, or its HD copy 1), once the server has it.
pub(crate) fn ready(c: &mut SqliteConnection, msg_id: i64, copy: i64) -> Result<Option<Ready>, StoreError> {
    let Some(upload) = uploaded_copy(c, msg_id, copy)? else { return Ok(None) };
    type Columns = (BigInt, Nullable<Text>, Nullable<Text>, Nullable<Text>, Nullable<BigInt>, Nullable<BigInt>, Nullable<BigInt>, Nullable<Binary>, Nullable<Binary>, Nullable<Text>, BigInt);
    type Found = (i64, Option<String>, Option<String>, Option<String>, Option<i64>, Option<i64>, Option<i64>, Option<Vec<u8>>, Option<Vec<u8>>, Option<String>, i64);
    let found = rows::<Columns, Found>(
        c,
        "SELECT m.kind, f.mime, f.file_name, m.caption, f.width, f.height, f.duration_ms, f.waveform, t.jpeg,
                json_extract(m.details, '$.album'), m.forwarded
         FROM message AS m JOIN media AS f ON f.msg_id = m.msg_id LEFT JOIN thumbnail AS t ON t.msg_id = m.msg_id
         WHERE m.msg_id = ?",
        &[msg_id.into()],
    )?;
    Ok(found.into_iter().next().map(|(kind, mime, file_name, caption, width, height, duration_ms, waveform, thumbnail, album, forwarded)| Ready {
        kind,
        mime,
        file_name,
        caption,
        duration_ms,
        waveform,
        thumbnail,
        album,
        forwarded,
        // An HD copy has its own sides.
        width: upload.width.or(width),
        height: upload.height.or(height),
        upload,
    }))
}

/// Message `msg_id`'s WhatsApp ID, which its HD copy points at.
pub(crate) fn wa_id_of(c: &mut SqliteConnection, msg_id: i64) -> Result<Option<String>, StoreError> {
    row!(c, Text, "SELECT wa_id FROM message WHERE msg_id = ?", msg_id)
}

/// Encrypted files whose work is over: the message was acked, deleted or revoked, or the user can no
/// longer try it again; an HD copy once its own message went (it goes after the first's ack), or it
/// can't go. The caller deletes them, then `forget`s them.
pub(crate) fn finished(c: &mut SqliteConnection) -> Result<Vec<(i64, i64, String)>, StoreError> {
    rows::<(BigInt, BigInt, Text), (i64, i64, String)>(
        c,
        // CROSS JOIN keeps the few uploads outside: SQLite otherwise walked every message (37 ms on a
        // copy of a real store with no upload at all, D4b).
        "SELECT u.msg_id, u.copy, u.enc_name FROM upload AS u CROSS JOIN message AS m ON m.msg_id = u.msg_id
         WHERE m.revoked <> 0 OR m.deleted_for_me <> 0
            OR (u.copy = 0 AND m.ack > 0)
            OR (u.copy = 1 AND (u.stopped <> 0
                OR NOT EXISTS (SELECT 1 FROM outbox AS o WHERE o.kind = ? AND o.wa_id = u.wa_id)))",
        &[HD_COPY.into()],
    )
}

/// An HD copy that the message didn't take (it couldn't go, or the message went) leaves the media
/// folder too (`left_file`).
pub(crate) fn forget(b: &mut Batch, done: &[(i64, i64)]) -> Result<(), StoreError> {
    for (msg_id, copy) in done {
        sql!(
            b.c,
            "INSERT OR IGNORE INTO left_file (name)
             SELECT u.local_name FROM upload AS u
             WHERE u.msg_id = ? AND u.copy = ? AND u.copy = 1 AND u.local_name <> ''
               AND NOT EXISTS (SELECT 1 FROM media AS f WHERE f.msg_id = u.msg_id AND f.local_path = u.local_name)",
            *msg_id,
            *copy,
        )?;
        sql!(b.c, "DELETE FROM upload WHERE msg_id = ? AND copy = ?", *msg_id, *copy)?;
    }
    // A file's message that went before it was sent: nothing to write any more.
    sql!(
        b.c,
        "DELETE FROM outbox WHERE kind IN (?, ?) AND NOT EXISTS (
             SELECT 1 FROM upload AS u WHERE u.wa_id = outbox.wa_id)",
        MEDIA,
        HD_COPY,
    )?;
    b.count("uploads_finished");
    Ok(())
}

/// The encrypted files the store still names, for the outgoing folder's clean-up after a start.
pub(crate) fn kept_names(c: &mut SqliteConnection) -> Result<Vec<String>, StoreError> {
    Ok(rows::<(Text,), (String,)>(c, "SELECT enc_name FROM upload", &[])?.into_iter().map(|(name,)| name).collect())
}
