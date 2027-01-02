//! Forwarding one message to up to five chats (plan-09 D5c, UX-CHAT-42, F-MSG-07), as the phone does:
//! each chat gets a message of its own, marked forwarded, that waits in the outbox like a typed one.
//! A file goes with the address and key WhatsApp's media server already has, so nothing is uploaded
//! again, unless that upload is older than a week: then the file here goes up again, with the same key,
//! as the phone does (d17 test: a photo weeks old arrived as "ask to send it again"). The forwarded copy
//! follows the chat it goes to: its disappearing timer, its members.
//!
//! What can't be forwarded, as on the phone: a deleted message, a view-once one, a notice, one that
//! isn't here yet, and the user's own that hasn't gone. Also, here, what this core can't send yet:
//! stickers, round videos, places, contacts, polls, and a file whose address has expired.

use super::batch::Batch;
use super::outgoing::MEDIA;
use super::sends::{Refused, TEXT, Writing, writing};
use super::store::StoreError;
use super::store::sql::{row, sql};
use diesel::sql_types::{BigInt, Binary, Nullable, Text};

/// The most chats one forward goes to: WhatsApp's limit (Ashish checked WhatsApp Web, 2026-12-15).
pub(crate) const MOST_CHATS: usize = 5;

/// From this many forwards on a message is "forwarded many times", and goes to one chat at a time
/// (WhatsApp's help pages; not checked on the phone).
pub(crate) const MANY_TIMES: i64 = 5;

/// Where WhatsApp's media server has a file: its address ends the server's own.
const MEDIA_HOST: &str = "https://mmg.whatsapp.net";

/// `media.state` of a file the server no longer has (`media::files`).
const EXPIRED: i64 = 4;

/// An upload older than this may be gone from the media server: the file goes up again from here. The
/// library has no figure of its own; a week, as the plan decided (e4).
const STALE_MS: i64 = 7 * 24 * 3600 * 1000;

/// The encrypted length of a file of `size` bytes: AES blocks with their padding, and the MAC
/// (`uploading::prepare`).
fn encrypted_len(size: i64) -> i64 {
    (size / 16 + 1) * 16 + 10
}

/// Why nothing was forwarded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NotForwarded {
    /// There is no such message.
    NoMessage,
    /// That message can't be forwarded (see the module's text).
    CantForward,
    /// No chat, a chat twice, more than five, or more than one for a message forwarded many times.
    Chats,
}

/// The message as forwarding needs it.
struct Source {
    sender: i64,
    kind: i64,
    text: Option<String>,
    caption: Option<String>,
    forwarded: i64,
    /// Where the file is on the media server and its keys: `(direct_path, media_key, sha256, enc_sha256, size)`.
    file: Option<(String, Vec<u8>, Vec<u8>, Vec<u8>, i64)>,
    /// When the file reached the media server, and its key time in seconds (0: not known).
    uploaded: (i64, i64),
    /// The file's name in the media folder when that upload is stale: it is uploaded again from there.
    reupload: Option<String>,
}

/// The kinds this core forwards, and the library's media type for a file (0 image, 1 video, 2 audio,
/// 3 document); `None` for a text.
fn media_type(kind: i64) -> Option<Option<i64>> {
    // `ingest::content::Kind`: 1 text, 2 image, 3 video, 5 GIF, 6 audio, 7 voice note, 8 document.
    match kind {
        1 => Some(None),
        2 => Some(Some(0)),
        3 | 5 => Some(Some(1)),
        6 | 7 => Some(Some(2)),
        8 => Some(Some(3)),
        _ => None,
    }
}

fn source(b: &mut Batch, msg: i64) -> Result<Result<Source, NotForwarded>, StoreError> {
    type Row = (i64, i64, Option<String>, Option<String>, i64, i64, i64);
    let found: Option<Row> = row!(
        b.c,
        (BigInt, BigInt, Nullable<Text>, Nullable<Text>, BigInt, BigInt, BigInt),
        "SELECT sender_key, kind, text, caption, forwarded, revoked + deleted_for_me, ack FROM message WHERE msg_id = ?",
        msg,
    )?;
    let Some((sender, kind, text, caption, forwarded, deleted, ack)) = found else { return Ok(Err(NotForwarded::NoMessage)) };
    // The user's own message that hasn't gone has no file on the server, and may still be "Not sent".
    if deleted != 0 || (sender == 0 && ack <= 0) {
        return Ok(Err(NotForwarded::CantForward));
    }
    let Some(file_type) = media_type(kind) else { return Ok(Err(NotForwarded::CantForward)) };
    if file_type.is_none() {
        return Ok(if text.as_deref().is_some_and(|text| !text.trim().is_empty()) {
            Ok(Source { sender, kind, text, caption, forwarded, file: None, uploaded: (0, 0), reupload: None })
        } else {
            Err(NotForwarded::CantForward)
        });
    }
    // A received file has its address in `media`; one this PC sent has it in its upload until the ack,
    // and in `media` after (D4b).
    // Its upload time: the upload's, else its key time's (the sender uploads as the key is made), else,
    // for a file stored before key times were kept, its message's.
    // Its name in the media folder, for a stale upload: its own, else another message's with the same
    // file (the same bytes under this key make the same encrypted file). No index on the hash: one
    // look through `media`, only for a forward of a file that isn't here.
    type File = (Option<String>, Option<Vec<u8>>, Option<Vec<u8>>, Option<Vec<u8>>, i64, i64, i64, i64, Option<String>);
    let file: Option<File> = row!(
        b.c,
        (Nullable<Text>, Nullable<Binary>, Nullable<Binary>, Nullable<Binary>, BigInt, BigInt, BigInt, BigInt, Nullable<Text>),
        "SELECT coalesce(f.direct_path, u.direct_path), coalesce(f.media_key, u.media_key),
                coalesce(f.file_sha256, u.file_sha256), coalesce(f.file_enc_sha256, u.file_enc_sha256),
                coalesce(f.size, u.file_len, 0), f.state,
                max(coalesce(u.uploaded_ms, nullif(f.key_at_s, 0) * 1000, m.ts_ms), 1),
                coalesce(nullif(u.key_at_s, 0), f.key_at_s),
                CASE WHEN f.state = ? AND f.local_path <> '' THEN f.local_path
                     ELSE (SELECT o.local_path FROM media AS o WHERE o.file_sha256 = f.file_sha256 AND o.state = ? AND o.local_path <> '' LIMIT 1) END
         FROM media AS f JOIN message AS m ON m.msg_id = f.msg_id
         LEFT JOIN upload AS u ON u.msg_id = f.msg_id AND u.copy = 0 AND u.uploaded_ms > 0
         WHERE f.msg_id = ?",
        super::media::files::HERE,
        super::media::files::HERE,
        msg,
    )?;
    match file {
        Some((Some(path), Some(key), Some(sha), Some(enc), size, state, uploaded_ms, key_at_s, here)) if state != EXPIRED && !path.is_empty() => {
            // A stale upload goes up again from the file here; without it, the address may be dead: nothing goes.
            let stale = b.now_ms - uploaded_ms > STALE_MS;
            let reupload = match (stale, here) {
                (false, _) => None,
                (true, Some(name)) if size > 0 => Some(name),
                (true, _) => return Ok(Err(NotForwarded::CantForward)),
            };
            Ok(Ok(Source { sender, kind, text, caption, forwarded, file: Some((path, key, sha, enc, size)), uploaded: (uploaded_ms, key_at_s), reupload }))
        }
        _ => Ok(Err(NotForwarded::CantForward)),
    }
}

/// How many forwards the copy counts: one more than the message had. The user's own message that was
/// never forwarded goes unmarked, as the phone sends it (not checked on the phone; the report has it).
fn score_of(source: &Source) -> i64 {
    if source.sender == 0 && source.forwarded == 0 { 0 } else { source.forwarded.saturating_add(1) }
}


/// Forwards message `msg` to `chats`, each under its own new WhatsApp ID from `wa_ids` (as many as
/// chats). Each chat answers the new message's ID, or why it can't be written to; the others still go.
pub(crate) fn forward(b: &mut Batch, msg: i64, chats: &[i64], wa_ids: &[String]) -> Result<Result<Vec<(i64, Result<i64, Refused>)>, NotForwarded>, StoreError> {
    let source = match source(b, msg)? {
        Ok(source) => source,
        Err(why) => return Ok(Err(why)),
    };
    let most = if source.forwarded >= MANY_TIMES { 1 } else { MOST_CHATS };
    let mut seen = chats.to_vec();
    seen.sort_unstable();
    seen.dedup();
    if chats.is_empty() || chats.len() > most || seen.len() != chats.len() || wa_ids.len() != chats.len() || chats.iter().any(|chat| *chat <= 0) {
        return Ok(Err(NotForwarded::Chats));
    }
    let score = score_of(&source);
    let mut sent = Vec::with_capacity(chats.len());
    for (chat, wa_id) in chats.iter().zip(wa_ids) {
        let one = match writing(b.c, *chat)? {
            None => Err(Refused::NoChat),
            Some(can) if can != Writing::Yes as i64 => Err(Refused::CantWrite),
            Some(_) => Ok(copy(b, msg, &source, *chat, wa_id, score)?),
        };
        sent.push((*chat, one));
    }
    b.count("forwarded");
    Ok(Ok(sent))
}

/// The forwarded copy in `chat`, with its outbox row. Unlike a typed message, it leaves the chat's
/// draft and its unread messages as they are: the user didn't write there.
fn copy(b: &mut Batch, msg: i64, source: &Source, chat: i64, wa_id: &str, score: i64) -> Result<i64, StoreError> {
    let expiry_s: i64 = row!(b.c, BigInt, "SELECT ephemeral_expiry_s FROM chat WHERE chat_id = ?", chat)?.unwrap_or(0);
    let (id, now) = (b.new_msg_id(), b.now_ms);
    let expires_ms = if expiry_s > 0 { now + expiry_s * 1000 } else { 0 };
    sql!(
        b.c,
        "INSERT INTO message (msg_id, chat_id, sender_key, wa_id, ts_ms, ts_source, local_ts_ms, kind, text, caption, forwarded, ack, expires_ms, rev)
         VALUES (?, ?, 0, ?, ?, 1, ?, ?, ?, ?, ?, 0, ?, ?)",
        id,
        chat,
        wa_id,
        now,
        now,
        source.kind,
        source.text.as_deref(),
        source.caption.as_deref(),
        score,
        expires_ms,
        b.rev,
    )?;
    let kind = match &source.file {
        None => TEXT,
        Some((path, key, sha, enc, size)) => {
            // Uploaded again: no address and no key time until the new upload has them (`outgoing::uploaded`).
            let (address, key_at_s) = if source.reupload.is_some() { (None, 0) } else { (Some(path.as_str()), source.uploaded.1) };
            sql!(
                b.c,
                "INSERT INTO media (msg_id, mime, file_name, size, width, height, duration_ms, waveform, hd, direct_path, media_key, file_sha256, file_enc_sha256, key_at_s)
                 SELECT ?, mime, file_name, ?, width, height, duration_ms, waveform, hd, ?, ?, ?, ?, ? FROM media WHERE msg_id = ?",
                id,
                *size,
                address,
                Some(key.as_slice()),
                Some(sha.as_slice()),
                Some(enc.as_slice()),
                key_at_s,
                msg,
            )?;
            sql!(b.c, "INSERT INTO thumbnail (msg_id, jpeg) SELECT ?, jpeg FROM thumbnail WHERE msg_id = ?", id, msg)?;
            let media_type = media_type(source.kind).flatten().unwrap_or(3);
            if let Some(name) = &source.reupload {
                // From the file here, with the same key: the uploader makes its encrypted file from it
                // (`uploading::remake`), which the same key makes byte for byte the same. The media folder's
                // file stays the original's; the copy downloads its own when shown.
                sql!(
                    b.c,
                    "INSERT INTO upload (msg_id, copy, wa_id, media_type, local_name, enc_name, file_len, enc_len, media_key, file_sha256, file_enc_sha256)
                     VALUES (?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    id,
                    wa_id,
                    media_type,
                    name.as_str(),
                    format!("{wa_id}.enc").as_str(),
                    *size,
                    encrypted_len(*size),
                    Some(key.as_slice()),
                    Some(sha.as_slice()),
                    Some(enc.as_slice()),
                )?;
                b.count("forwarded_files_uploaded_again");
            }
            // The copy starts on the server only (state 0): sharing the original's file in the media
            // folder would lose it when either is deleted or cleared to save space. It downloads again
            // when shown, as a received file does.
            // On the server already: nothing to upload, no file of its own in the outgoing folder. Its
            // upload keeps the original's age and key time, as the phone sends them.
            let url = format!("{MEDIA_HOST}{path}");
            let (uploaded_ms, key_at_s) = source.uploaded;
            if source.reupload.is_none() { sql!(
                b.c,
                "INSERT INTO upload (msg_id, copy, wa_id, media_type, local_name, enc_name, file_len, enc_len, media_key, file_sha256,
                                     file_enc_sha256, url, direct_path, uploaded_ms, key_at_s)
                 VALUES (?, 0, ?, ?, '', '', ?, 0, ?, ?, ?, ?, ?, ?, ?)",
                id,
                wa_id,
                media_type,
                *size,
                Some(key.as_slice()),
                Some(sha.as_slice()),
                Some(enc.as_slice()),
                url.as_str(),
                path.as_str(),
                uploaded_ms,
                key_at_s,
            )?; }
            MEDIA
        }
    };
    // A file's row names its message, as `outgoing::send_media` stores it.
    let named = (kind == MEDIA).then_some(id);
    sql!(
        b.c,
        "INSERT INTO outbox (wa_id, chat_id, kind, payload, created_ms, msg_id) VALUES (?, ?, ?, ?, ?, ?)",
        wa_id,
        chat,
        kind,
        Some(&[][..]),
        now,
        named,
    )?;
    crate::engine::ingest::receipts::keep_recipients(b, chat, wa_id)?;
    b.touch(chat);
    Ok(id)
}

/// Marks a message's context as forwarded `score` times, as the phone sends it ("Forwarded", and
/// "Forwarded many times" from `MANY_TIMES` on). Nothing for 0.
pub(crate) fn mark(context: &mut whatsapp_rust::waproto::whatsapp::ContextInfo, score: i64) {
    if score > 0 {
        context.is_forwarded = Some(true);
        context.forwarding_score = Some(u32::try_from(score).unwrap_or(u32::MAX));
    }
}