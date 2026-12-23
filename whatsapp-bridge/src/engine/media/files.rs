//! What the `media` table and the media folder say about one received file (plan-09 stage C3a). The
//! folder is the app's (`LocalCache\media`); a file there is named by its message (`SEC-FILE-04`), and
//! the table holds only that name, so the folder can move. The table never says "downloading": that
//! lives in `Downloads` while it lasts, and is gone after a crash, as the download is.

use crate::StoredDownloadParams;
use crate::downloads::{ReuploadOrigin, stored_params};
use crate::engine::batch::Batch;
use crate::engine::store::StoreError;
use crate::engine::store::sql::{row, rows, sql};
use diesel::Queryable;
use diesel::sql_types::{BigInt, Binary, Bool, Nullable, Text};
use diesel::sqlite::SqliteConnection;
use std::ffi::c_int;
use std::path::{Path, PathBuf};

/// `media.state`.
pub(crate) const REMOTE: i64 = 0;
pub(crate) const HERE: i64 = 2;
/// Didn't come; another try can work.
pub(crate) const FAILED: i64 = 3;
/// The sender's phone no longer has it.
pub(crate) const EXPIRED: i64 = 4;
/// The sender's phone sent it again, but its copy can't be opened with the message's key (2d retest 4;
/// C3b retest 3: remembered, as the old core's `KnownDownloadFailures` did).
pub(crate) const UNREADABLE: i64 = 5;

/// A state that another try soon would only repeat, and the status it answers with: the phone no
/// longer has the file, or its copy can't be opened. A failed network or an unanswered request is not
/// one: those can pass.
pub(crate) fn lasting(state: i64) -> Option<c_int> {
    match state {
        EXPIRED => Some(crate::WA_ERR_NOT_FOUND),
        UNREADABLE => Some(crate::WA_ERR_REMOTE),
        _ => None,
    }
}

/// The state a failed download leaves, from its status.
pub(crate) fn failed_state(status: c_int) -> i64 {
    match status {
        crate::WA_ERR_NOT_FOUND => EXPIRED,
        crate::WA_ERR_REMOTE => UNREADABLE,
        _ => FAILED,
    }
}

/// What a download needs, from the store.
#[derive(Clone, Debug, Queryable)]
pub(crate) struct Wanted {
    pub(crate) wa_id: String,
    /// `ingest::content::Kind`.
    pub(crate) kind: i64,
    pub(crate) group: bool,
    /// The chat's ID as WhatsApp knows it: the group's, or the person's, the LID first.
    pub(crate) chat_jid: Option<String>,
    pub(crate) from_me: bool,
    /// The sender's ID, the LID first; the user's own for their messages.
    pub(crate) sender_jid: Option<String>,
    pub(crate) mime: Option<String>,
    pub(crate) file_name: Option<String>,
    pub(crate) size: Option<i64>,
    pub(crate) direct_path: Option<String>,
    pub(crate) media_key: Option<Vec<u8>>,
    pub(crate) file_sha256: Option<Vec<u8>>,
    pub(crate) file_enc_sha256: Option<Vec<u8>>,
    pub(crate) state: i64,
    pub(crate) local_path: Option<String>,
    /// When it last failed for good (`lasting`), Unix ms; 0 never.
    pub(crate) failed_ms: i64,
}
type WantedColumns = (
    Text,
    BigInt,
    Bool,
    Nullable<Text>,
    Bool,
    Nullable<Text>,
    Nullable<Text>,
    Nullable<Text>,
    Nullable<BigInt>,
    Nullable<Text>,
    Nullable<Binary>,
    Nullable<Binary>,
    Nullable<Binary>,
    BigInt,
    Nullable<Text>,
    BigInt,
);

/// Message `id`'s file, if it has one that is still to be shown.
pub(crate) fn wanted(c: &mut SqliteConnection, id: i64) -> Result<Option<Wanted>, StoreError> {
    let found = rows::<WantedColumns, Wanted>(
        c,
        "SELECT m.wa_id, m.kind, c.kind = 1, coalesce(c.jid, p.lid, p.pn), m.sender_key = 0, coalesce(s.lid, s.pn),
                f.mime, f.file_name, f.size, f.direct_path, f.media_key, f.file_sha256, f.file_enc_sha256, f.state, f.local_path, f.failed_ms
         FROM media AS f
         JOIN message AS m ON m.msg_id = f.msg_id
         JOIN chat AS c ON c.chat_id = m.chat_id
         LEFT JOIN person AS p ON p.person_id = c.person_id
         LEFT JOIN person AS s ON s.person_id = m.sender_key
         WHERE f.msg_id = ? AND m.revoked = 0 AND m.deleted_for_me = 0",
        &[id.into()],
    )?;
    Ok(found.into_iter().next())
}

impl Wanted {
    /// The file in `folder`, if the store says it is here and it still is.
    pub(crate) fn here(&self, folder: &Path) -> Option<PathBuf> {
        let name = self.local_path.as_deref().filter(|_| self.state == HERE)?;
        let path = folder.join(name);
        path.is_file().then_some(path)
    }

    /// What the library needs, or `None` when the message lacks something a download can't do
    /// without (a path, the key, the encrypted file's hash).
    pub(crate) fn params(&self) -> Option<StoredDownloadParams> {
        let size = self.size.and_then(|size| u64::try_from(size).ok());
        stored_params(
            self.direct_path.as_deref(),
            None,
            self.media_key.as_deref(),
            self.file_sha256.as_deref(),
            self.file_enc_sha256.as_deref(),
            size,
            media_type(self.kind),
        )
    }

    /// Who and where the message is, for the request to upload it again. In a group the sender is
    /// always named, the user's own ID for their own messages, as whatsmeow does; in a chat of two never.
    pub(crate) fn origin(&self, own: Option<&str>) -> ReuploadOrigin {
        let sender = self.sender_jid.clone().or_else(|| own.filter(|_| self.from_me).map(str::to_owned));
        ReuploadOrigin {
            chat: self.chat_jid.clone().unwrap_or_default(),
            from_me: self.from_me,
            participant: sender.filter(|_| self.group),
        }
    }
}

/// The library's kind of file: 0 image (stickers too: the same keys), 1 video, 2 audio, 3 document.
fn media_type(kind: i64) -> u8 {
    match kind {
        2 | 9 => 0,
        3..=5 => 1,
        6 | 7 => 2,
        _ => 3,
    }
}

/// The file's name in the media folder: the message's ID and an extension Windows knows it by.
/// Nothing of the sender's file name but a short extension (`SEC-FILE-04`).
pub(crate) fn name(id: i64, file: &Wanted) -> String {
    format!("{id}.{}", extension(file.kind, file.mime.as_deref(), file.file_name.as_deref()))
}

fn extension(kind: i64, mime: Option<&str>, file_name: Option<&str>) -> String {
    let mime = mime.unwrap_or_default().split(';').next().unwrap_or_default().trim().to_ascii_lowercase();
    let known = match (kind, mime.as_str()) {
        (9, _) => "webp",
        (_, "image/png") => "png",
        (_, "image/webp") => "webp",
        (_, "image/gif") => "gif",
        (2, _) | (_, "image/jpeg") => "jpg",
        (_, "video/quicktime") => "mov",
        (3..=5, _) | (_, "video/mp4") => "mp4",
        (_, "audio/ogg") => "ogg",
        (_, "audio/mpeg") => "mp3",
        (_, "audio/mp4" | "audio/aac") => "m4a",
        (_, "application/pdf") => "pdf",
        _ => "",
    };
    if !known.is_empty() {
        return known.to_owned();
    }
    // A document's own extension, if it is a plain one.
    let own = file_name.and_then(|name| name.rsplit_once('.')).map(|(_, end)| end.to_ascii_lowercase());
    own.filter(|end| (1..=8).contains(&end.len()) && end.bytes().all(|b| b.is_ascii_alphanumeric()))
        .unwrap_or_else(|| "bin".to_owned())
}

/// Mark-of-the-Web on a received file (`SEC-FILE-01`): Windows treats it as from the internet. False
/// where the drive can't hold it (not NTFS).
pub(crate) fn mark_from_internet(path: &Path) -> bool {
    let mut stream = path.as_os_str().to_owned();
    stream.push(":Zone.Identifier");
    std::fs::write(stream, "[ZoneTransfer]\r\nZoneId=3\r\n").is_ok()
}

/// The file `name` is here. The message's row changes, so an open chat reads it again. A new direct
/// path from the phone's new upload is kept for the next time.
pub(crate) fn here(b: &mut Batch, id: i64, name: &str, direct_path: Option<&str>, marked: bool) -> Result<(), StoreError> {
    sql!(
        b.c,
        "UPDATE media SET state = ?, local_path = ?, used_ms = ?, direct_path = coalesce(?, direct_path) WHERE msg_id = ?",
        HERE,
        name,
        b.now_ms,
        direct_path,
        id,
    )?;
    sql!(b.c, "UPDATE message SET rev = ? WHERE msg_id = ?", b.rev, id)?;
    b.count("media_downloaded");
    if !marked {
        b.count("media_without_mark_of_the_web");
    }
    Ok(())
}

/// It didn't come: `FAILED`, or for good (`EXPIRED`, `UNREADABLE`) since `now_ms`.
pub(crate) fn failed(b: &mut Batch, id: i64, state: i64, now_ms: i64) -> Result<(), StoreError> {
    sql!(b.c, "UPDATE media SET state = ?, local_path = NULL, failed_ms = ? WHERE msg_id = ?", state, now_ms, id)?;
    sql!(b.c, "UPDATE message SET rev = ? WHERE msg_id = ?", b.rev, id)?;
    b.count(match state {
        EXPIRED => "media_expired",
        UNREADABLE => "media_unreadable",
        _ => "media_failed",
    });
    Ok(())
}

/// The file was shown: it goes last when the folder is too full. Written at most once in `every_ms`,
/// and without a new revision: nothing on the screen changes.
pub(crate) fn touch(c: &mut SqliteConnection, id: i64, now_ms: i64, every_ms: i64) -> Result<(), StoreError> {
    sql!(c, "UPDATE media SET used_ms = ? WHERE msg_id = ? AND state = ? AND used_ms < ?", now_ms, id, HERE, now_ms - every_ms)?;
    Ok(())
}

/// Brings the folder under `limit` bytes, to nine tenths of it, dropping the files shown longest ago,
/// never `keep`. Returns the names of the files to delete; they are forgotten already.
pub(crate) fn trim(b: &mut Batch, limit: i64, keep: i64) -> Result<Vec<String>, StoreError> {
    let total: Option<i64> = row!(b.c, Nullable<BigInt>, "SELECT sum(size) FROM media WHERE state = ?", HERE)?.flatten();
    let mut over = total.unwrap_or_default() - limit / 10 * 9;
    if total.unwrap_or_default() <= limit {
        return Ok(Vec::new());
    }
    let oldest = rows::<(BigInt, Nullable<Text>, BigInt), (i64, Option<String>, i64)>(
        b.c,
        "SELECT msg_id, local_path, coalesce(size, 0) FROM media WHERE state = ? AND msg_id <> ? ORDER BY used_ms, msg_id LIMIT 500",
        &[HERE.into(), keep.into()],
    )?;
    let mut dropped = Vec::new();
    for (id, name, size) in oldest {
        if over <= 0 {
            break;
        }
        over -= size;
        sql!(b.c, "UPDATE media SET state = ?, local_path = NULL WHERE msg_id = ?", REMOTE, id)?;
        sql!(b.c, "UPDATE message SET rev = ? WHERE msg_id = ?", b.rev, id)?;
        b.count("media_dropped_for_space");
        dropped.extend(name);
    }
    Ok(dropped)
}

/// Chat `chat`'s files that are here: how many, and their size in bytes (Free up space, UX-CHAT-52).
pub(crate) fn chat_size(c: &mut SqliteConnection, chat: i64) -> Result<(i64, i64), StoreError> {
    let found = rows::<(BigInt, BigInt), (i64, i64)>(
        c,
        "SELECT count(*), coalesce(sum(f.size), 0) FROM media AS f JOIN message AS m ON m.msg_id = f.msg_id
         WHERE m.chat_id = ? AND f.state = ?",
        &[chat.into(), HERE.into()],
    )?;
    Ok(found.into_iter().next().unwrap_or_default())
}

/// Forgets chat `chat`'s files: they are "not here" again and download when shown, while WhatsApp or
/// the phone has them. The messages stay. Returns the names to delete and the bytes they hold.
pub(crate) fn free_chat(b: &mut Batch, chat: i64) -> Result<(Vec<String>, i64), StoreError> {
    let here = rows::<(BigInt, Nullable<Text>, BigInt), (i64, Option<String>, i64)>(
        b.c,
        "SELECT f.msg_id, f.local_path, coalesce(f.size, 0) FROM media AS f JOIN message AS m ON m.msg_id = f.msg_id
         WHERE m.chat_id = ? AND f.state = ?",
        &[chat.into(), HERE.into()],
    )?;
    let (mut names, mut bytes) = (Vec::with_capacity(here.len()), 0);
    for (id, name, size) in here {
        sql!(b.c, "UPDATE media SET state = ?, local_path = NULL WHERE msg_id = ?", REMOTE, id)?;
        sql!(b.c, "UPDATE message SET rev = ? WHERE msg_id = ?", b.rev, id)?;
        b.count("media_freed");
        names.extend(name);
        bytes += size;
    }
    Ok((names, bytes))
}
