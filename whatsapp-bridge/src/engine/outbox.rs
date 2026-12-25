//! What has to reach WhatsApp, kept in the store until it did, so that a restart or a lost
//! connection loses nothing (REL-SEND-01). Stage C2 has one kind: how far the user has read a chat
//! on this PC. Stage C3b adds the voice notes played here (plan C3 decision 4). Phase D adds the sends.

use super::batch::Batch;
use super::ingest::receipts::read_up_to;
use super::query::messages::Place;
use super::store::StoreError;
use super::store::sql::{row, rows, sql};
use diesel::sql_types::{BigInt, Binary, Nullable, Text};
use diesel::sqlite::SqliteConnection;
use serde::{Deserialize, Serialize};

/// `outbox.kind` of read receipts. One row per chat: a newer read widens it.
const READ: i64 = 1;
/// `outbox.kind` of played receipts: one row per voice note.
const PLAYED: i64 = 2;
/// Receipts for one chat at most, the newest: older ones are no use to anybody.
const MOST: i64 = 1000;
/// After a failure, then doubled each time.
const FIRST_RETRY_MS: i64 = 30_000;
const LAST_RETRY_MS: i64 = 15 * 60_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Range {
    /// Read before: receipts go for the messages after it.
    from: (i64, i64),
    /// Read up to here, this one too.
    to: (i64, i64),
    /// The phone is told the chat was read (C4, Ashish's yes of 25 Dec). Since C5 every read here
    /// tells it, as receipts alone didn't always clear the phone (C5 test: 15 archived chats read here
    /// stayed unread there). A read waiting from an older build keeps what it had.
    #[serde(default)]
    sync: bool,
    /// The chat counted unread when it was read here: if no receipt can go, the phone is told instead.
    #[serde(default)]
    counted: bool,
}

/// The user read `chat` up to `to` on this PC: the counts change at once, and the receipts wait in
/// the outbox. `false`: it was read that far already.
pub(crate) fn mark_read(b: &mut Batch, chat: i64, to: Place) -> Result<bool, StoreError> {
    let Some((ts_ms, msg_id, older, marked, unread)): Option<(i64, i64, i64, i64, i64)> = row!(
        b.c,
        (BigInt, BigInt, BigInt, BigInt, BigInt),
        "SELECT read_ts_ms, read_msg_id, unread_older, marked_unread, unread FROM chat WHERE chat_id = ?",
        chat,
    )?
    else {
        return Ok(false);
    };
    let ahead = (to.ts_ms, to.id) > (ts_ms, msg_id);
    // A count from the phone's history leaves the read place at its newest message, with the last
    // `older` received ones unread (C2 test: such chats never cleared).
    if !ahead && older == 0 && marked == 0 {
        return Ok(false);
    }
    let start = if older > 0 { before_unread(b, chat, (ts_ms, msg_id), older)? } else { (ts_ms, msg_id) };
    read_up_to(b, chat, to.ts_ms, to.id)?;
    b.touch(chat);
    let key = format!("read:{chat}");
    let waiting: Option<Vec<u8>> = row!(b.c, Binary, "SELECT payload FROM outbox WHERE wa_id = ?", &key)?;
    let waiting = waiting.and_then(|payload| serde_json::from_slice::<Range>(&payload).ok());
    let from = waiting.map_or(start, |range| range.from.min(start));
    let to = (to.ts_ms, to.id).max((ts_ms, msg_id)).max(waiting.map_or((0, 0), |range| range.to));
    let sync = true;
    let _ = (marked, older);
    let counted = unread > 0 || waiting.is_some_and(|range| range.counted);
    if marked != 0 {
        // Read here after the phone marked it unread: an older change from the phone, coming late, loses.
        super::ingest::app_state::read_here(b, chat)?;
    }
    let payload = serde_json::to_vec(&Range { from, to, sync, counted }).unwrap_or_default();
    sql!(
        b.c,
        "INSERT INTO outbox (wa_id, chat_id, kind, payload, created_ms) VALUES (?, ?, ?, ?, ?)
         ON CONFLICT (wa_id) DO UPDATE SET payload = excluded.payload, attempts = 0, next_attempt_ms = 0, last_error = NULL",
        &key,
        chat,
        READ,
        Some(payload.as_slice()),
        b.now_ms,
    )?;
    b.count("read_on_pc");
    Ok(true)
}

/// Where the phone's unread messages start: after the received message `count` places below `read`.
fn before_unread(b: &mut Batch, chat: i64, read: (i64, i64), count: i64) -> Result<(i64, i64), StoreError> {
    let found = row!(
        b.c,
        (BigInt, BigInt),
        "SELECT ts_ms, msg_id FROM message
         WHERE chat_id = ? AND (ts_ms, msg_id) <= (?, ?) AND sender_key <> 0 AND kind NOT IN (0, 16) AND deleted_for_me = 0
         ORDER BY ts_ms DESC, msg_id DESC LIMIT 1 OFFSET ?",
        chat,
        read.0,
        read.1,
        count,
    )?;
    Ok(found.unwrap_or((0, 0)))
}

/// Read receipts for one chat, as the library sends them.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Reads {
    pub(crate) outbox_id: i64,
    /// The chat's ID: the group's, or the person's, the LID first.
    pub(crate) chat: String,
    /// Receipts in a group name the sender.
    pub(crate) group: bool,
    /// In a group, per sender; in a chat of two, one entry without a sender.
    pub(crate) messages: Vec<(Option<String>, Vec<String>)>,
    /// Tell the phone the chat was read, as well as or instead of the receipts.
    pub(crate) tell_phone: Option<ChatRead>,
    /// Tries that failed before.
    pub(crate) attempts: i64,
}

/// "Read" for the phone's chat list, an app-state change that only the user's own devices get.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ChatRead {
    /// The group's ID; for a chat of two its LID and its phone number ID, as the phone may keep either
    /// (old bridge, pitfalls §4).
    pub(crate) chats: Vec<String>,
    /// Read up to the message of this time, in seconds: a range the phone takes (pitfalls §4).
    pub(crate) last_s: i64,
}

/// The read receipts that are due now, the oldest first.
pub(crate) fn due_reads(c: &mut SqliteConnection, now_ms: i64) -> Result<Vec<Reads>, StoreError> {
    let waiting = rows::<(BigInt, BigInt, Binary, BigInt), (i64, i64, Vec<u8>, i64)>(
        c,
        "SELECT outbox_id, chat_id, payload, attempts FROM outbox WHERE kind = ? AND next_attempt_ms <= ? ORDER BY outbox_id",
        &[READ.into(), now_ms.into()],
    )?;
    let mut due = Vec::new();
    for (outbox_id, chat, payload, attempts) in waiting {
        let Ok(range) = serde_json::from_slice::<Range>(&payload) else { continue };
        let found: Option<(i64, Option<String>, Option<String>, Option<String>)> = row!(
            c,
            (BigInt, Nullable<Text>, Nullable<Text>, Nullable<Text>),
            "SELECT c.kind, c.jid, p.lid, p.pn FROM chat AS c LEFT JOIN person AS p ON p.person_id = c.person_id
             WHERE c.chat_id = ?",
            chat,
        )?;
        let Some((kind, own, lid, pn)) = found else { continue };
        let Some(jid) = own.clone().or_else(|| lid.clone()).or_else(|| pn.clone()) else { continue };
        let read = rows::<(Text, Nullable<Text>), (String, Option<String>)>(
            c,
            "SELECT m.wa_id, coalesce(p.lid, p.pn) FROM message AS m LEFT JOIN person AS p ON p.person_id = m.sender_key
             WHERE m.chat_id = ? AND (m.ts_ms, m.msg_id) > (?, ?) AND (m.ts_ms, m.msg_id) <= (?, ?)
               AND m.sender_key <> 0 AND m.kind NOT IN (0, 16) AND m.ts_source <> 3
             ORDER BY m.ts_ms DESC, m.msg_id DESC LIMIT ?",
            &[chat, range.from.0, range.from.1, range.to.0, range.to.1, MOST].map(Into::into),
        )?;
        let mut messages: Vec<(Option<String>, Vec<String>)> = Vec::new();
        for (wa_id, sender) in read.into_iter().rev() {
            let sender = if kind == 0 { None } else { sender };
            match messages.iter_mut().find(|(who, _)| *who == sender) {
                Some((_, ids)) => ids.push(wa_id),
                None => messages.push((sender, vec![wa_id])),
            }
        }
        // Nothing else would clear it: marked unread, a count from history, or no receipt to send.
        let tell = range.sync || range.counted && messages.is_empty();
        let tell_phone = tell.then(|| {
            let mut chats: Vec<String> = if kind == 0 { [lid, pn].into_iter().flatten().collect() } else { Vec::new() };
            if chats.is_empty() {
                chats.push(jid.clone());
            }
            let last_s = if range.to.0 > 0 { range.to.0 / 1000 } else { now_ms / 1000 };
            ChatRead { chats, last_s }
        });
        due.push(Reads { outbox_id, chat: jid, group: kind != 0, messages, tell_phone, attempts });
    }
    Ok(due)
}

/// The user played a received voice note or video note on this PC: it shows played at once, and the
/// receipt waits in the outbox. The library tells the sender, or only the user's own devices when
/// read receipts are off on the phone (SEC-PRIV-02). `false`: played already, or not such a note.
pub(crate) fn mark_played(b: &mut Batch, id: i64) -> Result<bool, StoreError> {
    let found: Option<i64> = row!(
        b.c,
        BigInt,
        "SELECT chat_id FROM message
         WHERE msg_id = ? AND sender_key <> 0 AND kind IN (4, 7) AND ack < 4 AND revoked = 0 AND deleted_for_me = 0",
        id,
    )?;
    let Some(chat) = found else { return Ok(false) };
    let key = format!("played:{id}");
    sql!(b.c, "UPDATE message SET ack = 4, rev = ? WHERE msg_id = ?", b.rev, id)?;
    b.touch(chat);
    sql!(
        b.c,
        "INSERT OR IGNORE INTO outbox (wa_id, chat_id, kind, payload, created_ms) VALUES (?, ?, ?, ?, ?)",
        &key,
        chat,
        PLAYED,
        Some(&[][..]),
        b.now_ms,
    )?;
    b.count("played_on_pc");
    Ok(true)
}

/// A played receipt, as the library sends it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Played {
    pub(crate) outbox_id: i64,
    pub(crate) chat: String,
    pub(crate) group: bool,
    /// The note's sender, the LID first; named in a group.
    pub(crate) sender: Option<String>,
    pub(crate) wa_id: String,
}

/// The played receipts that are due now, the oldest first. One whose message went is dropped.
pub(crate) fn due_played(c: &mut SqliteConnection, now_ms: i64) -> Result<Vec<Played>, StoreError> {
    let found = rows::<(BigInt, BigInt, Nullable<Text>, Nullable<Text>, Nullable<Text>), (i64, i64, Option<String>, Option<String>, Option<String>)>(
        c,
        "SELECT o.outbox_id, c.kind, coalesce(c.jid, p.lid, p.pn), coalesce(s.lid, s.pn), m.wa_id
         FROM outbox AS o
         JOIN chat AS c ON c.chat_id = o.chat_id
         LEFT JOIN person AS p ON p.person_id = c.person_id
         LEFT JOIN message AS m ON m.msg_id = CAST(substr(o.wa_id, 8) AS INTEGER)
         LEFT JOIN person AS s ON s.person_id = m.sender_key
         WHERE o.kind = ? AND o.next_attempt_ms <= ? ORDER BY o.outbox_id LIMIT ?",
        &[PLAYED.into(), now_ms.into(), MOST.into()],
    )?;
    Ok(found
        .into_iter()
        .filter_map(|(outbox_id, kind, chat, sender, wa_id)| {
            Some(Played { outbox_id, chat: chat?, group: kind != 0, sender: sender.filter(|_| kind != 0), wa_id: wa_id.unwrap_or_default() })
        })
        .collect())
}

/// WhatsApp has them.
pub(crate) fn sent(b: &mut Batch, outbox_id: i64) -> Result<(), StoreError> {
    sql!(b.c, "DELETE FROM outbox WHERE outbox_id = ?", outbox_id)?;
    b.count("read_receipts_sent");
    Ok(())
}

/// They didn't go: later, each time later, without an end. Reads never get old enough to drop,
/// and a newer read starts the wait again.
pub(crate) fn later(b: &mut Batch, outbox_id: i64) -> Result<(), StoreError> {
    sql!(
        b.c,
        "UPDATE outbox SET attempts = attempts + 1,
             next_attempt_ms = ? + min(?, ? << min(attempts, 10))
         WHERE outbox_id = ?",
        b.now_ms,
        LAST_RETRY_MS,
        FIRST_RETRY_MS,
        outbox_id,
    )?;
    b.count("read_receipts_failed");
    Ok(())
}

/// When the next one is due, if any is waiting.
pub(crate) fn next_due(c: &mut SqliteConnection) -> Result<Option<i64>, StoreError> {
    row!(c, Nullable<BigInt>, "SELECT min(next_attempt_ms) FROM outbox WHERE kind IN (?, ?)", READ, PLAYED).map(Option::flatten)
}
