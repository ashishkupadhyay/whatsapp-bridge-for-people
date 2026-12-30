//! Changes the user makes to a chat on this PC (plan-09 phase E1), mute first. Each shows at once and
//! waits in the outbox as one "chat change" row, with what the chat had before, so that giving up puts
//! that back with "Couldn't mute this chat." (REL-SEND-05, UX-CHAT-41). `session::chat_changing` takes
//! them to the phone's settings, which only the user's own devices get: while the connection is up,
//! tried again later as read marks are, and given up after the outbox's limits, as texts are.
//!
//! Newest wins (REL-STATE-02). A change here counts from the moment the user made it, and goes with
//! that time: its echo from the phone changes nothing, a change from the phone made before it that
//! comes late loses, and one made after it wins and takes the place of one still waiting here.

use super::batch::Batch;
use super::ingest::app_state::{self, Action};
use super::sends::MOST_TRIES;
use super::store::StoreError;
use super::store::sql::{row, rows, sql};
use diesel::sql_types::{BigInt, Binary, Nullable, Text};
use diesel::sqlite::SqliteConnection;
use serde_json::{Value, json};

/// `outbox.kind` of a change to a chat (after 11 to 13, the files).
pub(crate) const CHAT_CHANGE: i64 = 14;
/// `refusal.kind` of a mute or an unmute that was given up; the message is 0. Each later setting gets
/// its own.
pub(crate) const MUTE_REFUSED: i64 = 14;
pub(crate) const UNMUTE_REFUSED: i64 = 15;
/// `chat.muted_until_ms` for "Always", as the phone keeps it; 0 is not muted.
pub(crate) const ALWAYS: i64 = -1;
/// What a chat change sets: its `what` in the payload.
const MUTE: &str = "mute";
const FIRST_WAIT_MS: i64 = 30_000;
const LONGEST_WAIT_MS: i64 = 10 * 60_000;

fn payload_of(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap_or(Value::Null)
}

/// The user mutes `chat` until `until_ms` (`ALWAYS`: for good) or unmutes it (0), on this PC. An end
/// that has passed is an unmute, so an Undo of a mute that ran out unmutes. `false`: no such chat.
pub(crate) fn mute(b: &mut Batch, chat: i64, until_ms: i64) -> Result<bool, StoreError> {
    let until = if until_ms == ALWAYS || until_ms > b.now_ms { until_ms } else { 0 };
    let Some(now_set) = row!(b.c, BigInt, "SELECT muted_until_ms FROM chat WHERE chat_id = ? AND deleted_ms = 0", chat)? else {
        return Ok(false);
    };
    let waiting = rows::<(BigInt, Binary), (i64, Vec<u8>)>(
        b.c,
        "SELECT outbox_id, payload FROM outbox WHERE kind = ? AND chat_id = ? ORDER BY outbox_id",
        &[CHAT_CHANGE.into(), chat.into()],
    )?;
    if waiting.is_empty() && until == now_set {
        return Ok(true);
    }
    // What the phone has: the oldest waiting change's "before", else the chat's own setting.
    let was = waiting.first().and_then(|(_, payload)| payload_of(payload)["was"].as_i64()).unwrap_or(now_set);
    // One that waits goes as this one, also an Undo before it went: a change on its way may have
    // reached the phone already, and the Undo has to follow it.
    sql!(b.c, "DELETE FROM outbox WHERE kind = ? AND chat_id = ?", CHAT_CHANGE, chat)?;
    let next: i64 = row!(b.c, BigInt, "SELECT coalesce(max(outbox_id), 0) + 1 FROM outbox")?.unwrap_or(1);
    let payload = json!({ "what": MUTE, "until": until, "was": was, "at": b.now_ms }).to_string();
    sql!(
        b.c,
        "INSERT INTO outbox (outbox_id, wa_id, chat_id, kind, payload, next_attempt_ms, created_ms) VALUES (?, ?, ?, ?, ?, 0, ?)",
        next,
        &format!("chat:{next}"),
        chat,
        CHAT_CHANGE,
        Some(payload.as_bytes()),
        b.now_ms,
    )?;
    sql!(b.c, "UPDATE chat SET muted_until_ms = ? WHERE chat_id = ?", until, chat)?;
    // From now on: an older change from the phone loses, this one's echo changes nothing.
    app_state::changed_here(b, Action::Mute, chat)?;
    b.touch(chat);
    b.count(if until == 0 { "chats_unmuted_here" } else { "chats_muted_here" });
    Ok(true)
}

/// The phone's own change to `chat`'s mute, made at `at_ms`, was newer than what waits here: it wins,
/// and the one waiting won't go (`app_state`). The echo of the one waiting has its time and stays.
pub(crate) fn phone_changed(b: &mut Batch, chat: i64, at_ms: i64) -> Result<(), StoreError> {
    let gone = sql!(
        b.c,
        "DELETE FROM outbox WHERE kind = ? AND chat_id = ? AND json_extract(CAST(payload AS TEXT), '$.at') < ?",
        CHAT_CHANGE,
        chat,
        at_ms,
    )?;
    if gone > 0 {
        b.count("chat_changes_overtaken_by_the_phone");
    }
    Ok(())
}

/// A chat change that is due to go.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Due {
    pub(crate) outbox_id: i64,
    pub(crate) chat_id: i64,
    /// Where it goes: the group's ID; for a chat of two its LID and its phone number ID, as the phone
    /// may keep either (pitfalls §4, as read marks go).
    pub(crate) chats: Vec<String>,
    pub(crate) until: i64,
    /// When the user made it: the time it goes with.
    pub(crate) at: i64,
    pub(crate) attempts: i64,
}

/// The chat changes due now, oldest first.
pub(crate) fn due(c: &mut SqliteConnection, now_ms: i64) -> Result<Vec<Due>, StoreError> {
    type Columns = (BigInt, BigInt, Binary, BigInt, BigInt, BigInt, Nullable<Text>, Nullable<Text>, Nullable<Text>);
    type Found = (i64, i64, Vec<u8>, i64, i64, i64, Option<String>, Option<String>, Option<String>);
    let found = rows::<Columns, Found>(
        c,
        "SELECT o.outbox_id, o.chat_id, o.payload, o.attempts, o.next_attempt_ms, ch.kind, ch.jid, p.lid, p.pn
         FROM outbox AS o JOIN chat AS ch ON ch.chat_id = o.chat_id LEFT JOIN person AS p ON p.person_id = ch.person_id
         WHERE o.kind = ? AND ch.deleted_ms = 0 ORDER BY o.outbox_id",
        &[CHAT_CHANGE.into()],
    )?;
    let mut due = Vec::new();
    for (outbox_id, chat_id, payload, attempts, next_ms, kind, jid, lid, pn) in found {
        // As for texts, no wait is longer than the longest; one that ends later began before the clock
        // was set back.
        if next_ms > now_ms && next_ms <= now_ms + LONGEST_WAIT_MS {
            continue;
        }
        let payload = payload_of(&payload);
        let (Some(MUTE), Some(until), Some(at)) = (payload["what"].as_str(), payload["until"].as_i64(), payload["at"].as_i64()) else {
            continue;
        };
        let mut chats: Vec<String> = if kind == 0 { [lid, pn].into_iter().flatten().collect() } else { Vec::new() };
        if chats.is_empty() {
            chats.extend(jid);
        }
        due.push(Due { outbox_id, chat_id, chats, until, at, attempts });
    }
    Ok(due)
}

/// The phone's settings took it. If the user changed the chat again meanwhile, the newer change goes
/// next, and what the phone has now is what this one set.
pub(crate) fn went(b: &mut Batch, change: &Due) -> Result<(), StoreError> {
    let gone = sql!(b.c, "DELETE FROM outbox WHERE outbox_id = ? AND kind = ?", change.outbox_id, CHAT_CHANGE)?;
    if gone == 0 {
        sql!(
            b.c,
            // The payload is JSON text kept as a BLOB (STRICT).
            "UPDATE outbox SET payload = CAST(json_set(CAST(payload AS TEXT), '$.was', ?) AS BLOB) WHERE kind = ? AND chat_id = ?",
            change.until,
            CHAT_CHANGE,
            change.chat_id,
        )?;
    }
    b.count("chat_changes_done");
    Ok(())
}

/// It didn't go. Offline it waits for the connection, uncounted; on an up connection it is tried again
/// later, each time later, and after `MOST_TRIES` it is given up: the chat gets back what it had, unless
/// something newer changed it meanwhile, and the app hears of it (`changes::refusals`).
pub(crate) fn not_written(b: &mut Batch, outbox_id: i64, connected: bool) -> Result<(), StoreError> {
    if !connected {
        sql!(b.c, "UPDATE outbox SET next_attempt_ms = 0 WHERE outbox_id = ? AND kind = ?", outbox_id, CHAT_CHANGE)?;
        return Ok(());
    }
    let attempts: i64 = row!(b.c, BigInt, "SELECT attempts + 1 FROM outbox WHERE outbox_id = ? AND kind = ?", outbox_id, CHAT_CHANGE)?.unwrap_or(1);
    if attempts < MOST_TRIES {
        sql!(
            b.c,
            "UPDATE outbox SET attempts = ?, next_attempt_ms = ? WHERE outbox_id = ?",
            attempts,
            b.now_ms + (FIRST_WAIT_MS << (attempts - 1).clamp(0, 16)).min(LONGEST_WAIT_MS),
            outbox_id,
        )?;
        b.count("chat_changes_failed_while_connected");
        return Ok(());
    }
    let taken: Option<(i64, Vec<u8>)> =
        row!(b.c, (BigInt, Binary), "DELETE FROM outbox WHERE outbox_id = ? AND kind = ? RETURNING chat_id, payload", outbox_id, CHAT_CHANGE)?;
    let Some((chat, payload)) = taken else { return Ok(()) };
    let payload = payload_of(&payload);
    let (until, was) = (payload["until"].as_i64().unwrap_or(0), payload["was"].as_i64().unwrap_or(0));
    sql!(b.c, "UPDATE chat SET muted_until_ms = ? WHERE chat_id = ? AND muted_until_ms = ?", was, chat, until)?;
    super::changes::note_refusal(b, chat, 0, if until == 0 { UNMUTE_REFUSED } else { MUTE_REFUSED })?;
    b.touch(chat);
    b.count("chat_changes_given_up");
    Ok(())
}

/// Changes to a chat that is gone: they go with it, unsaid.
const DEAD: &str = "kind = ? AND NOT EXISTS (SELECT 1 FROM chat WHERE chat.chat_id = outbox.chat_id AND chat.deleted_ms = 0)";

pub(crate) fn any_dead(c: &mut SqliteConnection) -> Result<bool, StoreError> {
    Ok(row!(c, BigInt, &format!("SELECT count(*) FROM outbox WHERE {DEAD}"), CHAT_CHANGE)?.unwrap_or(0) > 0)
}

pub(crate) fn drop_dead(b: &mut Batch) -> Result<(), StoreError> {
    sql!(b.c, &format!("DELETE FROM outbox WHERE {DEAD}"), CHAT_CHANGE)?;
    Ok(())
}

/// Nothing waits for an answer: a change is done when the call returns.
pub(crate) fn connection_lost(_: &mut Batch) -> Result<(), StoreError> {
    Ok(())
}

/// When the next chat change is due after `now_ms`, if one waits for a time.
pub(crate) fn next_due(c: &mut SqliteConnection, now_ms: i64) -> Result<Option<i64>, StoreError> {
    row!(c, Nullable<BigInt>, "SELECT min(next_attempt_ms) FROM outbox WHERE kind = ? AND next_attempt_ms > ?", CHAT_CHANGE, now_ms).map(Option::flatten)
}

/// A refusal's name in the app's events, for the kinds above.
pub(crate) fn refusal_name(kind: i64) -> Option<&'static str> {
    match kind {
        MUTE_REFUSED => Some("mute"),
        UNMUTE_REFUSED => Some("unmute"),
        _ => None,
    }
}
