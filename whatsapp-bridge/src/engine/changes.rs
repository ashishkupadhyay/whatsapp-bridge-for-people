//! Changes the user makes to a message on this PC (plan-09 stage D2b): reactions, edits, deletes,
//! stars and pins; and Keep and Unkeep on a disappearing message (E2, `keeps.rs`). Each shows at once and waits in the outbox, in one transaction with what it
//! shows, like a text (REL-SEND-01), with what was there before, so that a refusal puts that back
//! (REL-SEND-05). `session::changing` takes them to WhatsApp; this file says what is due and what
//! became of a try.
//!
//! A change that goes as a message (a reaction, an edit, a delete for everyone, a pin) is done when
//! WhatsApp's ack for the ID the library gave it comes; one that goes through the phone's settings (a
//! star, a delete for me) when the call returns. A delete for everyone never looks done before that
//! ack: until then the bubble says "Deleting…" with the clock (the coordinator's note of 26 Dec).
//! No time limit is guessed here: WhatsApp's refusal is the final word, and the edit window is
//! WhatsApp's own setting (`session::limits`).

use super::batch::Batch;
use super::identity::{ME, clip};
use super::ingest::{app_state, messages};
use super::sends::{MOST_TRIES, MAX_TEXT_CHARS, TEXT, clean_text};
use super::store::StoreError;
use super::store::sql::{row, rows, sql};
use diesel::sql_types::{BigInt, Binary, Bool, Nullable, Text};
use diesel::sqlite::SqliteConnection;
use serde_json::{Value, json};

/// `outbox.kind` of the changes (1 to 3 are read and played receipts and texts).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    React = 4,
    Edit = 5,
    /// Delete for everyone.
    Revoke = 6,
    DeleteForMe = 7,
    Star = 8,
    Pin = 9,
    Unpin = 10,
    /// "Keep" on a disappearing message (E2, `keeps.rs`). 11 to 14 are files, albums, HD copies and chat
    /// changes; 15 is free here but a refusal kind of `chat_changes` (unmute), so the keeps start at 16.
    Keep = 16,
    Unkeep = 17,
}

impl Kind {
    const ALL: [Kind; 9] =
        [Kind::React, Kind::Edit, Kind::Revoke, Kind::DeleteForMe, Kind::Star, Kind::Pin, Kind::Unpin, Kind::Keep, Kind::Unkeep];

    pub(crate) fn of(kind: i64) -> Option<Kind> {
        Self::ALL.into_iter().find(|one| *one as i64 == kind)
    }

    /// Its name in the app's events and the log.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Kind::React => "react",
            Kind::Edit => "edit",
            Kind::Revoke => "deleteForEveryone",
            Kind::DeleteForMe => "deleteForMe",
            Kind::Star => "star",
            Kind::Pin => "pin",
            Kind::Unpin => "unpin",
            Kind::Keep => "keep",
            Kind::Unkeep => "unkeep",
        }
    }
}

/// The lowest change kind: `pending_sql` counts its bits from it.
pub(crate) const FIRST: i64 = Kind::React as i64;
/// Every change kind, for SQL (`kind IN KINDS`): they aren't one range since E2. A test checks it
/// against `Kind::ALL`.
pub(crate) const KINDS: &str = "(4, 5, 6, 7, 8, 9, 10, 16, 17)";
/// `outbox.state`, as for texts.
const WAITING: i64 = 0;
const WRITTEN: i64 = 1;
const FIRST_WAIT_MS: i64 = 30_000;
const LONGEST_WAIT_MS: i64 = 10 * 60_000;
/// An ack that came before its change was marked as written waits this long for it.
pub(crate) const EARLY_ACK_MS: i64 = 10 * 60_000;
/// Refusals kept for the app's notice.
const KEPT_REFUSALS: i64 = 32;
/// Pins a chat shows, as many as WhatsApp Web offers (Ashish's check, D2b test); a fifth replaces the oldest.
pub(crate) const MOST_PINS: i64 = 4;
/// A pin that says nothing of its time lasts as long as the phone's default.
pub(crate) const DEFAULT_PIN_S: i64 = 7 * 24 * 60 * 60;
/// "Always" (D2b test): the phone sends it as a pin of 0 seconds (its one "Always" pin of 27 Dec came
/// so, `pin_s_zero`), and such a pin never ends: its `ends_ms` is the largest time.
pub(crate) const ALWAYS_PIN_S: i64 = 0;
pub(crate) const NEVER_ENDS_MS: i64 = i64::MAX;
/// How long "Delete for everyone" is offered on the user's own message after it was sent, as the phone
/// offers it (Ashish's phone check of 29 Dec: between 59 h 41 min and 60 h 45 min): 60 hours. The app
/// checks the same (`DeleteLimits.ForEveryoneMs`). A group admin's delete of others' messages wasn't
/// tested and keeps no limit here.
pub(crate) const DELETE_FOR_EVERYONE_MS: i64 = 60 * 60 * 60 * 1000;

/// When a pin of `duration_s` from `at_ms` ends: never for "Always".
pub(crate) fn pin_ends(at_ms: i64, duration_s: i64) -> i64 {
    if duration_s == ALWAYS_PIN_S { NEVER_ENDS_MS } else { at_ms.saturating_add(duration_s.saturating_mul(1000)) }
}
/// `ingest::content::Kind`: Missing, Text and System.
const MISSING: i64 = 0;
const KIND_TEXT: i64 = 1;
const NOTICE: i64 = 16;

/// What the message is, as a change needs it.
pub(crate) struct Target {
    pub(crate) chat: i64,
    pub(crate) sender: i64,
    wa_id: String,
    kind: i64,
    ack: i64,
    failed: bool,
    ts_ms: i64,
    deleted: bool,
    text: Option<String>,
    edited_ts_ms: i64,
    group: bool,
    /// Gone from the user's screen already (Delete for me).
    hidden: bool,
}

fn target(c: &mut SqliteConnection, msg: i64) -> Result<Option<Target>, StoreError> {
    type Columns = (BigInt, BigInt, Text, BigInt, BigInt, Bool, BigInt, Bool, Nullable<Text>, BigInt, Bool, Bool);
    let found = row!(
        c,
        Columns,
        "SELECT m.chat_id, m.sender_key, m.wa_id, m.kind, m.ack, m.send_error IS NOT NULL, m.ts_ms,
                m.revoked + m.deleted_for_me > 0, m.text, m.edited_ts_ms, ch.kind = 1, m.deleted_for_me = 1
         FROM message AS m JOIN chat AS ch ON ch.chat_id = m.chat_id WHERE m.msg_id = ? AND ch.deleted_ms = 0",
        msg,
    )?;
    Ok(found.map(|(chat, sender, wa_id, kind, ack, failed, ts_ms, deleted, text, edited_ts_ms, group, hidden)| Target {
        chat,
        sender,
        wa_id,
        kind,
        ack,
        failed,
        ts_ms,
        deleted,
        text,
        edited_ts_ms,
        group,
        hidden,
    }))
}

/// A message something can be done to: one that is there, not deleted, and not a notice.
pub(crate) fn changeable(c: &mut SqliteConnection, msg: i64) -> Result<Option<Target>, StoreError> {
    Ok(target(c, msg)?.filter(|t| !t.deleted && t.kind != MISSING && t.kind != NOTICE && !t.failed))
}

/// Whether the user is an admin of the group `chat`.
fn admin(c: &mut SqliteConnection, chat: i64) -> Result<bool, StoreError> {
    Ok(row!(c, BigInt, "SELECT count(*) FROM member WHERE chat_id = ? AND person_id = 0 AND role > 0", chat)?.unwrap_or(0) > 0)
}

/// Whether the user may pin in `chat`: in a chat of two always, in a group unless only its admins
/// may change its settings and the user isn't one (as on the phone).
pub(crate) fn can_pin(c: &mut SqliteConnection, chat: i64) -> Result<bool, StoreError> {
    let locked = row!(c, BigInt, "SELECT admins_settings FROM chat WHERE chat_id = ? AND kind = 1", chat)?.unwrap_or(0);
    Ok(locked == 0 || admin(c, chat)?)
}

/// Puts a change in the outbox, at the end of its chat's queue. `wa_id` stays unique: "change:" and
/// the row's own number.
pub(crate) fn queue(b: &mut Batch, t: &Target, msg: i64, kind: Kind, payload: &Value, after_ms: i64) -> Result<i64, StoreError> {
    let next: i64 = row!(b.c, BigInt, "SELECT coalesce(max(outbox_id), 0) + 1 FROM outbox")?.unwrap_or(1);
    let payload = payload.to_string();
    sql!(
        b.c,
        "INSERT INTO outbox (outbox_id, wa_id, chat_id, kind, payload, next_attempt_ms, created_ms, msg_id)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        next,
        &format!("change:{next}"),
        t.chat,
        kind as i64,
        Some(payload.as_bytes()),
        after_ms,
        b.now_ms,
        msg,
    )?;
    changed(b, t.chat, msg)?;
    Ok(next)
}

/// The message shows something new: the app reads it again.
pub(crate) fn changed(b: &mut Batch, chat: i64, msg: i64) -> Result<(), StoreError> {
    sql!(b.c, "UPDATE message SET rev = ? WHERE msg_id = ?", b.rev, msg)?;
    b.touch(chat);
    Ok(())
}

/// A change of `kind` to `msg` that hasn't gone yet: a newer one of the same kind takes its place,
/// keeping what was there before both.
pub(crate) fn waiting(b: &mut Batch, msg: i64, kind: Kind) -> Result<Option<(i64, Value)>, StoreError> {
    let found: Option<(i64, Vec<u8>)> = row!(
        b.c,
        (BigInt, Binary),
        "SELECT outbox_id, payload FROM outbox WHERE msg_id = ? AND kind = ? AND state = ? ORDER BY outbox_id DESC LIMIT 1",
        msg,
        kind as i64,
        WAITING,
    )?;
    Ok(found.map(|(id, payload)| (id, serde_json::from_slice(&payload).unwrap_or(Value::Null))))
}

pub(crate) fn set_payload(b: &mut Batch, outbox_id: i64, payload: &Value) -> Result<(), StoreError> {
    let payload = payload.to_string();
    sql!(b.c, "UPDATE outbox SET payload = ? WHERE outbox_id = ?", Some(payload.as_bytes()), outbox_id)?;
    Ok(())
}

/// The user's reaction `emoji` to `msg`, or none with an empty one. Shown at once. `false`: the
/// message can't take one.
pub(crate) fn react(b: &mut Batch, msg: i64, emoji: &str) -> Result<bool, StoreError> {
    let Some(t) = changeable(b.c, msg)? else { return Ok(false) };
    react_target(b, msg, &t, emoji)
}

/// Reacts to the whole album photo or video `item` is in, as the phone does: its header, as `pin_album`
/// finds or makes it (d9 retest). `false`: `item` is in no album, or can't be reacted to here.
pub(crate) fn react_album(b: &mut Batch, item: i64, emoji: &str) -> Result<bool, StoreError> {
    let Some(t) = changeable(b.c, item)? else { return Ok(false) };
    let Some(album) = album_of(b, item)? else { return Ok(false) };
    let Some(header) = messages::row_for(b, t.chat, t.sender, &album)? else { return Ok(false) };
    let Some(h) = target(b.c, header)?.filter(|h| !h.deleted) else { return Ok(false) };
    react_target(b, header, &h, emoji)?;
    // The grid shows its album's reactions: its items' rows change with it.
    sql!(
        b.c,
        "UPDATE message SET rev = ? WHERE chat_id = ? AND sender_key = ? AND kind IN (2, 3) AND json_valid(details) AND json_extract(details, '$.album') = ?",
        b.rev,
        t.chat,
        t.sender,
        album.as_str(),
    )?;
    Ok(true)
}

/// The album's header ID a photo or video `item` carries.
fn album_of(b: &mut Batch, item: i64) -> Result<Option<String>, StoreError> {
    Ok(row!(b.c, Nullable<Text>, "SELECT json_extract(details, '$.album') FROM message WHERE msg_id = ? AND kind IN (2, 3) AND json_valid(details)", item)?
        .flatten())
}

fn react_target(b: &mut Batch, msg: i64, t: &Target, emoji: &str) -> Result<bool, StoreError> {
    let emoji = clip(emoji, 64);
    let mine: Option<(String, i64)> = row!(b.c, (Text, BigInt), "SELECT emoji, ts_ms FROM reaction WHERE msg_id = ? AND sender_key = 0", msg)?;
    match waiting(b, msg, Kind::React)? {
        Some((id, mut payload)) => {
            payload["emoji"] = json!(emoji);
            set_payload(b, id, &payload)?;
            changed(b, t.chat, msg)?;
        }
        None => {
            let (was, was_ts) = mine.map_or((Value::Null, 0), |(emoji, ts)| (json!(emoji), ts));
            queue(b, t, msg, Kind::React, &json!({ "emoji": emoji, "was": was, "wasTsMs": was_ts }), 0)?;
        }
    }
    sql!(
        b.c,
        "INSERT INTO reaction (msg_id, sender_key, emoji, ts_ms) VALUES (?, 0, ?, ?)
         ON CONFLICT (msg_id, sender_key) DO UPDATE SET emoji = excluded.emoji, ts_ms = excluded.ts_ms",
        msg,
        emoji,
        b.now_ms,
    )?;
    b.count("changes_reactions");
    Ok(true)
}

/// Why an edit can't be made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EditRefused {
    /// Not the user's own text, or not there.
    NotEditable,
    /// Past WhatsApp's window for edits.
    TooLate,
    /// Empty, or longer than WhatsApp takes.
    BadText,
}

/// The user's new words for their own text `msg`, within WhatsApp's window `window_ms` from when it
/// went. A text that hasn't been written to WhatsApp yet just goes with the new words.
pub(crate) fn edit(b: &mut Batch, msg: i64, text: &str, window_ms: i64) -> Result<Result<(), EditRefused>, StoreError> {
    let Some(t) = changeable(b.c, msg)?.filter(|t| t.sender == ME && t.kind == KIND_TEXT) else {
        return Ok(Err(EditRefused::NotEditable));
    };
    let text = clean_text(text);
    if text.trim().is_empty() || text.chars().count() > MAX_TEXT_CHARS {
        return Ok(Err(EditRefused::BadText));
    }
    if t.text.as_deref() == Some(text.as_str()) {
        return Ok(Ok(()));
    }
    let unsent: i64 = row!(
        b.c,
        BigInt,
        "SELECT count(*) FROM outbox WHERE kind = ? AND chat_id = ? AND wa_id = ? AND state = ? AND attempts = 0",
        TEXT,
        t.chat,
        &t.wa_id,
        WAITING,
    )?
    .unwrap_or(0);
    if unsent > 0 && t.ack == 0 {
        sql!(b.c, "UPDATE message SET text = ?, rev = ? WHERE msg_id = ?", &text, b.rev, msg)?;
        b.touch(t.chat);
        b.count("changes_edits_before_sending");
        return Ok(Ok(()));
    }
    if t.ack > 0 && b.now_ms - t.ts_ms > window_ms {
        return Ok(Err(EditRefused::TooLate));
    }
    match waiting(b, msg, Kind::Edit)? {
        Some((id, mut payload)) => {
            payload["text"] = json!(text);
            set_payload(b, id, &payload)?;
            changed(b, t.chat, msg)?;
        }
        None => {
            let payload = json!({ "text": text, "was": t.text, "wasEditedTsMs": t.edited_ts_ms });
            queue(b, &t, msg, Kind::Edit, &payload, 0)?;
        }
    }
    sql!(b.c, "UPDATE message SET text = ?, edited_ts_ms = ?, rev = ? WHERE msg_id = ?", &text, b.now_ms, b.rev, msg)?;
    b.count("changes_edits");
    Ok(Ok(()))
}

/// Delete for everyone: the user's own message, or, for a group's admin, anyone's. It keeps its
/// content with "Deleting…" until WhatsApp's ack (`Row::pending`). `false`: it can't be.
pub(crate) fn delete_for_everyone(b: &mut Batch, msg: i64) -> Result<bool, StoreError> {
    let Some(t) = changeable(b.c, msg)? else { return Ok(false) };
    if t.sender != ME && !(t.group && admin(b.c, t.chat)?) {
        return Ok(false);
    }
    // One still waiting to go has no limit yet: its time becomes WhatsApp's once it went.
    if t.sender == ME && t.ack > 0 && b.now_ms - t.ts_ms >= DELETE_FOR_EVERYONE_MS {
        b.count("changes_deletes_for_everyone_too_late");
        return Ok(false);
    }
    let asked: i64 = row!(b.c, BigInt, "SELECT count(*) FROM outbox WHERE msg_id = ? AND kind = ?", msg, Kind::Revoke as i64)?.unwrap_or(0);
    if asked > 0 {
        return Ok(true);
    }
    queue(b, &t, msg, Kind::Revoke, &json!({ "admin": t.sender != ME }), 0)?;
    b.count("changes_deletes_for_everyone");
    Ok(true)
}

/// Delete for me: the message leaves the screen at once, and the phone hears of it after `undo_ms`,
/// unless the user's Undo (`undo_delete`) comes first. Its content goes only then. A "deleted" row
/// too (d13 retest: "Couldn't delete this message"): the phone hears of it under its delete's ID
/// (`due`).
pub(crate) fn delete_for_me(b: &mut Batch, msg: i64, undo_ms: i64) -> Result<bool, StoreError> {
    let Some(t) = target(b.c, msg)?.filter(|t| !t.hidden && t.kind != MISSING && !t.failed) else { return Ok(false) };
    queue(b, &t, msg, Kind::DeleteForMe, &json!({}), b.now_ms + undo_ms.clamp(0, LONGEST_WAIT_MS))?;
    sql!(b.c, "UPDATE message SET deleted_for_me = 1, rev = ? WHERE msg_id = ?", b.rev, msg)?;
    b.count("changes_deletes_for_me");
    Ok(true)
}

/// The user's Undo of a delete for me (`undo` true) puts the message back; or the Undo time is over
/// (the notice closed): it goes now. `false`: nothing waited.
pub(crate) fn undo_delete(b: &mut Batch, msg: i64, undo: bool) -> Result<bool, StoreError> {
    let kind = Kind::DeleteForMe as i64;
    if !undo {
        let went = sql!(b.c, "UPDATE outbox SET next_attempt_ms = 0 WHERE msg_id = ? AND kind = ? AND state = ? AND attempts = 0", msg, kind, WAITING)?;
        return Ok(went > 0);
    }
    let found: Option<i64> = row!(
        b.c,
        BigInt,
        "DELETE FROM outbox WHERE msg_id = ? AND kind = ? AND state = ? AND attempts = 0 RETURNING chat_id",
        msg,
        kind,
        WAITING,
    )?;
    let Some(chat) = found else { return Ok(false) };
    sql!(b.c, "UPDATE message SET deleted_for_me = 0, rev = ? WHERE msg_id = ?", b.rev, msg)?;
    b.touch(chat);
    b.count("changes_deletes_undone");
    Ok(true)
}

/// Star or unstar `msg`, at once; the phone hears of it through its settings.
pub(crate) fn star(b: &mut Batch, msg: i64, starred: bool) -> Result<bool, StoreError> {
    let Some(t) = changeable(b.c, msg)? else { return Ok(false) };
    let was = row!(b.c, Bool, "SELECT starred FROM message WHERE msg_id = ?", msg)?.unwrap_or(false);
    match waiting(b, msg, Kind::Star)? {
        Some((id, mut payload)) => {
            payload["starred"] = json!(starred);
            set_payload(b, id, &payload)?;
            changed(b, t.chat, msg)?;
        }
        None if was == starred => return Ok(true),
        None => {
            queue(b, &t, msg, Kind::Star, &json!({ "starred": starred, "was": was }), 0)?;
        }
    }
    app_state::set_star(b, msg, starred, b.now_ms)?;
    b.count("changes_stars");
    Ok(true)
}

/// The chat's pins now, newest first: (message, pinned at).
fn pins(c: &mut SqliteConnection, chat: i64, now_ms: i64) -> Result<Vec<(i64, i64)>, StoreError> {
    rows::<(BigInt, BigInt), (i64, i64)>(
        c,
        "SELECT p.msg_id, p.ts_ms FROM pin AS p JOIN message AS m ON m.msg_id = p.msg_id
         WHERE m.chat_id = ? AND p.pinned = 1 AND p.ends_ms > ? AND m.revoked = 0 AND m.deleted_for_me = 0
         ORDER BY p.ts_ms DESC",
        &[chat.into(), now_ms.into()],
    )
}

/// What the pin row of `msg` is now, to be put back after a refusal.
fn pin_row(c: &mut SqliteConnection, msg: i64) -> Result<Value, StoreError> {
    let found: Option<(i64, i64, i64, i64)> =
        row!(c, (BigInt, BigInt, BigInt, BigInt), "SELECT pinned, pinned_by, ts_ms, ends_ms FROM pin WHERE msg_id = ?", msg)?;
    Ok(found.map_or(Value::Null, |(pinned, by, ts, ends)| json!({ "pinned": pinned, "by": by, "tsMs": ts, "endsMs": ends })))
}

/// Pins `msg` for everyone for `duration_s`, or for always (`ALWAYS_PIN_S`). With four pins already, the oldest is unpinned first,
/// as on the phone (the app asks before). `false`: it can't be pinned here.
pub(crate) fn pin(b: &mut Batch, msg: i64, duration_s: i64) -> Result<bool, StoreError> {
    let Some(t) = changeable(b.c, msg)? else { return Ok(false) };
    pin_target(b, msg, &t, duration_s)
}

/// Pins the whole album photo or video `item` is in, as the phone does: its header, which the store keeps
/// as a row of the missing kind, made here if nothing pointed to it before (joined-build test). `false`:
/// `item` is in no album, or can't be pinned here.
pub(crate) fn pin_album(b: &mut Batch, item: i64, duration_s: i64) -> Result<bool, StoreError> {
    let Some(t) = changeable(b.c, item)? else { return Ok(false) };
    let Some(album) = album_of(b, item)? else { return Ok(false) };
    let Some(header) = messages::row_for(b, t.chat, t.sender, &album)? else { return Ok(false) };
    let Some(h) = target(b.c, header)?.filter(|h| !h.deleted) else { return Ok(false) };
    pin_target(b, header, &h, duration_s)
}

fn pin_target(b: &mut Batch, msg: i64, t: &Target, duration_s: i64) -> Result<bool, StoreError> {
    if !can_pin(b.c, t.chat)? {
        return Ok(false);
    }
    let now = b.now_ms;
    let current = pins(b.c, t.chat, now)?;
    if current.iter().any(|(pinned, _)| *pinned == msg) {
        return Ok(true);
    }
    for (oldest, _) in current.iter().skip(usize::try_from(MOST_PINS - 1).unwrap_or(3)) {
        unpin(b, *oldest)?;
    }
    let duration_s = if duration_s == ALWAYS_PIN_S { ALWAYS_PIN_S } else { duration_s.clamp(60, 30 * 24 * 60 * 60) };
    let was = pin_row(b.c, msg)?;
    queue(b, t, msg, Kind::Pin, &json!({ "durationS": duration_s, "was": was }), 0)?;
    set_pin(b, msg, true, ME, now, pin_ends(now, duration_s))?;
    b.count("changes_pins");
    Ok(true)
}

/// Unpins `msg` for everyone.
pub(crate) fn unpin(b: &mut Batch, msg: i64) -> Result<bool, StoreError> {
    let Some(t) = target(b.c, msg)? else { return Ok(false) };
    let was = pin_row(b.c, msg)?;
    if was.get("pinned").and_then(Value::as_i64) != Some(1) {
        return Ok(false);
    }
    queue(b, &t, msg, Kind::Unpin, &json!({ "was": was }), 0)?;
    set_pin(b, msg, false, ME, b.now_ms, 0)?;
    b.count("changes_unpins");
    Ok(true)
}

/// Sets the pin row of `msg`, whoever pinned or unpinned it, from this PC or another device.
pub(crate) fn set_pin(b: &mut Batch, msg: i64, pinned: bool, by: i64, ts_ms: i64, ends_ms: i64) -> Result<usize, StoreError> {
    sql!(
        b.c,
        "INSERT INTO pin (msg_id, pinned, pinned_by, ts_ms, ends_ms) VALUES (?, ?, ?, ?, ?)
         ON CONFLICT (msg_id) DO UPDATE SET pinned = excluded.pinned, pinned_by = excluded.pinned_by,
             ts_ms = excluded.ts_ms, ends_ms = excluded.ends_ms WHERE excluded.ts_ms >= pin.ts_ms",
        msg,
        pinned,
        by,
        ts_ms,
        ends_ms,
    )
}

/// A change that is due to go.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Due {
    pub(crate) outbox_id: i64,
    pub(crate) chat_id: i64,
    pub(crate) msg_id: i64,
    pub(crate) kind: Kind,
    pub(crate) payload: Value,
    /// The chat's address, as texts go.
    pub(crate) to: String,
    pub(crate) group: bool,
    /// The message's own ID and who wrote it.
    pub(crate) wa_id: String,
    pub(crate) from_me: bool,
    /// The writer's address, for a group's message from someone else.
    pub(crate) author: Option<String>,
    pub(crate) ts_ms: i64,
    pub(crate) attempts: i64,
    pub(crate) unanswered: bool,
    pub(crate) late_from_ms: i64,
}

/// The changes due now, oldest first, one at a time per message: changes to different messages
/// don't wait for each other (a delete for me waits for its Undo time). A change to the user's own
/// message waits until WhatsApp has that message; one to a message that will never go is put back.
pub(crate) fn due(c: &mut SqliteConnection, now_ms: i64) -> Result<Vec<Due>, StoreError> {
    type Columns = (
        (BigInt, BigInt, BigInt, BigInt, Binary, BigInt, BigInt, BigInt),
        (Nullable<Text>, BigInt, Nullable<Text>, BigInt, Nullable<Text>, BigInt, BigInt, Bool),
        (Nullable<Text>, Nullable<BigInt>, Nullable<Text>),
    );
    type Found = (
        (i64, i64, i64, i64, Vec<u8>, i64, i64, i64),
        (Option<String>, i64, Option<String>, i64, Option<String>, i64, i64, bool),
        (Option<String>, Option<i64>, Option<String>),
    );
    // A delete for me of a "deleted" row names its delete, as the phone does (`messages::revoke`).
    let found = rows::<Columns, Found>(
        c,
        &format!(
            "SELECT o.outbox_id, o.chat_id, o.msg_id, o.kind, o.payload, o.state, o.attempts, o.next_attempt_ms,
                    coalesce(ch.jid, p.lid, p.pn), ch.kind, m.wa_id, m.sender_key, coalesce(s.lid, s.pn), m.ts_ms,
                    CASE WHEN m.kind = 0 THEN 1 ELSE m.ack END, m.send_error IS NOT NULL,
                    r.revoke_id, r.revoke_by, (SELECT coalesce(v.lid, v.pn) FROM person AS v WHERE v.person_id = r.revoke_by)
             FROM outbox AS o
             JOIN chat AS ch ON ch.chat_id = o.chat_id
             LEFT JOIN person AS p ON p.person_id = ch.person_id
             JOIN message AS m ON m.msg_id = o.msg_id
             LEFT JOIN person AS s ON s.person_id = m.sender_key
             LEFT JOIN (SELECT msg_id, json_extract(details, '$.revoke_id') AS revoke_id, json_extract(details, '$.revoke_by') AS revoke_by
                        FROM message WHERE revoked = 1 AND json_valid(details)) AS r ON r.msg_id = m.msg_id AND o.kind = {} AND r.revoke_id IS NOT NULL
             WHERE o.kind IN {KINDS}
             ORDER BY o.outbox_id",
            Kind::DeleteForMe as i64
        ),
        &[],
    )?;
    let mut waiting_messages = Vec::new();
    let mut due = Vec::new();
    for ((outbox_id, chat_id, msg_id, kind, payload, state, attempts, next_ms), (to, chat_kind, wa_id, sender, author, ts_ms, ack, failed), revoke) in found {
        if waiting_messages.contains(&msg_id) {
            continue;
        }
        waiting_messages.push(msg_id);
        let (Some(kind), Some(wa_id)) = (Kind::of(kind), wa_id) else { continue };
        // As for texts, no wait is longer than the longest; one that ends later began before the
        // clock was set back.
        if next_ms > now_ms && next_ms <= now_ms + LONGEST_WAIT_MS {
            continue;
        }
        // The user's own message that WhatsApp hasn't taken yet: the change waits for it. One that
        // failed is left to `drop_dead`. A message the store has only by its ID, as an album's header,
        // WhatsApp has (its ack is taken as 1 above).
        if sender == ME && (ack == 0 || failed) {
            continue;
        }
        let (wa_id, key_sender, author) = match revoke {
            (Some(revoke_id), Some(by), by_address) => (revoke_id, by, by_address),
            _ => (wa_id, sender, author),
        };
        due.push(Due {
            outbox_id,
            chat_id,
            msg_id,
            kind,
            payload: serde_json::from_slice(&payload).unwrap_or(Value::Null),
            to: to.unwrap_or_default(),
            group: chat_kind == 1,
            wa_id,
            from_me: key_sender == ME,
            author: author.filter(|_| key_sender != ME),
            ts_ms,
            attempts,
            unanswered: state == WRITTEN,
            late_from_ms: next_ms,
        });
    }
    Ok(due)
}

/// Changes to a message that will never go (the user's own message ended "Not sent"), or that is
/// gone: they are put back and said, as a refusal is.
fn dead() -> String {
    format!(
        "kind IN {KINDS} AND (msg_id IS NULL OR NOT EXISTS (SELECT 1 FROM message AS m WHERE m.msg_id = outbox.msg_id)
         OR EXISTS (SELECT 1 FROM message AS m WHERE m.msg_id = outbox.msg_id AND m.sender_key = 0 AND m.ack = 0 AND m.send_error IS NOT NULL))"
    )
}

pub(crate) fn any_dead(c: &mut SqliteConnection) -> Result<bool, StoreError> {
    Ok(row!(c, BigInt, &format!("SELECT count(*) FROM outbox WHERE {}", dead()))?.unwrap_or(0) > 0)
}

pub(crate) fn drop_dead(b: &mut Batch) -> Result<(), StoreError> {
    let dead = rows::<BigInt, i64>(b.c, &format!("SELECT outbox_id FROM outbox WHERE {}", dead()), &[])?;
    for outbox_id in dead {
        refused(b, outbox_id, "changes_to_unsent_messages")?;
    }
    Ok(())
}

fn wait_ms(attempts: i64) -> i64 {
    (FIRST_WAIT_MS << attempts.clamp(0, 16)).min(LONGEST_WAIT_MS)
}

/// The library took the change. `sent_id`: the ID of the message it went as, whose ack ends it; none
/// for a change through the phone's settings, which is done now. `counts`: a try before it got no ack.
pub(crate) fn written(b: &mut Batch, outbox_id: i64, sent_id: Option<&str>, counts: bool) -> Result<(), StoreError> {
    let Some(sent_id) = sent_id else { return done(b, outbox_id, None) };
    let attempts: i64 = row!(b.c, BigInt, "SELECT attempts FROM outbox WHERE outbox_id = ?", outbox_id)?.unwrap_or(0) + i64::from(counts);
    if attempts >= MOST_TRIES {
        return refused(b, outbox_id, "changes_given_up_unanswered");
    }
    sql!(
        b.c,
        "UPDATE outbox SET state = ?, attempts = ?, next_attempt_ms = ?, sent_id = ? WHERE outbox_id = ?",
        WRITTEN,
        attempts,
        b.now_ms + wait_ms(attempts),
        sent_id,
        outbox_id,
    )?;
    b.count("changes_written");
    // Its ack came first (the store is written by one thread, so it is either here or still to come).
    let early: Option<(Option<i64>, Option<i64>)> =
        row!(b.c, (Nullable<BigInt>, Nullable<BigInt>), "DELETE FROM early_ack WHERE sent_id = ? RETURNING error, ts_ms", sent_id)?;
    if let Some((error, ts_ms)) = early {
        match error {
            Some(_) => refused(b, outbox_id, "changes_refused")?,
            None => done(b, outbox_id, ts_ms)?,
        }
    }
    Ok(())
}

/// The library couldn't take it. As for texts: only a try on an up connection counts.
pub(crate) fn not_written(b: &mut Batch, outbox_id: i64, connected: bool) -> Result<(), StoreError> {
    if !connected {
        sql!(b.c, "UPDATE outbox SET state = ?, next_attempt_ms = 0 WHERE outbox_id = ?", WAITING, outbox_id)?;
        return Ok(());
    }
    let attempts: i64 = row!(b.c, BigInt, "SELECT attempts + 1 FROM outbox WHERE outbox_id = ?", outbox_id)?.unwrap_or(1);
    if attempts >= MOST_TRIES {
        return refused(b, outbox_id, "changes_given_up_after_errors");
    }
    sql!(
        b.c,
        "UPDATE outbox SET state = ?, attempts = ?, next_attempt_ms = ? WHERE outbox_id = ?",
        WAITING,
        attempts,
        b.now_ms + wait_ms(attempts - 1),
        outbox_id,
    )?;
    b.count("changes_failed_while_connected");
    Ok(())
}

/// The connection went: what waited for its ack goes again on the next one, uncounted.
pub(crate) fn connection_lost(b: &mut Batch) -> Result<(), StoreError> {
    sql!(b.c, &format!("UPDATE outbox SET state = ?, next_attempt_ms = 0 WHERE kind IN {KINDS} AND state = ?"), WAITING, WRITTEN)?;
    Ok(())
}

/// When the next change is due after `now_ms`, if one waits for a time.
pub(crate) fn next_due(c: &mut SqliteConnection, now_ms: i64) -> Result<Option<i64>, StoreError> {
    row!(c, Nullable<BigInt>, &format!("SELECT min(next_attempt_ms) FROM outbox WHERE kind IN {KINDS} AND next_attempt_ms > ?"), now_ms)
        .map(Option::flatten)
}

/// WhatsApp's ack for an ID that is no message of the user's: a change's, or one whose change isn't
/// marked as written yet, which is kept for it a while. `error`: its refusal.
pub(crate) fn server_ack(b: &mut Batch, sent_id: &str, error: Option<i64>, ts_ms: Option<i64>) -> Result<(), StoreError> {
    let found: Option<i64> = row!(b.c, BigInt, &format!("SELECT outbox_id FROM outbox WHERE sent_id = ? AND kind IN {KINDS}"), sent_id)?;
    match (found, error) {
        (Some(outbox_id), Some(_)) => refused(b, outbox_id, "changes_refused"),
        (Some(outbox_id), None) => done(b, outbox_id, ts_ms),
        (None, _) => {
            sql!(b.c, "DELETE FROM early_ack WHERE at_ms < ?", b.now_ms - EARLY_ACK_MS)?;
            sql!(
                b.c,
                "INSERT OR REPLACE INTO early_ack (sent_id, error, ts_ms, at_ms) VALUES (?, ?, ?, ?)",
                sent_id,
                error,
                ts_ms,
                b.now_ms,
            )?;
            Ok(())
        }
    }
}

/// The row as `done` and `refused` need it: chat, message, kind, payload and the ID it went as.
fn take(b: &mut Batch, outbox_id: i64) -> Result<Option<(i64, i64, Kind, Value, Option<String>)>, StoreError> {
    let found: Option<(i64, Option<i64>, i64, Vec<u8>, Option<String>)> = row!(
        b.c,
        (BigInt, Nullable<BigInt>, BigInt, Binary, Nullable<Text>),
        &format!("DELETE FROM outbox WHERE outbox_id = ? AND kind IN {KINDS} RETURNING chat_id, msg_id, kind, payload, sent_id"),
        outbox_id,
    )?;
    Ok(found.and_then(|(chat, msg, kind, payload, sent_id)| {
        Some((chat, msg?, Kind::of(kind)?, serde_json::from_slice(&payload).unwrap_or(Value::Null), sent_id))
    }))
}

/// WhatsApp has the change (`ts_ms`: its time, when the ack said it).
fn done(b: &mut Batch, outbox_id: i64, ts_ms: Option<i64>) -> Result<(), StoreError> {
    let Some((chat, msg, kind, _, sent_id)) = take(b, outbox_id)? else { return Ok(()) };
    let at = ts_ms.unwrap_or(b.now_ms);
    match kind {
        Kind::Revoke => {
            if let Some(t) = target(b.c, msg)? {
                messages::revoke(b, chat, t.sender, &t.wa_id, at, sent_id.as_deref().map(|id| (id, ME)))?;
            }
            // What else waited for it is moot now.
            sql!(b.c, &format!("DELETE FROM outbox WHERE msg_id = ? AND kind IN {KINDS}"), msg)?;
        }
        Kind::DeleteForMe => messages::clear_if_deleted(b, msg)?,
        Kind::Edit => {
            if let Some(sent_id) = sent_id.as_deref() {
                messages::keep_id(b, msg, messages::EDIT_ID, sent_id)?;
            }
        }
        // A keep's own ID gets receipts too: kept on the message, so they make no hidden row (`receipts`).
        Kind::Keep | Kind::Unkeep => {
            if let Some(sent_id) = sent_id.as_deref() {
                messages::keep_id(b, msg, messages::KEEP_ID, sent_id)?;
            }
        }
        Kind::Pin => {
            // The phone shows "You pinned a message"; so does this PC, under the pin's own ID.
            if let Some(sent_id) = sent_id.as_deref() {
                let arrival = messages::Arrival { chat, sender: ME, wa_id: sent_id, ts_ms: at, ack: 1, starred: false, expires_ms: 0, by_admin: false, live: false };
                messages::add_notice(b, &arrival, "pinned")?;
            }
        }
        _ => {}
    }
    changed(b, chat, msg)?;
    b.count("changes_done");
    Ok(())
}

/// WhatsApp didn't take the change, or it can't go: what was there comes back, if nothing newer
/// changed it meanwhile, and the app hears of it (`refusals`).
fn refused(b: &mut Batch, outbox_id: i64, counter: &'static str) -> Result<(), StoreError> {
    let Some((chat, msg, kind, payload, _)) = take(b, outbox_id)? else { return Ok(()) };
    match kind {
        Kind::React => {
            let mine = payload["emoji"].as_str().unwrap_or_default();
            match payload["was"].as_str() {
                Some(was) => sql!(
                    b.c,
                    "UPDATE reaction SET emoji = ?, ts_ms = ? WHERE msg_id = ? AND sender_key = 0 AND emoji = ?",
                    was,
                    payload["wasTsMs"].as_i64().unwrap_or(0),
                    msg,
                    mine,
                )?,
                None => sql!(b.c, "DELETE FROM reaction WHERE msg_id = ? AND sender_key = 0 AND emoji = ?", msg, mine)?,
            };
        }
        Kind::Edit => {
            sql!(
                b.c,
                "UPDATE message SET text = ?, edited_ts_ms = ? WHERE msg_id = ? AND text = ?",
                payload["was"].as_str(),
                payload["wasEditedTsMs"].as_i64().unwrap_or(0),
                msg,
                payload["text"].as_str(),
            )?;
        }
        Kind::DeleteForMe => {
            sql!(b.c, "UPDATE message SET deleted_for_me = 0 WHERE msg_id = ? AND revoked = 0", msg)?;
        }
        Kind::Star => {
            let (starred, was) = (payload["starred"].as_bool().unwrap_or(false), payload["was"].as_bool().unwrap_or(false));
            sql!(b.c, "UPDATE message SET starred = ? WHERE msg_id = ? AND starred = ?", was, msg, starred)?;
        }
        Kind::Pin | Kind::Unpin => {
            let was = &payload["was"];
            match was.get("pinned").and_then(Value::as_i64) {
                Some(pinned) => {
                    sql!(
                        b.c,
                        "UPDATE pin SET pinned = ?, pinned_by = ?, ts_ms = ?, ends_ms = ? WHERE msg_id = ? AND pinned_by = 0",
                        pinned,
                        was["by"].as_i64().unwrap_or(ME),
                        was["tsMs"].as_i64().unwrap_or(0),
                        was["endsMs"].as_i64().unwrap_or(0),
                        msg,
                    )?;
                }
                None => {
                    sql!(b.c, "DELETE FROM pin WHERE msg_id = ? AND pinned_by = 0", msg)?;
                }
            }
        }
        Kind::Keep | Kind::Unkeep => super::keeps::put_back(b, msg, &payload)?,
        Kind::Revoke => {}
    }
    note_refusal(b, chat, msg, kind as i64)?;
    changed(b, chat, msg)?;
    b.count(counter);
    Ok(())
}

/// Keeps a refusal for the app: of a change to message `msg` (a `Kind`), or to chat `chat` with `msg` 0
/// (`chat_changes`). Only the newest few.
pub(crate) fn note_refusal(b: &mut Batch, chat: i64, msg: i64, kind: i64) -> Result<(), StoreError> {
    sql!(b.c, "DELETE FROM refusal WHERE refusal_id <= (SELECT max(refusal_id) FROM refusal) - ?", KEPT_REFUSALS)?;
    sql!(b.c, "INSERT INTO refusal (chat_id, msg_id, kind, at_ms) VALUES (?, ?, ?, ?)", chat, msg, kind, b.now_ms)?;
    Ok(())
}

/// A refusal for the app: the chat, the message (0 for a change to the chat) and what didn't go, by its
/// name in the app's events (`Kind::name`, `chat_changes::refusal_name`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Refusal {
    pub(crate) id: i64,
    pub(crate) chat: i64,
    pub(crate) msg: i64,
    pub(crate) kind: &'static str,
}

/// The refusals after `after`, oldest first.
pub(crate) fn refusals(c: &mut SqliteConnection, after: i64) -> Result<Vec<Refusal>, StoreError> {
    let found = rows::<(BigInt, BigInt, BigInt, BigInt), (i64, i64, i64, i64)>(
        c,
        "SELECT refusal_id, chat_id, msg_id, kind FROM refusal WHERE refusal_id > ? ORDER BY refusal_id",
        &[after.into()],
    )?;
    Ok(found
        .into_iter()
        .filter_map(|(id, chat, msg, kind)| {
            let name = Kind::of(kind).map(Kind::name).or_else(|| super::chat_changes::refusal_name(kind))?;
            Some(Refusal { id, chat, msg, kind: name })
        })
        .collect())
}

/// The newest refusal's number: the app hears only of those after it.
pub(crate) fn newest_refusal(c: &mut SqliteConnection) -> Result<i64, StoreError> {
    Ok(row!(c, Nullable<BigInt>, "SELECT max(refusal_id) FROM refusal")?.flatten().unwrap_or(0))
}

/// What `Row::pending` is, in SQL, for the message table as `m`: one bit per kind of change that waits,
/// the lowest for `Kind::React`. Read through the index on the outbox's messages, without sorting.
pub(crate) fn pending_sql(m: &str) -> String {
    let bits: Vec<String> = Kind::ALL.iter().map(|kind| format!("max(o.kind = {}) * {}", *kind as i64, 1 << (*kind as i64 - FIRST))).collect();
    format!("coalesce((SELECT {} FROM outbox AS o WHERE o.msg_id = {m}.msg_id), 0)", bits.join(" + "))
}
