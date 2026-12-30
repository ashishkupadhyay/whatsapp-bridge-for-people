//! What the user changed on the phone: pin, mute, archive, star, delete and the rest
//! (REL-STATE-02). Each change has its time, and the newest one wins, so repeats and a snapshot
//! that arrives late do no harm.
//!
//! WhatsApp keeps the changes in a few collections, each with a version. The library moves its own
//! version on before we hear of the changes, so an app that stops in between would never get them.
//! So the store keeps a version too, which moves on after the changes or with them. Where it is
//! behind the library's, some were missed, and `Session` has the whole collection sent again.

use super::messages::{delete_for_me, row_for};
use super::receipts::read_up_to;
use crate::engine::batch::Batch;
use crate::engine::identity::{self, Ids, ME, Name};
use crate::engine::store::StoreError;
use crate::engine::store::sql::{row, rows, sql};
use diesel::sql_types::{BigInt, Nullable, Text};
use diesel::sqlite::SqliteConnection;
use wa::sync_action_value::SyncActionMessageRange;
use whatsapp_rust::Jid;
use whatsapp_rust::chrono::{DateTime, Utc};
use whatsapp_rust::types::events::{AppStateApplied, AppStateSyncFailed, Event};
use whatsapp_rust::waproto::whatsapp as wa;

/// `applied_change.action`.
#[derive(Clone, Copy)]
pub(crate) enum Action {
    Pin = 1,
    Mute = 2,
    Archive = 3,
    Lock = 4,
    Read = 5,
    Star = 6,
    /// Not about one chat: the phone's setting, under ID 0.
    UnarchiveChats = 7,
}

/// `app_state_version.version` of a collection that has to come again as a whole.
const BEHIND: i64 = -1;

/// The settings that belong to a chat, with their column.
const CHAT_SETTINGS: [(Action, &str); 5] = [
    (Action::Pin, "pinned_ts_ms"),
    (Action::Mute, "muted_until_ms"),
    (Action::Archive, "archived"),
    (Action::Lock, "locked"),
    (Action::Read, "marked_unread"),
];

/// Applies `event` if it is a change made on the phone. `false`: it is something else.
pub(crate) fn apply(b: &mut Batch, event: &Event) -> Result<bool, StoreError> {
    match event {
        Event::PinUpdate(e) => {
            let at = time(e.timestamp, e.action_timestamp);
            let pinned = e.action.pinned.unwrap_or_default();
            set(b, &e.jid, Action::Pin, "UPDATE chat SET pinned_ts_ms = ? WHERE chat_id = ?", if pinned { at.max(1) } else { 0 }, at)?;
        }
        Event::MuteUpdate(e) => {
            let until = match (e.action.muted.unwrap_or_default(), e.action.mute_end_timestamp) {
                (false, _) => 0,
                (true, Some(end)) if end > 0 => end,
                (true, _) => -1,
            };
            let at = time(e.timestamp, e.action_timestamp);
            if let Some(chat) = set(b, &e.jid, Action::Mute, "UPDATE chat SET muted_until_ms = ? WHERE chat_id = ?", until, at)? {
                // A newer change from the phone wins over one still waiting here (E1).
                crate::engine::chat_changes::phone_changed(b, chat, at)?;
            }
        }
        Event::ArchiveUpdate(e) => {
            let at = time(e.timestamp, e.action_timestamp);
            let archived = e.action.archived.unwrap_or_default();
            set(b, &e.jid, Action::Archive, "UPDATE chat SET archived = ? WHERE chat_id = ?", archived.into(), at)?;
        }
        Event::LockChatUpdate(e) => {
            let at = time(e.timestamp, e.action_timestamp);
            let locked = e.action.locked.unwrap_or_default();
            set(b, &e.jid, Action::Lock, "UPDATE chat SET locked = ? WHERE chat_id = ?", locked.into(), at)?;
        }
        Event::MarkChatAsReadUpdate(e) => {
            let at = time(e.timestamp, e.action_timestamp);
            let read = e.action.read.unwrap_or_default();
            let unread = "UPDATE chat SET marked_unread = ? WHERE chat_id = ?";
            if let (Some(chat), true) = (set(b, &e.jid, Action::Read, unread, (!read).into(), at)?, read) {
                read_up_to(b, chat, last_message(e.action.message_range.as_option()).unwrap_or(at), i64::MAX)?;
            }
        }
        Event::StarUpdate(e) => {
            let Some((chat, sender)) = message_owner(b, &e.chat_jid, e.participant_jid.as_ref(), e.from_me)? else {
                return Ok(true);
            };
            let Some(message) = row_for(b, chat, sender, &e.message_id)? else { return Ok(true) };
            set_star(b, message, e.action.starred.unwrap_or_default(), time(e.timestamp, e.action_timestamp))?;
            b.touch(chat);
        }
        Event::DeleteMessageForMeUpdate(e) => {
            if let Some((chat, sender)) = message_owner(b, &e.chat_jid, e.participant_jid.as_ref(), e.from_me)? {
                delete_for_me(b, chat, sender, &e.message_id)?;
            }
        }
        Event::ClearChatUpdate(e) => {
            let up_to = last_message(e.action.message_range.as_option());
            clear(b, &e.jid, up_to.unwrap_or(time(e.timestamp, e.action_timestamp)), e.delete_starred, false)?;
        }
        Event::DeleteChatUpdate(e) => {
            let up_to = last_message(e.action.message_range.as_option());
            clear(b, &e.jid, up_to.unwrap_or(time(e.timestamp, e.action_timestamp)), true, true)?;
        }
        Event::ContactUpdate(e) => {
            let mut ids = Ids::parse([e.action.lid_jid.as_deref(), e.action.pn_jid.as_deref()]);
            ids.add(&e.jid);
            if let Some(person) = identity::person(b, &ids)? {
                let name = e.action.full_name.as_deref().or(e.action.first_name.as_deref());
                identity::set_name(b, person, Name::Saved, name)?;
                identity::set_name(b, person, Name::First, e.action.first_name.as_deref())?;
            }
        }
        // What follows from it isn't done yet: whether the phone tells about each chat itself has to
        // be seen first (plan-09 phase E).
        Event::UnarchiveChatsUpdate(e) => {
            if is_newest(b, Action::UnarchiveChats, 0, e.timestamp.timestamp_millis())? {
                let keep = "INSERT INTO meta (key, value) VALUES ('unarchive_chats', ?)
                            ON CONFLICT (key) DO UPDATE SET value = excluded.value";
                sql!(b.c, keep, e.unarchive_chats)?;
            }
        }
        Event::ContactRemoved(e) => {
            if let Some(person) = identity::person(b, &Ids::of([&e.jid]))? {
                identity::set_name(b, person, Name::Saved, None)?;
                identity::set_name(b, person, Name::First, None)?;
            }
        }
        _ => return Ok(false),
    }
    b.count("phone_changes");
    Ok(true)
}

/// A page of a collection's changes is stored, up to here.
pub(crate) fn page_applied(b: &mut Batch, page: &AppStateApplied) -> Result<(), StoreError> {
    let [from, version] = [page.from, page.version].map(|version| i64::try_from(version).unwrap_or(i64::MAX));
    let known = version_of(b.c, &page.collection)?;
    // A page from 0 is the whole collection.
    let missed = from > 0 && from > known;
    if missed && known != BEHIND {
        b.count("phone_changes_missed");
    }
    set_version(b, &page.collection, if missed { BEHIND } else { version })
}

/// Collections the library couldn't bring. Refused ones too: a later connection asks again.
pub(crate) fn failed(b: &mut Batch, failed: &AppStateSyncFailed) -> Result<(), StoreError> {
    failed.fatal.iter().chain(&failed.retryable).try_for_each(|collection| ask_again(b, collection, "phone_changes_failed"))
}

/// A collection that has to come as a whole. `why` is counted.
pub(crate) fn ask_again(b: &mut Batch, collection: &str, why: &'static str) -> Result<(), StoreError> {
    b.count(why);
    set_version(b, collection, BEHIND)
}

/// Compares with the versions the library has, which must be at rest: a page it has stored and not
/// told us about yet would look missed.
pub(crate) fn compare(b: &mut Batch, theirs: &[(String, u64)]) -> Result<(), StoreError> {
    for (collection, version) in theirs {
        let known = version_of(b.c, collection)?;
        if known != BEHIND && i64::try_from(*version).unwrap_or(i64::MAX) > known {
            b.count("phone_changes_missed");
            set_version(b, collection, BEHIND)?;
        }
    }
    Ok(())
}

/// The collections that have to come again.
pub(crate) fn behind(c: &mut SqliteConnection) -> Result<Vec<String>, StoreError> {
    rows::<Text, _>(c, "SELECT collection FROM app_state_version WHERE version = ? ORDER BY collection", &[BEHIND.into()])
}

fn version_of(c: &mut SqliteConnection, collection: &str) -> Result<i64, StoreError> {
    Ok(row!(c, BigInt, "SELECT version FROM app_state_version WHERE collection = ?", collection)?.unwrap_or_default())
}

fn set_version(b: &mut Batch, collection: &str, version: i64) -> Result<(), StoreError> {
    sql!(
        b.c,
        "INSERT INTO app_state_version (collection, version, applied_ms) VALUES (?, ?, ?)
         ON CONFLICT (collection) DO UPDATE SET version = excluded.version, applied_ms = excluded.applied_ms",
        collection,
        version,
        b.now_ms,
    )?;
    Ok(())
}

/// For two chats that turned out to be one: of each setting, the one that was changed last.
pub(crate) fn merge_chat_settings(b: &mut Batch, into: i64, from: i64) -> Result<(), StoreError> {
    for (action, column) in CHAT_SETTINGS {
        let at: Option<i64> =
            row!(b.c, BigInt, "SELECT ts_ms FROM applied_change WHERE action = ? AND id = ?", action as i64, from)?;
        if let Some(at) = at
            && is_newest(b, action, into, at)?
        {
            let copy = format!("UPDATE chat SET {column} = (SELECT f.{column} FROM chat AS f WHERE f.chat_id = ?) WHERE chat_id = ?");
            sql!(b.c, &copy, from, into)?;
        }
        sql!(b.c, "DELETE FROM applied_change WHERE action = ? AND id = ?", action as i64, from)?;
    }
    Ok(())
}

/// The same for two rows that turned out to be one message.
pub(crate) fn merge_star(b: &mut Batch, into: i64, from: i64) -> Result<(), StoreError> {
    let other: Option<(i64, Option<i64>)> = row!(
        b.c,
        (BigInt, Nullable<BigInt>),
        "SELECT starred, (SELECT ts_ms FROM applied_change WHERE action = ? AND id = msg_id) FROM message WHERE msg_id = ?",
        Action::Star as i64,
        from,
    )?;
    match other {
        Some((0, None)) | None => {}
        Some((starred, at)) => set_star(b, into, starred != 0, at.unwrap_or_default())?,
    }
    sql!(b.c, "DELETE FROM applied_change WHERE action = ? AND id = ?", Action::Star as i64, from)?;
    Ok(())
}

/// `at` is 0 for a star that came with the history.
pub(crate) fn set_star(b: &mut Batch, message: i64, starred: bool, at: i64) -> Result<(), StoreError> {
    if is_newest(b, Action::Star, message, at)? {
        sql!(b.c, "UPDATE message SET starred = ?, rev = ? WHERE msg_id = ?", starred, b.rev, message)?;
    }
    Ok(())
}

/// A setting as the history has it. It has no time, so any change that has one is newer.
pub(crate) fn set_from_history(b: &mut Batch, chat: i64, action: Action, value: i64) -> Result<(), StoreError> {
    let Some((_, column)) = CHAT_SETTINGS.into_iter().find(|(setting, _)| *setting as i64 == action as i64) else {
        return Ok(());
    };
    if is_newest(b, action, chat, 0)? {
        sql!(b.c, &format!("UPDATE chat SET {column} = ? WHERE chat_id = ?"), value, chat)?;
    }
    Ok(())
}

fn time(event: DateTime<Utc>, action: Option<DateTime<Utc>>) -> i64 {
    action.unwrap_or(event).timestamp_millis()
}

/// The time of the last message a change covers. WhatsApp gives it in seconds.
fn last_message(range: Option<&SyncActionMessageRange>) -> Option<i64> {
    let seconds = range?.last_message_timestamp.filter(|&seconds| seconds > 0)?;
    seconds.checked_mul(1000)
}

/// Sets one of a chat's settings, unless a newer change did. Returns the chat if it was set.
fn set(b: &mut Batch, jid: &Jid, action: Action, update: &str, value: i64, at: i64) -> Result<Option<i64>, StoreError> {
    let Some(chat) = identity::chat(b, jid, None)? else { return Ok(None) };
    if !is_newest(b, action, chat, at)? {
        return Ok(None);
    }
    sql!(b.c, update, value, chat)?;
    b.touch(chat);
    Ok(Some(chat))
}

/// The user changed `action`'s setting of `id` on this PC (read a chat marked unread, muted it): People
/// tells the phone, and a change from the phone made before now no longer applies, nor does the echo
/// of this one, which has its time. A later one does: People follows the phone.
pub(crate) fn changed_here(b: &mut Batch, action: Action, id: i64) -> Result<(), StoreError> {
    is_newest(b, action, id, b.now_ms).map(|_| ())
}

fn is_newest(b: &mut Batch, action: Action, id: i64, at: i64) -> Result<bool, StoreError> {
    let applied = sql!(
        b.c,
        "INSERT INTO applied_change (action, id, ts_ms) VALUES (?, ?, ?)
         ON CONFLICT (action, id) DO UPDATE SET ts_ms = excluded.ts_ms WHERE excluded.ts_ms >= ts_ms",
        action as i64,
        id,
        at,
    )?;
    Ok(applied > 0)
}

/// The chat and the sender of the message a change is about.
fn message_owner(
    b: &mut Batch,
    chat: &Jid,
    participant: Option<&Jid>,
    from_me: bool,
) -> Result<Option<(i64, i64)>, StoreError> {
    let Some(chat) = identity::chat(b, chat, None)? else { return Ok(None) };
    let sender = if from_me {
        Some(ME)
    } else {
        match identity::peer(b, chat)? {
            Some(peer) => Some(peer),
            None => identity::person(b, &Ids::of(participant))?,
        }
    };
    Ok(sender.map(|sender| (chat, sender)))
}

/// Takes away the messages up to a time, also those that still come with the history. A deleted
/// chat leaves the chat list too, until something new arrives.
fn clear(b: &mut Batch, jid: &Jid, up_to_ms: i64, with_starred: bool, delete: bool) -> Result<(), StoreError> {
    let Some(chat) = identity::chat(b, jid, None)? else { return Ok(()) };
    sql!(
        b.c,
        // A message deleted for me that hasn't arrived keeps its row: it can be newer than this.
        "DELETE FROM message WHERE chat_id = ? AND ts_ms <= ? AND (starred = 0 OR ?) AND NOT (kind = 0 AND deleted_for_me = 1)",
        chat,
        up_to_ms,
        with_starred,
    )?;
    sql!(b.c, "UPDATE chat SET cleared_before_ms = max(cleared_before_ms, ?) WHERE chat_id = ?", up_to_ms, chat)?;
    if delete {
        sql!(
            b.c,
            "UPDATE chat SET deleted_ms = max(deleted_ms, ?), last_phone_ts_ms = 0, pinned_ts_ms = 0, archived = 0, locked = 0
             WHERE chat_id = ?",
            up_to_ms,
            chat,
        )?;
    }
    read_up_to(b, chat, up_to_ms, i64::MAX)
}