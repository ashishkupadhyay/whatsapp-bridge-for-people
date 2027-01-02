//! Messages and what changes them later: edits, deletes, reactions, the HD copy.
//!
//! Everything here can arrive twice and in any order, and ends the same (REL-INGEST-02). A change
//! to a message that isn't here makes its row, and the message fills it when it comes.

use super::content::{Body, Content, Kind, Media, is_id};
use crate::engine::batch::{Arrived, Batch};
use crate::engine::identity::{self, Ids, ME};
use crate::engine::store::StoreError;
use crate::engine::store::sql::{row, sql};
use diesel::sql_types::{BigInt, Nullable, Text};
use whatsapp_rust::waproto::whatsapp as wa;

// `message.ts_source`.
const SERVER: i64 = 0;
const MISSING: i64 = 2;
/// The time is that of a change; the message itself isn't here yet.
const OF_THE_CHANGE: i64 = 3;

/// How a message arrived, live or with the history.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Arrival<'a> {
    pub(crate) chat: i64,
    pub(crate) sender: i64,
    pub(crate) wa_id: &'a str,
    /// 0 if WhatsApp gave no time (REL-INGEST-04).
    pub(crate) ts_ms: i64,
    pub(crate) ack: i64,
    pub(crate) starred: bool,
    pub(crate) expires_ms: i64,
    /// WhatsApp checked that the sender is an admin who may delete the messages of others.
    pub(crate) by_admin: bool,
    /// It came live (not with the history) from someone else: new, it may be notified (D5a).
    pub(crate) live: bool,
}

/// What the row says now.
#[derive(Clone, Copy)]
struct Stored {
    id: i64,
    kind: i64,
    ts_source: i64,
    ack: i64,
    starred: bool,
    /// Deleted, by its sender or by the user: the content stays away.
    deleted: bool,
    edited_ts_ms: i64,
}

impl Stored {
    fn waits_for_message(self) -> bool {
        self.kind == Kind::Missing as i64 || self.ts_source == OF_THE_CHANGE
    }
}

pub(crate) fn apply(b: &mut Batch, arrival: &Arrival, content: Content) -> Result<(), StoreError> {
    if !is_id(arrival.wa_id) {
        b.count("kept_away_without_id");
        return Ok(());
    }
    match content {
        Content::Message(body) => add(b, arrival, &body),
        Content::Edit { target, body } if target == arrival.wa_id => {
            add(b, arrival, &body)?;
            edit(b, arrival, target, &body)
        }
        Content::Edit { target, body } => edit(b, arrival, target, &body),
        Content::Revoke { key } => {
            let author = author_of(b, arrival, key)?;
            match (author, key.id.as_deref()) {
                (Some(author), Some(id)) if author == arrival.sender || arrival.by_admin => {
                    revoke(b, arrival.chat, author, id, arrival.ts_ms, Some((arrival.wa_id, arrival.sender)))
                }
                // Only the sender and a group's admins can delete a message for everyone.
                _ => {
                    b.count("refused_deletes");
                    Ok(())
                }
            }
        }
        Content::Reaction { key, emoji, ts_ms } => {
            let author = author_of(b, arrival, key)?;
            let (Some(author), Some(id)) = (author, key.id.as_deref()) else { return Ok(()) };
            let at = ts_ms.unwrap_or(arrival.ts_ms);
            react(b, arrival.chat, (author, id), arrival.sender, emoji, at, arrival.live)
        }
        Content::HdCopy { parent_id, body } => {
            let Some(stored) = find_or_add(b, arrival.chat, arrival.sender, &parent_id)? else { return Ok(()) };
            b.count("hd_copies");
            if stored.deleted {
                return Ok(());
            }
            b.touch(arrival.chat);
            if stored.waits_for_message() {
                fill(b, stored, &Arrival { wa_id: &parent_id, ..*arrival }, &body, OF_THE_CHANGE)?;
            }
            keep_id(b, stored.id, HD_ID, arrival.wa_id)?;
            body.media.as_ref().map_or(Ok(()), |media| add_media(b, stored.id, media, true))
        }
        Content::Pin { key, pinned, ts_ms, duration_s } => {
            // "~Ben pinned a message." shows, as on the phone; unpinning shows nothing there.
            if pinned {
                add_notice(b, arrival, super::content::PINNED)?;
            }
            let author = author_of(b, arrival, key)?;
            let (Some(author), Some(id)) = (author, key.id.as_deref()) else { return Ok(()) };
            let Some(stored) = find_or_add(b, arrival.chat, author, id)? else { return Ok(()) };
            let at = ts_ms.unwrap_or(arrival.ts_ms);
            // How long pins from elsewhere say they last, by kind. "Always" comes as 0 seconds (D2b test:
            // the phone's one Always pin counted as `pin_s_zero`) and never ends; none at all is 7 days.
            // An "other" pin's own number is its ends_ms less its ts_ms in the pin table.
            if pinned {
                b.count(match duration_s {
                    None => "pin_s_none",
                    Some(0) => "pin_s_zero",
                    Some(86_400) => "pin_s_day",
                    Some(604_800) => "pin_s_week",
                    Some(2_592_000) => "pin_s_month",
                    Some(_) => "pin_s_other",
                });
            }
            let lasts_s = duration_s.map_or(crate::engine::changes::DEFAULT_PIN_S, i64::from);
            let ends = if pinned { crate::engine::changes::pin_ends(at, lasts_s) } else { 0 };
            if crate::engine::changes::set_pin(b, stored.id, pinned, arrival.sender, at, ends)? > 0 {
                b.count(if pinned { "pins" } else { "unpins" });
                b.touch(arrival.chat);
            }
            Ok(())
        }
        Content::Keep { key, kept, ts_ms } => {
            let author = author_of(b, arrival, key)?;
            let (Some(author), Some(id)) = (author, key.id.as_deref()) else { return Ok(()) };
            let Some(stored) = find_or_add(b, arrival.chat, author, id)? else { return Ok(()) };
            super::ending::keep(b, arrival.chat, stored.id, kept, ts_ms.unwrap_or(arrival.ts_ms))
        }
        Content::Timer { seconds } => {
            sql!(b.c, "UPDATE chat SET ephemeral_expiry_s = ? WHERE chat_id = ?", i64::from(seconds), arrival.chat)?;
            let body = Body { details: notice("ephemeral", &[seconds.to_string()]), ..Body::of(Kind::System) };
            add(b, arrival, &body)
        }
        // Only the history comes here with nothing (a live message is counted before): its own names,
        // so that the live ones add up (`REASONS`).
        Content::Nothing(_) => {
            b.count("history_nothing_to_show");
            Ok(())
        }
    }
}

/// A notice `name` without values, such as "pinned", at the arrival's place.
pub(crate) fn add_notice(b: &mut Batch, arrival: &Arrival, name: &str) -> Result<(), StoreError> {
    add(b, arrival, &Body { details: notice(name, &[]), ..Body::of(Kind::System) })
}

/// What the app needs to put a notice into words.
pub(crate) fn notice(name: &str, values: &[String]) -> Option<String> {
    Some(serde_json::json!({ "type": name, "values": values }).to_string())
}

/// When an arriving message counts as stored here: never before WhatsApp's time. The bubble of a
/// message of the user's shows its stored time when that is earlier (`query::messages::shown_time`),
/// which only one written on this PC is; with this PC's clock slow, one from the phone was stored
/// "before" it was sent and showed the slow time (30 Dec test, exit test A2).
fn stored_at(b: &Batch, ts_ms: i64) -> i64 {
    b.now_ms.max(ts_ms)
}

/// Adds the message, or fills the row that waited for it. A repeat only brings what can have
/// changed since.
fn add(b: &mut Batch, arrival: &Arrival, body: &Body) -> Result<(), StoreError> {
    let Arrival { chat, sender, wa_id, ts_ms, ack, starred, expires_ms, .. } = *arrival;
    let quote = body.quote.as_ref();
    let quoted = quote.map_or(Ok(None), |quote| identity::person(b, &quote.sender))?;
    let id = b.new_msg_id();
    let added = sql!(
        b.c,
        "INSERT INTO message (msg_id, chat_id, sender_key, wa_id, ts_ms, ts_source, local_ts_ms, kind, text, caption,
             details, raw, forwarded, quoted_wa_id, quoted_sender_key, quoted_kind, quoted_preview, ack, starred, expires_ms, rev)
         SELECT ?, chat_id, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? FROM chat
         WHERE chat_id = ? AND (cleared_before_ms = 0 OR cleared_before_ms < ?)
         ON CONFLICT (chat_id, sender_key, wa_id) DO NOTHING",
        id,
        sender,
        wa_id,
        ts_ms,
        if ts_ms == 0 { MISSING } else { SERVER },
        stored_at(b, ts_ms),
        body.kind as i64,
        body.text.as_deref(),
        body.caption,
        body.details.as_deref(),
        body.raw.as_deref(),
        i64::from(body.forwarded),
        quote.map(|quote| quote.wa_id),
        quoted,
        quote.map(|quote| quote.kind as i64),
        quote.and_then(|quote| quote.preview.as_deref()),
        ack,
        starred,
        expires_ms,
        b.rev,
        chat,
        ts_ms,
    )?;
    if added > 0 {
        b.count("stored");
        b.touch(chat);
        if arrival.live {
            b.arrived(Arrived::Message(id));
            if sender != ME && ts_ms > 0 {
                super::receipts::read_before(b, chat, wa_id, id, ts_ms)?;
            }
        }
        return add_files(b, id, body);
    }
    let Some(stored) = find(b, chat, sender, wa_id)? else {
        b.count("kept_away");
        return Ok(());
    };
    let placeholder = stored.kind == Kind::Undecryptable as i64;
    if stored.waits_for_message() || (placeholder && body.kind != Kind::Undecryptable) {
        fill(b, stored, arrival, body, if ts_ms == 0 { MISSING } else { SERVER })?;
        if arrival.live && sender != ME && ts_ms > 0 {
            super::receipts::read_before(b, chat, wa_id, stored.id, ts_ms)?;
        }
    } else {
        b.count("repeated");
    }
    if starred && !stored.starred {
        super::app_state::set_star(b, stored.id, true, 0)?;
    }
    if ack > stored.ack {
        sql!(b.c, "UPDATE message SET ack = ?, rev = ? WHERE msg_id = ?", ack, b.rev, stored.id)?;
        b.touch(chat);
    }
    Ok(())
}

/// Gives a waiting row its message. What came before it stays: an edit's text, a deletion.
fn fill(b: &mut Batch, stored: Stored, arrival: &Arrival, body: &Body, ts_source: i64) -> Result<(), StoreError> {
    let filled = sql!(
        b.c,
        "UPDATE message SET kind = ?, ts_ms = ?, local_ts_ms = max(local_ts_ms, ?), ts_source = ?, expires_ms = ?, rev = ?
         WHERE msg_id = ? AND NOT EXISTS (SELECT 1 FROM chat WHERE chat_id = ? AND cleared_before_ms >= max(?, 1))",
        body.kind as i64,
        arrival.ts_ms,
        arrival.ts_ms,
        ts_source,
        arrival.expires_ms,
        b.rev,
        stored.id,
        arrival.chat,
        arrival.ts_ms,
    )?;
    if filled == 0 {
        b.count("kept_away");
        return Ok(());
    }
    b.count(if stored.kind == Kind::Undecryptable as i64 { "recovered" } else { "stored" });
    b.touch(arrival.chat);
    if stored.deleted {
        return Ok(());
    }
    let quote = body.quote.as_ref();
    let quoted = quote.map_or(Ok(None), |quote| identity::person(b, &quote.sender))?;
    sql!(
        b.c,
        "UPDATE message SET details = ?, raw = ?, forwarded = ?, quoted_wa_id = ?, quoted_sender_key = ?,
             quoted_kind = ?, quoted_preview = ? WHERE msg_id = ?",
        body.details.as_deref(),
        body.raw.as_deref(),
        i64::from(body.forwarded),
        quote.map(|quote| quote.wa_id),
        quoted,
        quote.map(|quote| quote.kind as i64),
        quote.and_then(|quote| quote.preview.as_deref()),
        stored.id,
    )?;
    if stored.edited_ts_ms == 0 {
        sql!(b.c, "UPDATE message SET text = ?, caption = ? WHERE msg_id = ?", body.text.as_deref(), body.caption, stored.id)?;
    } else {
        // The edit came first and couldn't know whether its words are a text or a caption.
        let set = if body.kind == Kind::Text {
            "UPDATE message SET text = coalesce(text, caption), caption = NULL WHERE msg_id = ?"
        } else {
            "UPDATE message SET caption = coalesce(caption, text), text = NULL WHERE msg_id = ?"
        };
        sql!(b.c, set, stored.id)?;
    }
    add_files(b, stored.id, body)
}

/// Where a message of the user's keeps another ID that is answered for it (`keep_id`).
pub(crate) const EDIT_ID: &str = "$.edit_id";
pub(crate) const HD_ID: &str = "$.hd_id";
/// The ID the user's newest Keep or Unkeep of a message went as (E2), anyone's message: its receipts
/// change nothing (`receipts::received`).
pub(crate) const KEEP_ID: &str = "$.keep_id";

/// Another ID of message `msg`: the one the user's newest edit of it went as (`EDIT_ID`), its HD
/// copy's (`HD_ID`, anyone's), or the user's newest keep's (`KEEP_ID`). Whoever reads the message after the edit answers the edit's ID, not the
/// message's (d9 retest: an edited message stayed grey here and was blue on the phone), and an HD
/// copy's receipts name the copy (d13: they left empty hidden rows), so `receipts::received` takes it
/// as the message's; a delete, edit or reaction of the copy is the message's (`find_or_add`). Only
/// the newest is kept.
pub(crate) fn keep_id(b: &mut Batch, msg: i64, key: &'static str, id: &str) -> Result<(), StoreError> {
    sql!(
        b.c,
        "UPDATE message SET details = json_set(coalesce(details, '{}'), ?, ?)
         WHERE msg_id = ? AND (details IS NULL OR (json_valid(details) AND json_type(details) = 'object'))",
        key,
        id,
        msg,
    )?;
    Ok(())
}

fn edit(b: &mut Batch, arrival: &Arrival, target: &str, body: &Body) -> Result<(), StoreError> {
    let Some(stored) = find_or_add(b, arrival.chat, arrival.sender, target)? else { return Ok(()) };
    if stored.deleted || stored.edited_ts_ms >= arrival.ts_ms.max(1) {
        return Ok(());
    }
    let mut kind = stored.kind;
    if kind == Kind::Missing as i64 {
        fill(b, stored, &Arrival { wa_id: target, ..*arrival }, body, OF_THE_CHANGE)?;
        kind = body.kind as i64;
    }
    let words = body.text.as_deref().or(body.caption);
    // A message an older version couldn't show, edited with words this one reads (a Meta AI reply
    // is sent short, then edited to the whole answer): it becomes a text (plan-09 C4).
    if kind == Kind::Unsupported as i64 && body.kind == Kind::Text && words.is_some() {
        sql!(b.c, "UPDATE message SET kind = ? WHERE msg_id = ?", Kind::Text as i64, stored.id)?;
        kind = Kind::Text as i64;
    }
    let is_text = kind == Kind::Text as i64;
    sql!(
        b.c,
        "UPDATE message SET text = ?, caption = ?, edited_ts_ms = ?, rev = ? WHERE msg_id = ?",
        words.filter(|_| is_text),
        words.filter(|_| !is_text),
        arrival.ts_ms.max(1),
        b.rev,
        stored.id,
    )?;
    // Who the new words mention takes the old words' place (d17 test: an edit's mentions showed as digits).
    let mentions = edited_mentions(body.details.as_deref());
    sql!(
        b.c,
        "UPDATE message SET details = json_patch(json_remove(coalesce(details, '{}'), '$.mentions', '$.everyone'), ?)
         WHERE msg_id = ? AND (details IS NULL OR json_valid(details) AND json_type(details) = 'object')
               AND (? <> '{}' OR json_extract(details, '$.mentions') IS NOT NULL OR json_extract(details, '$.everyone') IS NOT NULL)",
        mentions.as_str(),
        stored.id,
        mentions.as_str(),
    )?;
    // The user's edit from the phone: its receipts come under its own ID too.
    if arrival.sender == ME {
        keep_id(b, stored.id, EDIT_ID, arrival.wa_id)?;
    }
    b.count("edits");
    b.touch(arrival.chat);
    Ok(())
}

/// The mentions of an edit's words, as `content::with_mentions` put them in its details: a JSON object
/// with `mentions` and `everyone` when it has them, else `{}`.
fn edited_mentions(details: Option<&str>) -> String {
    let Some(serde_json::Value::Object(all)) = details.and_then(|text| serde_json::from_str(text).ok()) else { return "{}".into() };
    let kept: serde_json::Map<String, serde_json::Value> =
        all.into_iter().filter(|(key, _)| key == "mentions" || key == "everyone").collect();
    serde_json::Value::Object(kept).to_string()
}

/// Message `wa_id` of `author` is deleted for everyone. `by`: the delete's own ID and who sent it,
/// when known. The phone names a "deleted" row by them: its Delete for me of one comes under that ID,
/// and expects People's under it too (d13 retest: neither side took the other's). History has none.
pub(crate) fn revoke(b: &mut Batch, chat: i64, author: i64, wa_id: &str, ts_ms: i64, by: Option<(&str, i64)>) -> Result<(), StoreError> {
    let Some(stored) = find_or_add(b, chat, author, wa_id)? else { return Ok(()) };
    if stored.kind == Kind::Missing as i64 {
        // Shown as a deleted message at the time it was deleted, until the message brings its own.
        // In a chat that was cleared, it is probably one of those that were cleared.
        sql!(
            b.c,
            "UPDATE message SET kind = ?, ts_ms = ?, local_ts_ms = max(local_ts_ms, ?), ts_source = ? WHERE msg_id = ? AND deleted_for_me = 0
                 AND (SELECT cleared_before_ms FROM chat WHERE chat.chat_id = message.chat_id) = 0",
            Kind::Text as i64,
            ts_ms,
            ts_ms,
            OF_THE_CHANGE,
            stored.id,
        )?;
    }
    // Its HD copy's ID stays with it: the phone deletes that one too (`find_or_add`).
    let hd: Option<String> = row!(
        b.c,
        Nullable<Text>,
        "SELECT json_extract(details, '$.hd_id') FROM message WHERE msg_id = ? AND json_valid(details)",
        stored.id,
    )?
    .flatten();
    sql!(b.c, "UPDATE message SET revoked = 1, rev = ? WHERE msg_id = ?", b.rev, stored.id)?;
    b.count("deletes_for_everyone");
    b.touch(chat);
    clear_if_deleted(b, stored.id)?;
    if by.is_some() || hd.is_some() {
        sql!(
            b.c,
            "UPDATE message SET details = json_object('revoke_id', ?, 'revoke_by', ?, 'hd_id', ?) WHERE msg_id = ? AND deleted_for_me = 0",
            by.map(|(id, _)| id),
            by.map(|(_, sender)| sender),
            hd.as_deref(),
            stored.id,
        )?;
    }
    Ok(())
}

/// The message deleted for everyone whose delete went as `revoke_id` (`revoke`).
fn revoked_as(b: &mut Batch, chat: i64, revoke_id: &str) -> Result<Option<i64>, StoreError> {
    row!(
        b.c,
        BigInt,
        "SELECT msg_id FROM message WHERE chat_id = ? AND revoked = 1 AND deleted_for_me = 0 AND json_valid(details)
             AND json_extract(details, '$.revoke_id') = ?",
        chat,
        revoke_id,
    )
}

/// Delete for me from the user's phone, of message `wa_id`; of a "deleted" row it names the delete.
pub(crate) fn delete_for_me(b: &mut Batch, chat: i64, sender: i64, wa_id: &str) -> Result<(), StoreError> {
    if let Some(id) = revoked_as(b, chat, wa_id)? {
        sql!(b.c, "UPDATE message SET deleted_for_me = 1, rev = ? WHERE msg_id = ?", b.rev, id)?;
        b.touch(chat);
        return clear_if_deleted(b, id);
    }
    let Some(stored) = find_or_add(b, chat, sender, wa_id)? else { return Ok(()) };
    sql!(b.c, "UPDATE message SET deleted_for_me = 1, rev = ? WHERE msg_id = ?", b.rev, stored.id)?;
    b.touch(chat);
    clear_if_deleted(b, stored.id)
}

/// A deleted message keeps its row, so that a late copy can't bring it back, but not its content.
pub(crate) fn clear_if_deleted(b: &mut Batch, id: i64) -> Result<(), StoreError> {
    let cleared = sql!(
        b.c,
        "UPDATE message SET text = NULL, caption = NULL, details = NULL, raw = NULL, quoted_wa_id = NULL,
             quoted_sender_key = NULL, quoted_kind = NULL, quoted_preview = NULL
         WHERE msg_id = ? AND (revoked = 1 OR deleted_for_me = 1)",
        id,
    )?;
    if cleared > 0 {
        // Its files in the media folder go too, once the core knows where that is (`ending.rs`).
        sql!(
            b.c,
            "INSERT OR IGNORE INTO left_file (name)
             SELECT local_path FROM media WHERE msg_id = ? AND local_path IS NOT NULL
             UNION SELECT local_path FROM preview WHERE msg_id = ? AND local_path IS NOT NULL",
            id,
            id,
        )?;
        sql!(b.c, "DELETE FROM media WHERE msg_id = ?", id)?;
        sql!(b.c, "DELETE FROM thumbnail WHERE msg_id = ?", id)?;
        sql!(b.c, "DELETE FROM preview WHERE msg_id = ?", id)?;
        sql!(b.c, "DELETE FROM reaction WHERE msg_id = ?", id)?;
    }
    Ok(())
}

/// One reaction per person and message; the newest counts, also if it took the last one back. A new
/// one from someone else to the user's own message that came `live` may be notified (`UX-NOTIF-19`).
pub(crate) fn react(
    b: &mut Batch,
    chat: i64,
    (author, wa_id): (i64, &str),
    sender: i64,
    emoji: &str,
    ts_ms: i64,
    live: bool,
) -> Result<(), StoreError> {
    let Some(stored) = find_or_add(b, chat, author, wa_id)? else { return Ok(()) };
    if stored.deleted {
        return Ok(());
    }
    let changed = sql!(
        b.c,
        "INSERT INTO reaction (msg_id, sender_key, emoji, ts_ms) VALUES (?, ?, ?, ?)
         ON CONFLICT (msg_id, sender_key) DO UPDATE SET emoji = excluded.emoji, ts_ms = excluded.ts_ms
         WHERE excluded.ts_ms > ts_ms",
        stored.id,
        sender,
        emoji,
        ts_ms,
    )?;
    if changed > 0 {
        sql!(b.c, "UPDATE message SET rev = ? WHERE msg_id = ?", b.rev, stored.id)?;
        // A reaction to a whole grid is on its album's header: the grid's items show it (d9 retest).
        sql!(
            b.c,
            "UPDATE message SET rev = ? WHERE chat_id = ? AND sender_key = ? AND kind IN (2, 3) AND json_valid(details)
               AND json_extract(details, '$.album') = ? AND EXISTS (SELECT 1 FROM message WHERE msg_id = ? AND kind = 0)",
            b.rev,
            chat,
            author,
            wa_id,
            stored.id,
        )?;
        b.count("reactions");
        b.touch(chat);
        if live && author == ME && sender != ME && !emoji.is_empty() {
            b.arrived(Arrived::Reaction { msg: stored.id, sender });
        }
    }
    Ok(())
}

/// The row of a message something refers to, made if it isn't there. `None` if that can't be an ID.
pub(crate) fn row_for(b: &mut Batch, chat: i64, sender: i64, wa_id: &str) -> Result<Option<i64>, StoreError> {
    Ok(find_or_add(b, chat, sender, wa_id)?.map(|stored| stored.id))
}

/// The row of `wa_id` when it is stored; unlike `row_for`, none is added to wait for it.
pub(crate) fn stored_row(b: &mut Batch, chat: i64, sender: i64, wa_id: &str) -> Result<Option<i64>, StoreError> {
    Ok(find(b, chat, sender, wa_id)?.map(|stored| stored.id))
}

fn find_or_add(b: &mut Batch, chat: i64, sender: i64, wa_id: &str) -> Result<Option<Stored>, StoreError> {
    if !is_id(wa_id) {
        return Ok(None);
    }
    if let Some(stored) = find(b, chat, sender, wa_id)? {
        return Ok(Some(stored));
    }
    // An HD copy's ID is its photo's or video's: a delete, edit or reaction under it is the message's
    // (30 Dec test: the phone's delete of an HD photo's copy showed as a deleted message of its own,
    // under "Today").
    let photo: Option<String> = row!(
        b.c,
        Text,
        "SELECT wa_id FROM message WHERE chat_id = ? AND sender_key = ? AND kind IN (2, 3) AND json_valid(details)
             AND json_extract(details, '$.hd_id') = ?",
        chat,
        sender,
        wa_id,
    )?;
    if let Some(photo) = photo {
        b.count("changes_of_an_hd_copy");
        return find(b, chat, sender, &photo);
    }
    let id = b.new_msg_id();
    sql!(
        b.c,
        "INSERT INTO message (msg_id, chat_id, sender_key, wa_id, ts_source, local_ts_ms, kind, rev)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        id,
        chat,
        sender,
        wa_id,
        MISSING,
        b.now_ms,
        Kind::Missing as i64,
        b.rev,
    )?;
    let kind = Kind::Missing as i64;
    Ok(Some(Stored { id, kind, ts_source: MISSING, ack: 0, starred: false, deleted: false, edited_ts_ms: 0 }))
}

fn find(b: &mut Batch, chat: i64, sender: i64, wa_id: &str) -> Result<Option<Stored>, StoreError> {
    type Row = (i64, i64, i64, i64, i64, i64, i64);
    let found: Option<Row> = row!(
        b.c,
        (BigInt, BigInt, BigInt, BigInt, BigInt, BigInt, BigInt),
        "SELECT msg_id, kind, ts_source, ack, starred, revoked + deleted_for_me, edited_ts_ms FROM message
         WHERE chat_id = ? AND sender_key = ? AND wa_id = ?",
        chat,
        sender,
        wa_id,
    )?;
    Ok(found.map(|(id, kind, ts_source, ack, starred, deleted, edited_ts_ms)| Stored {
        id,
        kind,
        ts_source,
        ack,
        starred: starred != 0,
        deleted: deleted != 0,
        edited_ts_ms,
    }))
}

/// Who wrote the message that `key` points to. `from_me` in a key means the one who sent the key.
fn author_of(b: &mut Batch, arrival: &Arrival, key: &wa::MessageKey) -> Result<Option<i64>, StoreError> {
    if key.from_me.unwrap_or_default() {
        return Ok(Some(arrival.sender));
    }
    if let Some(person) = identity::person(b, &Ids::parse([key.participant.as_deref()]))? {
        return Ok(Some(person));
    }
    // Between two people, the other one wrote it.
    let peer = identity::peer(b, arrival.chat)?;
    Ok(peer.map(|peer| if arrival.sender == ME { peer } else { ME }))
}

pub(super) fn add_files(b: &mut Batch, id: i64, body: &Body) -> Result<(), StoreError> {
    if let Some(media) = &body.media {
        add_media(b, id, media, false)?;
    }
    if let Some(jpeg) = body.thumbnail {
        sql!(b.c, "INSERT OR IGNORE INTO thumbnail (msg_id, jpeg) VALUES (?, ?)", id, Some(jpeg))?;
    }
    if let Some(p) = &body.preview {
        sql!(
            b.c,
            "INSERT OR IGNORE INTO preview (msg_id, direct_path, media_key, sha256, enc_sha256, width, height)
             VALUES (?, ?, ?, ?, ?, ?, ?)",
            id,
            Some(p.direct_path),
            Some(p.media_key),
            p.sha256,
            Some(p.enc_sha256),
            p.width.map(i64::from),
            p.height.map(i64::from),
        )?;
    }
    Ok(())
}

/// The HD copy replaces the standard one, in either order (UX-CHAT-35). The standard copy's file
/// keeps its name, though it is not here any more: the next download, or the media folder's first
/// clean-up after a start, deletes it with its video frame (`media::Downloads::sweep`).
fn add_media(b: &mut Batch, id: i64, media: &Media, hd: bool) -> Result<(), StoreError> {
    sql!(
        b.c,
        "INSERT INTO media (msg_id, mime, file_name, size, width, height, duration_ms, waveform, hd,
                            direct_path, media_key, file_sha256, file_enc_sha256, key_at_s)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT (msg_id) DO UPDATE SET
             mime = excluded.mime, size = excluded.size, width = excluded.width, height = excluded.height,
             duration_ms = excluded.duration_ms, hd = excluded.hd, direct_path = excluded.direct_path,
             media_key = excluded.media_key, file_sha256 = excluded.file_sha256,
             file_enc_sha256 = excluded.file_enc_sha256, key_at_s = excluded.key_at_s, frame_size = 0, state = 0
         WHERE excluded.hd > hd",
        id,
        media.mime,
        media.file_name,
        media.size.and_then(|size| i64::try_from(size).ok()),
        media.width.map(i64::from),
        media.height.map(i64::from),
        media.seconds.map(|seconds| i64::from(seconds) * 1000),
        media.waveform,
        hd,
        media.direct_path,
        media.media_key,
        media.file_sha256,
        media.file_enc_sha256,
        media.key_at_s.unwrap_or(0),
    )?;
    sql!(b.c, "UPDATE message SET rev = ? WHERE msg_id = ?", b.rev, id)?;
    Ok(())
}