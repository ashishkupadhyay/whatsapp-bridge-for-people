//! Who is who: people and chats under every ID WhatsApp uses for them (ARCH-DATA-02).
//!
//! WhatsApp knows a person by a phone number ID, by a LID, or by both. Two IDs belong to one person
//! only when WhatsApp says so, never because they look alike (REL-INGEST-09). When that is learned
//! late, the two people and their two chats become one.

use super::batch::Batch;
use super::store::StoreError;
use super::store::sql::{row, sql};
use diesel::sql_types::{BigInt, Nullable, Text};
use whatsapp_rust::{Jid, Server};

/// The user, as a person and as the sender of a message.
pub(crate) const ME: i64 = 0;
const MAX_NAME: usize = 512;

/// The IDs WhatsApp gave for one person, without the device.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct Ids {
    lid: Option<String>,
    pn: Option<String>,
}

impl Ids {
    pub(crate) fn of<'a>(jids: impl IntoIterator<Item = &'a Jid>) -> Self {
        let mut ids = Self::default();
        jids.into_iter().for_each(|jid| ids.add(jid));
        ids
    }

    pub(crate) fn add(&mut self, jid: &Jid) {
        let user = jid.user_base();
        match jid.server {
            _ if user.is_empty() => {}
            Server::Pn | Server::Hosted => self.pn = Some(Jid::pn(user).to_non_ad_string()),
            Server::Lid | Server::HostedLid => self.lid = Some(Jid::lid(user).to_non_ad_string()),
            // Not phone numbers, so they go where the LID goes.
            Server::Bot | Server::Messenger | Server::Interop => self.lid = Some(jid.to_non_ad_string()),
            Server::Group | Server::Broadcast | Server::Newsletter | Server::Call => {}
        }
    }

    /// From text in a message or in the history. What isn't an ID is left out.
    pub(crate) fn parse<'a>(jids: impl IntoIterator<Item = Option<&'a str>>) -> Self {
        Self::of(&jids.into_iter().flatten().filter_map(|jid| jid.parse().ok()).collect::<Vec<Jid>>())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.lid.is_none() && self.pn.is_none()
    }

    /// The LID, then the number, as `person_jid` keeps them.
    pub(crate) fn jids(&self) -> impl Iterator<Item = &str> {
        [self.lid.as_deref(), self.pn.as_deref()].into_iter().flatten()
    }

    /// The same account: the LIDs agree where both are known, else the numbers do. A number can
    /// pass to someone else; a LID never does.
    pub(crate) fn same_account(&self, other: &Ids) -> bool {
        match (&self.lid, &other.lid, &self.pn, &other.pn) {
            (Some(a), Some(b), _, _) => a == b,
            (_, _, Some(a), Some(b)) => a == b,
            _ => false,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Name {
    /// From the phone's contacts.
    Saved,
    /// A business name WhatsApp verified.
    Verified,
    /// What the person calls themself.
    Push,
    /// The first name from the phone's contacts, for group previews. Only with a saved name.
    First,
}

/// The user's own IDs.
pub(crate) fn set_me(b: &mut Batch, ids: &Ids) -> Result<(), StoreError> {
    for jid in [&ids.lid, &ids.pn].into_iter().flatten() {
        match find(b, Some(jid))? {
            Some(ME) => {}
            Some(other) => drop(merge_people(b, ME, other)?),
            None => add_jid(b, ME, jid)?,
        }
    }
    sql!(
        b.c,
        "UPDATE person SET lid = coalesce(?, lid), pn = coalesce(?, pn) WHERE person_id = 0",
        ids.lid.as_deref(),
        ids.pn.as_deref(),
    )?;
    Ok(())
}

/// The person with these IDs, added if new. `None` without an ID.
pub(crate) fn person(b: &mut Batch, ids: &Ids) -> Result<Option<i64>, StoreError> {
    let by_lid = find(b, ids.lid.as_deref())?;
    let by_pn = find(b, ids.pn.as_deref())?;
    let person = match (by_lid, by_pn) {
        _ if ids.is_empty() => return Ok(None),
        (Some(a), Some(p)) if a == p => return Ok(Some(a)),
        (Some(a), None) if ids.pn.is_none() => return Ok(Some(a)),
        (None, Some(p)) if ids.lid.is_none() => return Ok(Some(p)),
        (Some(a), None) => a,
        (None, None) => add_person(b)?,
        (by_lid, Some(p)) => {
            let others: Option<Option<String>> = row!(b.c, Nullable<Text>, "SELECT lid FROM person WHERE person_id = ?", p)?;
            if others.flatten().is_some_and(|lid| Some(&lid) != ids.lid.as_ref()) {
                // Two LIDs are two accounts: the number moved from one to the other.
                let person = by_lid.map_or_else(|| add_person(b), Ok)?;
                move_number(b, p, person, ids.pn.as_deref())?;
                person
            } else if let Some(a) = by_lid {
                merge_people(b, a, p)?
            } else {
                p
            }
        }
    };
    for (jid, known) in [(&ids.lid, by_lid), (&ids.pn, by_pn)] {
        if let (Some(jid), None) = (jid, known) {
            add_jid(b, person, jid)?;
        }
    }
    sql!(
        b.c,
        "UPDATE person SET lid = coalesce(?, lid), pn = coalesce(?, pn), rev = ? WHERE person_id = ?",
        ids.lid.as_deref(),
        ids.pn.as_deref(),
        b.rev,
        person,
    )?;
    touch_chat_of(b, person)?;
    Ok(Some(person))
}

/// The person kept the account and changed the number, or the LID, or both.
pub(crate) fn number_changed(b: &mut Batch, old: &Ids, new: &Ids) -> Result<(), StoreError> {
    let Some(person) = person(b, old)? else { return Ok(()) };
    for (jid, column) in [
        (&new.lid, "UPDATE person SET lid = ?, rev = ? WHERE person_id = ?"),
        (&new.pn, "UPDATE person SET pn = ?, rev = ? WHERE person_id = ?"),
    ] {
        let Some(jid) = jid else { continue };
        let person = match find(b, Some(jid))? {
            Some(other) if other != person => merge_people(b, person, other)?,
            Some(_) => person,
            None => {
                add_jid(b, person, jid)?;
                person
            }
        };
        sql!(b.c, column, jid, b.rev, person)?;
        touch_chat_of(b, person)?;
    }
    Ok(())
}

/// `None` takes the name away. Each source has its own column, so none can overwrite another; which
/// one is shown is decided when it is read (ADR-006).
/// The characters WhatsApp hides a number's digits with when it sends it in place of a name.
const MASKS: &[char] = &['\u{00B7}', '\u{2022}', '\u{2219}', '\u{25CF}', '\u{2026}', '*'];

/// A partly hidden phone number ("+91·······61"), which WhatsApp's server sends as the name of a
/// group member whose number is hidden from the user (C3b retest 3). It is no name: never stored as
/// one, and a name it would replace stays: it goes to `hidden_number`, shown only for someone with no
/// name and no number the app knows. Two digits or more, a mask, and nothing but a number's
/// signs and spaces besides; `schema_v6.sql` clears the stored ones by the same rule.
pub(crate) fn masked_number(name: &str) -> bool {
    let sign = |c: char| c.is_ascii_digit() || c.is_whitespace() || "+~()-".contains(c) || MASKS.contains(&c);
    name.chars().filter(char::is_ascii_digit).count() >= 2 && name.chars().any(|c| MASKS.contains(&c)) && name.chars().all(sign)
}

pub(crate) fn set_name(b: &mut Batch, person: i64, source: Name, name: Option<&str>) -> Result<(), StoreError> {
    if let Some(hidden) = name.filter(|name| matches!(source, Name::Push | Name::Verified) && masked_number(name)) {
        b.count("masked_numbers");
        let hidden = clip(hidden.trim_matches(|c: char| c == '~' || c.is_whitespace()), MAX_NAME);
        let set = "UPDATE person SET hidden_number = ?, rev = ? WHERE person_id = ? AND hidden_number IS NOT ?";
        if sql!(b.c, set, hidden, b.rev, person, hidden)? > 0 {
            touch_chat_of(b, person)?;
        }
        return Ok(());
    }
    let name = name.map(|name| clip(name.trim(), MAX_NAME)).filter(|name| !name.is_empty());
    let set = match source {
        Name::Saved => "UPDATE person SET saved_name = ?, rev = ? WHERE person_id = ? AND saved_name IS NOT ?",
        Name::Verified => "UPDATE person SET verified_name = ?, rev = ? WHERE person_id = ? AND verified_name IS NOT ?",
        Name::Push => "UPDATE person SET push_name = ?, rev = ? WHERE person_id = ? AND push_name IS NOT ?",
        Name::First => "UPDATE person SET first_name = ?, rev = ? WHERE person_id = ? AND first_name IS NOT ?",
    };
    if sql!(b.c, set, name, b.rev, person, name)? > 0 {
        touch_chat_of(b, person)?;
    }
    Ok(())
}

/// How far WhatsApp checked a business's name, from the envelope of a live message: "high" is the blue
/// badge (UX-CHAT-61). Counted by level, so that the logs show what arrives (numbers only).
pub(crate) fn set_verified(b: &mut Batch, person: i64, level: &str) -> Result<(), StoreError> {
    let level: i64 = match level {
        "high" => {
            b.count("business_verified_high");
            2
        }
        "low" => {
            b.count("business_verified_low");
            1
        }
        _ => {
            b.count("business_verified_other");
            0
        }
    };
    let set = "UPDATE person SET verified_level = ?, rev = ? WHERE person_id = ? AND verified_level IS NOT ?";
    if sql!(b.c, set, level, b.rev, person, level)? > 0 {
        touch_chat_of(b, person)?;
    }
    Ok(())
}

/// WhatsApp says a business changed: no longer a business, or a new checked name. Neither is taken as
/// verified until a live message says so again, as a new name can lose the badge (UX-CHAT-61).
pub(crate) fn business_changed(b: &mut Batch, person: i64, removed: bool, name: Option<&str>) -> Result<(), StoreError> {
    let name = name.map(|name| clip(name.trim(), MAX_NAME)).filter(|name| !name.is_empty());
    if removed || name.is_some() {
        let unset = "UPDATE person SET verified_level = 0, rev = ?
                     WHERE person_id = ? AND verified_level <> 0 AND (? OR verified_name IS NOT ?)";
        if sql!(b.c, unset, b.rev, person, removed, name)? > 0 {
            touch_chat_of(b, person)?;
        }
    }
    match name {
        Some(name) => set_name(b, person, Name::Verified, Some(name)),
        None => Ok(()),
    }
}

/// A name the person chose, kept from before "Link again" (`names.rs`). It only fills a missing name
/// and changes no ID: what the new link learned is newer. `false` if nothing changed.
pub(crate) fn fill_push_name(b: &mut Batch, ids: &Ids, name: &str) -> Result<bool, StoreError> {
    let name = clip(name.trim(), MAX_NAME);
    if name.is_empty() || masked_number(name) {
        return Ok(false);
    }
    let who = match (find(b, ids.lid.as_deref())?, find(b, ids.pn.as_deref())?) {
        // The new link put these IDs on two people: it knows better.
        (Some(a), Some(p)) if a != p => return Ok(false),
        (Some(known), _) | (None, Some(known)) => known,
        (None, None) => match person(b, ids)? {
            Some(added) => added,
            None => return Ok(false),
        },
    };
    if who == ME {
        return Ok(false);
    }
    let set = "UPDATE person SET push_name = ?, rev = ? WHERE person_id = ? AND push_name IS NULL";
    let filled = sql!(b.c, set, name, b.rev, who)? > 0;
    if filled {
        touch_chat_of(b, who)?;
    }
    Ok(filled)
}

/// A bot that WhatsApp's phone app kept under `old` (a phone number, its LID) now writes under its own
/// ID `bot` ("…@bot"): one account, so one person and one chat (C5 test: the user's messages to Meta AI
/// and its replies went into a second chat, while the history's stayed in the old one). The old chat
/// stays and takes the other one's messages, read place and settings (`merge_chats`). The bot ID becomes
/// the account's main ID, as receipts for its messages go there. Nothing changes when `old` isn't
/// known here. `true` when two chats became one.
pub(crate) fn bot_was(b: &mut Batch, bot: &Jid, old: &Ids) -> Result<bool, StoreError> {
    if bot.server != Server::Bot {
        return Ok(false);
    }
    let bot_id = bot.to_non_ad_string();
    let Some(known) = find(b, old.lid.as_deref())?.or(find(b, old.pn.as_deref())?) else { return Ok(false) };
    let mut merged = false;
    let person = match find(b, Some(&bot_id))? {
        Some(same) if same == known => known,
        Some(other) => {
            merged = chat_of(b, known)?.is_some() && chat_of(b, other)?.is_some();
            merge_people(b, known, other)?
        }
        None => {
            add_jid(b, known, &bot_id)?;
            known
        }
    };
    sql!(b.c, "UPDATE person SET lid = ?, rev = ? WHERE person_id = ?", &bot_id, b.rev, person)?;
    touch_chat_of(b, person)?;
    if merged {
        b.count("bot_chats_merged");
    }
    Ok(merged)
}

/// The chat with this ID, added if new; `alt` is the same person's other ID. `None` for what isn't
/// a chat here: status updates and channels.
pub(crate) fn chat(b: &mut Batch, jid: &Jid, alt: Option<&Jid>) -> Result<Option<i64>, StoreError> {
    let kind = match jid.server {
        Server::Group => 1,
        Server::Broadcast if jid.user != "status" => 2,
        Server::Broadcast | Server::Newsletter | Server::Call => return Ok(None),
        _ => {
            let person = person(b, &Ids::of(std::iter::once(jid).chain(alt)))?;
            return person.map(|person| chat_with(b, person)).transpose();
        }
    };
    let jid = jid.to_non_ad_string();
    if let Some(chat) = row!(b.c, BigInt, "SELECT chat_id FROM chat WHERE jid = ?", &jid)? {
        return Ok(Some(chat));
    }
    let added = row!(b.c, BigInt, "INSERT INTO chat (kind, jid) VALUES (?, ?) RETURNING chat_id", kind, &jid)?;
    Ok(added.inspect(|&chat| b.touch(chat)))
}

fn chat_with(b: &mut Batch, person: i64) -> Result<i64, StoreError> {
    if let Some(chat) = chat_of(b, person)? {
        return Ok(chat);
    }
    let added: Option<i64> =
        row!(b.c, BigInt, "INSERT INTO chat (kind, person_id) VALUES (0, ?) RETURNING chat_id", person)?;
    let chat = added.ok_or(StoreError::Database(diesel::result::Error::NotFound))?;
    b.touch(chat);
    Ok(chat)
}

pub(crate) fn chat_of(b: &mut Batch, person: i64) -> Result<Option<i64>, StoreError> {
    row!(b.c, BigInt, "SELECT chat_id FROM chat WHERE person_id = ?", person)
}

/// The other person in a chat, `None` in a group.
pub(crate) fn peer(b: &mut Batch, chat: i64) -> Result<Option<i64>, StoreError> {
    let person: Option<Option<i64>> = row!(b.c, Nullable<BigInt>, "SELECT person_id FROM chat WHERE chat_id = ?", chat)?;
    Ok(person.flatten())
}

/// Cuts `text` to at most `max` bytes: everything here was written by strangers (SEC-FFI-02).
pub(crate) fn clip(text: &str, max: usize) -> &str {
    &text[..text.floor_char_boundary(max)]
}

fn find(b: &mut Batch, jid: Option<&str>) -> Result<Option<i64>, StoreError> {
    let Some(jid) = jid else { return Ok(None) };
    row!(b.c, BigInt, "SELECT person_id FROM person_jid WHERE jid = ?", jid)
}

fn add_person(b: &mut Batch) -> Result<i64, StoreError> {
    let added: Option<i64> = row!(b.c, BigInt, "INSERT INTO person (rev) VALUES (?) RETURNING person_id", b.rev)?;
    added.ok_or(StoreError::Database(diesel::result::Error::NotFound))
}

fn add_jid(b: &mut Batch, person: i64, jid: &str) -> Result<(), StoreError> {
    sql!(b.c, "INSERT INTO person_jid (jid, person_id) VALUES (?, ?)", jid, person)?;
    Ok(())
}

fn touch_chat_of(b: &mut Batch, person: i64) -> Result<(), StoreError> {
    if let Some(chat) = chat_of(b, person)? {
        b.touch(chat);
    }
    Ok(())
}

/// The number belongs to `to` now. The name saved on the phone goes with the number.
fn move_number(b: &mut Batch, from: i64, to: i64, pn: Option<&str>) -> Result<(), StoreError> {
    sql!(b.c, "UPDATE person_jid SET person_id = ? WHERE jid = ?", to, pn)?;
    sql!(
        b.c,
        "UPDATE person SET (saved_name, first_name) = (
             SELECT coalesce(f.saved_name, person.saved_name), CASE WHEN f.saved_name IS NULL THEN person.first_name ELSE f.first_name END
             FROM person AS f WHERE f.person_id = ?)
         WHERE person_id = ?",
        from,
        to,
    )?;
    sql!(b.c, "UPDATE person SET pn = NULL, saved_name = NULL, first_name = NULL, rev = ? WHERE person_id = ?", b.rev, from)?;
    touch_chat_of(b, from)
}

/// Makes one person of two and returns the one that stays, the older one.
fn merge_people(b: &mut Batch, a: i64, p: i64) -> Result<i64, StoreError> {
    let (into, from) = (a.min(p), a.max(p));
    let clashes = crate::engine::store::sql::rows::<(BigInt, BigInt), (i64, i64)>(
        b.c,
        "SELECT old.msg_id, kept.msg_id FROM message AS old
         JOIN message AS kept ON kept.chat_id = old.chat_id AND kept.sender_key = ? AND kept.wa_id = old.wa_id
         WHERE old.chat_id IN (SELECT chat_id FROM chat) AND old.sender_key = ?",
        &[into.into(), from.into()],
    )?;
    for (one, other) in clashes {
        merge_messages(b, one, other)?;
    }
    for rewrite in [
        // Through the chats, because the index on messages starts with the chat.
        "UPDATE message SET sender_key = ? WHERE chat_id IN (SELECT chat_id FROM chat) AND sender_key = ?",
        "UPDATE message SET quoted_sender_key = ? WHERE quoted_sender_key = ?",
        "DELETE FROM reaction WHERE sender_key = ? AND ts_ms < (
             SELECT f.ts_ms FROM reaction AS f WHERE f.msg_id = reaction.msg_id AND f.sender_key = ?)",
        "UPDATE OR IGNORE reaction SET sender_key = ? WHERE sender_key = ?",
        "UPDATE OR IGNORE receipt SET recipient_id = ? WHERE recipient_id = ?",
        "UPDATE OR IGNORE recipient SET person_id = ? WHERE person_id = ?",
        "UPDATE OR IGNORE member SET person_id = ? WHERE person_id = ?",
        "UPDATE person_jid SET person_id = ? WHERE person_id = ?",
        "UPDATE OR IGNORE picture SET owner_id = ? WHERE kind = 0 AND owner_id = ?",
    ] {
        sql!(b.c, rewrite, into, from)?;
    }
    match (chat_of(b, into)?, chat_of(b, from)?) {
        (Some(one), Some(other)) => merge_chats(b, one, other, into)?,
        (None, Some(chat)) => {
            sql!(b.c, "UPDATE chat SET person_id = ? WHERE chat_id = ?", into, chat)?;
            b.touch(chat);
        }
        (chat, None) => chat.into_iter().for_each(|chat| b.touch(chat)),
    }
    for leftover in [
        "DELETE FROM reaction WHERE sender_key = ?",
        "DELETE FROM receipt WHERE recipient_id = ?",
        "DELETE FROM recipient WHERE person_id = ?",
        "DELETE FROM member WHERE person_id = ?",
        "DELETE FROM picture WHERE kind = 0 AND owner_id = ?",
    ] {
        sql!(b.c, leftover, from)?;
    }
    sql!(
        b.c,
        "UPDATE person SET (lid, pn, saved_name, first_name, verified_name, push_name, avatar_id, hidden_number, verified_level) = (
             SELECT coalesce(person.lid, f.lid), coalesce(person.pn, f.pn), coalesce(person.saved_name, f.saved_name),
                    CASE WHEN person.saved_name IS NULL THEN f.first_name ELSE person.first_name END,
                    coalesce(person.verified_name, f.verified_name), coalesce(person.push_name, f.push_name),
                    coalesce(person.avatar_id, f.avatar_id), coalesce(person.hidden_number, f.hidden_number),
                    CASE WHEN person.verified_name IS NULL THEN f.verified_level ELSE person.verified_level END
             FROM person AS f WHERE f.person_id = ?), rev = ?
         WHERE person_id = ?",
        from,
        b.rev,
        into,
    )?;
    sql!(b.c, "DELETE FROM person WHERE person_id = ?", from)?;
    sql!(b.c, "INSERT INTO merged_person (person_id, rev) VALUES (?, ?)", from, b.rev)?;
    b.count("people_merged");
    Ok(into)
}

/// Makes one chat of two. The older one stays and takes the other one's messages.
fn merge_chats(b: &mut Batch, one: i64, other: i64, person: i64) -> Result<(), StoreError> {
    let (into, from) = (one.min(other), one.max(other));
    let clashes = crate::engine::store::sql::rows::<(BigInt, BigInt), (i64, i64)>(
        b.c,
        "SELECT old.msg_id, kept.msg_id FROM message AS old
         JOIN message AS kept ON kept.chat_id = ? AND kept.sender_key = old.sender_key AND kept.wa_id = old.wa_id
         WHERE old.chat_id = ?",
        &[into.into(), from.into()],
    )?;
    for (one, other) in clashes {
        merge_messages(b, one, other)?;
    }
    // On the phone it was one chat all along, so it is read as far as either of them.
    sql!(
        b.c,
        "UPDATE chat SET (unread_older, read_ts_ms, read_msg_id) = (
             SELECT f.unread_older, f.read_ts_ms, f.read_msg_id FROM chat AS f WHERE f.chat_id IN (?, ?)
             ORDER BY f.read_ts_ms DESC, f.read_msg_id DESC LIMIT 1)
         WHERE chat_id = ?",
        into,
        from,
        into,
    )?;
    super::ingest::app_state::merge_chat_settings(b, into, from)?;
    sql!(
        b.c,
        "UPDATE chat SET (last_phone_ts_ms, ephemeral_expiry_s, cleared_before_ms, deleted_ms, history_complete) = (
             SELECT max(chat.last_phone_ts_ms, f.last_phone_ts_ms),
                    max(chat.ephemeral_expiry_s, f.ephemeral_expiry_s), max(chat.cleared_before_ms, f.cleared_before_ms),
                    max(chat.deleted_ms, f.deleted_ms), min(chat.history_complete, f.history_complete)
             FROM chat AS f WHERE f.chat_id = ?)
         WHERE chat_id = ?",
        from,
        into,
    )?;
    sql!(b.c, "UPDATE message SET chat_id = ?, rev = ? WHERE chat_id = ?", into, b.rev, from)?;
    sql!(b.c, "UPDATE outbox SET chat_id = ? WHERE chat_id = ?", into, from)?;
    sql!(b.c, "DELETE FROM chat WHERE chat_id = ?", from)?;
    sql!(b.c, "UPDATE merged_chat SET into_id = ?, rev = ? WHERE into_id = ?", into, b.rev, from)?;
    sql!(b.c, "INSERT INTO merged_chat (chat_id, into_id, rev) VALUES (?, ?, ?)", from, into, b.rev)?;
    sql!(b.c, "UPDATE chat SET person_id = ? WHERE chat_id = ?", person, into)?;
    b.forget(from);
    b.touch(into);
    b.count("chats_merged");
    Ok(())
}

/// Two rows turned out to be the same message. The one that has the message stays, or the older one
/// if both do, and takes over what is known about the other.
fn merge_messages(b: &mut Batch, one: i64, other: i64) -> Result<(), StoreError> {
    let kept: Option<i64> = row!(
        b.c,
        BigInt,
        "SELECT msg_id FROM message WHERE msg_id IN (?, ?) ORDER BY kind IN (0, 18), ts_source >= 2, msg_id LIMIT 1",
        one,
        other,
    )?;
    let into = kept.unwrap_or(one);
    let from = if into == one { other } else { one };
    sql!(
        b.c,
        "UPDATE message SET (ack, revoked, deleted_for_me, rev) = (
             SELECT max(message.ack, f.ack), max(message.revoked, f.revoked), max(message.deleted_for_me, f.deleted_for_me), ?
             FROM message AS f WHERE f.msg_id = ?)
         WHERE msg_id = ?",
        b.rev,
        from,
        into,
    )?;
    super::ingest::app_state::merge_star(b, into, from)?;
    // An edit that waited for the message and didn't know whether its words are a text or a caption.
    sql!(
        b.c,
        "UPDATE message SET (text, caption, edited_ts_ms) = (
             SELECT CASE WHEN message.kind = 1 THEN coalesce(f.text, f.caption) END,
                    CASE WHEN message.kind <> 1 THEN coalesce(f.caption, f.text) END, f.edited_ts_ms
             FROM message AS f WHERE f.msg_id = ?)
         WHERE msg_id = ? AND edited_ts_ms < (SELECT f.edited_ts_ms FROM message AS f WHERE f.msg_id = ?)",
        from,
        into,
        from,
    )?;
    // Of two reactions by one person the newer one stays, and the HD copy of a file.
    for outdated in [
        "DELETE FROM reaction WHERE msg_id = ? AND ts_ms < (
             SELECT f.ts_ms FROM reaction AS f WHERE f.msg_id = ? AND f.sender_key = reaction.sender_key)",
        "DELETE FROM media WHERE msg_id = ? AND hd < (SELECT f.hd FROM media AS f WHERE f.msg_id = ?)",
    ] {
        sql!(b.c, outdated, into, from)?;
    }
    for rewrite in [
        "UPDATE OR IGNORE reaction SET msg_id = ? WHERE msg_id = ?",
        "UPDATE OR IGNORE receipt SET msg_id = ? WHERE msg_id = ?",
        "UPDATE OR IGNORE media SET msg_id = ? WHERE msg_id = ?",
        "UPDATE OR IGNORE thumbnail SET msg_id = ? WHERE msg_id = ?",
        "UPDATE OR IGNORE preview SET msg_id = ? WHERE msg_id = ?",
    ] {
        sql!(b.c, rewrite, into, from)?;
    }
    // It can have been the preview of a group, which no one else tells about this.
    let chat: Option<i64> = row!(b.c, BigInt, "DELETE FROM message WHERE msg_id = ? RETURNING chat_id", from)?;
    chat.into_iter().for_each(|chat| b.touch(chat));
    super::ingest::messages::clear_if_deleted(b, into)
}