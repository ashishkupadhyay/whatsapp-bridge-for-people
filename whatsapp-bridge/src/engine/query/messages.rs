//! The messages of a chat, oldest first, in the one order there is: (ts_ms, msg_id) (REL-TIME-02).

use super::{MAX_ROWS, Person, PersonColumns, person};
use crate::engine::store::StoreError;
use crate::engine::store::sql::{Value, row, rows};
use diesel::Queryable;
use diesel::sql_types::{BigInt, Binary, Bool, Nullable, Text};
use diesel::sqlite::SqliteConnection;
use std::collections::HashMap;

#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Message {
    pub(crate) row: Row,
    pub(crate) sender: Person,
    pub(crate) quote: Option<Quote>,
    pub(crate) media: Option<Media>,
    pub(crate) reactions: Vec<Reaction>,
}

#[derive(Clone, PartialEq, Eq, Queryable)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Row {
    pub(crate) id: i64,
    pub(crate) wa_id: String,
    pub(crate) ts_ms: i64,
    /// 0 WhatsApp's time, 1 this PC's while it is being sent, 2 none, 3 that of a later change.
    pub(crate) ts_source: i64,
    /// `ingest::content::Kind`.
    pub(crate) kind: i64,
    pub(crate) text: Option<String>,
    pub(crate) caption: Option<String>,
    pub(crate) details: Option<String>,
    pub(crate) forwarded: i64,
    /// 0 pending, 1 sent, 2 delivered, 3 read, 4 played.
    pub(crate) ack: i64,
    pub(crate) send_error: Option<i64>,
    pub(crate) edited_ts_ms: i64,
    pub(crate) expires_ms: i64,
    pub(crate) revoked: bool,
    pub(crate) starred: bool,
    /// `thumbnail` has a small picture.
    pub(crate) has_thumbnail: bool,
}
type RowColumns = (
    BigInt,
    Text,
    BigInt,
    BigInt,
    BigInt,
    Nullable<Text>,
    Nullable<Text>,
    Nullable<Text>,
    BigInt,
    BigInt,
    Nullable<BigInt>,
    BigInt,
    BigInt,
    Bool,
    Bool,
    Bool,
);

/// The message this one answers, as it was sent along. `by_key` finds the message itself.
#[derive(Clone, PartialEq, Eq, Queryable)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Quote {
    pub(crate) wa_id: String,
    pub(crate) kind: Option<i64>,
    pub(crate) preview: Option<String>,
    pub(crate) sender: Option<Person>,
}
type QuoteColumns = (Text, Nullable<BigInt>, Nullable<Text>, Nullable<PersonColumns>);

#[derive(Clone, PartialEq, Eq, Queryable)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Media {
    /// 0 remote, 1 downloading, 2 here, 3 failed, 4 expired.
    pub(crate) state: i64,
    pub(crate) hd: bool,
    pub(crate) mime: Option<String>,
    pub(crate) file_name: Option<String>,
    pub(crate) size: Option<i64>,
    pub(crate) width: Option<i64>,
    pub(crate) height: Option<i64>,
    pub(crate) duration_ms: Option<i64>,
    pub(crate) waveform: Option<Vec<u8>>,
    pub(crate) local_path: Option<String>,
}
type MediaColumns = (
    BigInt,
    Bool,
    Nullable<Text>,
    Nullable<Text>,
    Nullable<BigInt>,
    Nullable<BigInt>,
    Nullable<BigInt>,
    Nullable<BigInt>,
    Nullable<Binary>,
    Nullable<Text>,
);

#[derive(Clone, PartialEq, Eq, Queryable)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Reaction {
    pub(crate) emoji: String,
    pub(crate) ts_ms: i64,
    pub(crate) sender: Person,
}

type Columns = (RowColumns, PersonColumns, Nullable<QuoteColumns>, Nullable<MediaColumns>);
type Loaded = (Row, Person, Option<Quote>, Option<Media>);

/// A message's position in its chat.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Place {
    pub(crate) ts_ms: i64,
    pub(crate) id: i64,
}

impl From<&Message> for Place {
    fn from(message: &Message) -> Self {
        Self { ts_ms: message.row.ts_ms, id: message.row.id }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Part {
    Newest,
    /// The ones before this message, without it.
    Before(Place),
    /// This message and the ones after it. Also to read again what is on the screen.
    From(Place),
}

#[cfg_attr(test, derive(Debug))]
pub(crate) struct Page {
    /// Oldest first.
    pub(crate) messages: Vec<Message>,
    /// The store has more in the direction that was read.
    pub(crate) more: bool,
}

fn select(rest: &str) -> String {
    format!(
        "SELECT m.msg_id, m.wa_id, m.ts_ms, m.ts_source, m.kind, m.text, m.caption, m.details, m.forwarded, m.ack,
                m.send_error, m.edited_ts_ms, m.expires_ms, m.revoked, m.starred,
                EXISTS (SELECT 1 FROM thumbnail AS t WHERE t.msg_id = m.msg_id),
                {}, m.quoted_wa_id, m.quoted_kind, m.quoted_preview, {},
                f.state, f.hd, f.mime, f.file_name, f.size, f.width, f.height, f.duration_ms, f.waveform, f.local_path
         FROM message AS m
         LEFT JOIN person AS s ON s.person_id = m.sender_key
         LEFT JOIN person AS q ON q.person_id = m.quoted_sender_key
         LEFT JOIN media AS f ON f.msg_id = m.msg_id
         WHERE m.kind <> 0 AND m.deleted_for_me = 0 AND {rest}",
        person("m.sender_key", "s"),
        person("m.quoted_sender_key", "q"),
    )
}

pub(super) fn page_sql(forward: bool) -> String {
    select(if forward {
        "m.chat_id = ? AND (m.ts_ms, m.msg_id) >= (?, ?) ORDER BY m.ts_ms, m.msg_id LIMIT ?"
    } else {
        "m.chat_id = ? AND (m.ts_ms, m.msg_id) < (?, ?) ORDER BY m.ts_ms DESC, m.msg_id DESC LIMIT ?"
    })
}

pub(crate) fn page(c: &mut SqliteConnection, chat: i64, part: Part, count: i64) -> Result<Page, StoreError> {
    let (forward, place) = match part {
        Part::Newest => (false, Place { ts_ms: i64::MAX, id: i64::MAX }),
        Part::Before(place) => (false, place),
        Part::From(place) => (true, place),
    };
    let count = count.clamp(0, MAX_ROWS);
    // One more than asked for says whether there are more.
    let values = [chat, place.ts_ms, place.id, count + 1].map(Into::into);
    let mut messages = load(c, &page_sql(forward), &values)?;
    let more = messages.len() as i64 > count;
    messages.truncate(count as usize);
    if !forward {
        messages.reverse();
    }
    add_reactions(c, &mut messages)?;
    Ok(Page { messages, more })
}

/// The message a quote, a notification or a search result points to.
pub(crate) fn by_key(
    c: &mut SqliteConnection,
    chat: i64,
    sender: i64,
    wa_id: &str,
) -> Result<Option<Message>, StoreError> {
    let sql = select("m.chat_id = ? AND m.sender_key = ? AND m.wa_id = ?");
    let mut found = load(c, &sql, &[chat.into(), sender.into(), wa_id.into()])?;
    add_reactions(c, &mut found)?;
    Ok(found.pop())
}

/// Read one by one when they come on the screen: they are the largest part of a message.
pub(crate) fn thumbnail(c: &mut SqliteConnection, id: i64) -> Result<Option<Vec<u8>>, StoreError> {
    row!(c, Binary, "SELECT jpeg FROM thumbnail WHERE msg_id = ?", id)
}

fn load(c: &mut SqliteConnection, sql: &str, values: &[Value]) -> Result<Vec<Message>, StoreError> {
    let loaded = rows::<Columns, Loaded>(c, sql, values)?;
    let message = |(row, sender, quote, media)| Message { row, sender, quote, media, reactions: Vec::new() };
    Ok(loaded.into_iter().map(message).collect())
}

pub(super) fn reactions_sql() -> String {
    // The IDs as one JSON list, so that it is the same statement for any number of them.
    format!(
        "SELECT r.msg_id, r.emoji, r.ts_ms, {} FROM json_each(?) AS ids
         JOIN reaction AS r ON r.msg_id = ids.value
         LEFT JOIN person AS s ON s.person_id = r.sender_key
         WHERE r.emoji <> ''",
        person("r.sender_key", "s"),
    )
}

fn add_reactions(c: &mut SqliteConnection, messages: &mut [Message]) -> Result<(), StoreError> {
    if messages.is_empty() {
        return Ok(());
    }
    let ids = serde_json::Value::from_iter(messages.iter().map(|message| message.row.id)).to_string();
    let found = rows::<(BigInt, (Text, BigInt, PersonColumns)), (i64, Reaction)>(c, &reactions_sql(), &[(&ids).into()])?;
    let mut by_message: HashMap<i64, Vec<Reaction>> = HashMap::new();
    for (id, reaction) in found {
        by_message.entry(id).or_default().push(reaction);
    }
    for message in messages {
        message.reactions = by_message.remove(&message.row.id).unwrap_or_default();
        message.reactions.sort_by_key(|reaction| (reaction.ts_ms, reaction.sender.id));
    }
    Ok(())
}
