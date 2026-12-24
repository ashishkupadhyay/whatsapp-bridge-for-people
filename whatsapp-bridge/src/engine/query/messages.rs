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
    /// The larger preview of a link or a document (C3a retest).
    pub(crate) preview: Option<Preview>,
    pub(crate) reactions: Vec<Reaction>,
    /// A business message's title, footer and buttons, from its `raw` (plan-09 C4, item 3).
    pub(crate) template: Option<serde_json::Value>,
}

#[derive(Clone, PartialEq, Eq, Queryable)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Preview {
    /// As `Media::state`.
    pub(crate) state: i64,
    pub(crate) width: Option<i64>,
    pub(crate) height: Option<i64>,
    pub(crate) local_path: Option<String>,
}
type PreviewColumns = (BigInt, Nullable<BigInt>, Nullable<BigInt>, Nullable<Text>);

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
    /// 0 remote, 1 downloading, 2 here, 3 failed, 4 expired, 5 its copy can't be opened.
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

type Columns = (RowColumns, PersonColumns, Nullable<QuoteColumns>, Nullable<MediaColumns>, Nullable<PreviewColumns>);
type Loaded = (Row, Person, Option<Quote>, Option<Media>, Option<Preview>);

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
        "SELECT m.msg_id, m.wa_id, m.ts_ms, m.ts_source, m.kind, m.text, m.caption, m.details, m.forwarded, {ack},
                m.send_error, m.edited_ts_ms, m.expires_ms, m.revoked, m.starred,
                EXISTS (SELECT 1 FROM thumbnail AS t WHERE t.msg_id = m.msg_id),
                {}, m.quoted_wa_id, m.quoted_kind, m.quoted_preview, {},
                f.state, f.hd, f.mime, f.file_name, f.size, f.width, f.height, f.duration_ms, f.waveform, f.local_path,
                v.state, v.width, v.height, v.local_path
         FROM message AS m
         LEFT JOIN person AS s ON s.person_id = m.sender_key
         LEFT JOIN person AS q ON q.person_id = m.quoted_sender_key
         LEFT JOIN media AS f ON f.msg_id = m.msg_id
         LEFT JOIN preview AS v ON v.msg_id = m.msg_id
         WHERE m.kind <> 0 AND m.deleted_for_me = 0 AND {rest}",
        person("m.sender_key", "s"),
        person("m.quoted_sender_key", "q"),
        ack = super::shown_ack("m"),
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

/// What changed in the part of a chat the app shows: from `from` on, after `rev`.
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Changes {
    /// Ask for what comes after this one the next time.
    pub(crate) rev: i64,
    /// New or changed, oldest first.
    pub(crate) messages: Vec<Message>,
    /// Deleted for me since: they leave the screen.
    pub(crate) gone: Vec<i64>,
    /// How many messages that part has now. When the app has another number after the changes, rows
    /// went without a trace (a cleared chat, two copies that became one), and it reads the part again.
    pub(crate) count: i64,
    /// People with another name or picture: rows that show them are read again.
    pub(crate) people: Vec<i64>,
    /// The chat became part of this one: the app opens that one instead.
    pub(crate) moved_to: Option<i64>,
}

pub(super) fn changed_sql() -> String {
    select("m.chat_id = ? AND (m.ts_ms, m.msg_id) >= (?, ?) AND m.rev > ? ORDER BY m.ts_ms, m.msg_id")
}

/// Reads only through the index on the chat's messages, from `from` on: the part on the screen is
/// small, the chat can be large.
pub(crate) fn changes(c: &mut SqliteConnection, chat: i64, from: Place, rev: i64) -> Result<Changes, StoreError> {
    let values = [chat, from.ts_ms, from.id, rev].map(Into::into);
    let mut messages = load(c, &changed_sql(), &values)?;
    add_reactions(c, &mut messages)?;
    let gone = rows::<BigInt, i64>(
        c,
        "SELECT msg_id FROM message
         WHERE chat_id = ? AND (ts_ms, msg_id) >= (?, ?) AND rev > ? AND deleted_for_me = 1",
        &values,
    )?;
    let count = row!(
        c,
        BigInt,
        "SELECT count(*) FROM message WHERE chat_id = ? AND (ts_ms, msg_id) >= (?, ?) AND kind <> 0 AND deleted_for_me = 0",
        chat,
        from.ts_ms,
        from.id,
    )?;
    let people = rows::<BigInt, i64>(c, super::chats::CHANGED_PEOPLE_SQL, &[rev.into()])?;
    Ok(Changes {
        rev: super::chats::rev(c)?,
        messages,
        gone,
        count: count.unwrap_or_default(),
        people,
        moved_to: row!(c, BigInt, "SELECT into_id FROM merged_chat WHERE chat_id = ?", chat)?,
    })
}

/// What a chat needs when it opens, beside its messages.
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Opening {
    /// Read up to here: the "unread messages" line goes after it.
    pub(crate) read: Place,
    pub(crate) unread: i64,
    /// A group's members, for its header: saved names first, the user last ("Ana, Ben, You", as on the phone).
    pub(crate) members: Vec<Person>,
    /// The chat became part of this one.
    pub(crate) moved_to: Option<i64>,
}

/// Members a header shows, at most.
const HEADER_MEMBERS: i64 = 60;

pub(crate) fn opening(c: &mut SqliteConnection, chat: i64) -> Result<Option<Opening>, StoreError> {
    let Some((ts_ms, id, unread)) =
        row!(c, (BigInt, BigInt, BigInt), "SELECT read_ts_ms, read_msg_id, unread FROM chat WHERE chat_id = ?", chat)?
    else {
        let moved_to = row!(c, BigInt, "SELECT into_id FROM merged_chat WHERE chat_id = ?", chat)?;
        return Ok(moved_to.map(|into| Opening { read: Place { ts_ms: 0, id: 0 }, unread: 0, members: Vec::new(), moved_to: Some(into) }));
    };
    let members = rows::<PersonColumns, Person>(
        c,
        &format!(
            "SELECT {} FROM member AS g JOIN person AS p ON p.person_id = g.person_id
             WHERE g.chat_id = ?
             ORDER BY g.person_id = 0, p.saved_name IS NULL, coalesce(p.saved_name, p.verified_name, p.push_name, p.pn) LIMIT ?",
            person("p.person_id", "p"),
        ),
        &[chat.into(), HEADER_MEMBERS.into()],
    )?;
    Ok(Some(Opening { read: Place { ts_ms, id }, unread, members, moved_to: None }))
}

/// `ingest::content::Kind::System`: a notice, such as "Ana added Ben".
const NOTICE: i64 = 16;

/// The people that the notices among `messages` name, by the ID they name them with.
pub(crate) fn notice_people(c: &mut SqliteConnection, messages: &[Message]) -> Result<HashMap<String, Person>, StoreError> {
    let named: Vec<String> = messages
        .iter()
        .filter(|message| message.row.kind == NOTICE)
        .filter_map(|message| serde_json::from_str::<serde_json::Value>(message.row.details.as_deref()?).ok())
        .filter_map(|details| details.get("values")?.as_array().cloned())
        .flatten()
        .filter_map(|value| value.as_str().filter(|text| text.contains('@')).map(str::to_owned))
        .collect();
    if named.is_empty() {
        return Ok(HashMap::new());
    }
    let list = serde_json::to_string(&named).unwrap_or_default();
    let found = rows::<(Text, PersonColumns), (String, Person)>(
        c,
        &format!(
            "SELECT j.jid, {} FROM person_jid AS j JOIN person AS p ON p.person_id = j.person_id
             WHERE j.jid IN (SELECT value FROM json_each(?))",
            person("p.person_id", "p"),
        ),
        &[list.as_str().into()],
    )?;
    Ok(found.into_iter().collect())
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
    let message = |(row, sender, quote, media, preview)| Message { row, sender, quote, media, preview, reactions: Vec::new(), template: None };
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

/// A business message's template, read from its `raw`: only a text keeps one (plan-09 C4, item 3).
fn add_templates(c: &mut SqliteConnection, messages: &mut [Message]) -> Result<(), StoreError> {
    let texts: Vec<i64> = messages.iter().filter(|message| message.row.kind == TEXT).map(|message| message.row.id).collect();
    if texts.is_empty() {
        return Ok(());
    }
    let ids = serde_json::Value::from_iter(texts).to_string();
    let found = rows::<(BigInt, Binary), (i64, Vec<u8>)>(
        c,
        "SELECT m.msg_id, m.raw FROM json_each(?) AS ids JOIN message AS m ON m.msg_id = ids.value WHERE m.raw IS NOT NULL",
        &[(&ids).into()],
    )?;
    let mut by_message: HashMap<i64, serde_json::Value> = HashMap::new();
    for (id, raw) in found {
        if let Some(template) = crate::engine::ingest::templates::template(&raw) {
            by_message.insert(id, template);
        }
    }
    for message in messages {
        message.template = by_message.remove(&message.row.id);
    }
    Ok(())
}

/// `ingest::content::Kind::Text`.
const TEXT: i64 = 1;

fn add_reactions(c: &mut SqliteConnection, messages: &mut [Message]) -> Result<(), StoreError> {
    add_templates(c, messages)?;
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
