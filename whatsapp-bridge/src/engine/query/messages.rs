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
    /// For a photo or video of an album: the reactions on the album's header, which is what the phone
    /// reacts to when a whole grid is chosen (d9 retest). Every item of the album carries them.
    pub(crate) album_reactions: Vec<Reaction>,
    /// The quote is of a whole album (its header): how many photos and videos are here.
    pub(crate) quoted_album: Option<QuotedAlbum>,
}

/// A quoted album's photos and videos (d9 retest: a reply to a grid showed "waiting for this message").
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct QuotedAlbum {
    pub(crate) photos: i64,
    pub(crate) videos: i64,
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
    /// The time the bubble shows (D2 test): for the user's message written on this PC, when it was
    /// written, as the phone shows it, also when it went later; else `ts_ms`. The order stays `ts_ms`.
    pub(crate) shown_ms: i64,
    /// Someone kept it ("Keep in chat"): it stays when its time is up (disappearing messages). Not for
    /// one whose keep isn't known (`kept` 2, schema 16), which stays too.
    pub(crate) kept: bool,
    /// The user's changes that wait for WhatsApp, as `changes::Kind::bit`s (D2b): an edit shows the
    /// clock beside "Edited", a delete for everyone "Deleting…".
    pub(crate) pending: i64,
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
    BigInt,
    Bool,
    BigInt,
);

/// The message this one answers, as it was sent along. `by_key` finds the message itself.
#[derive(Clone, PartialEq, Eq, Queryable)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Quote {
    pub(crate) wa_id: String,
    pub(crate) kind: Option<i64>,
    /// Its words: a contact's or a place's name when the store has the message (D2 test).
    pub(crate) preview: Option<String>,
    pub(crate) sender: Option<Person>,
    /// The message itself, when the store has it: its small picture shows in the quote (D2 test).
    pub(crate) msg_id: Option<i64>,
    pub(crate) has_thumbnail: Option<bool>,
    /// A voice note's or a video's length.
    pub(crate) duration_ms: Option<i64>,
    /// The message's own time, when the store has it: with msg_id its place, so a click on the quote
    /// goes there (D2b test).
    pub(crate) ts_ms: Option<i64>,
}
type QuoteColumns =
    (Text, Nullable<BigInt>, Nullable<Text>, Nullable<PersonColumns>, Nullable<BigInt>, Nullable<Bool>, Nullable<BigInt>, Nullable<BigInt>);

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
    /// A file the user sends that isn't on the media server yet, nor stopped (D4b): the bubble shows
    /// the ring with Cancel (UX-CHAT-32). Its HD copy too, until that is there: the ring counts both.
    pub(crate) uploading: bool,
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
    Bool,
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

/// The longest a message of the user's may have waited to go and still show when it was written.
const LONGEST_WAIT_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// What `Row::shown_ms` is, in SQL, for the message table as `m`. A message written on this PC is
/// stored before WhatsApp's time (its `local_ts_ms` is earlier); one from the user's phone after it.
pub(crate) fn shown_time(m: &str) -> String {
    format!(
        "CASE WHEN {m}.sender_key = 0 AND {m}.local_ts_ms < {m}.ts_ms AND {m}.ts_ms - {m}.local_ts_ms <= {LONGEST_WAIT_MS}
              THEN {m}.local_ts_ms ELSE {m}.ts_ms END"
    )
}

fn select(rest: &str) -> String {
    select_any(&format!("m.kind <> {MISSING} AND {rest}"))
}

/// As `select`, with rows of the missing kind too: the header of a whole album's pin is one (joined-build test).
fn select_any(rest: &str) -> String {
    format!(
        "SELECT m.msg_id, m.wa_id, m.ts_ms, m.ts_source, m.kind, m.text, m.caption, m.details, m.forwarded, {ack},
                m.send_error, m.edited_ts_ms, m.expires_ms, m.revoked, m.starred,
                EXISTS (SELECT 1 FROM thumbnail AS t WHERE t.msg_id = m.msg_id), {shown}, m.kept = 1, {pending},
                {}, m.quoted_wa_id, m.quoted_kind,
                CASE qm.kind WHEN 12 THEN coalesce(json_extract(qm.details, '$[0].name'), m.quoted_preview)
                             WHEN 10 THEN coalesce(json_extract(qm.details, '$.name'), json_extract(qm.details, '$.address'), m.quoted_preview)
                             ELSE m.quoted_preview END,
                {}, qm.msg_id,
                CASE WHEN qm.msg_id IS NULL THEN NULL ELSE EXISTS (SELECT 1 FROM thumbnail AS qt WHERE qt.msg_id = qm.msg_id) END,
                qf.duration_ms, qm.ts_ms,
                f.state, f.hd, f.mime, f.file_name, f.size, f.width, f.height, f.duration_ms, f.waveform, f.local_path,
                CASE WHEN f.msg_id IS NULL THEN NULL ELSE EXISTS (
                    SELECT 1 FROM upload AS u WHERE u.msg_id = m.msg_id AND u.uploaded_ms = 0 AND u.stopped = 0
                        AND NOT EXISTS (SELECT 1 FROM upload AS z WHERE z.msg_id = m.msg_id AND z.copy = 0 AND z.stopped <> 0)) END,
                v.state, v.width, v.height, v.local_path
         FROM message AS m
         LEFT JOIN person AS s ON s.person_id = m.sender_key
         LEFT JOIN person AS q ON q.person_id = m.quoted_sender_key
         LEFT JOIN message AS qm ON m.quoted_wa_id IS NOT NULL AND qm.chat_id = m.chat_id AND qm.sender_key = m.quoted_sender_key
             AND qm.wa_id = m.quoted_wa_id AND qm.deleted_for_me = 0 AND qm.revoked = 0
         LEFT JOIN media AS qf ON qf.msg_id = qm.msg_id
         LEFT JOIN media AS f ON f.msg_id = m.msg_id
         LEFT JOIN preview AS v ON v.msg_id = m.msg_id
         WHERE m.deleted_for_me = 0 AND {rest}",
        person("m.sender_key", "s"),
        person("m.quoted_sender_key", "q"),
        ack = super::shown_ack("m"),
        shown = shown_time("m"),
        pending = crate::engine::changes::pending_sql("m"),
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
    /// Marked unread, on the phone or here: opening it reads it (C4).
    pub(crate) marked: bool,
    /// A group's members, for its header: saved names first, the user last ("Ana, Ben, You", as on the phone).
    pub(crate) members: Vec<Person>,
    /// The chat became part of this one.
    pub(crate) moved_to: Option<i64>,
    /// The user is an admin of the group: they may delete others' messages for everyone (D2b).
    pub(crate) admin: bool,
    /// The user may pin here (`changes::can_pin`).
    pub(crate) can_pin: bool,
}

/// Members a header shows, at most.
const HEADER_MEMBERS: i64 = 60;

pub(crate) fn opening(c: &mut SqliteConnection, chat: i64) -> Result<Option<Opening>, StoreError> {
    let Some((ts_ms, id, unread, marked)): Option<(i64, i64, i64, i64)> =
        row!(c, (BigInt, BigInt, BigInt, BigInt), "SELECT read_ts_ms, read_msg_id, unread, marked_unread FROM chat WHERE chat_id = ?", chat)?
    else {
        let moved_to = row!(c, BigInt, "SELECT into_id FROM merged_chat WHERE chat_id = ?", chat)?;
        return Ok(moved_to.map(|into| Opening {
            read: Place { ts_ms: 0, id: 0 },
            unread: 0,
            marked: false,
            members: Vec::new(),
            moved_to: Some(into),
            admin: false,
            can_pin: false,
        }));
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
    let admin = row!(c, BigInt, "SELECT count(*) FROM member WHERE chat_id = ? AND person_id = 0 AND role > 0", chat)?.unwrap_or(0) > 0;
    let can_pin = crate::engine::changes::can_pin(c, chat)?;
    Ok(Some(Opening { read: Place { ts_ms, id }, unread, marked: marked != 0, members, moved_to: None, admin, can_pin }))
}

/// A pinned message as the bar under the chat's header shows it (D2b).
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Pinned {
    pub(crate) message: Message,
    pub(crate) pinned_ms: i64,
    pub(crate) ends_ms: i64,
    /// A whole album, pinned by its header as the phone does: its photos and videos there now, oldest first.
    pub(crate) album: Vec<AlbumItem>,
}

/// A photo or video of an album: its row, time and kind.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct AlbumItem {
    pub(crate) id: i64,
    pub(crate) ts_ms: i64,
    pub(crate) kind: i64,
}

/// `ingest::content::Kind`: a message the store knows only by its ID, here an album's header.
const MISSING: i64 = 0;

/// The photos and videos there now of the album whose header is message `wa_id` of chat `chat`, both SQL
/// (joined-build test: the phone pins a whole grid by its header, which the store keeps as a row of the
/// missing kind).
pub(crate) fn album_items_sql(chat: &str, wa_id: &str) -> String {
    format!(
        "SELECT a.msg_id, a.ts_ms, a.kind FROM message AS a WHERE a.chat_id = {chat} AND a.kind IN (2, 3)
         AND a.revoked = 0 AND a.deleted_for_me = 0 AND json_valid(a.details) AND json_extract(a.details, '$.album') = {wa_id}"
    )
}

/// The chat's pins now, newest first, at most as many as the phone shows. The app hides one when
/// its `ends_ms` has come. A pin of a message the store doesn't have shows only when it is an album's
/// header with photos or videos here.
pub(crate) fn pins(c: &mut SqliteConnection, chat: i64, now_ms: i64) -> Result<Vec<Pinned>, StoreError> {
    let found = rows::<(BigInt, BigInt, BigInt), (i64, i64, i64)>(
        c,
        &format!(
            "SELECT p.msg_id, p.ts_ms, p.ends_ms FROM pin AS p JOIN message AS m ON m.msg_id = p.msg_id
             WHERE m.chat_id = ? AND p.pinned = 1 AND p.ends_ms > ? AND m.revoked = 0 AND m.deleted_for_me = 0
               AND (m.kind <> {MISSING} OR EXISTS ({}))
             ORDER BY p.ts_ms DESC LIMIT ?",
            album_items_sql("m.chat_id", "m.wa_id"),
        ),
        &[chat.into(), now_ms.into(), crate::engine::changes::MOST_PINS.into()],
    )?;
    let mut pins = Vec::with_capacity(found.len());
    for (id, pinned_ms, ends_ms) in found {
        let mut found = load(c, &select_any("m.chat_id = ? AND m.msg_id = ?"), &[chat.into(), id.into()])?;
        add_reactions(c, &mut found)?;
        let Some(message) = found.pop() else { continue };
        let album = if message.row.kind == MISSING {
            rows::<(BigInt, BigInt, BigInt), (i64, i64, i64)>(
                c,
                &format!("{} ORDER BY a.ts_ms, a.msg_id", album_items_sql("?", "?")),
                &[chat.into(), message.row.wa_id.as_str().into()],
            )?
            .into_iter()
            .map(|(id, ts_ms, kind)| AlbumItem { id, ts_ms, kind })
            .collect()
        } else {
            Vec::new()
        };
        pins.push(Pinned { message, pinned_ms, ends_ms, album });
    }
    Ok(pins)
}

/// `ingest::content::Kind::System`: a notice, such as "Ana added Ben".
pub(super) const NOTICE: i64 = 16;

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

/// Message `id` of `chat`, as the list shows it: the one a draft's reply bar answers (D2).
pub(crate) fn by_id(c: &mut SqliteConnection, chat: i64, id: i64) -> Result<Option<Message>, StoreError> {
    let sql = select("m.chat_id = ? AND m.msg_id = ?");
    let mut found = load(c, &sql, &[chat.into(), id.into()])?;
    add_reactions(c, &mut found)?;
    Ok(found.pop())
}

/// Read one by one when they come on the screen: they are the largest part of a message.
pub(crate) fn thumbnail(c: &mut SqliteConnection, id: i64) -> Result<Option<Vec<u8>>, StoreError> {
    row!(c, Binary, "SELECT jpeg FROM thumbnail WHERE msg_id = ?", id)
}

fn load(c: &mut SqliteConnection, sql: &str, values: &[Value]) -> Result<Vec<Message>, StoreError> {
    let loaded = rows::<Columns, Loaded>(c, sql, values)?;
    let message = |(row, sender, quote, media, preview)| Message {
        row,
        sender,
        quote,
        media,
        preview,
        reactions: Vec::new(),
        template: None,
        album_reactions: Vec::new(),
        quoted_album: None,
    };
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

/// A business message's template, read from its `raw` (plan-09 C4, item 3): a text keeps one, and a
/// picture, video or file that was its header (C5 retest).
fn add_templates(c: &mut SqliteConnection, messages: &mut [Message]) -> Result<(), StoreError> {
    let texts: Vec<i64> = messages.iter().filter(|message| WITH_TEMPLATE.contains(&message.row.kind)).map(|message| message.row.id).collect();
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
/// `ingest::content::Kind`: Text, Image, Video and Document, the kinds a business message is.
const WITH_TEMPLATE: [i64; 4] = [TEXT, 2, 3, 8];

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
    for message in messages.iter_mut() {
        message.reactions = by_message.remove(&message.row.id).unwrap_or_default();
        message.reactions.sort_by_key(|reaction| (reaction.ts_ms, reaction.sender.id));
    }
    add_album_parts(c, messages)
}

/// What the phone does to a whole grid it puts on its album's header, a row of the missing kind: its
/// reactions go with the album's items, and a quote of it says the album's photos and videos, with the
/// first one's picture and place, so a click on it goes to the grid (d9 retest).
fn add_album_parts(c: &mut SqliteConnection, messages: &mut [Message]) -> Result<(), StoreError> {
    let items: Vec<i64> = messages.iter().filter(|message| matches!(message.row.kind, 2 | 3)).map(|message| message.row.id).collect();
    if !items.is_empty() {
        let ids = serde_json::Value::from_iter(items).to_string();
        let found = rows::<(BigInt, (Text, BigInt, PersonColumns)), (i64, Reaction)>(
            c,
            &format!(
                "SELECT a.msg_id, r.emoji, r.ts_ms, {} FROM json_each(?) AS ids
                 JOIN message AS a ON a.msg_id = ids.value AND json_valid(a.details) AND json_extract(a.details, '$.album') IS NOT NULL
                 JOIN message AS h ON h.chat_id = a.chat_id AND h.sender_key = a.sender_key AND h.wa_id = json_extract(a.details, '$.album')
                     AND h.kind = {MISSING}
                 JOIN reaction AS r ON r.msg_id = h.msg_id
                 LEFT JOIN person AS s ON s.person_id = r.sender_key
                 WHERE r.emoji <> ''",
                person("r.sender_key", "s"),
            ),
            &[(&ids).into()],
        )?;
        let mut by_item: HashMap<i64, Vec<Reaction>> = HashMap::new();
        for (id, reaction) in found {
            by_item.entry(id).or_default().push(reaction);
        }
        for message in messages.iter_mut() {
            if let Some(mut reactions) = by_item.remove(&message.row.id) {
                reactions.sort_by_key(|reaction| (reaction.ts_ms, reaction.sender.id));
                message.album_reactions = reactions;
            }
        }
    }
    // Only a quote of a row of the missing kind, or of none, may be an album's header.
    let quoting: Vec<i64> = messages
        .iter()
        .filter(|message| message.quote.as_ref().is_some_and(|quote| quote.kind.unwrap_or(MISSING) == MISSING))
        .map(|message| message.row.id)
        .collect();
    if quoting.is_empty() {
        return Ok(());
    }
    let ids = serde_json::Value::from_iter(quoting).to_string();
    let found = rows::<(BigInt, BigInt, BigInt, BigInt, BigInt, Bool), (i64, i64, i64, i64, i64, bool)>(
        c,
        "SELECT m.msg_id, sum(a.kind = 2), sum(a.kind = 3), f.msg_id, f.ts_ms, EXISTS (SELECT 1 FROM thumbnail AS t WHERE t.msg_id = f.msg_id)
         FROM json_each(?) AS ids JOIN message AS m ON m.msg_id = ids.value
         JOIN message AS a ON a.chat_id = m.chat_id AND a.sender_key = m.quoted_sender_key AND a.kind IN (2, 3)
             AND a.revoked = 0 AND a.deleted_for_me = 0 AND json_valid(a.details) AND json_extract(a.details, '$.album') = m.quoted_wa_id
         JOIN message AS f ON f.msg_id = (
             SELECT b.msg_id FROM message AS b WHERE b.chat_id = m.chat_id AND b.sender_key = m.quoted_sender_key AND b.kind IN (2, 3)
                 AND b.revoked = 0 AND b.deleted_for_me = 0 AND json_valid(b.details) AND json_extract(b.details, '$.album') = m.quoted_wa_id
             ORDER BY b.ts_ms, b.msg_id LIMIT 1)
         GROUP BY m.msg_id",
        &[(&ids).into()],
    )?;
    let mut by_message: HashMap<i64, (i64, i64, i64, i64, bool)> = HashMap::new();
    for (id, photos, videos, first, first_ts, thumbnail) in found {
        by_message.insert(id, (photos, videos, first, first_ts, thumbnail));
    }
    for message in messages.iter_mut() {
        let Some((photos, videos, first, first_ts, thumbnail)) = by_message.remove(&message.row.id) else { continue };
        let Some(quote) = message.quote.as_mut() else { continue };
        quote.kind = Some(if photos == 0 { 3 } else { 2 });
        quote.msg_id = Some(first);
        quote.ts_ms = Some(first_ts);
        quote.has_thumbnail = Some(thumbnail);
        quote.duration_ms = None;
        message.quoted_album = Some(QuotedAlbum { photos, videos });
    }
    Ok(())
}
