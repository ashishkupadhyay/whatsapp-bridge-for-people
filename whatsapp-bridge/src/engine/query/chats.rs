//! The chat list, and what changed since the app last looked.

use super::{MAX_ROWS, Person, PersonColumns, person};
use crate::engine::store::StoreError;
use crate::engine::store::sql::{row, rows};
use diesel::Queryable;
use diesel::sql_types::{BigInt, Bool, Nullable, Text};
use diesel::sqlite::SqliteConnection;

/// Where a chat is shown: `chat.folder`.
#[derive(Clone, Copy)]
pub(crate) enum Folder {
    Chats = 1,
    Archived = 2,
    Locked = 3,
}

#[derive(Clone, PartialEq, Eq, Queryable)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Chat {
    pub(crate) id: i64,
    /// 0 person, 1 group, 2 broadcast list.
    pub(crate) kind: i64,
    /// A `Folder`, or 0: not shown any more.
    pub(crate) folder: i64,
    pub(crate) pinned_ts_ms: i64,
    /// The preview's time; without one, the last time something happened.
    pub(crate) last_ts_ms: i64,
    /// The chat's own ID. `None`: `person` has it.
    pub(crate) jid: Option<String>,
    pub(crate) title: Option<String>,
    pub(crate) avatar_id: Option<String>,
    pub(crate) unread: i64,
    pub(crate) marked_unread: bool,
    /// 0 not muted, -1 for good.
    pub(crate) muted_until_ms: i64,
    pub(crate) ephemeral_expiry_s: i64,
    /// The phone has nothing older than what the store has (REL-SYNC-06).
    pub(crate) history_complete: bool,
    /// Whether the user can write here (plan D1): `sends::Writing`.
    pub(crate) writing: i64,
    /// The time the row shows (D2 test): its newest message's as its bubble shows it
    /// (`messages::shown_time`), a newer notice's that is its line (d15), else `last_ts_ms`. The order
    /// stays `last_ts_ms`.
    pub(crate) shown_ms: i64,
    /// The other person in a chat of two.
    pub(crate) person: Option<Person>,
    pub(crate) preview: Option<Preview>,
    /// The profile photo, once it was asked for (C3b).
    pub(crate) picture: Option<Picture>,
    /// The draft the list shows instead of the newest message (D2): its text and when the user left it.
    pub(crate) draft: Option<(String, i64)>,
}
type ChatColumns = (
    BigInt,
    BigInt,
    BigInt,
    BigInt,
    BigInt,
    Nullable<Text>,
    Nullable<Text>,
    Nullable<Text>,
    BigInt,
    Bool,
    BigInt,
    BigInt,
    Bool,
    BigInt,
    BigInt,
    Nullable<PersonColumns>,
    Nullable<PreviewColumns>,
    Nullable<(Nullable<Text>, BigInt)>,
    Nullable<(Text, BigInt)>,
);

/// A chat's profile photo as far as the list shows it: the file in the avatars folder, if any, and
/// when WhatsApp was last asked.
#[derive(Clone, PartialEq, Eq, Queryable)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Picture {
    pub(crate) local_path: Option<String>,
    pub(crate) asked_ms: i64,
}

/// The newest message, as far as a row of the list shows it. The app puts it into words.
#[derive(Clone, PartialEq, Eq, Queryable)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Preview {
    pub(crate) msg_id: i64,
    /// `ingest::content::Kind`.
    pub(crate) kind: i64,
    /// The beginning of the text or caption.
    pub(crate) text: Option<String>,
    pub(crate) file_name: Option<String>,
    pub(crate) duration_ms: Option<i64>,
    pub(crate) revoked: bool,
    pub(crate) ack: i64,
    pub(crate) send_error: Option<i64>,
    pub(crate) sender: Person,
    /// A reaction newer than the message, which the row shows instead, as the phone does
    /// ("You reacted 👍 to "…"", plan-09 C4 item 4): the user's own, or someone's to the user's
    /// message. JSON: `{"emoji", "byMe", "name", "kind", "text", "album", "mentions"}` (`reaction_sql`).
    pub(crate) reaction: Option<String>,
    /// A notice that is the line (C5 retest, `Batch::settle`): its details and the people among its
    /// values, in their order, as an open chat has them. JSON: `{"details", "named"}`.
    pub(crate) notice: Option<String>,
    /// The names of the people the words mention, by the digits the words have ("@491111"), as the
    /// list shows a name (C5 retest: the list showed the digits). JSON: `{"491111": "Ana"}`.
    pub(crate) mentions: Option<String>,
    /// The photos and videos of the album the newest one belongs to, as WhatsApp Web's list counts them
    /// ("1 photo, 1 video", C5 retest). JSON: `{"photos", "videos"}`.
    pub(crate) album: Option<String>,
}
type PreviewColumns = (
    BigInt,
    BigInt,
    Nullable<Text>,
    Nullable<Text>,
    Nullable<BigInt>,
    Bool,
    BigInt,
    Nullable<BigInt>,
    PersonColumns,
    Nullable<Text>,
    Nullable<Text>,
    Nullable<Text>,
    Nullable<Text>,
);

/// How many photos and videos the album of `m` has (`Preview::album`). Its items come within moments of
/// each other, so only an hour either side is looked at, through `message_page`.
fn album_sql(m: &str) -> String {
    format!(
        "CASE WHEN {m}.kind IN (2, 3) AND json_valid({m}.details) AND json_extract({m}.details, '$.album') IS NOT NULL THEN (
             SELECT json_object('photos', count(*) FILTER (WHERE a.kind = 2), 'videos', count(*) FILTER (WHERE a.kind = 3))
             FROM message AS a
             WHERE a.chat_id = {m}.chat_id AND a.ts_ms BETWEEN {m}.ts_ms - 3600000 AND {m}.ts_ms + 3600000
                   AND a.kind IN (2, 3) AND a.revoked = 0 AND a.deleted_for_me = 0 AND json_valid(a.details)
                   AND json_extract(a.details, '$.album') = json_extract({m}.details, '$.album')) END"
    )
}

/// The names of the people `m` mentions (`Preview::mentions`): the user's own name, or the name the list
/// shows for someone else, as for a reaction.
fn mentions_sql(m: &str) -> String {
    format!(
        "CASE WHEN json_valid({m}.details) AND json_type({m}.details, '$.mentions') = 'array' THEN (
             SELECT json_group_object(substr(v.value, 1, instr(v.value, '@') - 1),
                        CASE WHEN mp.person_id = 0 THEN coalesce(mp.push_name, mp.saved_name, mp.verified_name)
                             ELSE coalesce(mp.first_name, mp.saved_name, mp.verified_name, mp.push_name) END)
             FROM json_each({m}.details, '$.mentions') AS v
             JOIN person_jid AS mj ON mj.jid = v.value
             JOIN person AS mp ON mp.person_id = mj.person_id) END"
    )
}

/// A notice's details and its people (`Preview::notice`), for `m`. Each person as `person()` has
/// them, which `ffi/rows.rs` writes the same way.
fn notice_sql(m: &str) -> String {
    let flag = |test: &str| format!("json(iif({test}, 'true', 'false'))");
    format!(
        "CASE WHEN {m}.kind = 16 AND json_valid({m}.details) THEN json_object('tsMs', {m}.ts_ms, 'details', json({m}.details), 'named', (
             SELECT json_group_array(json(one)) FROM (
                 SELECT CASE WHEN np.person_id IS NULL THEN 'null' ELSE json_object(
                     'id', np.person_id, 'jid', coalesce(np.pn, np.lid),
                     'name', CASE WHEN np.person_id = 0 THEN coalesce(np.push_name, np.saved_name, np.verified_name)
                                   ELSE coalesce(np.saved_name, np.verified_name, np.push_name) END,
                     'saved', {saved}, 'firstName', CASE WHEN np.saved_name IS NOT NULL THEN np.first_name END,
                     'hiddenNumber', CASE WHEN coalesce(np.saved_name, np.verified_name, np.push_name) IS NULL THEN np.hidden_number END,
                     'verified', {verified}) END AS one
                 FROM json_each({m}.details, '$.values') AS v
                 LEFT JOIN person_jid AS nj ON nj.jid = v.value
                 LEFT JOIN person AS np ON np.person_id = nj.person_id))) END",
        saved = flag("np.saved_name IS NOT NULL"),
        verified = flag("coalesce(np.verified_level = 2 AND np.verified_name IS NOT NULL AND np.person_id <> 0, 0)"),
    )
}

/// How many of a chat's newest messages a reaction in its row can be to. Each row of a page looks
/// them up through `message_page` and the reaction's key: a reaction to an older message isn't
/// shown, which keeps a page of the list quick (`pages_come_from_their_index_without_sorting`).
const REACTION_DEPTH: i64 = 50;

/// The newest reaction for the row (`Preview::reaction`). `c` is the chat. A name for someone else is
/// the one the list would show for them: the first name from the contacts, else the saved name's first
/// word, as a group's line names a sender (`UX-CHAT-51`), or their own. The words reacted to name the
/// people they mention, as the line of a message does (d17 test: "@2…" where the phone had "@Name").
///
/// Without a sort: `max()` makes SQLite take the other columns from the newest reaction's row, and
/// the messages come from `message_page` from the 50th newest on.
///
/// A reaction to a whole grid is on its album's header, which has no time of its own (`react`): the
/// header counts by its items' time, and its line says what the grid holds, "6 photos", as the phone
/// has it (d10 test of 2026-12-29: the list kept the last message). JSON `album`: `{"photos", "videos"}`.
fn reaction_sql() -> String {
    let newest = format!(
        "coalesce((SELECT ts_ms FROM message WHERE chat_id = c.chat_id ORDER BY ts_ms DESC LIMIT 1 OFFSET {}), 0)",
        REACTION_DEPTH - 1
    );
    let items = "FROM message AS a WHERE a.chat_id = rm.chat_id AND a.sender_key = rm.sender_key AND a.kind IN (2, 3)
                      AND a.revoked = 0 AND a.deleted_for_me = 0 AND json_valid(a.details)
                      AND json_extract(a.details, '$.album') = rm.wa_id";
    format!(
        "(SELECT iif(max(r.ts_ms) IS NULL, NULL, json_object('emoji', r.emoji,
                 'byMe', json(iif(r.sender_key = 0, 'true', 'false')), 'kind', rm.kind,
                 'text', substr({words}, 1, 100), 'fileName', rf.file_name, 'durationMs', rf.duration_ms,
                 'name', CASE WHEN r.sender_key <> 0 THEN coalesce(rp.first_name,
                              CASE WHEN instr(trim(rp.saved_name), ' ') > 1 THEN substr(trim(rp.saved_name), 1, instr(trim(rp.saved_name), ' ') - 1)
                                   ELSE rp.saved_name END, rp.verified_name, rp.push_name) END,
                 'mentions', json({mentions}),
                 'album', CASE WHEN rm.kind = 0 THEN (SELECT json_object('photos', count(*) FILTER (WHERE a.kind = 2),
                                                                         'videos', count(*) FILTER (WHERE a.kind = 3)) {items}) END))
          FROM message AS rm
          JOIN reaction AS r ON r.msg_id = rm.msg_id
          LEFT JOIN media AS rf ON rf.msg_id = rm.msg_id
          LEFT JOIN person AS rp ON rp.person_id = r.sender_key
          WHERE rm.chat_id = c.chat_id
                AND (rm.ts_ms >= {newest}
                     OR rm.ts_ms = 0 AND rm.kind = 0 AND EXISTS (SELECT 1 {items} AND a.ts_ms >= {newest}))
                AND r.emoji <> '' AND r.ts_ms > c.last_ts_ms AND rm.revoked = 0 AND rm.deleted_for_me = 0
                AND (r.sender_key = 0 OR rm.sender_key = 0))",
        words = words("rm"),
        mentions = mentions_sql("rm"),
    )
}

/// What a message says in the list: its text or caption, or a shared contact's name (C4 retest: the
/// phone has the name where the list said "Contact"), a place's name or else its address (C4 retest
/// 2: the phone names the place; the app says "Location" without either), or a call's type. Kind 10 is
/// a location, 12 a contact, whose details are the cards; kind 16 a notice: a call, a pin, or the
/// newest notice of a chat without messages (`settle`), whose details come with it (`notice_sql`).
fn words(m: &str) -> String {
    format!(
        "coalesce({m}.text, {m}.caption, CASE {m}.kind
             WHEN 10 THEN coalesce(json_extract({m}.details, '$.name'), json_extract({m}.details, '$.address'))
             WHEN 12 THEN json_extract({m}.details, '$[0].name')
             WHEN 16 THEN json_extract({m}.details, '$.type') END)"
    )
}

/// A row's position in its folder, to read on from there.
#[derive(Clone, Copy)]
pub(crate) struct Place {
    pub(crate) pinned_ts_ms: i64,
    pub(crate) last_ts_ms: i64,
    pub(crate) id: i64,
}

impl From<&Chat> for Place {
    fn from(chat: &Chat) -> Self {
        Self { pinned_ts_ms: chat.pinned_ts_ms, last_ts_ms: chat.last_ts_ms, id: chat.id }
    }
}

fn select(rest: &str) -> String {
    format!(
        "SELECT c.chat_id, c.kind, c.folder, c.pinned_ts_ms, c.last_ts_ms, c.jid, c.title,
                coalesce(c.avatar_id, p.avatar_id), c.unread, c.marked_unread, c.muted_until_ms, c.ephemeral_expiry_s,
                c.history_complete, {writing},
                CASE WHEN m.msg_id IS NOT NULL AND m.ts_ms = c.last_ts_ms THEN {shown} WHEN m.kind = 16 AND m.ts_ms > c.last_ts_ms THEN m.ts_ms ELSE c.last_ts_ms END, {},
                m.msg_id, m.kind, substr({}, 1, 300), f.file_name, f.duration_ms, m.revoked,
                {ack}, m.send_error, {}, {}, {}, {}, {},
                v.local_path, v.asked_ms, substr(d.listed_text, 1, 300), d.listed_ms
         FROM chat AS c
         LEFT JOIN person AS p ON p.person_id = c.person_id
         LEFT JOIN message AS m ON m.msg_id = c.last_msg_id
         LEFT JOIN media AS f ON f.msg_id = c.last_msg_id
         LEFT JOIN person AS s ON s.person_id = m.sender_key
         LEFT JOIN picture AS v ON v.kind = iif(c.kind = 0, 0, 1) AND v.owner_id = iif(c.kind = 0, c.person_id, c.chat_id)
         LEFT JOIN draft AS d ON d.chat_id = c.chat_id AND d.listed_text IS NOT NULL
         {rest}",
        person("p.person_id", "p"),
        words("m"),
        person("m.sender_key", "s"),
        reaction_sql(),
        notice_sql("m"),
        mentions_sql("m"),
        album_sql("m"),
        ack = super::shown_ack("m"),
        writing = crate::engine::sends::writing_sql("c"),
        shown = super::messages::shown_time("m"),
    )
}

/// Each part of a row alone, over the chats in a JSON array, to time them on a copy of a store
/// (`session/inspect_e4.rs`).
#[cfg(test)]
pub(crate) fn part_sqls() -> Vec<(&'static str, String)> {
    let parts = [
        ("person", person("p.person_id", "p")),
        ("words", words("m")),
        ("sender", person("m.sender_key", "s")),
        ("reaction", reaction_sql()),
        ("notice", notice_sql("m")),
        ("mentions", mentions_sql("m")),
        ("album", album_sql("m")),
        ("ack", super::shown_ack("m")),
        ("writing", crate::engine::sends::writing_sql("c")),
        ("shown", super::messages::shown_time("m")),
    ];
    parts
        .into_iter()
        .map(|(name, part)| {
            (name, format!(
                "SELECT {part} FROM chat AS c
                 LEFT JOIN person AS p ON p.person_id = c.person_id
                 LEFT JOIN message AS m ON m.msg_id = c.last_msg_id
                 LEFT JOIN media AS f ON f.msg_id = c.last_msg_id
                 LEFT JOIN person AS s ON s.person_id = m.sender_key
                 WHERE c.chat_id IN (SELECT value FROM json_each(?))"
            ))
        })
        .collect()
}

pub(super) fn page_sql() -> String {
    select(
        "WHERE c.folder = ? AND (c.pinned_ts_ms, c.last_ts_ms, c.chat_id) < (?, ?, ?)
         ORDER BY c.pinned_ts_ms DESC, c.last_ts_ms DESC, c.chat_id DESC LIMIT ?",
    )
}

/// The next chats of a folder, pinned ones first, then the newest. From the top without `after`.
pub(crate) fn page(
    c: &mut SqliteConnection,
    folder: Folder,
    after: Option<Place>,
    count: i64,
) -> Result<Vec<Chat>, StoreError> {
    let top = Place { pinned_ts_ms: i64::MAX, last_ts_ms: i64::MAX, id: i64::MAX };
    let Place { pinned_ts_ms, last_ts_ms, id } = after.unwrap_or(top);
    let values = [folder as i64, pinned_ts_ms, last_ts_ms, id, count.clamp(0, MAX_ROWS)].map(Into::into);
    rows::<ChatColumns, _>(c, &page_sql(), &values)
}

/// The chat with this ID, also if it is one that became part of another chat since.
pub(crate) fn by_id(c: &mut SqliteConnection, id: i64) -> Result<Option<Chat>, StoreError> {
    let sql = select("WHERE c.chat_id = coalesce((SELECT into_id FROM merged_chat WHERE chat_id = ?), ?)");
    Ok(rows::<ChatColumns, _>(c, &sql, &[id.into(), id.into()])?.into_iter().next())
}

#[cfg_attr(test, derive(Debug))]
pub(crate) struct Changes {
    /// Ask for what comes after this one the next time.
    pub(crate) rev: i64,
    /// Chats with any change, in their messages too. With folder 0 they leave the list.
    pub(crate) chats: Vec<Chat>,
    /// Chats that became part of another one: (the one that is gone, the other one).
    pub(crate) merged: Vec<(i64, i64)>,
    /// People with another name or picture, and those who became one with somebody and are gone.
    /// Messages in any chat can show them.
    pub(crate) people: Vec<i64>,
}

pub(super) fn changed_sql() -> String {
    select("WHERE c.chat_id IN (SELECT chat_id FROM chat WHERE rev > ?)")
}

pub(super) const CHANGED_PEOPLE_SQL: &str = "SELECT person_id FROM person WHERE rev > ?";

/// Everything that changed after `rev`. Each part is read through its own index: one query with
/// `OR` across the joined tables read every chat (20 to 30 ms once the store was full, C1 retest).
pub(crate) fn changes(c: &mut SqliteConnection, rev: i64) -> Result<Changes, StoreError> {
    let at = rev.into();
    let renamed = rows::<BigInt, i64>(c, CHANGED_PEOPLE_SQL, &[at])?;
    let mut chats = rows::<ChatColumns, Chat>(c, &changed_sql(), &[at])?;
    if !renamed.is_empty() {
        // The person of a chat of two, the sender of a preview, someone a notice that is the line names
        // or someone the line mentions has another name or picture. Rare enough after the first sync to read the chats for it.
        let ids = serde_json::Value::from_iter(renamed.iter().copied()).to_string();
        let sql = select(
            "WHERE c.rev <= ? AND (c.person_id IN (SELECT value FROM json_each(?))
                OR m.sender_key IN (SELECT value FROM json_each(?))
                OR (json_valid(m.details) AND EXISTS (SELECT 1 FROM json_each(m.details, iif(m.kind = 16, '$.values', '$.mentions')) AS v
                    JOIN person_jid AS j ON j.jid = v.value WHERE j.person_id IN (SELECT value FROM json_each(?)))))",
        );
        chats.extend(rows::<ChatColumns, Chat>(c, &sql, &[at, (&ids).into(), (&ids).into(), (&ids).into()])?);
    }
    let mut people = renamed;
    people.extend(rows::<BigInt, i64>(c, "SELECT person_id FROM merged_person WHERE rev > ?", &[at])?);
    Ok(Changes {
        rev: self::rev(c)?,
        chats,
        merged: rows::<(BigInt, BigInt), _>(c, "SELECT chat_id, into_id FROM merged_chat WHERE rev > ?", &[at])?,
        people,
    })
}

/// The newest revision, to read changes from after the first page.
pub(crate) fn rev(c: &mut SqliteConnection) -> Result<i64, StoreError> {
    Ok(row!(c, BigInt, "SELECT value - 1 FROM meta WHERE key = 'next_rev'")?.unwrap_or_default())
}

/// How many chats `folder` has, for the Archived row.
pub(crate) fn count(c: &mut SqliteConnection, folder: Folder) -> Result<i64, StoreError> {
    Ok(row!(c, BigInt, "SELECT count(*) FROM chat WHERE folder = ?", folder as i64)?.unwrap_or_default())
}

/// How many chats in `folder` have unread messages or are marked unread, muted ones too. The
/// Archived row shows this number, as the phone does (UX-CHAT-48).
pub(crate) fn count_unread(c: &mut SqliteConnection, folder: Folder) -> Result<i64, StoreError> {
    let sql = "SELECT count(*) FROM chat WHERE folder = ? AND (unread > 0 OR marked_unread = 1)";
    Ok(row!(c, BigInt, sql, folder as i64)?.unwrap_or_default())
}

/// Pieces of history the phone sent that aren't stored yet. More can come, but while there are
/// some the app knows that older messages are on their way.
pub(crate) fn history_waiting(c: &mut SqliteConnection) -> Result<i64, StoreError> {
    Ok(row!(c, BigInt, "SELECT count(*) FROM history_chunk")?.unwrap_or_default())
}

#[derive(Clone, Copy, PartialEq, Eq, Queryable)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Unread {
    /// For the badge (UX-NOTIF-12).
    pub(crate) chats: i64,
    pub(crate) messages: i64,
}

pub(super) const UNREAD_SQL: &str = "SELECT count(*), coalesce(sum(unread), 0) FROM chat
    WHERE folder = 1 AND (unread > 0 OR marked_unread = 1) AND muted_until_ms <> -1 AND muted_until_ms <= ?";

/// What is unread in the chat list. Muted and archived chats don't count.
pub(crate) fn unread(c: &mut SqliteConnection, now_ms: i64) -> Result<Unread, StoreError> {
    let total = rows::<(BigInt, BigInt), _>(c, UNREAD_SQL, &[now_ms.into()])?.into_iter().next();
    Ok(total.unwrap_or(Unread { chats: 0, messages: 0 }))
}
