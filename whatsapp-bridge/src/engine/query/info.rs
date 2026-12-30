//! Message info (plan-09 D3, F-MSG-08): who the user's own message went to, and when each of them
//! got it, read it and played it, as the phone's "Message info" shows.

use super::{READ_RECEIPTS_OFF, Person, PersonColumns, person};
use crate::engine::store::StoreError;
use crate::engine::store::sql::{row, rows};
use diesel::sql_types::{BigInt, Bool, Nullable};
use diesel::sqlite::SqliteConnection;

/// Members a group can have, and more than the pane lists.
const MOST: i64 = 1024;

#[cfg_attr(test, derive(Debug, PartialEq))]
pub(crate) struct Info {
    pub(crate) group: bool,
    /// The message's time as its bubble shows it (`messages::shown_time`, UX-CHAT-100): when the user
    /// pressed Send (d13 retest: an HD video showed 21:35 in its bubble and 21:36 here).
    pub(crate) sent_ms: i64,
    pub(crate) people: Vec<Got>,
    /// The HD copy that went with a photo or video from this PC: its width, height and size (d9 retest:
    /// message info showed the standard copy's).
    pub(crate) hd: Option<(i64, i64, i64)>,
}

#[cfg_attr(test, derive(Debug, PartialEq))]
pub(crate) struct Got {
    pub(crate) person: Person,
    pub(crate) delivered_ms: Option<i64>,
    pub(crate) read_ms: Option<i64>,
    pub(crate) played_ms: Option<i64>,
}

/// The info of the user's own message `id`; `None` for someone else's, or one that isn't here.
///
/// Who: in a group, the members it went to (`recipient`), or the members now for a message stored
/// before People kept them; in a chat of two, the other person; and anyone a receipt came from. A
/// read receipt means delivered too, a played one read too. While the user's read receipts are off,
/// a chat of two shows no reading, as `shown_ack` does; groups always show it.
pub(crate) fn info(c: &mut SqliteConnection, id: i64) -> Result<Option<Info>, StoreError> {
    let Some((sent_ms, group, hidden)): Option<(i64, bool, bool)> = row!(
        c,
        (BigInt, Bool, Bool),
        &format!(
            "SELECT {shown}, c.person_id IS NULL,
                    coalesce(c.person_id > 0 AND (SELECT value FROM meta WHERE key = '{READ_RECEIPTS_OFF}') = 1, 0)
             FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id
             WHERE m.msg_id = ? AND m.sender_key = 0 AND m.kind NOT IN (0, 16)",
            shown = super::messages::shown_time("m"),
        ),
        id,
    )?
    else {
        return Ok(None);
    };
    let at = |kind: i64| format!("(SELECT min(r.ts_ms) FROM receipt AS r WHERE r.msg_id = ? AND r.recipient_id = w.person_id AND r.type >= {kind})");
    let rows = rows::<(PersonColumns, Nullable<BigInt>, Nullable<BigInt>, Nullable<BigInt>), (Person, Option<i64>, Option<i64>, Option<i64>)>(
        c,
        &format!(
            "WITH m AS (SELECT msg_id, chat_id FROM message WHERE msg_id = ?),
             w AS (SELECT t.person_id FROM recipient AS t WHERE t.msg_id = (SELECT msg_id FROM m)
                   UNION SELECT g.person_id FROM member AS g JOIN m ON g.chat_id = m.chat_id
                         WHERE g.person_id <> 0 AND NOT EXISTS (SELECT 1 FROM recipient AS t WHERE t.msg_id = m.msg_id)
                   UNION SELECT c.person_id FROM chat AS c JOIN m ON c.chat_id = m.chat_id WHERE c.person_id > 0
                   UNION SELECT r.recipient_id FROM receipt AS r WHERE r.msg_id = (SELECT msg_id FROM m) AND r.recipient_id <> 0)
             SELECT {}, {}, {}, {} FROM w JOIN person AS p ON p.person_id = w.person_id
             ORDER BY coalesce(p.saved_name, p.verified_name, p.push_name, p.pn, p.lid) LIMIT ?",
            person("p.person_id", "p"),
            at(2),
            at(3),
            at(4),
        ),
        &[id.into(), id.into(), id.into(), id.into(), MOST.into()],
    )?;
    let people = rows
        .into_iter()
        .map(|(person, delivered_ms, read_ms, played_ms)| Got {
            person,
            delivered_ms,
            read_ms: read_ms.filter(|_| !hidden),
            played_ms: played_ms.filter(|_| !hidden),
        })
        .collect();
    let hd: Option<(i64, i64, i64)> = row!(
        c,
        (BigInt, BigInt, BigInt),
        "SELECT coalesce(width, 0), coalesce(height, 0), file_len FROM upload WHERE msg_id = ? AND copy = 1",
        id,
    )?;
    Ok(Some(Info { group, sent_ms, people, hd }))
}