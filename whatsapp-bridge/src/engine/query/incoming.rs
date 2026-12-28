//! Which of the messages and reactions that came live a notification is for (D5a, UX-NOTIF-07,
//! UX-NOTIF-19).

use crate::engine::batch::Arrived;
use crate::engine::store::StoreError;
use crate::engine::store::sql::{Value, rows};
use diesel::sql_types::{BigInt, Bool, Text};
use diesel::sqlite::SqliteConnection;

/// What a notification is for: its chat, the message and its time, and whether the user locked the
/// chat, whose notification then says nothing of who wrote or what (as the phone does). For a
/// reaction to the user's own message, `reactor` is who reacted, `emoji` what with, and `at_ms` when;
/// for a message `reactor` is 0 and `at_ms` its own time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Incoming {
    pub(crate) chat: i64,
    pub(crate) msg: i64,
    pub(crate) ts_ms: i64,
    pub(crate) locked: bool,
    pub(crate) reactor: i64,
    pub(crate) emoji: Option<String>,
    pub(crate) at_ms: i64,
}

/// Of what `arrived`, what is still worth a notification at `now_ms`, in a chat that isn't muted,
/// messages first, each part oldest first:
/// - a message from someone else, still there and unread, something to read, not a notice or a
///   placeholder. The user who read the chat on the phone meanwhile hears nothing;
/// - a reaction from someone else to the user's own message, still there and not taken back.
pub(crate) fn notifiable(c: &mut SqliteConnection, arrived: &[Arrived], now_ms: i64) -> Result<Vec<Incoming>, StoreError> {
    let mut messages = Vec::new();
    let mut reactions = Vec::new();
    for one in arrived {
        match *one {
            Arrived::Message(id) => messages.push(id),
            Arrived::Reaction { msg, sender } => reactions.push([msg, sender]),
        }
    }
    let mut found = Vec::new();
    if !messages.is_empty() {
        let list = serde_json::to_string(&messages).unwrap_or_else(|_| "[]".into());
        // Not a message yet (0), a notice (16), a placeholder (18): content.rs.
        let text = "SELECT m.chat_id, m.msg_id, m.ts_ms, c.locked <> 0 FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id
             WHERE m.msg_id IN (SELECT value FROM json_each(?)) AND m.sender_key <> 0 AND m.revoked = 0
               AND m.deleted_for_me = 0 AND m.kind NOT IN (0, 16, 18) AND c.unread > 0
               AND c.muted_until_ms <> -1 AND c.muted_until_ms <= ?
             ORDER BY m.msg_id";
        let rows = rows::<(BigInt, BigInt, BigInt, Bool), (i64, i64, i64, bool)>(c, text, &[Value::Text(Some(&list)), Value::Number(Some(now_ms))])?;
        found.extend(rows.into_iter().map(|(chat, msg, ts_ms, locked)| Incoming { chat, msg, ts_ms, locked, reactor: 0, emoji: None, at_ms: ts_ms }));
    }
    if !reactions.is_empty() {
        let list = serde_json::to_string(&reactions).unwrap_or_else(|_| "[]".into());
        let text = "SELECT m.chat_id, m.msg_id, m.ts_ms, c.locked <> 0, r.sender_key, r.emoji, r.ts_ms
             FROM reaction AS r JOIN message AS m ON m.msg_id = r.msg_id JOIN chat AS c ON c.chat_id = m.chat_id
             WHERE (r.msg_id, r.sender_key) IN (SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]') FROM json_each(?))
               AND m.sender_key = 0 AND r.sender_key <> 0 AND r.emoji <> '' AND m.revoked = 0 AND m.deleted_for_me = 0
               AND c.muted_until_ms <> -1 AND c.muted_until_ms <= ?
             ORDER BY r.ts_ms, m.msg_id";
        type Row = (BigInt, BigInt, BigInt, Bool, BigInt, Text, BigInt);
        let rows = rows::<Row, (i64, i64, i64, bool, i64, String, i64)>(c, text, &[Value::Text(Some(&list)), Value::Number(Some(now_ms))])?;
        found.extend(rows.into_iter().map(|(chat, msg, ts_ms, locked, reactor, emoji, at_ms)| Incoming {
            chat,
            msg,
            ts_ms,
            locked,
            reactor,
            emoji: Some(emoji),
            at_ms,
        }));
    }
    Ok(found)
}
