//! What the app reads from the store. Every function runs inside `Store::read`, so all it returns is
//! from one moment, and returns only what a view needs (ARCH-DATA-08). Pages go by the last row the
//! app has, never by a row number (ARCH-DATA-09).
//!
//! How the app stays up to date: it keeps the revision of its last read. When the store has a newer
//! one it asks `chats::changes` what is different since then, replaces those rows, and reads its open
//! chat again if that is one of them (REL-INGEST-06).

pub(crate) mod chats;
pub(crate) mod frequent;
pub(crate) mod incoming;
pub(crate) mod info;
pub(crate) mod mentions;
pub(crate) mod messages;
pub(crate) mod sending;
#[cfg(test)]
mod tests;

use diesel::Queryable;
use diesel::sql_types::{BigInt, Bool, Nullable, Text};

/// Rows the app asks for at once, at most.
const MAX_ROWS: i64 = 500;

/// The `meta` key that says whether the user's read receipts are off on the phone (1) or on (0);
/// missing until People first learns it (`session::privacy`).
pub(crate) const READ_RECEIPTS_OFF: &str = "read_receipts_off";

/// The ack the app shows for message `m` (C4 retest, ticks): as stored, except that while the user's
/// read receipts are off the user's own messages in a chat of two show at most delivered, as on the
/// phone, also those read while they were on. The stored ack stays, so turning them on again shows
/// them read. Groups always show read (WhatsApp always sends read receipts there), and so does the
/// chat with oneself. Only a message this PC is sending shows the clock: one of the user's that came
/// without its state (C5 retest: in a disappearing chat, the clock where the phone has ticks) shows sent.
/// In the chat with oneself a message is read once the server has it, whatever the read receipts
/// setting (D1 test: one grey tick where the phone has two blue ones), the older ones too: no
/// receipt ever comes there, so the stored ack stays at sent.
pub(crate) fn shown_ack(m: &str) -> String {
    format!(
        "CASE WHEN {m}.sender_key = 0 AND ({m}.ack > 0 OR {m}.ts_source <> 1) AND {m}.ack < 3
                   AND (SELECT person_id FROM chat WHERE chat_id = {m}.chat_id) = 0 THEN 3
              WHEN {m}.sender_key = 0 AND {m}.ack = 0 AND {m}.ts_source <> 1 THEN 1
              WHEN {m}.sender_key = 0 AND {m}.ack > 2
                   AND (SELECT value FROM meta WHERE key = '{READ_RECEIPTS_OFF}') = 1
                   AND (SELECT person_id FROM chat WHERE chat_id = {m}.chat_id) > 0
              THEN 2 ELSE {m}.ack END"
    )
}

#[derive(Clone, PartialEq, Eq, Queryable)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Person {
    /// 0 is the user.
    pub(crate) id: i64,
    /// The phone number's ID, or the LID while the number isn't known.
    pub(crate) jid: Option<String>,
    pub(crate) name: Option<String>,
    /// The name is from the phone's contacts. Another one was chosen by the person (ADR-006).
    pub(crate) saved: bool,
    /// The first name from the phone's contacts, for group previews.
    pub(crate) first_name: Option<String>,
    /// The partly hidden number WhatsApp's server shows for them, only without a name (C3b retest 3).
    pub(crate) hidden_number: Option<String>,
    /// A business whose name WhatsApp checked (the blue badge, UX-CHAT-61): without a saved name, `name`
    /// is that checked name.
    pub(crate) verified: bool,
}
pub(crate) type PersonColumns = (BigInt, Nullable<Text>, Nullable<Text>, Bool, Nullable<Text>, Nullable<Text>, Bool);

/// The columns of a `Person`: `id` is where the ID comes from, `p` the joined `person` row. The user's
/// own name is the profile name they chose, as the phone shows it ("Name (You)"), before any name
/// their own number has in their contacts (C3b retest 1).
pub(crate) fn person(id: &str, p: &str) -> String {
    format!(
        "{id}, coalesce({p}.pn, {p}.lid),
         CASE WHEN {p}.person_id = 0 THEN coalesce({p}.push_name, {p}.saved_name, {p}.verified_name)
              ELSE coalesce({p}.saved_name, {p}.verified_name, {p}.push_name) END,
         {p}.saved_name IS NOT NULL, CASE WHEN {p}.saved_name IS NOT NULL THEN {p}.first_name END,
         CASE WHEN coalesce({p}.saved_name, {p}.verified_name, {p}.push_name) IS NULL THEN {p}.hidden_number END,
         coalesce({p}.verified_level = 2 AND {p}.verified_name IS NOT NULL AND {p}.person_id <> 0, 0)"
    )
}
