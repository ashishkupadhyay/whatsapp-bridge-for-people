//! "Add to group" on a contact card shared in a group (plan-09 D6, C3c retest): what the store says
//! about the group and the contact, and what WhatsApp's answer means. `session::members` asks
//! WhatsApp. The add isn't kept in the outbox: like the phone, it needs the connection, and its answer
//! (a privacy setting, a member already) is what the user needs to see at once (the D6 report).

use super::store::StoreError;
use super::store::sql::row;
use diesel::sql_types::{BigInt, Bool, Text};
use diesel::sqlite::SqliteConnection;

/// A group the user can add people to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Group {
    pub(crate) jid: String,
    /// The user is one of its admins.
    pub(crate) admin: bool,
}

/// What became of an add, as the app words it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Added {
    Done,
    /// They are in the group already.
    Already,
    /// Their privacy settings don't let the user add them; the phone offers an invite instead.
    Privacy,
    /// They left the group lately, and WhatsApp doesn't let them be added back yet.
    Left,
    /// The group is full.
    Full,
    /// No connection: nothing was asked.
    Offline,
    /// The user isn't an admin (any more), or the chat isn't a group they are in.
    NotAdmin,
    /// Anything else WhatsApp answered, or no answer.
    Failed,
}

impl Added {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Added::Done => "done",
            Added::Already => "already",
            Added::Privacy => "privacy",
            Added::Left => "left",
            Added::Full => "full",
            Added::Offline => "offline",
            Added::NotAdmin => "notAdmin",
            Added::Failed => "failed",
        }
    }

    /// WhatsApp's answer for one person: no error is done. The codes are those WhatsApp Web words
    /// (403 privacy, 408 left lately, 409 a member, 500 full); not every one is checked on the phone.
    pub(crate) fn of(error: Option<&str>) -> Added {
        match error {
            None => Added::Done,
            Some("409") => Added::Already,
            Some("403") => Added::Privacy,
            Some("408") => Added::Left,
            Some("500") => Added::Full,
            Some(_) => Added::Failed,
        }
    }
}

/// Chat `chat` as a group the user is still in; `None` for any other chat.
pub(crate) fn group(c: &mut SqliteConnection, chat: i64) -> Result<Option<Group>, StoreError> {
    let found: Option<(String, bool)> = row!(
        c,
        (Text, Bool),
        "SELECT c.jid, EXISTS (SELECT 1 FROM member WHERE chat_id = c.chat_id AND person_id = 0 AND role > 0)
         FROM chat AS c WHERE c.chat_id = ? AND c.kind = 1 AND c.not_member = 0 AND c.deleted_ms = 0 AND c.jid IS NOT NULL",
        chat,
    )?;
    Ok(found.map(|(jid, admin)| Group { jid, admin }))
}

/// Whether the person known by `jid`, under any of their IDs, is a member of chat `chat` now.
pub(crate) fn is_member(c: &mut SqliteConnection, chat: i64, jid: &str) -> Result<bool, StoreError> {
    let found: Option<i64> = row!(
        c,
        BigInt,
        "SELECT 1 FROM member AS m JOIN person_jid AS j ON j.person_id = m.person_id WHERE m.chat_id = ? AND j.jid = ?",
        chat,
        jid,
    )?;
    Ok(found.is_some())
}

/// A phone number's JID as a contact card gives it: digits, then WhatsApp's server.
pub(crate) fn is_number_jid(jid: &str) -> bool {
    jid.strip_suffix("@s.whatsapp.net").is_some_and(|number| (5..=20).contains(&number.len()) && number.bytes().all(|b| b.is_ascii_digit()))
}
