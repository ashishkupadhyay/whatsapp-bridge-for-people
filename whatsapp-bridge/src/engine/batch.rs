//! One transaction of changes to the store. It hands out message IDs and the revision, counts what
//! happened, and before it commits brings each changed chat's own row in step with its messages.

use super::store::sql::{row, sql};
use super::store::{Store, StoreError};
use diesel::sql_types::BigInt;
use diesel::sqlite::SqliteConnection;
use std::collections::{BTreeMap, BTreeSet};

const DAY_MS: i64 = 24 * 60 * 60 * 1000;

pub(crate) struct Batch<'c> {
    pub(crate) c: &'c mut SqliteConnection,
    pub(crate) now_ms: i64,
    /// Every row this batch changes carries it.
    pub(crate) rev: i64,
    next_msg_id: i64,
    /// SQLite's count of changed rows on this connection when the batch began.
    changes_before: i64,
    changed: BTreeSet<i64>,
    counts: BTreeMap<&'static str, i64>,
    /// What came live from others and may be notified (D5a).
    arrived: Vec<Arrived>,
}

/// Something that came live from someone else and was new in the store, which a notification may be
/// for (D5a): a message, or a reaction to one of the user's own messages (`UX-NOTIF-19`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Arrived {
    Message(i64),
    Reaction { msg: i64, sender: i64 },
}

/// Runs `work` as one batch. `Ok` has its result and the store's newest revision, both committed.
pub(crate) async fn write<T: Send + 'static>(
    store: &Store,
    now_ms: i64,
    work: impl FnOnce(&mut Batch) -> Result<T, StoreError> + Send + 'static,
) -> Result<(T, i64), StoreError> {
    store
        .write(move |c| {
            let mut batch = Batch::start(c, now_ms)?;
            let result = work(&mut batch)?;
            Ok((result, batch.finish()?))
        })
        .await
}

impl<'c> Batch<'c> {
    fn start(c: &'c mut SqliteConnection, now_ms: i64) -> Result<Self, StoreError> {
        let mut number = |name: &str| {
            Ok::<_, StoreError>(row!(c, BigInt, "SELECT value FROM meta WHERE key = ?", name)?.unwrap_or(1))
        };
        let (next_msg_id, rev) = (number("next_msg_id")?, number("next_rev")?);
        let changes_before = row!(c, BigInt, "SELECT total_changes()")?.unwrap_or(0);
        Ok(Self { c, now_ms, rev, next_msg_id, changes_before, changed: BTreeSet::new(), counts: BTreeMap::new(), arrived: Vec::new() })
    }

    /// The next message row's ID. IDs only go up, so they also order messages of the same second.
    pub(crate) fn new_msg_id(&mut self) -> i64 {
        let id = self.next_msg_id;
        self.next_msg_id += 1;
        id
    }

    /// A message or reaction came live from someone else and is new in the store (D5a).
    pub(crate) fn arrived(&mut self, what: Arrived) {
        self.arrived.push(what);
    }

    /// What `arrived` named, for the caller to hand on once the batch is committed.
    pub(crate) fn take_arrived(&mut self) -> Vec<Arrived> {
        std::mem::take(&mut self.arrived)
    }

    pub(crate) fn touch(&mut self, chat: i64) {
        self.changed.insert(chat);
    }

    /// The chat is gone (merged into another one).
    pub(crate) fn forget(&mut self, chat: i64) {
        self.changed.remove(&chat);
    }

    /// Adds to a delivery counter. The name says what happened, never to whom (REL-OBS-01).
    pub(crate) fn count(&mut self, name: &'static str) {
        *self.counts.entry(name).or_default() += 1;
    }

    /// Commits the batch's revision, or none when it changed nothing: a new revision wakes everything
    /// that waits for one (the loops, the app's reads), and a loop that writes nothing would wake
    /// itself for ever (D1 build: the sending loop, every 64 ms). Then the newest revision stays.
    fn finish(mut self) -> Result<i64, StoreError> {
        let nothing = self.changed.is_empty() && self.counts.is_empty();
        if nothing && row!(self.c, BigInt, "SELECT total_changes()")?.unwrap_or(0) == self.changes_before {
            return Ok(self.rev - 1);
        }
        for chat in std::mem::take(&mut self.changed) {
            self.settle(chat)?;
        }
        for (name, value) in &self.counts {
            sql!(
                self.c,
                "INSERT INTO counter (day, name, value) VALUES (?, ?, ?)
                 ON CONFLICT (day, name) DO UPDATE SET value = value + excluded.value",
                self.now_ms / DAY_MS,
                *name,
                *value,
            )?;
        }
        sql!(self.c, "UPDATE meta SET value = ? WHERE key = 'next_msg_id' AND value <> ?", self.next_msg_id, self.next_msg_id)?;
        sql!(self.c, "UPDATE meta SET value = ? WHERE key = 'next_rev'", self.rev + 1)?;
        Ok(self.rev)
    }

    /// The preview is the newest message there is to show, whatever happened to the ones before
    /// it. Notices (kind 16) and rows that wait for their message (kind 0) don't count, but calls do,
    /// as on the phone (C4 retest: a chat whose newest thing was a call showed an older message), and so
    /// does a change of the disappearing-messages timer (D2b, from Ashish's phone: Android's line was
    /// "You turned off disappearing messages." over the photo before it; `TIMER_NOTICES`).
    /// Without such a message the newest notice that the phone shows as a line is the line, with its
    /// own date, while the row keeps its place by the phone's time for the chat (C5 retest, from the
    /// phone's list: a username notice gave the line and the date but didn't move its chat up; a group
    /// with only the encryption notice had no line and no date). Whether the chat is shown still goes by
    /// messages only (UX-CHAT-47). A newer such notice is the line over a message too, with its own date,
    /// and the row still keeps its place by the message (d15, from Ashish's phone: added, removed, left,
    /// joined, a new number, a username, all lines over older messages without moving their chats).
    fn settle(&mut self, chat: i64) -> Result<(), StoreError> {
        let newest: Option<(i64, i64)> = row!(
            self.c,
            (BigInt, BigInt),
            &format!(
                "SELECT msg_id, ts_ms FROM message WHERE chat_id = ? AND deleted_for_me = 0
                     AND (kind NOT IN (0, 16) OR (kind = 16 AND (lower(json_extract(details, '$.type')) GLOB 'call_*'
                         OR json_extract(details, '$.type') IN ('pinned', {TIMER_NOTICES}))))
                 ORDER BY ts_ms DESC, msg_id DESC LIMIT 1"
            ),
            chat,
        )?;
        let notice: Option<(i64, i64)> = row!(
            self.c,
            (BigInt, BigInt),
            &format!(
                "SELECT msg_id, ts_ms FROM message WHERE chat_id = ? AND kind = 16 AND deleted_for_me = 0
                     AND json_extract(details, '$.type') IN ({LINE_NOTICES})
                 ORDER BY ts_ms DESC, msg_id DESC LIMIT 1"
            ),
            chat,
        )?;
        let line = match (newest, notice) {
            (Some(newest), Some(notice)) if notice.1 > newest.1 => Some(notice),
            (Some(newest), _) => Some(newest),
            (None, notice) => notice,
        };
        // Without a message only groups are shown, and chats the user did something to: they must have
        // been in the list on the phone. In a first sync most chats have nothing but the notice that
        // messages are encrypted (UX-CHAT-47).
        sql!(
            self.c,
            "UPDATE chat SET last_msg_id = ?, rev = ?,
                 last_ts_ms = max(coalesce(?, nullif(last_phone_ts_ms, 0), (
                     SELECT n.ts_ms FROM message AS n WHERE n.chat_id = chat.chat_id AND n.kind = 16
                     ORDER BY n.ts_ms DESC LIMIT 1), 0),
                     -- A draft the list shows dates the row, as on the phone (D2; its place by it is a guess).
                     coalesce((SELECT d.listed_ms FROM draft AS d WHERE d.chat_id = chat.chat_id AND d.listed_text IS NOT NULL), 0)),
                 folder = CASE
                     WHEN ? IS NULL AND (deleted_ms > 0 OR (kind = 0 AND cleared_before_ms = 0
                         AND NOT (pinned_ts_ms OR archived OR locked OR marked_unread))) THEN 0
                     WHEN locked THEN 3 WHEN archived THEN 2 ELSE 1 END,
                 unread = unread_older + (
                     SELECT count(*) FROM message AS m
                     WHERE m.chat_id = chat.chat_id AND (m.ts_ms, m.msg_id) > (chat.read_ts_ms, chat.read_msg_id)
                       AND m.sender_key <> 0 AND m.deleted_for_me = 0
                       -- A live pin by someone else counts, as on the phone (C4 retest 3).
                       AND (m.kind NOT IN (0, 16) OR (m.kind = 16 AND json_extract(m.details, '$.type') = 'pinned')))
             WHERE chat_id = ?",
            line.map(|(id, _)| id),
            self.rev,
            newest.map(|(_, ts)| ts),
            newest.map(|(id, _)| id),
            chat,
        )?;
        Ok(())
    }
}

/// The timer's notices, live and from the phone's history: the chat's line also over older messages,
/// as on Android (D2b). `store/schema_v17.sql` has a copy for the chats stored before. Someone's default
/// timer (`DISAPPEARING_MODE`) is a line only without messages: not seen on the phone over a message.
pub(crate) const TIMER_NOTICES: &str = "'ephemeral', 'CHANGE_EPHEMERAL_SETTING'";

/// The notices the phone shows as a chat's line when there is no message: group changes, a new
/// number or username, the timer, a pin. Seen on the phone (C5 retest): a username notice is one, the
/// encryption notice isn't. The others are a guess from what the phone shows in an open chat; notices
/// about business accounts, communities and contact cards aren't lines. `store/schema_v12.sql` has a copy
/// for the chats that hadn't changed since this list came, `schema_v13.sql` for the default timer. The
/// group's settings are lines too (31 Dec, from the tester's phone: "You changed this group's settings
/// to allow only admins to add others to this group." over a photo), for notices from then on.
pub(crate) const LINE_NOTICES: &str = "'GROUP_CREATE', 'GROUP_CHANGE_SUBJECT', 'GROUP_CHANGE_ICON', 'GROUP_CHANGE_DESCRIPTION',
    'GROUP_CHANGE_RESTRICT', 'GROUP_CHANGE_ANNOUNCE', 'GROUP_CHANGE_INVITE_LINK', 'locked', 'unlocked', 'announcement',
    'not_announcement', 'member_add_mode', 'membership_approval_mode', 'invite_link',
    'GROUP_PARTICIPANT_ADD', 'GROUP_PARTICIPANT_REMOVE', 'GROUP_PARTICIPANT_LEAVE', 'GROUP_PARTICIPANT_INVITE',
    'GROUP_PARTICIPANT_LINKED_GROUP_JOIN', 'GROUP_PARTICIPANT_ADD_REQUEST_JOIN', 'GROUP_PARTICIPANT_ACCEPT',
    'GROUP_PARTICIPANT_PROMOTE', 'GROUP_PARTICIPANT_DEMOTE', 'GROUP_PARTICIPANT_CHANGE_NUMBER', 'INDIVIDUAL_CHANGE_NUMBER',
    'CHANGE_EPHEMERAL_SETTING', 'CHANGE_USERNAME', 'PINNED_MESSAGE_IN_CHAT', 'DISAPPEARING_MODE',
    'create', 'subject', 'description', 'icon', 'add', 'remove', 'promote', 'demote', 'left', 'joined', 'joined_link',
    'changed_number', 'ephemeral', 'pinned'";
