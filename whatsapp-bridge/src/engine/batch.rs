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
    changed: BTreeSet<i64>,
    counts: BTreeMap<&'static str, i64>,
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
        Ok(Self { c, now_ms, rev, next_msg_id, changed: BTreeSet::new(), counts: BTreeMap::new() })
    }

    /// The next message row's ID. IDs only go up, so they also order messages of the same second.
    pub(crate) fn new_msg_id(&mut self) -> i64 {
        let id = self.next_msg_id;
        self.next_msg_id += 1;
        id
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

    fn finish(mut self) -> Result<i64, StoreError> {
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
    /// as on the phone (C4 retest: a chat whose newest thing was a call showed an older message).
    fn settle(&mut self, chat: i64) -> Result<(), StoreError> {
        let newest: Option<(i64, i64)> = row!(
            self.c,
            (BigInt, BigInt),
            "SELECT msg_id, ts_ms FROM message WHERE chat_id = ? AND deleted_for_me = 0
                 AND (kind NOT IN (0, 16) OR (kind = 16 AND (lower(json_extract(details, '$.type')) GLOB 'call_*'
                     OR json_extract(details, '$.type') = 'pinned')))
             ORDER BY ts_ms DESC, msg_id DESC LIMIT 1",
            chat,
        )?;
        // Without a message only groups are shown, and chats the user did something to: they must have
        // been in the list on the phone. In a first sync most chats have nothing but the notice that
        // messages are encrypted (UX-CHAT-47).
        sql!(
            self.c,
            "UPDATE chat SET last_msg_id = ?, rev = ?,
                 last_ts_ms = coalesce(?, nullif(last_phone_ts_ms, 0), (
                     SELECT n.ts_ms FROM message AS n WHERE n.chat_id = chat.chat_id AND n.kind = 16
                     ORDER BY n.ts_ms DESC LIMIT 1), 0),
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
            newest.map(|(id, _)| id),
            self.rev,
            newest.map(|(_, ts)| ts),
            newest.map(|(id, _)| id),
            chat,
        )?;
        Ok(())
    }
}