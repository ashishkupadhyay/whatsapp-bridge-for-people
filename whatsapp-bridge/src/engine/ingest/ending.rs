//! Disappearing messages go at their time, as on the phone (plan-09, the disappearing-messages
//! proposal). Nothing comes from the phone when a timer ends: every linked device removes them itself.
//!
//! A message ends at `expires_ms`, its sent time plus the timer it came with (or, from the history,
//! its timer's start plus its length). One that was kept ("Keep in chat") stays until the keep is
//! undone. One that came before this core read keeps (`kept` 2, schema 16) stays until a keep or an
//! undo for it comes. The user's own Unkeep from this PC (E2) removes nothing until WhatsApp has it, so
//! that a refused one leaves the message there, kept. An ended message is deleted for this PC in the same transaction that finds it: its row
//! stays without content, so that a late copy can't bring it back, and its files are deleted from the
//! media folder once the core knows the folder (`left_files`). The PC's clock decides, as the phone's.

use super::Ingest;
use super::messages::clear_if_deleted;
use crate::engine::batch::Batch;
use crate::engine::store::StoreError;
use crate::engine::store::sql::{row, rows, sql};
use diesel::sql_types::{BigInt, Nullable, Text};
use diesel::sqlite::SqliteConnection;
use std::time::Duration;
use tokio::sync::watch;

/// The messages that may go: not kept, not gone, and without an Unkeep of the user's waiting (E2).
fn may_end() -> String {
    format!(
        "expires_ms > 0 AND kept = 0 AND deleted_for_me = 0
         AND NOT EXISTS (SELECT 1 FROM outbox AS o WHERE o.msg_id = message.msg_id AND o.kind = {})",
        crate::engine::changes::Kind::Unkeep as i64
    )
}

/// The longest the pass sleeps: a clock changed meanwhile, or a time the pass didn't hear of.
pub(crate) const LONGEST_SLEEP: Duration = Duration::from_secs(60 * 60);
/// Messages one pass removes per round, so that a store full of ended ones doesn't hold the writer.
const PER_ROUND: i64 = 500;

/// Deletes the messages that have ended by the batch's time, unless kept. Returns how many went.
pub(crate) fn remove_ended(b: &mut Batch) -> Result<usize, StoreError> {
    let mut removed = 0;
    loop {
        let ended = rows::<(BigInt, BigInt, BigInt, Text), (i64, i64, i64, String)>(
            b.c,
            &format!("SELECT msg_id, chat_id, sender_key, wa_id FROM message WHERE {} AND expires_ms <= ? LIMIT ?", may_end()),
            &[b.now_ms.into(), PER_ROUND.into()],
        )?;
        for (id, chat, sender, wa_id) in &ended {
            sql!(b.c, "UPDATE message SET deleted_for_me = 1, expires_ms = 0, rev = ? WHERE msg_id = ?", b.rev, *id)?;
            clear_if_deleted(b, *id)?;
            // The user's own message that wasn't sent by its end isn't sent at all.
            if *sender == 0 && sql!(b.c, "DELETE FROM outbox WHERE chat_id = ? AND wa_id = ?", *chat, wa_id)? > 0 {
                b.count("ended_unsent");
            }
            b.touch(*chat);
            b.count("disappeared");
        }
        removed += ended.len();
        if (ended.len() as i64) < PER_ROUND {
            return Ok(removed);
        }
    }
}

/// When the next message ends, if one has a time and isn't kept. One whose Unkeep waits isn't counted:
/// the pass would find it ended and remove nothing, again and again.
pub(crate) fn next_end(c: &mut SqliteConnection) -> Result<Option<i64>, StoreError> {
    row!(c, Nullable<BigInt>, &format!("SELECT min(expires_ms) FROM message WHERE {}", may_end()))
        .map(Option::flatten)
}

/// Someone kept message `id` (`kept`) or undid that, at `ts_ms`. An older change that comes later
/// changes nothing. An undone keep whose time has passed makes the message go in this batch.
pub(crate) fn keep(b: &mut Batch, chat: i64, id: i64, kept: bool, ts_ms: i64) -> Result<(), StoreError> {
    let changed = sql!(
        b.c,
        "UPDATE message SET kept = ?, kept_ts_ms = ?, rev = ? WHERE msg_id = ? AND kept_ts_ms < ? AND deleted_for_me = 0",
        kept,
        ts_ms.max(1),
        b.rev,
        id,
        ts_ms.max(1),
    )?;
    if changed > 0 {
        b.count(if kept { "kept" } else { "keep_undone" });
        b.touch(chat);
    }
    Ok(())
}

/// The names of files in the media folder whose message went, for the caller to delete.
pub(crate) fn left_files(c: &mut SqliteConnection) -> Result<Vec<String>, StoreError> {
    Ok(rows::<(Text,), (String,)>(c, "SELECT name FROM left_file", &[])?.into_iter().map(|(name,)| name).collect())
}

/// These files are deleted: their names are forgotten.
pub(crate) fn forget_left_files(b: &mut Batch, names: &[String]) -> Result<(), StoreError> {
    for name in names {
        if sql!(b.c, "DELETE FROM left_file WHERE name = ?", name)? > 0 {
            b.count("left_files_deleted");
        }
    }
    Ok(())
}

/// Removes ended messages until `stop`: at each end time, at the latest after `LONGEST_SLEEP`. A
/// change of the store (a message with a time came, a keep was undone) only reads the next end
/// again. `removed` hears of each pass that removed some, for their files.
pub(crate) async fn keep_removing(ingest: &Ingest, removed: impl Fn(), stop: watch::Receiver<bool>) {
    let mut committed = ingest.committed();
    loop {
        if *stop.borrow() {
            return;
        }
        committed.borrow_and_update();
        let next = ingest.store().read(next_end).await.ok().flatten();
        let wait = match next {
            Some(at) if at <= super::now_ms() => match ingest.write(remove_ended).await {
                Ok(count) => {
                    if count > 0 {
                        removed();
                    }
                    continue;
                }
                // Perhaps the disk is full: again a little later.
                Err(_) => super::RETRY,
            },
            Some(at) => Duration::from_millis(u64::try_from(at - super::now_ms()).unwrap_or(0)).min(LONGEST_SLEEP),
            None => LONGEST_SLEEP,
        };
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            changed = committed.changed() => if changed.is_err() { return },
            () = super::stopped(stop.clone()) => return,
        }
    }
}
