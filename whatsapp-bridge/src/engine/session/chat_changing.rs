//! Takes the user's changes to chats from the outbox to the phone's settings (plan-09 phase E1), in the
//! loop texts and message changes use (`retrying.rs`): while the connection is up, when something was
//! stored, when a wait ends, and on every connect (REL-SEND-04). `chat_changes.rs` says what is due and
//! what became of a try. Only the user's own devices get these: they tell nobody else anything.

use super::retrying::{self, Attempt, Queue, connected};
use super::status::Status;
use crate::engine::chat_changes::{self, ALWAYS, Due};
use crate::engine::ingest::Ingest;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::timeout;
use whatsapp_rust::waproto::whatsapp as wa;
use whatsapp_rust::{Client, Jid, async_trait, buffa, schemas};

const WRITE_TIMEOUT: Duration = Duration::from_secs(60);

pub(super) struct NotWritten;

/// Who writes them. The tests have their own.
#[async_trait]
pub(super) trait ChatChanger: Send + Sync {
    /// Mutes `chat` until `until_ms` (`ALWAYS`: for good) or unmutes it (0), as a change the user made
    /// at `at_ms`.
    async fn write_mute(&self, chat: &Jid, until_ms: i64, at_ms: i64) -> Result<(), NotWritten>;
}

#[async_trait]
impl ChatChanger for Client {
    async fn write_mute(&self, chat: &Jid, until_ms: i64, at_ms: i64) -> Result<(), NotWritten> {
        // As the library's `mute_chat_until` and `unmute_chat` build it, but with the time the user
        // made the change, not the time it goes: newest wins on every device (REL-STATE-02), so a
        // change that waited offline doesn't undo one the phone made meanwhile. The library's own
        // check that the end is ahead is left to `chat_changes::mute`, which made it so.
        let muted = until_ms != 0;
        let value = wa::SyncActionValue {
            mute_action: buffa::MessageField::some(wa::sync_action_value::MuteAction {
                muted: Some(muted),
                mute_end_timestamp: Some(if muted { until_ms } else { 0 }),
                ..Default::default()
            }),
            timestamp: Some(at_ms),
            ..Default::default()
        };
        let chat = chat.to_string();
        match timeout(WRITE_TIMEOUT, self.send_app_state_action(&schemas::MUTE, &[chat.as_str()], &value)).await {
            Ok(Ok(())) => Ok(()),
            _ => Err(NotWritten),
        }
    }
}

/// Runs until `stop` (`retrying.rs`).
pub(super) async fn keep_changing(ingest: &Ingest, changer: &impl ChatChanger, status: watch::Receiver<Status>, stop: watch::Receiver<bool>) {
    let queue = Queue {
        connection_lost: chat_changes::connection_lost,
        any_dead: chat_changes::any_dead,
        drop_dead: chat_changes::drop_dead,
        due: chat_changes::due,
        next_due: chat_changes::next_due,
        log_due: |due: &[Due]| change_log(&format!("{} due", due.len())),
    };
    retrying::keep_going(ingest, queue, changer, status, stop).await;
}

#[async_trait]
impl<C: ChatChanger> Attempt<Due> for C {
    async fn one(&self, ingest: &Ingest, status: &watch::Receiver<Status>, change: &Due, _now: i64) -> bool {
        change_one(ingest, self, status, change).await
    }
}

/// One try of one change: under each of the chat's IDs. `false`: the store can't be written.
async fn change_one(ingest: &Ingest, changer: &impl ChatChanger, status: &watch::Receiver<Status>, change: &Due) -> bool {
    let what = match change.until {
        0 => "an unmute",
        ALWAYS => "a mute for always",
        _ => "a mute until a time",
    };
    // Each ID that can be addressed; it went when all of them took it. Sending one twice does no harm.
    let mut went = 0;
    let mut failed = false;
    for chat in change.chats.iter().filter_map(|chat| chat.parse::<Jid>().ok()) {
        if changer.write_mute(&chat, change.until, change.at).await.is_err() {
            failed = true;
            break;
        }
        went += 1;
    }
    let wrote = !failed && went > 0;
    let up = connected(status);
    match (wrote, up) {
        (true, _) => change_log(&format!("{what} went under {went} IDs (try {})", change.attempts + 1)),
        (false, true) => change_log(&format!("{what} couldn't be written on an up connection (try {})", change.attempts + 1)),
        (false, false) => change_log(&format!("{what} couldn't be written: no connection; it goes when there is one")),
    }
    let done = change.clone();
    let id = change.outbox_id;
    ingest.write(move |b| if wrote { chat_changes::went(b, &done) } else { chat_changes::not_written(b, id, up) }).await.is_ok()
}

/// One line per try, with the change's kind only (SEC-LOG-01).
fn change_log(line: &str) {
    crate::bridge_log(crate::BRIDGE_LOG_INFO, &format!("chat changes: {line}"));
}

