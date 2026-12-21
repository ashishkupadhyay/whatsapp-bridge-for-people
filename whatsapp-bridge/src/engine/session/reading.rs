//! Tells WhatsApp what the user read on this PC (plan-09 stage C2): the read receipts waiting in the
//! outbox go out while the connection is up, and leave the outbox only once they went. The library
//! sends "read" to the sender, or only to the user's own devices when read receipts are off on the
//! phone (SEC-PRIV-02). No polling: it looks when something was stored or a retry is due.

use super::status::{Phase, Status};
use crate::engine::ingest::{Ingest, now_ms, stopped};
use crate::engine::outbox::{self, Reads};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::sleep;
use whatsapp_rust::{Client, Jid, async_trait};

/// The longest wait without a look, in case the clock jumped.
const LONGEST: Duration = Duration::from_secs(15 * 60);
/// Things are stored in bursts; one look after them is enough. Short: the phone should clear the
/// chat's count soon after it was read here.
const AFTER_WRITES: Duration = Duration::from_millis(300);

/// Who sends them. The tests have their own.
#[async_trait]
pub(super) trait Sender: Send + Sync {
    async fn mark_read(&self, chat: &Jid, sender: Option<&Jid>, ids: &[&str]) -> Result<(), NotSent>;
}

pub(super) struct NotSent;

#[async_trait]
impl Sender for Client {
    async fn mark_read(&self, chat: &Jid, sender: Option<&Jid>, ids: &[&str]) -> Result<(), NotSent> {
        Client::mark_as_read(self, chat, sender, ids).await.map_err(|_| NotSent)
    }
}

/// Runs until `stop`.
pub(super) async fn keep_sending(
    ingest: &Ingest,
    sender: &impl Sender,
    mut status: watch::Receiver<Status>,
    stop: watch::Receiver<bool>,
) {
    let mut committed = ingest.committed();
    loop {
        tokio::select! {
            connected = status.wait_for(|status| status.phase == Phase::Connected) => {
                if connected.is_err() {
                    return;
                }
            }
            () = stopped(stop.clone()) => return,
        }
        committed.borrow_and_update();
        let due = ingest.store().read(|c| outbox::due_reads(c, now_ms())).await.unwrap_or_default();
        for reads in due {
            let went = send(sender, &reads).await;
            let id = reads.outbox_id;
            let noted = ingest.write(move |b| if went { outbox::sent(b, id) } else { outbox::later(b, id) }).await;
            if !went || noted.is_err() {
                break;
            }
        }
        let next = ingest.store().read(outbox::next_due).await.ok().flatten();
        let wait = next.map_or(LONGEST, |at| Duration::from_millis(u64::try_from(at - now_ms()).unwrap_or(0)).min(LONGEST));
        tokio::select! {
            changed = committed.changed() => {
                if changed.is_err() {
                    return;
                }
                sleep(AFTER_WRITES).await;
            }
            () = sleep(wait), if next.is_some() => {}
            () = stopped(stop.clone()) => return,
        }
    }
}

/// All of a chat's receipts, or `false`. Sending some twice does no harm.
async fn send(sender: &impl Sender, reads: &Reads) -> bool {
    let Ok(chat) = reads.chat.parse::<Jid>() else { return true };
    for (who, ids) in &reads.messages {
        let who = match who.as_deref().map(str::parse::<Jid>) {
            Some(Ok(who)) => Some(who),
            // Without a sender's ID a group's receipt can't be addressed.
            Some(Err(_)) => continue,
            None if reads.group => continue,
            None => None,
        };
        let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
        if sender.mark_read(&chat, who.as_ref(), &ids).await.is_err() {
            return false;
        }
    }
    true
}
