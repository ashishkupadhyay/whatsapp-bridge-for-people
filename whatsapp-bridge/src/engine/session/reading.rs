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

    async fn mark_played(&self, chat: &Jid, sender: Option<&Jid>, ids: &[&str]) -> Result<(), NotSent>;
}

pub(super) struct NotSent;

#[async_trait]
impl Sender for Client {
    async fn mark_read(&self, chat: &Jid, sender: Option<&Jid>, ids: &[&str]) -> Result<(), NotSent> {
        Client::mark_as_read(self, chat, sender, ids).await.map_err(|_| NotSent)
    }

    async fn mark_played(&self, chat: &Jid, sender: Option<&Jid>, ids: &[&str]) -> Result<(), NotSent> {
        Client::mark_as_played(self, chat, sender, ids).await.map_err(|_| NotSent)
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
        let mut going = true;
        for reads in due {
            let went = send(sender, &reads).await;
            if went {
                let count: usize = reads.messages.iter().map(|(_, ids)| ids.len()).sum();
                let kind = if reads.group { "group" } else { "chat of two" };
                // A chat read on the PC with no one else's message to tell of sends nothing (C3c retest log).
                if count == 0 {
                    receipt_log(&format!("a {kind} was read here with nothing to tell its senders; no receipt went"));
                } else {
                    receipt_log(&format!("read receipts went for {count} messages in a {kind}"));
                }
            }
            if !note(ingest, reads.outbox_id, went).await {
                going = false;
                break;
            }
        }
        let played = if going { ingest.store().read(|c| outbox::due_played(c, now_ms())).await.unwrap_or_default() } else { Vec::new() };
        for note_played in played {
            let outcome = send_played(sender, &note_played).await;
            let went = outcome != Played::Failed;
            if outcome == Played::Went {
                // The library sends "played", or "played-self" when the user's read receipts are off.
                // The server's ack to a receipt doesn't reach the core; "went" is the socket taking it.
                receipt_log(&format!("a played receipt went, apart from the read ones, in a {}", if note_played.group { "group" } else { "chat of two" }));
            } else if outcome == Played::Failed {
                receipt_log("a played receipt didn't go; it is tried again later");
            }
            if !note(ingest, note_played.outbox_id, went).await {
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

/// One line in the app's log per receipt sent (C3b retest: whether "played" goes as well as "read"),
/// with counts and kinds only (SEC-LOG-01).
fn receipt_log(line: &str) {
    crate::bridge_log(crate::BRIDGE_LOG_INFO, &format!("receipts: {line}"));
}

/// Takes a receipt out of the outbox or keeps it for later. `false`: stop for now.
async fn note(ingest: &Ingest, id: i64, went: bool) -> bool {
    let noted = ingest.write(move |b| if went { outbox::sent(b, id) } else { outbox::later(b, id) }).await;
    went && noted.is_ok()
}

/// What became of one played receipt.
#[derive(Debug, PartialEq, Eq)]
enum Played {
    Went,
    /// It can't be addressed: it counts as gone, and the log says why.
    Dropped,
    /// Not now: the outbox keeps it.
    Failed,
}

/// One played receipt.
async fn send_played(sender: &impl Sender, played: &outbox::Played) -> Played {
    let dropped = |why: &str| {
        receipt_log(&format!("a played receipt was dropped: {why}"));
        Played::Dropped
    };
    let Ok(chat) = played.chat.parse::<Jid>() else { return dropped("the chat's ID isn't a JID") };
    let who = match played.sender.as_deref().map(str::parse::<Jid>) {
        Some(Ok(who)) => Some(who),
        Some(Err(_)) => return dropped("the sender's ID isn't a JID"),
        None if played.group => return dropped("a group's note without its sender"),
        None if played.wa_id.is_empty() => return dropped("the note is gone"),
        None => None,
    };
    if sender.mark_played(&chat, who.as_ref(), &[played.wa_id.as_str()]).await.is_ok() { Played::Went } else { Played::Failed }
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
