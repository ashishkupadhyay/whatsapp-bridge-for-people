//! Tells WhatsApp what the user read on this PC (plan-09 stage C2): the read receipts waiting in the
//! outbox go out while the connection is up, and leave the outbox only once they went. The library
//! sends "read" to the sender, or "read-self", only to the user's own devices, when read receipts are
//! off on the phone (SEC-PRIV-02). In a chat of two that choice is the user's privacy, so before the
//! receipts of a chat of two go, People asks WhatsApp's server for the setting and tells the library:
//! the library itself learns it once per connect only (C4 retest 2). Without an answer they wait;
//! nothing is guessed. Groups always get "read", as on the phone, where the setting doesn't cover
//! them. No polling: it looks when something was stored or a retry is due.
//!
//! When receipts can't clear the phone's count (the chat was marked unread, its count came from the
//! phone's history, or there is no receipt to send), People also marks the chat read in the phone's
//! chat list, as WhatsApp Web does (C4, Ashish's yes of 25 Dec). That change goes only to the user's
//! own devices: it tells nobody else anything, whatever the read receipt setting.

use super::privacy::learned;
use super::status::{Phase, Status};
use crate::engine::ingest::{Ingest, now_ms, stopped};
use crate::engine::outbox::{self, Reads};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::sleep;
use whatsapp_rust::{Client, Jid, async_trait};

/// The longest wait without a look, in case the clock jumped.
const LONGEST: Duration = Duration::from_secs(15 * 60);
/// Tries for marking a chat read on the phone before the receipts go without it.
const TELL_PHONE_TRIES: i64 = 5;
/// Things are stored in bursts; one look after them is enough. Short: the phone should clear the
/// chat's count soon after it was read here.
const AFTER_WRITES: Duration = Duration::from_millis(300);

/// Who sends them. The tests have their own.
#[async_trait]
pub(super) trait Sender: Send + Sync {
    async fn mark_read(&self, chat: &Jid, sender: Option<&Jid>, ids: &[&str]) -> Result<(), NotSent>;

    async fn mark_played(&self, chat: &Jid, sender: Option<&Jid>, ids: &[&str]) -> Result<(), NotSent>;

    /// Marks `chat` read in the user's chat lists, up to the message of `last_s` (seconds).
    async fn mark_chat_read(&self, chat: &Jid, last_s: i64) -> Result<(), NotSent>;

    /// Whether the user's read receipts are off, asked of WhatsApp's server now. `None`: no answer.
    async fn receipts_off_now(&self) -> Option<bool>;

    /// Has the library send "read-self" (`true`) or "read" from now on. `true` when it changed.
    async fn use_receipts_off(&self, off: bool) -> bool;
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

    async fn mark_chat_read(&self, chat: &Jid, last_s: i64) -> Result<(), NotSent> {
        // Without a range the phone ignores it (pitfalls §4).
        let range = whatsapp_rust::features::message_range(last_s, None, Vec::new());
        self.chat_actions().mark_chat_as_read(chat, true, Some(range)).await.map_err(|_| NotSent)
    }

    async fn receipts_off_now(&self) -> Option<bool> {
        super::privacy::Asker::read_receipts_off(self).await
    }

    async fn use_receipts_off(&self, off: bool) -> bool {
        super::privacy::tell_library(self, off).await
    }
}

/// The user's setting for one pass over the due receipts: asked once, when a chat of two has some.
#[derive(Default)]
struct Setting(Option<Option<bool>>);

impl Setting {
    /// `Some(off)` once the server answered and the library was told; `None`: the receipts wait.
    async fn off(&mut self, ingest: &Ingest, sender: &impl Sender) -> Option<bool> {
        if let Some(known) = self.0 {
            return known;
        }
        let answer = sender.receipts_off_now().await;
        if let Some(off) = answer {
            if sender.use_receipts_off(off).await {
                receipt_log(if off { "read receipts are off: chats of two now get read-self" } else { "read receipts are on: chats of two now get read" });
            }
            // People's own ticks follow the same answer (`privacy.rs`).
            let _ = ingest.write(move |b| learned(b, off)).await;
        } else {
            receipt_log("the read receipt setting wasn't known; receipts in chats of two wait");
        }
        self.0 = Some(answer);
        answer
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
        if !due.is_empty() {
            // The outbox keeps them in the store: closing People or going offline loses none (REL-SEND-01).
            let again = due.iter().filter(|reads| reads.attempts > 0).count();
            let phone = due.iter().filter(|reads| reads.tell_phone.is_some()).count();
            receipt_log(&format!("{} chats read here are due ({again} tried before, {phone} to be marked read on the phone too)", due.len()));
        }
        let mut going = true;
        let mut setting = Setting::default();
        for reads in due {
            if !reads.group && setting.off(ingest, sender).await.is_none() {
                // Kept for the next try, later and later (`outbox::later`).
                let _ = note(ingest, reads.outbox_id, false).await;
                continue;
            }
            let sent = send(sender, &reads).await;
            if !sent {
                receipt_log(&format!("read receipts for a {} didn't go (try {}); it is tried again later", if reads.group { "group" } else { "chat of two" }, reads.attempts + 1));
            }
            let went = sent && tell_phone(sender, &reads).await;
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
            if !note_played.group && setting.off(ingest, sender).await.is_none() {
                let _ = note(ingest, note_played.outbox_id, false).await;
                continue;
            }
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

/// Marks the chat read on the phone, when receipts wouldn't clear it. `false`: try again later; after
/// a few tries the receipts go without it, so that they don't wait for ever.
async fn tell_phone(sender: &impl Sender, reads: &Reads) -> bool {
    let Some(read) = &reads.tell_phone else { return true };
    let kind = if reads.group { "group" } else { "chat of two" };
    let mut told = 0;
    for chat in &read.chats {
        let Ok(chat) = chat.parse::<Jid>() else { continue };
        if sender.mark_chat_read(&chat, read.last_s).await.is_ok() {
            told += 1;
        } else if reads.attempts + 1 < TELL_PHONE_TRIES {
            receipt_log(&format!("marking a {kind} read on the phone didn't go; it is tried again later"));
            return false;
        } else {
            receipt_log(&format!("marking a {kind} read on the phone didn't go after {TELL_PHONE_TRIES} tries; given up"));
            return true;
        }
    }
    receipt_log(&format!("a {kind} read here was marked read on the phone, under {told} IDs"));
    true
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
