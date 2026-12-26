//! Takes the user's messages from the outbox to WhatsApp (plan-09 stage D1), as `reading.rs` does
//! with read receipts: while the connection is up, when something was stored, when a wait for an ack
//! ends, and on every connect, never on a timer of its own (REL-SEND-04). One message at a time per
//! chat, in the order they were written; chats apart (REL-SEND-03). Every try uses the message's
//! stored ID (`SendOptions::message_id`), so a try again can't make a second message (REL-SEND-01).
//!
//! Only tries on an up connection count towards "Not sent" (`sends.rs`). A connection that goes
//! puts back what waited for its ack, uncounted, to be written again on the next one.

use super::status::{Phase, Status};
use crate::engine::ingest::{Ingest, now_ms, stopped};
use crate::engine::replies::{self, Quoted};
use crate::engine::sends::{self, Due};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use whatsapp_rust::buffa::MessageField;
use whatsapp_rust::send::SendOptions;
use whatsapp_rust::waproto::whatsapp as wa;
use whatsapp_rust::{Client, Jid, async_trait};

/// The longest wait without a look, in case the clock jumped.
const LONGEST: Duration = Duration::from_secs(15 * 60);
/// Things are stored in bursts; one look after them is enough. Short: a message should leave soon
/// after the user sent it.
const AFTER_WRITES: Duration = Duration::from_millis(50);
/// The longest a write may take before it counts as failed. The library drops a dead connection by
/// itself; this only keeps one stuck write from holding up the rest.
const WRITE_TIMEOUT: Duration = Duration::from_secs(60);
/// A try whose wait ended more than this ago wasn't waited for on an up connection: the PC slept,
/// or the app was busy. It goes again without counting.
const LATE_MS: i64 = 60_000;

/// Who writes them. The tests have their own.
#[async_trait]
pub(super) trait Writer: Send + Sync {
    /// Writes text `text` to `to` under the ID `wa_id`, with the chat's disappearing timer, answering
    /// `quoted` if it is a reply (D2).
    async fn write_text(&self, to: &Jid, wa_id: &str, text: &str, expiry_s: u32, quoted: Option<&Quoted>) -> Result<(), NotWritten>;
}

pub(super) struct NotWritten;

#[async_trait]
impl Writer for Client {
    async fn write_text(&self, to: &Jid, wa_id: &str, text: &str, expiry_s: u32, quoted: Option<&Quoted>) -> Result<(), NotWritten> {
        let mut options = SendOptions::default().with_message_id(wa_id);
        if expiry_s > 0 {
            options = options.with_ephemeral_expiration(expiry_s);
        }
        // The timer and the quote go in the message's context, which plain `conversation` text lacks.
        let message = if expiry_s > 0 || quoted.is_some() {
            wa::Message {
                extended_text_message: MessageField::some(wa::message::ExtendedTextMessage {
                    text: Some(text.to_owned()),
                    context_info: MessageField::some(quoted.map(replies::context_info).unwrap_or_default()),
                    ..Default::default()
                }),
                ..Default::default()
            }
        } else {
            wa::Message { conversation: Some(text.to_owned()), ..Default::default() }
        };
        match timeout(WRITE_TIMEOUT, self.send_message_with_options(to.clone(), message, options)).await {
            Ok(Ok(_)) => Ok(()),
            _ => Err(NotWritten),
        }
    }
}

fn connected(status: &watch::Receiver<Status>) -> bool {
    status.borrow().phase == Phase::Connected
}

/// Runs until `stop`.
pub(super) async fn keep_sending(
    ingest: &Ingest,
    writer: &impl Writer,
    status: watch::Receiver<Status>,
    stop: watch::Receiver<bool>,
) {
    // Every drop of the connection, also one that is over before the loop looks again (while it
    // writes, or waits for the store): the watch keeps only the newest state.
    let dropped = AtomicBool::new(false);
    let mut watched = status.clone();
    let drops = async {
        let status = &mut watched;
        loop {
            let closed = status.wait_for(|status| status.phase != Phase::Connected).await.is_err();
            if closed {
                return;
            }
            dropped.store(true, Ordering::Release);
            let closed = status.wait_for(|status| status.phase == Phase::Connected).await.is_err();
            if closed {
                return;
            }
        }
    };
    tokio::select! {
        () = send_while_connected(ingest, writer, status, stop, &dropped) => {}
        () = drops => {}
    }
}

async fn send_while_connected(
    ingest: &Ingest,
    writer: &impl Writer,
    mut status: watch::Receiver<Status>,
    stop: watch::Receiver<bool>,
    dropped: &AtomicBool,
) {
    let mut committed = ingest.committed();
    // What waited for an ack before the app closed goes again on this run's first connection.
    let _ = ingest.write(sends::connection_lost).await;
    loop {
        if dropped.swap(false, Ordering::AcqRel) || !connected(&status) {
            // The connection went, maybe while a write ran or another wait won below, and maybe it
            // is back already: what waited for its ack goes again, uncounted.
            let _ = ingest.write(sends::connection_lost).await;
        }
        tokio::select! {
            up = status.wait_for(|status| status.phase == Phase::Connected) => {
                if up.is_err() {
                    return;
                }
            }
            () = stopped(stop.clone()) => return,
        }
        committed.borrow_and_update();
        // Only a write with something to do: each write is a revision, which wakes this loop again.
        if ingest.store().read(sends::any_unsendable).await.unwrap_or(false) {
            let _ = ingest.write(|b| sends::drop_unsendable(b).map(drop)).await;
        }
        let now = now_ms();
        let due = ingest.store().read(move |c| sends::due(c, now)).await.unwrap_or_default();
        if !due.is_empty() {
            let again = due.iter().filter(|text| text.unanswered || text.attempts > 0).count();
            send_log(&format!("{} messages are due ({again} tried before)", due.len()));
        }
        for text in due {
            if !connected(&status) {
                break;
            }
            if !send(ingest, writer, &status, &text, now).await {
                break;
            }
        }
        let next = ingest.store().read(move |c| sends::next_due(c, now)).await.ok().flatten();
        let wait = next.map_or(LONGEST, |at| Duration::from_millis(u64::try_from(at - now_ms()).unwrap_or(0)).min(LONGEST));
        tokio::select! {
            changed = committed.changed() => {
                if changed.is_err() {
                    return;
                }
                sleep(AFTER_WRITES).await;
            }
            () = sleep(wait), if next.is_some() => {}
            // A bool, not the watch's guard, which can't be held over the write below.
            closed = async { status.wait_for(|status| status.phase != Phase::Connected).await.is_err() } => {
                if closed {
                    return;
                }
                // Uncounted: the wait for the ack ended with the connection (sends.rs).
                let _ = ingest.write(sends::connection_lost).await;
            }
            () = stopped(stop.clone()) => return,
        }
    }
}

/// One try of one message. `false`: the store can't be written; stop for now.
async fn send(ingest: &Ingest, writer: &impl Writer, status: &watch::Receiver<Status>, text: &Due, now: i64) -> bool {
    let id = text.outbox_id;
    let Ok(to) = text.to.parse::<Jid>() else {
        // An address that isn't one can never go: it counts as a failed try, so that it ends "Not sent".
        send_log("a message's chat has no address it can go to; it counts as a failed try");
        return ingest.write(move |b| sends::not_written(b, id, true)).await.is_ok();
    };
    let expiry_s = u32::try_from(text.expiry_s).unwrap_or(0);
    let msg_id = text.msg_id;
    let quoted = ingest.store().read(move |c| replies::quoted(c, msg_id)).await.ok().flatten();
    let wrote = writer.write_text(&to, &text.wa_id, &text.text, expiry_s, quoted.as_ref()).await.is_ok();
    let up = connected(status);
    let kind = if text.group { "group" } else { "chat of two" };
    // A try that waited for its ack on an up connection counts; one the PC slept through doesn't.
    // A wait that ends after now began before the clock was set back: it doesn't count either.
    let counts = text.unanswered && (0..=LATE_MS).contains(&(now - text.late_from_ms));
    if wrote {
        send_log(&format!("a message was written to WhatsApp in a {kind} (try {})", text.attempts + 1 + i64::from(counts)));
    } else if up {
        send_log(&format!("a message couldn't be written in a {kind} on an up connection (try {}); it goes again later", text.attempts + 1));
    } else {
        send_log(&format!("a message couldn't be written in a {kind}: no connection; it goes when there is one"));
    }
    let noted = ingest.write(move |b| if wrote { sends::written(b, id, counts) } else { sends::not_written(b, id, up) }).await;
    noted.is_ok()
}

/// One line per try in the app's log, with counts and kinds only (SEC-LOG-01).
fn send_log(line: &str) {
    crate::bridge_log(crate::BRIDGE_LOG_INFO, &format!("sending: {line}"));
}
