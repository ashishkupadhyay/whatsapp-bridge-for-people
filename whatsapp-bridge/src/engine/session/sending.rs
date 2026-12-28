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
use crate::engine::links::{self, Link};
use crate::engine::outgoing;
use crate::engine::replies::{self, Quoted};
use crate::engine::sends::{self, Due};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use whatsapp_rust::buffa::MessageField;
use whatsapp_rust::UploadOptions;
use whatsapp_rust::send::SendOptions;
use whatsapp_rust::wacore::download::MediaType;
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
    /// `quoted` if it is a reply, with the preview of a link in it (D2).
    async fn write_text(&self, to: &Jid, wa_id: &str, sent: &Sent<'_>) -> Result<(), NotWritten>;

    /// Writes `message`, built already (a file's, an album's header, an HD copy; D4b), to `to` under
    /// the ID `wa_id`, with the chat's disappearing timer.
    async fn write_message(&self, to: &Jid, wa_id: &str, expiry_s: u32, message: wa::Message) -> Result<(), NotWritten>;
}

pub(super) struct NotWritten;

/// What goes in one text message.
pub(super) struct Sent<'a> {
    pub(super) text: &'a str,
    pub(super) expiry_s: u32,
    pub(super) quoted: Option<&'a Quoted>,
    pub(super) link: Option<&'a Link>,
    /// How many forwards it counts (D5c); 0: it wasn't forwarded.
    pub(super) forwarded: i64,
}

#[async_trait]
impl Writer for Client {
    async fn write_text(&self, to: &Jid, wa_id: &str, sent: &Sent<'_>) -> Result<(), NotWritten> {
        let mut options = SendOptions::default().with_message_id(wa_id);
        if sent.expiry_s > 0 {
            options = options.with_ephemeral_expiration(sent.expiry_s);
        }
        let uploaded = match sent.link.and_then(|link| link.picture.as_ref()) {
            Some(picture) => upload_picture(self, picture).await,
            None => None,
        };
        let message = message_with(sent, uploaded.as_ref());
        match timeout(WRITE_TIMEOUT, self.send_message_with_options(to.clone(), message, options)).await {
            Ok(Ok(_)) => Ok(()),
            _ => Err(NotWritten),
        }
    }

    async fn write_message(&self, to: &Jid, wa_id: &str, expiry_s: u32, message: wa::Message) -> Result<(), NotWritten> {
        let mut options = SendOptions::default().with_message_id(wa_id);
        if expiry_s > 0 {
            options = options.with_ephemeral_expiration(expiry_s);
        }
        match timeout(WRITE_TIMEOUT, self.send_message_with_options(to.clone(), message, options)).await {
            Ok(Ok(_)) => Ok(()),
            _ => Err(NotWritten),
        }
    }
}

/// A link's larger picture on WhatsApp's media server, as the phone puts its own (D2 test): then the
/// phone shows the card large. Encrypted with a key of its own, as a "thumbnail-link".
pub(super) struct Uploaded {
    pub(super) direct_path: String,
    pub(super) media_key: Vec<u8>,
    pub(super) sha256: Vec<u8>,
    pub(super) enc_sha256: Vec<u8>,
    pub(super) key_at_s: i64,
    pub(super) width: u32,
    pub(super) height: u32,
}

/// The longest an upload of a link's picture may take; then the message goes with its small one.
const UPLOAD_TIMEOUT: Duration = Duration::from_secs(30);

/// None when it can't go now: the message goes with the small picture only, which still shows.
async fn upload_picture(client: &Client, picture: &links::Picture) -> Option<Uploaded> {
    let upload = client.upload(picture.jpeg.clone(), MediaType::LinkThumbnail, UploadOptions::default());
    match timeout(UPLOAD_TIMEOUT, upload).await {
        Ok(Ok(up)) => Some(Uploaded {
            direct_path: up.direct_path,
            media_key: up.media_key.to_vec(),
            sha256: up.file_sha256.to_vec(),
            enc_sha256: up.file_enc_sha256.to_vec(),
            key_at_s: up.media_key_timestamp,
            width: picture.width,
            height: picture.height,
        }),
        _ => {
            send_log("a link's larger picture couldn't be uploaded; the message goes with the small one");
            None
        }
    }
}

/// The message as it goes. The timer, the quote and a link's preview go in an extended text, which
/// plain `conversation` text lacks.
#[cfg(test)]
pub(super) fn message(sent: &Sent<'_>) -> wa::Message {
    message_with(sent, None)
}

/// As `message`, with the link's larger picture once it is on the media server.
pub(super) fn message_with(sent: &Sent<'_>, uploaded: Option<&Uploaded>) -> wa::Message {
    if sent.expiry_s == 0 && sent.quoted.is_none() && sent.link.is_none() && sent.forwarded == 0 {
        return wa::Message { conversation: Some(sent.text.to_owned()), ..Default::default() };
    }
    let mut context = sent.quoted.map(replies::context_info).unwrap_or_default();
    crate::engine::forward::mark(&mut context, sent.forwarded);
    let mut text = wa::message::ExtendedTextMessage {
        text: Some(sent.text.to_owned()),
        context_info: MessageField::some(context),
        ..Default::default()
    };
    if let Some(link) = sent.link {
        text.matched_text = Some(link.link.clone());
        text.title = link.title.clone();
        text.description = link.description.clone();
        text.jpeg_thumbnail = link.thumbnail.clone();
        if let Some(up) = uploaded {
            text.thumbnail_direct_path = Some(up.direct_path.clone());
            text.media_key = Some(up.media_key.clone());
            text.thumbnail_sha256 = Some(up.sha256.clone());
            text.thumbnail_enc_sha256 = Some(up.enc_sha256.clone());
            text.media_key_timestamp = Some(up.key_at_s);
            text.thumbnail_width = Some(up.width);
            text.thumbnail_height = Some(up.height);
        }
    }
    wa::Message { extended_text_message: MessageField::some(text), ..Default::default() }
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
    let wrote = match text.kind {
        sends::TEXT => {
            let quoted = ingest.store().read(move |c| replies::quoted(c, msg_id)).await.ok().flatten();
            let mut link = ingest.store().read(move |c| links::of(c, msg_id)).await.ok().flatten();
            if let Some(link) = link.as_mut() {
                link.picture = ingest.link_picture(msg_id);
            }
            let sent = Sent { text: &text.text, expiry_s, quoted: quoted.as_ref(), link: link.as_ref(), forwarded: text.forwarded };
            let wrote = writer.write_text(&to, &text.wa_id, &sent).await.is_ok();
            if wrote {
                ingest.drop_link_picture(msg_id);
            }
            wrote
        }
        kind => match built(ingest, text, kind).await {
            Some(message) => writer.write_message(&to, &text.wa_id, expiry_s, message).await.is_ok(),
            // Its file is gone from the store meanwhile (deleted): `outgoing::forget` drops the row.
            None => return true,
        },
    };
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

/// A file's message, an album's header or an HD copy, as it goes (D4b, `sending_media.rs`).
async fn built(ingest: &Ingest, due: &Due, kind: i64) -> Option<wa::Message> {
    use super::sending_media::{album_header, hd_copy_of, message_of};
    let (msg_id, to) = (due.msg_id, due.to.clone());
    match kind {
        outgoing::ALBUM => {
            let (images, videos) = outgoing::album_counts(due.payload.as_deref());
            Some(album_header(images, videos))
        }
        outgoing::MEDIA => {
            let ready = ingest.store().read(move |c| outgoing::ready(c, msg_id, 0)).await.ok().flatten()?;
            let quoted = ingest.store().read(move |c| replies::quoted(c, msg_id)).await.ok().flatten();
            Some(message_of(&ready, quoted.as_ref(), &to))
        }
        outgoing::HD_COPY => {
            let ready = ingest.store().read(move |c| outgoing::ready(c, msg_id, 1)).await.ok().flatten()?;
            let parent = ingest.store().read(move |c| outgoing::wa_id_of(c, msg_id)).await.ok().flatten()?;
            Some(hd_copy_of(&ready, &to, &parent))
        }
        _ => None,
    }
}

/// One line per try in the app's log, with counts and kinds only (SEC-LOG-01).
fn send_log(line: &str) {
    crate::bridge_log(crate::BRIDGE_LOG_INFO, &format!("sending: {line}"));
}
