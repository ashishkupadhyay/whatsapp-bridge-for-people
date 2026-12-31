//! Takes the user's changes to messages from the outbox to WhatsApp (plan-09 stage D2b), in the loop
//! it shares with texts (`retrying.rs`): while the connection is up, when something was stored, when a wait
//! ends, and on every connect, never on a timer of its own (REL-SEND-04). `changes.rs` says what is
//! due and what became of a try.
//!
//! Also WhatsApp's own time for edits (`Limits`): the Edit item shows for as long as its setting says,
//! and the core takes an edit within its window; no number is guessed (the coordinator's note of 26 Dec).
//! The same for how long a keep can be undone (E2).

use super::Session;
use super::retrying::{self, Attempt, Queue, connected};
use super::status::{Phase, Status};
use crate::engine::batch::Batch;
use crate::engine::changes::{self, Due, Kind};
use crate::engine::ingest::{Ingest, now_ms, stopped};
use crate::engine::store::StoreError;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use whatsapp_rust::{PinDuration, RevokeType};
use whatsapp_rust::waproto::whatsapp as wa;
use whatsapp_rust::{Client, Jid, async_trait};

const WRITE_TIMEOUT: Duration = Duration::from_secs(60);
/// As for texts: a try whose wait ended long before this look wasn't waited for on an up connection.
const LATE_MS: i64 = 60_000;

/// One change, as the library sends it.
pub(super) enum Outgoing<'a> {
    React(&'a str),
    Edit(&'a str),
    Revoke { admin: bool },
    DeleteForMe { ts_s: i64 },
    Star(bool),
    Pin { duration_s: u32 },
    Unpin,
    /// Keep (`kept`) or Unkeep, with the time the user made it (`keeps.rs`).
    Keep { kept: bool, at_ms: i64 },
}

/// The message a change is to.
pub(super) struct Target<'a> {
    pub(super) chat: &'a Jid,
    pub(super) wa_id: &'a str,
    pub(super) from_me: bool,
    /// Who wrote it, for a group's message from someone else.
    pub(super) author: Option<&'a Jid>,
}

impl Target<'_> {
    fn key(&self) -> wa::MessageKey {
        wa::MessageKey {
            remote_jid: Some(self.chat.to_string()),
            from_me: Some(self.from_me),
            id: Some(self.wa_id.to_owned()),
            participant: self.author.map(Jid::to_string),
            ..Default::default()
        }
    }
}

pub(super) struct NotWritten;

/// Who writes them. The tests have their own.
#[async_trait]
pub(super) trait Changer: Send + Sync {
    /// `Some(id)`: it went as a message with this ID, whose ack ends it; `None`: done through the
    /// phone's settings.
    async fn write_change(&self, target: &Target<'_>, change: &Outgoing<'_>) -> Result<Option<String>, NotWritten>;
}

#[async_trait]
impl Changer for Client {
    async fn write_change(&self, target: &Target<'_>, change: &Outgoing<'_>) -> Result<Option<String>, NotWritten> {
        let chat = target.chat.clone();
        let sent = async {
            match change {
                Outgoing::React(emoji) => self.send_reaction(chat, target.key(), emoji).await.map(|sent| Some(sent.message_id)).map_err(drop),
                Outgoing::Edit(text) => {
                    let words = wa::Message { conversation: Some((*text).to_owned()), ..Default::default() };
                    self.edit_message(chat, target.wa_id, words).await.map(|sent| Some(sent.message_id)).map_err(drop)
                }
                Outgoing::Revoke { admin } => {
                    let how = match (admin, target.author) {
                        (true, Some(author)) => RevokeType::Admin { original_sender: author.clone() },
                        _ => RevokeType::Sender,
                    };
                    self.revoke_message(chat, target.wa_id, how).await.map(|sent| Some(sent.message_id)).map_err(drop)
                }
                Outgoing::DeleteForMe { ts_s } => self
                    .chat_actions()
                    .delete_message_for_me(&chat, target.author, target.wa_id, target.from_me, true, Some(*ts_s))
                    .await
                    .map(|()| None)
                    .map_err(drop),
                Outgoing::Star(starred) => {
                    let actions = self.chat_actions();
                    let done = if *starred {
                        actions.star_message(&chat, target.author, target.wa_id, target.from_me).await
                    } else {
                        actions.unstar_message(&chat, target.author, target.wa_id, target.from_me).await
                    };
                    done.map(|()| None).map_err(drop)
                }
                // "Always": the library offers only 24 hours, 7 and 30 days, so the pin is built here as
                // the library builds its own, with 0 seconds, as the phone sends it (D2b test).
                Outgoing::Pin { duration_s: 0 } => {
                    let pin = wa::Message {
                        pin_in_chat_message: whatsapp_rust::buffa::MessageField::some(wa::message::PinInChatMessage {
                            key: whatsapp_rust::buffa::MessageField::some(target.key()),
                            r#type: Some(wa::message::pin_in_chat_message::Type::PinForAll),
                            sender_timestamp_ms: Some(now_ms()),
                        }),
                        message_context_info: whatsapp_rust::buffa::MessageField::some(wa::MessageContextInfo {
                            message_add_on_duration_in_secs: Some(0),
                            ..Default::default()
                        }),
                        ..Default::default()
                    };
                    self.send_message(chat, pin).await.map(|sent| Some(sent.message_id)).map_err(drop)
                }
                Outgoing::Pin { duration_s } => {
                    let duration = match duration_s {
                        1..=86_400 => PinDuration::Hours24,
                        86_401..=604_800 => PinDuration::Days7,
                        _ => PinDuration::Days30,
                    };
                    self.pin_message(chat, target.key(), duration).await.map(|sent| Some(sent.message_id)).map_err(drop)
                }
                Outgoing::Unpin => self.unpin_message(chat, target.key()).await.map(|sent| Some(sent.message_id)).map_err(drop),
                // Built as the library's `keep_message` builds it, but with the user's own time rather than
                // the time it goes, as a mute is (E1): a keep that waited offline loses to a newer one.
                Outgoing::Keep { kept, at_ms } => {
                    let keep = wa::Message {
                        keep_in_chat_message: whatsapp_rust::buffa::MessageField::some(wa::message::KeepInChatMessage {
                            key: whatsapp_rust::buffa::MessageField::some(target.key()),
                            keep_type: Some(if *kept { wa::KeepType::KEEP_FOR_ALL } else { wa::KeepType::UNDO_KEEP_FOR_ALL }),
                            timestamp_ms: Some(*at_ms),
                        }),
                        ..Default::default()
                    };
                    self.send_message(chat, keep).await.map(|sent| Some(sent.message_id)).map_err(drop)
                }
            }
        };
        match timeout(WRITE_TIMEOUT, sent).await {
            Ok(Ok(id)) => Ok(id),
            _ => Err(NotWritten),
        }
    }
}

/// Runs until `stop` (`retrying.rs`).
pub(super) async fn keep_changing(ingest: &Ingest, changer: &impl Changer, status: watch::Receiver<Status>, stop: watch::Receiver<bool>) {
    let queue = Queue {
        connection_lost: changes::connection_lost,
        any_dead: changes::any_dead,
        drop_dead: changes::drop_dead,
        due: changes::due,
        next_due: changes::next_due,
        log_due: |_| {},
    };
    retrying::keep_going(ingest, queue, changer, status, stop).await;
}

#[async_trait]
impl<C: Changer> Attempt<Due> for C {
    async fn one(&self, ingest: &Ingest, status: &watch::Receiver<Status>, change: &Due, now: i64) -> bool {
        change_one(ingest, self, status, change, now).await
    }
}

/// One try of one change. `false`: the store can't be written; stop for now.
async fn change_one(ingest: &Ingest, changer: &impl Changer, status: &watch::Receiver<Status>, change: &Due, now: i64) -> bool {
    let id = change.outbox_id;
    let (Ok(chat), author) = (change.to.parse::<Jid>(), change.author.as_deref().map(str::parse::<Jid>)) else {
        change_log(change.kind, "its chat has no address it can go to; it counts as a failed try");
        return ingest.write(move |b| changes::not_written(b, id, true)).await.is_ok();
    };
    let author = author.and_then(Result::ok);
    let target = Target { chat: &chat, wa_id: &change.wa_id, from_me: change.from_me, author: author.as_ref() };
    let payload = &change.payload;
    let text = payload["text"].as_str().unwrap_or_default();
    let emoji = payload["emoji"].as_str().unwrap_or_default();
    let outgoing = match change.kind {
        Kind::React => Outgoing::React(emoji),
        Kind::Edit => Outgoing::Edit(text),
        Kind::Revoke => Outgoing::Revoke { admin: payload["admin"].as_bool().unwrap_or(false) },
        Kind::DeleteForMe => Outgoing::DeleteForMe { ts_s: change.ts_ms / 1000 },
        Kind::Star => Outgoing::Star(payload["starred"].as_bool().unwrap_or(false)),
        Kind::Pin => Outgoing::Pin { duration_s: u32::try_from(payload["durationS"].as_i64().unwrap_or(changes::DEFAULT_PIN_S)).unwrap_or(604_800) },
        Kind::Unpin => Outgoing::Unpin,
        Kind::Keep | Kind::Unkeep => Outgoing::Keep { kept: change.kind == Kind::Keep, at_ms: payload["atMs"].as_i64().unwrap_or(now) },
    };
    let wrote = changer.write_change(&target, &outgoing).await;
    let up = connected(status);
    let counts = change.unanswered && (0..=LATE_MS).contains(&(now - change.late_from_ms));
    match &wrote {
        Ok(_) => change_log(change.kind, &format!("written (try {})", change.attempts + 1 + i64::from(counts))),
        Err(NotWritten) if up => change_log(change.kind, &format!("couldn't be written on an up connection (try {})", change.attempts + 1)),
        Err(NotWritten) => change_log(change.kind, "couldn't be written: no connection; it goes when there is one"),
    }
    let noted = ingest
        .write(move |b| match wrote {
            Ok(sent_id) => changes::written(b, id, sent_id.as_deref(), counts),
            Err(NotWritten) => changes::not_written(b, id, up),
        })
        .await;
    noted.is_ok()
}

/// One line per try, with the change's kind only (SEC-LOG-01).
fn change_log(kind: Kind, line: &str) {
    crate::bridge_log(crate::BRIDGE_LOG_INFO, &format!("changes: a {} {line}", kind.name()));
}

/// WhatsApp's own times for edits, from its settings for this account (the library's defaults until
/// they come): how long the Edit item shows, and how long an edit is taken; and how long after a keep
/// its sender may undo it (E2: 30 days by default).
pub(crate) struct Limits {
    edit_menu_s: AtomicI64,
    edit_window_s: AtomicI64,
    unkeep_window_s: AtomicI64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            edit_menu_s: AtomicI64::new(prop_default(MESSAGE_EDIT_CLIENT_ENTRY_POINT_LIMIT_SECONDS)),
            edit_window_s: AtomicI64::new(prop_default(MESSAGE_EDIT_WINDOW_DURATION_SECONDS)),
            unkeep_window_s: AtomicI64::new(prop_default(KEEP_IN_CHAT_UNDO_DURATION_LIMIT)),
        }
    }
}

use whatsapp_rust::wacore::iq::abprops::web::{
    KEEP_IN_CHAT_UNDO_DURATION_LIMIT, MESSAGE_EDIT_CLIENT_ENTRY_POINT_LIMIT_SECONDS, MESSAGE_EDIT_WINDOW_DURATION_SECONDS,
};
/// The settings the session watches for these (`Session::start`).
pub(super) const WATCHED: [whatsapp_rust::wacore::iq::abprops::AbProp; 3] =
    [MESSAGE_EDIT_CLIENT_ENTRY_POINT_LIMIT_SECONDS, MESSAGE_EDIT_WINDOW_DURATION_SECONDS, KEEP_IN_CHAT_UNDO_DURATION_LIMIT];

fn prop_default(prop: whatsapp_rust::wacore::iq::abprops::AbProp) -> i64 {
    match prop.default {
        whatsapp_rust::wacore::iq::abprops::AbDefault::Int(value) => value,
        _ => 0,
    }
}

impl Limits {
    pub(crate) fn edit_menu_s(&self) -> i64 {
        self.edit_menu_s.load(Ordering::Relaxed)
    }

    pub(crate) fn edit_window_ms(&self) -> i64 {
        self.edit_window_s.load(Ordering::Relaxed).saturating_mul(1000)
    }

    pub(crate) fn unkeep_window_ms(&self) -> i64 {
        self.unkeep_window_s.load(Ordering::Relaxed).saturating_mul(1000)
    }

    /// Reads them again on every connect, until `stop`.
    pub(super) async fn keep_fresh(&self, client: &Client, mut status: watch::Receiver<Status>, stop: watch::Receiver<bool>) {
        loop {
            tokio::select! {
                up = status.wait_for(|status| status.phase == Phase::Connected) => if up.is_err() { return },
                () = stopped(stop.clone()) => return,
            }
            // The settings come just after the connect.
            sleep(Duration::from_secs(5)).await;
            if let Some(value) = client.ab_prop_int(MESSAGE_EDIT_CLIENT_ENTRY_POINT_LIMIT_SECONDS).await.filter(|&s| s > 0) {
                self.edit_menu_s.store(value, Ordering::Relaxed);
            }
            if let Some(value) = client.ab_prop_int(MESSAGE_EDIT_WINDOW_DURATION_SECONDS).await.filter(|&s| s > 0) {
                self.edit_window_s.store(value, Ordering::Relaxed);
            }
            if let Some(value) = client.ab_prop_int(KEEP_IN_CHAT_UNDO_DURATION_LIMIT).await.filter(|&s| s > 0) {
                self.unkeep_window_s.store(value, Ordering::Relaxed);
            }
            tokio::select! {
                down = status.wait_for(|status| status.phase != Phase::Connected) => if down.is_err() { return },
                () = stopped(stop.clone()) => return,
            }
        }
    }
}

impl Session {
    /// A change to a message the user made (`changes.rs`), stored at once; it goes while the connection
    /// is up.
    pub(crate) fn change<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Batch) -> Result<T, StoreError> + Send + 'static,
    ) -> impl Future<Output = Result<T, StoreError>> + Send + 'static {
        let ingest = self.ingest.clone();
        async move { ingest.write(work).await }
    }

    pub(crate) fn limits(&self) -> &Limits {
        &self.limits
    }
}
