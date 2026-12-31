//! Everything WhatsApp tells us goes through here into the store, and only here (REL-INGEST-02).
//!
//! Messages come through the library's durability hook: WhatsApp hears that one arrived only after
//! it is on the disk, and sends it again if it hears nothing (REL-INGEST-01). Everything else comes
//! as events, many to a commit.

pub(crate) mod app_state;
#[cfg(test)]
mod business_tests;
pub(crate) mod calls;
#[cfg(test)]
mod clock_tests;
#[cfg(test)]
mod complete_tests;
#[cfg(test)]
mod counts_tests;
#[cfg(test)]
mod incoming_tests;
#[cfg(test)]
mod unread_tests;
mod content;
pub(crate) mod ending;
#[cfg(test)]
mod ending_tests;
#[cfg(test)]
pub(super) mod durability_tests;
#[cfg(test)]
mod pin_tests;
#[cfg(test)]
mod recipients_tests;
pub(crate) mod groups;
pub(crate) mod history;
pub(crate) mod messages;
pub(crate) mod receipts;
pub(crate) mod reread;
mod rich;
pub(crate) mod templates;
#[cfg(test)]
mod replay_tests;
#[cfg(test)]
pub(super) mod tests;

use super::batch::{self, Arrived, Batch};
use super::identity::{self, Ids, ME, Name};
use super::store::sql::sql;
use super::store::{Store, StoreError};
use content::{Body, Content, Kind};
use messages::Arrival;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch};
use whatsapp_rust::types::events::{
    BusinessUpdateType, DecryptFailMode, Event, EventHandler, EventInterest, EventKind, InboundMessage, UnavailableType,
    UndecryptableMessage,
};
use whatsapp_rust::types::message::{EditAttribute, MessageInfo};
use whatsapp_rust::{Client, InboundDurabilityHook, Jid, Server, async_trait};

/// Events per commit, when that many wait.
const PER_COMMIT: usize = 256;
/// The wait after something couldn't be stored, perhaps because the disk is full.
const RETRY: Duration = Duration::from_secs(30);

pub(crate) struct Ingest {
    store: Arc<Store>,
    /// The user's IDs, as far as the store knows them.
    me: Mutex<Ids>,
    /// The folder whose kept names wait for the account to be known (`names.rs`).
    names: Mutex<Option<PathBuf>>,
    /// The newest revision on the disk. Whoever shows data reads what changed since the revision
    /// they have (REL-INGEST-06).
    committed: watch::Sender<i64>,
    /// The larger pictures of links the user sent, until they go (`links::Picture`, D2 test).
    link_pictures: Mutex<std::collections::HashMap<i64, super::links::Picture>>,
    /// Messages from others that came live, by batch once committed, for notifications (D5a).
    arrived: mpsc::UnboundedSender<Vec<Arrived>>,
    /// Their other end, until the session takes it.
    arrivals: Mutex<Option<mpsc::UnboundedReceiver<Vec<Arrived>>>>,
    /// The phone's answers to requests for older messages (E3): saved, then stored.
    older: broadcast::Sender<OlderNews>,
}

/// What a request for older messages (E3) waits for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum OlderNews {
    /// An answer from the phone was saved, with the request it answers when the phone says.
    Came(Option<String>),
    /// What an answer stored for a chat.
    Stored(history::Older),
}

/// What the library calls before it confirms a message to WhatsApp.
pub(crate) struct Hook(pub(crate) Arc<Ingest>);

/// Takes the library's events without making it wait.
pub(crate) struct Inbox(mpsc::UnboundedSender<Arc<Event>>);

impl EventHandler for Inbox {
    fn handle_event(&self, event: Arc<Event>) {
        // The hook has stored these already.
        if !matches!(&*event, Event::Messages(batch) if batch.hook_committed) {
            let _ = self.0.send(event);
        }
    }

    fn interest(&self) -> EventInterest {
        EventInterest::of(&[
            EventKind::Messages,
            EventKind::UndecryptableMessage,
            EventKind::Receipt,
            EventKind::ServerAck,
            EventKind::HistorySync,
            EventKind::PinUpdate,
            EventKind::MuteUpdate,
            EventKind::ArchiveUpdate,
            EventKind::LockChatUpdate,
            EventKind::StarUpdate,
            EventKind::MarkChatAsReadUpdate,
            EventKind::DeleteMessageForMeUpdate,
            EventKind::ClearChatUpdate,
            EventKind::DeleteChatUpdate,
            EventKind::ContactUpdate,
            EventKind::ContactRemoved,
            EventKind::ContactNumberChanged,
            EventKind::BusinessStatusUpdate,
            EventKind::SelfPushNameUpdated,
            EventKind::PictureUpdate,
            EventKind::GroupUpdate,
            EventKind::LabelEditUpdate,
            EventKind::LabelAssociationUpdate,
            EventKind::MessageLabelAssociationUpdate,
            EventKind::IncomingCall,
            EventKind::MissedCall,
            EventKind::UserStatusMuteUpdate,
            EventKind::QuickReplyUpdate,
            EventKind::FavoritesUpdate,
            EventKind::CallLogSync,
            EventKind::AppStateApplied,
            EventKind::AppStateSyncFailed,
            EventKind::UnarchiveChatsUpdate,
        ])
    }
}

#[async_trait]
impl InboundDurabilityHook for Hook {
    async fn on_messages(&self, client: Arc<Client>, messages: &[InboundMessage]) -> whatsapp_rust::anyhow::Result<()> {
        let me = Ids::of([client.pn(), client.lid()].iter().flatten());
        let mut messages = messages.to_vec();
        for message in &mut messages {
            name_recipient(&client, message).await;
        }
        Ok(self.0.messages(me, messages).await?)
    }
}

/// The library gives the user's own message from another device with only one ID of the recipient,
/// but its receipts come under the other one. Without both, the recipient would have two chats.
async fn name_recipient(client: &Client, message: &mut InboundMessage) {
    let source = &message.info.source;
    if !source.is_from_me || source.is_group || source.recipient_alt.is_some() {
        return;
    }
    if let Ok(Some(ids)) = client.get_lid_pn_entry(&source.chat).await {
        let other = if source.chat.is_lid() { Jid::pn(&*ids.phone_number) } else { Jid::lid(&*ids.lid) };
        Arc::make_mut(&mut message.info).source.recipient_alt = Some(other);
    }
}

/// Larger link pictures waiting at once (each at most `links::MAX_PICTURE`).
const KEPT_LINK_PICTURES: usize = 16;

impl Ingest {
    pub(crate) fn new(store: Arc<Store>) -> Self {
        let (arrived, arrivals) = mpsc::unbounded_channel();
        Self {
            store,
            me: Mutex::default(),
            names: Mutex::default(),
            committed: watch::Sender::new(0),
            link_pictures: Mutex::default(),
            arrived,
            arrivals: Mutex::new(Some(arrivals)),
            older: broadcast::channel(64).0,
        }
    }

    /// The phone's answers to requests for older messages, from now on (E3).
    pub(crate) fn older(&self) -> broadcast::Receiver<OlderNews> {
        self.older.subscribe()
    }

    /// An answer to a request for older messages was saved, once committed.
    fn tell_came(&self, event: &Event) {
        if let Event::HistorySync(chunk) = event
            && i64::from(chunk.sync_type()) == history::ON_DEMAND
        {
            let _ = self.older.send(OlderNews::Came(chunk.peer_data_request_session_id().map(str::to_owned)));
        }
    }

    /// The messages from others that came live and are stored, one batch at a time (D5a). Only the
    /// first caller gets them.
    pub(crate) fn arrivals(&self) -> Option<mpsc::UnboundedReceiver<Vec<Arrived>>> {
        self.arrivals.lock().unwrap_or_else(PoisonError::into_inner).take()
    }

    /// Hands on what a committed batch stored live. Nobody may listen: then it goes nowhere.
    fn tell_arrived(&self, ids: Vec<Arrived>) {
        if !ids.is_empty() {
            let _ = self.arrived.send(ids);
        }
    }

    pub(crate) fn committed(&self) -> watch::Receiver<i64> {
        self.committed.subscribe()
    }

    /// Where the library's events go in, and where `run` takes them out.
    pub(crate) fn inbox() -> (Inbox, mpsc::UnboundedReceiver<Arc<Event>>) {
        let (send, receive) = mpsc::unbounded_channel();
        (Inbox(send), receive)
    }

    /// Stores events, and the history beside them, until the inbox closes or `stop`. Begins with the
    /// history that the last run didn't finish. What is in the inbox at `stop` is still stored.
    pub(crate) async fn run(&self, inbox: mpsc::UnboundedReceiver<Arc<Event>>, stop: watch::Receiver<bool>) {
        // What an older version couldn't show and this one can (plan-09 C4). A failure leaves them
        // as they were, for the next start.
        let _ = self.write(reread::texts).await;
        let (came, history) = watch::channel(());
        tokio::join!(self.take_events(inbox, came, stop.clone()), self.take_history(history, stop));
    }

    async fn take_events(
        &self,
        mut inbox: mpsc::UnboundedReceiver<Arc<Event>>,
        history: watch::Sender<()>,
        stop: watch::Receiver<bool>,
    ) {
        let mut events = Vec::new();
        loop {
            let count = tokio::select! {
                count = inbox.recv_many(&mut events, PER_COMMIT) => count,
                () = stopped(stop.clone()), if !inbox.is_closed() => {
                    inbox.close();
                    continue;
                }
            };
            if count == 0 {
                return;
            }
            let has_history = events.iter().any(|event| matches!(**event, Event::HistorySync(_)));
            self.events(std::mem::take(&mut events)).await;
            if has_history {
                history.send_replace(());
            }
        }
    }

    async fn take_history(&self, mut came: watch::Receiver<()>, stop: watch::Receiver<bool>) {
        // What was set aside, at each start: it stays in the store (C5).
        let _ = history::set_aside(&self.store).await;
        while !*stop.borrow() {
            let (committed, older) = (self.committed.clone(), self.older.clone());
            let stored = history::store_next(&self.store, stop.clone(), move |rev, answers| {
                tell(&committed, rev);
                for answer in answers {
                    let _ = older.send(OlderNews::Stored(answer));
                }
            })
            .await;
            let came = came.changed();
            let closed = match stored {
                Ok(true) => false,
                Ok(false) => came.await.is_err(),
                // The chunk is still there. Perhaps the disk was full.
                Err(_) => matches!(tokio::time::timeout(RETRY, came).await, Ok(Err(_))),
            };
            if closed {
                return;
            }
        }
    }

    /// Stores received messages. `Ok` means that every one of them is on the disk.
    pub(crate) async fn messages(&self, me: Ids, messages: Vec<InboundMessage>) -> Result<(), StoreError> {
        self.learn_me(me).await?;
        let batch = messages.clone();
        let stored = self.write(move |b| {
            batch.iter().try_for_each(|message| received(b, message))?;
            // One that ended before it came (late, or after an undone keep) is never shown (`ending.rs`).
            ending::remove_ended(b)?;
            Ok(b.take_arrived())
        }).await;
        if stored.is_ok() || messages.len() == 1 {
            return stored.map(|ids| self.tell_arrived(ids));
        }
        // Perhaps only one of them can't be stored. This saves the others; WhatsApp sends the whole
        // batch again, and finds them here.
        let mut result = Ok(());
        for message in messages {
            let one = self.write(move |b| {
                received(b, &message)?;
                ending::remove_ended(b)?;
                Ok(b.take_arrived())
            }).await;
            result = one.map(|ids| self.tell_arrived(ids)).and(result);
        }
        result
    }

    async fn events(&self, events: Vec<Arc<Event>>) {
        let batch = events.clone();
        let all = self.write(move |b| {
            batch.iter().try_for_each(|event| happened(b, event))?;
            Ok(b.take_arrived())
        });
        if let Ok(ids) = all.await {
            events.iter().for_each(|event| self.tell_came(event));
            return self.tell_arrived(ids);
        }
        for event in events {
            loop {
                let written = event.clone();
                let one = self.write(move |b| {
                    happened(b, &written)?;
                    Ok(b.take_arrived())
                });
                match one.await {
                    Ok(ids) => {
                        self.tell_came(&event);
                        self.tell_arrived(ids);
                        break;
                    }
                    // Nobody sends an event again, history least of all. It waits here, and the
                    // ones behind it in the inbox.
                    Err(error) if error.can_pass() => tokio::time::sleep(RETRY).await,
                    Err(_) => {
                        let count = |b: &mut Batch| {
                            b.count("events_failed");
                            Ok(())
                        };
                        let _ = self.write(count).await;
                        break;
                    }
                }
            }
        }
    }

    /// The names kept in `folder` before "Link again" are given to the account once it is known.
    pub(crate) fn restore_names_from(&self, folder: PathBuf) {
        *self.names.lock().unwrap_or_else(PoisonError::into_inner) = Some(folder);
    }

    async fn learn_me(&self, me: Ids) -> Result<(), StoreError> {
        let known = || self.me.lock().unwrap_or_else(PoisonError::into_inner);
        if me.is_empty() || *known() == me {
            return Ok(());
        }
        let ids = me.clone();
        self.write(move |b| identity::set_me(b, &ids)).await?;
        let waiting = self.names.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(folder) = waiting {
            super::names::restore(self, folder, &me).await;
        }
        *known() = me;
        Ok(())
    }

    /// Runs `work` as one batch, and tells those who wait for changes.
    pub(crate) async fn write<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Batch) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError> {
        let (result, rev) = batch::write(&self.store, now_ms(), work).await?;
        tell(&self.committed, rev);
        Ok(result)
    }

    /// Keeps message `id`'s larger link picture until it goes; at most `KEPT_LINK_PICTURES` wait,
    /// the rest go with their small one.
    pub(crate) fn keep_link_picture(&self, id: i64, picture: super::links::Picture) {
        let mut kept = self.link_pictures.lock().unwrap_or_else(PoisonError::into_inner);
        if kept.len() < KEPT_LINK_PICTURES {
            kept.insert(id, picture);
        }
    }

    /// Message `id`'s larger link picture, if it waits.
    pub(crate) fn link_picture(&self, id: i64) -> Option<super::links::Picture> {
        self.link_pictures.lock().unwrap_or_else(PoisonError::into_inner).get(&id).cloned()
    }

    /// Message `id` went, or was deleted: its picture isn't needed any more.
    pub(crate) fn drop_link_picture(&self, id: i64) {
        self.link_pictures.lock().unwrap_or_else(PoisonError::into_inner).remove(&id);
    }

    pub(crate) fn store(&self) -> &Arc<Store> {
        &self.store
    }
}

/// Waits until `stop` is true. Never ends if nobody can say it any more.
pub(crate) async fn stopped(mut stop: watch::Receiver<bool>) {
    if stop.wait_for(|stop| *stop).await.is_err() {
        std::future::pending::<()>().await;
    }
}

fn tell(committed: &watch::Sender<i64>, rev: i64) {
    committed.send_if_modified(|newest| {
        let newer = rev > *newest;
        *newest = rev.max(*newest);
        newer
    });
}

/// This PC's clock: when something happened here, never a message's time (REL-TIME-01).
pub(crate) fn now_ms() -> i64 {
    whatsapp_rust::chrono::Utc::now().timestamp_millis()
}

fn received(b: &mut Batch, message: &InboundMessage) -> Result<(), StoreError> {
    let info = &message.info;
    b.count(if info.is_offline { "received_offline" } else { "received_live" });
    let content = content::read(&message.message);
    if let Content::Nothing(name) = content {
        b.count(name);
        // Every message brings its sender's name, also one with nothing to show, such as the keys a
        // group member sends first (C2 test: group senders showed as numbers).
        if !info.source.is_from_me && info.source.chat.server != Server::Newsletter {
            let ids = Ids::of([&info.source.sender].into_iter().chain(&info.source.sender_alt));
            if let Some(sender) = identity::person(b, &ids)? {
                learn_names(b, sender, info)?;
            }
        }
        return Ok(());
    }
    let Some(mut arrival) = arrival(b, info)? else { return Ok(()) };
    if !content::is_id(arrival.wa_id) {
        b.count("skipped_without_id");
        return Ok(());
    }
    b.count(content.reason());
    // The library reads the timer inside the envelopes it knows; this core opens a few more (an album's
    // photos, a group mention). Counted, to see how often only this one finds it.
    let library = message.ephemeral_expiration.filter(|&seconds| seconds > 0);
    if library.is_none() && content.expiration().is_some() {
        b.count("timer_found_here");
    }
    if let Some(seconds) = library.or_else(|| content.expiration()) {
        arrival.expires_ms = arrival.ts_ms + i64::from(seconds) * 1000;
        b.count(if info.source.is_from_me { "timer_mine" } else { "timer_theirs" });
    }
    let (chat, wa_id) = (arrival.chat, arrival.wa_id);
    messages::apply(b, &arrival, content)?;
    // The user's own group message, sent on the phone: who it went to (D3).
    if info.source.is_from_me && info.source.is_group {
        receipts::keep_recipients(b, chat, wa_id)?;
    }
    Ok(())
}

/// Every message that comes is counted once as `received_live`, `received_offline` or `undecryptable`,
/// and once under one of these: what it was, or why nothing was kept (C5 test: "nothing is dropped
/// unseen" holds only when the two sums agree, per day). The other counters say what a message did,
/// and one message can do several things.
pub(crate) const REASONS: &[&str] = &[
    "got_message",
    "got_edit",
    "got_delete",
    "got_reaction",
    "got_hd_copy",
    "got_timer",
    "got_placeholder",
    "undecryptable_hidden",
    "skipped_without_id",
    "skipped_status_or_channel",
    "skipped_without_sender",
    "skipped_empty",
    "unpinned",
    "later_encrypted_reaction",
    "later_poll_vote",
    "later_poll_option",
    "later_event_answer",
    "later_keep_in_chat",
    "got_keep",
    "album_headers",
    "protocol",
];

/// The messages that came, by the counters of one day.
pub(crate) const RECEIVED: &[&str] = &["received_live", "received_offline", "undecryptable"];

/// The names WhatsApp sent with a message: the one the sender chose, and a business's checked one.
fn learn_names(b: &mut Batch, sender: i64, info: &MessageInfo) -> Result<(), StoreError> {
    if let Some(name) = info.verified_name.as_ref().and_then(|verified| verified.name.as_deref()) {
        identity::set_name(b, sender, Name::Verified, Some(name))?;
        // Only a live message says how far WhatsApp checked the name (UX-CHAT-61); history doesn't.
        // One without the level says nothing either way.
        if let Some(level) = info.verified_level.as_deref() {
            identity::set_verified(b, sender, level)?;
        }
    }
    if !info.push_name.is_empty() {
        identity::set_name(b, sender, Name::Push, Some(&info.push_name))?;
    }
    Ok(())
}

/// A message's chat, sender and time. `None` for status updates and channels.
fn arrival<'a>(b: &mut Batch, info: &'a MessageInfo) -> Result<Option<Arrival<'a>>, StoreError> {
    let source = &info.source;
    let alt = if source.is_from_me { &source.recipient_alt } else { &source.sender_alt };
    let Some(chat) = identity::chat(b, &source.chat, alt.as_ref().filter(|_| !source.is_group))? else {
        b.count("skipped_status_or_channel");
        return Ok(None);
    };
    let sender = if source.is_from_me {
        ME
    } else {
        let Some(sender) = identity::person(b, &Ids::of([&source.sender].into_iter().chain(&source.sender_alt)))? else {
            b.count("skipped_without_sender");
            return Ok(None);
        };
        sender
    };
    if sender != ME {
        learn_names(b, sender, info)?;
    }
    // In the chat with themselves the user has read it already, as the phone shows (C2 test).
    let ack = match source.is_from_me {
        false => 0,
        true if !source.is_group && identity::peer(b, chat)? == Some(ME) => receipts::READ,
        true => receipts::SENT,
    };
    Ok(Some(Arrival {
        chat,
        sender,
        wa_id: &info.id,
        ts_ms: info.timestamp.timestamp_millis().max(0),
        ack,
        starred: false,
        expires_ms: 0,
        by_admin: source.is_group && info.edit == EditAttribute::AdminRevoke,
        live: !source.is_from_me,
    }))
}

fn undecryptable(b: &mut Batch, message: &UndecryptableMessage) -> Result<(), StoreError> {
    b.count("undecryptable");
    // The sender's app said that nobody would miss it, for example a reaction.
    if message.decrypt_fail_mode == DecryptFailMode::Hide {
        b.count("undecryptable_hidden");
        return Ok(());
    }
    // A placeholder isn't notified: the message itself comes later, or never (UX-NOTIF-07).
    let Some(arrival) = arrival(b, &message.info)?.map(|arrival| Arrival { live: false, ..arrival }) else { return Ok(()) };
    if !content::is_id(arrival.wa_id) {
        b.count("skipped_without_id");
        return Ok(());
    }
    b.count("got_placeholder");
    let kind = match message.unavailable_type {
        UnavailableType::ViewOnce => Kind::ViewOnce,
        _ => Kind::Undecryptable,
    };
    messages::apply(b, &arrival, Content::Message(Body::of(kind)))
}

fn happened(b: &mut Batch, event: &Event) -> Result<(), StoreError> {
    if app_state::apply(b, event)? {
        return Ok(());
    }
    match event {
        // Those that don't come through the hook: messages the phone sent again.
        Event::Messages(messages) => messages.iter().try_for_each(|message| received(b, message))?,
        Event::UndecryptableMessage(message) => undecryptable(b, message)?,
        Event::Receipt(receipt) => receipts::receipt(b, receipt)?,
        Event::ServerAck(ack) => receipts::server_ack(b, ack)?,
        Event::HistorySync(chunk) => history::save(b, chunk)?,
        Event::AppStateApplied(page) => app_state::page_applied(b, page)?,
        Event::AppStateSyncFailed(failed) => app_state::failed(b, failed)?,
        Event::GroupUpdate(update) => groups::update(b, update)?,
        Event::ContactNumberChanged(e) => {
            let old = Ids::of([&e.old_jid].into_iter().chain(&e.old_lid));
            identity::number_changed(b, &old, &Ids::of([&e.new_jid].into_iter().chain(&e.new_lid)))?;
        }
        Event::BusinessStatusUpdate(e) => {
            let person = identity::person(b, &Ids::of([e.target_jid.as_ref().unwrap_or(&e.jid)]))?;
            if let Some(person) = person {
                let removed = matches!(e.update_type, BusinessUpdateType::RemovedAsBusiness);
                identity::business_changed(b, person, removed, e.verified_name.as_deref())?;
            }
        }
        Event::SelfPushNameUpdated(e) => identity::set_name(b, ME, Name::Push, Some(&e.new_name))?,
        Event::PictureUpdate(e) => picture(b, &e.jid, e.picture_id.as_deref().filter(|_| !e.removed))?,
        // Known and not kept yet. Counted, so that nothing is dropped unseen (REL-STATE-02).
        Event::LabelEditUpdate(_) | Event::LabelAssociationUpdate(_) | Event::MessageLabelAssociationUpdate(_) => {
            b.count("later_labels");
        }
        Event::IncomingCall(call) => calls::incoming(b, call)?,
        Event::MissedCall(call) => calls::missed(b, call)?,
        Event::CallLogSync(sync) => calls::logged(b, sync)?,
        _ => b.count("later_others"),
    }
    Ok(())
}

fn picture(b: &mut Batch, jid: &Jid, picture: Option<&str>) -> Result<(), StoreError> {
    if let Some(person) = identity::person(b, &Ids::of([jid]))? {
        sql!(b.c, "UPDATE person SET avatar_id = ?, rev = ? WHERE person_id = ?", picture, b.rev, person)?;
        crate::engine::media::pictures::changed(b, crate::engine::media::pictures::PERSON, person)?;
        if let Some(chat) = identity::chat_of(b, person)? {
            b.touch(chat);
        }
    } else if let Some(chat) = identity::chat(b, jid, None)? {
        sql!(b.c, "UPDATE chat SET avatar_id = ? WHERE chat_id = ?", picture, chat)?;
        crate::engine::media::pictures::changed(b, crate::engine::media::pictures::GROUP, chat)?;
        b.touch(chat);
    }
    Ok(())
}
