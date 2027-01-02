//! One linked WhatsApp account: the library's client, the store, and what runs between them. It has
//! no globals, so a second account is a second `Session` (plan-09).

mod bots;
mod tallies;
mod device_store;
mod changing;
mod chat_changing;
#[cfg(test)]
mod chat_changing_tests;
#[cfg(test)]
mod changing_tests;
mod reading;
#[cfg(test)]
mod inspect;

#[cfg(test)]
mod inspect_c7;
#[cfg(test)]
mod inspect_d2;
#[cfg(test)]
mod inspect_dm;
#[cfg(test)]
mod inspect_d2b;
#[cfg(test)]
mod inspect_d4;
#[cfg(test)]
mod inspect_d3;
#[cfg(test)]
mod inspect_d4b;
#[cfg(test)]
mod inspect_pii;
#[cfg(test)]
mod inspect_pins;
#[cfg(test)]
mod inspect_d10;
#[cfg(test)]
mod inspect_d11;
#[cfg(test)]
mod inspect_d12;
#[cfg(test)]
mod inspect_d13;
#[cfg(test)]
mod inspect_e1;
#[cfg(test)]
mod inspect_d15;
#[cfg(test)]
mod inspect_e2;
#[cfg(test)]
mod inspect_e3;
#[cfg(test)]
mod inspect_e4;
pub(crate) mod location;
#[cfg(test)]
mod location_tests;
mod members;
#[cfg(test)]
mod members_tests;
mod network;
mod notices;
pub(crate) mod older;
#[cfg(test)]
mod older_tests;
mod presence;
#[cfg(test)]
mod presence_tests;
mod privacy;
#[cfg(test)]
mod privacy_tests;
#[cfg(test)]
mod reading_tests;
mod reconnect;
mod retrying;
mod ringing;
mod recover;
mod sending;
mod sending_media;
#[cfg(test)]
mod sending_tests;
pub(crate) mod uploading;
#[cfg(test)]
mod uploading_tests;
mod status;
#[cfg(test)]
pub(crate) mod tests;
#[cfg(test)]
mod trial;
pub(crate) mod typing;
#[cfg(test)]
mod typing_tests;

use super::ingest::{Hook, Ingest};
use super::media::pictures::Pictures;
use super::media::{Downloads, FOLDER_LIMIT, Outcome};
use super::query::messages::Place;
use super::store::{Key, Store, StoreError};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
pub(crate) use status::{End, Phase, Status};
#[cfg(test)]
pub(crate) use status::Logout;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::timeout;
use whatsapp_rust::bot::{Bot, BotHandle};
use whatsapp_rust::http::{HttpClient, UreqHttpClient};
use whatsapp_rust::transport::{TokioWebSocketTransportFactory, TransportFactory};
use whatsapp_rust::types::events::{Event, EventHandler, EventInterest, EventKind};
use whatsapp_rust::wacore::iq::abprops::web::{
    DEFAULT_AUDIO_LIMIT_MB, DEFAULT_MEDIA_LIMIT_MB, DEFAULT_VIDEO_LIMIT_MB,
};
use whatsapp_rust::wacore::store::device::{DevicePropsOverride, default_history_sync_config};
use whatsapp_rust::waproto::whatsapp::device_props::{HistorySyncConfig, PlatformType};
use whatsapp_rust::PresencePolicy;

/// The files of an account, in its folder.
pub(crate) const DATABASE: &str = "whatsapp_data.db";
/// The library's. The old core has the same one, so a change of the core needs no new linking.
pub(crate) const DEVICE_DATABASE: &str = "whatsapp_session.db";
pub(crate) const KEY_FILE: &str = "keys/db.key.dpapi";

/// How long the app waits for each step when it closes. Whatever isn't done then comes again after
/// the next start, as after a crash.
const CLOSING: Duration = Duration::from_secs(10);

#[derive(Debug)]
pub(crate) enum SessionError {
    Store(StoreError),
    /// The library couldn't open its database or start. Its own text can have content (SEC-LOG-01).
    Library,
}

impl std::fmt::Display for SessionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Store(error) => error.fmt(f),
            Self::Library => f.write_str("the WhatsApp library couldn't start"),
        }
    }
}

impl std::error::Error for SessionError {}

impl From<StoreError> for SessionError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

/// The way to WhatsApp. The tests have one that leads nowhere.
pub(crate) struct Network<T, H> {
    sockets: T,
    http: H,
}

impl Network<TokioWebSocketTransportFactory, UreqHttpClient> {
    pub(crate) fn real() -> Self {
        Self { sockets: TokioWebSocketTransportFactory::new(), http: UreqHttpClient::new() }
    }
}

pub(crate) struct Session {
    store: Arc<Store>,
    ingest: Arc<Ingest>,
    bot: BotHandle,
    status: watch::Receiver<Status>,
    /// The status's other end, for what the library doesn't report (`network`).
    connection: Arc<watch::Sender<Status>>,
    signals: Arc<reconnect::Signals>,
    /// Received files (stage C3a).
    media: Arc<Downloads>,
    pictures: Arc<Pictures>,
    /// Who did old group changes, asked when such a group is opened.
    notices: notices::Notices,
    /// Who types now, held in memory only (D2).
    typing: Arc<typing::Typing>,
    /// Whether the user is at the window, and their open chat (D2, `presence.rs`).
    wanted: Arc<watch::Sender<presence::Wanted>>,
    /// WhatsApp's own times for edits (D2b).
    limits: Arc<changing::Limits>,
    /// WhatsApp's limits on requests for older messages (E3).
    older: Arc<older::Limits>,
    /// The account's folder for encrypted files on their way (D4b, `uploading.rs`).
    outgoing: PathBuf,
    /// Puts what the library brings into the store.
    storing: Task,
    /// Reconnecting, and asking for what is missing.
    helping: Task,
}

impl Session {
    /// Opens the account in `folder`, or makes a new one, and connects. `entropy` binds the key to
    /// this app (SEC-DATA-07).
    pub(crate) async fn start(
        folder: &Path,
        entropy: &[u8],
        network: Network<impl TransportFactory + 'static, impl HttpClient + 'static>,
    ) -> Result<Self, SessionError> {
        let device_database = folder.join(DEVICE_DATABASE);
        let (key_file, database, entropy) = (folder.join(KEY_FILE), folder.join(DATABASE), entropy.to_vec());
        let device = device_database.clone();
        let opening = tokio::task::spawn_blocking(move || {
            let key = Key::load_or_create(&key_file, &[&database, &device], &entropy)?;
            Ok::<_, StoreError>((Store::open(&database, key.clone())?, key))
        });
        let (store, key) = opening.await.map_err(|_| StoreError::Stopped)??;
        let store = Arc::new(store);
        let library = Arc::new(device_store::open(&device_database, key).await?);
        let ingest = Arc::new(Ingest::new(store.clone()));
        if folder.join(super::names::FILE).exists() {
            ingest.restore_names_from(folder.to_owned());
        }
        recover::compare(&ingest, &*library).await?;
        // No chat is open yet: drafts typed before People closed show in the list (D2).
        ingest.write(super::sends::list_left_drafts).await?;
        // Messages that ended while People was closed go before the app reads anything.
        ingest.write(super::ingest::ending::remove_ended).await?;

        let (inbox, events) = Ingest::inbox();
        let typing = Arc::new(typing::Typing::default());
        let wanted = Arc::new(watch::Sender::new(presence::Wanted::default()));
        let (send_status, status) = watch::channel(Status::START);
        let connection = Arc::new(send_status);
        let signals = Arc::new(reconnect::Signals::default());
        let bot = Bot::builder()
            .with_backend_arc(library)
            .with_transport_factory(network.sockets)
            .with_http_client(network.http)
            .with_device_props(device_props())
            .with_watched_ab_props([DEFAULT_MEDIA_LIMIT_MB, DEFAULT_VIDEO_LIMIT_MB, DEFAULT_AUDIO_LIMIT_MB, changing::WATCHED[0], changing::WATCHED[1], changing::WATCHED[2]])
            // A PC that is on doesn't mean that the user is there. The app will say when they are
            // (SEC-PRIV-02); on its own the library would show them as online all the time.
            .with_presence_policy(PresencePolicy::Manual)
            .with_inbound_durability_hook(Hook(ingest.clone()))
            .with_event_handler(inbox)
            .with_event_handler(typing::TypingEvents(typing.clone()))
            .with_event_handler(ConnectionEvents { status: connection.clone(), signals: signals.clone() })
            .build()
            .await
            .map_err(|_| SessionError::Library)?;

        let mut storing = Task::default();
        let (to, stop) = (ingest.clone(), storing.stop.subscribe());
        storing.running.spawn(async move { to.run(events, stop).await });
        let mut helping = Task::default();
        let (client, stop) = (Arc::downgrade(&bot.client()), helping.stop.subscribe());
        helping.running.spawn(reconnect::keep_connected(client, signals.clone(), stop));
        let (to, client) = (ingest.clone(), bot.client());
        let (connected, stop) = (status.clone(), helping.stop.subscribe());
        helping.running.spawn(async move { recover::keep_complete(&to, &*client, connected, stop).await });
        let (to, client) = (ingest.clone(), bot.client());
        let (connected, stop) = (status.clone(), helping.stop.subscribe());
        helping.running.spawn(async move { reading::keep_sending(&to, &*client, connected, stop).await });
        let (to, client) = (ingest.clone(), bot.client());
        let (connected, stop) = (status.clone(), helping.stop.subscribe());
        helping.running.spawn(async move { sending::keep_sending(&to, &*client, connected, stop).await });
        let (to, client) = (ingest.clone(), bot.client());
        let (connected, stop) = (status.clone(), helping.stop.subscribe());
        helping.running.spawn(async move { changing::keep_changing(&to, &*client, connected, stop).await });
        let (to, client) = (ingest.clone(), bot.client());
        let (connected, stop) = (status.clone(), helping.stop.subscribe());
        helping.running.spawn(async move { chat_changing::keep_changing(&to, &*client, connected, stop).await });
        let limits = Arc::new(changing::Limits::default());
        let (kept, client) = (limits.clone(), bot.client());
        let (connected, stop) = (status.clone(), helping.stop.subscribe());
        helping.running.spawn(async move { kept.keep_fresh(&client, connected, stop).await });
        let (to, client) = (ingest.clone(), bot.client());
        let (connected, stop) = (status.clone(), helping.stop.subscribe());
        helping.running.spawn(async move { privacy::keep_in_step(&to, &*client, connected, stop).await });
        let (to, connected, stop) = (ingest.clone(), status.clone(), helping.stop.subscribe());
        helping.running.spawn(async move { ringing::settle(&to, connected, stop).await });
        let (heard, connected, stop) = (typing.clone(), status.clone(), helping.stop.subscribe());
        helping.running.spawn(async move { heard.keep_fresh(connected, stop).await });
        let (to, client, connected) = (ingest.clone(), bot.client(), status.clone());
        let (asked, stop) = (wanted.subscribe(), helping.stop.subscribe());
        helping.running.spawn(async move { presence::keep_in_step(&to, &*client, connected, asked, stop).await });
        let to = ingest.clone();
        helping.running.spawn(async move { bots::link_default(&to).await });
        let (to, connected, stop) = (ingest.clone(), status.clone(), helping.stop.subscribe());
        helping.running.spawn(async move { tallies::keep_logging(&to, connected, stop).await });
        let media = Arc::new(Downloads::new(ingest.clone(), Box::new(Arc::downgrade(&bot.client())), FOLDER_LIMIT));
        let (to, files, stop) = (ingest.clone(), media.clone(), helping.stop.subscribe());
        helping.running.spawn(async move {
            let removed = || {
                let files = files.clone();
                tokio::spawn(async move { files.remove_left().await });
            };
            super::ingest::ending::keep_removing(&to, removed, stop).await
        });
        // Photos and videos whose preparing a quit cut off: nothing of them was kept (`outgoing::PREPARING`).
        // Before the first send of this run can store one.
        if ingest.write(super::outgoing::drop_unprepared).await.is_err() {
            crate::bridge_log(crate::BRIDGE_LOG_INFO, "uploading: files whose preparing was cut off couldn't be dropped");
        }
        let outgoing = folder.join(uploading::FOLDER);
        let uploader: Arc<dyn uploading::Uploader> = Arc::new(Arc::downgrade(&bot.client()));
        let (to, connected, stop, files, out) = (ingest.clone(), status.clone(), helping.stop.subscribe(), media.clone(), outgoing.clone());
        helping.running.spawn(uploading::keep_uploading(to, uploader, connected, stop, out, files));
        let pictures = Arc::new(Pictures::new(ingest.clone(), Box::new(Arc::downgrade(&bot.client())), Some(status.clone())));
        let notices = notices::Notices::new(ingest.clone(), Arc::downgrade(&bot.client()), status.clone());
        Ok(Self { store, ingest, bot: bot.spawn(), status, connection, signals, media, pictures, notices, typing, wanted, limits, older: Arc::default(), outgoing, storing, helping })
    }

    pub(crate) fn status(&self) -> watch::Receiver<Status> {
        self.status.clone()
    }

    #[cfg(test)]
    pub(crate) fn ingest(&self) -> &Arc<Ingest> {
        &self.ingest
    }

    /// What the app reads from.
    pub(crate) fn store(&self) -> Arc<Store> {
        self.store.clone()
    }

    /// The store's newest revision, whenever it changes.
    pub(crate) fn committed(&self) -> watch::Receiver<i64> {
        self.ingest.committed()
    }

    /// The messages from others that came live, by batch (D5a). Only the first caller gets them.
    pub(crate) fn arrivals(&self) -> Option<tokio::sync::mpsc::UnboundedReceiver<Vec<crate::engine::batch::Arrived>>> {
        self.ingest.arrivals()
    }

    /// The user read `chat` up to `to` on this PC. The receipts go when the connection is up.
    /// `false`: it was read that far already.
    pub(crate) fn mark_read(
        &self,
        chat: i64,
        to: Place,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send + 'static {
        let ingest = self.ingest.clone();
        async move { ingest.write(move |b| super::outbox::mark_read(b, chat, to)).await }
    }


    /// The user sent `text` in `chat`: stored at once with a new WhatsApp ID, then sent while the
    /// connection is up (plan D1). Returns the message's ID, or why it wasn't stored.
    pub(crate) fn send_text(
        &self,
        chat: i64,
        text: String,
        quoted: Option<i64>,
        link: Option<super::links::Link>,
    ) -> impl Future<Output = Result<Result<i64, super::sends::Refused>, StoreError>> + Send + 'static {
        let (ingest, wa_id) = (self.ingest.clone(), self.bot.client().generate_message_id());
        async move {
            let picture = link.as_ref().and_then(|link| link.picture.clone());
            let stored = ingest.write(move |b| super::sends::send_text_with(b, chat, &wa_id, &text, quoted, link.as_ref())).await;
            if let (Ok(Ok(id)), Some(picture)) = (&stored, picture) {
                ingest.keep_link_picture(*id, picture);
            }
            stored
        }
    }

    /// The user forwarded message `msg` to `chats` (D5c): a new message in each, stored at once and
    /// sent while the connection is up (`forward.rs`).
    pub(crate) fn forward(
        &self,
        msg: i64,
        chats: Vec<i64>,
    ) -> impl Future<Output = Result<Result<Vec<(i64, Result<i64, super::sends::Refused>)>, super::forward::NotForwarded>, StoreError>> + Send + 'static {
        let client = self.bot.client();
        let wa_ids: Vec<String> = chats.iter().map(|_| client.generate_message_id()).collect();
        let ingest = self.ingest.clone();
        async move { ingest.write(move |b| super::forward::forward(b, msg, &chats, &wa_ids)).await }
    }

    /// "Add to group" (D6): the person known by `jid` (a phone number's) into group `chat`, which the
    /// user is an admin of, while connected (`members.rs`).
    pub(crate) fn add_member(&self, chat: i64, jid: String) -> impl Future<Output = Result<super::members::Added, StoreError>> + Send + 'static {
        let (ingest, client, status) = (self.ingest.clone(), self.bot.client(), self.status.clone());
        async move { members::add(&ingest, &*client, &status, chat, jid).await }
    }

    /// Older messages for chat `chat` from the phone, on the user's click (E3, `older.rs`).
    pub(crate) fn request_older(&self, chat: i64) -> impl Future<Output = Result<older::Answer, StoreError>> + Send + 'static {
        let (ingest, client, status, limits) = (self.ingest.clone(), self.bot.client(), self.status.clone(), self.older.clone());
        async move { older::request(&ingest, &client, &status, &limits, chat).await }
    }

    /// Whether the person known by `jid` is in group `chat` now: "Add to group" shows only when not (D6).
    pub(crate) fn is_member(&self, chat: i64, jid: String) -> impl Future<Output = Result<bool, StoreError>> + Send + 'static {
        let ingest = self.ingest.clone();
        async move { ingest.store().read(move |c| super::members::is_member(c, chat, &jid)).await }
    }

    /// The user sent a file in `chat` (D4b): copied, encrypted and stored at once with a new WhatsApp
    /// ID, then uploaded and sent while the connection is up. Returns the message's ID.
    pub(crate) fn send_media(&self, chat: i64, request: uploading::Request) -> impl Future<Output = Result<i64, uploading::NotStored>> + Send + 'static {
        let (ingest, client, media, outgoing) = (self.ingest.clone(), self.bot.client(), self.media.clone(), self.outgoing.clone());
        let ids = (client.generate_message_id(), client.generate_message_id());
        async move {
            media.remember(&request.folder);
            let limits = crate::media_limits(Some(&client)).await;
            uploading::store_file(&ingest, chat, ids, request, &outgoing, limits).await
        }
    }

    /// A photo or video the user sent in `chat`, stored at once with a new WhatsApp ID while the app makes
    /// its copies (`uploading::reserve`; d9 test: the bubble took about 3 s). Returns the message's ID.
    pub(crate) fn start_media(&self, chat: i64, request: uploading::Request) -> impl Future<Output = Result<i64, uploading::NotStored>> + Send + 'static {
        let (ingest, media, wa_id) = (self.ingest.clone(), self.media.clone(), self.bot.client().generate_message_id());
        async move {
            media.remember(&request.folder);
            uploading::reserve(&ingest, chat, wa_id, request).await
        }
    }

    /// The file of message `id` that `start_media` stored: copied, encrypted and stored, then uploaded
    /// and sent while the connection is up. `false`: the user deleted it meanwhile.
    pub(crate) fn media_ready(&self, id: i64, request: uploading::Request) -> impl Future<Output = Result<bool, uploading::NotStored>> + Send + 'static {
        let (ingest, client, media, outgoing) = (self.ingest.clone(), self.bot.client(), self.media.clone(), self.outgoing.clone());
        let hd_wa_id = client.generate_message_id();
        async move {
            media.remember(&request.folder);
            let limits = crate::media_limits(Some(&client)).await;
            uploading::fill(&ingest, id, hd_wa_id, request, &outgoing, limits).await
        }
    }

    /// The HD copy of photo or video `id`, made after its message went on its way (31 Dec): copied,
    /// encrypted and kept, then uploaded and sent after the message's ack (`uploading::fill_hd`).
    /// `false`: the message can't take it any more.
    pub(crate) fn hd_ready(&self, id: i64, hd: uploading::HdRequest, folder: std::path::PathBuf) -> impl Future<Output = Result<bool, uploading::NotStored>> + Send + 'static {
        let (ingest, client, media, outgoing) = (self.ingest.clone(), self.bot.client(), self.media.clone(), self.outgoing.clone());
        let hd_wa_id = client.generate_message_id();
        async move {
            media.remember(&folder);
            let limits = crate::media_limits(Some(&client)).await;
            uploading::fill_hd(&ingest, id, hd_wa_id, hd, &folder, &outgoing, limits).await
        }
    }

    /// A new album of `images` photos and `videos` videos in `chat` (D4b): its header's WhatsApp ID,
    /// which each of its files names.
    pub(crate) fn new_album(
        &self,
        chat: i64,
        images: u32,
        videos: u32,
    ) -> impl Future<Output = Result<Result<String, super::sends::Refused>, StoreError>> + Send + 'static {
        let (ingest, wa_id) = (self.ingest.clone(), self.bot.client().generate_message_id());
        async move {
            let id = wa_id.clone();
            let stored = ingest.write(move |b| super::outgoing::new_album(b, chat, &id, images, videos)).await?;
            Ok(stored.map(|()| wa_id))
        }
    }

    /// The user's Cancel on file `id`'s upload (UX-CHAT-32): `Some(true)` it stopped, or never started
    /// and won't; `Some(false)` too late, the server has it and the message goes; `None` it wasn't a
    /// file on its way.
    pub(crate) fn cancel_upload(&self, id: i64) -> impl Future<Output = Result<Option<bool>, StoreError>> + Send + 'static {
        let ingest = self.ingest.clone();
        // Its HD copy stops with it; the photo's answer is the one that counts, unless only the HD
        // copy still went (the ring counts both).
        let hd = crate::uploads::cancel(&format!("{id}.hd"));
        let running = crate::uploads::cancel(&id.to_string());
        async move {
            match running {
                crate::uploads::CancelResult::Stopped => Ok(Some(true)),
                crate::uploads::CancelResult::TooLate => Ok(Some(false)),
                crate::uploads::CancelResult::NotRunning if hd == crate::uploads::CancelResult::Stopped => Ok(Some(true)),
                crate::uploads::CancelResult::NotRunning => {
                    let stopped = ingest.write(move |b| super::outgoing::cancel(b, id)).await?;
                    Ok(stopped.then_some(true))
                }
            }
        }
    }

    /// WhatsApp's size limits per kind of file, as `{"image", "video", "audio", "document"}` bytes
    /// (UX-CHAT-33): the server's once it has sent them, fallbacks before.
    pub(crate) fn media_limits(&self) -> impl Future<Output = String> + Send + 'static {
        let client = self.bot.client();
        async move { serde_json::to_string(&crate::media_limits(Some(&client)).await).unwrap_or_default() }
    }

    /// The user's "Try again" on message `id` that wasn't sent. `false`: it isn't such a message.
    pub(crate) fn try_again(&self, id: i64) -> impl Future<Output = Result<bool, StoreError>> + Send + 'static {
        let ingest = self.ingest.clone();
        async move { ingest.write(move |b| super::sends::try_again(b, id)).await }
    }

    /// The user's "Delete" on message `id` that wasn't sent. `false`: it isn't such a message.
    pub(crate) fn delete_unsent(&self, id: i64) -> impl Future<Output = Result<bool, StoreError>> + Send + 'static {
        let ingest = self.ingest.clone();
        async move {
            let deleted = ingest.write(move |b| super::sends::delete_unsent(b, id)).await;
            if matches!(deleted, Ok(true)) {
                ingest.drop_link_picture(id);
            }
            deleted
        }
    }

    /// The text the user left in `chat`'s box and the message it answers, kept for when it opens again
    /// (UX-CHAT-22); `leaving`: the list shows it now (`sends::save_draft`).
    pub(crate) fn save_draft(
        &self,
        chat: i64,
        text: String,
        quoted: Option<i64>,
        leaving: bool,
    ) -> impl Future<Output = Result<(), StoreError>> + Send + 'static {
        let ingest = self.ingest.clone();
        async move { ingest.write(move |b| super::sends::save_draft(b, chat, &text, quoted, leaving)).await }
    }

    /// The user played received voice note `id` here. The receipt goes when the connection is up.
    pub(crate) fn mark_played(&self, id: i64) -> impl Future<Output = Result<bool, StoreError>> + Send + 'static {
        let ingest = self.ingest.clone();
        async move { ingest.write(move |b| super::outbox::mark_played(b, id)).await }
    }

    /// Message `id`'s file in the media folder `folder`: there already, or once it has come.
    pub(crate) fn download(&self, id: i64, folder: PathBuf, again: bool) -> impl Future<Output = Outcome> + Send + 'static {
        let media = self.media.clone();
        async move { media.get(id, folder, again).await }
    }

    /// Message `id`'s larger preview (a link's or a document's), in `folder` as received files are.
    pub(crate) fn preview(&self, id: i64, folder: PathBuf) -> impl Future<Output = Outcome> + Send + 'static {
        let media = self.media.clone();
        async move { media.preview(id, folder).await }
    }

    /// Chat `chat`'s downloaded files: how many, and their bytes.
    pub(crate) fn chat_media(&self, chat: i64) -> impl Future<Output = Result<(i64, i64), std::ffi::c_int>> + Send + 'static {
        let media = self.media.clone();
        async move { media.chat_size(chat).await }
    }

    /// Free up space: chat `chat`'s files leave `folder`; the messages stay (UX-CHAT-52).
    pub(crate) fn free_chat_media(&self, chat: i64, folder: PathBuf) -> impl Future<Output = Result<(i64, i64), std::ffi::c_int>> + Send + 'static {
        let media = self.media.clone();
        async move { media.free_chat(chat, folder).await }
    }

    /// The app kept video `id`'s first frame, `bytes` long, in the media folder `folder`.
    pub(crate) fn frame_kept(&self, id: i64, bytes: i64, folder: PathBuf) -> impl Future<Output = Result<bool, std::ffi::c_int>> + Send + 'static {
        let media = self.media.clone();
        async move { media.frame_kept(id, bytes, folder).await }
    }

    /// Who types now, for the app (D2): changes whenever that does.
    pub(crate) fn typing(&self) -> Arc<typing::Typing> {
        self.typing.clone()
    }

    /// The user is at the window (`present`: active, not minimised or in the tray), with chat `chat`
    /// open, 0 none (D2, `presence.rs`).
    pub(crate) fn set_present(&self, present: bool, chat: i64) {
        self.wanted.send_if_modified(|wanted| {
            let now = presence::Wanted { present, chat };
            std::mem::replace(wanted, now) != now
        });
    }

    /// The user types in chat `chat` (`typing`) or stopped: "typing…" goes to it, or "paused" (D2).
    /// False when nothing went: offline, the user away, or a chat that takes none.
    pub(crate) fn chat_state(&self, chat: i64, typing: bool) -> impl Future<Output = bool> + Send + 'static {
        let (ingest, client, status, wanted) = (self.ingest.clone(), self.bot.client(), self.status.clone(), *self.wanted.borrow());
        async move { presence::typing(&ingest, &*client, &status, wanted, chat, typing).await }
    }

    /// The user opened chat `chat`: a group with old "Someone" notices is asked about, once (UX-CHAT-68).
    pub(crate) fn chat_opened(&self, chat: i64) -> impl Future<Output = ()> + Send + 'static {
        self.notices.opened(chat)
    }

    /// Chat `chat`'s profile photo in the avatars folder `folder`, asked for when due (C3b).
    pub(crate) fn picture(&self, chat: i64, folder: PathBuf) -> impl Future<Output = Result<Option<PathBuf>, std::ffi::c_int>> + Send + 'static {
        let pictures = self.pictures.clone();
        async move { pictures.get(chat, folder).await }
    }

    /// The photo of the person known by `jid`, and their chat with the user (C3c).
    pub(crate) fn person_picture(
        &self,
        jid: String,
        folder: PathBuf,
    ) -> impl Future<Output = Result<crate::engine::media::pictures::PersonPicture, std::ffi::c_int>> + Send + 'static {
        let pictures = self.pictures.clone();
        async move { pictures.person(jid, folder).await }
    }

    /// Stops message id's download. False when there was none.
    pub(crate) fn cancel_download(&self, id: i64) -> bool {
        self.media.cancel(id)
    }

    /// Don't wait for the next try: there is a network again, or the PC woke up.
    pub(crate) fn reconnect_now(&self) {
        self.signals.ask();
    }

    /// Windows says this PC has a network (`has`) or none at all, after a change of it.
    pub(crate) fn network_changed(&self, has: bool) -> impl Future<Output = ()> + Send + 'static {
        let parts = network::Parts {
            client: self.bot.client(),
            media: self.media.clone(),
            status: self.connection.clone(),
            signals: self.signals.clone(),
        };
        network::changed(has, parts)
    }

    /// Disconnects, stores what has come, and closes the files.
    pub(crate) async fn shut_down(self) {
        self.media.close();
        let _ = self.helping.stop.send(true);
        // The library still hands over the messages it holds, and confirms them to WhatsApp.
        let _ = timeout(CLOSING, self.bot.shutdown()).await;
        self.helping.end().await;
        self.storing.end().await;
        self.store.close().await;
    }
}

/// Work beside the library's. It ends with the session.
struct Task {
    stop: watch::Sender<bool>,
    running: JoinSet<()>,
}

impl Default for Task {
    fn default() -> Self {
        Self { stop: watch::Sender::new(false), running: JoinSet::new() }
    }
}

impl Task {
    async fn end(mut self) {
        let _ = self.stop.send(true);
        let all = async { while self.running.join_next().await.is_some() {} };
        if timeout(CLOSING, all).await.is_err() {
            self.running.shutdown().await;
        }
    }
}

/// Keeps the status right and wakes the reconnect task.
struct ConnectionEvents {
    status: Arc<watch::Sender<Status>>,
    signals: Arc<reconnect::Signals>,
}

impl EventHandler for ConnectionEvents {
    fn handle_event(&self, event: Arc<Event>) {
        self.status.send_if_modified(|status| status.update(&event));
        self.signals.event(&event);
    }

    fn interest(&self) -> EventInterest {
        Status::interest().union(EventInterest::of(&[EventKind::StreamError]))
    }
}

/// How this PC introduces itself when it is linked, and how much history it asks for.
fn device_props() -> DevicePropsOverride {
    DevicePropsOverride::new()
        .with_os("Windows")
        .with_platform_type(PlatformType::UWP)
        .with_require_full_sync(true)
        .with_history_sync_config(HistorySyncConfig {
            full_sync_days_limit: Some(365),
            thumbnail_sync_days_limit: Some(365),
            on_demand_ready: Some(true),
            complete_on_demand_ready: Some(true),
            support_inline_contacts: Some(true),
            ..default_history_sync_config()
        })
}
