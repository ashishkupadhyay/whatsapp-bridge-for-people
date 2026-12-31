//! What a received message says, read from WhatsApp's protobuf. Nothing here touches the store, and
//! nothing is turned into words for the user: the app does that when it shows a row (REL-INGEST-03).

use crate::engine::identity::{Ids, clip};
use serde_json::{Value, json};
use std::borrow::Cow;
use wa::message::protocol_message::Type as ProtocolType;
use whatsapp_rust::buffa::Message as _;
use whatsapp_rust::waproto::whatsapp as wa;

// Limits for what strangers send (SEC-FFI-02). WhatsApp's own are lower.
const MAX_TEXT: usize = 256 * 1024;
const MAX_LABEL: usize = 4 * 1024;
const MAX_PREVIEW: usize = 512;
const MAX_THUMBNAIL: usize = 256 * 1024;
const MAX_WAVEFORM: usize = 1024;
const MAX_LIST: usize = 256;
const MAX_RAW: usize = 1024 * 1024;

/// A live pin's notice type. The app words it ("EngineNotice_pinned") and shows it as a chat's line.
pub(crate) const PINNED: &str = "pinned";

/// Stored in `message.kind`, so a number never changes its meaning.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// Something is known about the message, but the message isn't here yet.
    Missing = 0,
    Text = 1,
    Image = 2,
    Video = 3,
    VideoNote = 4,
    Gif = 5,
    Audio = 6,
    Voice = 7,
    Document = 8,
    Sticker = 9,
    Location = 10,
    LiveLocation = 11,
    Contacts = 12,
    Poll = 13,
    GroupInvite = 14,
    Event = 15,
    /// A notice in the chat, such as "added to the group". It never becomes the chat's preview.
    System = 16,
    /// This version can't show it. `raw` keeps it for one that can.
    Unsupported = 17,
    /// Waiting for a copy that can be decrypted (REL-INGEST-05).
    Undecryptable = 18,
    /// Never stored with its content (F-MSG-16).
    ViewOnce = 19,
}

#[derive(Debug, Default)]
pub(crate) struct Media<'a> {
    pub(crate) mime: Option<&'a str>,
    pub(crate) file_name: Option<&'a str>,
    pub(crate) size: Option<u64>,
    pub(crate) width: Option<u32>,
    pub(crate) height: Option<u32>,
    pub(crate) seconds: Option<u32>,
    pub(crate) waveform: Option<&'a [u8]>,
    pub(crate) direct_path: Option<&'a str>,
    pub(crate) media_key: Option<&'a [u8]>,
    pub(crate) file_sha256: Option<&'a [u8]>,
    pub(crate) file_enc_sha256: Option<&'a [u8]>,
    /// When the sender's key was made, in seconds (`media_key_timestamp`): a forward sends it.
    pub(crate) key_at_s: Option<i64>,
}

/// The larger preview a link or a document carries on WhatsApp's media servers (C3a retest).
#[derive(Debug)]
pub(crate) struct Preview<'a> {
    pub(crate) direct_path: &'a str,
    /// The message's own key: a link's with the link-preview keys, a document's with its file's.
    pub(crate) media_key: &'a [u8],
    pub(crate) sha256: Option<&'a [u8]>,
    pub(crate) enc_sha256: &'a [u8],
    pub(crate) width: Option<u32>,
    pub(crate) height: Option<u32>,
}

#[derive(Debug)]
pub(crate) struct Quote<'a> {
    pub(crate) wa_id: &'a str,
    pub(crate) sender: Ids,
    pub(crate) kind: Kind,
    pub(crate) preview: Option<Cow<'a, str>>,
}

#[derive(Debug)]
pub(crate) struct Body<'a> {
    pub(crate) kind: Kind,
    /// Owned only when the words are put together from parts, as a Meta AI reply's (plan-09 C4).
    pub(crate) text: Option<Cow<'a, str>>,
    pub(crate) caption: Option<&'a str>,
    pub(crate) details: Option<String>,
    pub(crate) media: Option<Media<'a>>,
    pub(crate) thumbnail: Option<&'a [u8]>,
    pub(crate) preview: Option<Preview<'a>>,
    pub(crate) quote: Option<Quote<'a>>,
    pub(crate) forwarded: u32,
    pub(crate) raw: Option<Vec<u8>>,
    /// The timer the message carries (`contextInfo.expiration`), in seconds; read here too for the
    /// envelopes the library doesn't open (`envelope`).
    pub(crate) expiration: Option<u32>,
}

impl<'a> Body<'a> {
    pub(crate) fn of(kind: Kind) -> Self {
        Self {
            kind,
            text: None,
            caption: None,
            details: None,
            media: None,
            thumbnail: None,
            preview: None,
            quote: None,
            forwarded: 0,
            raw: None,
            expiration: None,
        }
    }

    fn text(text: &'a str) -> Self {
        Self { text: Some(Cow::Borrowed(clip(text, MAX_TEXT))), ..Self::of(Kind::Text) }
    }

    fn owned_text(text: String) -> Self {
        Self { text: Some(Cow::Owned(text)), ..Self::of(Kind::Text) }
    }

    fn with_details(mut self, details: Value) -> Self {
        self.details = Some(details.to_string());
        self
    }
}

#[derive(Debug)]
pub(crate) enum Content<'a> {
    Message(Body<'a>),
    Edit { target: &'a str, body: Body<'a> },
    Revoke { key: &'a wa::MessageKey },
    /// An empty emoji takes the reaction back.
    Reaction { key: &'a wa::MessageKey, emoji: &'a str, ts_ms: Option<i64> },
    /// The better copy of a photo or video that came as its own message (UX-CHAT-35).
    HdCopy { parent_id: String, body: Body<'a> },
    /// The chat's timer for disappearing messages.
    Timer { seconds: u32 },
    /// A pin for everyone (`pinned`) of the message `key`, or its unpin, at `ts_ms`, for `duration_s`
    /// (D2b).
    Pin { key: &'a wa::MessageKey, pinned: bool, ts_ms: Option<i64>, duration_s: Option<u32> },
    /// "Keep in chat" on a disappearing message (`kept`), or its undo, at `ts_ms`.
    Keep { key: &'a wa::MessageKey, kept: bool, ts_ms: Option<i64> },
    /// Nothing to show. The name goes into the counters.
    Nothing(&'static str),
}

impl Content<'_> {
    /// The timer the message itself carries, where it has one.
    pub(crate) fn expiration(&self) -> Option<u32> {
        match self {
            Self::Message(body) | Self::HdCopy { body, .. } => body.expiration,
            _ => None,
        }
    }

    /// What a received message was, for the counters (`REASONS` in `mod.rs`).
    pub(crate) fn reason(&self) -> &'static str {
        match self {
            Self::Message(_) => "got_message",
            Self::Edit { .. } => "got_edit",
            Self::Revoke { .. } => "got_delete",
            Self::Reaction { .. } => "got_reaction",
            Self::HdCopy { .. } => "got_hd_copy",
            Self::Timer { .. } => "got_timer",
            Self::Keep { .. } => "got_keep",
            // As before D2b, when a pin was a notice only: the counts of received messages still add up.
            Self::Pin { pinned: true, .. } => "got_message",
            Self::Pin { pinned: false, .. } => "unpinned",
            Self::Nothing(name) => name,
        }
    }
}

pub(crate) fn read(message: &wa::Message) -> Content<'_> {
    let mut current = message;
    let mut view_once = false;
    let mut album = None;
    // WhatsApp puts messages into each other like envelopes. Eight deep is more than it ever sends.
    for _ in 0..8 {
        if let Some(hd) = crate::hd_media::hd_copy(current) {
            return match body(hd.media) {
                Some(body) => Content::HdCopy { parent_id: hd.parent_id, body },
                None => Content::Nothing("skipped_empty"),
            };
        }
        if let Some(protocol) = current.protocol_message.as_option() {
            return read_protocol(protocol);
        }
        album = album.or_else(|| album_of(current));
        view_once |= current.view_once_message.is_set()
            || current.view_once_message_v2.is_set()
            || current.view_once_message_v2_extension.is_set();
        match envelope(current) {
            Some(inner) => current = inner,
            None => break,
        }
    }
    if let Some(reaction) = current.reaction_message.as_option() {
        return match reaction.key.as_option() {
            Some(key) => Content::Reaction {
                key,
                emoji: clip(reaction.text.as_deref().unwrap_or_default(), 64),
                ts_ms: reaction.sender_timestamp_ms,
            },
            None => Content::Nothing("skipped_empty"),
        };
    }
    // Someone pinned a message for everybody: a notice, the chat's line and unread, as on the phone (C4
    // retest 3: "~Ben pinned a message." newest there, with 2 unread where People had 1). Unpinning
    // shows nothing there.
    if let Some(pin) = current.pin_in_chat_message.as_option() {
        use wa::message::pin_in_chat_message::Type as PinType;
        // How long it lasts goes beside it, in the message's context (D2b).
        let duration_s = [current, message]
            .into_iter()
            .find_map(|m| m.message_context_info.as_option().and_then(|info| info.message_add_on_duration_in_secs));
        let pinned = match pin.r#type {
            Some(PinType::PIN_FOR_ALL) => true,
            Some(PinType::UNPIN_FOR_ALL) => false,
            _ => return Content::Nothing("unpinned"),
        };
        return match pin.key.as_option() {
            Some(key) => Content::Pin { key, pinned, ts_ms: pin.sender_timestamp_ms, duration_s },
            // A pin that doesn't say of what: its notice still shows, as before.
            None if pinned => Content::Message(Body { details: Some(json!({ "type": PINNED, "values": [] }).to_string()), ..Body::of(Kind::System) }),
            None => Content::Nothing("unpinned"),
        };
    }
    if let Some(keep) = current.keep_in_chat_message.as_option() {
        return match (keep.key.as_option(), keep.keep_type) {
            (Some(key), Some(wa::KeepType::KEEP_FOR_ALL)) => Content::Keep { key, kept: true, ts_ms: keep.timestamp_ms },
            (Some(key), Some(wa::KeepType::UNDO_KEEP_FOR_ALL)) => Content::Keep { key, kept: false, ts_ms: keep.timestamp_ms },
            _ => Content::Nothing("skipped_empty"),
        };
    }
    for (is_set, name) in [
        (current.enc_reaction_message.is_set(), "later_encrypted_reaction"),
        (current.poll_update_message.is_set(), "later_poll_vote"),
        (current.poll_add_option_message.is_set(), "later_poll_option"),
        (current.enc_event_response_message.is_set(), "later_event_answer"),
        // Its photos and videos come as messages of their own.
        (current.album_message.is_set(), "album_headers"),
    ] {
        if is_set {
            return Content::Nothing(name);
        }
    }
    let Some(mut body) = body(current) else { return Content::Nothing("skipped_empty") };
    album = album.or_else(|| album_of(current));
    if let Some(album) = album.filter(|_| matches!(body.kind, Kind::Image | Kind::Video)) {
        body.details = with_album(body.details.take(), album);
    }
    if view_once || body_is_view_once(current) {
        body = Body { quote: body.quote, ..Body::of(Kind::ViewOnce) }.with_details(json!({ "kind": body.kind as i64 }));
    }
    Content::Message(body)
}

fn read_protocol(protocol: &wa::message::ProtocolMessage) -> Content<'_> {
    let key = protocol.key.as_option();
    match protocol.r#type {
        Some(ProtocolType::REVOKE) => key.map_or(Content::Nothing("skipped_empty"), |key| Content::Revoke { key }),
        Some(ProtocolType::MESSAGE_EDIT) => {
            let target = key.and_then(|key| key.id.as_deref());
            let edited = protocol.edited_message.as_option().map(innermost).and_then(body);
            match (target, edited) {
                (Some(target), Some(body)) => Content::Edit { target, body },
                _ => Content::Nothing("skipped_empty"),
            }
        }
        Some(ProtocolType::EPHEMERAL_SETTING) => {
            Content::Timer { seconds: protocol.ephemeral_expiration.unwrap_or_default() }
        }
        // Between the user's own devices, handled by the library.
        _ => Content::Nothing("protocol"),
    }
}

/// The album a photo or video belongs to: its header's message ID, which the list counts its photos
/// and videos by ("1 photo, 1 video", C5 retest, as WhatsApp Web shows it).
fn album_of(message: &wa::Message) -> Option<&str> {
    use wa::message_association::AssociationType;
    let association = message.message_context_info.as_option()?.message_association.as_option()?;
    (association.association_type == Some(AssociationType::MEDIA_ALBUM))
        .then(|| association.parent_message_key.as_option()?.id.as_deref())
        .flatten()
        .filter(|id| !id.is_empty() && id.len() <= 128)
}

fn with_album(details: Option<String>, album: &str) -> Option<String> {
    let mut all = match details.as_deref().map(serde_json::from_str::<Value>) {
        None => json!({}),
        Some(Ok(value)) if value.is_object() => value,
        Some(_) => return details,
    };
    all["album"] = json!(album);
    Some(all.to_string())
}

fn innermost(message: &wa::Message) -> &wa::Message {
    (0..8).try_fold(message, |current, _| envelope(current).ok_or(current)).unwrap_or_else(|last| last)
}

fn envelope(message: &wa::Message) -> Option<&wa::Message> {
    if let Some(own) = message.device_sent_message.as_option() {
        return own.message.as_option();
    }
    [
        &message.ephemeral_message,
        &message.view_once_message,
        &message.view_once_message_v2,
        &message.view_once_message_v2_extension,
        &message.document_with_caption_message,
        &message.edited_message,
        &message.associated_child_message,
        &message.lottie_sticker_message,
        &message.group_mentioned_message,
        &message.spoiler_message,
        &message.bot_invoke_message,
        &message.bot_forwarded_message,
        &message.poll_creation_message_v4,
    ]
    .into_iter()
    .find_map(|envelope| envelope.as_option()?.message.as_option())
}

fn body_is_view_once(message: &wa::Message) -> bool {
    message.image_message.as_option().and_then(|m| m.view_once).unwrap_or_default()
        || message.video_message.as_option().and_then(|m| m.view_once).unwrap_or_default()
        || message.audio_message.as_option().and_then(|m| m.view_once).unwrap_or_default()
}

/// The part that shows as a message. `None` if there isn't one, only keys or other parts the
/// library has used already.
fn body(message: &wa::Message) -> Option<Body<'_>> {
    let (mut body, context) = media(message).or_else(|| words(message)).or_else(|| business(message)).or_else(|| ai_reply(message)).or_else(|| history_shared(message)).or_else(|| {
        let raw = message.encode_to_vec();
        let fields = field_numbers(&raw)?;
        let known = Body { raw: (raw.len() <= MAX_RAW).then_some(raw), ..Body::of(Kind::Unsupported) };
        Some((known.with_details(json!({ "fields": fields })), None))
    })?;
    if let Some(context) = context {
        if context.is_forwarded.unwrap_or_default() {
            body.forwarded = context.forwarding_score.unwrap_or_default().max(1);
        }
        body.quote = quote(context);
        body.details = with_mentions(body.details.take(), context);
        body.expiration = context.expiration.filter(|&seconds| seconds > 0);
    }
    Some(body)
}

/// Who the words mention (`mentions`, their IDs) and whether they mention everyone (`everyone`, the
/// "@all" the phone highlights; plan-09 C4 item 5), beside the other details. Details that aren't an
/// object, a contact card's, have no words to mention anyone in.
fn with_mentions(details: Option<String>, context: &wa::ContextInfo) -> Option<String> {
    let mentions: Vec<&str> =
        context.mentioned_jid.iter().map(String::as_str).filter(|jid| jid.len() <= 128 && jid.contains('@')).take(MAX_LIST).collect();
    let everyone = context.non_jid_mentions.unwrap_or_default() > 0;
    if mentions.is_empty() && !everyone {
        return details;
    }
    let mut all = match details.as_deref().map(serde_json::from_str::<Value>) {
        None => json!({}),
        Some(Ok(value)) if value.is_object() => value,
        Some(_) => return details,
    };
    if !mentions.is_empty() {
        all["mentions"] = json!(mentions);
    }
    if everyone {
        all["everyone"] = json!(true);
    }
    Some(all.to_string())
}

type Found<'a> = Option<(Body<'a>, Option<&'a wa::ContextInfo>)>;

/// The file of a media message. Without a direct path, the one in the URL (plan-02 2d).
macro_rules! file {
    ($m:expr) => {
        Media {
            mime: filled(&$m.mimetype, MAX_LABEL),
            size: $m.file_length,
            direct_path: ($m.direct_path.as_deref().filter(|path| !path.is_empty()))
                .or_else(|| $m.url.as_deref().and_then(crate::downloads::direct_path_from_url))
                .map(|path| clip(path, MAX_LABEL)),
            media_key: $m.media_key.as_deref().filter(|key| key.len() <= 64),
            file_sha256: $m.file_sha256.as_deref().filter(|hash| hash.len() <= 64),
            file_enc_sha256: $m.file_enc_sha256.as_deref().filter(|hash| hash.len() <= 64),
            key_at_s: $m.media_key_timestamp.filter(|at| *at > 0),
            ..Media::default()
        }
    };
}

fn image(m: &wa::message::ImageMessage) -> Body<'_> {
    Body {
        caption: filled(&m.caption, MAX_TEXT),
        media: Some(Media { width: m.width, height: m.height, ..file!(m) }),
        thumbnail: jpeg(&m.jpeg_thumbnail),
        ..Body::of(Kind::Image)
    }
}

fn video(m: &wa::message::VideoMessage, note: bool) -> Body<'_> {
    let kind = match (note, m.gif_playback) {
        (true, _) => Kind::VideoNote,
        (false, Some(true)) => Kind::Gif,
        _ => Kind::Video,
    };
    Body {
        caption: filled(&m.caption, MAX_TEXT),
        media: Some(Media { width: m.width, height: m.height, seconds: m.seconds, ..file!(m) }),
        thumbnail: jpeg(&m.jpeg_thumbnail),
        ..Body::of(kind)
    }
}

fn document(m: &wa::message::DocumentMessage) -> Body<'_> {
    Body {
        caption: filled(&m.caption, MAX_TEXT),
        media: Some(Media { file_name: filled(&m.file_name, MAX_LABEL).or(filled(&m.title, MAX_LABEL)), ..file!(m) }),
        thumbnail: jpeg(&m.jpeg_thumbnail),
        preview: preview(&m.thumbnail_direct_path, &m.media_key, &m.thumbnail_sha256, &m.thumbnail_enc_sha256, (m.thumbnail_width, m.thumbnail_height)),
        details: m.page_count.map(|pages| json!({ "pages": pages }).to_string()),
        ..Body::of(Kind::Document)
    }
}

fn media(message: &wa::Message) -> Found<'_> {
    if let Some(m) = message.image_message.as_option() {
        return Some((image(m), m.context_info.as_option()));
    }
    let note = message.ptv_message.as_option();
    if let Some(m) = message.video_message.as_option().or(note) {
        return Some((video(m, note.is_some()), m.context_info.as_option()));
    }
    if let Some(m) = message.audio_message.as_option() {
        let body = Body {
            media: Some(Media {
                seconds: m.seconds,
                waveform: m.waveform.as_deref().filter(|w| w.len() <= MAX_WAVEFORM),
                ..file!(m)
            }),
            ..Body::of(if m.ptt.unwrap_or_default() { Kind::Voice } else { Kind::Audio })
        };
        return Some((body, m.context_info.as_option()));
    }
    if let Some(m) = message.document_message.as_option() {
        return Some((document(m), m.context_info.as_option()));
    }
    let m = message.sticker_message.as_option()?;
    let body = Body {
        media: Some(Media { width: m.width, height: m.height, ..file!(m) }),
        details: m.is_animated.unwrap_or_default().then(|| json!({ "animated": true }).to_string()),
        ..Body::of(Kind::Sticker)
    };
    Some((body, m.context_info.as_option()))
}

fn words(message: &wa::Message) -> Found<'_> {
    if let Some(text) = message.conversation.as_deref().filter(|text| !text.is_empty()) {
        return Some((Body::text(text), None));
    }
    if let Some(m) = message.extended_text_message.as_option() {
        let mut body = Body::text(m.text.as_deref().unwrap_or_default());
        if let Some(link) = filled(&m.matched_text, MAX_LABEL) {
            // A video's page (a reel, a clip): its card has a play mark, as on the phone (D2 test).
            let video = m.preview_type == Some(wa::message::extended_text_message::PreviewType::VIDEO);
            body = body.with_details(json!({
                "link": link, "title": filled(&m.title, MAX_LABEL), "description": filled(&m.description, MAX_LABEL),
                "video": video.then_some(true),
            }));
            body.thumbnail = jpeg(&m.jpeg_thumbnail);
            body.preview = preview(&m.thumbnail_direct_path, &m.media_key, &m.thumbnail_sha256, &m.thumbnail_enc_sha256, (m.thumbnail_width, m.thumbnail_height));
        }
        return Some((body, m.context_info.as_option()));
    }
    if let Some(m) = message.location_message.as_option() {
        // The map picture the sender attached; nothing is fetched from a map service (SEC-FILE-09).
        let body = Body { thumbnail: jpeg(&m.jpeg_thumbnail), ..Body::of(Kind::Location) }.with_details(json!({
            "latitude": m.degrees_latitude, "longitude": m.degrees_longitude,
            "name": filled(&m.name, MAX_LABEL), "address": filled(&m.address, MAX_LABEL), "url": filled(&m.url, MAX_LABEL),
        }));
        return Some((body, m.context_info.as_option()));
    }
    if let Some(m) = message.live_location_message.as_option() {
        let body = Body {
            caption: filled(&m.caption, MAX_TEXT),
            thumbnail: jpeg(&m.jpeg_thumbnail),
            ..Body::of(Kind::LiveLocation)
        };
        let place = json!({ "latitude": m.degrees_latitude, "longitude": m.degrees_longitude });
        return Some((body.with_details(place), m.context_info.as_option()));
    }
    let card = |m: &wa::message::ContactMessage| {
        json!({ "name": filled(&m.display_name, MAX_LABEL), "vcard": filled(&m.vcard, MAX_TEXT) })
    };
    if let Some(m) = message.contact_message.as_option() {
        return Some((Body::of(Kind::Contacts).with_details(json!([card(m)])), m.context_info.as_option()));
    }
    if let Some(m) = message.contacts_array_message.as_option() {
        let cards = m.contacts.iter().take(MAX_LIST).map(card).collect();
        return Some((Body::of(Kind::Contacts).with_details(Value::Array(cards)), m.context_info.as_option()));
    }
    let poll = [
        &message.poll_creation_message,
        &message.poll_creation_message_v2,
        &message.poll_creation_message_v3,
        &message.poll_creation_message_v5,
        &message.poll_creation_message_v6,
    ]
    .into_iter()
    .find_map(|poll| poll.as_option());
    if let Some(m) = poll {
        let options: Vec<_> = m.options.iter().take(MAX_LIST).map(|option| filled(&option.option_name, MAX_LABEL)).collect();
        let body = Body {
            text: filled(&m.name, MAX_TEXT).map(Cow::Borrowed),
            ..Body::of(Kind::Poll)
        };
        let choices = json!({ "options": options, "choices": m.selectable_options_count.unwrap_or_default() });
        return Some((body.with_details(choices), m.context_info.as_option()));
    }
    if let Some(m) = message.group_invite_message.as_option() {
        let body = Body {
            caption: filled(&m.caption, MAX_TEXT),
            thumbnail: jpeg(&m.jpeg_thumbnail),
            ..Body::of(Kind::GroupInvite)
        };
        let invite = json!({
            "group": filled(&m.group_jid, MAX_LABEL), "name": filled(&m.group_name, MAX_LABEL),
            "code": filled(&m.invite_code, MAX_LABEL), "expires": m.invite_expiration,
        });
        return Some((body.with_details(invite), m.context_info.as_option()));
    }
    let m = message.event_message.as_option()?;
    let body = Body { text: filled(&m.name, MAX_TEXT).map(Cow::Borrowed), ..Body::of(Kind::Event) };
    let event = json!({
        "description": filled(&m.description, MAX_LABEL), "start": m.start_time, "end": m.end_time,
        "link": filled(&m.join_link, MAX_LABEL), "cancelled": m.is_canceled.unwrap_or_default(),
        "place": m.location.as_option().and_then(|place| filled(&place.name, MAX_LABEL)),
    });
    Some((body.with_details(event), m.context_info.as_option()))
}

/// Messages from businesses: their words are shown, and `raw` keeps the title, footer and buttons
/// that `templates` reads for the bubble (plan-09 C4).
fn business(message: &wa::Message) -> Found<'_> {
    use super::templates::{hydrated_of, interactive_of, title_text};
    use wa::__buffa::oneof::message::buttons_response_message::Response;
    let hsm = message.highly_structured_message.as_option().and_then(|m| m.hydrated_hsm.as_option());
    let (text, context) = if let Some(m) = message.template_message.as_option().or(hsm) {
        // Its words; a template with only a title shows that, rather than "can't be shown".
        let hydrated = hydrated_of(m);
        let text = hydrated
            .and_then(|t| t.hydrated_content_text.as_deref().filter(|text| !text.trim().is_empty()).or_else(|| title_text(t)))
            .or_else(|| interactive_of(m).and_then(|i| i.body.as_option()).and_then(|body| body.text.as_deref()));
        (text, m.context_info.as_option())
    } else if let Some(m) = message.buttons_response_message.as_option() {
        // The user's (or someone's) answer with a button: its words.
        let Some(Response::SelectedDisplayText(text)) = &m.response else { return None };
        (Some(text.as_str()), m.context_info.as_option())
    } else if let Some(m) = message.buttons_message.as_option() {
        (m.content_text.as_deref(), m.context_info.as_option())
    } else if let Some(m) = message.list_message.as_option() {
        (m.description.as_deref().or(m.title.as_deref()), m.context_info.as_option())
    } else if let Some(m) = message.interactive_message.as_option() {
        (m.body.as_option().and_then(|body| body.text.as_deref()), m.context_info.as_option())
    } else if let Some(m) = message.list_response_message.as_option() {
        (m.title.as_deref(), m.context_info.as_option())
    } else if let Some(m) = message.template_button_reply_message.as_option() {
        (m.selected_display_text.as_deref(), m.context_info.as_option())
    } else if let Some(m) = message.interactive_response_message.as_option() {
        (m.body.as_option().and_then(|body| body.text.as_deref()), m.context_info.as_option())
    } else {
        return None;
    };
    let raw = message.encode_to_vec();
    let raw = (raw.len() <= MAX_RAW).then_some(raw);
    let words = text.filter(|text| !text.trim().is_empty());
    // A picture, video or document above the words, as on the phone (UX-CHAT-91): the message is that
    // media, downloaded as any other, with the words as its caption.
    // Only one that can be downloaded: without its path (19 videos in the C5 store copy) the words stay.
    if let Some(head) = header_media(message).filter(|head| head.media.as_ref().is_some_and(|media| media.direct_path.is_some())) {
        let body = Body { caption: words.map(|text| clip(text, MAX_TEXT)), raw, ..head };
        return Some((body, context));
    }
    let body = Body { raw, ..Body::text(words?) };
    Some((body, context))
}

/// The media in a business message's header: a template's title, an interactive or buttons message's header.
fn header_media(message: &wa::Message) -> Option<Body<'_>> {
    use super::templates::{hydrated_of, interactive_of};
    use wa::__buffa::oneof::message::buttons_message::Header as Buttons;
    use wa::__buffa::oneof::message::interactive_message::header::Media as Interactive;
    use wa::__buffa::oneof::message::template_message::hydrated_four_row_template::Title;
    let hsm = message.highly_structured_message.as_option().and_then(|m| m.hydrated_hsm.as_option());
    let template = message.template_message.as_option().or(hsm);
    if let Some(title) = template.and_then(hydrated_of).and_then(|t| t.title.as_ref()) {
        return match title {
            Title::ImageMessage(m) => Some(image(m)),
            Title::VideoMessage(m) => Some(video(m, false)),
            Title::DocumentMessage(m) => Some(document(m)),
            _ => None,
        };
    }
    let interactive = template.and_then(interactive_of).or(message.interactive_message.as_option());
    if let Some(media) = interactive.and_then(|m| m.header.as_option()).and_then(|header| header.media.as_ref()) {
        return match media {
            Interactive::ImageMessage(m) => Some(image(m)),
            Interactive::VideoMessage(m) => Some(video(m, false)),
            Interactive::DocumentMessage(m) => Some(document(m)),
            _ => None,
        };
    }
    match &message.buttons_message.as_option()?.header {
        Some(Buttons::ImageMessage(m)) => Some(image(m)),
        Some(Buttons::VideoMessage(m)) => Some(video(m, false)),
        Some(Buttons::DocumentMessage(m)) => Some(document(m)),
        _ => None,
    }
}

/// A Meta AI reply (plan-09 C4, item 7): its parts as one text.
/// A group's notice that recent messages were shared with new members (`messageHistoryNotice`; 65 in
/// the C4 store copy, plan-09 C4): its sender shared them. The app words it ("EngineNotice_history_shared").
fn history_shared(message: &wa::Message) -> Found<'_> {
    let m = message.message_history_notice.as_option()?;
    let count = m.message_history_metadata.as_option().and_then(|metadata| metadata.message_count).filter(|&count| count > 0);
    let body = Body::of(Kind::System).with_details(json!({ "type": "history_shared", "values": [], "count": count }));
    Some((body, m.context_info.as_option()))
}

fn ai_reply(message: &wa::Message) -> Found<'_> {
    let m = message.rich_response_message.as_option()?;
    let text = super::rich::reply(m, MAX_TEXT)?;
    Some((Body::owned_text(text), m.context_info.as_option()))
}

fn quote(context: &wa::ContextInfo) -> Option<Quote<'_>> {
    let wa_id = context.stanza_id.as_deref().filter(|id| is_id(id))?;
    let sender = Ids::parse([context.participant.as_deref()]);
    let quoted = context.quoted_message.as_option().map(innermost);
    // Not `body`: it would follow a quote inside the quote, and so on.
    let quoted = quoted.and_then(|quoted| media(quoted).or_else(|| words(quoted)).or_else(|| business(quoted)).or_else(|| ai_reply(quoted)));
    let Some((quoted, _)) = quoted else { return Some(Quote { wa_id, sender, kind: Kind::Missing, preview: None }) };
    let name = quoted.media.and_then(|media| media.file_name);
    let preview = quoted.text.or(quoted.caption.or(name).map(Cow::Borrowed)).map(|text| match text {
        Cow::Borrowed(text) => Cow::Borrowed(clip(text, MAX_PREVIEW)),
        Cow::Owned(text) => Cow::Owned(clip(&text, MAX_PREVIEW).to_owned()),
    });
    Some(Quote { wa_id, sender, kind: quoted.kind, preview })
}

/// The text, cut to `max` bytes, if there is any.
fn filled(text: &Option<String>, max: usize) -> Option<&str> {
    text.as_deref().filter(|text| !text.is_empty()).map(|text| clip(text, max))
}

/// The larger preview, when the message has all a download needs.
fn preview<'a>(
    path: &'a Option<String>,
    key: &'a Option<Vec<u8>>,
    sha256: &'a Option<Vec<u8>>,
    enc_sha256: &'a Option<Vec<u8>>,
    (width, height): (Option<u32>, Option<u32>),
) -> Option<Preview<'a>> {
    let hash = |hash: &'a Option<Vec<u8>>| hash.as_deref().filter(|hash| hash.len() == 32);
    Some(Preview {
        direct_path: path.as_deref().filter(|path| !path.is_empty() && path.len() <= MAX_LABEL)?,
        media_key: key.as_deref().filter(|key| key.len() == 32)?,
        sha256: hash(sha256),
        enc_sha256: hash(enc_sha256)?,
        width: width.filter(|w| (1..=16_384).contains(w)),
        height: height.filter(|h| (1..=16_384).contains(h)),
    })
}

fn jpeg(thumbnail: &Option<Vec<u8>>) -> Option<&[u8]> {
    thumbnail.as_deref().filter(|jpeg| !jpeg.is_empty() && jpeg.len() <= MAX_THUMBNAIL)
}

/// Whether this can be a message's ID.
pub(crate) fn is_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 128 && !id.chars().any(char::is_control)
}

/// Which fields of the protobuf a message uses, without those that carry no content: they name an
/// unsupported message. `None` if there is nothing else.
fn field_numbers(mut raw: &[u8]) -> Option<Vec<u64>> {
    // Sender key, its fast variant, context and secrets.
    const NO_CONTENT: [u64; 3] = [2, 15, 35];
    fn varint(raw: &mut &[u8]) -> Option<u64> {
        let mut value = 0;
        for shift in (0..64).step_by(7) {
            let (&byte, rest) = raw.split_first()?;
            *raw = rest;
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Some(value);
            }
        }
        None
    }
    let mut fields = Vec::new();
    while !raw.is_empty() {
        let tag = varint(&mut raw)?;
        let skip = match tag & 7 {
            0 => varint(&mut raw).map(|_| 0)?,
            1 => 8,
            2 => usize::try_from(varint(&mut raw)?).ok()?,
            5 => 4,
            _ => return None,
        };
        raw = raw.get(skip..)?;
        if !NO_CONTENT.contains(&(tag >> 3)) && !fields.contains(&(tag >> 3)) {
            fields.push(tag >> 3);
        }
    }
    (!fields.is_empty()).then_some(fields)
}