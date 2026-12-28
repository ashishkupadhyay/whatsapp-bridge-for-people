//! The messages of the files the user sends (plan-09 stage D4b), built from what the store holds once
//! the file is on the media server (`outgoing::Ready`), as WhatsApp Web builds them: the library's
//! `whatsapp_rust::media` builders take an upload answer this core doesn't keep, so the same fields
//! are set here. Width and height go too, which the phone uses to shape the bubble before the file
//! loads; the old core's `apply_media_size` does the same.

use crate::engine::outgoing::{self, Ready};
use crate::engine::replies::{self, Quoted};
use whatsapp_rust::buffa::MessageField;
use whatsapp_rust::waproto::whatsapp as wa;
use wa::message_association::AssociationType;

fn side(value: Option<i64>) -> Option<u32> {
    value.and_then(|value| u32::try_from(value).ok()).filter(|value| *value > 0)
}

fn seconds(duration_ms: Option<i64>) -> Option<u32> {
    duration_ms.and_then(|ms| u32::try_from((ms + 500) / 1000).ok())
}

/// What it answers, and whether it was forwarded (D5c); nothing when neither.
fn context(quoted: Option<&Quoted>, forwarded: i64) -> MessageField<wa::ContextInfo> {
    if quoted.is_none() && forwarded == 0 {
        return MessageField::none();
    }
    let mut context = quoted.map(replies::context_info).unwrap_or_default();
    crate::engine::forward::mark(&mut context, forwarded);
    MessageField::some(context)
}

/// The file's own message: a photo, video, GIF, audio, voice note or document.
pub(super) fn file_message(ready: &Ready, quoted: Option<&Quoted>) -> wa::Message {
    let up = &ready.upload;
    let length = u64::try_from(up.file_len).ok();
    match ready.kind {
        outgoing::IMAGE => wa::Message {
            image_message: MessageField::some(wa::message::ImageMessage {
                url: Some(up.url.clone()),
                direct_path: Some(up.direct_path.clone()),
                media_key: Some(up.media_key.clone()),
                file_sha256: Some(up.file_sha256.clone()),
                file_enc_sha256: Some(up.file_enc_sha256.clone()),
                file_length: length,
                media_key_timestamp: (up.key_at_s > 0).then_some(up.key_at_s),
                mimetype: Some(ready.mime.clone().unwrap_or_else(|| "image/jpeg".to_owned())),
                caption: ready.caption.clone(),
                jpeg_thumbnail: ready.thumbnail.clone(),
                width: side(ready.width),
                height: side(ready.height),
                context_info: context(quoted, ready.forwarded),
                ..Default::default()
            }),
            ..Default::default()
        },
        outgoing::VIDEO | outgoing::GIF => wa::Message {
            video_message: MessageField::some(wa::message::VideoMessage {
                url: Some(up.url.clone()),
                direct_path: Some(up.direct_path.clone()),
                media_key: Some(up.media_key.clone()),
                file_sha256: Some(up.file_sha256.clone()),
                file_enc_sha256: Some(up.file_enc_sha256.clone()),
                file_length: length,
                media_key_timestamp: (up.key_at_s > 0).then_some(up.key_at_s),
                streaming_sidecar: up.sidecar.clone(),
                mimetype: Some(ready.mime.clone().unwrap_or_else(|| "video/mp4".to_owned())),
                caption: ready.caption.clone(),
                jpeg_thumbnail: ready.thumbnail.clone(),
                seconds: seconds(ready.duration_ms),
                gif_playback: (ready.kind == outgoing::GIF).then_some(true),
                width: side(ready.width),
                height: side(ready.height),
                context_info: context(quoted, ready.forwarded),
                ..Default::default()
            }),
            ..Default::default()
        },
        outgoing::AUDIO | outgoing::VOICE => wa::Message {
            audio_message: MessageField::some(wa::message::AudioMessage {
                url: Some(up.url.clone()),
                direct_path: Some(up.direct_path.clone()),
                media_key: Some(up.media_key.clone()),
                file_sha256: Some(up.file_sha256.clone()),
                file_enc_sha256: Some(up.file_enc_sha256.clone()),
                file_length: length,
                media_key_timestamp: (up.key_at_s > 0).then_some(up.key_at_s),
                streaming_sidecar: up.sidecar.clone(),
                mimetype: Some(ready.mime.clone().unwrap_or_else(|| "audio/ogg; codecs=opus".to_owned())),
                seconds: seconds(ready.duration_ms),
                ptt: (ready.kind == outgoing::VOICE).then_some(true),
                waveform: ready.waveform.clone(),
                context_info: context(quoted, ready.forwarded),
                ..Default::default()
            }),
            ..Default::default()
        },
        _ => wa::Message {
            document_message: MessageField::some(wa::message::DocumentMessage {
                url: Some(up.url.clone()),
                direct_path: Some(up.direct_path.clone()),
                media_key: Some(up.media_key.clone()),
                file_sha256: Some(up.file_sha256.clone()),
                file_enc_sha256: Some(up.file_enc_sha256.clone()),
                file_length: length,
                media_key_timestamp: (up.key_at_s > 0).then_some(up.key_at_s),
                mimetype: Some(ready.mime.clone().unwrap_or_else(|| "application/octet-stream".to_owned())),
                file_name: ready.file_name.clone(),
                title: ready.file_name.clone(),
                caption: ready.caption.clone(),
                jpeg_thumbnail: ready.thumbnail.clone(),
                context_info: context(quoted, ready.forwarded),
                ..Default::default()
            }),
            ..Default::default()
        },
    }
}

/// The user's own message `id` in the chat `to`, as another message points at it.
pub(super) fn own_key(to: &str, id: &str) -> wa::MessageKey {
    wa::MessageKey { remote_jid: Some(to.to_owned()), from_me: Some(true), id: Some(id.to_owned()), ..Default::default() }
}

/// `inner` as a child of `parent`: a photo or video of an album (`MEDIA_ALBUM`), or an HD copy
/// (`HD_IMAGE_DUAL_UPLOAD`, `HD_VIDEO_DUAL_UPLOAD`). The association goes on the outer message, as
/// WhatsApp Web sends it (the library's `wrap_as_album_child`).
pub(super) fn child_of(inner: wa::Message, parent: wa::MessageKey, kind: AssociationType) -> wa::Message {
    let association = wa::MessageAssociation {
        association_type: Some(kind),
        parent_message_key: MessageField::some(parent),
        ..Default::default()
    };
    wa::Message {
        associated_child_message: MessageField::some(wa::message::FutureProofMessage { message: MessageField::some(inner) }),
        message_context_info: MessageField::some(wa::MessageContextInfo {
            message_association: MessageField::some(association),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// A file's message as it goes in the chat `to`: in its album if it has one.
pub(super) fn message_of(ready: &Ready, quoted: Option<&Quoted>, to: &str) -> wa::Message {
    let message = file_message(ready, quoted);
    match &ready.album {
        Some(album) => child_of(message, own_key(to, album), AssociationType::MEDIA_ALBUM),
        None => message,
    }
}

/// The HD copy of message `parent` (UX-CHAT-35), which goes after it as a message of its own.
pub(super) fn hd_copy_of(ready: &Ready, to: &str, parent: &str) -> wa::Message {
    let kind = if ready.kind == outgoing::IMAGE { AssociationType::HD_IMAGE_DUAL_UPLOAD } else { AssociationType::HD_VIDEO_DUAL_UPLOAD };
    let inner = file_message(&Ready { caption: None, album: None, ..ready.clone() }, None);
    child_of(inner, own_key(to, parent), kind)
}

/// An album's header: how many photos and videos follow.
pub(super) fn album_header(images: u32, videos: u32) -> wa::Message {
    wa::Message {
        album_message: MessageField::some(wa::message::AlbumMessage {
            expected_image_count: Some(images),
            expected_video_count: Some(videos),
            ..Default::default()
        }),
        ..Default::default()
    }
}
