//! Replies the user sends (plan-09 stage D2): which message a text answers, kept with the message as
//! a received reply keeps it (`message.quoted_*`), and what goes with it to WhatsApp, as the phone
//! sends it: the answered message's ID, its sender, and a copy of it for the bubble's quote. The copy
//! is built from the store (`session::sending`); it never needs the file itself.

use super::batch::Batch;
use super::store::StoreError;
use super::store::sql::{row, sql};
use diesel::sql_types::{BigInt, Binary, Nullable, Text};
use diesel::sqlite::SqliteConnection;
use whatsapp_rust::buffa::MessageField;
use whatsapp_rust::waproto::whatsapp as wa;

/// The longest copy of the answered message's words kept with the reply, as for a received one.
const MAX_PREVIEW: i64 = 300;

/// Kinds that can't be answered: nothing yet, a notice, one this version can't show, one that can't
/// be decrypted yet, a view-once (`ingest::content::Kind`).
const NOT_ANSWERABLE: &str = "0, 16, 17, 18, 19";

/// Message `quoted` of `chat` becomes what reply `msg_id` answers. `false`: it can't be answered
/// (gone, deleted, revoked, in another chat): the text goes without a quote, as the phone does when
/// the message went while the reply was typed.
pub(crate) fn answer(b: &mut Batch, msg_id: i64, chat: i64, quoted: i64) -> Result<bool, StoreError> {
    if let Some(album) = album_of(b.c, chat, quoted)? {
        // A grid's photo or video: the reply answers the whole album, by its header's ID, as the phone's
        // replies to a grid do (d9 retest, UX-CHAT-125). The store may not have the header itself.
        let changed = sql!(
            b.c,
            &format!(
                "UPDATE message SET (quoted_wa_id, quoted_sender_key, quoted_kind, quoted_preview) = (
                     SELECT ?, q.sender_key, 0, NULL FROM message AS q WHERE q.msg_id = ?)
                 WHERE msg_id = ? AND EXISTS (
                     SELECT 1 FROM message AS q WHERE q.msg_id = ? AND q.chat_id = ? AND q.revoked = 0 AND q.deleted_for_me = 0
                         AND q.kind NOT IN ({NOT_ANSWERABLE}))"
            ),
            album.as_str(),
            quoted,
            msg_id,
            quoted,
            chat,
        )?;
        return Ok(changed > 0);
    }
    let changed = sql!(
        b.c,
        &format!(
            "UPDATE message SET (quoted_wa_id, quoted_sender_key, quoted_kind, quoted_preview) = (
                 SELECT q.wa_id, q.sender_key, q.kind, substr(coalesce(q.text, q.caption, f.file_name), 1, {MAX_PREVIEW})
                 FROM message AS q LEFT JOIN media AS f ON f.msg_id = q.msg_id WHERE q.msg_id = ?)
             WHERE msg_id = ? AND EXISTS (
                 SELECT 1 FROM message AS q WHERE q.msg_id = ? AND q.chat_id = ? AND q.revoked = 0 AND q.deleted_for_me = 0
                     AND q.kind NOT IN ({NOT_ANSWERABLE}))"
        ),
        quoted,
        msg_id,
        quoted,
        chat,
    )?;
    Ok(changed > 0)
}

/// The album's header ID when message `quoted` is a photo or video shown in a grid: one of at least two
/// of its sender's items of that album still in `chat` (`ConversationAlbums.Smallest`).
fn album_of(c: &mut SqliteConnection, chat: i64, quoted: i64) -> Result<Option<String>, StoreError> {
    Ok(row!(
        c,
        Nullable<Text>,
        "SELECT json_extract(q.details, '$.album') FROM message AS q
         WHERE q.msg_id = ? AND q.chat_id = ? AND q.kind IN (2, 3) AND json_valid(q.details)
           AND json_extract(q.details, '$.album') IS NOT NULL
           AND (SELECT count(*) FROM message AS a WHERE a.chat_id = q.chat_id AND a.sender_key = q.sender_key AND a.kind IN (2, 3)
                    AND a.revoked = 0 AND a.deleted_for_me = 0 AND json_valid(a.details)
                    AND json_extract(a.details, '$.album') = json_extract(q.details, '$.album')) >= 2",
        quoted,
        chat,
    )?
    .flatten())
}

/// Whether message `quoted` can be answered in `chat`: the draft keeps only such a one.
pub(crate) fn answerable(c: &mut SqliteConnection, chat: i64, quoted: i64) -> Result<bool, StoreError> {
    let found = row!(
        c,
        BigInt,
        &format!(
            "SELECT count(*) FROM message WHERE msg_id = ? AND chat_id = ? AND revoked = 0 AND deleted_for_me = 0
                 AND kind NOT IN ({NOT_ANSWERABLE})"
        ),
        quoted,
        chat,
    )?;
    Ok(found.unwrap_or(0) > 0)
}

/// What a reply carries about the message it answers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Quoted {
    pub(crate) wa_id: String,
    /// Who wrote it, as WhatsApp addresses them: the LID first, as the chats go; the user's own ID
    /// for the user's messages.
    pub(crate) participant: Option<String>,
    /// `ingest::content::Kind`.
    pub(crate) kind: i64,
    pub(crate) text: Option<String>,
    pub(crate) caption: Option<String>,
    pub(crate) mime: Option<String>,
    pub(crate) file_name: Option<String>,
    pub(crate) size: Option<i64>,
    pub(crate) width: Option<i64>,
    pub(crate) height: Option<i64>,
    pub(crate) duration_ms: Option<i64>,
    pub(crate) direct_path: Option<String>,
    pub(crate) media_key: Option<Vec<u8>>,
    pub(crate) file_sha256: Option<Vec<u8>>,
    pub(crate) file_enc_sha256: Option<Vec<u8>>,
    pub(crate) thumbnail: Option<Vec<u8>>,
    /// The words the store has for a kind that goes as text (a place's name, a contact's).
    pub(crate) words: Option<String>,
    /// Whom its words mention, as WhatsApp addresses them, and whether they mention everyone: the
    /// other side shows names in the quote only with them (D2 test: the phone showed "@" and digits).
    pub(crate) mentions: Vec<String>,
    pub(crate) everyone: bool,
    /// A whole album answered (kind 0, its header): how many photos and videos it has here.
    pub(crate) album: Option<(u32, u32)>,
}

/// The mentions kept in a message's details (`ingest::content::with_mentions`).
fn mentions_of(details: Option<&str>) -> (Vec<String>, bool) {
    let Some(details) = details.and_then(|details| serde_json::from_str::<serde_json::Value>(details).ok()) else {
        return (Vec::new(), false);
    };
    let mentions = details
        .get("mentions")
        .and_then(serde_json::Value::as_array)
        .map(|all| all.iter().filter_map(|jid| jid.as_str().map(str::to_owned)).collect())
        .unwrap_or_default();
    (mentions, details.get("everyone").and_then(serde_json::Value::as_bool).unwrap_or_default())
}

/// What reply `msg_id` answers, as it goes, if it answers anything. A message that went since is still
/// answered: its copy was kept with the reply.
pub(crate) fn quoted(c: &mut SqliteConnection, msg_id: i64) -> Result<Option<Quoted>, StoreError> {
    type Columns = (
        Text,
        Nullable<Text>,
        BigInt,
        Nullable<Text>,
        Nullable<Text>,
        Nullable<Text>,
        Nullable<Text>,
        Nullable<BigInt>,
        Nullable<BigInt>,
        Nullable<BigInt>,
        Nullable<BigInt>,
        Nullable<Text>,
        Nullable<Binary>,
        Nullable<Binary>,
        Nullable<Binary>,
        Nullable<Binary>,
        Nullable<Text>,
        Nullable<Text>,
        Nullable<Text>,
    );
    type Row = (
        String,
        Option<String>,
        i64,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<String>,
        Option<Vec<u8>>,
        Option<Vec<u8>>,
        Option<Vec<u8>>,
        Option<Vec<u8>>,
        Option<String>,
        Option<String>,
        Option<String>,
    );
    let found = super::store::sql::rows::<Columns, Row>(
        c,
        "SELECT r.quoted_wa_id, coalesce(p.lid, p.pn), coalesce(q.kind, r.quoted_kind),
                coalesce(q.text, CASE WHEN q.msg_id IS NULL AND coalesce(r.quoted_kind, 1) = 1 THEN r.quoted_preview END),
                coalesce(q.caption, CASE WHEN q.msg_id IS NULL AND r.quoted_kind <> 1 THEN r.quoted_preview END),
                f.mime, f.file_name, f.size, f.width, f.height, f.duration_ms, f.direct_path, f.media_key,
                f.file_sha256, f.file_enc_sha256, t.jpeg,
                CASE q.kind WHEN 10 THEN coalesce(json_extract(q.details, '$.name'), json_extract(q.details, '$.address'))
                            WHEN 12 THEN json_extract(q.details, '$[0].name') ELSE r.quoted_preview END,
                q.details,
                CASE WHEN coalesce(q.kind, r.quoted_kind) = 0 THEN (
                    SELECT printf('%d,%d', coalesce(sum(a.kind = 2), 0), coalesce(sum(a.kind = 3), 0)) FROM message AS a
                    WHERE a.chat_id = r.chat_id AND a.sender_key = r.quoted_sender_key AND a.kind IN (2, 3) AND json_valid(a.details)
                      AND json_extract(a.details, '$.album') = r.quoted_wa_id) END
         FROM message AS r
         LEFT JOIN person AS p ON p.person_id = r.quoted_sender_key
         LEFT JOIN message AS q ON q.chat_id = r.chat_id AND q.wa_id = r.quoted_wa_id AND q.sender_key = r.quoted_sender_key
         LEFT JOIN media AS f ON f.msg_id = q.msg_id
         LEFT JOIN thumbnail AS t ON t.msg_id = q.msg_id
         WHERE r.msg_id = ? AND r.quoted_wa_id IS NOT NULL",
        &[msg_id.into()],
    )?;
    Ok(found.into_iter().next().map(
        |(wa_id, participant, kind, text, caption, mime, file_name, size, width, height, duration_ms, direct_path, media_key, file_sha256, file_enc_sha256, thumbnail, words, details, album)| {
            let (mentions, everyone) = mentions_of(details.as_deref());
            let album = album.and_then(|counts| {
                let (photos, videos) = counts.split_once(',')?;
                Some((photos.parse().ok()?, videos.parse().ok()?)).filter(|&(p, v): &(u32, u32)| p + v > 0)
            });
            Quoted {
            wa_id,
            participant,
            kind,
            text,
            caption,
            mime,
            file_name,
            size,
            width,
            height,
            duration_ms,
            direct_path,
            media_key,
            file_sha256,
            file_enc_sha256,
            thumbnail,
            words,
            mentions,
            everyone,
            album,
            }
        },
    ))
}

/// Who the copy's words mention, in its context, as the phone sends it; none without mentions.
fn mentioning(q: &Quoted) -> MessageField<wa::ContextInfo> {
    if q.mentions.is_empty() && !q.everyone {
        return MessageField::none();
    }
    MessageField::some(wa::ContextInfo {
        mentioned_jid: q.mentions.clone(),
        non_jid_mentions: q.everyone.then_some(1),
        ..Default::default()
    })
}

/// What goes with a reply to WhatsApp: the answered message's ID and sender, and a copy of it, as the
/// phone sends one, so that the other side shows the quote even without the message. The copy has
/// what the store has: the words, a picture's thumbnail, and the file's keys, which let the other
/// side open it as it would the message itself. A kind this version can't rebuild goes as its words.
/// The reply says it was chosen by the user (`quotedType` EXPLICIT), as every reply from the phone
/// does: 870 of 870 in a recorded history (d10 test of 2026-12-29: the phone showed a reply to a grid
/// from People without "6 photos"; this was the one field that differed, which is a guess at the cause).
pub(crate) fn context_info(quoted: &Quoted) -> wa::ContextInfo {
    wa::ContextInfo {
        stanza_id: Some(quoted.wa_id.clone()),
        participant: quoted.participant.clone(),
        quoted_message: copy(quoted).map_or_else(MessageField::none, MessageField::some),
        quoted_type: Some(wa::context_info::QuotedType::EXPLICIT),
        ..Default::default()
    }
}

fn copy(q: &Quoted) -> Option<wa::Message> {
    let seconds = q.duration_ms.and_then(|ms| u32::try_from(ms / 1000).ok());
    let size = q.size.and_then(|size| u64::try_from(size).ok());
    let (width, height) = (q.width.and_then(|w| u32::try_from(w).ok()), q.height.and_then(|h| u32::try_from(h).ok()));
    let message = match q.kind {
        // A whole grid: the album message, as the phone's replies to a grid carry it.
        0 if q.album.is_some() => {
            let (photos, videos) = q.album.unwrap_or_default();
            wa::Message {
                album_message: MessageField::some(wa::message::AlbumMessage {
                    expected_image_count: Some(photos),
                    expected_video_count: Some(videos),
                    ..Default::default()
                }),
                ..Default::default()
            }
        }
        2 => wa::Message {
            image_message: MessageField::some(wa::message::ImageMessage {
                mimetype: q.mime.clone(),
                caption: q.caption.clone(),
                file_length: size,
                width,
                height,
                direct_path: q.direct_path.clone(),
                media_key: q.media_key.clone(),
                file_sha256: q.file_sha256.clone(),
                file_enc_sha256: q.file_enc_sha256.clone(),
                jpeg_thumbnail: q.thumbnail.clone(),
                context_info: mentioning(q),
                ..Default::default()
            }),
            ..Default::default()
        },
        3 | 4 | 5 => {
            let video = wa::message::VideoMessage {
                mimetype: q.mime.clone(),
                caption: q.caption.clone(),
                file_length: size,
                width,
                height,
                seconds,
                gif_playback: (q.kind == 5).then_some(true),
                direct_path: q.direct_path.clone(),
                media_key: q.media_key.clone(),
                file_sha256: q.file_sha256.clone(),
                file_enc_sha256: q.file_enc_sha256.clone(),
                jpeg_thumbnail: q.thumbnail.clone(),
                context_info: mentioning(q),
                ..Default::default()
            };
            if q.kind == 4 {
                wa::Message { ptv_message: MessageField::some(video), ..Default::default() }
            } else {
                wa::Message { video_message: MessageField::some(video), ..Default::default() }
            }
        }
        6 | 7 => wa::Message {
            audio_message: MessageField::some(wa::message::AudioMessage {
                mimetype: q.mime.clone(),
                file_length: size,
                seconds,
                ptt: Some(q.kind == 7),
                direct_path: q.direct_path.clone(),
                media_key: q.media_key.clone(),
                file_sha256: q.file_sha256.clone(),
                file_enc_sha256: q.file_enc_sha256.clone(),
                ..Default::default()
            }),
            ..Default::default()
        },
        8 => wa::Message {
            document_message: MessageField::some(wa::message::DocumentMessage {
                mimetype: q.mime.clone(),
                caption: q.caption.clone(),
                file_name: q.file_name.clone(),
                file_length: size,
                direct_path: q.direct_path.clone(),
                media_key: q.media_key.clone(),
                file_sha256: q.file_sha256.clone(),
                file_enc_sha256: q.file_enc_sha256.clone(),
                jpeg_thumbnail: q.thumbnail.clone(),
                context_info: mentioning(q),
                ..Default::default()
            }),
            ..Default::default()
        },
        9 => wa::Message {
            sticker_message: MessageField::some(wa::message::StickerMessage {
                mimetype: q.mime.clone(),
                file_length: size,
                width,
                height,
                direct_path: q.direct_path.clone(),
                media_key: q.media_key.clone(),
                file_sha256: q.file_sha256.clone(),
                file_enc_sha256: q.file_enc_sha256.clone(),
                ..Default::default()
            }),
            ..Default::default()
        },
        _ => {
            let words = q.text.clone().or_else(|| q.caption.clone()).or_else(|| q.words.clone())?;
            match mentioning(q) {
                // Mentions go in an extended text's context, which plain `conversation` text lacks.
                context if context.is_set() => wa::Message {
                    extended_text_message: MessageField::some(wa::message::ExtendedTextMessage {
                        text: Some(words),
                        context_info: context,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                _ => wa::Message { conversation: Some(words), ..Default::default() },
            }
        }
    };
    Some(message)
}