//! An open chat's messages as JSON for the app (plan-09 stage C2), like `rows.rs` for the chat list.
//! `People.Core/Engine/MessageRows.cs` reads it; keep the two in step.

use super::rows::person;
use crate::engine::query::Person;
use crate::engine::query::messages::{Changes, Media, Message, Opening, Page, Place, Preview, Quote, Reaction};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::Path;

/// The people that notices name, by the ID they name them with.
pub(super) type Named = HashMap<String, Person>;

fn place(place: Place) -> Value {
    json!({ "tsMs": place.ts_ms, "id": place.id })
}

fn quote(quote: &Quote) -> Value {
    json!({ "waId": quote.wa_id, "kind": quote.kind, "preview": quote.preview, "sender": quote.sender.as_ref().map(person) })
}

fn media(media: &Media) -> Value {
    json!({
        "state": media.state,
        "hd": media.hd,
        "mime": media.mime,
        "fileName": media.file_name,
        "size": media.size,
        "width": media.width,
        "height": media.height,
        "durationMs": media.duration_ms,
        "waveform": media.waveform.as_deref().map(|bytes| STANDARD.encode(bytes)),
        "localPath": media.local_path,
    })
}

fn preview(preview: &Preview) -> Value {
    json!({ "state": preview.state, "width": preview.width, "height": preview.height, "localPath": preview.local_path })
}

fn reaction(reaction: &Reaction) -> Value {
    json!({ "emoji": reaction.emoji, "tsMs": reaction.ts_ms, "sender": person(&reaction.sender) })
}

fn message(message: &Message, named: &Named) -> Value {
    let row = &message.row;
    let mut details: Option<Value> = row.details.as_deref().and_then(|details| serde_json::from_str(details).ok());
    // A business message's title, footer and buttons go with its other details (plan-09 C4, item 3).
    if let Some(template) = &message.template {
        let all = details.get_or_insert_with(|| json!({}));
        if all.is_object() {
            all["template"] = template.clone();
        }
    }
    // For a notice, the people among its values, in their order; null for a value that isn't one.
    let people = details.as_ref().and_then(|details| details.get("values")?.as_array()).map(|values| {
        values.iter().map(|value| value.as_str().and_then(|id| named.get(id)).map(person)).collect::<Vec<_>>()
    });
    json!({
        "id": row.id,
        "waId": row.wa_id,
        "tsMs": row.ts_ms,
        "tsSource": row.ts_source,
        "kind": row.kind,
        "text": row.text,
        "caption": row.caption,
        "details": details,
        "named": people.filter(|_| !named.is_empty()),
        "forwarded": row.forwarded,
        "ack": row.ack,
        "sendError": row.send_error,
        "editedTsMs": row.edited_ts_ms,
        "expiresMs": row.expires_ms,
        "revoked": row.revoked,
        "starred": row.starred,
        "hasThumbnail": row.has_thumbnail,
        "sender": person(&message.sender),
        "quote": message.quote.as_ref().map(quote),
        "media": message.media.as_ref().map(media),
        "preview": message.preview.as_ref().map(preview),
        "reactions": message.reactions.iter().map(reaction).collect::<Vec<_>>(),
    })
}

fn messages(messages: &[Message], named: &Named) -> Value {
    Value::Array(messages.iter().map(|one| message(one, named)).collect())
}

/// A chat as it opens: where it was read, its members, and its newest messages.
pub(super) fn opened(rev: i64, opening: &Opening, page: &Page, named: &Named) -> String {
    json!({
        "rev": rev,
        "read": place(opening.read),
        "unread": opening.unread,
        "members": opening.members.iter().map(person).collect::<Vec<_>>(),
        "movedTo": opening.moved_to,
        "messages": messages(&page.messages, named),
        "more": page.more,
    })
    .to_string()
}

pub(super) fn page(rev: i64, page: &Page, named: &Named) -> String {
    json!({ "rev": rev, "messages": messages(&page.messages, named), "more": page.more }).to_string()
}

pub(super) fn changes(changes: &Changes, named: &Named) -> String {
    json!({
        "rev": changes.rev,
        "messages": messages(&changes.messages, named),
        "gone": changes.gone,
        "count": changes.count,
        "people": changes.people,
        "movedTo": changes.moved_to,
    })
    .to_string()
}

/// The small picture a message carries, if it has one.
pub(super) fn thumbnail(bytes: Option<&[u8]>) -> String {
    json!({ "data": bytes.map(|bytes| STANDARD.encode(bytes)) }).to_string()
}

/// `false`: it was read that far already.
pub(super) fn marked(marked: bool) -> String {
    json!({ "marked": marked }).to_string()
}

/// Where a received file is.
pub(super) fn downloaded(path: &Path) -> String {
    json!({ "path": path.to_string_lossy() }).to_string()
}

/// A chat's downloaded files: how many, and their bytes.
pub(super) fn chat_media((files, bytes): (i64, i64)) -> String {
    json!({ "files": files, "bytes": bytes }).to_string()
}

/// A person's photo's path and their chat with the user, each null when there is none (C3c).
pub(super) fn person_picture(picture: &crate::engine::media::pictures::PersonPicture) -> String {
    json!({ "path": picture.path.as_deref().map(|path| path.to_string_lossy()), "chat": picture.chat }).to_string()
}

/// A profile photo's path, or null when there is none to show.
pub(super) fn picture(path: Option<&Path>) -> String {
    json!({ "path": path.map(|path| path.to_string_lossy()) }).to_string()
}
