//! An open chat's messages as JSON for the app (plan-09 stage C2), like `rows.rs` for the chat list.
//! `People.Core/Engine/MessageRows.cs` reads it; keep the two in step.

use super::rows::person;
use crate::engine::query::mentions::{self, Named};
use crate::engine::query::messages::{Changes, Media, Message, Opening, Page, Pinned, Place, Preview, Quote, Reaction};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, json};
use std::path::Path;

fn place(place: Place) -> Value {
    json!({ "tsMs": place.ts_ms, "id": place.id })
}

fn quote(quote: &Quote) -> Value {
    json!({
        "waId": quote.wa_id,
        "kind": quote.kind,
        "preview": quote.preview,
        "sender": quote.sender.as_ref().map(person),
        "msgId": quote.msg_id,
        "hasThumbnail": quote.has_thumbnail,
        "durationMs": quote.duration_ms,
        "tsMs": quote.ts_ms,
    })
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
        "uploading": media.uploading,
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
        values.iter().map(|value| value.as_str().and_then(|id| named.people.get(id)).map(person)).collect::<Vec<_>>()
    });
    // The quote's words too: its mentions show as names (D2 test).
    let words = || [row.text.as_deref(), row.caption.as_deref(), message.quote.as_ref().and_then(|quote| quote.preview.as_deref())].into_iter().flatten();
    // The words' mentions the core knows, by their digits, with the person's chat (C4 item 5).
    let mut mentioned = serde_json::Map::new();
    for digits in words().flat_map(mentions::mentions) {
        if let Some((who, chat)) = named.mentioned(digits) {
            mentioned.insert(digits.to_owned(), json!({ "person": person(who), "chat": chat }));
        }
    }
    // The numbers in the words that have a chat here, by their digits as written.
    let numbers: serde_json::Map<String, Value> = words()
        .flat_map(mentions::phone_numbers)
        .filter_map(|(digits, _)| named.numbers.get(&digits).map(|&chat| (digits, json!(chat))))
        .collect();
    json!({
        "id": row.id,
        "waId": row.wa_id,
        "tsMs": row.ts_ms,
        "shownMs": row.shown_ms,
        "kept": row.kept,
        "pending": row.pending,
        "tsSource": row.ts_source,
        "kind": row.kind,
        "text": row.text,
        "caption": row.caption,
        "details": details,
        "named": people.filter(|_| !named.people.is_empty()),
        "mentioned": (!mentioned.is_empty()).then_some(Value::Object(mentioned)),
        "numbers": (!numbers.is_empty()).then_some(Value::Object(numbers)),
        "forwarded": row.forwarded,
        "ack": row.ack,
        "sendError": row.send_error,
        "editedTsMs": row.edited_ts_ms,
        "expiresMs": row.expires_ms,
        "revoked": row.revoked,
        "starred": row.starred,
        "hasThumbnail": row.has_thumbnail,
        "sender": person(&message.sender),
        "quote": message.quote.as_ref().map(|shown| {
            let mut shown = quote(shown);
            if let Some(album) = message.quoted_album {
                shown["album"] = json!({ "photos": album.photos, "videos": album.videos });
            }
            shown
        }),
        "media": message.media.as_ref().map(media),
        "preview": message.preview.as_ref().map(preview),
        "reactions": message.reactions.iter().map(reaction).collect::<Vec<_>>(),
        "albumReactions": (!message.album_reactions.is_empty()).then(|| message.album_reactions.iter().map(reaction).collect::<Vec<_>>()),
    })
}

/// A pin, for the bar under the chat's header (D2b): what the message is, enough for one line. A whole
/// album's pin is its header's row, with its photos and videos; its time is the first one's, where the
/// list goes.
fn pinned(pin: &Pinned) -> Value {
    let row = &pin.message.row;
    let album = pin.album.first().map(|first| {
        let videos = pin.album.iter().filter(|item| item.kind == 3).count();
        (first.ts_ms, json!({
            "photos": pin.album.len() - videos,
            "videos": videos,
            "items": pin.album.iter().map(|item| item.id).collect::<Vec<_>>(),
        }))
    });
    json!({
        "id": row.id,
        "tsMs": album.as_ref().map_or(row.ts_ms, |(ts_ms, _)| *ts_ms),
        "album": album.map(|(_, album)| album),
        "kind": row.kind,
        "text": row.text,
        "caption": row.caption,
        "details": row.details.as_deref().and_then(|details| serde_json::from_str::<Value>(details).ok()),
        "hasThumbnail": row.has_thumbnail,
        "sender": person(&pin.message.sender),
        "media": pin.message.media.as_ref().map(media),
        "pinnedMs": pin.pinned_ms,
        "endsMs": pin.ends_ms,
    })
}

fn pins(pins: &[Pinned]) -> Value {
    Value::Array(pins.iter().map(pinned).collect())
}

fn messages(messages: &[Message], named: &Named) -> Value {
    Value::Array(messages.iter().map(|one| message(one, named)).collect())
}

/// A chat as it opens: where it was read, its members, and its newest messages.
/// `draft`: the text the user left in the chat's message box (plan D1); `quoted`: the message its
/// reply bar answers (D2).
/// `pinned`: the chat's pins (D2b); `limits`: WhatsApp's own time for the Edit item, in seconds.
pub(super) fn opened(
    rev: i64,
    opening: &Opening,
    page: &Page,
    named: &Named,
    (draft, quoted): (Option<&str>, Option<&Message>),
    pinned: &[Pinned],
    edit_limit_s: i64,
) -> String {
    json!({
        "rev": rev,
        "read": place(opening.read),
        "unread": opening.unread,
        "markedUnread": opening.marked,
        "members": opening.members.iter().map(person).collect::<Vec<_>>(),
        "movedTo": opening.moved_to,
        "messages": messages(&page.messages, named),
        "more": page.more,
        "draft": draft,
        "draftQuoted": quoted.map(|quoted| message(quoted, named)),
        "admin": opening.admin,
        "canPin": opening.can_pin,
        "pins": pins(pinned),
        "editLimitS": edit_limit_s,
    })
    .to_string()
}

pub(super) fn page(rev: i64, page: &Page, named: &Named) -> String {
    json!({ "rev": rev, "messages": messages(&page.messages, named), "more": page.more }).to_string()
}

pub(super) fn changes(changes: &Changes, named: &Named, pinned: &[Pinned]) -> String {
    json!({
        "rev": changes.rev,
        "messages": messages(&changes.messages, named),
        "gone": changes.gone,
        "count": changes.count,
        "people": changes.people,
        "movedTo": changes.moved_to,
        "pins": pins(pinned),
    })
    .to_string()
}

/// `{"done": …}`: whether a change to a message was made (D2b); `false`, it can't be.
pub(super) fn done(done: bool) -> String {
    json!({ "done": done }).to_string()
}

/// An edit's answer: `{"done": true}`, or `{"done": false, "why": "tooLate" | "notEditable" | "badText"}`.
pub(super) fn edited(result: Result<(), crate::engine::changes::EditRefused>) -> String {
    use crate::engine::changes::EditRefused;
    match result {
        Ok(()) => json!({ "done": true }),
        Err(why) => {
            let why = match why {
                EditRefused::TooLate => "tooLate",
                EditRefused::NotEditable => "notEditable",
                EditRefused::BadText => "badText",
            };
            json!({ "done": false, "why": why })
        }
    }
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

/// Message info (D3): `null` for a message that isn't the user's or isn't here.
pub(super) fn message_info(info: Option<&crate::engine::query::info::Info>) -> String {
    let Some(info) = info else { return Value::Null.to_string() };
    let people: Vec<Value> = info
        .people
        .iter()
        .map(|got| {
            json!({ "person": super::rows::person(&got.person), "deliveredMs": got.delivered_ms, "readMs": got.read_ms, "playedMs": got.played_ms })
        })
        .collect();
    let hd = info.hd.map(|(width, height, size)| json!({ "width": width, "height": height, "size": size }));
    json!({ "group": info.group, "sentMs": info.sent_ms, "people": people, "hd": hd }).to_string()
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
