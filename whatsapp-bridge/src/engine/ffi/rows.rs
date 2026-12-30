//! What the `pe_` exports hand to the app, as JSON (decided for the bridge on 2026-12-09, measured
//! since). Only this file knows the format, so a binary one can take its place later.
//! `People.Interop/Engine/EngineRows.cs` reads it; keep the two in step.

use crate::engine::query::Person;
use crate::engine::query::chats::{Chat, Changes, Preview, Unread};
use crate::engine::session::typing::Typist;
use crate::engine::session::{End, Phase, Status};
use serde_json::{Value, json};

pub(super) fn person(person: &Person) -> Value {
    json!({ "id": person.id, "jid": person.jid, "name": person.name, "saved": person.saved, "firstName": person.first_name, "hiddenNumber": person.hidden_number, "verified": person.verified })
}

fn preview(preview: &Preview) -> Value {
    json!({
        "msgId": preview.msg_id,
        "kind": preview.kind,
        "text": preview.text,
        "fileName": preview.file_name,
        "durationMs": preview.duration_ms,
        "revoked": preview.revoked,
        "ack": preview.ack,
        "sendError": preview.send_error,
        "sender": person(&preview.sender),
        // A reaction newer than the message, which the row shows instead (C4 item 4).
        "reaction": preview.reaction.as_deref().and_then(|text| serde_json::from_str::<Value>(text).ok()),
        // A notice that is the line (C5 retest): its details and people, as an open chat has them.
        "notice": preview.notice.as_deref().and_then(|text| serde_json::from_str::<Value>(text).ok()),
        // The names of the people the words mention, by their digits (C5 retest).
        "mentions": preview.mentions.as_deref().and_then(|text| serde_json::from_str::<Value>(text).ok()),
        // The album's photos and videos (C5 retest).
        "album": preview.album.as_deref().and_then(|text| serde_json::from_str::<Value>(text).ok()),
    })
}

pub(super) fn chat(chat: &Chat) -> Value {
    json!({
        "id": chat.id,
        "kind": chat.kind,
        "folder": chat.folder,
        "pinnedTsMs": chat.pinned_ts_ms,
        "lastTsMs": chat.last_ts_ms,
        "shownMs": chat.shown_ms,
        "jid": chat.jid,
        "title": chat.title,
        "avatarId": chat.avatar_id,
        "unread": chat.unread,
        "markedUnread": chat.marked_unread,
        "mutedUntilMs": chat.muted_until_ms,
        "ephemeralExpiryS": chat.ephemeral_expiry_s,
        "historyComplete": chat.history_complete,
        // 0 the user can write; 1 only admins can; 2 the user left; 3 a broadcast list (plan D1).
        "writing": chat.writing,
        "person": chat.person.as_ref().map(person),
        "preview": chat.preview.as_ref().map(preview),
        // The file's name in the avatars folder; "pictureDue": the app asks with `pe_picture` (C3b).
        "picture": chat.picture.as_ref().and_then(|p| p.local_path.as_deref()),
        "pictureDue": picture_due(chat),
        // The draft the row shows, "Draft: …", dated `lastTsMs` (D2).
        "draft": chat.draft.as_ref().map(|(text, _)| text),
    })
}

fn picture_due(chat: &Chat) -> bool {
    use crate::engine::media::pictures::DAY_MS;
    chat.kind != 2 && chat.picture.as_ref().is_none_or(|p| crate::engine::ingest::now_ms() - p.asked_ms >= DAY_MS)
}

/// A page of chats, and the revision it was read at: changes are asked for from there.
pub(super) fn page(rev: i64, chats: &[Chat]) -> String {
    json!({ "rev": rev, "chats": chats.iter().map(chat).collect::<Vec<_>>() }).to_string()
}

/// `history_waiting`: pieces of history the phone sent that aren't stored yet.
pub(super) fn changes(changes: &Changes, history_waiting: i64) -> String {
    json!({
        "rev": changes.rev,
        "chats": changes.chats.iter().map(chat).collect::<Vec<_>>(),
        "merged": changes.merged.iter().map(|(gone, into)| json!({ "gone": gone, "into": into })).collect::<Vec<_>>(),
        "people": changes.people,
        "historyWaiting": history_waiting,
    })
    .to_string()
}

/// `archived`: chats in the archive; `archived_unread`: those with something unread.
pub(super) fn unread(unread: Unread, archived: i64, archived_unread: i64) -> String {
    json!({ "chats": unread.chats, "messages": unread.messages, "archived": archived, "archivedUnread": archived_unread })
        .to_string()
}

/// An event of the bridge's stream. The code to scan goes to the screen and nowhere else.
pub(super) fn status(status: &Status) -> String {
    let mut event = json!({ "type": "engineStatus", "catchingUp": status.catching_up });
    let (phase, more) = match &status.phase {
        Phase::Connecting => ("connecting", json!({})),
        Phase::Linking { code, valid } => {
            ("linking", json!({ "code": code, "validMs": u64::try_from(valid.as_millis()).unwrap_or(u64::MAX) }))
        }
        Phase::Connected => ("connected", json!({})),
        Phase::Ended(end) => ("ended", ended(end)),
    };
    event["phase"] = phase.into();
    if let (Some(event), Value::Object(more)) = (event.as_object_mut(), more) {
        event.extend(more);
    }
    event.to_string()
}

fn ended(end: &End) -> Value {
    match end {
        End::NotLinked => json!({ "end": "notLinked" }),
        End::LoggedOut(why) => json!({
            "end": "loggedOut", "logoutCode": why.code, "onConnect": why.on_connect, "deviceRemoved": why.device_removed,
        }),
        End::Replaced => json!({ "end": "replaced" }),
        End::Banned(left) => {
            json!({ "end": "banned", "bannedForMs": u64::try_from(left.as_millis()).unwrap_or(u64::MAX) })
        }
        End::Outdated => json!({ "end": "outdated" }),
        End::Refused => json!({ "end": "refused" }),
    }
}

/// The user's changes WhatsApp didn't take (D2b), for the conversation bar: the chat, the message
/// and what it was ("react", "edit", "deleteForEveryone", "deleteForMe", "star", "pin", "unpin"); for
/// the chat list, a change to a chat given up (E1), with message 0 ("mute", "unmute").
pub(super) fn refusals(refused: &[crate::engine::changes::Refusal]) -> String {
    let refused: Vec<Value> = refused.iter().map(|one| json!({ "chat": one.chat, "id": one.msg, "kind": one.kind })).collect();
    json!({ "type": "engineRefused", "refused": refused }).to_string()
}

/// Also an event: who types now, by chat (D2). The whole list each time; only the newest matters.
pub(super) fn typing(typists: &[Typist]) -> String {
    let mut chats: Vec<(i64, Vec<Value>)> = Vec::new();
    for typist in typists {
        let who = json!({ "person": person(&typist.person), "audio": typist.audio });
        match chats.last_mut() {
            Some((chat, who_types)) if *chat == typist.chat => who_types.push(who),
            _ => chats.push((typist.chat, vec![who])),
        }
    }
    let chats: Vec<Value> = chats.into_iter().map(|(chat, who)| json!({ "id": chat, "who": who })).collect();
    json!({ "type": "engineTyping", "chats": chats }).to_string()
}

/// Also an event: messages from others that came live and are worth a notification (D5a), and
/// reactions to the user's own messages with their emoji (`UX-NOTIF-19`). No names or words: the app
/// reads those as the chat list shows them. The event isn't logged (SEC-LOG-01).
pub(super) fn incoming(incoming: &[crate::engine::query::incoming::Incoming]) -> String {
    let messages: Vec<Value> = incoming
        .iter()
        .map(|one| match &one.emoji {
            Some(emoji) if one.reactor != 0 => json!({
                "chat": one.chat, "id": one.msg, "tsMs": one.ts_ms, "locked": one.locked,
                "reactor": one.reactor, "emoji": emoji, "atMs": one.at_ms,
            }),
            _ => json!({ "chat": one.chat, "id": one.msg, "tsMs": one.ts_ms, "locked": one.locked }),
        })
        .collect();
    json!({ "type": "engineIncoming", "messages": messages }).to_string()
}

/// Also an event: the store has something newer than `rev`. Only the newest one matters.
pub(super) fn committed(rev: i64) -> String {
    json!({ "type": "engineRev", "rev": rev }).to_string()
}

