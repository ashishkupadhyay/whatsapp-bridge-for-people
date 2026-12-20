//! Groups: their name, members and settings.

use super::content::{Body, Content, Kind};
use super::messages::{self, Arrival, notice};
use crate::engine::batch::Batch;
use crate::engine::identity::{self, Ids, ME, clip};
use crate::engine::store::StoreError;
use crate::engine::store::sql::sql;
use wa::group_participant::Rank;
use whatsapp_rust::types::events::GroupUpdate;
use whatsapp_rust::wacore::stanza::groups::{GroupNotificationAction as Change, GroupParticipantInfo};
use whatsapp_rust::waproto::whatsapp as wa;

const MAX_TITLE: usize = 1024;
// `member.role`.
const MEMBER: i64 = 0;
const ADMIN: i64 = 1;
const CREATOR: i64 = 2;

/// `from_history`: the history is older than what came live, so it only fills an empty title.
pub(crate) fn set_title(b: &mut Batch, chat: i64, title: Option<&str>, from_history: bool) -> Result<(), StoreError> {
    let Some(title) = title.map(|title| clip(title.trim(), MAX_TITLE)).filter(|title| !title.is_empty()) else {
        return Ok(());
    };
    let set = "UPDATE chat SET title = ? WHERE chat_id = ? AND title IS NOT ? AND (title IS NULL OR ?)";
    if sql!(b.c, set, title, chat, title, !from_history)? > 0 {
        b.touch(chat);
    }
    Ok(())
}

/// The whole list, as the phone sends it with the history.
pub(crate) fn set_members(b: &mut Batch, chat: i64, conversation: &wa::Conversation) -> Result<(), StoreError> {
    sql!(b.c, "DELETE FROM member WHERE chat_id = ?", chat)?;
    for member in &conversation.participant {
        let role = match member.rank {
            Some(Rank::ADMIN) => ADMIN,
            Some(Rank::SUPERADMIN) => CREATOR,
            Some(Rank::REGULAR) | None => MEMBER,
        };
        if let Some(person) = identity::person(b, &Ids::parse([Some(member.user_jid.as_str())]))? {
            set_role(b, chat, person, role)?;
        }
    }
    Ok(())
}

pub(crate) fn update(b: &mut Batch, update: &GroupUpdate) -> Result<(), StoreError> {
    let Some(chat) = identity::chat(b, &update.group_jid, None)? else { return Ok(()) };
    let by = identity::person(b, &Ids::of([&update.participant, &update.participant_pn].into_iter().flatten()))?;
    let mut values = Vec::new();
    match &*update.action {
        Change::Add { participants, .. } => values = change_members(b, chat, participants, Some(MEMBER))?,
        Change::Remove { participants, .. } => values = change_members(b, chat, participants, None)?,
        Change::Promote { participants } => values = change_members(b, chat, participants, Some(ADMIN))?,
        Change::Demote { participants } => values = change_members(b, chat, participants, Some(MEMBER))?,
        Change::Subject { subject, .. } => {
            set_title(b, chat, Some(subject), false)?;
            values.push(clip(subject, MAX_TITLE).to_owned());
        }
        Change::Ephemeral { expiration, .. } => {
            sql!(b.c, "UPDATE chat SET ephemeral_expiry_s = ? WHERE chat_id = ?", i64::from(*expiration), chat)?;
            values.push(expiration.to_string());
        }
        _ => {}
    }
    b.touch(chat);
    let Some(id) = &update.notification_id else { return Ok(()) };
    let arrival = Arrival {
        chat,
        sender: by.unwrap_or(ME),
        wa_id: &format!("{id}.{}", update.action_index),
        ts_ms: update.timestamp.timestamp_millis(),
        ack: 0,
        starred: false,
        expires_ms: 0,
        by_admin: false,
    };
    let body = Body { details: notice(update.action.tag_name(), &values), ..Body::of(Kind::System) };
    messages::apply(b, &arrival, Content::Message(body))
}

/// Gives these people a role, or takes them out of the group. Returns their IDs for the notice.
fn change_members(
    b: &mut Batch,
    chat: i64,
    people: &[GroupParticipantInfo],
    role: Option<i64>,
) -> Result<Vec<String>, StoreError> {
    for info in people {
        let ids = Ids::of([Some(&info.jid), info.phone_number.as_ref(), info.lid.as_ref()].into_iter().flatten());
        let Some(person) = identity::person(b, &ids)? else { continue };
        if let Some(role) = role {
            set_role(b, chat, person, role)?;
        } else {
            sql!(b.c, "DELETE FROM member WHERE chat_id = ? AND person_id = ?", chat, person)?;
        }
    }
    Ok(people.iter().map(|info| info.jid.to_non_ad_string()).collect())
}

fn set_role(b: &mut Batch, chat: i64, person: i64, role: i64) -> Result<(), StoreError> {
    sql!(
        b.c,
        "INSERT INTO member (chat_id, person_id, role) VALUES (?, ?, ?)
         ON CONFLICT (chat_id, person_id) DO UPDATE SET role = excluded.role",
        chat,
        person,
        role,
    )?;
    Ok(())
}
