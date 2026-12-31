//! Groups: their name, members and settings.
//!
//! The history has member lists that are older than what came live, and for many groups none. So
//! every group's list is asked for once from WhatsApp's server (`Session` does that), and from then
//! on the live changes keep it right.

use super::content::{Body, Content, Kind};
use super::messages::{self, Arrival, notice};
use crate::engine::batch::Batch;
use crate::engine::identity::{self, Ids, ME, Name, clip};
use crate::engine::store::StoreError;
use crate::engine::store::sql::{row, rows, sql};
use diesel::sql_types::{BigInt, Text};
use diesel::sqlite::SqliteConnection;
use wa::group_participant::Rank;
use whatsapp_rust::features::GroupMetadata;
use whatsapp_rust::types::events::GroupUpdate;
use whatsapp_rust::wacore::stanza::groups::{GroupNotificationAction as Change, GroupParticipantInfo};
use whatsapp_rust::waproto::whatsapp as wa;

const MAX_TITLE: usize = 1024;
// `member.role`.
const MEMBER: i64 = 0;
const ADMIN: i64 = 1;
const CREATOR: i64 = 2;
// `chat.members_known`. 0: not asked for yet.
const KNOWN: i64 = 1;
const ASKED: i64 = 2;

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

/// The list the phone sends with the history. Good enough until the server gave the current one.
pub(crate) fn members_from_history(
    b: &mut Batch,
    chat: i64,
    conversation: &wa::Conversation,
) -> Result<(), StoreError> {
    let known = row!(b.c, BigInt, "SELECT members_known FROM chat WHERE chat_id = ?", chat)?;
    if conversation.participant.is_empty() || known == Some(KNOWN) {
        return Ok(());
    }
    let members = conversation.participant.iter().map(|member| {
        let role = match member.rank {
            Some(Rank::ADMIN) => ADMIN,
            Some(Rank::SUPERADMIN) => CREATOR,
            Some(Rank::REGULAR) | None => MEMBER,
        };
        (Ids::parse([Some(member.user_jid.as_str())]), role)
    });
    set_members(b, chat, members)
}

fn set_members(b: &mut Batch, chat: i64, members: impl Iterator<Item = (Ids, i64)>) -> Result<(), StoreError> {
    sql!(b.c, "DELETE FROM member WHERE chat_id = ?", chat)?;
    for (ids, role) in members {
        if let Some(person) = identity::person(b, &ids)? {
            set_role(b, chat, person, role)?;
        }
    }
    Ok(())
}

/// Groups whose members WhatsApp's server hasn't told yet. Also those it was asked about: only one
/// request runs at a time, so that one failed.
pub(crate) fn unknown(c: &mut SqliteConnection, at_most: i64) -> Result<Vec<String>, StoreError> {
    let groups = "SELECT jid FROM chat WHERE kind = 1 AND members_known <> ? ORDER BY last_ts_ms DESC LIMIT ?";
    rows::<Text, _>(c, groups, &[KNOWN.into(), at_most.into()])
}

/// Before the request, so that `answered` sees whether a change came in between.
pub(crate) fn asked(b: &mut Batch, group: &str) -> Result<(), StoreError> {
    sql!(b.c, "UPDATE chat SET members_known = ? WHERE jid = ?", ASKED, group)?;
    Ok(())
}

/// What the server said about a group. `None`: nothing, because the user isn't in it any more.
pub(crate) fn answered(b: &mut Batch, group: &str, answer: Option<&GroupMetadata>) -> Result<(), StoreError> {
    let chat = "UPDATE chat SET members_known = ? WHERE jid = ? AND members_known = ? RETURNING chat_id";
    // A change that came after the request may be missing in the answer. Then it is asked again.
    let Some(chat) = row!(b.c, BigInt, chat, KNOWN, group, ASKED)? else { return Ok(()) };
    let Some(answer) = answer else {
        // The server tells nothing of a group the user isn't in: the message box says so (plan D1).
        if sql!(b.c, "UPDATE chat SET not_member = 1 WHERE chat_id = ? AND not_member = 0", chat)? > 0 {
            b.touch(chat);
        }
        return Ok(());
    };
    // Who may send (plan D1): everyone, or only admins.
    sql!(b.c, "UPDATE chat SET announce = ?, not_member = 0 WHERE chat_id = ?", answer.is_announcement, chat)?;
    // Who may change the settings, pins among them (D2b): everyone, or only admins.
    sql!(b.c, "UPDATE chat SET admins_settings = ? WHERE chat_id = ?", answer.is_locked, chat)?;
    set_title(b, chat, answer.subject.as_deref(), false)?;
    let expiry = answer.ephemeral.and_then(|ephemeral| ephemeral.expiration).unwrap_or_default();
    sql!(b.c, "UPDATE chat SET ephemeral_expiry_s = ? WHERE chat_id = ?", i64::from(expiry), chat)?;
    let members = answer.participants.iter().map(|member| {
        let role = match (member.is_super_admin(), member.is_admin()) {
            (true, _) => CREATOR,
            (_, true) => ADMIN,
            _ => MEMBER,
        };
        (Ids::of([Some(&member.jid), member.phone_number.as_ref(), member.lid.as_ref()].into_iter().flatten()), role)
    });
    set_members(b, chat, members)?;
    for member in &answer.participants {
        let name = member.details.as_ref().and_then(|details| details.display_name.as_deref());
        let ids = Ids::of([Some(&member.jid), member.phone_number.as_ref(), member.lid.as_ref()].into_iter().flatten());
        name_from_server(b, &ids, name)?;
    }
    who_did_it(b, chat, answer)?;
    b.touch(chat);
    Ok(())
}

/// Within this of the time the server gives, a notice from the history is the change it names.
const SAME_CHANGE_S: i64 = 5;

// `chat.notices_ask` (schema 11): 1 the group has old "Someone" notices the server may name, asked
// about when the user opens it; 2 asked.
const NOTICES_DUE: i64 = 1;
const NOTICES_ASKED: i64 = 2;

/// Group `chat`'s JID when its old notices are still to be asked about (`session::notices`).
pub(crate) fn notices_due(c: &mut SqliteConnection, chat: i64) -> Result<Option<String>, StoreError> {
    row!(c, Text, "SELECT jid FROM chat WHERE chat_id = ? AND kind = 1 AND notices_ask = ? AND jid IS NOT NULL", chat, NOTICES_DUE)
}

/// The server's answer for group `chat`, asked for its old notices. `None`: the user isn't in it any
/// more, so there is nothing to learn. Either way it isn't asked again.
pub(crate) fn notices_answered(b: &mut Batch, chat: i64, answer: Option<&GroupMetadata>) -> Result<(), StoreError> {
    b.count("notices_asked");
    match answer {
        Some(answer) => who_did_it(b, chat, answer),
        None => {
            sql!(b.c, "UPDATE chat SET notices_ask = ? WHERE chat_id = ?", NOTICES_ASKED, chat)?;
            Ok(())
        }
    }
}

/// Old group notices that read "Someone …" (UX-CHAT-68) get their person from what the server says
/// about the group: who made it, and who set the name and the description now in use, at the time
/// it gives. Older renames and every other change stay "Someone", since the server keeps only the
/// newest. Any answer about the group does it: the member list's, or the ask when the user opens it.
fn who_did_it(b: &mut Batch, chat: i64, answer: &GroupMetadata) -> Result<(), StoreError> {
    let changes = [
        ("GROUP_CREATE", answer.creator.as_ref(), answer.creator_pn.as_ref(), None),
        ("GROUP_CHANGE_SUBJECT", answer.subject_owner.as_ref(), answer.subject_owner_pn.as_ref(), Some(answer.subject_time)),
        ("GROUP_CHANGE_DESCRIPTION", answer.description_owner.as_ref(), answer.description_owner_pn.as_ref(), Some(answer.description_time)),
    ];
    for (kind, jid, pn, time) in changes {
        let ids = Ids::of([jid, pn].into_iter().flatten());
        // A change whose time the server should give but doesn't can't be matched to a notice.
        let at_s = match time {
            Some(Some(at)) => i64::try_from(at).unwrap_or(i64::MAX),
            Some(None) => continue,
            None => -1,
        };
        let Some(person) = identity::person(b, &ids)? else { continue };
        let fixed = sql!(
            b.c,
            "UPDATE message SET sender_key = ?, details = json_remove(details, '$.by'), rev = ?
             WHERE chat_id = ? AND kind = ? AND sender_key = 0 AND json_valid(details)
               AND json_extract(details, '$.by') = 'unknown' AND json_extract(details, '$.type') = ?
               AND (? < 0 OR abs(ts_ms / 1000 - ?) <= ?)
               AND (? = 0 OR NOT EXISTS (SELECT 1 FROM message AS o WHERE o.chat_id = message.chat_id AND o.sender_key = ? AND o.wa_id = message.wa_id))",
            person,
            b.rev,
            chat,
            Kind::System as i64,
            kind,
            at_s,
            at_s,
            SAME_CHANGE_S,
            person,
            person,
        )?;
        if fixed > 0 {
            b.count("notices_named_by_the_server");
            b.touch(chat);
        }
    }
    sql!(b.c, "UPDATE chat SET notices_ask = ? WHERE chat_id = ? AND notices_ask = ?", NOTICES_ASKED, chat, NOTICES_DUE)?;
    Ok(())
}

/// The name WhatsApp's server shows for a member, where it sends one. Only for someone without a name
/// of their own: the phone's history brings none for most group senders (C2 test). Counted, to see
/// how often it comes.
fn name_from_server(b: &mut Batch, ids: &Ids, name: Option<&str>) -> Result<(), StoreError> {
    let Some(name) = name.map(str::trim).filter(|name| !name.is_empty()) else { return Ok(()) };
    b.count("group_member_names");
    let Some(person) = identity::person(b, ids)? else { return Ok(()) };
    let unnamed = "SELECT 1 FROM person WHERE person_id = ? AND push_name IS NULL AND verified_name IS NULL";
    let unnamed: Option<i64> = row!(b.c, BigInt, unnamed, person)?;
    if person != ME && unnamed.is_some() {
        identity::set_name(b, person, Name::Push, Some(name))?;
    }
    Ok(())
}

pub(crate) fn update(b: &mut Batch, update: &GroupUpdate) -> Result<(), StoreError> {
    let Some(chat) = identity::chat(b, &update.group_jid, None)? else { return Ok(()) };
    let mut by = identity::person(b, &Ids::of([&update.participant, &update.participant_pn].into_iter().flatten()))?;
    let mut values = Vec::new();
    let mut kind = update.action.tag_name();
    match &*update.action {
        Change::Add { participants, .. } => values = change_members(b, chat, participants, Some(MEMBER))?,
        Change::Remove { participants, .. } => values = change_members(b, chat, participants, None)?,
        Change::Promote { participants } => {
            let made_me = includes_me(b, participants)?;
            values = change_members(b, chat, participants, Some(ADMIN))?;
            // The phone has no line when the user makes others admins (d15, from Ashish's phone).
            if by == Some(ME) && !made_me {
                b.touch(chat);
                return Ok(());
            }
        }
        Change::Demote { participants } => values = change_members(b, chat, participants, Some(MEMBER))?,
        Change::Subject { subject, .. } => {
            set_title(b, chat, Some(subject), false)?;
            values.push(clip(subject, MAX_TITLE).to_owned());
        }
        Change::Announce | Change::NotAnnounce => {
            let only_admins = matches!(&*update.action, Change::Announce);
            sql!(b.c, "UPDATE chat SET announce = ? WHERE chat_id = ?", only_admins, chat)?;
        }
        Change::Locked { .. } | Change::Unlocked => {
            let only_admins = matches!(&*update.action, Change::Locked { .. });
            sql!(b.c, "UPDATE chat SET admins_settings = ? WHERE chat_id = ?", only_admins, chat)?;
        }
        Change::Ephemeral { expiration, .. } => {
            sql!(b.c, "UPDATE chat SET ephemeral_expiry_s = ? WHERE chat_id = ?", i64::from(*expiration), chat)?;
            values.push(expiration.to_string());
        }
        // Who may add members and whether admins approve who joins: the notice says which (d15, Ashish:
        // these read "You changed the group settings"; the phone words each).
        Change::MemberAddMode { mode } => values.push(clip(mode, 32).to_owned()),
        Change::MembershipApprovalMode { enabled } => values.push(if *enabled { "on" } else { "off" }.to_owned()),
        // A new link: the same notice as the history's. Its code stays out, as anyone with it can join.
        Change::Invite { .. } => kind = "invite_link",
        // The user joined by a link: the group's "create" comes to them with this reason, and People
        // said "You created this group" (d15, from Ashish's phone: "You joined using this group's invite link").
        Change::Create { raw } if raw.attrs().optional_string("reason").as_deref() == Some("invite") => {
            kind = "joined_link";
            by = Some(ME);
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
        live: false,
    };
    let body = Body { details: notice(kind, &values), ..Body::of(Kind::System) };
    messages::apply(b, &arrival, Content::Message(body))
}

/// The user is one of these people.
fn includes_me(b: &mut Batch, people: &[GroupParticipantInfo]) -> Result<bool, StoreError> {
    for info in people {
        let ids = Ids::of([Some(&info.jid), info.phone_number.as_ref(), info.lid.as_ref()].into_iter().flatten());
        if identity::person(b, &ids)? == Some(ME) {
            return Ok(true);
        }
    }
    Ok(false)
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
        name_from_server(b, &ids, info.display_name.as_deref())?;
        let Some(person) = identity::person(b, &ids)? else { continue };
        // The user was added, perhaps again: whatever is known about the others is old.
        let from_now = person == ME && role == Some(MEMBER);
        sql!(
            b.c,
            "UPDATE chat SET members_known = 0 WHERE chat_id = ? AND (? OR members_known = ?)",
            chat,
            from_now,
            ASKED,
        )?;
        if person == ME {
            // Removed, or left; or added again (plan D1: the message box follows).
            sql!(b.c, "UPDATE chat SET not_member = ? WHERE chat_id = ?", role.is_none(), chat)?;
        }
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
