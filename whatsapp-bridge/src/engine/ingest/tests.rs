//! Messages and changes as they come from WhatsApp: twice, in any order, under either ID. The people
//! and messages are made up (SEC-REL-03). History and kills are in `durability_tests.rs`.

use super::*;
use crate::engine::store::sql::rows;
use crate::engine::testing::{Folder, number};
use diesel::sql_types::Text;
use whatsapp_rust::buffa::MessageField;
use whatsapp_rust::chrono::{DateTime, TimeZone, Utc};
use whatsapp_rust::types::events::{
    ArchiveUpdate, BatchOrigin, ClearChatUpdate, ContactUpdate, DeleteChatUpdate, DeleteMessageForMeUpdate, GroupUpdate, MarkChatAsReadUpdate,
    AppStateSyncFailed, MessageBatch, MuteUpdate, PinUpdate, Receipt, ServerAck, StarUpdate, UnarchiveChatsUpdate,
};
use whatsapp_rust::types::message::MessageSource;
use whatsapp_rust::types::presence::ReceiptType;
use whatsapp_rust::wacore::stanza::groups::{GroupNotificationAction, GroupParticipantInfo};
use whatsapp_rust::waproto::whatsapp as wa;

pub(in crate::engine) const ME_PN: &str = "490000@s.whatsapp.net";
pub(in crate::engine) const ANA: &str = "491111@s.whatsapp.net";
pub(in crate::engine) const ANA_LID: &str = "71111@lid";
pub(in crate::engine) const BEN: &str = "492222@s.whatsapp.net";
pub(in crate::engine) const GROUP: &str = "120363000000000001@g.us";

pub(in crate::engine) fn jid(text: &str) -> Jid {
    text.parse().expect("an ID")
}

pub(in crate::engine) fn time(seconds: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(seconds, 0).single().expect("a time")
}

#[derive(Clone)]
pub(in crate::engine) enum Step {
    Message(InboundMessage),
    Event(Arc<Event>),
}

impl Step {
    pub(in crate::engine) fn apply(&self, b: &mut Batch) -> Result<(), StoreError> {
        match self {
            Self::Message(message) => received(b, message),
            Self::Event(event) => happened(b, event),
        }
    }

    /// The same, but WhatsApp also gave the sender's other ID.
    fn alt(self, other: &str) -> Self {
        let Self::Message(mut message) = self else { return self };
        let info = Arc::make_mut(&mut message.info);
        info.source.sender_alt = Some(jid(other));
        Self::Message(message)
    }

    fn as_admin(self) -> Self {
        let Self::Message(mut message) = self else { return self };
        Arc::make_mut(&mut message.info).edit = EditAttribute::AdminRevoke;
        Self::Message(message)
    }
}

pub(in crate::engine) fn inbound(chat: &str, sender: &str, id: &str, at: i64, message: wa::Message) -> InboundMessage {
    let info = MessageInfo {
        source: MessageSource {
            chat: jid(chat),
            sender: jid(sender),
            is_from_me: sender == ME_PN,
            is_group: chat.ends_with("@g.us"),
            ..Default::default()
        },
        id: id.into(),
        timestamp: time(at),
        ..Default::default()
    };
    InboundMessage::builder().message(Arc::new(message)).info(Arc::new(info)).build()
}

pub(in crate::engine) fn message(chat: &str, sender: &str, id: &str, at: i64, message: wa::Message) -> Step {
    Step::Message(inbound(chat, sender, id, at, message))
}

/// A made-up voice note of three seconds.
pub(in crate::engine) fn voice() -> wa::Message {
    wa::Message {
        audio_message: MessageField::some(wa::message::AudioMessage {
            ptt: Some(true),
            seconds: Some(3),
            mimetype: Some("audio/ogg; codecs=opus".into()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

pub(in crate::engine) fn text(words: &str) -> wa::Message {
    wa::Message { conversation: Some(words.into()), ..Default::default() }
}

fn key(id: &str, from_me: bool, participant: Option<&str>) -> MessageField<wa::MessageKey> {
    MessageField::some(wa::MessageKey {
        id: Some(id.into()),
        from_me: Some(from_me),
        participant: participant.map(Into::into),
        ..Default::default()
    })
}

pub(in crate::engine) fn photo(path: &str, caption: &str) -> wa::Message {
    wa::Message {
        image_message: MessageField::some(wa::message::ImageMessage {
            direct_path: Some(path.into()),
            caption: Some(caption.into()),
            jpeg_thumbnail: Some(vec![1, 2, 3]),
            ..Default::default()
        }),
        ..Default::default()
    }
}

pub(in crate::engine) fn hd_copy(of: &str, path: &str) -> wa::Message {
    let association = wa::MessageAssociation {
        association_type: Some(wa::message_association::AssociationType::HD_IMAGE_DUAL_UPLOAD),
        parent_message_key: key(of, true, None),
        ..Default::default()
    };
    wa::Message {
        associated_child_message: MessageField::some(wa::message::FutureProofMessage {
            message: MessageField::some(photo(path, "")),
        }),
        message_context_info: MessageField::some(wa::MessageContextInfo {
            message_association: MessageField::some(association),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn protocol(kind: wa::message::protocol_message::Type, key: MessageField<wa::MessageKey>, words: Option<&str>) -> wa::Message {
    wa::Message {
        protocol_message: MessageField::some(wa::message::ProtocolMessage {
            r#type: Some(kind),
            key,
            edited_message: words.map(text).map_or_else(MessageField::none, MessageField::some),
            ..Default::default()
        }),
        ..Default::default()
    }
}

pub(in crate::engine) fn edit(id: &str, words: &str) -> wa::Message {
    protocol(wa::message::protocol_message::Type::MESSAGE_EDIT, key(id, true, None), Some(words))
}

pub(in crate::engine) fn delete(id: &str, from_me: bool, participant: Option<&str>) -> wa::Message {
    protocol(wa::message::protocol_message::Type::REVOKE, key(id, from_me, participant), None)
}

pub(in crate::engine) fn reaction(id: &str, from_me: bool, participant: Option<&str>, emoji: &str, at: i64) -> wa::Message {
    wa::Message {
        reaction_message: MessageField::some(wa::message::ReactionMessage {
            key: key(id, from_me, participant),
            text: Some(emoji.into()),
            sender_timestamp_ms: Some(at * 1000),
            ..Default::default()
        }),
        ..Default::default()
    }
}

pub(in crate::engine) fn event(event: Event) -> Step {
    Step::Event(Arc::new(event))
}

pub(in crate::engine) fn receipt(chat: &str, sender: &str, ids: &[&str], kind: ReceiptType, at: i64) -> Step {
    let source = MessageSource {
        chat: jid(chat),
        sender: jid(sender),
        is_from_me: sender == ME_PN,
        is_group: chat.ends_with("@g.us"),
        ..Default::default()
    };
    let ids = ids.iter().map(|&id| id.into()).collect();
    event(Event::Receipt(Receipt::builder().source(source).message_ids(ids).timestamp(time(at)).r#type(kind).offline(false).build()))
}

pub(in crate::engine) fn pin(chat: &str, pinned: bool, at: i64) -> Step {
    let action = Box::new(wa::sync_action_value::PinAction { pinned: Some(pinned), ..Default::default() });
    event(Event::PinUpdate(PinUpdate::builder().jid(jid(chat)).timestamp(time(at)).action(action).from_full_sync(false).build()))
}

fn star(chat: &str, id: &str, from_me: bool, starred: bool, at: i64) -> Step {
    let action = Box::new(wa::sync_action_value::StarAction { starred: Some(starred), ..Default::default() });
    let star = StarUpdate::builder().chat_jid(jid(chat)).message_id(id.into()).from_me(from_me);
    event(Event::StarUpdate(star.timestamp(time(at)).action(action).from_full_sync(false).build()))
}

pub(in crate::engine) fn delete_for_me(chat: &str, sender: &str, id: &str, at: i64) -> Step {
    let delete = DeleteMessageForMeUpdate::builder().chat_jid(jid(chat)).participant_jid(jid(sender)).message_id(id.into());
    let delete = delete.from_me(sender == ME_PN).timestamp(time(at)).action(Box::default()).from_full_sync(false);
    event(Event::DeleteMessageForMeUpdate(delete.build()))
}

fn up_to(at: i64) -> MessageField<wa::sync_action_value::SyncActionMessageRange> {
    MessageField::some(wa::sync_action_value::SyncActionMessageRange {
        last_message_timestamp: Some(at),
        ..Default::default()
    })
}

pub(in crate::engine) fn archive(chat: &str, archived: bool, at: i64) -> Step {
    let action = Box::new(wa::sync_action_value::ArchiveChatAction { archived: Some(archived), ..Default::default() });
    let archive = ArchiveUpdate::builder().jid(jid(chat)).timestamp(time(at)).action(action);
    event(Event::ArchiveUpdate(archive.from_full_sync(false).build()))
}

/// `until_ms`: -1 for good.
pub(in crate::engine) fn mute(chat: &str, until_ms: i64, at: i64) -> Step {
    let end = (until_ms > 0).then_some(until_ms);
    let action = wa::sync_action_value::MuteAction { muted: Some(true), mute_end_timestamp: end, ..Default::default() };
    let mute = MuteUpdate::builder().jid(jid(chat)).timestamp(time(at)).action(Box::new(action));
    event(Event::MuteUpdate(mute.from_full_sync(false).build()))
}

pub(in crate::engine) fn unmute(chat: &str, at: i64) -> Step {
    let action = wa::sync_action_value::MuteAction { muted: Some(false), mute_end_timestamp: Some(0), ..Default::default() };
    let unmute = MuteUpdate::builder().jid(jid(chat)).timestamp(time(at)).action(Box::new(action));
    event(Event::MuteUpdate(unmute.from_full_sync(false).build()))
}

pub(in crate::engine) fn clear(chat: &str, last: i64, delete_starred: bool, at: i64) -> Step {
    let action = Box::new(wa::sync_action_value::ClearChatAction { message_range: up_to(last), ..Default::default() });
    let clear = ClearChatUpdate::builder().jid(jid(chat)).delete_starred(delete_starred).delete_media(false);
    event(Event::ClearChatUpdate(clear.timestamp(time(at)).action(action).from_full_sync(false).build()))
}

pub(in crate::engine) fn delete_chat(chat: &str, last: i64, at: i64) -> Step {
    let action = Box::new(wa::sync_action_value::DeleteChatAction { message_range: up_to(last), ..Default::default() });
    let delete = DeleteChatUpdate::builder().jid(jid(chat)).delete_media(false).timestamp(time(at));
    event(Event::DeleteChatUpdate(delete.action(action).from_full_sync(false).build()))
}

pub(in crate::engine) fn mark_read(chat: &str, read: bool, last: i64, at: i64) -> Step {
    let action = wa::sync_action_value::MarkChatAsReadAction { read: Some(read), message_range: up_to(last), ..Default::default() };
    let mark = MarkChatAsReadUpdate::builder().jid(jid(chat)).timestamp(time(at)).action(Box::new(action));
    event(Event::MarkChatAsReadUpdate(mark.from_full_sync(false).build()))
}

pub(in crate::engine) fn contact(of: &str, name: &str, lid: Option<&str>) -> Step {
    let action = wa::sync_action_value::ContactAction {
        full_name: Some(name.into()),
        first_name: name.split(' ').next().map(Into::into),
        lid_jid: lid.map(Into::into),
        ..Default::default()
    };
    let update = ContactUpdate::builder().jid(jid(of)).timestamp(time(1)).action(Box::new(action)).from_full_sync(false);
    event(Event::ContactUpdate(update.build()))
}

pub(in crate::engine) fn group_change(id: &str, action: GroupNotificationAction, at: i64) -> Step {
    group_change_by(id, ANA, action, at)
}

/// A change to the group by `by`.
pub(in crate::engine) fn group_change_by(id: &str, by: &str, action: GroupNotificationAction, at: i64) -> Step {
    let update = GroupUpdate::builder().group_jid(jid(GROUP)).notification_id(id.into()).participant(jid(by));
    event(Event::GroupUpdate(update.timestamp(time(at)).is_lid_addressing_mode(false).action(Box::new(action)).build()))
}

pub(in crate::engine) fn members(people: &[&str]) -> Vec<GroupParticipantInfo> {
    people
        .iter()
        .map(|person| GroupParticipantInfo {
            jid: jid(person),
            phone_number: None,
            display_name: None,
            r#type: None,
            lid: None,
            username: None,
            join_time: None,
            group_history_sent_state: None,
        })
        .collect()
}

pub(in crate::engine) fn joins(id: &str, people: &[&str], at: i64) -> Step {
    let participants = people
        .iter()
        .map(|person| GroupParticipantInfo {
            jid: jid(person),
            phone_number: None,
            display_name: None,
            r#type: None,
            lid: None,
            username: None,
            join_time: None,
            group_history_sent_state: None,
        })
        .collect();
    group_change(id, GroupNotificationAction::Add { participants, reason: None }, at)
}

fn undecryptable_one(chat: &str, sender: &str, id: &str, at: i64) -> Step {
    let info = inbound(chat, sender, id, at, text("")).info;
    let event_of = UndecryptableMessage::builder().info(info).is_unavailable(false).unavailable_type(UnavailableType::Unknown);
    event(Event::UndecryptableMessage(event_of.decrypt_fail_mode(DecryptFailMode::Show).build()))
}

/// Numbers that look random and are the same every time, so that a failure can be repeated.
fn numbers(mut random: u64) -> impl FnMut(usize) -> usize {
    move |below| {
        random = random.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (random >> 33) as usize % below
    }
}

pub(in crate::engine) fn shuffled(mut steps: Vec<Step>, seed: u64) -> Vec<Step> {
    let mut next = numbers(seed);
    for n in (1..steps.len()).rev() {
        steps.swap(n, next(n + 1));
    }
    steps
}

/// A store with the user's IDs in it.
pub(in crate::engine) async fn start(name: &str) -> (Folder, Ingest) {
    let folder = Folder::new(name);
    let ingest = Ingest::new(Arc::new(folder.open()));
    ingest.learn_me(Ids::of([&jid(ME_PN), &jid("70000@lid")])).await.expect("me");
    (folder, ingest)
}

/// All steps in one commit.
pub(in crate::engine) async fn play(ingest: &Ingest, steps: &[Step]) {
    let steps = steps.to_vec();
    ingest.write(move |b| steps.iter().try_for_each(|step| step.apply(b))).await.expect("stored");
}

/// Everything the app could show, as text without the numbers that depend on the order of arrival.
pub(in crate::engine) async fn shown(ingest: &Ingest) -> Vec<String> {
    const PERSON: &str = "SELECT coalesce(p.pn, p.lid) FROM person AS p WHERE p.person_id";
    let chat = format!("coalesce(c.jid, ({PERSON} = c.person_id))");
    let queries = [
        format!(
            "SELECT 'chat ' || {chat} || ' title=' || coalesce(c.title, (SELECT coalesce(saved_name, verified_name, push_name)
                 FROM person WHERE person_id = c.person_id), '') || ' unread=' || c.unread || ' marked=' || c.marked_unread
                 || ' pinned=' || c.pinned_ts_ms || ' at=' || c.last_ts_ms
                 || ' last=' || coalesce((SELECT wa_id FROM message WHERE msg_id = c.last_msg_id), '') FROM chat AS c ORDER BY 1"
        ),
        format!(
            "SELECT 'message ' || {chat} || ' ' || m.wa_id || ' by ' || ({PERSON} = m.sender_key) || ' at=' || m.ts_ms
                 || ' kind=' || m.kind || ' text=' || coalesce(m.text, '-') || ' caption=' || coalesce(m.caption, '-')
                 || ' ack=' || m.ack || ' edited=' || m.edited_ts_ms || ' revoked=' || m.revoked || ' starred=' || m.starred
                 || ' hidden=' || m.deleted_for_me || ' file=' || coalesce((SELECT direct_path FROM media WHERE msg_id = m.msg_id), '-')
             FROM message AS m JOIN chat AS c USING (chat_id) ORDER BY 1"
        ),
        format!(
            "SELECT 'reaction ' || m.wa_id || ' by ' || ({PERSON} = r.sender_key) || ' ' || r.emoji
             FROM reaction AS r JOIN message AS m USING (msg_id) ORDER BY 1"
        ),
        format!(
            "SELECT 'receipt ' || m.wa_id || ' ' || ({PERSON} = r.recipient_id) || ' ' || r.type || ' ' || r.ts_ms
             FROM receipt AS r JOIN message AS m USING (msg_id) ORDER BY 1"
        ),
    ];
    let read = ingest.store.read(move |c| {
        let mut all = Vec::new();
        for query in &queries {
            all.extend(rows::<Text, String>(c, query, &[])?);
        }
        Ok(all)
    });
    read.await.expect("read")
}

pub(in crate::engine) async fn one(ingest: &Ingest, sql: &'static str) -> i64 {
    ingest.store.read(move |c| number(c, sql)).await.expect("a number")
}

/// Two people, a group, and most things that can happen to a message.
pub(in crate::engine) fn a_day() -> Vec<Step> {
    vec![
        message(ANA_LID, ANA_LID, "A1", 100, text("hello")),
        message(ANA, ANA, "A2", 110, text("are you there?")).alt(ANA_LID),
        message(ANA, ME_PN, "M1", 120, text("yes")),
        receipt(ANA, ANA, &["M1"], ReceiptType::Delivered, 121),
        receipt(ANA_LID, ANA_LID, &["M1"], ReceiptType::Read, 122),
        message(ANA, ME_PN, "E1", 125, edit("M1", "yes, here")),
        message(ANA_LID, ANA_LID, "R1", 126, reaction("M1", false, None, "👍", 126)),
        message(ANA, ANA, "R2", 127, reaction("M1", false, None, "", 127)),
        message(ANA, ANA, "A3", 130, photo("/standard", "look")),
        message(ANA_LID, ANA_LID, "A3H", 131, hd_copy("A3", "/hd")),
        message(ANA, ANA, "E4", 132, edit("A3", "look here")),
        message(ANA, ANA, "A4", 140, text("oops")),
        message(ANA_LID, ANA_LID, "D1", 141, delete("A4", true, None)),
        message(ANA, ANA, "A5", 150, text("secret")),
        delete_for_me(ANA, ANA, "A5", 151),
        message(ANA, ANA, "A6", 160, text("last")),
        star(ANA, "A6", false, true, 161),
        star(ANA, "A6", false, false, 162),
        star(ANA, "A2", false, true, 163),
        receipt(ANA, ME_PN, &["A4"], ReceiptType::ReadSelf, 145),
        pin(ANA, true, 170),
        pin(ANA, false, 171),
        pin(BEN, true, 172),
        contact(ANA, "Ana from work", Some(ANA_LID)),
        undecryptable_one(BEN, BEN, "B1", 200),
        message(BEN, BEN, "B1", 200, text("hi from Ben")),
        message(BEN, BEN, "E2", 203, edit("B1", "hi from Ben!")),
        message(BEN, BEN, "E3", 202, edit("B1", "hi from Bne")),
        message(GROUP, ANA, "G1", 300, text("who is in?")),
        message(GROUP, BEN, "G2", 301, reaction("G1", false, Some(ANA), "🎉", 301)),
        message(GROUP, BEN, "G3", 302, text("wrong group")),
        message(GROUP, ANA, "G4", 303, delete("G3", false, Some(BEN))).as_admin(),
    ]
}

#[tokio::test]
async fn any_order_and_any_repeats_end_the_same() {
    let (_folder, ingest) = start("order").await;
    for step in a_day() {
        play(&ingest, &[step]).await;
    }
    let expected = shown(&ingest).await;
    // The reference itself, checked by hand.
    let has = |line: &str| assert!(expected.iter().any(|shown| shown == line), "{line}\nis not in\n{expected:#?}");
    has(&format!("chat {ANA} title=Ana from work unread=1 marked=0 pinned=0 at=160000 last=A6"));
    has(&format!("chat {BEN} title= unread=1 marked=0 pinned=172000 at=200000 last=B1"));
    has(&format!("chat {GROUP} title= unread=2 marked=0 pinned=0 at=302000 last=G3"));
    let message = |id: &str| expected.iter().find(|line| line.contains(&format!(" {id} by"))).cloned().unwrap_or_default();
    assert!(message("M1").ends_with("text=yes, here caption=- ack=3 edited=125000 revoked=0 starred=0 hidden=0 file=-"));
    assert!(message("A3").ends_with("caption=look here ack=0 edited=132000 revoked=0 starred=0 hidden=0 file=/hd"));
    assert!(message("A4").contains("text=- ") && message("A4").contains("revoked=1"));
    assert!(message("A5").contains("text=- ") && message("A5").contains("hidden=1"));
    assert!(message("B1").contains("kind=1 text=hi from Ben! "));
    assert!(message("G3").contains("revoked=1"));
    assert_eq!(expected.iter().filter(|line| line.starts_with("message ")).count(), 10);

    let mut next = numbers(7);
    for round in 0..100 {
        let mut steps = a_day();
        for _ in 0..8 {
            steps.push(steps[next(steps.len())].clone());
        }
        let steps = shuffled(steps, next(1 << 30) as u64);
        let (_folder, ingest) = start(&format!("shuffled-{round}")).await;
        let mut rest = &steps[..];
        while !rest.is_empty() {
            let (now, later) = rest.split_at((next(8) + 1).min(rest.len()));
            play(&ingest, now).await;
            rest = later;
        }
        let got = shown(&ingest).await;
        let first = got.iter().zip(&expected).find(|(got, expected)| got != expected);
        assert!(first.is_none() && got.len() == expected.len(), "round {round}: {first:#?}");
    }
}

#[tokio::test]
async fn only_the_sender_and_admins_delete_for_everyone() {
    let (_folder, ingest) = start("refused").await;
    play(
        &ingest,
        &[
            message(ANA, ME_PN, "M1", 10, text("mine")),
            message(ANA, ANA, "X1", 11, delete("M1", false, None)),
            message(GROUP, ANA, "G1", 12, text("hers")),
            message(GROUP, BEN, "X2", 13, delete("G1", false, Some(ANA))),
            // An edit only ever reaches the sender's own message.
            message(GROUP, BEN, "X3", 14, edit("G1", "changed by someone else")),
        ],
    )
    .await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE revoked = 1").await, 0);
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE text IN ('mine', 'hers')").await, 2);
    assert_eq!(one(&ingest, "SELECT value FROM counter WHERE name = 'refused_deletes'").await, 2);
}

#[tokio::test]
async fn cleared_and_deleted_chats_stay_away() {
    let (_folder, ingest) = start("cleared").await;
    let old = [
        message(ANA, ANA, "A1", 10, text("old")),
        message(ANA, ANA, "A2", 20, text("old and starred")),
        star(ANA, "A2", false, true, 21),
    ];
    play(&ingest, &old).await;
    play(&ingest, &[clear(ANA, 20, false, 25)]).await;
    play(&ingest, &old).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE kind <> 0").await, 1, "the starred one stays");

    play(&ingest, &[delete_chat(ANA, 20, 30)]).await;
    play(&ingest, &old).await;
    // A receipt or star for a message that was cleared makes a waiting row, but nothing to see.
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE kind <> 0").await, 0);
    assert_eq!(one(&ingest, "SELECT last_ts_ms + unread FROM chat").await, 0, "not in the chat list");

    play(&ingest, &[message(ANA, ANA, "A3", 40, text("new"))]).await;
    assert_eq!(one(&ingest, "SELECT last_ts_ms + unread FROM chat").await, 40_001);
}

#[tokio::test]
async fn a_collection_that_failed_is_asked_for_again() {
    let (_folder, ingest) = start("sync-failed").await;
    let failed = AppStateSyncFailed::builder()
        .fatal(vec!["regular".into()])
        .retryable(vec!["regular_low".into()])
        .skipped(vec!["regular_high".into()])
        .connected(true)
        .build();
    play(&ingest, &[event(Event::AppStateSyncFailed(failed))]).await;
    let behind = ingest.store().read(app_state::behind).await.expect("read");
    assert_eq!(behind, ["regular", "regular_low"], "another device held the skipped one");
}

#[tokio::test]
async fn the_archive_setting_is_kept() {
    let (_folder, ingest) = start("archive-setting").await;
    let setting = |unarchive: bool, at: i64| {
        let update = UnarchiveChatsUpdate::builder().unarchive_chats(unarchive).timestamp(time(at)).from_full_sync(false);
        event(Event::UnarchiveChatsUpdate(update.build()))
    };
    play(&ingest, &[setting(true, 20), setting(false, 10)]).await;
    assert_eq!(one(&ingest, "SELECT value FROM meta WHERE key = 'unarchive_chats'").await, 1, "the older one came late");
}

#[tokio::test]
async fn unread_follows_what_was_read_on_the_phone() {
    let (_folder, ingest) = start("unread").await;
    let unread = "SELECT unread * 10 + marked_unread FROM chat";
    for n in 1..=4 {
        play(&ingest, &[message(ANA, ANA, &format!("A{n}"), n * 10, text("words"))]).await;
    }
    assert_eq!(one(&ingest, unread).await, 40);
    play(&ingest, &[receipt(ANA, ME_PN, &["A3"], ReceiptType::ReadSelf, 99)]).await;
    assert_eq!(one(&ingest, unread).await, 10, "everything up to the read one");
    play(&ingest, &[receipt(ANA, ME_PN, &["A2"], ReceiptType::ReadSelf, 100)]).await;
    assert_eq!(one(&ingest, unread).await, 10, "it never goes back");
    play(&ingest, &[mark_read(ANA, false, 40, 101)]).await;
    assert_eq!(one(&ingest, unread).await, 11);
    play(&ingest, &[mark_read(ANA, true, 40, 102), mark_read(ANA, false, 40, 101)]).await;
    assert_eq!(one(&ingest, unread).await, 0, "the older change came late");
    // My own message and a notice are never unread.
    play(&ingest, &[message(ANA, ME_PN, "M1", 50, text("mine"))]).await;
    assert_eq!(one(&ingest, unread).await, 0);
}

/// d15 (23 Dec: 41 archived chats lost the phone's unread counts to receipts for messages People never
/// had): a receipt from the user's phone for a message that isn't here moves nothing; that message
/// counts as read when it comes, with everything before it.
#[tokio::test]
async fn a_receipt_before_its_message_waits_for_it() {
    let (_folder, ingest) = start("receipt-first").await;
    let unread = "SELECT unread * 10 + marked_unread FROM chat";
    play(&ingest, &[message(ANA, ANA, "A1", 10, text("words")), message(ANA, ANA, "A2", 20, text("words"))]).await;
    play(&ingest, &[receipt(ANA, ME_PN, &["A9"], ReceiptType::ReadSelf, 99)]).await;
    assert_eq!(one(&ingest, unread).await, 20, "the two here stay unread");
    play(&ingest, &[message(ANA, ANA, "A9", 30, text("words"))]).await;
    assert_eq!(one(&ingest, unread).await, 0, "read with everything before it");
    play(&ingest, &[message(ANA, ANA, "A10", 40, text("words"))]).await;
    assert_eq!(one(&ingest, unread).await, 10, "a newer one counts");
}

#[tokio::test]
async fn a_group_message_is_read_once_every_member_read_it() {
    let (_folder, ingest) = start("group").await;
    let ack = "SELECT ack FROM message WHERE wa_id = 'M1'";
    play(&ingest, &[message(GROUP, ME_PN, "M1", 10, text("all of you")), receipt(GROUP, ANA, &["M1"], ReceiptType::Read, 11)]).await;
    assert_eq!(one(&ingest, ack).await, receipts::SENT, "the members aren't known");
    play(&ingest, &[joins("N1", &[ME_PN, ANA, BEN], 5)]).await;
    play(&ingest, &[receipt(GROUP, ANA, &["M1"], ReceiptType::Played, 12)]).await;
    assert_eq!(one(&ingest, ack).await, receipts::SENT, "Ben hasn't got it");
    play(&ingest, &[receipt(GROUP, BEN, &["M1"], ReceiptType::Delivered, 13)]).await;
    assert_eq!(one(&ingest, ack).await, receipts::DELIVERED);
    play(&ingest, &[receipt(GROUP, BEN, &["M1"], ReceiptType::Read, 14)]).await;
    assert_eq!(one(&ingest, ack).await, receipts::READ);
    let subject = GroupNotificationAction::Subject {
        subject: "Trip".into(),
        subject_owner: None,
        subject_owner_pn: None,
        subject_owner_username: None,
        subject_time: None,
    };
    let rename = group_change("N2", subject, 20);
    play(&ingest, &[rename.clone(), rename]).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM chat WHERE title = 'Trip' AND unread = 0").await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE kind = 16").await, 2, "each notice once");
}

/// The group settings keep their choice for the phone's words, joining by a link is no "created", and
/// the user making others admins leaves no line, as on the phone (d15, from Ashish's phone).
#[tokio::test]
async fn group_settings_keep_their_choice_and_lines_follow_the_phone() {
    let (_folder, ingest) = start("group-settings").await;
    play(&ingest, &[joins("N1", &[ME_PN, ANA, BEN], 5)]).await;
    let adds = GroupNotificationAction::MemberAddMode { mode: "admin_add".into() };
    let approval = GroupNotificationAction::MembershipApprovalMode { enabled: true };
    let link = GroupNotificationAction::Invite { code: "made-up-code".into() };
    let joined = GroupNotificationAction::Create { raw: whatsapp_rust::NodeBuilder::new("create").attr("reason", "invite").build() };
    // Two settings the library passes on by their tag only, without the choice (31 Dec).
    let links = GroupNotificationAction::Unknown { tag: "member_link_mode".into() };
    let history = GroupNotificationAction::Unknown { tag: "member_share_group_history_mode".into() };
    play(&ingest, &[
        group_change_by("N2", ME_PN, adds, 10),
        group_change_by("N3", ME_PN, approval, 11),
        group_change_by("N4", ME_PN, link, 12),
        group_change("N5", joined, 13),
        group_change_by("N6", ME_PN, GroupNotificationAction::Promote { participants: members(&[BEN]) }, 14),
        group_change("N7", GroupNotificationAction::Promote { participants: members(&[ME_PN]) }, 15),
        group_change_by("N8", ME_PN, links, 16),
        group_change_by("N9", ME_PN, history, 17),
    ])
    .await;
    let notice = "SELECT json_extract(details, '$.type') || ':' || json_extract(details, '$.values') || ':' || sender_key FROM message WHERE wa_id LIKE ?";
    let read = |id: &'static str| ingest.store().read(move |c| -> Result<Option<String>, crate::engine::store::StoreError> { crate::engine::store::sql::row!(c, diesel::sql_types::Text, notice, id) });
    assert_eq!(read("N2.%").await.expect("read").as_deref(), Some("member_add_mode:[\"admin_add\"]:0"));
    assert_eq!(read("N3.%").await.expect("read").as_deref(), Some("membership_approval_mode:[\"on\"]:0"));
    assert_eq!(read("N4.%").await.expect("read").as_deref(), Some("invite_link:[]:0"), "the code stays out");
    assert_eq!(read("N5.%").await.expect("read").as_deref(), Some("joined_link:[]:0"), "the user joined by a link");
    assert_eq!(read("N6.%").await.expect("read"), None, "no line for the user's own");
    assert_eq!(one(&ingest, "SELECT count(*) FROM member AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE m.role = 1").await, 2, "both admins all the same");
    assert!(read("N7.%").await.expect("read").is_some_and(|line| line.starts_with("promote:")));
    assert_eq!(read("N8.%").await.expect("read").as_deref(), Some("member_link_mode:[]:0"), "kept by its tag for its words");
    assert_eq!(read("N9.%").await.expect("read").as_deref(), Some("member_share_group_history_mode:[]:0"));
}

/// A received voice note the user played on the phone shows played here too (its microphone turns blue),
/// whichever of the two receipts the phone sends; someone else's played receipt for it changes nothing.
#[tokio::test]
async fn a_voice_note_played_on_the_phone_shows_played() {
    let (_folder, ingest) = start("played-on-phone").await;
    play(&ingest, &[message(ANA, ANA, "V1", 10, voice()), message(ANA, ANA, "V2", 11, voice()), message(GROUP, BEN, "V3", 12, voice())]).await;
    play(&ingest, &[receipt(ANA, ME_PN, &["V1"], ReceiptType::Played, 13), receipt(ANA, ME_PN, &["V2"], ReceiptType::PlayedSelf, 14)]).await;
    play(&ingest, &[receipt(GROUP, ANA, &["V3"], ReceiptType::Played, 15)]).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id IN ('V1', 'V2') AND ack = 4").await, 2);
    assert_eq!(one(&ingest, "SELECT ack FROM message WHERE wa_id = 'V3'").await, 0, "only the user's own devices play a received note");
}

/// The phone shows what the user sent to themselves as read: no receipt ever comes for it (C2 test).
#[tokio::test]
async fn a_message_to_oneself_is_read() {
    let (_folder, ingest) = start("to-oneself").await;
    play(&ingest, &[message(ME_PN, ME_PN, "S1", 10, text("note")), message(ANA, ME_PN, "M1", 11, text("sent"))]).await;
    assert_eq!(one(&ingest, "SELECT ack FROM message WHERE wa_id = 'S1'").await, receipts::READ);
    assert_eq!(one(&ingest, "SELECT ack FROM message WHERE wa_id = 'M1'").await, receipts::SENT);
    assert_eq!(one(&ingest, "SELECT count(*) FROM chat AS c JOIN message AS m ON m.chat_id = c.chat_id WHERE c.person_id = 0").await, 1);
}

#[tokio::test]
async fn the_servers_time_and_errors_reach_the_sent_message() {
    let (_folder, ingest) = start("acks").await;
    play(&ingest, &[message(ANA, ME_PN, "M1", 10, text("sent"))]).await;
    let ack = ServerAck::builder().id("M1".into()).class("message".into()).from(jid(ANA)).timestamp(time(12)).build();
    play(&ingest, &[event(Event::ServerAck(ack))]).await;
    assert_eq!(one(&ingest, "SELECT ts_ms FROM message WHERE wa_id = 'M1' AND ack = 1").await, 12_000);
    let pending = "INSERT INTO message (msg_id, chat_id, sender_key, wa_id, local_ts_ms, kind) VALUES (900, 1, 0, 'M2', 1, 1)";
    ingest.write(move |b| sql!(b.c, pending).map(drop)).await.expect("pending");
    let nack = ServerAck::builder().id("M2".into()).class("message".into()).from(jid(ANA)).error("479".into()).build();
    play(&ingest, &[event(Event::ServerAck(nack))]).await;
    assert_eq!(one(&ingest, "SELECT send_error FROM message WHERE wa_id = 'M2' AND ack = 0").await, 479);
}

/// A message written here while offline went later: the bubble shows when it was written, as the
/// phone does (D2 test: 13:18 there, 13:19 here); the order stays WhatsApp's time.
#[tokio::test]
async fn a_message_written_here_shows_when_it_was_written() {
    let (_folder, ingest) = start("shown-time").await;
    play(&ingest, &[message(ANA, ME_PN, "M1", 10, text("sent"))]).await;
    let queued = "INSERT INTO message (msg_id, chat_id, sender_key, wa_id, ts_ms, ts_source, local_ts_ms, kind) VALUES (901, 1, 0, 'Q1', 30000, 1, 30000, 1)";
    ingest.write(move |b| sql!(b.c, queued).map(drop)).await.expect("queued");
    let ack = ServerAck::builder().id("Q1".into()).class("message".into()).from(jid(ANA)).timestamp(time(51)).build();
    play(&ingest, &[event(Event::ServerAck(ack))]).await;
    let shown: &'static str = Box::leak(format!("SELECT {} FROM message AS m WHERE wa_id = 'Q1'", crate::engine::query::messages::shown_time("m")).into_boxed_str());
    assert_eq!(one(&ingest, "SELECT ts_ms FROM message WHERE wa_id = 'Q1'").await, 51_000, "the order: WhatsApp's time");
    assert_eq!(one(&ingest, shown).await, 30_000, "shown: when it was written");
    let from_phone: &'static str = Box::leak(format!("SELECT {} FROM message AS m WHERE wa_id = 'M1'", crate::engine::query::messages::shown_time("m")).into_boxed_str());
    assert_eq!(one(&ingest, from_phone).await, 10_000, "one from the phone: its own time");
}

#[tokio::test]
async fn what_cant_be_shown_is_kept_or_counted() {
    let (_folder, ingest) = start("unsupported").await;
    let unknown = wa::Message {
        payment_invite_message: MessageField::some(wa::message::PaymentInviteMessage::default()),
        ..Default::default()
    };
    let view_once = wa::Message {
        view_once_message: MessageField::some(wa::message::FutureProofMessage {
            message: MessageField::some(photo("/once", "only once")),
        }),
        ..Default::default()
    };
    let keys_only = wa::Message {
        sender_key_distribution_message: MessageField::some(Default::default()),
        ..Default::default()
    };
    play(
        &ingest,
        &[
            message(ANA, ANA, "U1", 10, unknown),
            message(ANA, ANA, "U2", 11, view_once),
            message(ANA, ANA, "U3", 12, keys_only),
            message("status@broadcast", ANA, "U4", 13, text("my status")),
        ],
    )
    .await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE kind = 17 AND raw IS NOT NULL AND details LIKE '%fields%'").await, 1);
    let kept = "SELECT count(*) FROM message WHERE kind = 19 AND caption IS NULL AND raw IS NULL";
    assert_eq!(one(&ingest, kept).await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM media").await, 0, "nothing of a view-once photo is kept");
    assert_eq!(one(&ingest, "SELECT count(*) FROM message").await, 2);
    assert_eq!(one(&ingest, "SELECT value FROM counter WHERE name = 'skipped_status_or_channel'").await, 1);
}

/// The first thing a group member sends is often only their keys. It shows nothing, but it brings their
/// name, and the phone's history doesn't (C2 test: group senders showed as numbers).
#[tokio::test]
async fn a_message_with_nothing_to_show_still_names_its_sender() {
    let (_folder, ingest) = start("names").await;
    let keys_only = wa::Message {
        sender_key_distribution_message: MessageField::some(Default::default()),
        ..Default::default()
    };
    let mut keys = inbound(GROUP, ANA_LID, "K1", 10, keys_only);
    Arc::make_mut(&mut keys.info).push_name = "Ana".into();
    play(&ingest, &[Step::Message(keys), message(GROUP, ANA_LID, "M1", 11, text("hi"))]).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM message").await, 1, "the keys show nothing");
    let named = "SELECT count(*) FROM person AS p JOIN message AS m ON m.sender_key = p.person_id
                 WHERE m.wa_id = 'M1' AND p.push_name = 'Ana'";
    assert_eq!(one(&ingest, named).await, 1);
}

/// A place keeps the map picture its sender attached (C3a); nothing asks a map service for one.
#[tokio::test]
async fn a_place_keeps_its_map_picture() {
    let (_folder, ingest) = start("place").await;
    let place = wa::Message {
        location_message: MessageField::some(wa::message::LocationMessage {
            degrees_latitude: Some(52.5),
            degrees_longitude: Some(13.4),
            jpeg_thumbnail: Some(vec![9, 9, 9]),
            ..Default::default()
        }),
        ..Default::default()
    };
    let live = wa::Message {
        live_location_message: MessageField::some(wa::message::LiveLocationMessage {
            jpeg_thumbnail: Some(vec![8, 8]),
            ..Default::default()
        }),
        ..Default::default()
    };
    play(&ingest, &[message(ANA, ANA, "L1", 10, place), message(ANA, ANA, "L2", 11, live)]).await;
    let pictures = "SELECT sum(length(t.jpeg)) FROM thumbnail AS t JOIN message AS m USING (msg_id) WHERE m.wa_id IN ('L1', 'L2')";
    assert_eq!(one(&ingest, pictures).await, 5);
}
/// One message that can't be stored doesn't hold back the others, and isn't confirmed.
#[tokio::test]
async fn a_bad_message_fails_alone() {
    let (_folder, ingest) = start("alone").await;
    let refuse = "CREATE TRIGGER refuse BEFORE INSERT ON message WHEN NEW.wa_id = 'BAD' BEGIN SELECT raise(ABORT, 'no'); END";
    ingest.write(move |b| sql!(b.c, refuse).map(drop)).await.expect("trigger");
    let batch: Vec<_> = ["A1", "BAD", "A2"].iter().map(|id| inbound(ANA, ANA, id, 10, text("words"))).collect();
    assert!(ingest.messages(Ids::default(), batch).await.is_err());
    assert_eq!(one(&ingest, "SELECT count(*) FROM message").await, 2);
    let events = ["BAD", "A3"].map(|id| {
        let batch = MessageBatch::builder().messages(vec![inbound(ANA, ANA, id, 11, text("again"))].into());
        Arc::new(Event::Messages(batch.origin(BatchOrigin::Live).build()))
    });
    let newest = ingest.committed();
    let before = *newest.borrow();
    ingest.events(events.to_vec()).await;
    assert!(*newest.borrow() > before, "whoever shows the data hears of it");
    assert_eq!(one(&ingest, "SELECT count(*) FROM message").await, 3);
    assert_eq!(one(&ingest, "SELECT value FROM counter WHERE name = 'events_failed'").await, 1);
}

/// Two accounts that had the same number one after the other stay two people.
#[tokio::test]
async fn a_number_that_moved_keeps_the_two_accounts_apart() {
    let (_folder, ingest) = start("moved").await;
    play(&ingest, &[message(ANA, ANA, "A1", 10, text("first owner")).alt(ANA_LID)]).await;
    play(&ingest, &[message("79999@lid", "79999@lid", "Z1", 20, text("second owner")).alt(ANA)]).await;
    play(&ingest, &[message(ANA, ANA, "Z2", 30, text("second owner again"))]).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM chat").await, 2);
    let second = "SELECT count(*) FROM message WHERE chat_id = (SELECT chat_id FROM message WHERE wa_id = 'Z1')";
    assert_eq!(one(&ingest, second).await, 2);
}

/// Sent from the phone while this PC was off: the receipt comes first and under the LID.
#[tokio::test]
async fn the_recipient_of_an_own_message_has_one_chat() {
    let (_folder, ingest) = start("recipient").await;
    let mut sent = inbound(ANA, ME_PN, "M5", 50, text("from the phone"));
    Arc::make_mut(&mut sent.info).source.recipient_alt = Some(jid(ANA_LID));
    play(&ingest, &[receipt(ANA_LID, ANA_LID, &["M5"], ReceiptType::Delivered, 51), Step::Message(sent)]).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM chat").await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE ack = 2 AND text IS NOT NULL").await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM message").await, 1);
}

/// A receipt can make the row of a message that another device sent. WhatsApp's confirmation is not the
/// message, so the row ends the same whether it comes before or after the receipt.
#[tokio::test]
async fn a_confirmation_gives_no_time_to_a_message_that_is_not_here() {
    let ack = ServerAck::builder().id("M9".into()).class("message".into()).from(jid(ANA)).timestamp(time(50)).build();
    let ack = event(Event::ServerAck(ack));
    let delivered = receipt(ANA, ANA, &["M9"], ReceiptType::Delivered, 51);
    let (_folder, first) = start("ack-first").await;
    play(&first, &[ack.clone(), delivered.clone()]).await;
    let (_folder, last) = start("ack-last").await;
    play(&last, &[delivered, ack]).await;
    assert_eq!(shown(&first).await, shown(&last).await);
}

#[tokio::test]
async fn what_runs_for_every_message_uses_an_index() {
    let (_folder, ingest) = start("ingest-plans").await;
    for sql in [
        "SELECT msg_id, ts_ms FROM message WHERE chat_id = 1 AND kind NOT IN (0, 16) AND deleted_for_me = 0
         ORDER BY ts_ms DESC, msg_id DESC LIMIT 1",
        "SELECT (SELECT count(*) FROM message AS m WHERE m.chat_id = chat.chat_id AND (m.ts_ms, m.msg_id) > (chat.read_ts_ms, chat.read_msg_id)
             AND m.sender_key <> 0 AND m.kind NOT IN (0, 16) AND m.deleted_for_me = 0) FROM chat WHERE chat_id = 1",
        "SELECT person_id FROM person_jid WHERE jid = 'a'",
        "SELECT chat_id FROM chat WHERE person_id = 1",
        "SELECT ts_ms FROM message WHERE chat_id = 1 AND wa_id = 'A' AND sender_key <> 0",
        "UPDATE message SET quoted_sender_key = 1 WHERE quoted_sender_key = 2",
    ] {
        let steps = ingest.store.read(move |c| {
            let plan = format!("EXPLAIN QUERY PLAN {sql}");
            type Columns = (diesel::sql_types::BigInt, diesel::sql_types::BigInt, diesel::sql_types::BigInt, Text);
            rows::<Columns, (i64, i64, i64, String)>(c, &plan, &[])
        });
        let plan: Vec<_> = steps.await.expect("plan").into_iter().map(|step| step.3).collect();
        let plan = plan.join("; ");
        assert!(!plan.contains("SCAN") && !plan.contains("TEMP"), "{sql}: {plan}");
    }
}
