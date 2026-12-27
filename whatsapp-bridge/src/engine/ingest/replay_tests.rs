//! Real traffic, played into the store (REL-TEST-02). The recordings are scrubbed and stay on the PC
//! they were made on (SEC-REL-03), so these tests pass without doing anything where there are none.
//! `People\tools\fixtures\Record-Fixtures.ps1` makes them.

use super::durability_tests::{finish_history, packed};
use super::content::Content;
use super::tests::{one, shown};
use super::*;
use crate::engine::store::sql::rows;
use crate::engine::testing::Folder;
use base64::Engine as _;
use diesel::sql_types::Text;
use serde_json::Value;
use std::collections::HashSet;
use std::path::Path;
use whatsapp_rust::buffa::MessageField;
use whatsapp_rust::chrono::{DateTime, Utc};
use whatsapp_rust::types::events::{
    ArchiveUpdate, ClearChatUpdate, ContactRemoved, ContactUpdate, DeleteChatUpdate, DeleteMessageForMeUpdate, GroupUpdate,
    LazyHistorySync, LockChatUpdate, MarkChatAsReadUpdate, MuteUpdate, PictureUpdate, PinUpdate, Receipt, SelfPushNameUpdated,
    ServerAck, StarUpdate,
};
use whatsapp_rust::types::message::MessageSource;
use whatsapp_rust::types::presence::ReceiptType;
use whatsapp_rust::wacore::stanza::groups::{GroupNotificationAction, GroupParticipantInfo};
use whatsapp_rust::waproto::codec::{history_sync_decode, message_decode};
use whatsapp_rust::waproto::whatsapp::{self as wa, sync_action_value as action, web_message_info::StubType};

#[derive(Clone)]
enum Step {
    Messages(Vec<InboundMessage>),
    Event(Arc<Event>),
}

struct Recording {
    name: String,
    me: Ids,
    steps: Vec<Step>,
    /// The history chunks, unpacked.
    history: Vec<Vec<u8>>,
}

fn recordings() -> Vec<Recording> {
    let native = Path::new(env!("CARGO_MANIFEST_DIR")).parent().expect("the native folder");
    // A copy of the folders can read the recordings where they are (PEOPLE_FIXTURES), only reading them.
    let folder = std::env::var_os("PEOPLE_FIXTURES").map_or_else(|| native.join("fixtures-local"), std::path::PathBuf::from);
    let Ok(runs) = std::fs::read_dir(folder) else { return Vec::new() };
    let mut runs: Vec<_> = runs.flatten().map(|run| run.path()).filter(|run| run.join("events.jsonl").is_file()).collect();
    runs.sort();
    runs.iter().map(|run| read(run)).collect()
}

fn read(run: &Path) -> Recording {
    let text = std::fs::read_to_string(run.join("events.jsonl")).expect("a recording");
    let mut me = Ids::default();
    let mut steps = Vec::new();
    for line in text.lines().skip(1) {
        let line: Value = serde_json::from_str(line).expect("JSON");
        let (kind, data) = (line["kind"].as_str().expect("a kind"), &line["data"]);
        if kind == "Messages" {
            let messages: Vec<_> = data["messages"].as_array().expect("messages").iter().map(inbound).collect();
            for source in messages.iter().map(|message| &message.info.source).filter(|source| source.is_from_me) {
                me.add(&source.sender);
                source.sender_alt.iter().for_each(|alt| me.add(alt));
            }
            steps.push(Step::Messages(messages));
        } else if let Some(event) = event(run, kind, data) {
            steps.push(Step::Event(Arc::new(event)));
        }
    }
    let mut chunks: Vec<_> = std::fs::read_dir(run).expect("the run").flatten().map(|file| file.path()).collect();
    chunks.retain(|file| file.extension().is_some_and(|extension| extension == "pb"));
    let history = chunks.iter().map(|file| std::fs::read(file).expect("a chunk")).collect();
    Recording { name: run.file_name().expect("a name").to_string_lossy().into(), me, steps, history }
}

/// A field of the recorded JSON. A missing one is `None`.
fn field<T: serde::de::DeserializeOwned>(data: &Value, name: &str) -> T {
    serde_json::from_value(data[name].clone()).unwrap_or_else(|error| panic!("{name}: {error}"))
}

fn inbound(message: &Value) -> InboundMessage {
    let proto = base64::engine::general_purpose::STANDARD.decode(field::<String>(message, "message")).expect("base64");
    InboundMessage::builder()
        .message(Arc::new(message_decode(&proto).expect("a message")))
        .info(Arc::new(info(&message["info"])))
        .maybe_ephemeral_expiration(field(message, "ephemeral_expiration"))
        .build()
}

fn info(info: &Value) -> MessageInfo {
    MessageInfo {
        source: source(&info["source"]),
        id: field::<String>(info, "id").into(),
        timestamp: DateTime::from_timestamp(field(info, "timestamp"), 0).expect("a time"),
        push_name: field::<String>(info, "push_name").into(),
        edit: field::<String>(info, "edit").into(),
        is_offline: field(info, "is_offline"),
        ..Default::default()
    }
}

fn source(source: &Value) -> MessageSource {
    MessageSource {
        chat: field(source, "chat"),
        sender: field(source, "sender"),
        is_from_me: field(source, "is_from_me"),
        is_group: field(source, "is_group"),
        sender_alt: field(source, "sender_alt"),
        recipient_alt: field(source, "recipient_alt"),
        ..Default::default()
    }
}

/// A change made on the phone: every kind has these fields.
macro_rules! change {
    ($kind:ident, $data:ident, $chat:ident, $action:expr $(, $name:ident = $value:expr)*) => {
        Event::$kind(
            $kind::builder()
                .$chat(field($data, stringify!($chat)))
                $(.$name($value))*
                .timestamp(field($data, "timestamp"))
                .maybe_action_timestamp(field($data, "action_timestamp"))
                .action(Box::new($action))
                .from_full_sync(field($data, "from_full_sync"))
                .build(),
        )
    };
}

/// `None` for what has nothing to do with the store. A kind this can't read fails the test.
fn event(run: &Path, kind: &str, data: &Value) -> Option<Event> {
    let act = &data["action"];
    let range = || {
        let last_message_timestamp = field(&act["message_range"], "last_message_timestamp");
        MessageField::some(action::SyncActionMessageRange { last_message_timestamp, ..Default::default() })
    };
    Some(match kind {
        "PinUpdate" => {
            change!(PinUpdate, data, jid, action::PinAction { pinned: field(act, "pinned"), ..Default::default() })
        }
        "MuteUpdate" => change!(MuteUpdate, data, jid, action::MuteAction {
            muted: field(act, "muted"),
            mute_end_timestamp: field(act, "mute_end_timestamp"),
            ..Default::default()
        }),
        "ArchiveUpdate" => {
            change!(ArchiveUpdate, data, jid, action::ArchiveChatAction { archived: field(act, "archived"), ..Default::default() })
        }
        "LockChatUpdate" => {
            change!(LockChatUpdate, data, jid, action::LockChatAction { locked: field(act, "locked"), ..Default::default() })
        }
        "MarkChatAsReadUpdate" => change!(MarkChatAsReadUpdate, data, jid, action::MarkChatAsReadAction {
            read: field(act, "read"),
            message_range: range(),
            ..Default::default()
        }),
        "ClearChatUpdate" => change!(
            ClearChatUpdate, data, jid, action::ClearChatAction { message_range: range(), ..Default::default() },
            delete_starred = field(data, "delete_starred"), delete_media = field(data, "delete_media")
        ),
        "DeleteChatUpdate" => change!(
            DeleteChatUpdate, data, jid, action::DeleteChatAction { message_range: range(), ..Default::default() },
            delete_media = field(data, "delete_media")
        ),
        "StarUpdate" => change!(
            StarUpdate, data, chat_jid, action::StarAction { starred: field(act, "starred"), ..Default::default() },
            maybe_participant_jid = field(data, "participant_jid"), message_id = field(data, "message_id"),
            from_me = field(data, "from_me")
        ),
        "DeleteMessageForMeUpdate" => change!(
            DeleteMessageForMeUpdate, data, chat_jid, action::DeleteMessageForMeAction::default(),
            maybe_participant_jid = field(data, "participant_jid"), message_id = field(data, "message_id"),
            from_me = field(data, "from_me")
        ),
        "ContactUpdate" => change!(ContactUpdate, data, jid, action::ContactAction {
            full_name: field(act, "full_name"),
            first_name: field(act, "first_name"),
            lid_jid: field(act, "lid_jid"),
            pn_jid: field(act, "pn_jid"),
            ..Default::default()
        }),
        "ContactRemoved" => {
            let removed = ContactRemoved::builder().jid(field(data, "jid")).timestamp(field(data, "timestamp"));
            Event::ContactRemoved(removed.from_full_sync(field(data, "from_full_sync")).build())
        }
        "SelfPushNameUpdated" => {
            let update = SelfPushNameUpdated::builder().from_server(field(data, "from_server"));
            Event::SelfPushNameUpdated(update.old_name(field(data, "old_name")).new_name(field(data, "new_name")).build())
        }
        "PictureUpdate" => {
            let update = PictureUpdate::builder().jid(field(data, "jid")).timestamp(field(data, "timestamp"));
            let update = update.removed(field(data, "removed")).maybe_picture_id(field(data, "picture_id"));
            Event::PictureUpdate(update.build())
        }
        "Receipt" => {
            let ids = field::<Vec<String>>(data, "message_ids").into_iter().map(Into::into).collect();
            let receipt = Receipt::builder().source(source(&data["source"])).message_ids(ids);
            let receipt = receipt.timestamp(field(data, "timestamp")).offline(field(data, "offline"));
            Event::Receipt(receipt.r#type(receipt_type(field(data, "type"))).build())
        }
        "ServerAck" => {
            let ack = ServerAck::builder().id(field(data, "id")).maybe_class(field(data, "class"));
            let ack = ack.maybe_from(field(data, "from")).maybe_timestamp(field(data, "timestamp"));
            Event::ServerAck(ack.maybe_error(field(data, "error")).build())
        }
        "UndecryptableMessage" => {
            let message = UndecryptableMessage::builder().info(Arc::new(info(&data["info"])));
            let message = message.is_unavailable(field(data, "is_unavailable"));
            let mode = if data["decrypt_fail_mode"] == "hide" { DecryptFailMode::Hide } else { DecryptFailMode::Show };
            let view_once = data["unavailable_type"] == "view_once";
            let unavailable = if view_once { UnavailableType::ViewOnce } else { UnavailableType::Unknown };
            Event::UndecryptableMessage(message.unavailable_type(unavailable).decrypt_fail_mode(mode).build())
        }
        "GroupUpdate" => {
            let update = GroupUpdate::builder().group_jid(field(data, "group_jid")).action(Box::new(group_change(act)));
            let update = update.maybe_notification_id(field(data, "notification_id")).action_index(field(data, "action_index"));
            let update = update.maybe_participant(field(data, "participant")).maybe_participant_pn(field(data, "participant_pn"));
            let update = update.timestamp(field::<DateTime<Utc>>(data, "timestamp"));
            Event::GroupUpdate(update.is_lid_addressing_mode(field(data, "is_lid_addressing_mode")).build())
        }
        "HistorySync" => {
            let bytes = std::fs::read(run.join(field::<String>(data, "file"))).expect("a chunk");
            let chunk = LazyHistorySync::new(
                packed(&bytes).into(),
                bytes.len(),
                field(data, "sync_type"),
                field(data, "chunk_order"),
                field(data, "progress"),
            );
            Event::HistorySync(Box::new(chunk))
        }
        "Connected" | "Disconnected" | "DirtyState" | "AppStateSyncFailed" | "ContactUpdated" | "OfflineSyncPreview"
        | "OfflineSyncCompleted" | "OfflineSyncInterrupted" => return None,
        other => panic!("{other} can't be replayed yet"),
    })
}

fn receipt_type(name: String) -> ReceiptType {
    match name.as_str() {
        "Delivered" => ReceiptType::Delivered,
        "Read" => ReceiptType::Read,
        "ReadSelf" => ReceiptType::ReadSelf,
        "Played" => ReceiptType::Played,
        "PlayedSelf" => ReceiptType::PlayedSelf,
        _ => ReceiptType::Other(name),
    }
}

fn group_change(change: &Value) -> GroupNotificationAction {
    let people = change["participants"].as_array().into_iter().flatten();
    let participants = people
        .map(|person| GroupParticipantInfo {
            jid: field(person, "jid"),
            phone_number: field(person, "phone_number"),
            display_name: None,
            r#type: None,
            lid: field(person, "lid"),
            username: None,
            join_time: None,
            group_history_sent_state: None,
        })
        .collect();
    match change["type"].as_str() {
        Some("add") => GroupNotificationAction::Add { participants, reason: None },
        Some("remove") => GroupNotificationAction::Remove { participants, reason: None },
        other => panic!("the group change {other:?} can't be replayed yet"),
    }
}

/// How a recording is played. WhatsApp and the PC decide this differently every time.
#[derive(Clone, Copy)]
struct Way {
    per_commit: usize,
    /// Each history chunk is stored before the next event, or all of them at the end.
    history_at_once: bool,
    times: usize,
}

async fn play(recording: &Recording, way: Way) -> (Folder, Ingest) {
    let folder = Folder::new(&format!("replay-{}-{}-{}", recording.name, way.per_commit, way.times));
    let ingest = Ingest::new(Arc::new(folder.open()));
    ingest.learn_me(recording.me.clone()).await.expect("me");
    for _ in 0..way.times {
        let mut events = Vec::new();
        for step in &recording.steps {
            match step {
                Step::Messages(messages) => {
                    ingest.events(std::mem::take(&mut events)).await;
                    ingest.messages(Ids::default(), messages.clone()).await.expect("stored");
                }
                Step::Event(event) => {
                    events.push(event.clone());
                    let history = way.history_at_once && matches!(**event, Event::HistorySync(_));
                    if history || events.len() == way.per_commit {
                        ingest.events(std::mem::take(&mut events)).await;
                    }
                    if history {
                        finish_history(&ingest).await;
                    }
                }
            }
        }
        ingest.events(events).await;
        finish_history(&ingest).await;
    }
    (folder, ingest)
}

/// The IDs of all messages in the recording that have something to show, read without the store.
fn messages_of(recording: &Recording) -> HashSet<String> {
    let is_message = |message: &wa::Message| matches!(content::read(message), Content::Message(_));
    let mut ids = HashSet::new();
    for step in &recording.steps {
        match step {
            Step::Messages(messages) => {
                ids.extend(messages.iter().filter(|m| is_message(&m.message)).map(|m| m.info.id.to_string()));
            }
            Step::Event(_) => {}
        }
    }
    for bytes in &recording.history {
        let history = history_sync_decode(bytes).expect("a chunk");
        for message in history.conversations.iter().flat_map(|c| &c.messages).filter_map(|m| m.message.as_option()) {
            let notice = message.message_stub_type.is_some_and(|stub| stub != StubType::UNKNOWN);
            if notice || message.message.as_option().is_some_and(is_message) {
                ids.extend(message.key.as_option().and_then(|key| key.id.clone()));
            }
        }
    }
    ids
}

async fn ids(ingest: &Ingest, sql: &'static str) -> Vec<String> {
    ingest.store.read(move |c| rows::<Text, String>(c, sql, &[])).await.expect("IDs")
}

/// Where group senders' names come from in a recording, and how many the store ends up without (C2
/// test: most group senders showed as numbers). Numbers only. Run with `--ignored --nocapture`.
#[tokio::test]
#[ignore = "a look at this PC's recordings"]
async fn where_group_senders_names_come_from() {
    use std::collections::{BTreeMap, HashMap};
    let bare = |id: &str| match id.split_once('@') {
        Some((user, server)) => format!("{}@{server}", user.split(':').next().unwrap_or(user)),
        None => id.to_owned(),
    };
    for recording in recordings() {
        let mut report = BTreeMap::<String, i64>::new();
        let mut add = |key: String, n: i64| *report.entry(key).or_default() += n;
        // Sender, and whether one of their messages came with a name.
        let mut senders = HashMap::<String, bool>::new();
        let (mut listed, mut partner) = (HashSet::<String>::new(), HashMap::<String, String>::new());
        for bytes in &recording.history {
            let history = history_sync_decode(bytes).expect("a chunk");
            let kind = format!("{:?}", history.sync_type);
            add(format!("chunks {kind}"), 1);
            add(format!("listed names {kind}"), history.pushnames.len() as i64);
            for name in &history.pushnames {
                let id = bare(name.id.as_deref().unwrap_or_default());
                add(format!("listed names by {}", id.rsplit('@').next().unwrap_or_default()), 1);
                listed.insert(id);
            }
            for pair in &history.phone_number_to_lid_mappings {
                if let (Some(pn), Some(lid)) = (pair.pn_jid.as_deref(), pair.lid_jid.as_deref()) {
                    partner.insert(bare(pn), bare(lid));
                    partner.insert(bare(lid), bare(pn));
                }
            }
            add(format!("number-LID pairs {kind}"), history.phone_number_to_lid_mappings.len() as i64);
            add(format!("inline contacts {kind}"), history.inline_contacts.len() as i64);
            for conversation in history.conversations.iter().filter(|c| c.id.ends_with("@g.us")) {
                add(format!("group conversations {kind}"), 1);
                add(format!("group member lists' members {kind}"), conversation.participant.len() as i64);
                for message in conversation.messages.iter().filter_map(|m| m.message.as_option()) {
                    let Some(key) = message.key.as_option() else { continue };
                    let Some(sender) = message.participant.as_deref().or(key.participant.as_deref()) else { continue };
                    if key.from_me.unwrap_or_default() {
                        continue;
                    }
                    let named = message.push_name.as_deref().is_some_and(|name| !name.is_empty());
                    add(format!("group messages from others {kind}"), 1);
                    add(format!("  of them with a name {kind}"), i64::from(named));
                    add(format!("  of them notices {kind}"), i64::from(message.message_stub_type.is_some()));
                    *senders.entry(bare(sender)).or_default() |= named;
                }
            }
        }
        for step in &recording.steps {
            let Step::Messages(messages) = step else { continue };
            for message in messages.iter().filter(|m| m.info.source.is_group && !m.info.source.is_from_me) {
                let named = !message.info.push_name.is_empty();
                add("live group messages from others".into(), 1);
                add("  of them with a name (live)".into(), i64::from(named));
                *senders.entry(bare(&message.info.source.sender.to_string())).or_default() |= named;
            }
        }
        let (_folder, ingest) = play(&recording, Way { per_commit: 256, history_at_once: false, times: 1 }).await;
        let named_in_store: HashSet<String> = ids(&ingest, "SELECT j.jid FROM person_jid AS j JOIN person AS p
            ON p.person_id = j.person_id WHERE coalesce(p.saved_name, p.verified_name, p.push_name) IS NOT NULL")
        .await
        .into_iter()
        .collect();
        for (sender, named) in &senders {
            let via_partner = partner.get(sender).is_some_and(|other| listed.contains(other));
            let how = match (named, listed.contains(sender), via_partner) {
                (true, _, _) => "a message brought it",
                (false, true, _) => "only the name list, same ID",
                (false, false, true) => "only the name list, the other ID",
                (false, false, false) => "none anywhere",
            };
            add(format!("group senders: {how}"), 1);
            add(format!("group senders: {how}, named in the store"), i64::from(named_in_store.contains(sender)));
            add(format!("group senders by {}", sender.rsplit('@').next().unwrap_or_default()), 1);
        }
        let unnamed = "SELECT count(*) FROM person AS p WHERE p.saved_name IS NULL AND p.verified_name IS NULL
            AND p.push_name IS NULL AND p.person_id <> 0 AND EXISTS (SELECT 1 FROM message AS m JOIN chat AS c
            ON c.chat_id = m.chat_id WHERE c.kind = 1 AND m.sender_key = p.person_id)";
        add("store: group senders without a name".into(), one(&ingest, unnamed).await);
        let all = "SELECT count(DISTINCT m.sender_key) FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id
            WHERE c.kind = 1 AND m.sender_key <> 0";
        add("store: group senders".into(), one(&ingest, all).await);
        println!("== {}", recording.name);
        report.iter().for_each(|(key, n)| println!("{key}: {n}"));
    }
}

#[tokio::test]
async fn recordings_end_the_same_however_they_are_played() {
    for recording in recordings() {
        let name = &recording.name;
        let (_folder, ingest) = play(&recording, Way { per_commit: 256, history_at_once: false, times: 1 }).await;
        assert_eq!(one(&ingest, "SELECT count(*) FROM history_chunk").await, 0, "{name}: history left");
        let failed = "SELECT coalesce(sum(value), 0) FROM counter WHERE name IN ('events_failed', 'history_damaged', 'kept_away')";
        assert_eq!(one(&ingest, failed).await, 0, "{name}: not stored");

        let stored: HashSet<_> = ids(&ingest, "SELECT wa_id FROM message WHERE kind <> 0").await.into_iter().collect();
        let lost: Vec<_> = messages_of(&recording).into_iter().filter(|id| !stored.contains(id)).collect();
        assert!(lost.is_empty(), "{name}: {} lost, such as {:?}", lost.len(), lost.first());
        // A receipt's row can wait in a second chat: `name_recipient` asks the library for what joins
        // them, and a recording doesn't have that.
        let twice = "SELECT wa_id FROM message GROUP BY wa_id, CASE kind WHEN 0 THEN chat_id END HAVING count(*) > 1
                     UNION SELECT wa_id FROM message GROUP BY wa_id, chat_id HAVING count(*) > 1";
        let twice = ids(&ingest, twice).await;
        assert!(twice.is_empty(), "{name}: {} there twice, such as {:?}", twice.len(), twice.first());

        let expected = shown(&ingest).await;
        let (_folder, ingest) = play(&recording, Way { per_commit: 40, history_at_once: true, times: 2 }).await;
        let got = shown(&ingest).await;
        let different: Vec<_> = expected.iter().zip(&got).filter(|(a, b)| a != b).collect();
        assert!(expected.len() == got.len() && different.is_empty(), "{name}: {} and {} lines, first difference {:?}",
            expected.len(), got.len(), different.first());
    }
}
/// Where a group notice in the history names who did it (C4 retest: every one read "You"). Numbers
/// only. Run with `--ignored --nocapture`.
#[test]
#[ignore = "a look at this PC's recordings"]
fn who_group_notices_name() {
    use std::collections::BTreeMap;
    let is_jid = |value: &str| value.contains('@');
    for recording in recordings() {
        let mut report = BTreeMap::<String, i64>::new();
        let me: Vec<String> = recording.me.jids().map(|jid| jid.split('@').next().unwrap_or_default().to_owned()).collect();
        let mine = |jid: &str| me.iter().any(|user| !user.is_empty() && jid.split(['@', ':']).next() == Some(user.as_str()));
        for bytes in &recording.history {
            let history = history_sync_decode(bytes).expect("a chunk");
            for conversation in history.conversations.iter().filter(|c| c.id.ends_with("@g.us")) {
                for message in conversation.messages.iter().filter_map(|m| m.message.as_option()) {
                    let Some(stub) = message.message_stub_type.filter(|&stub| stub != StubType::UNKNOWN) else { continue };
                    let Some(key) = message.key.as_option() else { continue };
                    let name = format!("{stub:?}");
                    let mut add = |what: &str, yes: bool| *report.entry(format!("{name}: {what}")).or_default() += i64::from(yes);
                    add("count", true);
                    add("from_me", key.from_me.unwrap_or_default());
                    add("message.participant", message.participant.as_deref().is_some_and(|p| !p.is_empty()));
                    add("key.participant", key.participant.as_deref().is_some_and(|p| !p.is_empty()));
                    add("a participant that is the user", message.participant.as_deref().or(key.participant.as_deref()).is_some_and(mine));
                    add("values", !message.message_stub_parameters.is_empty());
                    add("first value an ID", message.message_stub_parameters.first().is_some_and(|v| is_jid(v)));
                    add("first value the user", message.message_stub_parameters.first().is_some_and(|v| is_jid(v) && mine(v)));
                    add("values >1", message.message_stub_parameters.len() > 1);
                    let values = &message.message_stub_parameters;
                    let name_now = conversation.name.as_deref();
                    add("first value the group's name now", name_now.is_some() && values.first().map(String::as_str) == name_now);
                    add("second value the group's name now", name_now.is_some() && values.get(1).map(String::as_str) == name_now);
                    add("participant a LID", message.participant.as_deref().is_some_and(|p| p.ends_with("@lid")));
                    add("first value a LID", values.first().is_some_and(|v| v.ends_with("@lid")));
                    add("third value", values.len() > 2);
                    add("first value the participant", message.message_stub_parameters.first().is_some_and(|v| {
                        message.participant.as_deref().or(key.participant.as_deref()).is_some_and(|p| p.split([':', '@']).next() == v.split([':', '@']).next())
                    }));
                }
            }
        }
        // The order of a name change's two values: is one change's old name the previous change's new one?
        for bytes in &recording.history {
            let history = history_sync_decode(bytes).expect("a chunk");
            for conversation in history.conversations.iter().filter(|c| c.id.ends_with("@g.us")) {
                let mut changes: Vec<(u64, Vec<String>)> = conversation
                    .messages
                    .iter()
                    .filter_map(|m| m.message.as_option())
                    .filter(|m| m.message_stub_type == Some(StubType::GROUP_CHANGE_SUBJECT))
                    .map(|m| (m.message_timestamp.unwrap_or_default(), m.message_stub_parameters.clone()))
                    .collect();
                changes.sort_by_key(|(at, _)| *at);
                for pair in changes.windows(2) {
                    let (before, after) = (&pair[0].1, &pair[1].1);
                    let mut add = |what: &str, yes: bool| *report.entry(format!("subject pairs: {what}")).or_default() += i64::from(yes);
                    add("count", true);
                    add("later second = earlier first", after.get(1).is_some() && after.get(1) == before.first());
                    add("later first = earlier second", after.first().is_some() && after.first() == before.get(1));
                }
                for (_, values) in &changes {
                    let mut add = |what: &str, yes: bool| *report.entry(format!("subject values: {what}")).or_default() += i64::from(yes);
                    add("second has @", values.get(1).is_some_and(|v| v.contains('@')));
                    add("second digits", values.get(1).is_some_and(|v| !v.is_empty() && v.chars().all(|c| c.is_ascii_digit())));
                    add("second empty", values.get(1).is_some_and(String::is_empty));
                }
            }
        }
        println!("== {}", recording.name);
        report.iter().for_each(|(key, n)| println!("{key}: {n}"));
    }
}

/// Whom the stored group notices can still name (C4 retest, old notices): for each ID in a notice's
/// values, what the store knows of that person after the recording, by the notice's type. Counts only.
#[tokio::test]
#[ignore = "reads the local recordings; counts only"]
async fn whom_stored_notices_can_name() {
    for recording in recordings() {
        let (_folder, ingest) = play(&recording, Way { per_commit: 256, history_at_once: false, times: 1 }).await;
        println!("== {}", recording.name);
        let report = ids(
            &ingest,
            "SELECT t || ' | ' || what || ': ' || count(*) FROM (
                 SELECT json_extract(m.details, '$.type') AS t,
                        CASE WHEN j.jid IS NULL THEN 'no one by that ID'
                             WHEN coalesce(p.saved_name, p.verified_name, p.push_name) IS NOT NULL THEN 'a name'
                             WHEN p.pn IS NOT NULL THEN 'a number'
                             WHEN p.hidden_number IS NOT NULL THEN 'a partly hidden number'
                             ELSE 'only the LID' END
                        || CASE WHEN v.value LIKE '%@lid' THEN ' (named by LID)' ELSE ' (named by number)' END AS what
                 FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id AND c.kind = 1,
                      json_each(m.details, '$.values') AS v
                 LEFT JOIN person_jid AS j ON j.jid = v.value LEFT JOIN person AS p ON p.person_id = j.person_id
                 WHERE m.kind = 16 AND json_valid(m.details) AND v.value LIKE '%@%')
             GROUP BY t, what ORDER BY t, what",
        )
        .await;
        report.iter().for_each(|line| println!("  {line}"));
        let marked = ids(
            &ingest,
            "SELECT json_extract(details, '$.type') || ': ' || count(*) || ' notices, ' || count(CASE WHEN json_extract(details, '$.by') = 'unknown' THEN 1 END)
                 || ' by unknown, ' || count(CASE WHEN coalesce(json_array_length(details, '$.values'), 0) = 0 THEN 1 END) || ' without values'
             FROM message WHERE kind = 16 AND json_valid(details) AND chat_id IN (SELECT chat_id FROM chat WHERE kind = 1)
             GROUP BY json_extract(details, '$.type') ORDER BY 1",
        )
        .await;
        marked.iter().for_each(|line| println!("  {line}"));
    }
}

/// Where the chats the phone archived end up (C4 retest: Archived counted 98 here and 113 on the
/// phone). Counts from the recording's newest archive change per chat, then from the store after
/// playing it. Numbers only. Run with `--ignored --nocapture`.
#[tokio::test]
#[ignore = "a look at this PC's recordings"]
async fn where_archived_chats_go() {
    use std::collections::HashMap;
    for recording in recordings() {
        let mut newest = HashMap::<String, (i64, bool)>::new();
        for step in &recording.steps {
            let Step::Event(event) = step else { continue };
            let Event::ArchiveUpdate(e) = &**event else { continue };
            let at = e.action_timestamp.unwrap_or(e.timestamp).timestamp_millis();
            let archived = e.action.archived.unwrap_or_default();
            let entry = newest.entry(e.jid.to_string()).or_insert((at, archived));
            if at >= entry.0 {
                *entry = (at, archived);
            }
        }
        if newest.is_empty() {
            continue;
        }
        let archived = newest.values().filter(|(_, archived)| *archived).count();
        let by_server = |want: &str| newest.iter().filter(|(jid, (_, a))| *a && jid.ends_with(want)).count();
        println!(
            "{}: {} chats changed, {archived} archived last ({} @s.whatsapp.net, {} @lid, {} @g.us, {} other)",
            recording.name,
            newest.len(),
            by_server("@s.whatsapp.net"),
            by_server("@lid"),
            by_server("@g.us"),
            archived - by_server("@s.whatsapp.net") - by_server("@lid") - by_server("@g.us"),
        );
        let (_folder, ingest) = play(&recording, Way { per_commit: 256, history_at_once: false, times: 1 }).await;
        let report = ids(
            &ingest,
            "SELECT 'archived chats in folder ' || folder || ': ' || count(*) || ' (no message ' || sum(last_msg_id IS NULL)
                 || ', deleted ' || sum(deleted_ms > 0) || ', locked ' || sum(locked) || ', kind ' || group_concat(DISTINCT kind) || ')'
             FROM chat WHERE archived GROUP BY folder ORDER BY folder",
        )
        .await;
        report.iter().for_each(|line| println!("  {line}"));
        let counted = ids(
            &ingest,
            "SELECT 'the list counts ' || count(*) || ', the Archived row ' || sum(unread > 0 OR marked_unread = 1)
                 || ' (unread from the history only ' || sum(unread > 0 AND unread = unread_older) || ')' FROM chat WHERE folder = 2",
        )
        .await;
        counted.iter().for_each(|line| println!("  {line}"));
        // What the history says is unread in the chats that end archived: the phone's number then.
        // A conversation comes in several chunks: the largest count wins, as the core keeps it.
        let mut conversations = HashMap::<String, (bool, u32, bool)>::new();
        for bytes in &recording.history {
            let history = history_sync_decode(bytes).expect("a chunk");
            for conversation in &history.conversations {
                let archived = newest.get(&conversation.id).map(|(_, a)| *a).or(conversation.archived).unwrap_or_default();
                let entry = conversations.entry(conversation.id.clone()).or_insert((archived, 0, false));
                entry.0 |= archived;
                entry.1 = entry.1.max(conversation.unread_count.unwrap_or_default());
                entry.2 |= conversation.marked_as_unread.unwrap_or_default();
            }
        }
        let archived: Vec<_> = conversations.values().filter(|(archived, _, _)| *archived).collect();
        let unread = archived.iter().filter(|(_, count, marked)| *count > 0 || *marked).count();
        let by = |want: &str| conversations.iter().filter(|(id, (a, n, m))| *a && (*n > 0 || *m) && id.ends_with(want)).count();
        println!(
            "  history: {} archived conversations, {unread} unread ({} @lid, {} @s.whatsapp.net, {} @g.us)",
            archived.len(),
            by("@lid"),
            by("@s.whatsapp.net"),
            by("@g.us"),
        );
    }
}

/// Whether the store keeps an album's link on its history photos and videos (plan-09 D4a: a store
/// copy had 287 album headers but one linked album, while the recordings' chunks link 2,150 items).
/// Numbers only. Run with `--ignored --nocapture`.
#[tokio::test]
#[ignore = "a look at this PC's recordings"]
async fn album_links_in_the_store() {
    for recording in recordings() {
        let (_folder, ingest) = play(&recording, Way { per_commit: 256, history_at_once: false, times: 1 }).await;
        let linked = one(&ingest, "SELECT count(*) FROM message WHERE kind IN (2, 3) AND json_extract(details, '$.album') IS NOT NULL").await;
        let media = one(&ingest, "SELECT count(*) FROM message WHERE kind IN (2, 3)").await;
        let albums = one(&ingest, "SELECT count(DISTINCT chat_id || ' ' || json_extract(details, '$.album')) FROM message WHERE kind IN (2, 3) AND json_extract(details, '$.album') IS NOT NULL").await;
        println!("{}: photos and videos {media}, with an album link {linked}, albums {albums}", recording.history.len());
    }
}