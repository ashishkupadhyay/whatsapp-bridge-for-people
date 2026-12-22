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
    let Ok(runs) = std::fs::read_dir(native.join("fixtures-local")) else { return Vec::new() };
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