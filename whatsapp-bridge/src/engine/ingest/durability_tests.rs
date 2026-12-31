//! History, an app that is killed in the middle of it, and how fast it goes. Made-up data
//! (SEC-REL-03).

use super::tests::{ANA, ANA_LID, BEN, GROUP, ME_PN, inbound, jid, text};
use super::*;
use crate::engine::testing::{Folder, Kill, confirm, history_committed, kill_folder, number, run_and_kill_at};
use std::time::Instant;
use whatsapp_rust::buffa::{Message as _, MessageField};
use whatsapp_rust::types::events::LazyHistorySync;
use whatsapp_rust::waproto::whatsapp as wa;

/// zlib without compression, so that the tests need no compressor.
pub(in crate::engine) fn packed(bytes: &[u8]) -> Vec<u8> {
    let mut out = vec![0x78, 0x01];
    let blocks: Vec<_> = bytes.chunks(0xffff).collect();
    for (n, block) in blocks.iter().enumerate() {
        let len = block.len() as u16;
        out.push((n + 1 == blocks.len()).into());
        out.extend(len.to_le_bytes());
        out.extend((!len).to_le_bytes());
        out.extend(*block);
    }
    let (mut a, mut b) = (1u32, 0u32);
    for byte in bytes {
        a = (a + u32::from(*byte)) % 65_521;
        b = (b + a) % 65_521;
    }
    out.extend(((b << 16) | a).to_be_bytes());
    out
}

pub(super) fn chunk(history: &wa::HistorySync) -> Arc<Event> {
    let bytes = history.encode_to_vec();
    let lazy = LazyHistorySync::new(packed(&bytes).into(), bytes.len(), 0, Some(1), Some(100));
    Arc::new(Event::HistorySync(Box::new(lazy)))
}

pub(in crate::engine) fn old(id: &str, from_me: bool, participant: Option<&str>, at: u64, message: wa::Message) -> wa::WebMessageInfo {
    wa::WebMessageInfo {
        key: MessageField::some(wa::MessageKey { id: Some(id.into()), from_me: Some(from_me), ..Default::default() }),
        message: MessageField::some(message),
        message_timestamp: Some(at),
        participant: participant.map(Into::into),
        ..Default::default()
    }
}

/// `messages` newest first, as the phone sends them.
pub(in crate::engine) fn conversation(id: &str, unread: u32, messages: Vec<wa::WebMessageInfo>) -> wa::Conversation {
    wa::Conversation {
        id: id.into(),
        unread_count: Some(unread),
        messages: messages
            .into_iter()
            .map(|message| wa::HistorySyncMsg { message: MessageField::some(message), ..Default::default() })
            .collect(),
        ..Default::default()
    }
}

pub(super) async fn finish_history(ingest: &Ingest) {
    while history::store_next(&ingest.store, never(), |_, _| {}).await.expect("history") {}
}

/// A stop that doesn't come.
fn never() -> watch::Receiver<bool> {
    watch::channel(false).1
}

async fn one(ingest: &Ingest, sql: &'static str) -> i64 {
    ingest.store.read(move |c| number(c, sql)).await.expect("a number")
}

async fn start(folder: &Folder) -> Ingest {
    let ingest = Ingest::new(Arc::new(folder.open()));
    ingest.learn_me(Ids::of([&jid(ME_PN)])).await.expect("me");
    ingest
}

/// What the phone might send after linking: a chat under the LID, a group, names at the end.
fn a_history() -> wa::HistorySync {
    use wa::web_message_info::{Status, StubType};
    let mut sent = old("M1", true, None, 120, text("yes"));
    sent.status = Some(Status::DELIVERY_ACK);
    sent.user_receipt.push(wa::UserReceipt { user_jid: ANA.into(), read_timestamp: Some(125), ..Default::default() });
    sent.reactions.push(wa::Reaction {
        key: MessageField::some(wa::MessageKey { id: Some("R1".into()), from_me: Some(false), ..Default::default() }),
        text: Some("👍".into()),
        sender_timestamp_ms: Some(126_000),
        ..Default::default()
    });
    let mut deleted = old("A0", false, None, 90, wa::Message::default());
    deleted.message_stub_type = Some(StubType::REVOKE);
    let mut waiting = old("A4", false, None, 140, wa::Message::default());
    waiting.message_stub_type = Some(StubType::CIPHERTEXT);
    let mut joined = old("N1", false, None, 290, wa::Message::default());
    joined.message_stub_type = Some(StubType::GROUP_PARTICIPANT_ADD);
    joined.message_stub_parameters.push(BEN.into());
    let a1 = old("A1", false, None, 100, text("first"));
    let a2 = old("A2", false, None, 100, text("second, in the same second"));
    let mut group = conversation(GROUP, 1, vec![old("G1", false, Some(BEN), 300, text("in the group")), joined]);
    group.name = Some("Trip".into());
    for member in [ME_PN, BEN] {
        group.participant.push(wa::GroupParticipant { user_jid: member.into(), ..Default::default() });
    }
    let mut ana = conversation(ANA_LID, 2, vec![waiting, sent, a2, a1, deleted]);
    ana.pinned = Some(77);
    ana.end_of_history_transfer_type =
        Some(wa::conversation::EndOfHistoryTransferType::COMPLETE_AND_NO_MORE_MESSAGE_REMAIN_ON_PRIMARY);
    wa::HistorySync {
        conversations: vec![ana, group],
        pushnames: vec![wa::Pushname { id: Some(BEN.into()), pushname: Some("Ben".into()), ..Default::default() }],
        phone_number_to_lid_mappings: vec![wa::PhoneNumberToLIDMapping {
            pn_jid: Some(ANA.into()),
            lid_jid: Some(ANA_LID.into()),
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[tokio::test]
async fn history_and_live_messages_become_one() {
    let folder = Folder::new("history");
    let ingest = start(&folder).await;
    // Two arrived live before the history did, one of them the history has too.
    let live = vec![inbound(ANA, ANA, "A2", 100, text("second, in the same second")), inbound(ANA, ANA, "A5", 150, text("new"))];
    ingest.messages(Ids::default(), live).await.expect("live");
    for _ in 0..2 {
        ingest.events(vec![chunk(&a_history())]).await;
        assert_eq!(one(&ingest, "SELECT count(*) FROM history_chunk").await, 1, "saved before it is worked off");
        finish_history(&ingest).await;
        assert_eq!(one(&ingest, "SELECT count(*) FROM history_chunk").await, 0);

        assert_eq!(one(&ingest, "SELECT count(*) FROM chat").await, 2, "one chat for both of Ana's IDs");
        assert_eq!(one(&ingest, "SELECT count(*) FROM message").await, 8);
        let ana = "SELECT unread FROM chat WHERE person_id IS NOT NULL AND pinned_ts_ms = 77000 AND history_complete = 1";
        assert_eq!(one(&ingest, ana).await, 3, "two the phone counted and the new one");
        assert_eq!(one(&ingest, "SELECT unread FROM chat WHERE title = 'Trip'").await, 1);
        assert_eq!(one(&ingest, "SELECT count(*) FROM member").await, 2);
        assert_eq!(one(&ingest, "SELECT count(*) FROM person WHERE push_name = 'Ben'").await, 1);
        let sent = "SELECT count(*) FROM message AS m JOIN reaction USING (msg_id) JOIN receipt USING (msg_id) WHERE m.wa_id = 'M1' AND m.ack = 3";
        assert_eq!(one(&ingest, sent).await, 1);
        assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = 'A0' AND revoked = 1 AND ts_ms = 90000").await, 1);
        assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = 'A4' AND kind = 18").await, 1);
        assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = 'N1' AND kind = 16 AND details LIKE '%ADD%'").await, 1);
    }
    // The phone sends the message again that couldn't be decrypted.
    ingest.messages(Ids::default(), vec![inbound(ANA, ANA, "A4", 140, text("recovered"))]).await.expect("live");
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE text = 'recovered' AND kind = 1").await, 1);
}

/// The phone lists some numbers with a LID from before, and then with the one in use. What came under
/// the number belongs to the second.
#[tokio::test]
async fn a_number_with_two_lids_belongs_to_the_last_one() {
    let folder = Folder::new("two-lids");
    let ingest = start(&folder).await;
    ingest.messages(Ids::default(), vec![inbound(GROUP, ANA, "G1", 100, text("hello"))]).await.expect("live");
    let pair = |lid: &str| wa::PhoneNumberToLIDMapping { pn_jid: Some(ANA.into()), lid_jid: Some(lid.into()), ..Default::default() };
    let history = wa::HistorySync {
        conversations: vec![conversation(GROUP, 0, vec![old("G1", false, Some(ANA_LID), 100, text("hello"))])],
        phone_number_to_lid_mappings: vec![pair("70001@lid"), pair(ANA_LID)],
        ..Default::default()
    };
    for _ in 0..2 {
        ingest.events(vec![chunk(&history)]).await;
        finish_history(&ingest).await;
        assert_eq!(one(&ingest, "SELECT count(*) FROM message").await, 1);
    }
}

#[tokio::test]
async fn a_damaged_chunk_gives_what_can_be_read() {
    let folder = Folder::new("damaged");
    let ingest = start(&folder).await;
    let many = |count: usize| wa::HistorySync {
        conversations: (0..count).map(|n| conversation(&format!("49{n:06}@s.whatsapp.net"), 0, vec![old("A", false, None, 5, text("x"))])).collect(),
        ..Default::default()
    };
    let bytes = many(1200).encode_to_vec();
    let mut packed = packed(&bytes);
    packed.truncate(packed.len() / 2);
    let lazy = LazyHistorySync::new(packed.into(), bytes.len(), 0, None, None);
    ingest.events(vec![Arc::new(Event::HistorySync(Box::new(lazy))), chunk(&many(3))]).await;
    finish_history(&ingest).await;
    let stored = one(&ingest, "SELECT count(*) FROM message").await;
    assert!((400..800).contains(&stored), "{stored}");
    assert_eq!(one(&ingest, "SELECT count(*) FROM history_chunk").await, 0);
}

/// The whole way: the library's events go in, `run` stores them, also what the last run left.
#[tokio::test]
async fn run_stores_events_and_waiting_history() {
    let folder = Folder::new("run");
    let ingest = start(&folder).await;
    ingest.events(vec![chunk(&a_history())]).await;
    let (inbox, events) = Ingest::inbox();
    let mut committed = ingest.committed();
    let feed = async move {
        // Nothing sent yet: only the history that waited.
        committed.changed().await.expect("running");
        inbox.handle_event(chunk(&a_history()));
        drop(inbox);
    };
    tokio::join!(ingest.run(events, never()), feed);
    assert_eq!(one(&ingest, "SELECT count(*) FROM history_chunk").await, 0);
    assert_eq!(one(&ingest, "SELECT count(*) FROM message").await, 7);
}

const BACKLOG: usize = 600;
const CONVERSATIONS: usize = 40;

/// The messages that waited on the server, in the batches the library makes of them.
fn backlog() -> Vec<Vec<InboundMessage>> {
    let messages: Vec<_> = (0..BACKLOG)
        .map(|n| {
            let (chat, sender) = [(ANA, ANA), (ANA_LID, ANA_LID), (GROUP, ANA), (GROUP, BEN), (BEN, BEN)][n % 5];
            let mut message = inbound(chat, sender, &format!("B{n}"), 1_000_000 + n as i64, text(&format!("waiting message {n}")));
            // Which IDs are one person is learned in the middle.
            if n > BACKLOG / 2 && sender == ANA {
                Arc::make_mut(&mut message.info).source.sender_alt = Some(jid(ANA_LID));
            }
            message
        })
        .collect();
    messages.chunks(20).map(<[_]>::to_vec).collect()
}

pub(super) fn long_history(conversations: usize, messages: usize) -> wa::HistorySync {
    let of_chat = |chat: usize| {
        let message = |n: usize| old(&format!("H{n}"), n % 3 == 0, None, 1000 + n as u64, text("An old message of ordinary length"));
        conversation(&format!("49{chat:06}@s.whatsapp.net"), 4, (0..messages).rev().map(message).collect())
    };
    wa::HistorySync { conversations: (0..conversations).map(of_chat).collect(), ..Default::default() }
}

/// Not a test of its own: the app that `killed_again_and_again_nothing_is_lost_or_doubled` kills.
#[tokio::test]
#[ignore = "started by killed_again_and_again_nothing_is_lost_or_doubled"]
async fn kill_target() {
    let Some(folder) = kill_folder() else { return };
    let ingest = start(&folder).await;
    // WhatsApp sends what wasn't confirmed again, and here even all of it.
    let messages = async {
        for (n, batch) in backlog().into_iter().enumerate() {
            ingest.messages(Ids::default(), batch).await.expect("stored");
            confirm(n as i64);
        }
    };
    let history = async { while history::store_next(&ingest.store, never(), |_, _| history_committed()).await.expect("history") {} };
    tokio::join!(messages, history);
}

/// REL-TEST-01: a backlog and a history import, killed 20 times.
#[tokio::test]
async fn killed_again_and_again_nothing_is_lost_or_doubled() {
    let folder = Folder::new("ingest-kill");
    let ingest = start(&folder).await;
    ingest.events(vec![chunk(&long_history(CONVERSATIONS, 250))]).await;
    ingest.store.close().await;
    let sound = "SELECT (SELECT integrity_check = 'ok' FROM pragma_integrity_check)
                     AND NOT EXISTS (SELECT 1 FROM pragma_foreign_key_check)
                     AND (SELECT count(*) FROM message) = (SELECT count(DISTINCT chat_id || ' ' || sender_key || ' ' || wa_id) FROM message)";
    let mut during_history = 0;
    for round in 0..20u64 {
        // Every third run is killed in the middle of the history, after it stored some; the others
        // at times from the start of the messages that waited (C5: with a fixed 700 ms the history,
        // now faster, was done after two of them, so 3 of the 20 kills came during it).
        let at = if round % 3 == 2 { Kill::InTheHistory } else { Kill::After(Duration::from_millis(round * 13 % 150)) };
        let app = "engine::ingest::durability_tests::kill_target";
        let confirmed = run_and_kill_at(app, &folder, at);
        let ingest = start(&folder).await;
        let stored = one(&ingest, "SELECT count(*) FROM message WHERE wa_id LIKE 'B%'").await;
        let confirmed = confirmed.expect("the app stored something") + 1;
        assert!(stored >= confirmed * 20, "round {round}: {stored} stored, {confirmed} batches confirmed");
        assert_eq!(one(&ingest, sound).await, 1, "round {round}");
        let half_done = "SELECT count(*) FROM history_chunk WHERE done > 0";
        during_history += one(&ingest, half_done).await;
        // C5: each start used to count as a try, so three kills before a chunk's first commit gave it up
        // for good. Only a failure counts now; nothing failed here.
        assert_eq!(one(&ingest, "SELECT coalesce(max(tries), 0) FROM history_chunk").await, 0, "round {round}: a kill is no failed try");
        ingest.store.close().await;
    }
    assert!(during_history >= 5, "only {during_history} kills came during the history");
    // Once without a kill.
    let ingest = start(&folder).await;
    finish_history(&ingest).await;
    for batch in backlog() {
        ingest.messages(Ids::default(), batch).await.expect("stored");
    }
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id LIKE 'B%'").await, BACKLOG as i64);
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id LIKE 'H%'").await, (CONVERSATIONS * 250) as i64);
    assert_eq!(one(&ingest, "SELECT count(*) FROM history_chunk").await, 0);
    assert_eq!(one(&ingest, "SELECT count(*) FROM chat").await, CONVERSATIONS as i64 + 3, "Ana has one chat");
    let unread = "SELECT count(*) FROM chat WHERE unread = CASE WHEN jid IS NULL AND last_ts_ms < 100000000 THEN 4 ELSE 240 END";
    assert_eq!(one(&ingest, unread).await, CONVERSATIONS as i64 + 2, "all but Ben's chat");
    assert_eq!(one(&ingest, "SELECT unread FROM chat WHERE unread NOT IN (4, 240)").await, 120, "Ben's chat");
    assert_eq!(one(&ingest, sound).await, 1);
}

/// Run alone: the commands are in plan-09's stage B2 report.
#[tokio::test]
#[ignore = "a measurement"]
async fn ingest_speed() {
    let folder = Folder::new("ingest-speed");
    let ingest = start(&folder).await;
    let (conversations, each) = (400, 125);
    let history = chunk(&long_history(conversations, each));
    let begin = Instant::now();
    ingest.events(vec![history]).await;
    println!("history chunk saved: {:?}", begin.elapsed());
    let begin = Instant::now();
    finish_history(&ingest).await;
    let count = (conversations * each) as f64;
    println!("history: {:.0} messages/s", count / begin.elapsed().as_secs_f64());

    for size in [1usize, 20, 200] {
        let rounds = if size == 1 { 200 } else { 10_000 / size };
        let begin = Instant::now();
        for round in 0..rounds {
            let batch = (0..size)
                .map(|n| {
                    let chat = format!("49{:06}@s.whatsapp.net", (round * 7 + n * 13) % conversations);
                    inbound(&chat, &chat, &format!("L{size}-{round}-{n}"), 2_000_000 + (round * size + n) as i64, text("A new message of ordinary length"))
                })
                .collect();
            ingest.messages(Ids::default(), batch).await.expect("stored");
        }
        let took = begin.elapsed();
        println!("live, {size} per commit: {:.0} messages/s, {:?} per commit", (rounds * size) as f64 / took.as_secs_f64(), took / rounds as u32);
    }
    // The dearest thing that can happen: two people with long chats turn out to be one.
    let (one_id, other_id) = ("49000001@s.whatsapp.net", "78888@lid");
    let long: Vec<_> = (0..5_000).map(|n| inbound(other_id, other_id, &format!("P{n}"), 3_000_000 + n, text("words"))).collect();
    ingest.messages(Ids::default(), long).await.expect("stored");
    let begin = Instant::now();
    ingest.write(move |b| identity::person(b, &Ids::of([&jid(one_id), &jid(other_id)])).map(drop)).await.expect("merged");
    println!("two people become one, 5000 messages, {} in the store: {:?}", one(&ingest, "SELECT count(*) FROM message").await, begin.elapsed());
}

/// The history marks every group notice "from me" (C4 retest). Who did it is the participant; without
/// one it says so, and a notice stored before this (schema 9) gets its person when it comes again.
#[tokio::test]
async fn a_group_notice_from_the_history_names_who_did_it() {
    use wa::web_message_info::StubType;
    let folder = Folder::new("notice-person");
    let ingest = start(&folder).await;
    let notice = |id: &str, participant: Option<&str>, stub: StubType, value: &str| {
        let mut notice = old(id, true, participant, 200, wa::Message::default());
        notice.message_stub_type = Some(stub);
        notice.message_stub_parameters.push(value.into());
        notice
    };
    let notices = || {
        vec![
            notice("N1", Some(BEN), StubType::GROUP_CREATE, "Trip"),
            notice("N2", None, StubType::GROUP_CHANGE_ICON, "x"),
            notice("N3", Some(ME_PN), StubType::GROUP_CHANGE_SUBJECT, "Trip 2"),
            notice("N4", Some(BEN), StubType::GROUP_CHANGE_DESCRIPTION, "x"),
        ]
    };
    // N4 as C4 stored it, and as schema 9 marked it.
    ingest.events(vec![chunk(&wa::HistorySync { conversations: vec![conversation(GROUP, 0, vec![])], ..Default::default() })]).await;
    finish_history(&ingest).await;
    ingest
        .store
        .write(|c| {
            Ok(sql!(
                c,
                r#"INSERT INTO message (msg_id, chat_id, sender_key, wa_id, local_ts_ms, kind, details)
                   SELECT 9000, chat_id, 0, 'N4', 1, 16, '{"type":"GROUP_CHANGE_DESCRIPTION","values":["x"],"by":"unknown"}' FROM chat WHERE kind = 1"#
            )
            .map(drop)?)
        })
        .await
        .expect("old row");
    for _ in 0..2 {
        ingest.events(vec![chunk(&wa::HistorySync { conversations: vec![conversation(GROUP, 0, notices())], ..Default::default() })]).await;
        finish_history(&ingest).await;
        assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE kind = 16").await, 4, "each once");
        let by = "SELECT count(*) FROM message AS m JOIN person_jid AS j ON j.person_id = m.sender_key WHERE j.jid = '{BEN}' AND m.wa_id IN ('N1', 'N4')";
        let by = by.replace("{BEN}", BEN);
        assert_eq!(ingest.store.read(move |c| number(c, &by)).await.expect("Ben"), 2, "Ben made the group and changed its description");
        let unknown = "SELECT count(*) FROM message WHERE wa_id = 'N2' AND sender_key = 0 AND json_extract(details, '$.by') = 'unknown'";
        assert_eq!(one(&ingest, unknown).await, 1, "nobody named: not the user either");
        let mine = "SELECT count(*) FROM message WHERE wa_id = 'N3' AND sender_key = 0 AND json_extract(details, '$.by') IS NULL";
        assert_eq!(one(&ingest, mine).await, 1, "the user renamed it");
        assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = 'N4' AND json_extract(details, '$.by') IS NULL").await, 1);
    }
}
/// C5: a chunk that brings the app down at each start, before its first commit, is set aside after
/// `MAX_STARTS` such starts, so the app can start again; it is kept as it came. Closes or kills in
/// between commits never set a chunk aside, and a chunk set aside by the old count is tried again.
#[tokio::test]
async fn a_chunk_that_brings_the_app_down_is_set_aside_and_kept() {
    let folder = Folder::new("set-aside");
    let ingest = start(&folder).await;
    ingest.events(vec![chunk(&long_history(4, 300))]).await;
    // Nine starts that died before the chunk's first commit: it is still taken.
    for _ in 0..9 {
        assert!(history::take(&ingest.store).await.expect("take").is_some());
    }
    assert_eq!(history::set_aside(&ingest.store).await.expect("aside"), (0, 0));
    // The tenth start dies too.
    assert!(history::take(&ingest.store).await.expect("take").is_some());
    assert_eq!(history::set_aside(&ingest.store).await.expect("aside"), (0, 1));
    assert!(!history::store_next(&ingest.store, never(), |_, _| {}).await.expect("next"), "set aside: the app starts");
    assert_eq!(one(&ingest, "SELECT count(*) FROM history_chunk WHERE length(packed) > 0").await, 1, "kept as it came");
    assert_eq!(one(&ingest, "SELECT count(*) FROM message").await, 0);

    // Progress makes the starts count again from 0: the same chunk, before its tenth start.
    sql_update(&ingest, "UPDATE history_chunk SET starts = 9").await;
    finish_history(&ingest).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM message").await, 1200, "the whole chunk");
    assert_eq!(one(&ingest, "SELECT count(*) FROM history_chunk").await, 0);
}

async fn sql_update(ingest: &Ingest, sql: &'static str) {
    ingest.store.write(move |c| crate::engine::store::sql::sql!(c, sql).map(drop)).await.expect("update");
}