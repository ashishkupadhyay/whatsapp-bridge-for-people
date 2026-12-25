//! C5: a chat that is unread on the phone stays unread here after a link, also when its unread
//! message never came (no message at all, or only the notice that messages are encrypted), until it is
//! read here or on the phone. Made-up people (SEC-REL-03).

use super::durability_tests::{chunk, finish_history};
use super::tests::{ANA, BEN, ME_PN, jid, mark_read, play, start};

/// A third made-up person.
const CLEO: &str = "493333@s.whatsapp.net";
use super::*;
use crate::engine::query::messages::Place;
use crate::engine::store::sql::rows;
use diesel::sql_types::BigInt;
use whatsapp_rust::buffa::MessageField;
use whatsapp_rust::waproto::whatsapp as wa;

fn conversation(id: &str, unread: u32, at: u64, messages: Vec<wa::WebMessageInfo>) -> wa::Conversation {
    wa::Conversation {
        id: id.into(),
        unread_count: Some(unread),
        conversation_timestamp: Some(at),
        messages: messages.into_iter().map(|message| wa::HistorySyncMsg { message: MessageField::some(message), ..Default::default() }).collect(),
        ..Default::default()
    }
}

fn encrypted(id: &str, at: u64) -> wa::WebMessageInfo {
    wa::WebMessageInfo {
        key: MessageField::some(wa::MessageKey { id: Some(id.into()), from_me: Some(false), ..Default::default() }),
        message_stub_type: Some(wa::web_message_info::StubType::E2E_ENCRYPTED),
        message_timestamp: Some(at),
        ..Default::default()
    }
}

async fn unread(ingest: &Ingest, who: &'static str) -> i64 {
    let sql = format!(
        "SELECT c.unread FROM chat AS c JOIN person_jid AS j ON j.person_id = c.person_id WHERE j.jid = '{who}' AND c.kind = 0"
    );
    ingest.store().read(move |c| rows::<BigInt, i64>(c, &sql, &[])).await.expect("unread").first().copied().unwrap_or(-1)
}

async fn history(ingest: &Ingest, conversations: Vec<wa::Conversation>) {
    ingest.events(vec![chunk(&wa::HistorySync { conversations, ..Default::default() })]).await;
    finish_history(ingest).await;
}

#[tokio::test]
async fn a_count_without_its_messages_stays_until_the_chat_is_read() {
    let (_folder, ingest) = start("unread-without-messages").await;
    ingest.learn_me(Ids::of([&jid(ME_PN)])).await.expect("me");
    history(&ingest, vec![
        conversation(ANA, 2, 500, vec![]),
        conversation(BEN, 1, 600, vec![encrypted("E1", 100)]),
        conversation(CLEO, 1, 700, vec![encrypted("E2", 100)]),
    ])
    .await;
    assert_eq!((unread(&ingest, ANA).await, unread(&ingest, BEN).await, unread(&ingest, CLEO).await), (2, 1, 1), "the phone's counts");

    // A later chunk with older messages and no count says nothing newer.
    let older = wa::WebMessageInfo {
        key: MessageField::some(wa::MessageKey { id: Some("A0".into()), from_me: Some(false), ..Default::default() }),
        message: MessageField::some(super::tests::text("old")),
        message_timestamp: Some(50),
        ..Default::default()
    };
    history(&ingest, vec![conversation(ANA, 0, 60, vec![older]), conversation(BEN, 0, 0, vec![])]).await;
    assert_eq!((unread(&ingest, ANA).await, unread(&ingest, BEN).await), (2, 1), "kept");

    // Read here, and on the phone.
    let ana: i64 = ingest
        .store()
        .read(|c| rows::<BigInt, i64>(c, &format!("SELECT c.chat_id FROM chat AS c JOIN person_jid AS j ON j.person_id = c.person_id WHERE j.jid = '{ANA}'"), &[]))
        .await
        .expect("chat")[0];
    assert!(ingest.write(move |b| crate::engine::outbox::mark_read(b, ana, Place { ts_ms: 50_000, id: i64::MAX })).await.expect("read here"));
    play(&ingest, &[mark_read(BEN, true, 600, 900)]).await;
    assert_eq!((unread(&ingest, ANA).await, unread(&ingest, BEN).await, unread(&ingest, CLEO).await), (0, 0, 1));
}

/// An archived chat known by LID and number, with nothing of it here but the phone's count: read here,
/// the phone is told under both IDs, no receipt goes to anyone, and offline it waits in the outbox.
#[tokio::test]
async fn reading_here_tells_the_phone_and_waits_while_offline() {
    use crate::engine::outbox;
    use super::tests::ANA_LID;
    let (_folder, ingest) = start("unread-told").await;
    ingest.learn_me(Ids::of([&jid(ME_PN)])).await.expect("me");
    let mut ana = conversation(ANA_LID, 3, 800, vec![]);
    ana.archived = Some(true);
    let history_sync = wa::HistorySync {
        conversations: vec![ana],
        phone_number_to_lid_mappings: vec![wa::PhoneNumberToLIDMapping { pn_jid: Some(ANA.into()), lid_jid: Some(ANA_LID.into()), ..Default::default() }],
        ..Default::default()
    };
    ingest.events(vec![chunk(&history_sync)]).await;
    finish_history(&ingest).await;
    assert_eq!(unread(&ingest, ANA).await, 3);
    let (chat, folder): (i64, i64) = ingest
        .store()
        .read(|c| rows::<(BigInt, BigInt), (i64, i64)>(c, &format!("SELECT c.chat_id, c.folder FROM chat AS c JOIN person_jid AS j ON j.person_id = c.person_id WHERE j.jid = '{ANA}'"), &[]))
        .await
        .expect("chat")[0];
    assert_eq!(folder, 2, "archived");
    assert!(ingest.write(move |b| outbox::mark_read(b, chat, Place { ts_ms: 0, id: 0 })).await.expect("read here"));
    assert_eq!(unread(&ingest, ANA).await, 0);

    let now = super::now_ms();
    let due = ingest.store().read(move |c| outbox::due_reads(c, now)).await.expect("due");
    assert_eq!(due.len(), 1);
    assert!(due[0].messages.is_empty(), "no receipt to anyone: none of the messages is here");
    let told = due[0].tell_phone.as_ref().expect("the phone is told");
    assert_eq!(told.chats, [ANA_LID.to_owned(), ANA.to_owned()]);

    // Offline: it didn't go, and waits.
    let id = due[0].outbox_id;
    ingest.write(move |b| outbox::later(b, id)).await.expect("later");
    assert!(ingest.store().read(move |c| outbox::due_reads(c, now)).await.expect("due").is_empty(), "not again at once");
    let later = now + 3_600_000;
    assert_eq!(ingest.store().read(move |c| outbox::due_reads(c, later)).await.expect("due").len(), 1, "it is tried again");
    ingest.write(move |b| outbox::sent(b, id)).await.expect("sent");
    assert!(ingest.store().read(move |c| outbox::due_reads(c, later)).await.expect("due").is_empty(), "and goes once");
}
/// The list line of a chat without messages (C5 retest, from the phone's list): a notice the phone
/// shows as a line is the line, with its own time, and the row keeps the phone's time for its place;
/// the encryption notice isn't a line.
#[tokio::test]
async fn a_notice_is_the_line_only_when_the_phone_shows_it_as_one() {
    let (_folder, ingest) = start("notice-lines").await;
    ingest.learn_me(Ids::of([&jid(ME_PN)])).await.expect("me");
    let mut username = encrypted("U1", 300);
    username.message_stub_type = Some(wa::web_message_info::StubType::CHANGE_USERNAME);
    username.message_stub_parameters = vec![String::new(), "newname".into(), "1".into(), "Cleo".into()];
    history(&ingest, vec![conversation(BEN, 0, 600, vec![encrypted("E1", 100)]), conversation(CLEO, 0, 700, vec![username, encrypted("E2", 100)])]).await;
    let line = |who: &'static str| {
        let sql = format!(
            "SELECT printf('%s %d', coalesce((SELECT wa_id FROM message WHERE msg_id = c.last_msg_id), '-'), c.last_ts_ms)
             FROM chat AS c JOIN person_jid AS j ON j.person_id = c.person_id WHERE j.jid = '{who}'"
        );
        let store = ingest.store().clone();
        async move { store.read(move |c| rows::<diesel::sql_types::Text, String>(c, &sql, &[])).await.expect("line")[0].clone() }
    };
    assert_eq!(line(BEN).await, "- 600000", "no line, the phone's place");
    assert_eq!(line(CLEO).await, "U1 700000", "the username notice, the phone's place");
}
/// C5 retest: a chat whose only row is an encryption notice newer than the phone's time for it keeps
/// the phone's place, as on the phone and WhatsApp Web; without a phone time it takes the notice's.
#[tokio::test]
async fn an_encryption_notice_doesnt_move_a_chat() {
    let (_folder, ingest) = start("notice-place").await;
    ingest.learn_me(Ids::of([&jid(ME_PN)])).await.expect("me");
    let mut alone = conversation(CLEO, 0, 0, vec![encrypted("E3", 900)]);
    alone.conversation_timestamp = None;
    history(&ingest, vec![conversation(ANA, 1, 300, vec![encrypted("E1", 800)]), conversation(BEN, 0, 500, vec![]), alone]).await;
    let sql = "SELECT c.last_phone_ts_ms FROM chat AS c JOIN person_jid AS j ON j.person_id = c.person_id WHERE c.kind = 0 ORDER BY j.jid";
    let places = ingest.store().read(move |c| rows::<BigInt, i64>(c, sql, &[])).await.expect("places");
    assert_eq!(places, vec![300_000, 500_000, 900_000], "the phone's time, not the notice's; a notice alone gives its own");
}
