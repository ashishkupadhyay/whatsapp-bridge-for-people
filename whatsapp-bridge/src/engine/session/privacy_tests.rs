//! Ticks while the user's read receipts are off (C4 retest). The people and messages are made up
//! (SEC-REL-03).

use super::privacy::{Asker, first, keep_in_step, learned};
use super::status::{Phase, Status};
use crate::engine::ingest::Ingest;
use crate::engine::ingest::tests::{BEN, GROUP, ME_PN, message, one, play, receipt, start, text, voice};
use crate::engine::outbox_tests::{a_group_and_ben, chat_and_places};
use crate::engine::query::chats;
use crate::engine::store::sql::sql;
use crate::engine::testing::Folder;
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::timeout;
use whatsapp_rust::async_trait;
use whatsapp_rust::types::presence::ReceiptType;

/// Ben read the user's message and played their voice note; the user's message in the group was read
/// by everyone; and there is the chat with themselves, which shows read without a receipt.
async fn read_everywhere(name: &str) -> (Folder, Ingest) {
    let (folder, ingest) = start(name).await;
    let mut steps = a_group_and_ben();
    steps.extend([
        message(BEN, ME_PN, "B3", 22, text("mine")),
        message(BEN, ME_PN, "B4", 23, voice()),
        receipt(BEN, BEN, &["B3"], ReceiptType::Read, 24),
        receipt(BEN, BEN, &["B4"], ReceiptType::Played, 25),
        message(ME_PN, ME_PN, "N1", 30, text("a note")),
    ]);
    play(&ingest, &steps).await;
    // No member list here, so the group's own message is made read by hand.
    ingest.write(|b| sql!(b.c, "UPDATE message SET ack = 3 WHERE wa_id = 'G4'")).await.expect("written");
    (folder, ingest)
}

/// Each chat's own messages as `wa_id=ack`, as the app is given them, and the list row's ack.
async fn shown(ingest: &Ingest, jid: &'static str) -> String {
    let (chat, _) = chat_and_places(ingest, jid).await;
    let page = ingest
        .store()
        .read(move |c| crate::engine::query::messages::page(c, chat, crate::engine::query::messages::Part::Newest, 50))
        .await
        .expect("read");
    let row = ingest.store().read(move |c| chats::by_id(c, chat)).await.expect("read").expect("the chat");
    let mine: Vec<String> = page
        .messages
        .iter()
        .filter(|m| m.sender.id == 0)
        .map(|m| format!("{}={}", m.row.wa_id, m.row.ack))
        .collect();
    format!("{} list={}", mine.join(" "), row.preview.map_or(-1, |p| p.ack))
}

async fn everything(ingest: &Ingest) -> [String; 3] {
    [shown(ingest, BEN).await, shown(ingest, GROUP).await, shown(ingest, ME_PN).await]
}

#[tokio::test]
async fn while_read_receipts_are_off_chats_of_two_show_delivered_and_the_store_keeps_read() {
    let (_folder, ingest) = read_everywhere("privacy-ticks").await;
    let read = ["B3=3 B4=4 list=4", "G4=3 list=0", "N1=3 list=3"].map(String::from);
    assert_eq!(everything(&ingest).await, read, "not known yet: as stored");

    let before = one(&ingest, "SELECT value FROM meta WHERE key = 'next_rev'").await;
    assert_eq!(ingest.write(|b| learned(b, true)).await.expect("written"), Some(1), "only Ben's chat shows it");
    assert_eq!(
        everything(&ingest).await,
        ["B3=2 B4=2 list=2", "G4=3 list=0", "N1=3 list=3"].map(String::from),
        "groups and the chat with oneself keep read, as on the phone"
    );
    // The app reads Ben's chat and its two messages again.
    let changes = ingest.store().read(move |c| chats::changes(c, before - 1)).await.expect("read");
    assert!(changes.chats.iter().any(|chat| chat.person.as_ref().and_then(|p| p.jid.as_deref()) == Some(BEN)));
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE rev = (SELECT max(rev) FROM message)").await, 2);
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE ack > 2 AND sender_key = 0").await, 4, "the store keeps them");

    assert_eq!(ingest.write(|b| learned(b, true)).await.expect("written"), None, "no change, nothing read again");
    assert_eq!(ingest.write(|b| learned(b, false)).await.expect("written"), Some(1));
    assert_eq!(everything(&ingest).await, read, "turned on again: read as before");
}

#[tokio::test]
async fn the_last_answer_is_kept_for_the_next_start_and_the_library_only_fills_a_gap() {
    let (_folder, ingest) = read_everywhere("privacy-start").await;
    ingest.write(|b| first(b, true)).await.expect("written");
    assert_eq!(one(&ingest, "SELECT value FROM meta WHERE key = 'read_receipts_off'").await, 1);
    ingest.write(|b| learned(b, false)).await.expect("written");
    ingest.write(|b| first(b, true)).await.expect("written");
    assert_eq!(one(&ingest, "SELECT value FROM meta WHERE key = 'read_receipts_off'").await, 0, "the server's answer wins");
}

/// The server's answers in turn; the last one stays.
struct Server {
    answers: Mutex<Vec<bool>>,
    asked: Mutex<usize>,
}

#[async_trait]
impl Asker for Server {
    fn known(&self) -> bool {
        true
    }

    async fn read_receipts_off(&self) -> Option<bool> {
        *self.asked.lock().expect("asked") += 1;
        let mut answers = self.answers.lock().expect("answers");
        if answers.len() > 1 { Some(answers.remove(0)) } else { answers.first().copied() }
    }
}

/// Waits for the kept setting to become `want`, as a write can land late on a busy PC (it failed
/// once in a full run after a fixed 200 ms wait, C4 retest 2).
async fn setting_becomes(ingest: &Ingest, want: i64, why: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let store = ingest.store().clone();
        let now = store
            .read(|c| crate::engine::store::sql::row!(c, diesel::sql_types::BigInt, "SELECT value FROM meta WHERE key = 'read_receipts_off'"))
            .await
            .expect("read");
        if now == Some(want) {
            return;
        }
        assert!(std::time::Instant::now() < deadline, "{why}: {now:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn people_asks_at_each_connect() {
    let (_folder, ingest) = read_everywhere("privacy-connect").await;
    let server = Server { answers: Mutex::new(vec![false, true]), asked: Mutex::new(0) };
    let (status, connected) = watch::channel(Status::START);
    let (stop, stopping) = watch::channel(false);
    let asked = |server: &Server| *server.asked.lock().expect("asked");
    let steps = async {
        setting_becomes(&ingest, 1, "before connecting: what the library knew").await;
        assert_eq!(asked(&server), 0, "not connected yet");
        status.send_replace(Status { phase: Phase::Connected, catching_up: 0 });
        while asked(&server) < 1 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        setting_becomes(&ingest, 0, "the server said on").await;
        // Turned off on the phone while People was offline: the next connect learns it.
        status.send_replace(Status::START);
        tokio::time::sleep(Duration::from_millis(100)).await;
        status.send_replace(Status { phase: Phase::Connected, catching_up: 0 });
        while asked(&server) < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        setting_becomes(&ingest, 1, "the server said off").await;
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_in_step(&ingest, &server, connected, stopping), steps) })
        .await
        .expect("in time");
}
