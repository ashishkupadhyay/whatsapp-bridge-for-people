//! The read receipts go out while connected, and wait when they can't. Made-up data (SEC-REL-03).

use super::reading::{NotSent, Sender, keep_sending};
use super::status::{Phase, Status};
use crate::engine::ingest::tests::{BEN, GROUP, play, start};
use crate::engine::outbox_tests::{a_group_and_ben, chat_and_places, mark, place};
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::timeout;
use whatsapp_rust::{Jid, async_trait};

/// Remembers what it was asked to send; the first try fails.
#[derive(Default)]
struct Phone {
    sent: Mutex<Vec<(String, Option<String>, Vec<String>)>>,
    tries: Mutex<usize>,
    played: Mutex<Vec<(String, Option<String>, Vec<String>)>>,
}

#[async_trait]
impl Sender for Phone {
    async fn mark_read(&self, chat: &Jid, sender: Option<&Jid>, ids: &[&str]) -> Result<(), NotSent> {
        let first = {
            let mut tries = self.tries.lock().expect("tries");
            *tries += 1;
            *tries == 1
        };
        if first {
            return Err(NotSent);
        }
        let ids = ids.iter().map(|&id| id.to_owned()).collect();
        self.sent.lock().expect("sent").push((chat.to_string(), sender.map(Jid::to_string), ids));
        Ok(())
    }

    async fn mark_played(&self, chat: &Jid, sender: Option<&Jid>, ids: &[&str]) -> Result<(), NotSent> {
        let ids = ids.iter().map(|&id| id.to_owned()).collect();
        self.played.lock().expect("played").push((chat.to_string(), sender.map(Jid::to_string), ids));
        Ok(())
    }
}

impl Phone {
    async fn wait_for(&self, count: usize) {
        while self.sent.lock().expect("sent").len() < count {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

#[tokio::test]
async fn receipts_go_while_connected_and_wait_after_a_failure() {
    let (_folder, ingest) = start("reading").await;
    play(&ingest, &a_group_and_ben()).await;
    let (ben, places) = chat_and_places(&ingest, BEN).await;
    assert!(mark(&ingest, ben, place(&places, "B2")).await);

    let phone = Phone::default();
    let (status, connected) = watch::channel(Status::START);
    let (stop, stopping) = watch::channel(false);
    let steps = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(*phone.tries.lock().expect("tries"), 0, "not connected yet");
        status.send_replace(Status { phase: Phase::Connected, catching_up: 0 });
        while *phone.tries.lock().expect("tries") == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Ben's failed and waits half a minute. The group's goes soon after it was read.
        let (group, places) = chat_and_places(&ingest, GROUP).await;
        assert!(mark(&ingest, group, place(&places, "G5")).await);
        timeout(Duration::from_secs(10), phone.wait_for(2)).await.expect("the group's went");
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_sending(&ingest, &phone, connected, stopping), steps) })
        .await
        .expect("ends");

    let sent = phone.sent.into_inner().expect("sent");
    let to = |who: &str, ids: &[&str]| (GROUP.to_owned(), Some(who.to_owned()), ids.iter().map(|&id| id.to_owned()).collect());
    assert_eq!(sent, [to(crate::engine::ingest::tests::ANA, &["G1", "G3"]), to(BEN, &["G2", "G5"])]);
    let waiting = ingest.store().read(|c| crate::engine::testing::number(c, "SELECT count(*) FROM outbox WHERE attempts = 1"));
    assert_eq!(waiting.await.expect("read"), 1, "Ben's, for the next try");
}

/// C3b (plan C3 decision 4): a voice note played on the PC tells the sender once, through the outbox.
#[tokio::test]
async fn a_voice_note_played_here_tells_its_sender_once() {
    use crate::engine::ingest::tests::{ANA, message, voice};
    let (_folder, ingest) = start("played").await;
    play(&ingest, &[message(GROUP, ANA, "V1", 10, voice()), message(BEN, BEN, "V2", 11, voice())]).await;
    let id = |wa_id: &'static str| {
        let ingest = &ingest;
        async move {
            let found = ingest.store().read(move |c| crate::engine::store::sql::row!(c, diesel::sql_types::BigInt, "SELECT msg_id FROM message WHERE wa_id = ?", wa_id));
            found.await.expect("read").expect("one")
        }
    };
    for wa_id in ["V1", "V2"] {
        let note = id(wa_id).await;
        assert!(ingest.write(move |b| crate::engine::outbox::mark_played(b, note)).await.expect("written"));
    }

    let phone = Phone { tries: Mutex::new(1), ..Phone::default() };
    let (_status, connected) = watch::channel(Status { phase: Phase::Connected, catching_up: 0 });
    let (stop, stopping) = watch::channel(false);
    let steps = async {
        while phone.played.lock().expect("played").len() < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(10), async { tokio::join!(keep_sending(&ingest, &phone, connected, stopping), steps) })
        .await
        .expect("ends");
    let played = phone.played.into_inner().expect("played");
    let ids = |id: &str| vec![id.to_owned()];
    assert_eq!(played, [(GROUP.to_owned(), Some(ANA.to_owned()), ids("V1")), (BEN.to_owned(), None, ids("V2"))]);
    let left = ingest.store().read(|c| crate::engine::testing::number(c, "SELECT count(*) FROM outbox"));
    assert_eq!(left.await.expect("read"), 0, "sent, so gone");
}
