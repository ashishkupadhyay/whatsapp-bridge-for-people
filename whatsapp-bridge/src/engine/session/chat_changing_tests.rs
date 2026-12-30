//! A mute from this PC goes while connected, waits offline, and goes with the time the user made it.
//! A fake library; made-up data (SEC-REL-03).

use super::chat_changing::{ChatChanger, NotWritten, keep_changing};
use super::status::{Phase, Status};
use crate::engine::chat_changes::{self, ALWAYS};
use crate::engine::ingest::Ingest;
use crate::engine::ingest::tests::{BEN, GROUP, ME_PN, message, one, play, start, text};
use crate::engine::outbox_tests::chat_and_places;
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use whatsapp_rust::{Jid, async_trait};

/// Remembers each write: the chat's ID, the end and the time it went with.
#[derive(Default)]
struct Library {
    written: Mutex<Vec<(String, i64, i64)>>,
}

#[async_trait]
impl ChatChanger for Library {
    async fn write_mute(&self, chat: &Jid, until_ms: i64, at_ms: i64) -> Result<(), NotWritten> {
        self.written.lock().expect("written").push((chat.to_string(), until_ms, at_ms));
        Ok(())
    }
}

impl Library {
    fn writes(&self) -> Vec<(String, i64, i64)> {
        self.written.lock().expect("written").clone()
    }

    async fn wait_for(&self, count: usize) {
        while self.written.lock().expect("written").len() < count {
            sleep(Duration::from_millis(20)).await;
        }
    }
}

fn up() -> Status {
    Status { phase: Phase::Connected, catching_up: 0 }
}

async fn at_of_the_waiting_change(ingest: &Ingest) -> i64 {
    one(ingest, "SELECT json_extract(CAST(payload AS TEXT), '$.at') FROM outbox WHERE kind = 14").await
}

#[tokio::test]
async fn a_mute_waits_offline_then_goes_once_with_the_time_the_user_made_it() {
    let (_folder, ingest) = start("chat-changing-offline").await;
    play(&ingest, &[message(BEN, BEN, "B1", 10, text("hi")), message(BEN, ME_PN, "M1", 20, text("mine"))]).await;
    let (chat, _) = chat_and_places(&ingest, BEN).await;
    assert!(ingest.write(move |b| chat_changes::mute(b, chat, ALWAYS)).await.expect("stored"));
    let made_at = at_of_the_waiting_change(&ingest).await;

    let library = Library::default();
    let (status, connected) = watch::channel(Status::START);
    let (stop, stopping) = watch::channel(false);
    let steps = async {
        sleep(Duration::from_millis(300)).await;
        assert!(library.writes().is_empty(), "offline: nothing goes");
        status.send_replace(up());
        timeout(Duration::from_secs(10), library.wait_for(1)).await.expect("written once connected");
        sleep(Duration::from_millis(300)).await;
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_changing(&ingest, &library, connected, stopping), steps) })
        .await
        .expect("ends");
    assert_eq!(library.writes(), [(BEN.to_owned(), ALWAYS, made_at)], "once, under its ID, at its time");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0, "done when the call returns");
    let muted = format!("SELECT muted_until_ms FROM chat WHERE chat_id = {chat}");
    assert_eq!(ingest.store().read(move |c| crate::engine::testing::number(c, &muted)).await.expect("read"), ALWAYS);
}

#[tokio::test]
async fn an_unmute_of_a_group_goes_under_the_groups_id() {
    let (_folder, ingest) = start("chat-changing-group").await;
    play(&ingest, &[message(GROUP, BEN, "G1", 10, text("hi"))]).await;
    let (chat, _) = chat_and_places(&ingest, GROUP).await;
    assert!(ingest.write(move |b| chat_changes::mute(b, chat, ALWAYS)).await.expect("stored"));
    assert!(ingest.write(move |b| chat_changes::mute(b, chat, 0)).await.expect("stored"), "unmuted before it went");
    let library = Library::default();
    let (_status, connected) = watch::channel(up());
    let (stop, stopping) = watch::channel(false);
    let steps = async {
        timeout(Duration::from_secs(10), library.wait_for(1)).await.expect("written");
        sleep(Duration::from_millis(300)).await;
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_changing(&ingest, &library, connected, stopping), steps) })
        .await
        .expect("ends");
    let writes = library.writes();
    assert_eq!(writes.len(), 1, "the unmute took the mute's place");
    assert_eq!((writes[0].0.as_str(), writes[0].1), (GROUP, 0));
}
