//! The user's changes go while connected, wait offline, and go again after a reconnect until their
//! ack comes. A fake library; made-up data (SEC-REL-03).

use super::changing::{Changer, NotWritten, Outgoing, Target, keep_changing};
use super::status::{Phase, Status};
use crate::engine::changes;
use crate::engine::ingest::Ingest;
use crate::engine::ingest::tests::{BEN, event, jid, message, one, play, start, text, time};
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use whatsapp_rust::types::events::{Event, ServerAck};
use whatsapp_rust::async_trait;

/// Remembers each write: what, and to which message; each message change gets its own ID.
#[derive(Default)]
struct Library {
    written: Mutex<Vec<(String, String)>>,
}

#[async_trait]
impl Changer for Library {
    async fn write_change(&self, target: &Target<'_>, change: &Outgoing<'_>) -> Result<Option<String>, NotWritten> {
        let (what, by_settings) = match change {
            Outgoing::React(emoji) => (format!("react {emoji}"), false),
            Outgoing::Star(starred) => (format!("star {starred}"), true),
            Outgoing::DeleteForMe { .. } => ("delete for me".into(), true),
            _ => ("other".into(), false),
        };
        let mut written = self.written.lock().expect("written");
        written.push((what, target.wa_id.to_owned()));
        Ok((!by_settings).then(|| format!("3EB0SENT{}", written.len())))
    }
}

impl Library {
    fn writes(&self) -> Vec<(String, String)> {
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

async fn ack(ingest: &Ingest, id: &str) {
    let ack = ServerAck::builder().id(id.to_owned()).class("message".into()).from(jid(BEN)).timestamp(time(1_800_000_100));
    play(ingest, &[event(Event::ServerAck(ack.build()))]).await;
}

#[tokio::test]
async fn a_reaction_waits_offline_goes_once_connected_and_again_after_a_reconnect_until_its_ack() {
    let (_folder, ingest) = start("changing-react").await;
    play(&ingest, &[message(BEN, BEN, "B1", 10, text("hi"))]).await;
    let b1 = one(&ingest, "SELECT msg_id FROM message WHERE wa_id = 'B1'").await;
    ingest.write(move |b| changes::react(b, b1, "👍")).await.expect("stored");

    let library = Library::default();
    let (status, connected) = watch::channel(Status::START);
    let (stop, stopping) = watch::channel(false);
    let steps = async {
        sleep(Duration::from_millis(300)).await;
        assert!(library.writes().is_empty(), "offline: nothing goes");
        status.send_replace(up());
        timeout(Duration::from_secs(10), library.wait_for(1)).await.expect("written once connected");
        status.send_replace(Status::START);
        sleep(Duration::from_millis(200)).await;
        status.send_replace(up());
        timeout(Duration::from_secs(10), library.wait_for(2)).await.expect("written again");
        ack(&ingest, "3EB0SENT2").await;
        sleep(Duration::from_millis(300)).await;
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_changing(&ingest, &library, connected, stopping), steps) })
        .await
        .expect("ends");
    let to_b1 = |what: &str| (what.to_owned(), "B1".to_owned());
    assert_eq!(library.writes(), [to_b1("react 👍"), to_b1("react 👍")]);
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0, "done with its ack");
}

#[tokio::test]
async fn a_star_is_done_when_the_settings_call_returns() {
    let (_folder, ingest) = start("changing-star").await;
    play(&ingest, &[message(BEN, BEN, "B1", 10, text("hi"))]).await;
    let b1 = one(&ingest, "SELECT msg_id FROM message WHERE wa_id = 'B1'").await;
    ingest.write(move |b| changes::star(b, b1, true)).await.expect("stored");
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
    assert_eq!(library.writes(), [("star true".to_owned(), "B1".to_owned())]);
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0);
    assert_eq!(one(&ingest, "SELECT starred FROM message WHERE wa_id = 'B1'").await, 1);
}
