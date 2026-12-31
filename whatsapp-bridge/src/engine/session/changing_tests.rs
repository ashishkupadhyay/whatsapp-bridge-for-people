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
            Outgoing::Keep { kept, at_ms } => (format!("keep {kept} at {at_ms}"), false),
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

/// The app quits while a reaction waits for its ack: on the next start it goes again.
#[tokio::test]
async fn a_reaction_left_waiting_for_its_ack_at_a_quit_goes_again_after_the_next_start() {
    let (_folder, ingest) = start("changing-quit").await;
    play(&ingest, &[message(BEN, BEN, "B1", 10, text("hi"))]).await;
    let b1 = one(&ingest, "SELECT msg_id FROM message WHERE wa_id = 'B1'").await;
    ingest.write(move |b| changes::react(b, b1, "\u{1F44D}")).await.expect("stored");
    let library = Library::default();
    let (_status, connected) = watch::channel(up());
    let (stop, stopping) = watch::channel(false);
    let before_the_quit = async {
        timeout(Duration::from_secs(10), library.wait_for(1)).await.expect("written");
        sleep(Duration::from_millis(200)).await;
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_changing(&ingest, &library, connected, stopping), before_the_quit) })
        .await
        .expect("ends");
    let (_status, connected) = watch::channel(up());
    let (stop, stopping) = watch::channel(false);
    let after_the_start = async {
        timeout(Duration::from_secs(10), library.wait_for(2)).await.expect("written again after the start");
        ack(&ingest, "3EB0SENT2").await;
        sleep(Duration::from_millis(300)).await;
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_changing(&ingest, &library, connected, stopping), after_the_start) })
        .await
        .expect("ends");
    let to_b1 = |what: &str| (what.to_owned(), "B1".to_owned());
    assert_eq!(library.writes(), [to_b1("react \u{1F44D}"), to_b1("react \u{1F44D}")]);
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0, "done with its ack");
}

/// Several waiting changes go oldest first; one to a message waits for the ack of the one before it
/// to the same message, and changes to other messages don't wait for it.
#[tokio::test]
async fn waiting_changes_go_oldest_first_one_at_a_time_per_message() {
    let (_folder, ingest) = start("changing-order").await;
    play(&ingest, &[message(BEN, BEN, "B1", 10, text("hi")), message(BEN, BEN, "B2", 11, text("there"))]).await;
    let b1 = one(&ingest, "SELECT msg_id FROM message WHERE wa_id = 'B1'").await;
    let b2 = one(&ingest, "SELECT msg_id FROM message WHERE wa_id = 'B2'").await;
    ingest.write(move |b| changes::react(b, b1, "\u{1F44D}")).await.expect("stored");
    ingest.write(move |b| changes::star(b, b1, true)).await.expect("stored");
    ingest.write(move |b| changes::react(b, b2, "\u{1F44D}")).await.expect("stored");
    let library = Library::default();
    let (_status, connected) = watch::channel(up());
    let (stop, stopping) = watch::channel(false);
    let to = |what: &str, wa_id: &str| (what.to_owned(), wa_id.to_owned());
    let steps = async {
        timeout(Duration::from_secs(10), library.wait_for(2)).await.expect("both reactions written");
        sleep(Duration::from_millis(200)).await;
        assert_eq!(library.writes(), [to("react \u{1F44D}", "B1"), to("react \u{1F44D}", "B2")], "the star waits for B1's reaction");
        ack(&ingest, "3EB0SENT1").await;
        timeout(Duration::from_secs(10), library.wait_for(3)).await.expect("the star is written");
        ack(&ingest, "3EB0SENT2").await;
        sleep(Duration::from_millis(300)).await;
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_changing(&ingest, &library, connected, stopping), steps) })
        .await
        .expect("ends");
    assert_eq!(library.writes(), [to("react \u{1F44D}", "B1"), to("react \u{1F44D}", "B2"), to("star true", "B1")]);
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0, "nothing left");
}
/// A keep made offline (E2) goes once connected with the time the user made it, not the time it goes,
/// and its ack ends it.
#[tokio::test]
async fn a_keep_made_offline_goes_with_the_users_own_time() {
    let (_folder, ingest) = start("changing-keep").await;
    play(&ingest, &[message(BEN, BEN, "B1", 10, text("hi"))]).await;
    let b1 = one(&ingest, "SELECT msg_id FROM message WHERE wa_id = 'B1'").await;
    ingest
        .write(move |b| {
            let ends = b.now_ms + 3_600_000;
            crate::engine::store::sql::sql!(b.c, "UPDATE message SET expires_ms = ? WHERE msg_id = ?", ends, b1)?;
            crate::engine::keeps::keep(b, b1, true, 30 * 86_400_000)
        })
        .await
        .expect("stored");
    let at = one(&ingest, "SELECT kept_ts_ms FROM message WHERE wa_id = 'B1'").await;
    let library = Library::default();
    let (status, connected) = watch::channel(Status::START);
    let (stop, stopping) = watch::channel(false);
    let steps = async {
        sleep(Duration::from_millis(300)).await;
        assert!(library.writes().is_empty(), "offline: nothing goes");
        status.send_replace(up());
        timeout(Duration::from_secs(10), library.wait_for(1)).await.expect("written once connected");
        ack(&ingest, "3EB0SENT1").await;
        sleep(Duration::from_millis(300)).await;
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_changing(&ingest, &library, connected, stopping), steps) })
        .await
        .expect("ends");
    assert_eq!(library.writes(), [(format!("keep true at {at}"), "B1".to_owned())]);
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0, "done with its ack");
    assert_eq!(one(&ingest, "SELECT kept FROM message WHERE wa_id = 'B1'").await, 1);
}