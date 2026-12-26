//! Typing indicators (plan-09 D2, part 2). Made-up people only.

use super::status::{Phase, Status};
use super::typing::{SHOWN_FOR, Typing, typists};
use crate::engine::ingest::Ingest;
use crate::engine::ingest::tests::{ANA, BEN, GROUP, ME_PN, jid, message, play, start, text};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

async fn shown(ingest: &Ingest, typing: &Typing, now: Instant) -> Vec<(i64, i64, bool)> {
    let (heard, _) = typing.at(now);
    let found = ingest.store().read(move |c| typists(c, &heard)).await.expect("read");
    found.into_iter().map(|typist| (typist.chat, typist.person.id, typist.audio)).collect()
}

async fn chat(ingest: &Ingest, sql: &str) -> i64 {
    let sql = sql.to_owned();
    ingest.store().read(move |c| crate::engine::testing::number(c, &sql)).await.expect("read")
}

/// Ben's chat, the group, Ben's person and Ana's.
async fn known(ingest: &Ingest) -> (i64, i64, i64, i64) {
    play(ingest, &[message(BEN, BEN, "B1", 10, text("hi")), message(GROUP, ANA, "G1", 11, text("all")), message(GROUP, BEN, "G2", 12, text("too"))]).await;
    let ben = chat(ingest, &format!("SELECT person_id FROM person_jid WHERE jid = '{BEN}'")).await;
    let ana = chat(ingest, &format!("SELECT person_id FROM person_jid WHERE jid = '{ANA}'")).await;
    let ben_chat = chat(ingest, &format!("SELECT chat_id FROM chat WHERE person_id = {ben}")).await;
    let group = chat(ingest, &format!("SELECT chat_id FROM chat WHERE jid = '{GROUP}'")).await;
    (ben_chat, group, ben, ana)
}

#[tokio::test]
async fn typing_shows_by_chat_and_person_until_paused() {
    let (_folder, ingest) = start("typing-shown").await;
    let (ben_chat, group, ben, ana) = known(&ingest).await;
    let typing = Typing::default();
    let mut changes = typing.changes();
    let now = Instant::now();
    typing.heard(&jid(BEN), &jid(BEN), Some(false), now);
    typing.heard(&jid(GROUP), &jid(ANA), Some(true), now);
    assert!(changes.has_changed().expect("open"), "the app hears of it");
    changes.borrow_and_update();
    let mut both = shown(&ingest, &typing, now).await;
    both.sort_unstable();
    let mut expected = vec![(ben_chat, ben, false), (group, ana, true)];
    expected.sort_unstable();
    assert_eq!(both, expected, "Ben types to the user; Ana records a voice note in the group");
    typing.heard(&jid(BEN), &jid(BEN), Some(false), now + Duration::from_secs(3));
    assert!(!changes.has_changed().expect("open"), "typing on is no change");
    typing.heard(&jid(BEN), &jid(BEN), None, now + Duration::from_secs(4));
    assert_eq!(shown(&ingest, &typing, now).await, vec![(group, ana, true)], "Ben paused");
}

#[tokio::test]
async fn typing_ends_on_its_own_and_with_the_connection() {
    let (_folder, ingest) = start("typing-ends").await;
    let (_, group, _, ana) = known(&ingest).await;
    let typing = Typing::default();
    let now = Instant::now();
    typing.heard(&jid(GROUP), &jid(ANA), Some(false), now);
    assert_eq!(shown(&ingest, &typing, now + SHOWN_FOR - Duration::from_secs(1)).await, vec![(group, ana, false)]);
    let mut changes = typing.changes();
    changes.borrow_and_update();
    assert!(shown(&ingest, &typing, now + SHOWN_FOR).await.is_empty(), "nothing heard for a while: it ended");
    assert!(changes.has_changed().expect("open"), "and the app hears of that");
    typing.heard(&jid(GROUP), &jid(ANA), Some(false), now);
    typing.message_came(&jid(GROUP), &jid(BEN));
    assert_eq!(shown(&ingest, &typing, now).await.len(), 1, "someone else's message");
    typing.message_came(&jid(GROUP), &jid(ANA));
    assert!(shown(&ingest, &typing, now).await.is_empty(), "her message came: she isn't typing it any more");
    typing.heard(&jid(GROUP), &jid(ANA), Some(false), now);
    typing.clear();
    assert!(shown(&ingest, &typing, now).await.is_empty(), "the connection went");
}

#[tokio::test(start_paused = true)]
async fn keep_fresh_ends_typing_on_time_and_when_offline() {
    let (_folder, ingest) = start("typing-fresh").await;
    known(&ingest).await;
    let typing = Arc::new(Typing::default());
    let (status, connected) = watch::channel(Status { phase: Phase::Connected, ..Status::START });
    let (stop, stopping) = watch::channel(false);
    let fresh = typing.clone();
    let running = tokio::spawn(async move { fresh.keep_fresh(connected, stopping).await });
    typing.heard(&jid(GROUP), &jid(ANA), Some(false), Instant::now());
    tokio::time::sleep(SHOWN_FOR + Duration::from_secs(1)).await;
    let mut changes = typing.changes();
    assert!(typing.at(Instant::now()).0.is_empty(), "ended without a look from the app");
    typing.heard(&jid(GROUP), &jid(ANA), Some(false), Instant::now());
    changes.borrow_and_update();
    status.send_modify(|status| status.phase = Phase::Connecting);
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(changes.has_changed().expect("open") && typing.at(Instant::now()).0.is_empty(), "the connection went");
    let _ = stop.send(true);
    running.await.expect("ended");
}

#[tokio::test]
async fn the_user_unknown_people_and_other_places_never_show() {
    let (_folder, ingest) = start("typing-never").await;
    known(&ingest).await;
    let typing = Typing::default();
    let now = Instant::now();
    typing.heard(&jid(GROUP), &jid(ME_PN), Some(false), now);
    typing.heard(&jid("493333@s.whatsapp.net"), &jid("493333@s.whatsapp.net"), Some(false), now);
    typing.heard(&jid("status@broadcast"), &jid(BEN), Some(false), now);
    assert!(shown(&ingest, &typing, now).await.is_empty(), "the user, someone without a chat, a status");
}
