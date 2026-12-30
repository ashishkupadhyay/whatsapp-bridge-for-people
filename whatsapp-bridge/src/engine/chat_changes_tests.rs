//! A mute from this PC (E1): it shows at once, waits in the outbox, its echo changes nothing, a newer
//! change from the phone wins over it, an Undo puts back exactly what was there, and giving up puts
//! it back and tells the app. Made-up data (SEC-REL-03).

use super::changes;
use super::chat_changes::{self, ALWAYS, CHAT_CHANGE};
use super::ingest::Ingest;
use super::ingest::tests::{BEN, ME_PN, Step, event, jid, message, one, play, start, text};
use super::outbox_tests::chat_and_places;
use super::sends::MOST_TRIES;
use super::store::sql::sql;
use whatsapp_rust::chrono::{TimeZone, Utc};
use whatsapp_rust::types::events::{Event, MuteUpdate};
use whatsapp_rust::waproto::whatsapp as wa;

const HOUR_MS: i64 = 3_600_000;

async fn number(ingest: &Ingest, sql: String) -> i64 {
    ingest.store().read(move |c| crate::engine::testing::number(c, &sql)).await.expect("read")
}

/// A chat with Ben and its row ID.
async fn chat_with_ben(ingest: &Ingest) -> i64 {
    play(ingest, &[message(BEN, BEN, "B1", 10, text("hello")), message(BEN, ME_PN, "M1", 20, text("mine"))]).await;
    chat_and_places(ingest, BEN).await.0
}

async fn muted_until(ingest: &Ingest, chat: i64) -> i64 {
    number(ingest, format!("SELECT muted_until_ms FROM chat WHERE chat_id = {chat}")).await
}

fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

async fn set_mute(ingest: &Ingest, chat: i64, until: i64) -> bool {
    ingest.write(move |b| chat_changes::mute(b, chat, until)).await.expect("stored")
}

async fn waiting(ingest: &Ingest) -> Vec<chat_changes::Due> {
    ingest.store().read(|c| chat_changes::due(c, i64::MAX / 4)).await.expect("read")
}

/// The phone's mute change made at `at_ms`, to the millisecond, as the library hands it over.
fn phone_mute(chat: &str, until_ms: i64, at_ms: i64) -> Step {
    let action = wa::sync_action_value::MuteAction {
        muted: Some(until_ms != 0),
        mute_end_timestamp: Some(until_ms.max(0)),
        ..Default::default()
    };
    let at = Utc.timestamp_millis_opt(at_ms).single().expect("a time");
    let update = MuteUpdate::builder().jid(jid(chat)).timestamp(at).action(Box::new(action));
    event(Event::MuteUpdate(update.from_full_sync(false).build()))
}

#[tokio::test]
async fn a_mute_shows_at_once_waits_and_its_echo_from_the_phone_changes_nothing() {
    let (_folder, ingest) = start("chat-changes-echo").await;
    let chat = chat_with_ben(&ingest).await;
    let until = now_ms() + 8 * HOUR_MS;
    assert!(set_mute(&ingest, chat, until).await);
    assert_eq!(muted_until(&ingest, chat).await, until, "shown at once");
    let due = waiting(&ingest).await;
    assert_eq!(due.len(), 1);
    assert_eq!((due[0].chat_id, due[0].until), (chat, until));
    assert_eq!(due[0].chats, [BEN.to_owned()], "a chat of two goes under each ID it has");

    // It went; then its echo comes with its own time and the same end.
    let change = due[0].clone();
    ingest.write(move |b| chat_changes::went(b, &change)).await.expect("written");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0);
    play(&ingest, &[phone_mute(BEN, until, due[0].at)]).await;
    assert_eq!(muted_until(&ingest, chat).await, until);
    // Played again, as a resync does: still the same.
    play(&ingest, &[phone_mute(BEN, until, due[0].at)]).await;
    assert_eq!(muted_until(&ingest, chat).await, until);
}

#[tokio::test]
async fn a_newer_change_from_the_phone_wins_over_one_waiting_and_an_older_one_loses() {
    let (_folder, ingest) = start("chat-changes-newest").await;
    let chat = chat_with_ben(&ingest).await;
    assert!(set_mute(&ingest, chat, ALWAYS).await);

    // Made on the phone before the user's mute here, it comes late: it loses.
    play(&ingest, &[phone_mute(BEN, 0, 1_000_000_000_000)]).await;
    assert_eq!(muted_until(&ingest, chat).await, ALWAYS);
    assert_eq!(waiting(&ingest).await.len(), 1, "still goes");

    // Made on the phone after it: the phone's end shows, and the waiting change won't go.
    let later = now_ms() + 60_000;
    let phone_end = later + 7 * 24 * HOUR_MS;
    play(&ingest, &[phone_mute(BEN, phone_end, later)]).await;
    assert_eq!(muted_until(&ingest, chat).await, phone_end);
    assert!(waiting(&ingest).await.is_empty());
}

#[tokio::test]
async fn an_undo_puts_back_the_exact_end_and_goes_as_its_own_change() {
    let (_folder, ingest) = start("chat-changes-undo").await;
    let chat = chat_with_ben(&ingest).await;
    let earlier = now_ms() + 3 * HOUR_MS + 1_234;
    play(&ingest, &[phone_mute(BEN, earlier, 1_000_000_000_000)]).await;
    assert_eq!(muted_until(&ingest, chat).await, earlier);

    assert!(set_mute(&ingest, chat, 0).await, "unmuted");
    assert_eq!(muted_until(&ingest, chat).await, 0);
    assert!(set_mute(&ingest, chat, earlier).await, "Undo");
    assert_eq!(muted_until(&ingest, chat).await, earlier, "to the millisecond");
    let due = waiting(&ingest).await;
    assert_eq!(due.len(), 1, "one change: the newest");
    assert_eq!(due[0].until, earlier);
    assert_eq!(number(&ingest, format!("SELECT json_extract(CAST(payload AS TEXT), '$.was') FROM outbox WHERE kind = {CHAT_CHANGE}")).await, earlier);

    // Nothing changes and nothing waits: no change is stored.
    let change = due[0].clone();
    ingest.write(move |b| chat_changes::went(b, &change)).await.expect("written");
    assert!(set_mute(&ingest, chat, earlier).await);
    assert!(waiting(&ingest).await.is_empty());
}

#[tokio::test]
async fn offline_a_change_waits_uncounted_and_on_an_up_connection_it_is_tried_later() {
    let (_folder, ingest) = start("chat-changes-offline").await;
    let chat = chat_with_ben(&ingest).await;
    assert!(set_mute(&ingest, chat, ALWAYS).await);
    let id = waiting(&ingest).await[0].outbox_id;
    ingest.write(move |b| chat_changes::not_written(b, id, false)).await.expect("written");
    assert_eq!(one(&ingest, "SELECT attempts FROM outbox").await, 0, "offline doesn't count");
    let now = now_ms();
    assert_eq!(ingest.store().read(move |c| chat_changes::due(c, now)).await.expect("read").len(), 1, "due once connected");

    ingest.write(move |b| chat_changes::not_written(b, id, true)).await.expect("written");
    assert_eq!(one(&ingest, "SELECT attempts FROM outbox").await, 1);
    let now = now_ms();
    assert!(ingest.store().read(move |c| chat_changes::due(c, now)).await.expect("read").is_empty(), "waits");
    let next = ingest.store().read(move |c| chat_changes::next_due(c, now)).await.expect("read");
    assert!(next.is_some_and(|at| at > now && at <= now + 31_000));
}

#[tokio::test]
async fn giving_up_puts_back_what_the_chat_had_and_tells_the_app() {
    let (_folder, ingest) = start("chat-changes-given-up").await;
    let chat = chat_with_ben(&ingest).await;
    let before = ingest.store().read(changes::newest_refusal).await.expect("read");
    assert!(set_mute(&ingest, chat, now_ms() + HOUR_MS).await);
    let id = waiting(&ingest).await[0].outbox_id;
    for _ in 0..MOST_TRIES {
        ingest.write(move |b| chat_changes::not_written(b, id, true)).await.expect("written");
    }
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0);
    assert_eq!(muted_until(&ingest, chat).await, 0, "not muted, as before");
    let refused = ingest.store().read(move |c| changes::refusals(c, before)).await.expect("read");
    assert_eq!(refused.iter().map(|r| (r.chat, r.msg, r.kind)).collect::<Vec<_>>(), [(chat, 0, "mute")]);
}

#[tokio::test]
async fn an_end_that_has_passed_is_an_unmute_and_a_mute_that_ran_out_shows_unmuted_without_a_write() {
    let (_folder, ingest) = start("chat-changes-passed").await;
    let chat = chat_with_ben(&ingest).await;
    // The phone's mute that has ended: kept as it is; the app shows it unmuted (IsMutedAt), and no
    // change goes.
    let ended = now_ms() - HOUR_MS;
    play(&ingest, &[phone_mute(BEN, ended, 1_000_000_000_000)]).await;
    assert_eq!(muted_until(&ingest, chat).await, ended);
    assert!(waiting(&ingest).await.is_empty());

    // An Undo to an end that has passed meanwhile unmutes.
    assert!(set_mute(&ingest, chat, ALWAYS).await);
    assert!(set_mute(&ingest, chat, ended).await);
    assert_eq!(muted_until(&ingest, chat).await, 0);
    assert_eq!(waiting(&ingest).await[0].until, 0);
}

#[tokio::test]
async fn no_change_for_a_chat_that_is_gone_or_never_was() {
    let (_folder, ingest) = start("chat-changes-gone").await;
    assert!(!set_mute(&ingest, 999, ALWAYS).await);
    let chat = chat_with_ben(&ingest).await;
    assert!(set_mute(&ingest, chat, ALWAYS).await);
    ingest
        .write(move |b| sql!(b.c, "UPDATE chat SET deleted_ms = 1 WHERE chat_id = ?", chat).map(drop))
        .await
        .expect("written");
    assert!(waiting(&ingest).await.is_empty(), "not due");
    assert!(ingest.store().read(chat_changes::any_dead).await.expect("read"));
    ingest.write(chat_changes::drop_dead).await.expect("written");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0);
}
