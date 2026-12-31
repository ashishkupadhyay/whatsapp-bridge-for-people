//! Keep and Unkeep from this PC (E2): each shows at once, waits in the outbox, its echo changes
//! nothing, a refusal puts back what was there, a keep's own receipts make no row, and an Unkeep of a
//! message whose time has passed removes it only once WhatsApp has it. Made-up data (SEC-REL-03).

use super::changes::{self, KINDS, Kind};
use super::ingest::Ingest;
use super::ingest::tests::{BEN, ME_PN, event, jid, message, one, play, start, text, time};
use super::keeps::{self, KeepState};
use super::outbox_tests::chat_and_places;
use super::store::sql::sql;
use whatsapp_rust::buffa::MessageField;
use whatsapp_rust::types::events::{Event, ServerAck};
use whatsapp_rust::waproto::whatsapp as wa;

/// WhatsApp's own time for an Unkeep, its default: 30 days.
const WINDOW_MS: i64 = 30 * 24 * 3_600_000;
const HOUR_MS: i64 = 3_600_000;

async fn number(ingest: &Ingest, sql: String) -> i64 {
    ingest.store().read(move |c| crate::engine::testing::number(c, &sql)).await.expect("read")
}

async fn run(ingest: &Ingest, sql: String) {
    ingest.write(move |b| sql!(b.c, &sql).map(drop)).await.expect("written");
}

fn now_ms() -> i64 {
    whatsapp_rust::chrono::Utc::now().timestamp_millis()
}

/// A chat with Ben: his B1 and the user's M1, both with a timer that ends in an hour. Their row IDs.
async fn chat_with_timer(ingest: &Ingest) -> (i64, i64, i64) {
    play(ingest, &[message(BEN, BEN, "B1", 10, text("hello")), message(BEN, ME_PN, "M1", 20, text("mine"))]).await;
    run(ingest, format!("UPDATE message SET ack = 1, expires_ms = {} WHERE wa_id IN ('B1', 'M1')", now_ms() + HOUR_MS)).await;
    let (chat, _) = chat_and_places(ingest, BEN).await;
    let id = |wa_id: &str| format!("SELECT msg_id FROM message WHERE wa_id = '{wa_id}'");
    (chat, number(ingest, id("B1")).await, number(ingest, id("M1")).await)
}

async fn keep(ingest: &Ingest, msg: i64, kept: bool) -> bool {
    ingest.write(move |b| keeps::keep(b, msg, kept, WINDOW_MS)).await.expect("stored")
}

async fn kept(ingest: &Ingest, msg: i64) -> (i64, i64) {
    (
        number(ingest, format!("SELECT kept FROM message WHERE msg_id = {msg}")).await,
        number(ingest, format!("SELECT kept_ts_ms FROM message WHERE msg_id = {msg}")).await,
    )
}

async fn outbox_id(ingest: &Ingest, kind: Kind) -> i64 {
    number(ingest, format!("SELECT outbox_id FROM outbox WHERE kind = {}", kind as i64)).await
}

async fn written(ingest: &Ingest, kind: Kind, sent_id: &'static str) {
    let id = outbox_id(ingest, kind).await;
    ingest.write(move |b| changes::written(b, id, Some(sent_id), false)).await.expect("written");
}

async fn ack(ingest: &Ingest, id: &str, error: Option<&str>) {
    let ack = ServerAck::builder().id(id.to_owned()).class("message".into()).from(jid(BEN)).timestamp(time(1_800_000_100));
    let ack = match error {
        Some(error) => ack.error(error.to_owned()).build(),
        None => ack.build(),
    };
    play(ingest, &[event(Event::ServerAck(ack))]).await;
}

/// The user's keep (or Unkeep) of `id` at `at_ms`, as the phone or this PC's own echo brings it.
fn keep_from_me(id: &str, from_me: bool, kept: bool, at_ms: i64) -> wa::Message {
    let keep = wa::message::KeepInChatMessage {
        key: MessageField::some(wa::MessageKey { id: Some(id.into()), from_me: Some(from_me), ..Default::default() }),
        keep_type: Some(if kept { wa::KeepType::KEEP_FOR_ALL } else { wa::KeepType::UNDO_KEEP_FOR_ALL }),
        timestamp_ms: Some(at_ms),
    };
    wa::Message { keep_in_chat_message: MessageField::some(keep), ..Default::default() }
}

#[test]
fn every_change_kind_is_in_the_sql_list_and_nothing_else() {
    let listed: Vec<i64> = KINDS.trim_matches(['(', ')']).split(", ").map(|kind| kind.parse().expect("a number")).collect();
    let known: Vec<i64> = (0..64).filter(|&kind| Kind::of(kind).is_some()).collect();
    assert_eq!(listed, known);
}

#[test]
fn who_may_keep_and_unkeep() {
    let now = 1_000_000_000;
    let theirs = KeepState { sender: 7, expires_ms: now + HOUR_MS, kept: 0, kept_ts_ms: 0 };
    assert!(keeps::may(theirs, true, now, WINDOW_MS), "anyone keeps a message with a timer");
    assert!(keeps::may(KeepState { kept: 2, ..theirs }, true, now, WINDOW_MS), "one whose keep isn't known");
    assert!(!keeps::may(KeepState { expires_ms: 0, ..theirs }, true, now, WINDOW_MS), "no timer");
    assert!(!keeps::may(KeepState { expires_ms: now, ..theirs }, true, now, WINDOW_MS), "its time is up");
    assert!(!keeps::may(KeepState { kept: 1, kept_ts_ms: now - 5, ..theirs }, true, now, WINDOW_MS), "kept already");
    assert!(!keeps::may(KeepState { kept_ts_ms: now - 5, ..theirs }, true, now, WINDOW_MS), "its sender undid a keep");
    assert!(keeps::may(KeepState { kept: 1, kept_ts_ms: now - 5, ..theirs }, false, now, WINDOW_MS), "anyone unkeeps, as the phone (31 Dec)");

    let mine = KeepState { sender: 0, ..theirs };
    assert!(keeps::may(KeepState { kept_ts_ms: now - 5, ..mine }, true, now, WINDOW_MS), "the user may keep again after their own Unkeep");
    let kept = KeepState { kept: 1, kept_ts_ms: now - WINDOW_MS, ..mine };
    assert!(keeps::may(kept, false, now, WINDOW_MS), "within WhatsApp's time");
    assert!(!keeps::may(KeepState { kept_ts_ms: now - WINDOW_MS - 1, ..kept }, false, now, WINDOW_MS), "after it");
    assert!(keeps::may(KeepState { expires_ms: now - HOUR_MS, ..kept }, false, now, WINDOW_MS), "also once its time has passed");
    assert!(!keeps::may(mine, false, now, WINDOW_MS), "not kept: nothing to undo");
}

#[tokio::test]
async fn a_keep_shows_at_once_its_ack_ends_it_and_its_echo_changes_nothing() {
    let (_folder, ingest) = start("keeps-echo").await;
    let (_, ben, _) = chat_with_timer(&ingest).await;
    assert!(keep(&ingest, ben, true).await);
    let (state, at) = kept(&ingest, ben).await;
    assert_eq!(state, 1, "shown at once");
    assert!(at > 0);
    assert_eq!(number(&ingest, format!("SELECT json_extract(payload, '$.atMs') FROM outbox WHERE kind = {}", Kind::Keep as i64)).await, at, "goes with the time shown");
    let pending = number(&ingest, format!("SELECT {} FROM message AS m WHERE msg_id = {ben}", changes::pending_sql("m"))).await;
    assert_eq!(pending, 4096, "the app's PendingChange.Keep");

    written(&ingest, Kind::Keep, "3EB0KEEP1").await;
    ack(&ingest, "3EB0KEEP1", None).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0, "done");
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = 'B1' AND json_extract(details, '$.keep_id') = '3EB0KEEP1'").await, 1);

    // The phone has it too and syncs it back with the same time: nothing changes.
    play(&ingest, &[message(BEN, ME_PN, "3EB0KEEP1", 30, keep_from_me("B1", false, true, at))]).await;
    assert_eq!(kept(&ingest, ben).await, (1, at));
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = '3EB0KEEP1' AND deleted_for_me = 0 AND kind <> 0").await, 0, "no bubble of its own");
}

#[tokio::test]
async fn a_keeps_own_receipts_make_no_row() {
    let (_folder, ingest) = start("keeps-receipts").await;
    let (chat, _, mine) = chat_with_timer(&ingest).await;
    assert!(keep(&ingest, mine, true).await);
    written(&ingest, Kind::Keep, "3EB0KEEP2").await;
    ack(&ingest, "3EB0KEEP2", None).await;
    let rows = one(&ingest, "SELECT count(*) FROM message").await;

    let ben = number(&ingest, format!("SELECT person_id FROM chat WHERE chat_id = {chat}")).await;
    let read = super::ingest::receipts::READ;
    ingest.write(move |b| super::ingest::receipts::received(b, chat, "3EB0KEEP2", ben, read, 1_000)).await.expect("stored");
    assert_eq!(one(&ingest, "SELECT count(*) FROM message").await, rows, "no hidden row waits for it (the d13 fault)");
    assert_eq!(one(&ingest, "SELECT count(*) FROM receipt").await, 0);
    assert_eq!(one(&ingest, "SELECT value FROM counter WHERE name = 'receipts_for_a_keep'").await, 1);
}

#[tokio::test]
async fn a_refused_keep_puts_back_what_was_there_and_tells_the_app() {
    let (_folder, ingest) = start("keeps-refused").await;
    let (chat, ben, _) = chat_with_timer(&ingest).await;
    let before = ingest.store().read(changes::newest_refusal).await.expect("read");
    assert!(keep(&ingest, ben, true).await);
    written(&ingest, Kind::Keep, "3EB0KEEP3").await;
    ack(&ingest, "3EB0KEEP3", Some("479")).await;
    assert_eq!(kept(&ingest, ben).await, (0, 0), "as it was");
    let refused = ingest.store().read(move |c| changes::refusals(c, before)).await.expect("read");
    assert_eq!(refused.iter().map(|r| (r.chat, r.msg, r.kind)).collect::<Vec<_>>(), [(chat, ben, "keep")]);
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0);
}

#[tokio::test]
async fn a_newer_keep_from_the_phone_wins_over_a_refusal_here() {
    let (_folder, ingest) = start("keeps-refused-newer").await;
    let (_, ben, _) = chat_with_timer(&ingest).await;
    assert!(keep(&ingest, ben, true).await);
    let (_, at) = kept(&ingest, ben).await;
    written(&ingest, Kind::Keep, "3EB0KEEP4").await;
    // Ben unkeeps on his phone after it; then WhatsApp refuses the user's keep: Ben's stays.
    play(&ingest, &[message(BEN, BEN, "B1UNKEEP", 40, keep_from_me("B1", true, false, at + 5))]).await;
    ack(&ingest, "3EB0KEEP4", Some("479")).await;
    assert_eq!(kept(&ingest, ben).await, (0, at + 5));
    assert!(!keep(&ingest, ben, true).await, "and nobody keeps it again");
}

#[tokio::test]
async fn a_keep_and_its_unkeep_before_either_went_send_nothing() {
    let (_folder, ingest) = start("keeps-taken-back").await;
    let (_, _, mine) = chat_with_timer(&ingest).await;
    assert!(keep(&ingest, mine, true).await);
    assert!(keep(&ingest, mine, false).await);
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0);
    assert_eq!(kept(&ingest, mine).await, (0, 0), "as it was");
}

#[tokio::test]
async fn an_unkeep_waits_offline_and_a_keep_before_it_went_takes_it_back() {
    let (_folder, ingest) = start("keeps-offline").await;
    let (_, _, mine) = chat_with_timer(&ingest).await;
    run(&ingest, format!("UPDATE message SET kept = 1, kept_ts_ms = {} WHERE msg_id = {mine}", now_ms() - HOUR_MS)).await;
    assert!(keep(&ingest, mine, false).await);
    let first = outbox_id(&ingest, Kind::Unkeep).await;
    // Offline tries don't count; it waits.
    for _ in 0..40 {
        ingest.write(move |b| changes::not_written(b, first, false)).await.expect("noted");
    }
    assert_eq!(number(&ingest, format!("SELECT attempts FROM outbox WHERE outbox_id = {first}")).await, 0);
    // Kept again before it went: back to what went last.
    assert!(keep(&ingest, mine, true).await);
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0, "nothing to send");
    assert_eq!(kept(&ingest, mine).await.0, 1);
}

#[tokio::test]
async fn an_unkeep_after_the_messages_end_removes_it_only_once_whatsapp_has_it() {
    let (_folder, ingest) = start("keeps-unkeep-ended").await;
    let (_, _, mine) = chat_with_timer(&ingest).await;
    let ended = now_ms() - 1_000;
    run(&ingest, format!("UPDATE message SET kept = 1, kept_ts_ms = {}, expires_ms = {ended} WHERE msg_id = {mine}", ended - HOUR_MS)).await;
    assert!(keep(&ingest, mine, false).await);
    let gone = || format!("SELECT deleted_for_me FROM message WHERE msg_id = {mine}");
    ingest.write(|b| super::ingest::ending::remove_ended(b).map(drop)).await.expect("ended");
    assert_eq!(number(&ingest, gone()).await, 0, "while the Unkeep waits it stays, so a refusal can keep it");
    let next = ingest.store().read(super::ingest::ending::next_end).await.expect("read");
    assert!(next.is_none_or(|at| at > ended), "and the pass doesn't wake for it");

    written(&ingest, Kind::Unkeep, "3EB0UNKEEP1").await;
    ack(&ingest, "3EB0UNKEEP1", None).await;
    ingest.write(|b| super::ingest::ending::remove_ended(b).map(drop)).await.expect("ended");
    assert_eq!(number(&ingest, gone()).await, 1, "WhatsApp has it: gone, as on the phone");
}

#[tokio::test]
async fn nothing_is_kept_without_a_timer_or_in_a_way_the_phone_doesnt_offer() {
    let (_folder, ingest) = start("keeps-not-offered").await;
    let (_, ben, mine) = chat_with_timer(&ingest).await;
    run(&ingest, format!("UPDATE message SET expires_ms = 0 WHERE msg_id = {ben}")).await;
    assert!(!keep(&ingest, ben, true).await, "no timer");
    run(&ingest, format!("UPDATE message SET kept = 1, kept_ts_ms = {} WHERE msg_id = {mine}", now_ms() - WINDOW_MS - HOUR_MS)).await;
    assert!(!keep(&ingest, mine, false).await, "past WhatsApp's time for an Unkeep");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0);
    assert_eq!(one(&ingest, "SELECT value FROM counter WHERE name = 'keeps_not_offered'").await, 2);
}

#[tokio::test]
async fn the_user_unkeeps_a_message_someone_else_sent_and_kept() {
    // 31 Dec, the tester's phone: a member kept their own message, and the tester unkept it.
    let (_folder, ingest) = start("keeps-theirs").await;
    let (_, ben, _) = chat_with_timer(&ingest).await;
    run(&ingest, format!("UPDATE message SET expires_ms = {}, kept = 1, kept_ts_ms = {} WHERE msg_id = {ben}", now_ms() + HOUR_MS, now_ms() - HOUR_MS)).await;
    assert!(keep(&ingest, ben, false).await, "anyone in the chat undoes a keep");
    assert_eq!(kept(&ingest, ben).await.0, 0, "shown unkept at once");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 17").await, 1, "and on its way");
}
