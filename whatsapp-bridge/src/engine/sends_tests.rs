//! Sending text, in the store (plan D1). The people and messages are made up (SEC-REL-03).

use super::batch;
use super::ingest::Ingest;
use super::ingest::tests::{BEN, GROUP, ME_PN, event, group_change, jid, joins, message, one, play, start, text, time};
use whatsapp_rust::wacore::stanza::groups::{GroupNotificationAction, GroupParticipantInfo};
use super::outbox_tests::chat_and_places;
use super::sends::{self, Refused};
use super::store::StoreError;
use super::store::sql::sql;
use std::sync::Arc;
use whatsapp_rust::types::events::{Event, ServerAck};

const NOW: i64 = 1_800_000_000_000;

async fn at<T: Send + 'static>(ingest: &Ingest, now_ms: i64, work: impl FnOnce(&mut batch::Batch) -> Result<T, StoreError> + Send + 'static) -> T {
    batch::write(ingest.store(), now_ms, work).await.expect("stored").0
}

/// A chat with Ben, who wrote twice, and a group: their chat IDs.
async fn two_chats(ingest: &Ingest) -> (i64, i64) {
    play(ingest, &[message(BEN, BEN, "B1", 10, text("hi")), message(BEN, BEN, "B2", 11, text("there?")), message(GROUP, BEN, "G1", 12, text("all"))]).await;
    (chat_and_places(ingest, BEN).await.0, chat_and_places(ingest, GROUP).await.0)
}

async fn send(ingest: &Ingest, chat: i64, wa_id: &'static str, now_ms: i64) -> Result<i64, Refused> {
    at(ingest, now_ms, move |b| sends::send_text(b, chat, wa_id, "made up", None)).await
}

async fn due(ingest: &Ingest, now_ms: i64) -> Vec<sends::Due> {
    ingest.store().read(move |c| sends::due(c, now_ms)).await.expect("read")
}

async fn number(ingest: &Ingest, sql: String) -> i64 {
    ingest.store().read(move |c| crate::engine::testing::number(c, &sql)).await.expect("read")
}

fn ack(id: &str, to: &str, error: Option<&str>) -> crate::engine::ingest::tests::Step {
    let ack = ServerAck::builder().id(id.to_owned()).class("message".into()).from(jid(to)).timestamp(time(1_800_000_100));
    event(Event::ServerAck(ack.maybe_error(error.map(str::to_owned)).build()))
}

#[tokio::test]
async fn a_text_is_stored_with_its_outbox_row_and_reads_the_chat() {
    let (_folder, ingest) = start("send-stored").await;
    let (ben, _) = two_chats(&ingest).await;
    let id = send(&ingest, ben, "3EB0SEND1", NOW).await.expect("stored");

    let row = format!("SELECT ack * 100 + ts_source * 10 + (send_error IS NULL) FROM message WHERE msg_id = {id} AND wa_id = '3EB0SEND1' AND sender_key = 0");
    assert_eq!(number(&ingest, row).await, 11, "pending, with this PC's time");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 3 AND wa_id = '3EB0SEND1'").await, 1);
    assert_eq!(number(&ingest, format!("SELECT unread FROM chat WHERE chat_id = {ben}")).await, 0, "the user replied: read");
    assert_eq!(number(&ingest, format!("SELECT last_msg_id FROM chat WHERE chat_id = {ben}")).await, id, "the chat's line");
    let due = due(&ingest, NOW).await;
    assert_eq!(due.len(), 1);
    assert_eq!((due[0].wa_id.as_str(), due[0].to.as_str(), due[0].group, due[0].text.as_str()), ("3EB0SEND1", BEN, false, "made up"));
}

#[tokio::test]
async fn an_ack_takes_it_out_of_the_outbox_with_whatsapps_time() {
    let (_folder, ingest) = start("send-acked").await;
    let (ben, _) = two_chats(&ingest).await;
    send(&ingest, ben, "3EB0SEND2", NOW).await.expect("stored");
    play(&ingest, &[ack("3EB0SEND2", BEN, None)]).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 3").await, 0);
    assert_eq!(one(&ingest, "SELECT ack * 10 + ts_source FROM message WHERE wa_id = '3EB0SEND2'").await, 10, "sent, WhatsApp's time");
    assert_eq!(one(&ingest, "SELECT ts_ms FROM message WHERE wa_id = '3EB0SEND2'").await, 1_800_000_100_000);
}

#[tokio::test]
async fn a_refusal_shows_not_sent_and_try_again_keeps_the_id() {
    let (_folder, ingest) = start("send-refused").await;
    let (ben, _) = two_chats(&ingest).await;
    let id = send(&ingest, ben, "3EB0SEND3", NOW).await.expect("stored");
    play(&ingest, &[ack("3EB0SEND3", BEN, Some("479"))]).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 3").await, 0);
    assert_eq!(one(&ingest, "SELECT send_error FROM message WHERE wa_id = '3EB0SEND3'").await, 479, "not sent");

    assert!(at(&ingest, NOW + 1000, move |b| sends::try_again(b, id)).await);
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 3 AND wa_id = '3EB0SEND3'").await, 1, "the same ID");
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = '3EB0SEND3' AND send_error IS NULL").await, 1, "the clock again");
    // Sent now, as on the phone (d9 test): its time and place are the retry's.
    assert_eq!(one(&ingest, "SELECT ts_ms FROM message WHERE wa_id = '3EB0SEND3'").await, NOW + 1000);
    assert_eq!(one(&ingest, "SELECT local_ts_ms FROM message WHERE wa_id = '3EB0SEND3'").await, NOW + 1000);
    assert!(!at(&ingest, NOW + 2000, move |b| sends::try_again(b, id)).await, "only a message that wasn't sent");
}

#[tokio::test]
async fn time_and_tries_without_a_connection_never_make_it_not_sent() {
    let (_folder, ingest) = start("send-offline").await;
    let (ben, _) = two_chats(&ingest).await;
    send(&ingest, ben, "3EB0SEND4", NOW).await.expect("stored");
    let outbox = one(&ingest, "SELECT outbox_id FROM outbox WHERE kind = 3").await;
    // Written, then the connection goes, again and again, over days, and tries fail offline.
    for day in 0..30 {
        let now = NOW + day * 86_400_000;
        at(&ingest, now, move |b| sends::written(b, outbox, false)).await;
        at(&ingest, now + 1000, sends::connection_lost).await;
        at(&ingest, now + 2000, move |b| sends::not_written(b, outbox, false)).await;
    }
    assert_eq!(one(&ingest, "SELECT attempts FROM outbox WHERE kind = 3").await, 0, "nothing counted");
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = '3EB0SEND4' AND send_error IS NULL AND ack = 0").await, 1, "the clock");
    assert_eq!(due(&ingest, NOW + 31 * 86_400_000).await.len(), 1, "it goes on the next connection");
}

#[tokio::test]
async fn fifteen_failed_tries_on_an_up_connection_make_it_not_sent() {
    let (_folder, ingest) = start("send-given-up").await;
    let (ben, _) = two_chats(&ingest).await;
    send(&ingest, ben, "3EB0SEND5", NOW).await.expect("stored");
    let outbox = one(&ingest, "SELECT outbox_id FROM outbox WHERE kind = 3").await;
    for n in 0..sends::MOST_TRIES - 1 {
        at(&ingest, NOW + n * 1000, move |b| sends::not_written(b, outbox, true)).await;
    }
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = '3EB0SEND5' AND send_error IS NULL").await, 1, "14 tries: still the clock");
    at(&ingest, NOW + 99_000, move |b| sends::not_written(b, outbox, true)).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 3").await, 0);
    assert_eq!(one(&ingest, "SELECT send_error FROM message WHERE wa_id = '3EB0SEND5'").await, sends::GAVE_UP, "not sent");
}

#[tokio::test]
async fn written_tries_without_an_ack_count_only_when_their_wait_ran_connected() {
    let (_folder, ingest) = start("send-unanswered").await;
    let (ben, _) = two_chats(&ingest).await;
    send(&ingest, ben, "3EB0SEND6", NOW).await.expect("stored");
    let outbox = one(&ingest, "SELECT outbox_id FROM outbox WHERE kind = 3").await;
    at(&ingest, NOW, move |b| sends::written(b, outbox, false)).await;
    assert!(due(&ingest, NOW + 1000).await.is_empty(), "it waits for its ack");
    let again = due(&ingest, NOW + 60_000).await;
    assert!(again[0].unanswered, "no ack within the wait");
    at(&ingest, NOW + 60_000, move |b| sends::written(b, outbox, true)).await;
    assert_eq!(one(&ingest, "SELECT attempts FROM outbox WHERE kind = 3").await, 1);
}

#[tokio::test]
async fn order_holds_within_a_chat_and_chats_go_apart() {
    let (_folder, ingest) = start("send-order").await;
    let (ben, group) = two_chats(&ingest).await;
    send(&ingest, ben, "3EB0BEN1", NOW).await.expect("stored");
    send(&ingest, ben, "3EB0BEN2", NOW + 1).await.expect("stored");
    send(&ingest, group, "3EB0GRP1", NOW + 2).await.expect("stored");
    let first: Vec<String> = due(&ingest, NOW + 10).await.into_iter().map(|text| text.wa_id).collect();
    assert_eq!(first, ["3EB0BEN1", "3EB0GRP1"], "one per chat, the oldest");
    let ben1 = one(&ingest, "SELECT outbox_id FROM outbox WHERE wa_id = '3EB0BEN1'").await;
    at(&ingest, NOW + 20, move |b| sends::written(b, ben1, false)).await;
    let next: Vec<String> = due(&ingest, NOW + 30).await.into_iter().map(|text| text.wa_id).collect();
    assert_eq!(next, ["3EB0GRP1"], "Ben's second waits for his first's ack");
    play(&ingest, &[ack("3EB0BEN1", BEN, None)]).await;
    let then: Vec<String> = due(&ingest, NOW + 40).await.into_iter().map(|text| text.wa_id).collect();
    assert_eq!(then, ["3EB0BEN2", "3EB0GRP1"]);
}

#[tokio::test]
async fn the_outbox_survives_closing_the_app() {
    let (folder, ingest) = start("send-restart").await;
    let (ben, _) = two_chats(&ingest).await;
    send(&ingest, ben, "3EB0SEND7", NOW).await.expect("stored");
    ingest.store().close().await;
    drop(ingest);
    let again = Ingest::new(Arc::new(folder.open()));
    let due = due(&again, NOW + 1000).await;
    assert_eq!(due.iter().map(|text| text.wa_id.as_str()).collect::<Vec<_>>(), ["3EB0SEND7"], "the same message, the same ID");
    again.store().close().await;
}

#[tokio::test]
async fn groups_where_the_user_cant_write_refuse_a_send() {
    let (_folder, ingest) = start("send-refusing-groups").await;
    let (_, group) = two_chats(&ingest).await;
    at(&ingest, NOW, move |b| sql!(b.c, "UPDATE chat SET announce = 1 WHERE chat_id = ?", group)).await;
    assert_eq!(send(&ingest, group, "3EB0GRP2", NOW).await, Err(Refused::CantWrite), "only admins can send");
    at(&ingest, NOW, move |b| sql!(b.c, "INSERT INTO member (chat_id, person_id, role) VALUES (?, 0, 1)", group)).await;
    assert!(send(&ingest, group, "3EB0GRP3", NOW).await.is_ok(), "the user is an admin");
    at(&ingest, NOW, move |b| sql!(b.c, "UPDATE chat SET not_member = 1 WHERE chat_id = ?", group)).await;
    assert_eq!(send(&ingest, group, "3EB0GRP4", NOW).await, Err(Refused::CantWrite), "the user left");
    assert_eq!(send(&ingest, 999, "3EB0NONE", NOW).await, Err(Refused::NoChat));
    let writing = format!("SELECT {} FROM chat AS c WHERE c.chat_id = {group}", sends::writing_sql("c"));
    assert_eq!(number(&ingest, writing).await, sends::Writing::NotMember as i64);
}

#[tokio::test]
async fn a_disappearing_chats_message_carries_and_keeps_its_timer() {
    let (_folder, ingest) = start("send-timer").await;
    let (ben, _) = two_chats(&ingest).await;
    at(&ingest, NOW, move |b| sql!(b.c, "UPDATE chat SET ephemeral_expiry_s = 86400 WHERE chat_id = ?", ben)).await;
    send(&ingest, ben, "3EB0SEND8", NOW).await.expect("stored");
    assert_eq!(one(&ingest, "SELECT expires_ms FROM message WHERE wa_id = '3EB0SEND8'").await, NOW + 86_400_000);
    assert_eq!(due(&ingest, NOW).await[0].expiry_s, 86_400);
}

#[tokio::test]
async fn drafts_are_kept_per_chat_and_go_when_sent() {
    let (_folder, ingest) = start("send-drafts").await;
    let (ben, group) = two_chats(&ingest).await;
    at(&ingest, NOW, move |b| sends::save_draft(b, ben, "for Ben", None, false)).await;
    at(&ingest, NOW, move |b| sends::save_draft(b, group, "for all", None, false)).await;
    let draft = |chat: i64| ingest.store().read(move |c| sends::draft(c, chat));
    assert_eq!(draft(ben).await.expect("read").map(|d| d.text).as_deref(), Some("for Ben"));
    assert_eq!(draft(group).await.expect("read").map(|d| d.text).as_deref(), Some("for all"));
    send(&ingest, ben, "3EB0SEND9", NOW).await.expect("stored");
    assert_eq!(draft(ben).await.expect("read"), None, "sent");
    at(&ingest, NOW, move |b| sends::save_draft(b, group, "  ", None, false)).await;
    assert_eq!(draft(group).await.expect("read"), None, "emptied");
}

#[tokio::test]
async fn only_a_message_that_wasnt_sent_can_be_deleted_and_it_never_goes() {
    let (_folder, ingest) = start("send-delete").await;
    let (ben, _) = two_chats(&ingest).await;
    let id = send(&ingest, ben, "3EB0SENDA", NOW).await.expect("stored");
    assert!(!at(&ingest, NOW, move |b| sends::delete_unsent(b, id)).await, "pending: it may be on WhatsApp already");
    play(&ingest, &[ack("3EB0SENDA", BEN, Some("479"))]).await;
    assert!(at(&ingest, NOW, move |b| sends::delete_unsent(b, id)).await);
    assert_eq!(one(&ingest, "SELECT deleted_for_me FROM message WHERE wa_id = '3EB0SENDA'").await, 1);
    assert!(due(&ingest, NOW).await.is_empty());
}

fn person(who: &str) -> GroupParticipantInfo {
    GroupParticipantInfo {
        jid: jid(who),
        phone_number: None,
        display_name: None,
        r#type: None,
        lid: None,
        username: None,
        join_time: None,
        group_history_sent_state: None,
    }
}

async fn writing(ingest: &Ingest, chat: i64) -> i64 {
    number(ingest, format!("SELECT {} FROM chat AS c WHERE c.chat_id = {chat}", sends::writing_sql("c"))).await
}

#[tokio::test]
async fn the_groups_own_changes_say_whether_the_user_can_write() {
    let (_folder, ingest) = start("send-group-changes").await;
    let (_, group) = two_chats(&ingest).await;
    play(&ingest, &[joins("N1", &[ME_PN], 20)]).await;
    assert_eq!(writing(&ingest, group).await, sends::Writing::Yes as i64);
    play(&ingest, &[group_change("N2", GroupNotificationAction::Announce, 21)]).await;
    assert_eq!(writing(&ingest, group).await, sends::Writing::AdminsOnly as i64, "only admins send now");
    play(&ingest, &[group_change("N3", GroupNotificationAction::Promote { participants: vec![person(ME_PN)] }, 22)]).await;
    assert_eq!(writing(&ingest, group).await, sends::Writing::Yes as i64, "the user is an admin");
    play(&ingest, &[group_change("N4", GroupNotificationAction::Remove { participants: vec![person(ME_PN)], reason: None }, 23)]).await;
    assert_eq!(writing(&ingest, group).await, sends::Writing::NotMember as i64, "removed");
    play(&ingest, &[joins("N5", &[ME_PN], 24), group_change("N6", GroupNotificationAction::NotAnnounce, 25)]).await;
    assert_eq!(writing(&ingest, group).await, sends::Writing::Yes as i64, "added again, and everyone can send");
}

#[tokio::test]
async fn a_clock_set_back_never_holds_a_message_for_hours() {
    let (_folder, ingest) = start("send-clock-back").await;
    let (ben, _) = two_chats(&ingest).await;
    send(&ingest, ben, "3EB0CLOCK", NOW).await.expect("stored");
    let outbox = one(&ingest, "SELECT outbox_id FROM outbox WHERE kind = 3").await;
    at(&ingest, NOW, move |b| sends::written(b, outbox, false)).await;
    // The PC's clock goes back two hours: its wait for the ack would end in two hours.
    let back = NOW - 2 * 3_600_000;
    let due = due(&ingest, back).await;
    assert_eq!(due.len(), 1, "it goes again now");
    assert!(due[0].unanswered);
}

#[tokio::test]
async fn after_one_that_wasnt_sent_the_next_go_and_try_again_puts_it_last() {
    let (_folder, ingest) = start("send-middle").await;
    let (ben, _) = two_chats(&ingest).await;
    let first = send(&ingest, ben, "3EB0MID1", NOW).await.expect("stored");
    send(&ingest, ben, "3EB0MID2", NOW + 1).await.expect("stored");
    send(&ingest, ben, "3EB0MID3", NOW + 2).await.expect("stored");
    let ids = |due: Vec<sends::Due>| due.into_iter().map(|due| due.wa_id).collect::<Vec<_>>();
    assert_eq!(ids(due(&ingest, NOW + 10).await), ["3EB0MID1"], "one at a time");

    play(&ingest, &[ack("3EB0MID1", BEN, Some("479"))]).await;
    assert_eq!(ids(due(&ingest, NOW + 20).await), ["3EB0MID2"], "the next one goes");
    assert!(at(&ingest, NOW + 30, move |b| sends::try_again(b, first)).await);
    play(&ingest, &[ack("3EB0MID2", BEN, None)]).await;
    assert_eq!(ids(due(&ingest, NOW + 40).await), ["3EB0MID3"]);
    play(&ingest, &[ack("3EB0MID3", BEN, None)]).await;
    assert_eq!(ids(due(&ingest, NOW + 50).await), ["3EB0MID1"], "tried again: last");
}

#[tokio::test]
async fn an_ack_after_not_sent_makes_it_sent_and_one_after_delete_shows_nothing() {
    let (_folder, ingest) = start("send-late-ack").await;
    let (ben, _) = two_chats(&ingest).await;
    send(&ingest, ben, "3EB0LATE1", NOW).await.expect("stored");
    let gone = send(&ingest, ben, "3EB0LATE2", NOW + 1).await.expect("stored");
    for wa_id in ["3EB0LATE1", "3EB0LATE2"] {
        let outbox = number(&ingest, format!("SELECT outbox_id FROM outbox WHERE wa_id = '{wa_id}'")).await;
        // The first write, then 15 that came after a wait without an ack.
        for n in 0..=sends::MOST_TRIES {
            at(&ingest, NOW + n * 1000, move |b| sends::written(b, outbox, n > 0)).await;
        }
    }
    let not_sent = "SELECT count(*) FROM message WHERE wa_id LIKE '3EB0LATE%' AND send_error IS NOT NULL";
    assert_eq!(one(&ingest, not_sent).await, 2, "15 unanswered tries: not sent");
    assert!(at(&ingest, NOW + 99_000, move |b| sends::delete_unsent(b, gone)).await);

    // They had reached WhatsApp after all.
    play(&ingest, &[ack("3EB0LATE1", BEN, None), ack("3EB0LATE2", BEN, None)]).await;
    assert_eq!(one(&ingest, "SELECT ack * 10 + (send_error IS NULL) FROM message WHERE wa_id = '3EB0LATE1'").await, 11, "sent");
    assert_eq!(one(&ingest, "SELECT deleted_for_me * 10 + (text IS NULL) FROM message WHERE wa_id = '3EB0LATE2'").await, 11, "still deleted here");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 3").await, 0, "nothing goes again");
}
async fn shown(ingest: &Ingest, wa_id: &str) -> i64 {
    number(ingest, format!("SELECT {} FROM message AS m WHERE m.wa_id = '{wa_id}'", super::query::shown_ack("m"))).await
}

#[test]
fn line_breaks_become_the_phones_and_other_control_characters_go() {
    assert_eq!(sends::clean_text("Multi\r\nLine\rTest"), "Multi\nLine\nTest", "Windows' text box gives \\r");
    assert_eq!(sends::clean_text("a\u{2028}b\u{2029}c\u{85}d\n\ne"), "a\nb\nc\nd\n\ne");
    assert_eq!(sends::clean_text("x\u{0}y\u{1b}z\u{7f}\u{9f}\tw"), "xyz\tw", "pasted controls go; a tab stays");
    assert_eq!(sends::clean_text("\u{1F469}\u{200D}\u{1F4BB} \u{FE0F}"), "\u{1F469}\u{200D}\u{1F4BB} \u{FE0F}", "joiners and selectors aren't controls");
    assert_eq!(sends::clean_text("\r\n\r\n"), "\n\n", "two breaks stay two");
}

#[tokio::test]
async fn the_stored_text_the_sent_text_and_the_draft_are_the_same_bytes() {
    let (_folder, ingest) = start("send-line-breaks").await;
    let (ben, _) = two_chats(&ingest).await;
    let typed = "Made\r\nup\rtext\u{1}";
    at(&ingest, NOW, move |b| sends::save_draft(b, ben, typed, None, false)).await;
    let draft = ingest.store().read(move |c| sends::draft(c, ben)).await.expect("read");
    assert_eq!(draft.as_ref().map(|d| d.text.as_bytes()), Some(&b"Made\nup\ntext"[..]));
    at(&ingest, NOW, move |b| sends::send_text(b, ben, "3EB0LINES", typed, None)).await.expect("stored");
    let exact = "SELECT text = 'Made' || char(10) || 'up' || char(10) || 'text' FROM message WHERE wa_id = '3EB0LINES'";
    assert_eq!(one(&ingest, exact).await, 1, "stored with \\n only");
    assert_eq!(due(&ingest, NOW).await[0].text.as_bytes(), b"Made\nup\ntext", "what goes is what is stored");
}

#[tokio::test]
async fn in_the_chat_with_oneself_a_message_the_server_has_shows_read() {
    let (_folder, ingest) = start("send-to-oneself").await;
    let (ben, _) = two_chats(&ingest).await;
    play(&ingest, &[message(ME_PN, ME_PN, "S1", 20, text("note"))]).await;
    let me = chat_and_places(&ingest, ME_PN).await.0;
    assert_eq!(number(&ingest, format!("SELECT person_id FROM chat WHERE chat_id = {me}")).await, 0);
    at(&ingest, NOW, move |b| sends::send_text(b, me, "3EB0SELF1", "made up", None)).await.expect("stored");
    at(&ingest, NOW, move |b| sends::send_text(b, ben, "3EB0BEN9", "made up", None)).await.expect("stored");
    assert_eq!(shown(&ingest, "3EB0SELF1").await, 0, "the clock while it goes");
    play(&ingest, &[ack("3EB0SELF1", ME_PN, None), ack("3EB0BEN9", BEN, None)]).await;
    assert_eq!(shown(&ingest, "3EB0SELF1").await, super::ingest::receipts::READ, "two blue ticks, as on the phone");
    assert_eq!(shown(&ingest, "3EB0BEN9").await, super::ingest::receipts::SENT, "elsewhere one tick until a receipt");
    // One sent before this build: stored as sent, shown read.
    at(&ingest, NOW, |b| sql!(b.c, "UPDATE message SET ack = 1 WHERE wa_id = 'S1'")).await;
    assert_eq!(shown(&ingest, "S1").await, super::ingest::receipts::READ);
    let line = format!("SELECT {} FROM chat AS c JOIN message AS m ON m.msg_id = c.last_msg_id WHERE c.chat_id = {me}", super::query::shown_ack("m"));
    assert_eq!(number(&ingest, line).await, super::ingest::receipts::READ, "the list's line too");
}

#[tokio::test]
async fn with_nothing_to_do_the_outbox_asks_for_no_write_and_no_early_wake() {
    let (_folder, ingest) = start("send-idle").await;
    let (ben, _) = two_chats(&ingest).await;
    assert!(!ingest.store().read(sends::any_unsendable).await.expect("read"), "nothing to drop");
    assert_eq!(ingest.store().read(move |c| sends::next_due(c, NOW)).await.expect("read"), None);
    send(&ingest, ben, "3EB0IDLE1", NOW).await.expect("stored");
    send(&ingest, ben, "3EB0IDLE2", NOW + 1).await.expect("stored");
    let first = one(&ingest, "SELECT outbox_id FROM outbox WHERE wa_id = '3EB0IDLE1'").await;
    at(&ingest, NOW + 10, move |b| sends::written(b, first, false)).await;
    // The second waits behind the first's ack: the next wake is when that wait ends, not now.
    assert!(due(&ingest, NOW + 20).await.is_empty());
    let next = ingest.store().read(move |c| sends::next_due(c, NOW + 20)).await.expect("read");
    assert_eq!(next, Some(NOW + 10 + 30_000));
    assert!(!ingest.store().read(sends::any_unsendable).await.expect("read"));
}
#[tokio::test]
async fn a_batch_that_changes_nothing_makes_no_new_revision() {
    let (_folder, ingest) = start("batch-nothing").await;
    let (ben, _) = two_chats(&ingest).await;
    let committed = ingest.committed();
    let before = *committed.borrow();
    assert!(before > 0);
    ingest.write(|b| sends::drop_unsendable(b).map(drop)).await.expect("written");
    ingest.write(sends::connection_lost).await.expect("written");
    ingest.write(|b| sends::save_draft(b, 999, "made up", None, false)).await.expect("written");
    assert_eq!(*committed.borrow(), before, "nothing changed: no revision, nothing woken");
    let next = one(&ingest, "SELECT value FROM meta WHERE key = 'next_rev'").await;
    ingest.write(move |b| sends::save_draft(b, ben, "made up", None, false)).await.expect("written");
    assert_eq!(*committed.borrow(), next, "a change is the next revision");
}

/// D3: a message sent from this PC to a group keeps who it went to, as one from the phone does.
#[tokio::test]
async fn a_group_message_from_this_pc_keeps_its_recipients() {
    let (_folder, ingest) = start("send-recipients").await;
    let (ben, group) = two_chats(&ingest).await;
    play(&ingest, &[joins("N1", &[ME_PN, BEN], 20)]).await;
    send(&ingest, group, "3EB0GROUP", NOW).await.expect("stored");
    send(&ingest, ben, "3EB0TWO", NOW + 1).await.expect("stored");
    assert_eq!(one(&ingest, "SELECT count(*) FROM recipient").await, 1, "Ben in the group; a chat of two has none");
}
#[tokio::test]
async fn what_is_still_sending_is_counted_for_quitting() {
    let (_folder, ingest) = start("send-counted").await;
    let (ben, group) = two_chats(&ingest).await;
    let sending = || async { ingest.store().read(crate::engine::query::sending::sending).await.expect("read") };
    assert_eq!(sending().await, (0, 0, 0));

    send(&ingest, ben, "3EB0SEND7", NOW).await.expect("stored");
    let second = send(&ingest, group, "3EB0SEND8", NOW).await.expect("stored");
    at(&ingest, NOW, move |b| crate::engine::changes::react(b, second, "\u{1F44D}")).await;
    assert_eq!(sending().await, (2, 1, 0), "two messages and a reaction");

    play(&ingest, &[ack("3EB0SEND7", BEN, None)]).await;
    assert_eq!(sending().await.0, 1, "WhatsApp has one");
}

/// The user presses Send at `NOW` by WhatsApp's clock; the message waits 21 s for a connection (the
/// D2 test), then its ack comes `late` ms after WhatsApp got it. The bubble shows this PC's time until
/// the ack, then when Send was pressed by WhatsApp's clock, whatever this PC's says (d13).
#[tokio::test]
async fn the_time_send_was_pressed_is_whatsapps_once_the_ack_is_in() {
    const TEN_MINUTES: i64 = 10 * 60 * 1000;
    for off in [0, 4_000, TEN_MINUTES, -TEN_MINUTES] {
        for late in [300, 20_000, 100_000] {
            let (_folder, ingest) = start(&format!("send-pressed-{off}-{late}")).await;
            let (ben, _) = two_chats(&ingest).await;
            let id = send(&ingest, ben, "3EB0SEND9", NOW + off).await.expect("stored");
            let outbox = one(&ingest, "SELECT outbox_id FROM outbox WHERE kind = 3").await;
            at(&ingest, NOW + 21_000 + off, move |b| sends::written(b, outbox, false)).await;
            let shown = format!("SELECT {} FROM message AS m WHERE m.msg_id = {id}", super::query::messages::shown_time("m"));
            assert_eq!(number(&ingest, shown.clone()).await, NOW + off, "{off} ms off: this PC's clock until WhatsApp's time is known");
            let ack = ServerAck::builder().id("3EB0SEND9".into()).class("message".into()).from(jid(BEN)).timestamp(time(NOW / 1000 + 21));
            let ack = event(Event::ServerAck(ack.build()));
            at(&ingest, NOW + 21_000 + off + late, move |b| ack.apply(b)).await;
            let pressed = if off.abs() > 10_000 { NOW } else { NOW + off };
            assert_eq!(number(&ingest, shown).await, pressed, "{off} ms off, the ack {late} ms late: when Send was pressed, by WhatsApp's clock");
            assert_eq!(one(&ingest, "SELECT ts_ms FROM message WHERE wa_id = '3EB0SEND9'").await, NOW + 21_000, "the order stays WhatsApp's");
        }
    }
}