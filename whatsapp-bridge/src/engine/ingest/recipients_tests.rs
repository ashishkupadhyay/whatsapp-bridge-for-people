//! Message info (plan-09 D3, F-MSG-08): who the user's own group message went to, its ticks, and
//! what the info pane lists. The people are made up (SEC-REL-03).

use super::receipts;
use super::tests::{ANA, BEN, GROUP, ME_PN, group_change, joins, message, one, play, receipt, start, text};
use crate::engine::query::info::{Info, info};
use whatsapp_rust::types::presence::ReceiptType;
use whatsapp_rust::wacore::stanza::groups::{GroupNotificationAction, GroupParticipantInfo};

const CY: &str = "493333@s.whatsapp.net";

fn leaves(id: &str, who: &str, at: i64) -> super::tests::Step {
    let person = GroupParticipantInfo {
        jid: super::tests::jid(who),
        phone_number: None,
        display_name: None,
        r#type: None,
        lid: None,
        username: None,
        join_time: None,
        group_history_sent_state: None,
    };
    group_change(id, GroupNotificationAction::Remove { participants: vec![person], reason: None }, at)
}

async fn info_of(ingest: &super::Ingest, wa_id: &'static str) -> Option<Info> {
    let id = one(ingest, if wa_id == "M1" { "SELECT msg_id FROM message WHERE wa_id = 'M1'" } else { "SELECT msg_id FROM message WHERE wa_id = 'A1'" }).await;
    ingest.store.read(move |c| info(c, id)).await.expect("info")
}

/// Times as (delivered, read, played) in seconds, in the pane's order.
fn times(info: &Info) -> Vec<(Option<i64>, Option<i64>, Option<i64>)> {
    let s = |ms: Option<i64>| ms.map(|ms| ms / 1000);
    info.people.iter().map(|got| (s(got.delivered_ms), s(got.read_ms), s(got.played_ms))).collect()
}

#[tokio::test]
async fn a_member_who_joins_later_doesnt_hold_the_ticks_back() {
    let (_folder, ingest) = start("recipients-join").await;
    let ack = "SELECT ack FROM message WHERE wa_id = 'M1'";
    play(&ingest, &[joins("N1", &[ME_PN, ANA, BEN], 5), message(GROUP, ME_PN, "M1", 10, text("all of you"))]).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM recipient").await, 2, "Ana and Ben, not the user");
    play(&ingest, &[message(GROUP, ME_PN, "M1", 10, text("all of you"))]).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM recipient").await, 2, "a repeat keeps them");
    play(&ingest, &[joins("N2", &[CY], 11)]).await;
    // Out of order: Ana's read before her delivered.
    play(&ingest, &[receipt(GROUP, ANA, &["M1"], ReceiptType::Read, 14), receipt(GROUP, ANA, &["M1"], ReceiptType::Delivered, 12)]).await;
    assert_eq!(one(&ingest, ack).await, receipts::SENT, "Ben hasn't got it");
    play(&ingest, &[receipt(GROUP, BEN, &["M1"], ReceiptType::Read, 13)]).await;
    assert_eq!(one(&ingest, ack).await, receipts::READ, "Cy came after it");

    let info = info_of(&ingest, "M1").await.expect("the user's");
    assert!(info.group);
    assert_eq!(info.sent_ms, 10_000);
    assert_eq!(times(&info), [(Some(12), Some(14), None), (Some(13), Some(13), None)], "Ana and Ben; a read one was delivered too");
}

#[tokio::test]
async fn a_member_who_left_doesnt_hold_the_ticks_back() {
    let (_folder, ingest) = start("recipients-leave").await;
    play(&ingest, &[joins("N1", &[ME_PN, ANA, BEN], 5), message(GROUP, ME_PN, "M1", 10, text("all of you"))]).await;
    play(&ingest, &[leaves("N2", BEN, 11), receipt(GROUP, ANA, &["M1"], ReceiptType::Read, 12)]).await;
    assert_eq!(one(&ingest, "SELECT ack FROM message WHERE wa_id = 'M1'").await, receipts::READ);
    let info = info_of(&ingest, "M1").await.expect("the user's");
    assert_eq!(times(&info), [(Some(12), Some(12), None), (None, None, None)], "Ben still shows, without times");
}

#[tokio::test]
async fn a_message_stored_before_counts_the_members_now() {
    let (_folder, ingest) = start("recipients-before").await;
    play(&ingest, &[message(GROUP, ME_PN, "M1", 10, text("all of you")), joins("N1", &[ME_PN, ANA, BEN], 11)]).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM recipient").await, 0, "the members weren't known");
    play(&ingest, &[receipt(GROUP, ANA, &["M1"], ReceiptType::Delivered, 12)]).await;
    let info = info_of(&ingest, "M1").await.expect("the user's");
    assert_eq!(times(&info), [(Some(12), None, None), (None, None, None)], "the members now");
}

#[tokio::test]
async fn a_chat_of_two_shows_the_other_and_another_s_message_has_none() {
    let (_folder, ingest) = start("recipients-two").await;
    play(&ingest, &[message(ANA, ME_PN, "M1", 10, text("hi")), message(ANA, ANA, "A1", 11, text("hello"))]).await;
    play(&ingest, &[receipt(ANA, ANA, &["M1"], ReceiptType::Played, 15)]).await;
    let info = info_of(&ingest, "M1").await.expect("the user's");
    assert!(!info.group);
    assert_eq!(times(&info), [(Some(15), Some(15), Some(15))]);
    assert!(info_of(&ingest, "A1").await.is_none(), "not the user's");
}