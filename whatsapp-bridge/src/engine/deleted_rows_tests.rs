//! A "deleted" row (a message deleted for everyone) deleted for me, from either side (d13 retest):
//! the phone names the row by its delete's ID, and so does People. Own and others' messages, in a
//! chat of two and in a group; the chat list's line follows. Made-up data (SEC-REL-03).

use super::changes::{self, Kind};
use super::ingest::Ingest;
use super::ingest::tests::{BEN, GROUP, ME_PN, delete, delete_for_me, hd_copy, message, photo, play, reaction, receipt, start, text};
use whatsapp_rust::types::presence::ReceiptType;

async fn number(ingest: &Ingest, sql: String) -> i64 {
    ingest.store().read(move |c| crate::engine::testing::number(c, &sql)).await.expect("read")
}

async fn id_of(ingest: &Ingest, wa_id: &str) -> i64 {
    number(ingest, format!("SELECT msg_id FROM message WHERE wa_id = '{wa_id}' AND kind <> 0")).await
}

/// Ben's B1, then T1 (the user's when `mine`, else Ben's), which its writer deletes for everyone
/// with the delete R1 (its key is the writer's own message). Returns the chat's ID.
async fn deleted_row(ingest: &Ingest, chat: &'static str, mine: bool) -> i64 {
    let writer = if mine { ME_PN } else { BEN };
    play(
        ingest,
        &[
            message(chat, BEN, "B1", 10, text("hello")),
            message(chat, writer, "T1", 20, text("made up")),
            message(chat, writer, "R1", 30, delete("T1", true, None)),
        ],
    )
    .await;
    let t1 = id_of(ingest, "T1").await;
    assert_eq!(number(ingest, format!("SELECT revoked FROM message WHERE msg_id = {t1}")).await, 1, "shown as deleted");
    number(ingest, format!("SELECT chat_id FROM message WHERE msg_id = {t1}")).await
}

const CASES: [(&str, bool); 4] = [(BEN, true), (BEN, false), (GROUP, true), (GROUP, false)];

#[tokio::test]
async fn the_phones_delete_for_me_of_a_deleted_row_hides_it_here() {
    for (chat, mine) in CASES {
        let (_folder, ingest) = start(&format!("deleted-row-phone-{}-{mine}", chat.len())).await;
        let chat_id = deleted_row(&ingest, chat, mine).await;
        let t1 = id_of(&ingest, "T1").await;
        assert_eq!(number(&ingest, format!("SELECT last_msg_id FROM chat WHERE chat_id = {chat_id}")).await, t1);
        // The phone names the row by its delete: R1, from whoever deleted it.
        play(&ingest, &[delete_for_me(chat, if mine { ME_PN } else { BEN }, "R1", 40)]).await;
        let what = format!("{chat}, mine: {mine}");
        assert_eq!(number(&ingest, format!("SELECT deleted_for_me FROM message WHERE msg_id = {t1}")).await, 1, "{what}: gone here too");
        let b1 = id_of(&ingest, "B1").await;
        assert_eq!(number(&ingest, format!("SELECT last_msg_id FROM chat WHERE chat_id = {chat_id}")).await, b1, "{what}: the chat list's line follows");
    }
}

#[tokio::test]
async fn peoples_delete_for_me_of_a_deleted_row_goes_under_its_deletes_id() {
    for (chat, mine) in CASES {
        let (_folder, ingest) = start(&format!("deleted-row-people-{}-{mine}", chat.len())).await;
        let chat_id = deleted_row(&ingest, chat, mine).await;
        let t1 = id_of(&ingest, "T1").await;
        let what = format!("{chat}, mine: {mine}");
        assert!(ingest.write(move |b| changes::delete_for_me(b, t1, 0)).await.expect("stored"), "{what}: no \"Couldn't delete\"");
        assert_eq!(number(&ingest, format!("SELECT deleted_for_me FROM message WHERE msg_id = {t1}")).await, 1);
        let b1 = id_of(&ingest, "B1").await;
        assert_eq!(number(&ingest, format!("SELECT last_msg_id FROM chat WHERE chat_id = {chat_id}")).await, b1, "{what}: the chat list's line follows");

        let now = super::ingest::now_ms();
        let due = ingest.store().read(move |c| changes::due(c, now)).await.expect("read");
        assert_eq!(due.len(), 1);
        assert_eq!((due[0].kind, due[0].wa_id.as_str(), due[0].from_me), (Kind::DeleteForMe, "R1", mine), "{what}: the phone's name for the row");
        assert_eq!(due[0].author.is_some(), !mine, "{what}: who deleted it, when it wasn't the user");
    }
}

/// The user's delete for everyone from People keeps the ID it went as; the phone's delete for me of
/// that row then finds it.
#[tokio::test]
async fn a_delete_for_everyone_from_people_keeps_the_id_it_went_as() {
    let (_folder, ingest) = start("deleted-row-own").await;
    play(&ingest, &[message(BEN, BEN, "B1", 10, text("hello")), message(BEN, ME_PN, "M1", 20, text("mine"))]).await;
    let m1 = id_of(&ingest, "M1").await;
    ingest
        .write(|b| crate::engine::store::sql::sql!(b.c, "UPDATE message SET ack = 1, ts_ms = CAST(unixepoch('subsec') * 1000 AS INTEGER) WHERE wa_id = 'M1'").map(drop))
        .await
        .expect("WhatsApp has it");
    assert!(ingest.write(move |b| changes::delete_for_everyone(b, m1)).await.expect("stored"));
    let outbox = number(&ingest, format!("SELECT outbox_id FROM outbox WHERE kind = {}", Kind::Revoke as i64)).await;
    ingest.write(move |b| changes::written(b, outbox, Some("3EB0REV1"), false)).await.expect("written");
    ingest.write(|b| changes::server_ack(b, "3EB0REV1", None, Some(1_800_000_100_000))).await.expect("acked");
    assert_eq!(number(&ingest, format!("SELECT revoked FROM message WHERE msg_id = {m1}")).await, 1);

    play(&ingest, &[delete_for_me(BEN, ME_PN, "3EB0REV1", 40)]).await;
    assert_eq!(number(&ingest, format!("SELECT deleted_for_me FROM message WHERE msg_id = {m1}")).await, 1, "the phone's delete for me finds it");
}

/// Receipts for a delete's own ID and for an HD copy's ID make no empty hidden row (d13): the delete
/// shows no ticks, and the HD copy's receipts count for its photo. Rows made before E1 stay (BUILD-QA-06).
#[tokio::test]
async fn receipts_for_a_deletes_id_or_an_hd_copys_id_make_no_hidden_row() {
    let (_folder, ingest) = start("deleted-row-receipts").await;
    play(
        &ingest,
        &[
            message(BEN, ME_PN, "T1", 10, text("made up")),
            message(BEN, ME_PN, "R1", 20, delete("T1", true, None)),
            message(BEN, ME_PN, "P1", 30, photo("/made-up.jpg", "")),
            message(BEN, ME_PN, "P1H", 31, hd_copy("P1", "/made-up-hd.jpg")),
            receipt(BEN, BEN, &["R1", "P1H"], ReceiptType::Read, 40),
        ],
    )
    .await;
    assert_eq!(number(&ingest, "SELECT count(*) FROM message WHERE kind = 0".into()).await, 0, "no row waits for R1 or P1H");
    let p1 = id_of(&ingest, "P1").await;
    assert_eq!(number(&ingest, format!("SELECT ack FROM message WHERE msg_id = {p1}")).await, 3, "the HD copy's read counts for the photo");
}

/// A delete, edit or reaction under an HD copy's ID is its photo's (30 Dec test: the phone's delete of
/// the copy of an HD photo showed as a deleted message of its own, at the delete's time under "Today").
/// The user's photo and Ben's, each deleted for everyone under both IDs.
#[tokio::test]
async fn a_change_under_an_hd_copys_id_is_its_photos() {
    for writer in [ME_PN, BEN] {
        let (_folder, ingest) = start(&format!("deleted-row-hd-{}", writer.len())).await;
        play(
            &ingest,
            &[
                message(BEN, writer, "P1", 30, photo("/made-up.jpg", "")),
                message(BEN, writer, "P1H", 31, hd_copy("P1", "/made-up-hd.jpg")),
                message(BEN, BEN, "B1", 40, reaction("P1H", writer == BEN, None, "👍", 40)),
                message(BEN, writer, "R1", 50, delete("P1", true, None)),
                message(BEN, writer, "R2", 51, delete("P1H", true, None)),
            ],
        )
        .await;
        let what = format!("writer {writer}");
        assert_eq!(number(&ingest, "SELECT count(*) FROM message WHERE wa_id = 'P1H'".into()).await, 0, "{what}: no row of the copy's own");
        let p1 = id_of(&ingest, "P1").await;
        assert_eq!(number(&ingest, format!("SELECT revoked FROM message WHERE msg_id = {p1}")).await, 1, "{what}");
        assert_eq!(number(&ingest, format!("SELECT ts_ms FROM message WHERE msg_id = {p1}")).await, 30_000, "{what}: it keeps its time and day");
        assert_eq!(number(&ingest, "SELECT count(*) FROM message WHERE revoked = 1".into()).await, 1, "{what}: one deleted row");
    }
}