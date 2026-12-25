//! C5 test: every message that comes is counted once as it comes and once under one reason, so the
//! day's two sums agree and nothing can be dropped unseen (`REASONS`). Made-up people (SEC-REL-03).

use super::tests::{ANA, GROUP, ME_PN, edit, event, message, play, reaction, start, text, voice};
use super::*;
use crate::engine::store::sql::rows;
use diesel::sql_types::BigInt;
use whatsapp_rust::waproto::whatsapp as wa;

async fn sums(ingest: &Ingest) -> (i64, i64) {
    let sum = |names: &[&str]| {
        let list = names.iter().map(|name| format!("'{name}'")).collect::<Vec<_>>().join(", ");
        format!("SELECT coalesce(sum(value), 0) FROM counter WHERE name IN ({list})")
    };
    let (received, reasons) = (sum(RECEIVED), sum(REASONS));
    ingest
        .store()
        .read(move |c| {
            let one = |c: &mut diesel::sqlite::SqliteConnection, sql: &str| rows::<BigInt, i64>(c, sql, &[]).map(|r| r[0]);
            Ok((one(c, &received)?, one(c, &reasons)?))
        })
        .await
        .expect("counters")
}

fn undecryptable(chat: &str, sender: &str, id: &str, at: i64, mode: DecryptFailMode) -> tests::Step {
    let info = tests::inbound(chat, sender, id, at, text("")).info;
    let made = UndecryptableMessage::builder().info(info).is_unavailable(false).unavailable_type(UnavailableType::Unknown);
    event(Event::UndecryptableMessage(made.decrypt_fail_mode(mode).build()))
}

#[tokio::test]
async fn every_message_that_comes_has_one_reason() {
    let (_folder, ingest) = start("counts").await;
    let keys_only = wa::Message { message_context_info: whatsapp_rust::buffa::MessageField::some(Default::default()), ..Default::default() };
    let steps = vec![
        message(ANA, ANA, "C1", 100, text("hello")),
        message(ANA, ANA, "C2", 101, voice()),
        // An edit of the message that is its own (as Meta AI's replies come), and of another.
        message(ANA, ANA, "C3", 102, edit("C3", "itself")),
        message(ANA, ANA, "C4", 103, edit("C1", "hello again")),
        message(ANA, ME_PN, "C5", 104, reaction("C1", false, None, "👍", 104)),
        message(GROUP, ANA, "C6", 105, text("in a group")),
        message("status@broadcast", ANA, "C7", 106, text("a status")),
        message(ANA, ANA, "C8", 107, keys_only),
        message(ANA, ANA, "", 108, text("no ID")),
        undecryptable(ANA, ANA, "C9", 109, DecryptFailMode::Show),
        undecryptable(ANA, ANA, "C10", 110, DecryptFailMode::Hide),
    ];
    play(&ingest, &steps).await;
    // The same again: a repeat is a message that came, with its reason, and changes nothing else.
    play(&ingest, &steps).await;
    let (received, reasons) = sums(&ingest).await;
    assert_eq!(received, 2 * steps.len() as i64, "each one counted as it came");
    assert_eq!(reasons, received, "and once under one reason");
}
