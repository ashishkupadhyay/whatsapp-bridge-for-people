//! A PC whose clock is wrong shows the same order and the same times as the phone (REL-TEST-03).

use super::tests::{ANA, ME_PN, event, jid, message, start, text, time};
use super::*;
use crate::engine::query::messages::{self as query, Part};
use whatsapp_rust::types::events::ServerAck;

/// The server's time when the conversation starts, and how often someone writes, in seconds.
const START: i64 = 1_800_000_000;
const EVERY: i64 = 20;
const MESSAGES: i64 = 12;

/// Runs `work` at a time of this PC's clock.
async fn at(ingest: &Ingest, now_ms: i64, work: impl FnOnce(&mut Batch) -> Result<(), StoreError> + Send + 'static) {
    batch::write(&ingest.store, now_ms, work).await.expect("stored");
}

/// The row the outbox will make: this PC's time, until WhatsApp's comes (plan-09 phase D).
fn pending(b: &mut Batch, id: &str) -> Result<(), StoreError> {
    let chat = identity::chat(b, &jid(ANA), None)?.expect("a chat");
    let (msg_id, now) = (b.new_msg_id(), b.now_ms);
    sql!(
        b.c,
        "INSERT INTO message (msg_id, chat_id, sender_key, wa_id, ts_ms, ts_source, local_ts_ms, kind, text)
         VALUES (?, ?, 0, ?, ?, 1, ?, 1, 'mine')",
        msg_id,
        chat,
        id,
        now,
        now,
    )?;
    b.touch(chat);
    Ok(())
}

/// A back-and-forth: the PC writes the even ones, and Ana and the user's phone the odd ones in turn.
/// Returns what the chat shows at the end: ID, WhatsApp's time, its source and, for what came from
/// elsewhere, the time the bubble shows (this PC's own sends move theirs by the outbox's time of
/// writing, which `sends_tests` covers). `acks_after`: how many messages later WhatsApp's confirmation comes.
async fn conversation(name: &str, clock_off_ms: i64, acks_after: i64) -> Vec<(String, i64, i64, i64)> {
    let (_folder, ingest) = start(name).await;
    let mut acks = Vec::new();
    for n in 0..MESSAGES {
        let server = START + n * EVERY;
        let now_ms = server * 1000 + clock_off_ms;
        if n % 2 == 0 {
            at(&ingest, now_ms, move |b| pending(b, &format!("N{n}"))).await;
            let ack = ServerAck::builder().id(format!("N{n}")).class("message".into()).from(jid(ANA));
            acks.push((n + acks_after, event(Event::ServerAck(ack.timestamp(time(server)).build()))));
        } else {
            // The phone's: with this PC's clock slow, it came "before" it was sent (exit test A2).
            let from = if n % 4 == 1 { ME_PN } else { ANA };
            let hers = message(ANA, from, &format!("N{n}"), server, text("theirs"));
            at(&ingest, now_ms, move |b| hers.apply(b)).await;
        }
        let due = acks.extract_if(.., |(when, _)| *when <= n || n == MESSAGES - 1);
        for (_, ack) in due.collect::<Vec<_>>() {
            at(&ingest, now_ms + 500, move |b| ack.apply(b)).await;
        }
    }
    let page = ingest.store.read(|c| {
        let chat = crate::engine::store::sql::row!(c, diesel::sql_types::BigInt, "SELECT chat_id FROM chat")?;
        query::page(c, chat.expect("a chat"), Part::Newest, 100)
    });
    let messages = page.await.expect("read").messages;
    let received = |id: &str| id[1..].parse::<i64>().is_ok_and(|n| n % 2 == 1);
    messages
        .into_iter()
        .map(|message| {
            let shown = if received(&message.row.wa_id) { message.row.shown_ms } else { 0 };
            (message.row.wa_id, message.row.ts_ms, message.row.ts_source, shown)
        })
        .collect()
}

#[tokio::test]
async fn a_wrong_clock_changes_neither_order_nor_times() {
    let phone: Vec<_> = (0..MESSAGES).map(|n| (format!("N{n}"), (START + n * EVERY) * 1000, 0, if n % 2 == 1 { (START + n * EVERY) * 1000 } else { 0 })).collect();
    const TEN_MINUTES: i64 = 10 * 60 * 1000;
    for off in [0, TEN_MINUTES, -TEN_MINUTES] {
        for acks_after in [0, 1, 5] {
            let shown = conversation(&format!("clock-{off}-{acks_after}"), off, acks_after).await;
            assert_eq!(shown, phone, "{off} ms off, confirmed {acks_after} messages later");
        }
    }
}

/// What the user's other devices send, and what is read, doesn't look at this PC's clock either.
#[tokio::test]
async fn a_wrong_clock_changes_nothing_that_is_received() {
    let steps = [
        message(ANA, ANA, "A1", START, text("hers")),
        message(ANA, ME_PN, "M1", START + 5, text("from the phone")),
        message(ANA, ANA, "A2", START + 9, text("hers again")),
    ];
    let mut all = Vec::new();
    for now_ms in [0, START * 1000, i64::from(u32::MAX) * 2000] {
        let (_folder, ingest) = start(&format!("clock-received-{now_ms}")).await;
        for step in steps.clone() {
            at(&ingest, now_ms, move |b| step.apply(b)).await;
        }
        all.push(super::tests::shown(&ingest).await);
    }
    assert!(all[0] == all[1] && all[1] == all[2]);
}
