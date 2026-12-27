//! Disappearing messages go at their time (`ending.rs`). Made-up people and messages (SEC-REL-03).

use super::ending;
use super::tests::{ANA, ME_PN, inbound, one, start, text};
use super::*;
use crate::engine::batch;
use whatsapp_rust::buffa::MessageField;
use whatsapp_rust::waproto::whatsapp as wa;

/// Ana's message A1 at 1 000 s, with a timer of a minute: it ends at 1 060 000 ms.
const SENT_S: i64 = 1_000;
const ENDS_MS: i64 = 1_060_000;

/// Runs `work` as one batch at `now_ms`, then removes what has ended by then, as every commit of
/// received messages does.
async fn at(ingest: &Ingest, now_ms: i64, work: impl FnOnce(&mut Batch) -> Result<(), StoreError> + Send + 'static) {
    batch::write(ingest.store(), now_ms, move |b| {
        work(b)?;
        ending::remove_ended(b).map(|_| ())
    })
    .await
    .expect("stored");
}

fn with_timer(mut message: InboundMessage, seconds: u32) -> InboundMessage {
    message.ephemeral_expiration = Some(seconds);
    message
}

fn photo() -> wa::Message {
    wa::Message {
        image_message: MessageField::some(wa::message::ImageMessage {
            direct_path: Some("/v/made-up".into()),
            jpeg_thumbnail: Some(vec![1, 2, 3]),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// "Keep in chat" (or its undo) on Ana's message `id`, by the user at `at_ms`.
fn keep(id: &str, kept: bool, at_s: i64, at_ms: i64) -> InboundMessage {
    let keep = wa::message::KeepInChatMessage {
        key: MessageField::some(wa::MessageKey { id: Some(id.into()), from_me: Some(false), ..Default::default() }),
        keep_type: Some(if kept { wa::KeepType::KEEP_FOR_ALL } else { wa::KeepType::UNDO_KEEP_FOR_ALL }),
        timestamp_ms: Some(at_ms),
    };
    let message = wa::Message { keep_in_chat_message: MessageField::some(keep), ..Default::default() };
    inbound(ANA, ME_PN, &format!("K{at_ms}"), at_s, message)
}

async fn gone(ingest: &Ingest, id: &'static str) -> i64 {
    let sql: &'static str = Box::leak(format!("SELECT deleted_for_me FROM message WHERE wa_id = '{id}'").into_boxed_str());
    one(ingest, sql).await
}

#[tokio::test]
async fn a_message_goes_at_its_time_with_its_file_preview_and_unread() {
    let (_folder, ingest) = start("ending-on-time").await;
    let older = inbound(ANA, ANA, "A0", SENT_S - 10, text("before"));
    let ending = with_timer(inbound(ANA, ANA, "A1", SENT_S, photo()), 60);
    at(&ingest, ENDS_MS - 1, move |b| {
        received(b, &older)?;
        received(b, &ending)?;
        sql!(b.c, "UPDATE media SET local_path = 'made-up.jpg', state = 2")?;
        Ok(())
    })
    .await;
    assert_eq!(one(&ingest, "SELECT expires_ms FROM message WHERE wa_id = 'A1'").await, ENDS_MS);
    assert_eq!(gone(&ingest, "A1").await, 0, "a moment before its end it is still there");
    assert_eq!(one(&ingest, "SELECT unread FROM chat").await, 2);

    at(&ingest, ENDS_MS, |_| Ok(())).await;
    assert_eq!(gone(&ingest, "A1").await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM media").await, 0);
    assert_eq!(one(&ingest, "SELECT count(*) FROM thumbnail").await, 0, "its small picture goes with it");
    assert_eq!(one(&ingest, "SELECT count(*) FROM left_file WHERE name = 'made-up.jpg'").await, 1, "its file, for the folder");
    assert_eq!(one(&ingest, "SELECT count(*) FROM chat WHERE last_msg_id = (SELECT msg_id FROM message WHERE wa_id = 'A0')").await, 1, "the list shows the one before");
    assert_eq!(one(&ingest, "SELECT unread FROM chat").await, 1);
    assert_eq!(one(&ingest, "SELECT value FROM counter WHERE name = 'disappeared'").await, 1);

    // A late copy can't bring it back.
    let again = with_timer(inbound(ANA, ANA, "A1", SENT_S, photo()), 60);
    at(&ingest, ENDS_MS + 1, move |b| received(b, &again)).await;
    assert_eq!(gone(&ingest, "A1").await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM media").await, 0);
}

#[tokio::test]
async fn one_that_ended_before_it_came_is_never_shown() {
    let (_folder, ingest) = start("ending-late").await;
    let late = with_timer(inbound(ANA, ANA, "A1", SENT_S, text("late")), 60);
    at(&ingest, ENDS_MS + 5_000, move |b| received(b, &late)).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = 'A1' AND deleted_for_me = 1 AND text IS NULL").await, 1);
    assert_eq!(one(&ingest, "SELECT unread FROM chat").await, 0);
}

#[tokio::test]
async fn a_kept_message_stays_until_its_keep_is_undone() {
    let (_folder, ingest) = start("ending-kept").await;
    let message = with_timer(inbound(ANA, ANA, "A1", SENT_S, text("keep me")), 60);
    let kept = keep("A1", true, SENT_S + 1, 1_001_000);
    at(&ingest, ENDS_MS - 1, move |b| {
        received(b, &message)?;
        received(b, &kept)
    })
    .await;
    at(&ingest, ENDS_MS + 60_000, |_| Ok(())).await;
    assert_eq!(gone(&ingest, "A1").await, 0, "kept");
    assert_eq!(one(&ingest, "SELECT kept FROM message WHERE wa_id = 'A1'").await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id LIKE 'K%'").await, 0, "a keep is no message of its own");

    // An older keep that comes after a newer undo changes nothing; the undo makes it go at once.
    let undone = keep("A1", false, SENT_S + 200, 1_200_000);
    let older = keep("A1", true, SENT_S + 100, 1_100_000);
    at(&ingest, ENDS_MS + 200_000, move |b| {
        received(b, &undone)?;
        received(b, &older)
    })
    .await;
    assert_eq!(gone(&ingest, "A1").await, 1, "its time had passed");
    assert_eq!(one(&ingest, "SELECT value FROM counter WHERE name = 'keep_undone'").await, 1);
}

#[tokio::test]
async fn an_undone_keep_before_the_end_lets_it_go_at_its_time() {
    let (_folder, ingest) = start("ending-undone-early").await;
    let message = with_timer(inbound(ANA, ANA, "A1", SENT_S, text("hm")), 60);
    let (kept, undone) = (keep("A1", true, SENT_S + 1, 1_001_000), keep("A1", false, SENT_S + 2, 1_002_000));
    at(&ingest, 1_003_000, move |b| {
        received(b, &message)?;
        received(b, &kept)?;
        received(b, &undone)
    })
    .await;
    assert_eq!(gone(&ingest, "A1").await, 0);
    let next = ingest.store().read(ending::next_end).await.expect("read");
    assert_eq!(next, Some(ENDS_MS), "the pass wakes then");
    at(&ingest, ENDS_MS, |_| Ok(())).await;
    assert_eq!(gone(&ingest, "A1").await, 1);
    assert_eq!(ingest.store().read(ending::next_end).await.expect("read"), None);
}

#[tokio::test]
async fn a_keep_that_comes_first_waits_for_its_message() {
    let (_folder, ingest) = start("ending-keep-first").await;
    let kept = keep("A1", true, SENT_S + 1, 1_001_000);
    let message = with_timer(inbound(ANA, ANA, "A1", SENT_S, text("hm")), 60);
    at(&ingest, ENDS_MS - 1, move |b| received(b, &kept)).await;
    at(&ingest, ENDS_MS + 1, move |b| received(b, &message)).await;
    assert_eq!(gone(&ingest, "A1").await, 0, "kept before it came");
}

#[tokio::test]
async fn the_timer_inside_the_message_counts_where_the_library_gives_none() {
    let (_folder, ingest) = start("ending-own-read").await;
    let words = wa::Message {
        extended_text_message: MessageField::some(wa::message::ExtendedTextMessage {
            text: Some("hm".into()),
            context_info: MessageField::some(wa::ContextInfo { expiration: Some(86_400), ..Default::default() }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let message = inbound(ANA, ME_PN, "M1", SENT_S, words);
    at(&ingest, ENDS_MS, move |b| received(b, &message)).await;
    assert_eq!(one(&ingest, "SELECT expires_ms FROM message WHERE wa_id = 'M1'").await, SENT_S * 1000 + 86_400_000);
    assert_eq!(one(&ingest, "SELECT value FROM counter WHERE name = 'timer_found_here'").await, 1);
    assert_eq!(one(&ingest, "SELECT value FROM counter WHERE name = 'timer_mine'").await, 1);
}

#[tokio::test]
async fn an_unsent_message_that_ends_is_never_sent() {
    let (_folder, ingest) = start("ending-unsent").await;
    let first = inbound(ANA, ANA, "A0", SENT_S, text("hi"));
    at(&ingest, 1_000_000, move |b| {
        received(b, &first)?;
        sql!(b.c, "UPDATE chat SET ephemeral_expiry_s = 60")?;
        Ok(())
    })
    .await;
    let chat = one(&ingest, "SELECT chat_id FROM chat").await;
    let sent = batch::write(ingest.store(), 1_000_000, move |b| crate::engine::sends::send_text_with(b, chat, "3EB0END1", "bye", None, None))
        .await
        .expect("stored");
    assert!(sent.0.is_ok());
    let waiting = "SELECT count(*) FROM outbox WHERE wa_id = '3EB0END1'";
    assert_eq!(one(&ingest, waiting).await, 1);
    at(&ingest, ENDS_MS, |_| Ok(())).await;
    assert_eq!(gone(&ingest, "3EB0END1").await, 1);
    assert_eq!(one(&ingest, waiting).await, 0);
    assert_eq!(one(&ingest, "SELECT value FROM counter WHERE name = 'ended_unsent'").await, 1);
}

#[tokio::test]
async fn a_clock_set_back_keeps_it_longer_and_one_set_forward_removes_it_early() {
    let (_folder, ingest) = start("ending-clock").await;
    let message = with_timer(inbound(ANA, ANA, "A1", SENT_S, text("hm")), 60);
    at(&ingest, ENDS_MS - 1, move |b| received(b, &message)).await;
    at(&ingest, SENT_S * 1000 - 3_600_000, |_| Ok(())).await;
    assert_eq!(gone(&ingest, "A1").await, 0, "set back an hour");
    at(&ingest, ENDS_MS + 86_400_000, |_| Ok(())).await;
    assert_eq!(gone(&ingest, "A1").await, 1, "set forward a day");
}

#[tokio::test]
async fn from_the_history_a_kept_message_stays_and_an_ended_one_is_never_shown() {
    use super::durability_tests::{chunk, conversation, finish_history, old};
    let (_folder, ingest) = start("ending-history").await;
    let timed = |id: &str| {
        let mut message = old(id, false, None, 1_000, text("hm"));
        message.ephemeral_start_timestamp = Some(1_000);
        message.ephemeral_duration = Some(60);
        message
    };
    let mut kept = timed("H1");
    kept.keep_in_chat = MessageField::some(wa::KeepInChat {
        keep_type: Some(wa::KeepType::KEEP_FOR_ALL),
        server_timestamp_ms: Some(1_001_000),
        ..Default::default()
    });
    let history = wa::HistorySync { conversations: vec![conversation(ANA, 0, vec![kept, timed("H2")])], ..Default::default() };
    ingest.events(vec![chunk(&history)]).await;
    finish_history(&ingest).await;
    assert_eq!((gone(&ingest, "H1").await, gone(&ingest, "H2").await), (0, 1), "its time ended long ago");
    assert_eq!(one(&ingest, "SELECT kept FROM message WHERE wa_id = 'H1'").await, 1);
}

#[tokio::test]
async fn an_albums_photo_keeps_the_timer_the_library_cant_reach() {
    let (_folder, ingest) = start("ending-album").await;
    let mut inner = photo();
    if let Some(image) = inner.image_message.as_option_mut() {
        image.context_info = MessageField::some(wa::ContextInfo { expiration: Some(604_800), ..Default::default() });
    }
    let child = wa::message::FutureProofMessage { message: MessageField::some(inner) };
    let wrapped = wa::Message { associated_child_message: MessageField::some(child), ..Default::default() };
    let message = inbound(ANA, ANA, "P1", SENT_S, wrapped);
    at(&ingest, ENDS_MS, move |b| received(b, &message)).await;
    assert_eq!(one(&ingest, "SELECT expires_ms FROM message WHERE wa_id = 'P1'").await, SENT_S * 1000 + 604_800_000);
}

#[tokio::test]
async fn a_message_whose_keep_isnt_known_stays_until_its_keep_comes() {
    let (_folder, ingest) = start("ending-unknown").await;
    let message = with_timer(inbound(ANA, ANA, "A1", SENT_S, text("old")), 60);
    at(&ingest, ENDS_MS - 1, move |b| {
        received(b, &message)?;
        // As schema 16 leaves a message that came before keeps were read.
        sql!(b.c, "UPDATE message SET kept = 2")?;
        Ok(())
    })
    .await;
    at(&ingest, ENDS_MS + 86_400_000, |_| Ok(())).await;
    assert_eq!(gone(&ingest, "A1").await, 0, "perhaps kept on the phone");
    assert_eq!(ingest.store().read(ending::next_end).await.expect("read"), None, "the pass doesn't wake for it");
    let undone = keep("A1", false, SENT_S + 100, 1_100_000);
    at(&ingest, ENDS_MS + 86_400_001, move |b| received(b, &undone)).await;
    assert_eq!(gone(&ingest, "A1").await, 1, "the phone says it isn't kept");
}

/// A reply keeps the words it quotes after the quoted message disappears, as on the phone (joined-build
/// test C1): the quote is the reply's own copy. Only its link to the message, and its small picture, go.
#[tokio::test]
async fn a_reply_keeps_its_quote_after_the_quoted_message_ends() {
    let (_folder, ingest) = start("ending-quote").await;
    let ending = with_timer(inbound(ANA, ANA, "A1", SENT_S, text("made up words")), 60);
    let context = wa::ContextInfo {
        stanza_id: Some("A1".into()),
        participant: Some(ANA.into()),
        quoted_message: MessageField::some(text("made up words")),
        ..Default::default()
    };
    let reply = wa::Message {
        extended_text_message: MessageField::some(wa::message::ExtendedTextMessage {
            text: Some("a reply".into()),
            context_info: MessageField::some(context),
            ..Default::default()
        }),
        ..Default::default()
    };
    let reply = inbound(ANA, ME_PN, "R1", SENT_S + 5, reply);
    at(&ingest, ENDS_MS - 1, move |b| {
        received(b, &ending)?;
        received(b, &reply).map(drop)
    })
    .await;
    let chat = one(&ingest, "SELECT chat_id FROM message WHERE wa_id = 'R1'").await;
    async fn quote(ingest: &Ingest, chat: i64) -> Option<(Option<String>, bool)> {
        let found = ingest.store().read(move |c| crate::engine::query::messages::by_key(c, chat, 0, "R1")).await.expect("read");
        found.and_then(|message| message.quote).map(|quote| (quote.preview, quote.msg_id.is_some()))
    }
    assert_eq!(quote(&ingest, chat).await, Some((Some("made up words".to_owned()), true)), "before: the words and the link");

    at(&ingest, ENDS_MS, |_| Ok(())).await;
    assert_eq!(gone(&ingest, "A1").await, 1);
    assert_eq!(quote(&ingest, chat).await, Some((Some("made up words".to_owned()), false)), "after: the words stay");
}