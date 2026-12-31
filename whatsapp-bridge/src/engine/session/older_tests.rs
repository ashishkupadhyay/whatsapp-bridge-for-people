//! Older messages from the phone (plan-09 E3) with a fake phone that answers through the real ingest:
//! stored once and as read, asking twice stores nothing twice, WhatsApp's limits, the timeout, an
//! answer before a clear stays out. Made-up people and words (SEC-REL-03).

use super::older::{Anchor, Answer, Asker, Limits, PER_REQUEST, request};
use super::status::{Phase, Status};
use crate::engine::ingest::durability_tests::{conversation, old, packed};
use crate::engine::ingest::tests::{ANA, clear, message, play, start, text};
use crate::engine::ingest::{Inbox, Ingest};
use crate::engine::outbox_tests::chat_and_places;
use crate::engine::store::sql::row;
use crate::engine::testing::number;
use diesel::sql_types::BigInt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use whatsapp_rust::buffa::Message as _;
use whatsapp_rust::types::events::{Event, EventHandler, LazyHistorySync};
use whatsapp_rust::waproto::whatsapp as wa;
use whatsapp_rust::{Jid, async_trait};

/// A phone that answers each request with `answer`, as an on-demand history chunk, or not at all.
struct Phone {
    inbox: Inbox,
    answer: Option<wa::Conversation>,
    asked: Mutex<Vec<(String, Anchor, i32)>>,
}

#[async_trait]
impl Asker for Phone {
    async fn ask(&self, chat: &Jid, anchor: &Anchor, count: i32) -> Result<String, ()> {
        self.asked.lock().expect("asked").push((chat.to_string(), anchor.clone(), count));
        if let Some(answer) = &self.answer {
            let history = wa::HistorySync { conversations: vec![answer.clone()], ..Default::default() };
            let bytes = history.encode_to_vec();
            let lazy = LazyHistorySync::new(packed(&bytes).into(), bytes.len(), 6, Some(1), Some(100))
                .with_peer_data_request_session_id(Some("REQ1".into()));
            self.inbox.handle_event(Arc::new(Event::HistorySync(Box::new(lazy))));
        }
        Ok("REQ1".into())
    }
}

fn status(phase: Phase) -> watch::Receiver<Status> {
    watch::channel(Status { phase, ..Status::START }).1
}

/// Ana's chat with one unread message at 500 s, the ingest running, and a phone answering with `answer`.
async fn chat_with(name: &str, answer: Option<wa::Conversation>) -> (crate::engine::testing::Folder, Arc<Ingest>, Phone, i64, watch::Sender<bool>) {
    let (folder, ingest) = start(name).await;
    play(&ingest, &[message(ANA, ANA, "A5", 500, text("the newest"))]).await;
    let chat = chat_and_places(&ingest, ANA).await.0;
    let ingest = Arc::new(ingest);
    let (inbox, events) = Ingest::inbox();
    let (stop, stopping) = watch::channel(false);
    let running = ingest.clone();
    tokio::spawn(async move { running.run(events, stopping).await });
    (folder, ingest, Phone { inbox, answer, asked: Mutex::default() }, chat, stop)
}

async fn one(ingest: &Ingest, sql: &'static str, chat: i64) -> i64 {
    ingest.store().read(move |c| row!(c, BigInt, sql, chat).map(Option::unwrap_or_default)).await.expect("a number")
}

/// Two older messages, newest first as the phone sends them: one of Ana's and one of the user's.
fn two_older() -> wa::Conversation {
    conversation(ANA, 0, vec![old("A2", true, None, 200, text("an older reply")), old("A1", false, None, 100, text("the oldest"))])
}

#[tokio::test]
async fn a_recorded_answer_is_stored_once_as_read_and_asking_twice_stores_nothing_twice() {
    let (_folder, ingest, phone, chat, _stop) = chat_with("older-once", Some(two_older())).await;
    let arrivals = ingest.arrivals();
    let up = status(Phase::Connected);
    let before = (one(&ingest, "SELECT last_ts_ms FROM chat WHERE chat_id = ?", chat).await, one(&ingest, "SELECT unread FROM chat WHERE chat_id = ?", chat).await);

    assert_eq!(request(&ingest, &phone, &up, &Limits::default(), chat).await.expect("asked"), Answer::Got { added: 2 });
    let (asked, anchor, count) = phone.asked.lock().expect("asked")[0].clone();
    assert_eq!((asked.as_str(), anchor, count), (ANA, Anchor { wa_id: "A5".into(), from_me: false, ts_ms: 500_000 }, PER_REQUEST), "from the oldest message here");
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE chat_id = ?", chat).await, 3);
    let after = (one(&ingest, "SELECT last_ts_ms FROM chat WHERE chat_id = ?", chat).await, one(&ingest, "SELECT unread FROM chat WHERE chat_id = ?", chat).await);
    assert_eq!(after, before, "the chat keeps its place and its one unread message: the older ones came as read");
    assert_eq!(one(&ingest, "SELECT history_complete FROM chat WHERE chat_id = ?", chat).await, 0);
    let mut arrivals = arrivals.expect("the arrivals");
    assert!(arrivals.try_recv().is_err(), "nothing to notify");

    // Again, with fresh limits: the same answer stores nothing twice.
    assert_eq!(request(&ingest, &phone, &up, &Limits::default(), chat).await.expect("asked"), Answer::Got { added: 0 });
    assert_eq!(phone.asked.lock().expect("asked")[1].1.wa_id, "A1", "now from the oldest of the answer");
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE chat_id = ?", chat).await, 3);
}

#[tokio::test]
async fn an_empty_answer_or_the_end_of_the_history_says_nothing_older() {
    let (_folder, ingest, phone, chat, _stop) = chat_with("older-none", Some(conversation(ANA, 0, vec![]))).await;
    assert_eq!(request(&ingest, &phone, &status(Phase::Connected), &Limits::default(), chat).await.expect("asked"), Answer::NothingOlder);
    assert_eq!(one(&ingest, "SELECT history_complete FROM chat WHERE chat_id = ?", chat).await, 1, "the button goes");

    let mut last = two_older();
    last.end_of_history_transfer_type = Some(wa::conversation::EndOfHistoryTransferType::COMPLETE_AND_NO_MORE_MESSAGE_REMAIN_ON_PRIMARY);
    let (_folder2, ingest2, phone2, chat2, _stop2) = chat_with("older-end", Some(last)).await;
    assert_eq!(request(&ingest2, &phone2, &status(Phase::Connected), &Limits::default(), chat2).await.expect("asked"), Answer::Got { added: 2 });
    assert_eq!(one(&ingest2, "SELECT history_complete FROM chat WHERE chat_id = ?", chat2).await, 1, "the phone said it has no more");
}

#[tokio::test]
async fn an_answer_from_before_a_clear_stays_out() {
    let (_folder, ingest, phone, chat, _stop) = chat_with("older-cleared", Some(two_older())).await;
    play(&ingest, &[clear(ANA, 300, false, 400)]).await;
    assert_eq!(request(&ingest, &phone, &status(Phase::Connected), &Limits::default(), chat).await.expect("asked"), Answer::Got { added: 0 });
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE chat_id = ? AND ts_ms < 300000", chat).await, 0);
}

#[tokio::test]
async fn offline_or_without_an_answer_nothing_is_kept() {
    let (_folder, ingest, phone, chat, _stop) = chat_with("older-offline", None).await;
    assert_eq!(request(&ingest, &phone, &status(Phase::Connecting), &Limits::default(), chat).await.expect("read"), Answer::Offline);
    assert!(phone.asked.lock().expect("asked").is_empty(), "nothing asked offline");
    assert_eq!(request(&ingest, &phone, &status(Phase::Connected), &Limits::default(), 999_999).await.expect("read"), Answer::NoChat);

    let started = Instant::now();
    let limits = Limits::default();
    assert_eq!(request(&ingest, &phone, &status(Phase::Connected), &limits, chat).await.expect("asked"), Answer::NoAnswer);
    assert!(started.elapsed() >= Duration::from_secs(10), "the phone's 10 s");
    assert_eq!(limits.take(chat, Instant::now()), Ok(()), "no longer waiting");
    let messages = ingest.store().read(|c| number(c, "SELECT count(*) FROM message")).await.expect("read");
    assert_eq!(messages, 1);
}

#[test]
fn whatsapps_limits() {
    let limits = Limits::default();
    let t0 = Instant::now();
    assert_eq!(limits.take(1, t0), Ok(()));
    assert_eq!(limits.take(1, t0), Err(Answer::Waiting), "one request per chat at a time");
    limits.ended(1, Answer::Got { added: 50 }, t0);
    assert_eq!(limits.take(1, t0 + Duration::from_secs(9)), Err(Answer::TooSoon), "10 s between requests for one chat");
    assert_eq!(limits.take(1, t0 + Duration::from_secs(10)), Ok(()));
    limits.ended(1, Answer::Got { added: 50 }, t0);

    // 20 a minute in all: two so far.
    for chat in 2..=19 {
        assert_eq!(limits.take(chat, t0 + Duration::from_secs(20)), Ok(()), "{chat}");
        limits.ended(chat, Answer::NothingOlder, t0);
    }
    assert_eq!(limits.take(30, t0 + Duration::from_secs(30)), Err(Answer::TooSoon), "the 21st in a minute");
    assert_eq!(limits.take(30, t0 + Duration::from_secs(60)), Ok(()), "the first one left the minute");
    limits.ended(30, Answer::NothingOlder, t0);

    // 10 unanswered in a row: none for 2 hours.
    let later = t0 + Duration::from_secs(3600);
    for n in 0..10u64 {
        let at = later + Duration::from_secs(n * 10);
        assert_eq!(limits.take(100 + i64::try_from(n).expect("small"), at), Ok(()));
        limits.ended(100 + i64::try_from(n).expect("small"), Answer::NoAnswer, at);
    }
    assert_eq!(limits.take(200, later + Duration::from_secs(200)), Err(Answer::TooSoon), "the pause");
    assert_eq!(limits.take(200, later + Duration::from_secs(90 + 2 * 3600)), Ok(()), "after 2 hours");
}
