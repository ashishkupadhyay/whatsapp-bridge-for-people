//! Which messages a notification is for (D5a, UX-NOTIF-07): only those that came live from someone
//! else, once, and only while they are unread in a chat that isn't muted. Made-up people (SEC-REL-03).

use super::durability_tests::{chunk, finish_history};
use super::tests::{ANA, BEN, GROUP, ME_PN, inbound, jid, mark_read, mute, play, reaction, start, text};
use super::*;
use crate::engine::query::incoming::{Incoming, notifiable};
use whatsapp_rust::buffa::MessageField;
use whatsapp_rust::waproto::whatsapp as wa;

fn me() -> Ids {
    Ids::of([&jid(ME_PN)])
}

/// What came live since the last look, in one list.
fn arrived(arrivals: &mut mpsc::UnboundedReceiver<Vec<Arrived>>) -> Vec<Arrived> {
    let mut all = Vec::new();
    while let Ok(ids) = arrivals.try_recv() {
        all.extend(ids);
    }
    all
}

async fn worth(ingest: &Ingest, ids: Vec<Arrived>, now_ms: i64) -> Vec<Incoming> {
    ingest.store().read(move |c| notifiable(c, &ids, now_ms)).await.expect("read")
}

#[tokio::test]
async fn only_a_new_live_message_from_someone_else_is_handed_on() {
    let (_folder, ingest) = start("incoming-live").await;
    let mut arrivals = ingest.arrivals().expect("the first caller gets them");
    assert!(ingest.arrivals().is_none(), "and only the first");

    ingest.messages(me(), vec![inbound(ANA, ANA, "A1", 1_000, text("made up"))]).await.expect("stored");
    let first = arrived(&mut arrivals);
    assert_eq!(first.len(), 1);

    // The same again, the user's own from the phone, a reaction, and a group message from Ben.
    ingest.messages(me(), vec![inbound(ANA, ANA, "A1", 1_000, text("made up"))]).await.expect("again");
    ingest.messages(me(), vec![inbound(ANA, ME_PN, "M1", 1_001, text("made up too"))]).await.expect("mine");
    ingest.messages(me(), vec![inbound(ANA, ANA, "R1", 1_002, reaction("M1", true, None, "👍", 1_002))]).await.expect("reaction");
    assert!(arrived(&mut arrivals).is_empty(), "nothing new from anyone else");
    ingest.messages(me(), vec![inbound(GROUP, BEN, "G1", 1_003, text("made up"))]).await.expect("group");
    assert_eq!(arrived(&mut arrivals).len(), 1);

    // The same message in the history adds nothing, and an older one there isn't live.
    let older = wa::WebMessageInfo {
        key: MessageField::some(wa::MessageKey { id: Some("A0".into()), from_me: Some(false), ..Default::default() }),
        message: MessageField::some(text("older")),
        message_timestamp: Some(500),
        ..Default::default()
    };
    let messages = vec![wa::HistorySyncMsg { message: MessageField::some(older), ..Default::default() }];
    let conversation = wa::Conversation { id: ANA.into(), messages, ..Default::default() };
    ingest.events(vec![chunk(&wa::HistorySync { conversations: vec![conversation], ..Default::default() })]).await;
    finish_history(&ingest).await;
    assert!(arrived(&mut arrivals).is_empty(), "the history isn't notified");

    let incoming = worth(&ingest, first.clone(), 2_000_000).await;
    assert_eq!(incoming.len(), 1);
    assert_eq!(Arrived::Message(incoming[0].msg), first[0]);
    assert!(!incoming[0].locked);
}

#[tokio::test]
async fn a_muted_or_read_chat_is_not_notified() {
    let (_folder, ingest) = start("incoming-muted").await;
    let mut arrivals = ingest.arrivals().expect("arrivals");
    let now_ms = 2_000_000;

    // Muted for good, then muted until a time that has passed.
    play(&ingest, &[mute(ANA, -1, 900)]).await;
    ingest.messages(me(), vec![inbound(ANA, ANA, "A1", 1_000, text("made up"))]).await.expect("stored");
    let muted = arrived(&mut arrivals);
    assert_eq!(muted.len(), 1, "handed on: whether it is worth a notification is asked later");
    assert!(worth(&ingest, muted, now_ms).await.is_empty(), "muted");

    play(&ingest, &[mute(BEN, 1_500_000, 900)]).await;
    ingest.messages(me(), vec![inbound(BEN, BEN, "B1", 1_000, text("made up"))]).await.expect("stored");
    let ended = arrived(&mut arrivals);
    assert_eq!(worth(&ingest, ended.clone(), now_ms).await.len(), 1, "its mute ended");

    // Read on the phone before the app looked.
    play(&ingest, &[mark_read(BEN, true, 1_000, 1_010)]).await;
    assert!(worth(&ingest, ended, now_ms).await.is_empty(), "read already");
}

#[tokio::test]
async fn a_reaction_to_the_users_own_message_is_handed_on_once() {
    let (_folder, ingest) = start("incoming-reaction").await;
    let mut arrivals = ingest.arrivals().expect("arrivals");
    let now_ms = 2_000_000;
    let thumbs = "\u{1F44D}";

    // The user's message from the phone, then Ana's reaction to it.
    ingest.messages(me(), vec![inbound(ANA, ME_PN, "M1", 1_000, text("made up"))]).await.expect("mine");
    ingest.messages(me(), vec![inbound(ANA, ANA, "R1", 1_001, reaction("M1", false, None, thumbs, 1_001))]).await.expect("reaction");
    let reacted = arrived(&mut arrivals);
    assert!(matches!(reacted[..], [Arrived::Reaction { sender, .. }] if sender != 0), "{reacted:?}");
    let worth_it = worth(&ingest, reacted.clone(), now_ms).await;
    assert_eq!(worth_it.len(), 1);
    assert_eq!((worth_it[0].emoji.as_deref(), worth_it[0].at_ms), (Some(thumbs), 1_001_000));
    assert_ne!(worth_it[0].reactor, 0);

    // The same again, a reaction to Ana's own message, and taking it back: nothing new.
    ingest.messages(me(), vec![inbound(ANA, ANA, "R1", 1_001, reaction("M1", false, None, thumbs, 1_001))]).await.expect("again");
    ingest.messages(me(), vec![inbound(ANA, ANA, "A1", 1_002, text("made up"))]).await.expect("hers");
    arrived(&mut arrivals);
    ingest.messages(me(), vec![inbound(ANA, ANA, "R2", 1_003, reaction("A1", true, None, thumbs, 1_003))]).await.expect("to hers");
    ingest.messages(me(), vec![inbound(ANA, ANA, "R3", 1_004, reaction("M1", false, None, "", 1_004))]).await.expect("back");
    assert!(arrived(&mut arrivals).is_empty(), "nothing to notify");
    assert!(worth(&ingest, reacted.clone(), now_ms).await.is_empty(), "taken back meanwhile");

    // A muted chat hears nothing of a reaction either.
    ingest.messages(me(), vec![inbound(ANA, ANA, "R4", 1_005, reaction("M1", false, None, thumbs, 1_005))]).await.expect("again");
    let again = arrived(&mut arrivals);
    assert_eq!(again.len(), 1);
    play(&ingest, &[mute(ANA, -1, 1_006)]).await;
    assert!(worth(&ingest, again, now_ms).await.is_empty(), "muted");
}