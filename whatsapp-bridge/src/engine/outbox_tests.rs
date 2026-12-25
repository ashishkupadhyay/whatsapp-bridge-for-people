//! Marking read on the PC. The people and messages are made up (SEC-REL-03).

use super::outbox::{self, ChatRead, Reads};
use super::query::chats::{self, Folder};
use super::query::messages::{self, Part, Place};
use crate::engine::ingest::now_ms;
use crate::engine::ingest::tests::{ANA, BEN, GROUP, ME_PN, message, play, start, text};
use crate::engine::ingest::Ingest;
use crate::engine::store::sql::sql;

/// The chat's ID and where each of its messages is, by WhatsApp's ID.
pub(super) async fn chat_and_places(ingest: &Ingest, jid: &'static str) -> (i64, Vec<(String, Place)>) {
    let chats = ingest.store().read(|c| chats::page(c, Folder::Chats, None, 50)).await.expect("read");
    let chat = chats
        .iter()
        .find(|chat| chat.jid.as_deref().or(chat.person.as_ref().and_then(|p| p.jid.as_deref())) == Some(jid))
        .expect("the chat")
        .id;
    let page = ingest.store().read(move |c| messages::page(c, chat, Part::Newest, 50)).await.expect("read");
    (chat, page.messages.iter().map(|message| (message.row.wa_id.clone(), Place::from(message))).collect())
}

pub(super) fn place(places: &[(String, Place)], id: &str) -> Place {
    places.iter().find(|(wa_id, _)| wa_id == id).expect("the message").1
}

pub(super) async fn mark(ingest: &Ingest, chat: i64, to: Place) -> bool {
    ingest.write(move |b| outbox::mark_read(b, chat, to)).await.expect("written")
}

pub(super) async fn due(ingest: &Ingest, at: i64) -> Vec<Reads> {
    ingest.store().read(move |c| outbox::due_reads(c, at)).await.expect("read")
}

async fn unread(ingest: &Ingest, chat: i64) -> i64 {
    ingest.store().read(move |c| chats::by_id(c, chat)).await.expect("read").expect("the chat").unread
}

fn ids(list: &[&str]) -> Vec<String> {
    list.iter().map(|&id| id.to_owned()).collect()
}

pub(super) fn a_group_and_ben() -> Vec<crate::engine::ingest::tests::Step> {
    vec![
        message(GROUP, ANA, "G1", 10, text("one")),
        message(GROUP, BEN, "G2", 11, text("two")),
        message(GROUP, ANA, "G3", 12, text("three")),
        message(GROUP, ME_PN, "G4", 13, text("mine")),
        message(GROUP, BEN, "G5", 14, text("five")),
        message(BEN, BEN, "B1", 20, text("hi")),
        message(BEN, BEN, "B2", 21, text("there?")),
    ]
}

#[tokio::test]
async fn reading_on_the_pc_clears_the_count_at_once_and_tells_whatsapp_later() {
    let (_folder, ingest) = start("outbox-read").await;
    play(&ingest, &a_group_and_ben()).await;
    let (group, places) = chat_and_places(&ingest, GROUP).await;
    assert_eq!(unread(&ingest, group).await, 4);

    assert!(mark(&ingest, group, place(&places, "G3")).await);
    assert_eq!(unread(&ingest, group).await, 1);
    let expected = |last: &[&str]| Reads {
        outbox_id: 0,
        chat: GROUP.to_owned(),
        group: true,
        messages: vec![(Some(ANA.to_owned()), ids(&["G1", "G3"])), (Some(BEN.to_owned()), ids(last))],
        // Taken out below: every read here tells the phone too (C5), which the tests after this check.
        tell_phone: None,
        attempts: 0,
    };
    let without_id = |mut reads: Vec<Reads>| {
        reads.iter_mut().for_each(|reads| {
            assert!(reads.tell_phone.take().is_some_and(|told| !told.chats.is_empty()), "the phone is told");
            reads.outbox_id = 0;
        });
        reads
    };
    assert_eq!(without_id(due(&ingest, now_ms()).await), [expected(&["G2"])]);

    // Read further before it went: one entry, from where it was read before.
    assert!(mark(&ingest, group, place(&places, "G5")).await);
    assert!(!mark(&ingest, group, place(&places, "G1")).await, "read that far already");
    assert_eq!(unread(&ingest, group).await, 0);
    assert_eq!(without_id(due(&ingest, now_ms()).await), [expected(&["G2", "G5"])]);

    let (ben, places) = chat_and_places(&ingest, BEN).await;
    assert!(mark(&ingest, ben, place(&places, "B2")).await);
    let due_now = due(&ingest, now_ms()).await;
    let ben_reads = |attempts| Reads {
        outbox_id: 0,
        chat: BEN.to_owned(),
        group: false,
        messages: vec![(None, ids(&["B1", "B2"]))],
        tell_phone: None,
        attempts,
    };
    assert_eq!(without_id(due(&ingest, now_ms()).await)[1], ben_reads(0));

    // The group's went; Ben's didn't, and waits.
    let (sent, failed) = (due_now[0].outbox_id, due_now[1].outbox_id);
    ingest.write(move |b| outbox::sent(b, sent)).await.expect("written");
    ingest.write(move |b| outbox::later(b, failed)).await.expect("written");
    assert!(due(&ingest, now_ms()).await.is_empty());
    let next = ingest.store().read(outbox::next_due).await.expect("read").expect("one waits");
    assert!(next > now_ms() + 20_000, "about half a minute");
    assert_eq!(without_id(due(&ingest, next).await), [ben_reads(1)]);
}

/// The phone's history counts the last messages as unread and leaves the read place at the newest
/// one. Reading on the PC clears that count, and the receipts cover those messages (C2 test).
#[tokio::test]
async fn reading_clears_a_count_that_came_with_history() {
    let (_folder, ingest) = start("outbox-history-read").await;
    play(&ingest, &a_group_and_ben()).await;
    let (group, places) = chat_and_places(&ingest, GROUP).await;
    let newest = place(&places, "G5");
    ingest
        .write(move |b| {
            sql!(b.c, "UPDATE chat SET unread_older = 2, read_ts_ms = ?, read_msg_id = ? WHERE chat_id = ?", newest.ts_ms, newest.id, group)?;
            b.touch(group);
            Ok(())
        })
        .await
        .expect("written");
    assert_eq!(unread(&ingest, group).await, 2);

    assert!(mark(&ingest, group, newest).await, "the count was the phone's");
    assert_eq!(unread(&ingest, group).await, 0);
    let due_now = due(&ingest, now_ms()).await;
    assert_eq!(due_now.len(), 1);
    // The last two received: G3 (Ana) and G5 (Ben); G4 is the user's own.
    assert_eq!(due_now[0].messages, vec![(Some(ANA.to_owned()), ids(&["G3"])), (Some(BEN.to_owned()), ids(&["G5"]))]);
    // Receipts may not clear a count from history (C4 retest 2): the phone is told the chat was read too.
    assert_eq!(due_now[0].tell_phone, Some(ChatRead { chats: vec![GROUP.to_owned()], last_s: newest.ts_ms / 1000 }));
    assert!(!mark(&ingest, group, newest).await, "read already");
}

/// C4 (Ashish's yes of 25 Dec): a chat marked unread on the phone and read on the PC is marked read
/// on the phone too, once. A later "unread" from the phone wins, and People doesn't undo it on its
/// own; an older one, coming late, doesn't bring the mark back.
#[tokio::test]
async fn a_chat_marked_unread_and_read_here_is_marked_read_on_the_phone_once() {
    use crate::engine::ingest::tests::mark_read;
    let (_folder, ingest) = start("outbox-marked").await;
    let marked = |chat: i64| {
        let ingest = &ingest;
        async move { ingest.store().read(move |c| chats::by_id(c, chat)).await.expect("read").expect("the chat").marked_unread }
    };
    play(&ingest, &a_group_and_ben()).await;
    let (ben, places) = chat_and_places(&ingest, BEN).await;
    let newest = place(&places, "B2");
    assert!(mark(&ingest, ben, newest).await);
    let went = due(&ingest, now_ms()).await[0].outbox_id;
    ingest.write(move |b| outbox::sent(b, went)).await.expect("written");

    // Marked unread on the phone; nothing new came.
    play(&ingest, &[mark_read(BEN, false, 21, 100)]).await;
    assert!(marked(ben).await);
    assert!(mark(&ingest, ben, newest).await, "read here although nothing is new");
    assert!(!marked(ben).await);
    let due_now = due(&ingest, now_ms()).await;
    assert_eq!(due_now.len(), 1);
    assert_eq!(due_now[0].tell_phone, Some(ChatRead { chats: vec![BEN.to_owned()], last_s: newest.ts_ms / 1000 }));
    assert!(due_now[0].messages.is_empty(), "their receipts went before");
    let went = due_now[0].outbox_id;
    ingest.write(move |b| outbox::sent(b, went)).await.expect("written");
    assert!(!mark(&ingest, ben, newest).await, "once");

    // An older change from the phone, coming late, loses to the read here.
    play(&ingest, &[mark_read(BEN, false, 21, 101)]).await;
    assert!(!marked(ben).await);
    // A newer one wins, and nothing goes to the phone until the chat is read here again.
    play(&ingest, &[mark_read(BEN, false, 21, now_ms() / 1000 + 60)]).await;
    assert!(marked(ben).await);
    assert!(due(&ingest, now_ms()).await.is_empty());
}
/// C3b: only a received voice or video note becomes played, once; it shows played at once.
#[tokio::test]
async fn only_a_received_note_becomes_played_and_only_once() {
    use crate::engine::ingest::tests::voice;
    use crate::engine::store::sql::row;
    use diesel::sql_types::BigInt;
    let (_folder, ingest) = start("played-rules").await;
    play(&ingest, &[message(ANA, ANA, "V1", 10, voice()), message(ANA, ME_PN, "V2", 11, voice()), message(ANA, ANA, "T1", 12, text("hi"))]).await;
    let id = |wa_id: &'static str| {
        let ingest = &ingest;
        async move { ingest.store().read(move |c| row!(c, BigInt, "SELECT msg_id FROM message WHERE wa_id = ?", wa_id)).await.expect("read").expect("one") }
    };
    let played = |id: i64| {
        let ingest = &ingest;
        async move { ingest.write(move |b| outbox::mark_played(b, id)).await.expect("written") }
    };
    let (received, mine, words) = (id("V1").await, id("V2").await, id("T1").await);
    assert!(played(received).await);
    assert!(!played(received).await, "once");
    assert!(!played(mine).await, "the user's own note isn't played by them");
    assert!(!played(words).await, "only notes");
    let ack = ingest.store().read(move |c| row!(c, BigInt, "SELECT ack FROM message WHERE msg_id = ?", received));
    assert_eq!(ack.await.expect("read"), Some(4));
    let due = ingest.store().read(|c| outbox::due_played(c, now_ms())).await.expect("read");
    assert_eq!(due.len(), 1);
    assert_eq!((due[0].chat.as_str(), due[0].group, due[0].sender.as_deref(), due[0].wa_id.as_str()), (ANA, false, None, "V1"));
}
