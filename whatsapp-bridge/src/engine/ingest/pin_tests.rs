//! A pinned message (C4 retest 3): the phone showed "~Ben pinned a message." as a group's newest line,
//! with 2 unread where People had 1 and the message before. People dropped live pins.

use super::tests::{BEN, GROUP, ME_PN, message, one, play, start, text};
use whatsapp_rust::buffa::MessageField;
use whatsapp_rust::waproto::whatsapp as wa;

fn pin(id: &str, pinned: bool, at: i64) -> wa::Message {
    use wa::message::pin_in_chat_message::Type;
    wa::Message {
        pin_in_chat_message: MessageField::some(wa::message::PinInChatMessage {
            key: MessageField::some(wa::MessageKey { id: Some(id.into()), from_me: Some(false), ..Default::default() }),
            r#type: Some(if pinned { Type::PIN_FOR_ALL } else { Type::UNPIN_FOR_ALL }),
            sender_timestamp_ms: Some(at * 1000),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_pin_is_the_chats_newest_line_and_unread() {
    let (_folder, ingest) = start("pins").await;
    play(&ingest, &[
        message(GROUP, BEN, "G1", 10, text("hello")),
        message(GROUP, BEN, "P1", 20, pin("G1", true, 20)),
    ])
    .await;
    let notice = "SELECT count(*) FROM message WHERE kind = 16 AND json_extract(details, '$.type') = 'pinned'";
    assert_eq!(one(&ingest, notice).await, 1);
    assert_eq!(one(&ingest, "SELECT unread FROM chat WHERE jid IS NOT NULL").await, 2, "the message and the pin");
    let newest = "SELECT m.wa_id = 'P1' FROM chat AS c JOIN message AS m ON m.msg_id = c.last_msg_id WHERE c.jid IS NOT NULL";
    assert_eq!(one(&ingest, newest).await, 1, "the pin is the line");

    // Unpinning shows nothing, and the user's own pin isn't unread.
    play(&ingest, &[
        message(GROUP, BEN, "P2", 30, pin("G1", false, 30)),
        message(GROUP, ME_PN, "P3", 40, pin("G1", true, 40)),
    ])
    .await;
    assert_eq!(one(&ingest, notice).await, 2);
    assert_eq!(one(&ingest, "SELECT unread FROM chat WHERE jid IS NOT NULL").await, 2);
}

/// The timer `seconds` set by whoever sends it; 0 turns it off.
fn timer(seconds: u32) -> wa::Message {
    use wa::message::protocol_message::Type;
    wa::Message {
        protocol_message: MessageField::some(wa::message::ProtocolMessage {
            r#type: Some(Type::EPHEMERAL_SETTING),
            ephemeral_expiration: Some(seconds),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_timer_change_is_the_chats_line_over_the_message_before() {
    // D2b, from Ashish's phone: Android's line was "You turned off disappearing messages." and not the
    // photo before it. Not unread, and a message after it is the line again.
    let (_folder, ingest) = start("timer line").await;
    play(&ingest, &[
        message(GROUP, BEN, "G1", 10, text("hello")),
        message(GROUP, BEN, "T1", 20, timer(86_400)),
    ])
    .await;
    let line = "SELECT m.wa_id = 'T1' FROM chat AS c JOIN message AS m ON m.msg_id = c.last_msg_id WHERE c.jid IS NOT NULL";
    assert_eq!(one(&ingest, line).await, 1, "the timer's notice is the line");
    assert_eq!(one(&ingest, "SELECT unread FROM chat WHERE jid IS NOT NULL").await, 1, "the notice isn't unread");
    assert_eq!(one(&ingest, "SELECT last_ts_ms FROM chat WHERE jid IS NOT NULL").await, 20_000, "and dates the row");

    play(&ingest, &[message(GROUP, BEN, "G2", 30, text("after"))]).await;
    let after = "SELECT m.wa_id = 'G2' FROM chat AS c JOIN message AS m ON m.msg_id = c.last_msg_id WHERE c.jid IS NOT NULL";
    assert_eq!(one(&ingest, after).await, 1);
}
/// d15, from Ashish's phone: a newer group notice (someone added, removed, left, joined) is the chat's
/// line over an older message, with its own date, while the row keeps its place by the message and the
/// notice isn't unread. A message after it is the line again.
#[tokio::test]
async fn a_newer_group_notice_is_the_line_with_its_date_and_the_place_stays_by_the_message() {
    use super::tests::{group_change, members};
    use crate::engine::query::chats::{self, Folder};
    use whatsapp_rust::wacore::stanza::groups::GroupNotificationAction;
    let (_folder, ingest) = start("notice line").await;
    play(&ingest, &[message(GROUP, BEN, "G1", 10, text("hello"))]).await;
    play(&ingest, &[group_change("N1", GroupNotificationAction::Remove { participants: members(&[BEN]), reason: None }, 20)]).await;
    let line = "SELECT json_extract(m.details, '$.type') = 'remove' FROM chat AS c JOIN message AS m ON m.msg_id = c.last_msg_id WHERE c.jid IS NOT NULL";
    assert_eq!(one(&ingest, line).await, 1, "the notice is the line");
    assert_eq!(one(&ingest, "SELECT last_ts_ms FROM chat WHERE jid IS NOT NULL").await, 10_000, "the place stays by the message");
    assert_eq!(one(&ingest, "SELECT unread FROM chat WHERE jid IS NOT NULL").await, 1, "the notice isn't unread");
    let page = ingest.store().read(|c| chats::page(c, Folder::Chats, None, 50)).await.expect("a page");
    let row = page.iter().find(|chat| chat.jid.is_some()).expect("the group");
    assert_eq!((row.last_ts_ms, row.shown_ms), (10_000, 20_000), "the row shows the notice's date");

    play(&ingest, &[message(GROUP, BEN, "G2", 30, text("after"))]).await;
    let after = "SELECT m.wa_id = 'G2' FROM chat AS c JOIN message AS m ON m.msg_id = c.last_msg_id WHERE c.jid IS NOT NULL";
    assert_eq!(one(&ingest, after).await, 1);
}