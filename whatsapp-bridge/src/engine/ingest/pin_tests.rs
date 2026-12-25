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
