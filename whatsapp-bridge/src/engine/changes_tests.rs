//! Changes to a message from this PC (D2b): each shows at once, waits in the outbox, ends with
//! WhatsApp's ack or the settings call, and a refusal puts back what was there. Made-up data
//! (SEC-REL-03).

use super::changes::{self, EditRefused, Kind};
use super::ingest::Ingest;
use super::ingest::tests::{BEN, GROUP, ME_PN, event, jid, message, one, play, start, text, time};
use super::outbox_tests::chat_and_places;
use super::store::sql::sql;
use whatsapp_rust::types::events::{Event, ServerAck};

async fn number(ingest: &Ingest, sql: String) -> i64 {
    ingest.store().read(move |c| crate::engine::testing::number(c, &sql)).await.expect("read")
}

async fn run(ingest: &Ingest, sql: &'static str) {
    ingest.write(move |b| sql!(b.c, sql).map(drop)).await.expect("written");
}

/// A chat with Ben: his message B1, and the user's own M1, which WhatsApp has. Their row IDs.
async fn chat_with_ben(ingest: &Ingest) -> (i64, i64, i64) {
    play(ingest, &[message(BEN, BEN, "B1", 10, text("hello")), message(BEN, ME_PN, "M1", 20, text("mine"))]).await;
    run(ingest, "UPDATE message SET ack = 1, ts_ms = CAST(unixepoch('subsec') * 1000 AS INTEGER) WHERE wa_id = 'M1'").await;
    let (chat, _) = chat_and_places(ingest, BEN).await;
    let id = |wa_id: &str| format!("SELECT msg_id FROM message WHERE wa_id = '{wa_id}'");
    (chat, number(ingest, id("B1")).await, number(ingest, id("M1")).await)
}

async fn outbox_id(ingest: &Ingest, kind: Kind) -> i64 {
    number(ingest, format!("SELECT outbox_id FROM outbox WHERE kind = {}", kind as i64)).await
}

/// The library took the change and named it `sent_id`.
async fn written(ingest: &Ingest, kind: Kind, sent_id: Option<&'static str>) {
    let id = outbox_id(ingest, kind).await;
    ingest.write(move |b| changes::written(b, id, sent_id, false)).await.expect("written");
}

async fn ack(ingest: &Ingest, chat: &str, id: &str, error: Option<&str>) {
    let ack = ServerAck::builder().id(id.to_owned()).class("message".into()).from(jid(chat)).timestamp(time(1_800_000_100));
    let ack = match error {
        Some(error) => ack.error(error.to_owned()).build(),
        None => ack.build(),
    };
    play(ingest, &[event(Event::ServerAck(ack))]).await;
}

async fn pending(ingest: &Ingest, msg: i64) -> i64 {
    number(ingest, format!("SELECT {} FROM message AS m WHERE msg_id = {msg}", changes::pending_sql("m"))).await
}

#[tokio::test]
async fn a_reaction_shows_at_once_and_its_ack_ends_it_even_when_the_ack_comes_first() {
    let (_folder, ingest) = start("changes-react").await;
    let (_, ben, _) = chat_with_ben(&ingest).await;
    assert!(ingest.write(move |b| changes::react(b, ben, "👍")).await.expect("stored"));
    let mine = "SELECT count(*) FROM reaction WHERE sender_key = 0 AND emoji = '👍'";
    assert_eq!(one(&ingest, mine).await, 1, "shown at once");
    assert_ne!(pending(&ingest, ben).await, 0);

    // A second one before the first went takes its place: one change, the newest emoji.
    assert!(ingest.write(move |b| changes::react(b, ben, "😂")).await.expect("stored"));
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 4").await, 1);
    assert_eq!(one(&ingest, "SELECT json_extract(payload, '$.emoji') = '😂' FROM outbox WHERE kind = 4").await, 1);

    // Its ack comes before the loop marks it as written.
    ack(&ingest, BEN, "3EB0REACT1", None).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM early_ack").await, 1);
    written(&ingest, Kind::React, Some("3EB0REACT1")).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0, "done");
    assert_eq!(one(&ingest, "SELECT count(*) FROM early_ack").await, 0);
    assert_eq!(pending(&ingest, ben).await, 0);
    assert_eq!(one(&ingest, "SELECT count(*) FROM reaction WHERE sender_key = 0 AND emoji = '😂'").await, 1);
}

#[tokio::test]
async fn a_refused_reaction_puts_the_one_before_back_and_tells_the_app() {
    let (_folder, ingest) = start("changes-react-refused").await;
    let (chat, ben, _) = chat_with_ben(&ingest).await;
    run(&ingest, "INSERT INTO reaction (msg_id, sender_key, emoji, ts_ms) SELECT msg_id, 0, '❤️', 5 FROM message WHERE wa_id = 'B1'").await;
    let before = ingest.store().read(changes::newest_refusal).await.expect("read");
    ingest.write(move |b| changes::react(b, ben, "👍")).await.expect("stored");
    written(&ingest, Kind::React, Some("3EB0REACT2")).await;
    ack(&ingest, BEN, "3EB0REACT2", Some("479")).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM reaction WHERE sender_key = 0 AND emoji = '❤️' AND ts_ms = 5").await, 1, "the old one is back");
    let refused = ingest.store().read(move |c| changes::refusals(c, before)).await.expect("read");
    assert_eq!(refused.iter().map(|r| (r.chat, r.msg, r.kind)).collect::<Vec<_>>(), [(chat, ben, Kind::React.name())]);
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0);
}

#[tokio::test]
async fn an_edit_shows_the_new_words_and_a_refusal_brings_the_old_ones_back() {
    let (_folder, ingest) = start("changes-edit").await;
    let (_, ben, mine) = chat_with_ben(&ingest).await;
    let window = 20 * 60_000;
    assert_eq!(ingest.write(move |b| changes::edit(b, ben, "no", window)).await.expect("stored"), Err(EditRefused::NotEditable), "not the user's");
    assert_eq!(ingest.write(move |b| changes::edit(b, mine, "  ", window)).await.expect("stored"), Err(EditRefused::BadText));
    assert_eq!(ingest.write(move |b| changes::edit(b, mine, "mine, better", window)).await.expect("stored"), Ok(()));
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = 'M1' AND text = 'mine, better' AND edited_ts_ms > 0").await, 1);
    assert_ne!(pending(&ingest, mine).await, 0, "the clock beside Edited");
    written(&ingest, Kind::Edit, Some("3EB0EDIT1")).await;
    ack(&ingest, BEN, "3EB0EDIT1", Some("406")).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = 'M1' AND text = 'mine' AND edited_ts_ms = 0").await, 1, "as it was");

    // Past WhatsApp's window, the core doesn't take one.
    run(&ingest, "UPDATE message SET ts_ms = 1000 WHERE wa_id = 'M1'").await;
    assert_eq!(ingest.write(move |b| changes::edit(b, mine, "late", window)).await.expect("stored"), Err(EditRefused::TooLate));
}

#[tokio::test]
async fn an_edit_of_a_text_that_hasnt_gone_yet_changes_it_in_place() {
    let (_folder, ingest) = start("changes-edit-unsent").await;
    let (chat, _, _) = chat_with_ben(&ingest).await;
    let id = ingest.write(move |b| super::sends::send_text(b, chat, "3EB0WAIT1", "first", None)).await.expect("stored").expect("sent");
    assert_eq!(ingest.write(move |b| changes::edit(b, id, "second", 60_000)).await.expect("stored"), Ok(()));
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = '3EB0WAIT1' AND text = 'second' AND edited_ts_ms = 0").await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 5").await, 0, "no edit goes: the text goes with its words");
}

#[tokio::test]
async fn a_delete_for_everyone_never_looks_done_before_the_ack() {
    let (_folder, ingest) = start("changes-revoke").await;
    let (_, ben, mine) = chat_with_ben(&ingest).await;
    assert!(!ingest.write(move |b| changes::delete_for_everyone(b, ben)).await.expect("stored"), "not the user's, not an admin");
    assert!(ingest.write(move |b| changes::delete_for_everyone(b, mine)).await.expect("stored"));
    let kept = "SELECT count(*) FROM message WHERE wa_id = 'M1' AND revoked = 0 AND text = 'mine'";
    assert_eq!(one(&ingest, kept).await, 1, "still there, Deleting…");
    assert_eq!(pending(&ingest, mine).await & (1 << 2), 1 << 2);
    written(&ingest, Kind::Revoke, Some("3EB0DEL1")).await;
    assert_eq!(one(&ingest, kept).await, 1, "written isn't done");
    ack(&ingest, BEN, "3EB0DEL1", None).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = 'M1' AND revoked = 1 AND text IS NULL").await, 1);
    assert_eq!(pending(&ingest, mine).await, 0);
}

#[tokio::test]
async fn the_users_own_message_is_deleted_for_everyone_only_within_60_hours() {
    let (_folder, ingest) = start("changes-revoke-limit").await;
    let (_, _, mine) = chat_with_ben(&ingest).await;
    // A minute inside the limit (the phone still offered it at 59 h 41 min).
    run(&ingest, "UPDATE message SET ts_ms = CAST(unixepoch('subsec') * 1000 AS INTEGER) - 60 * 3600 * 1000 + 60000 WHERE wa_id = 'M1'").await;
    assert!(ingest.write(move |b| changes::delete_for_everyone(b, mine)).await.expect("stored"), "inside 60 hours");
    run(&ingest, "DELETE FROM outbox").await;
    // A minute past it (the phone no longer offered it at 60 h 45 min).
    run(&ingest, "UPDATE message SET ts_ms = CAST(unixepoch('subsec') * 1000 AS INTEGER) - 60 * 3600 * 1000 - 60000 WHERE wa_id = 'M1'").await;
    assert!(!ingest.write(move |b| changes::delete_for_everyone(b, mine)).await.expect("stored"), "past 60 hours");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 6").await, 0, "nothing asked of WhatsApp");
    assert_eq!(changes::DELETE_FOR_EVERYONE_MS, 216_000_000);
}

#[tokio::test]
async fn a_groups_admin_may_delete_anyones_message_for_everyone() {
    let (_folder, ingest) = start("changes-admin").await;
    play(&ingest, &[message(GROUP, BEN, "G1", 10, text("hello"))]).await;
    let g1 = one(&ingest, "SELECT msg_id FROM message WHERE wa_id = 'G1'").await;
    assert!(!ingest.write(move |b| changes::delete_for_everyone(b, g1)).await.expect("stored"));
    run(&ingest, "INSERT OR REPLACE INTO member (chat_id, person_id, role) SELECT chat_id, 0, 1 FROM chat WHERE jid IS NOT NULL").await;
    assert!(ingest.write(move |b| changes::delete_for_everyone(b, g1)).await.expect("stored"));
    assert_eq!(one(&ingest, "SELECT json_extract(payload, '$.admin') FROM outbox WHERE kind = 6").await, 1);
}

#[tokio::test]
async fn a_delete_for_me_hides_the_message_at_once_and_undo_puts_it_back() {
    let (_folder, ingest) = start("changes-delete-me").await;
    let (_, ben, _) = chat_with_ben(&ingest).await;
    assert!(ingest.write(move |b| changes::delete_for_me(b, ben, 8_000)).await.expect("stored"));
    assert_eq!(one(&ingest, "SELECT deleted_for_me FROM message WHERE wa_id = 'B1'").await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = 'B1' AND text = 'hello'").await, 1, "its words stay for Undo");
    let now = super::ingest::now_ms();
    assert!(ingest.store().read(move |c| changes::due(c, now)).await.expect("read").is_empty(), "the Undo time first");
    assert!(ingest.write(move |b| changes::undo_delete(b, ben, true)).await.expect("stored"));
    assert_eq!(one(&ingest, "SELECT deleted_for_me FROM message WHERE wa_id = 'B1'").await, 0);
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0);

    // Again, and the notice closes: it goes now, and once the settings call is done the words go.
    ingest.write(move |b| changes::delete_for_me(b, ben, 8_000)).await.expect("stored");
    assert!(ingest.write(move |b| changes::undo_delete(b, ben, false)).await.expect("stored"));
    let now = super::ingest::now_ms();
    let due = ingest.store().read(move |c| changes::due(c, now)).await.expect("read");
    assert_eq!(due.iter().map(|d| (d.kind, d.from_me)).collect::<Vec<_>>(), [(Kind::DeleteForMe, false)]);
    written(&ingest, Kind::DeleteForMe, None).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = 'B1' AND deleted_for_me = 1 AND text IS NULL").await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0);
}

#[tokio::test]
async fn a_star_shows_at_once_and_a_give_up_puts_it_back() {
    let (_folder, ingest) = start("changes-star").await;
    let (_, ben, _) = chat_with_ben(&ingest).await;
    assert!(ingest.write(move |b| changes::star(b, ben, true)).await.expect("stored"));
    assert_eq!(one(&ingest, "SELECT starred FROM message WHERE wa_id = 'B1'").await, 1);
    let id = outbox_id(&ingest, Kind::Star).await;
    for _ in 0..super::sends::MOST_TRIES {
        ingest.write(move |b| changes::not_written(b, id, true)).await.expect("noted");
    }
    assert_eq!(one(&ingest, "SELECT starred FROM message WHERE wa_id = 'B1'").await, 0, "given up: as it was");
    assert_eq!(one(&ingest, "SELECT count(*) FROM refusal WHERE kind = 8").await, 1);

    // Offline tries don't count.
    ingest.write(move |b| changes::star(b, ben, true)).await.expect("stored");
    let id = outbox_id(&ingest, Kind::Star).await;
    for _ in 0..40 {
        ingest.write(move |b| changes::not_written(b, id, false)).await.expect("noted");
    }
    assert_eq!(one(&ingest, "SELECT attempts FROM outbox WHERE kind = 8").await, 0);
    written(&ingest, Kind::Star, None).await;
    assert_eq!((one(&ingest, "SELECT starred FROM message WHERE wa_id = 'B1'").await, one(&ingest, "SELECT count(*) FROM outbox").await), (1, 0));
}

#[tokio::test]
async fn a_fifth_pin_unpins_the_oldest_and_the_ack_adds_the_users_notice() {
    let (_folder, ingest) = start("changes-pin").await;
    let mut ids = Vec::new();
    for (n, wa_id) in ["P1", "P2", "P3", "P4", "P5"].into_iter().enumerate() {
        play(&ingest, &[message(BEN, BEN, wa_id, 10 + i64::try_from(n).expect("n"), text("pin me"))]).await;
        ids.push(number(&ingest, format!("SELECT msg_id FROM message WHERE wa_id = '{wa_id}'")).await);
    }
    for &id in ids.iter().take(4) {
        assert!(ingest.write(move |b| changes::pin(b, id, 604_800)).await.expect("stored"));
        // Pins of the same millisecond would have no order.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let pinned = "SELECT count(*) FROM pin WHERE pinned = 1";
    assert_eq!(one(&ingest, pinned).await, 4);
    let fifth = ids[4];
    assert!(ingest.write(move |b| changes::pin(b, fifth, 86_400)).await.expect("stored"));
    assert_eq!(one(&ingest, pinned).await, 4, "still four");
    assert_eq!(number(&ingest, format!("SELECT pinned FROM pin WHERE msg_id = {}", ids[0])).await, 0, "the oldest went");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 10").await, 1, "its unpin goes too");

    let chat = one(&ingest, "SELECT chat_id FROM message WHERE wa_id = 'P1'").await;
    let pins = ingest.store().read(move |c| super::query::messages::pins(c, chat, super::ingest::now_ms())).await.expect("read");
    assert_eq!(pins.iter().map(|p| p.message.row.id).collect::<Vec<_>>(), [ids[4], ids[3], ids[2], ids[1]], "newest first");

    let id = number(&ingest, format!("SELECT outbox_id FROM outbox WHERE kind = 9 AND msg_id = {fifth}")).await;
    ingest.write(move |b| changes::written(b, id, Some("3EB0PIN4"), false)).await.expect("written");
    ack(&ingest, BEN, "3EB0PIN4", None).await;
    let notice = "SELECT count(*) FROM message WHERE wa_id = '3EB0PIN4' AND sender_key = 0 AND kind = 16 AND json_extract(details, '$.type') = 'pinned'";
    assert_eq!(one(&ingest, notice).await, 1, "You pinned a message");
}

#[tokio::test]
async fn a_pin_from_the_phone_lasts_its_time_and_an_older_unpin_changes_nothing() {
    use whatsapp_rust::buffa::MessageField;
    use whatsapp_rust::waproto::whatsapp as wa;
    /// `from_me`: the message is the pin's sender's own.
    fn pin(id: &str, from_me: bool, pinned: bool, at_ms: i64, seconds: Option<u32>) -> wa::Message {
        use wa::message::pin_in_chat_message::Type;
        wa::Message {
            pin_in_chat_message: MessageField::some(wa::message::PinInChatMessage {
                key: MessageField::some(wa::MessageKey { id: Some(id.into()), from_me: Some(from_me), ..Default::default() }),
                r#type: Some(if pinned { Type::PIN_FOR_ALL } else { Type::UNPIN_FOR_ALL }),
                sender_timestamp_ms: Some(at_ms),
                ..Default::default()
            }),
            message_context_info: MessageField::some(wa::MessageContextInfo { message_add_on_duration_in_secs: seconds, ..Default::default() }),
            ..Default::default()
        }
    }
    let (_folder, ingest) = start("changes-pin-phone").await;
    play(&ingest, &[message(BEN, BEN, "B1", 10, text("hello")), message(BEN, ME_PN, "X1", 20, pin("B1", false, true, 20_000, Some(86_400)))]).await;
    assert_eq!(one(&ingest, "SELECT ends_ms - ts_ms FROM pin WHERE pinned = 1").await, 86_400_000);
    assert_eq!(one(&ingest, "SELECT pinned_by FROM pin").await, 0, "the user's, from the phone");
    play(&ingest, &[message(BEN, BEN, "X2", 15, pin("B1", true, false, 15_000, None))]).await;
    assert_eq!(one(&ingest, "SELECT pinned FROM pin").await, 1, "older: nothing changes");
    play(&ingest, &[message(BEN, BEN, "X3", 30, pin("B1", true, false, 30_000, None))]).await;
    assert_eq!(one(&ingest, "SELECT pinned FROM pin").await, 0);
    assert_eq!(one(&ingest, "SELECT count(*) FROM pin").await, 1, "one message, pinned and unpinned");
    // "Always": the phone sends 0 seconds (D2b test), and the pin never ends; the user's own Always too.
    play(&ingest, &[message(BEN, BEN, "X4", 40, pin("B1", true, true, 40_000, Some(0)))]).await;
    assert_eq!(one(&ingest, "SELECT pinned FROM pin").await, 1);
    assert_eq!(number(&ingest, "SELECT ends_ms FROM pin".to_owned()).await, changes::NEVER_ENDS_MS, "Always never ends");
    let chat = one(&ingest, "SELECT chat_id FROM message WHERE wa_id = 'B1'").await;
    let later = super::ingest::now_ms() + 400 * 86_400_000;
    let pins = ingest.store().read(move |c| super::query::messages::pins(c, chat, later)).await.expect("read");
    assert_eq!(pins.len(), 1, "still there a year on");
    let b1 = one(&ingest, "SELECT msg_id FROM message WHERE wa_id = 'B1'").await;
    play(&ingest, &[message(BEN, BEN, "X5", 50, pin("B1", true, false, 50_000, None))]).await;
    assert!(ingest.write(move |b| changes::pin(b, b1, changes::ALWAYS_PIN_S)).await.expect("stored"));
    assert_eq!(number(&ingest, "SELECT ends_ms FROM pin".to_owned()).await, changes::NEVER_ENDS_MS, "the user's Always");
    let queued = "SELECT count(*) FROM outbox WHERE kind = 9 AND json_extract(CAST(payload AS TEXT), '$.durationS') = 0";
    assert_eq!(one(&ingest, queued).await, 1, "it goes as 0 seconds");}

async fn pins_now(ingest: &Ingest, chat: i64) -> Vec<super::query::messages::Pinned> {
    ingest.store().read(move |c| super::query::messages::pins(c, chat, super::ingest::now_ms())).await.expect("read")
}

/// The phone pins a whole album by its header, which the store keeps only by its ID (joined-build test:
/// such pins showed nowhere). They show with the album's photos and videos; the user's own pin of a whole
/// album is its header's too, made from one of its photos, and goes without waiting for the header.
#[tokio::test]
async fn a_whole_album_is_pinned_by_its_header() {
    use whatsapp_rust::buffa::MessageField;
    use whatsapp_rust::waproto::whatsapp as wa;
    fn item(album: &str, video: bool) -> wa::Message {
        let media = if video {
            wa::Message { video_message: MessageField::some(wa::message::VideoMessage { direct_path: Some("/v/made-up".into()), ..Default::default() }), ..Default::default() }
        } else {
            wa::Message { image_message: MessageField::some(wa::message::ImageMessage { direct_path: Some("/i/made-up".into()), ..Default::default() }), ..Default::default() }
        };
        let association = wa::MessageAssociation {
            association_type: Some(wa::message_association::AssociationType::MEDIA_ALBUM),
            parent_message_key: MessageField::some(wa::MessageKey { id: Some(album.into()), from_me: Some(false), ..Default::default() }),
            ..Default::default()
        };
        wa::Message {
            associated_child_message: MessageField::some(wa::message::FutureProofMessage { message: MessageField::some(media) }),
            message_context_info: MessageField::some(wa::MessageContextInfo { message_association: MessageField::some(association), ..Default::default() }),
            ..Default::default()
        }
    }
    fn pin(id: &str, at_ms: i64) -> wa::Message {
        wa::Message {
            pin_in_chat_message: MessageField::some(wa::message::PinInChatMessage {
                key: MessageField::some(wa::MessageKey { id: Some(id.into()), from_me: Some(false), ..Default::default() }),
                r#type: Some(wa::message::pin_in_chat_message::Type::PIN_FOR_ALL),
                sender_timestamp_ms: Some(at_ms),
                ..Default::default()
            }),
            // Always (0 seconds): the made-up times are long past, and a pin for a day would have ended.
            message_context_info: MessageField::some(wa::MessageContextInfo { message_add_on_duration_in_secs: Some(0), ..Default::default() }),
            ..Default::default()
        }
    }
    let (_folder, ingest) = start("changes-pin-album").await;
    play(&ingest, &[
        message(BEN, BEN, "A1", 10, item("ALB1", false)),
        message(BEN, BEN, "A2", 11, item("ALB1", true)),
        message(BEN, BEN, "S1", 12, text("alone")),
    ])
    .await;
    let id = |wa_id: &str| format!("SELECT msg_id FROM message WHERE wa_id = '{wa_id}'");
    let (a1, a2, s1) = (number(&ingest, id("A1")).await, number(&ingest, id("A2")).await, number(&ingest, id("S1")).await);
    let chat = one(&ingest, "SELECT chat_id FROM message WHERE wa_id = 'A1'").await;

    // From the phone: the whole album, and a message this PC hasn't, which stays hidden.
    play(&ingest, &[message(BEN, ME_PN, "X1", 20, pin("ALB1", 20_000)), message(BEN, ME_PN, "X2", 21, pin("NOTHERE", 21_000))]).await;
    let shown = pins_now(&ingest, chat).await;
    let grid = shown.first().expect("the album's pin");
    assert_eq!(shown.len(), 1, "only the album");
    assert_eq!(grid.message.row.kind, 0, "its header, kept by its ID");
    assert_eq!(grid.album.iter().map(|item| (item.id, item.kind)).collect::<Vec<_>>(), [(a1, 2), (a2, 3)], "a photo and a video, oldest first");
    let header = grid.message.row.id;

    // One photo of it too: two pins, as on the phone.
    assert!(ingest.write(move |b| changes::pin(b, a1, 604_800)).await.expect("stored"));
    assert_eq!(pins_now(&ingest, chat).await.iter().map(|pin| (pin.message.row.id, pin.album.len())).collect::<Vec<_>>(), [(a1, 0), (header, 2)]);

    // The user unpins the album, and pins it again from one of its photos: the header again.
    assert!(ingest.write(move |b| changes::unpin(b, header)).await.expect("stored"));
    assert_eq!(pins_now(&ingest, chat).await.len(), 1, "the photo's pin stays");
    assert!(ingest.write(move |b| changes::pin_album(b, a2, 604_800)).await.expect("stored"));
    assert_eq!(number(&ingest, format!("SELECT pinned FROM pin WHERE msg_id = {header}")).await, 1);
    let now = super::ingest::now_ms();
    let due = ingest.store().read(move |c| changes::due(c, now)).await.expect("read");
    assert!(due.iter().any(|change| change.msg_id == header), "the header's changes go at once: WhatsApp has the album");
    assert!(!ingest.write(move |b| changes::pin_album(b, s1, 604_800)).await.expect("stored"), "a message of no album");

    // d9 retest: a reaction to the whole grid is its header's too, and every item shows it; a reply to
    // the grid quotes the header, and says the album's photos and videos with the first one's place.
    assert!(ingest.write(move |b| changes::react_album(b, a2, "x")).await.expect("stored"));
    assert_eq!(number(&ingest, format!("SELECT count(*) FROM reaction WHERE msg_id = {header} AND sender_key = 0 AND emoji = 'x'")).await, 1);
    assert!(!ingest.write(move |b| changes::react_album(b, s1, "x")).await.expect("stored"), "a message of no album");
    ingest
        .write(move |b| {
            sql!(
                b.c,
                "UPDATE message SET quoted_wa_id = 'ALB1', quoted_sender_key = (SELECT sender_key FROM message WHERE msg_id = ?), quoted_kind = 0 WHERE msg_id = ?",
                a1,
                s1,
            )?;
            Ok(())
        })
        .await
        .expect("stored");
    let page = ingest.store().read(move |c| super::query::messages::page(c, chat, super::query::messages::Part::Newest, 50)).await.expect("read");
    let of = |id: i64| page.messages.iter().find(|message| message.row.id == id).expect("on the page");
    for item in [a1, a2] {
        assert_eq!(of(item).album_reactions.iter().map(|reaction| reaction.emoji.as_str()).collect::<Vec<_>>(), ["x"], "the grid's reaction");
        assert!(of(item).reactions.is_empty(), "not the item's own");
    }
    let reply = of(s1);
    let quote = reply.quote.as_ref().expect("a quote");
    assert_eq!((quote.kind, quote.msg_id), (Some(2), Some(a1)), "a photo's icon, and the first item's place");
    assert_eq!(reply.quoted_album, Some(super::query::messages::QuotedAlbum { photos: 1, videos: 1 }));
}

#[tokio::test]
async fn a_change_to_the_users_message_waits_for_it_and_one_to_a_failed_one_goes_back() {
    let (_folder, ingest) = start("changes-wait").await;
    let (chat, _, _) = chat_with_ben(&ingest).await;
    let id = ingest.write(move |b| super::sends::send_text(b, chat, "3EB0WAIT2", "hi", None)).await.expect("stored").expect("sent");
    ingest.write(move |b| changes::react(b, id, "👍")).await.expect("stored");
    let now = super::ingest::now_ms();
    assert!(ingest.store().read(move |c| changes::due(c, now)).await.expect("read").is_empty(), "the text first");
    run(&ingest, "UPDATE message SET send_error = -1 WHERE wa_id = '3EB0WAIT2'").await;
    assert!(ingest.store().read(changes::any_dead).await.expect("read"));
    ingest.write(changes::drop_dead).await.expect("dropped");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 4").await, 0);
    assert_eq!(one(&ingest, "SELECT count(*) FROM reaction WHERE sender_key = 0 AND emoji = '👍'").await, 0, "put back");
}

#[tokio::test]
async fn a_read_receipt_for_an_edit_counts_for_the_edited_message() {
    let (_folder, ingest) = start("changes-edit-read").await;
    let (chat, _, mine) = chat_with_ben(&ingest).await;
    assert_eq!(ingest.write(move |b| changes::edit(b, mine, "mine, better", 20 * 60_000)).await.expect("stored"), Ok(()));
    written(&ingest, Kind::Edit, Some("3EB0EDIT2")).await;
    ack(&ingest, BEN, "3EB0EDIT2", None).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = 'M1' AND json_extract(details, '$.edit_id') = '3EB0EDIT2'").await, 1);

    // Ben reads the chat after the edit: his receipt answers the edit's ID (d9 retest).
    let ben = number(&ingest, format!("SELECT person_id FROM chat WHERE chat_id = {chat}")).await;
    let read = super::ingest::receipts::READ;
    ingest.write(move |b| super::ingest::receipts::received(b, chat, "3EB0EDIT2", ben, read, 1_000)).await.expect("stored");
    assert_eq!(one(&ingest, "SELECT ack FROM message WHERE wa_id = 'M1'").await, read, "blue, as on the phone");
    assert_eq!(one(&ingest, "SELECT count(*) FROM receipt").await, 1, "Message info has the reader");
}

/// A group where only admins may change its settings: no pin for a member who isn't one, as on the phone
/// (Ashish, 30 Dec: "No it doesn't" offer Pin there). An admin may; so may anyone once it opens again.
#[tokio::test]
async fn only_admins_pin_where_only_admins_change_the_settings() {
    let (_folder, ingest) = start("changes-pin-admins").await;
    play(&ingest, &[message(GROUP, BEN, "G1", 10, text("pin me"))]).await;
    let (chat, g1) = (one(&ingest, "SELECT chat_id FROM message WHERE wa_id = 'G1'").await, one(&ingest, "SELECT msg_id FROM message WHERE wa_id = 'G1'").await);
    let may = |ingest: &Ingest| {
        let store = ingest.store().clone();
        async move { store.read(move |c| changes::can_pin(c, chat)).await.expect("read") }
    };
    run(&ingest, "UPDATE chat SET admins_settings = 1 WHERE kind = 1").await;
    assert!(!may(&ingest).await, "a member only");
    assert!(!ingest.write(move |b| changes::pin(b, g1, 604_800)).await.expect("asked"), "refused");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox").await, 0, "nothing goes");

    run(&ingest, "INSERT OR REPLACE INTO member (chat_id, person_id, role) SELECT chat_id, 0, 1 FROM chat WHERE kind = 1").await;
    assert!(may(&ingest).await, "an admin");
    run(&ingest, "UPDATE member SET role = 0 WHERE person_id = 0").await;
    run(&ingest, "UPDATE chat SET admins_settings = 0 WHERE kind = 1").await;
    assert!(may(&ingest).await, "everyone again");
}