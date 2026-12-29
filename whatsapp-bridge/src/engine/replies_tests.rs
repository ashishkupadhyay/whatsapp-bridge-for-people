//! Replies and the drafts the chat list shows (plan-09 stage D2). Made-up people and words only.

use super::batch;
use super::ingest::Ingest;
use super::ingest::tests::{BEN, GROUP, ME_PN, message, play, start, text};
use super::outbox_tests::chat_and_places;
use super::query::chats;
use super::replies;
use super::sends;
use super::store::StoreError;
use super::store::sql::sql;
use whatsapp_rust::buffa::MessageField;
use whatsapp_rust::waproto::whatsapp as wa;

const NOW: i64 = 1_800_000_000_000;

async fn at<T: Send + 'static>(ingest: &Ingest, now_ms: i64, work: impl FnOnce(&mut batch::Batch) -> Result<T, StoreError> + Send + 'static) -> T {
    batch::write(ingest.store(), now_ms, work).await.expect("stored").0
}

async fn number(ingest: &Ingest, sql: String) -> i64 {
    ingest.store().read(move |c| crate::engine::testing::number(c, &sql)).await.expect("read")
}

async fn msg(ingest: &Ingest, wa_id: &str) -> i64 {
    number(ingest, format!("SELECT msg_id FROM message WHERE wa_id = '{wa_id}'")).await
}

async fn row(ingest: &Ingest, chat: i64) -> chats::Chat {
    ingest.store().read(move |c| chats::by_id(c, chat)).await.expect("read").expect("a chat")
}

async fn draft(ingest: &Ingest, chat: i64) -> Option<sends::Draft> {
    ingest.store().read(move |c| sends::draft(c, chat)).await.expect("read")
}

async fn quoted(ingest: &Ingest, msg_id: i64) -> Option<replies::Quoted> {
    ingest.store().read(move |c| replies::quoted(c, msg_id)).await.expect("read")
}

/// A chat with Ben, who wrote twice, and a group: their chat IDs.
async fn two_chats(ingest: &Ingest) -> (i64, i64) {
    play(ingest, &[message(BEN, BEN, "B1", 10, text("hi")), message(BEN, BEN, "B2", 11, text("there?")), message(GROUP, BEN, "G1", 12, text("all"))]).await;
    (chat_and_places(ingest, BEN).await.0, chat_and_places(ingest, GROUP).await.0)
}

#[tokio::test]
async fn the_list_shows_a_draft_from_when_the_user_left_the_chat() {
    let (_folder, ingest) = start("draft-listed").await;
    let (ben, _) = two_chats(&ingest).await;
    assert_eq!(row(&ingest, ben).await.last_ts_ms, 11_000);
    at(&ingest, NOW, move |b| sends::save_draft(b, ben, "made up", None, false)).await;
    let typing = row(&ingest, ben).await;
    assert_eq!((typing.draft, typing.last_ts_ms), (None, 11_000), "while typing the row stays as it was");
    at(&ingest, NOW + 5, move |b| sends::save_draft(b, ben, "made up\nmore", None, true)).await;
    let left = row(&ingest, ben).await;
    assert_eq!(left.draft, Some(("made up\nmore".to_owned(), NOW + 5)), "left: \"Draft:\" with its time");
    assert_eq!(left.last_ts_ms, NOW + 5, "and the row takes its place by it");
    at(&ingest, NOW + 9, move |b| sends::save_draft(b, ben, "made", None, false)).await;
    assert_eq!(row(&ingest, ben).await.draft, Some(("made up\nmore".to_owned(), NOW + 5)), "back in the chat, typing doesn't move it");
    at(&ingest, NOW + 10, move |b| sends::save_draft(b, ben, "", None, false)).await;
    assert_eq!(draft(&ingest, ben).await, None, "the box is empty");
    assert!(row(&ingest, ben).await.draft.is_some(), "the list keeps its line until the user leaves");
    at(&ingest, NOW + 11, move |b| sends::save_draft(b, ben, "", None, true)).await;
    let gone = row(&ingest, ben).await;
    assert_eq!((gone.draft, gone.last_ts_ms), (None, 11_000), "left empty: the newest message again");
}

#[tokio::test]
async fn sending_takes_the_draft_off_the_list() {
    let (_folder, ingest) = start("draft-sent").await;
    let (ben, _) = two_chats(&ingest).await;
    at(&ingest, NOW, move |b| sends::save_draft(b, ben, "made up", None, true)).await;
    at(&ingest, NOW + 20, move |b| sends::send_text(b, ben, "3EB0DRAFT1", "made up", None)).await.expect("stored");
    let sent = row(&ingest, ben).await;
    assert_eq!((sent.draft, sent.last_ts_ms), (None, NOW + 20));
    assert_eq!(draft(&ingest, ben).await, None);
}

#[tokio::test]
async fn a_draft_keeps_the_message_it_answers_and_forgets_one_that_went() {
    let (_folder, ingest) = start("draft-reply").await;
    let (ben, group) = two_chats(&ingest).await;
    let (b2, g1) = (msg(&ingest, "B2").await, msg(&ingest, "G1").await);
    at(&ingest, NOW, move |b| sends::save_draft(b, ben, "", Some(b2), false)).await;
    assert_eq!(draft(&ingest, ben).await, Some(sends::Draft { text: String::new(), quoted: Some(b2) }), "the bar alone is a draft");
    at(&ingest, NOW, move |b| sends::save_draft(b, ben, "made up", Some(g1), false)).await;
    assert_eq!(draft(&ingest, ben).await.and_then(|d| d.quoted), None, "a message of another chat isn't answered here");
    at(&ingest, NOW, move |b| sql!(b.c, "UPDATE message SET deleted_for_me = 1 WHERE msg_id = ?", b2)).await;
    at(&ingest, NOW, move |b| sends::save_draft(b, ben, "made up", Some(b2), false)).await;
    assert_eq!(draft(&ingest, ben).await.and_then(|d| d.quoted), None, "a deleted one neither");
    at(&ingest, NOW, move |b| sends::save_draft(b, group, "made up", Some(g1), true)).await;
    assert_eq!(draft(&ingest, group).await.and_then(|d| d.quoted), Some(g1));
}

#[tokio::test]
async fn a_reply_in_a_group_names_the_sender_and_carries_a_copy() {
    let (_folder, ingest) = start("reply-group").await;
    let (_, group) = two_chats(&ingest).await;
    let g1 = msg(&ingest, "G1").await;
    let id = at(&ingest, NOW, move |b| sends::send_text(b, group, "3EB0RE1", "made up", Some(g1))).await.expect("stored");
    assert_eq!(number(&ingest, format!("SELECT quoted_wa_id = 'G1' AND quoted_preview = 'all' FROM message WHERE msg_id = {id}")).await, 1, "shown as a received reply is");
    let quote = quoted(&ingest, id).await.expect("a reply");
    assert_eq!((quote.wa_id.as_str(), quote.participant.as_deref(), quote.kind, quote.text.as_deref()), ("G1", Some(BEN), 1, Some("all")));
    let context = replies::context_info(&quote);
    assert_eq!(context.stanza_id.as_deref(), Some("G1"));
    assert_eq!(context.participant.as_deref(), Some(BEN));
    assert_eq!(context.quoted_message.as_option().and_then(|m| m.conversation.as_deref()), Some("all"));
    let due = ingest.store().read(move |c| sends::due(c, NOW)).await.expect("read");
    assert_eq!(due[0].msg_id, id, "the sending loop finds the quote by the message");
}

#[tokio::test]
async fn a_reply_to_the_users_own_message_names_the_user() {
    let (_folder, ingest) = start("reply-own").await;
    let (ben, _) = two_chats(&ingest).await;
    at(&ingest, NOW, |b| sql!(b.c, "UPDATE person SET pn = ? WHERE person_id = 0", ME_PN)).await;
    let lid = number(&ingest, "SELECT lid IS NOT NULL FROM person WHERE person_id = 0".into()).await;
    let own = at(&ingest, NOW, move |b| sends::send_text(b, ben, "3EB0OWN1", "made up", None)).await.expect("stored");
    let id = at(&ingest, NOW + 1, move |b| sends::send_text(b, ben, "3EB0OWN2", "again", Some(own))).await.expect("stored");
    let quote = quoted(&ingest, id).await.expect("a reply");
    assert_eq!((quote.wa_id.as_str(), quote.text.as_deref()), ("3EB0OWN1", Some("made up")));
    // The user's own ID, the LID first, as the chats are addressed (`sends::due`).
    let me = if lid == 1 { quote.participant.as_deref().is_some_and(|id| id.ends_with("@lid")) } else { quote.participant.as_deref() == Some(ME_PN) };
    assert!(me, "the user's own ID: {:?}", quote.participant);
}

#[tokio::test]
async fn a_reply_to_a_photo_carries_its_caption_thumbnail_and_keys() {
    let (_folder, ingest) = start("reply-photo").await;
    let (ben, _) = two_chats(&ingest).await;
    let photo = wa::Message {
        image_message: MessageField::some(wa::message::ImageMessage {
            mimetype: Some("image/jpeg".into()),
            caption: Some("made up".into()),
            direct_path: Some("/v/t62/made-up".into()),
            media_key: Some(vec![7; 32]),
            file_sha256: Some(vec![8; 32]),
            file_enc_sha256: Some(vec![9; 32]),
            jpeg_thumbnail: Some(vec![1, 2, 3]),
            width: Some(640),
            height: Some(480),
            ..Default::default()
        }),
        ..Default::default()
    };
    play(&ingest, &[message(BEN, BEN, "P1", 13, photo)]).await;
    let p1 = msg(&ingest, "P1").await;
    let id = at(&ingest, NOW, move |b| sends::send_text(b, ben, "3EB0PIC1", "nice", Some(p1))).await.expect("stored");
    let quote = quoted(&ingest, id).await.expect("a reply");
    let context = replies::context_info(&quote);
    let image = context.quoted_message.as_option().and_then(|m| m.image_message.as_option()).expect("a photo");
    assert_eq!(image.caption.as_deref(), Some("made up"));
    assert_eq!(image.jpeg_thumbnail.as_deref(), Some(&[1, 2, 3][..]));
    assert_eq!(image.direct_path.as_deref(), Some("/v/t62/made-up"));
    assert_eq!(image.media_key.as_deref(), Some(&[7; 32][..]));
    assert_eq!((image.width, image.height), (Some(640), Some(480)));
}

#[tokio::test]
async fn a_message_that_went_meanwhile_leaves_the_text_without_a_quote() {
    let (_folder, ingest) = start("reply-gone").await;
    let (ben, _) = two_chats(&ingest).await;
    let b1 = msg(&ingest, "B1").await;
    at(&ingest, NOW, move |b| sql!(b.c, "UPDATE message SET revoked = 1 WHERE msg_id = ?", b1)).await;
    let id = at(&ingest, NOW, move |b| sends::send_text(b, ben, "3EB0GONE1", "made up", Some(b1))).await.expect("stored");
    assert!(quoted(&ingest, id).await.is_none());
    assert_eq!(number(&ingest, format!("SELECT quoted_wa_id IS NULL FROM message WHERE msg_id = {id}")).await, 1);
}

#[tokio::test]
async fn at_start_a_draft_typed_before_people_closed_shows_in_the_list() {
    let (_folder, ingest) = start("draft-at-start").await;
    let (ben, group) = two_chats(&ingest).await;
    at(&ingest, NOW, move |b| sends::save_draft(b, ben, "made up", None, false)).await;
    at(&ingest, NOW + 1, move |b| sends::save_draft(b, group, "made up", None, true)).await;
    at(&ingest, NOW + 2, move |b| sends::save_draft(b, group, "", None, false)).await;
    at(&ingest, NOW + 3, sends::list_left_drafts).await;
    assert_eq!(row(&ingest, ben).await.draft, Some(("made up".to_owned(), NOW)), "from when it was typed");
    assert_eq!(row(&ingest, group).await.draft, None, "emptied, then closed");
    assert_eq!(number(&ingest, "SELECT count(*) FROM draft".into()).await, 1);
    let next_rev = "SELECT value FROM meta WHERE key = 'next_rev'".to_owned();
    let before = number(&ingest, next_rev.clone()).await;
    at(&ingest, NOW + 4, sends::list_left_drafts).await;
    assert_eq!(number(&ingest, next_rev).await, before, "the next start has nothing to do: no revision");
}

#[tokio::test]
async fn a_reply_to_a_message_with_a_mention_carries_whom_it_mentions() {
    let (_folder, ingest) = start("reply-mention").await;
    let (_, group) = two_chats(&ingest).await;
    let digits = BEN.split('@').next().expect("digits").to_owned();
    let mentioning = wa::Message {
        extended_text_message: MessageField::some(wa::message::ExtendedTextMessage {
            text: Some(format!("@{digits} made up")),
            context_info: MessageField::some(wa::ContextInfo { mentioned_jid: vec![BEN.into()], non_jid_mentions: Some(1), ..Default::default() }),
            ..Default::default()
        }),
        ..Default::default()
    };
    play(&ingest, &[message(GROUP, BEN, "M1", 14, mentioning)]).await;
    let m1 = msg(&ingest, "M1").await;
    let id = at(&ingest, NOW, move |b| sends::send_text(b, group, "3EB0MEN1", "yes", Some(m1))).await.expect("stored");
    let quote = quoted(&ingest, id).await.expect("a reply");
    assert_eq!((quote.mentions.as_slice(), quote.everyone), (&[BEN.to_owned()][..], true));
    let context = replies::context_info(&quote);
    let copy = context.quoted_message.as_option().and_then(|m| m.extended_text_message.as_option()).expect("an extended text");
    assert_eq!(copy.text.as_deref(), Some(format!("@{digits} made up").as_str()));
    let mentioned = copy.context_info.as_option().expect("its mentions");
    assert_eq!((mentioned.mentioned_jid.as_slice(), mentioned.non_jid_mentions), (&[BEN.to_owned()][..], Some(1)), "the phone names them only with these");
    // The quote in the chat: the message itself, so its mention shows as a name.
    let page = ingest.store().read(move |c| super::query::messages::page(c, group, super::query::messages::Part::Newest, 10)).await.expect("read");
    let reply = page.messages.iter().find(|m| m.row.id == id).expect("the reply");
    let shown = reply.quote.as_ref().expect("a quote");
    assert_eq!((shown.msg_id, shown.has_thumbnail), (Some(m1), Some(false)));
    let quoted_at = page.messages.iter().find(|m| m.row.id == m1).map(|m| m.row.ts_ms);
    assert_eq!(shown.ts_ms, quoted_at, "its place, for a click on the quote");
    let named = ingest.store().read(move |c| super::query::mentions::named(c, &page.messages)).await.expect("read");
    assert!(named.mentioned(&digits).is_some(), "the quote's mention is named");
}
/// d9 retest: a reply to a grid quotes the whole album, by its header's ID, as the phone does: the copy
/// is the album message with its counts, and the chat shows "2 photos, 1 video" from the album's items.
#[tokio::test]
async fn a_reply_to_a_grid_answers_the_whole_album() {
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
    let (_folder, ingest) = start("reply-grid").await;
    let (_, group) = two_chats(&ingest).await;
    play(&ingest, &[
        message(GROUP, BEN, "A1", 20, item("ALB1", false)),
        message(GROUP, BEN, "A2", 21, item("ALB1", false)),
        message(GROUP, BEN, "A3", 22, item("ALB1", true)),
        message(GROUP, BEN, "L1", 23, item("ALB2", false)),
    ])
    .await;
    let (a2, l1) = (msg(&ingest, "A2").await, msg(&ingest, "L1").await);
    let id = at(&ingest, NOW, move |b| sends::send_text(b, group, "3EB0GRID1", "made up", Some(a2))).await.expect("stored");
    assert_eq!(number(&ingest, format!("SELECT quoted_wa_id = 'ALB1' AND quoted_kind = 0 AND quoted_preview IS NULL FROM message WHERE msg_id = {id}")).await, 1);
    let quote = quoted(&ingest, id).await.expect("a reply");
    assert_eq!((quote.wa_id.as_str(), quote.participant.as_deref(), quote.album), ("ALB1", Some(BEN), Some((2, 1))));
    let context = replies::context_info(&quote);
    assert_eq!(context.stanza_id.as_deref(), Some("ALB1"));
    // As every reply from the phone (d10 test of 2026-12-29): the user chose the message answered.
    assert_eq!(context.quoted_type, Some(wa::context_info::QuotedType::EXPLICIT));
    let album = context.quoted_message.as_option().and_then(|m| m.album_message.as_option()).expect("the album message");
    assert_eq!((album.expected_image_count, album.expected_video_count), (Some(2), Some(1)));
    let page = ingest.store().read(move |c| super::query::messages::page(c, group, super::query::messages::Part::Newest, 20)).await.expect("read");
    let shown = page.messages.iter().find(|m| m.row.id == id).and_then(|m| m.quote.as_ref()).expect("a quote");
    let counts = page.messages.iter().find(|m| m.row.id == id).and_then(|m| m.quoted_album.as_ref()).map(|a| (a.photos, a.videos));
    assert_eq!((shown.kind, counts), (Some(2), Some((2, 1))), "the grid's photos and videos");
    // The only item of its album left in the chat isn't a grid: a reply quotes it alone.
    let alone = at(&ingest, NOW + 1, move |b| sends::send_text(b, group, "3EB0GRID2", "made up", Some(l1))).await.expect("stored");
    assert_eq!(number(&ingest, format!("SELECT quoted_wa_id = 'L1' AND quoted_kind = 2 FROM message WHERE msg_id = {alone}")).await, 1);
}