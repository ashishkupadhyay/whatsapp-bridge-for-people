//! Forwarding, in the store (plan-09 D5c). The people and messages are made up (SEC-REL-03).

use super::batch;
use super::forward::{self, NotForwarded};
use super::ingest::Ingest;
use super::ingest::tests::{ANA, BEN, GROUP, message, play, start, text};
use super::outbox_tests::chat_and_places;
use super::sends::{self, Refused};
use super::store::StoreError;
use super::store::sql::sql;
use super::{outgoing, testing};
use whatsapp_rust::buffa::MessageField;
use whatsapp_rust::waproto::whatsapp as wa;

const NOW: i64 = 1_800_000_000_000;

/// A minute before `NOW`, in seconds: a file sent then is still on the media server.
const FRESH_S: i64 = NOW / 1000 - 60;

/// A key made an hour before `NOW`, in seconds.
const KEY_S: i64 = NOW / 1000 - 3600;

/// Eight days before `NOW`, in seconds: past the week after which a file goes up again.
const STALE_S: i64 = NOW / 1000 - 8 * 24 * 3600;

type Forwarded = Result<Vec<(i64, Result<i64, Refused>)>, NotForwarded>;

async fn at<T: Send + 'static>(ingest: &Ingest, work: impl FnOnce(&mut batch::Batch) -> Result<T, StoreError> + Send + 'static) -> T {
    batch::write(ingest.store(), NOW, work).await.expect("stored").0
}

async fn number(ingest: &Ingest, sql: String) -> i64 {
    ingest.store().read(move |c| testing::number(c, &sql)).await.expect("read")
}

async fn forward(ingest: &Ingest, msg: i64, chats: &[i64]) -> Forwarded {
    let chats = chats.to_vec();
    let ids: Vec<String> = (0..chats.len()).map(|n| format!("3EB0FW{n}")).collect();
    at(ingest, move |b| forward::forward(b, msg, &chats, &ids)).await
}

async fn msg_id(ingest: &Ingest, wa_id: &str) -> i64 {
    number(ingest, format!("SELECT msg_id FROM message WHERE wa_id = '{wa_id}'")).await
}

fn photo(path: &str) -> wa::Message {
    wa::Message {
        image_message: MessageField::some(wa::message::ImageMessage {
            direct_path: Some(path.into()),
            media_key: Some(vec![7; 32]),
            file_sha256: Some(vec![1; 32]),
            file_enc_sha256: Some(vec![2; 32]),
            file_length: Some(1234),
            mimetype: Some("image/jpeg".into()),
            caption: Some("made up".into()),
            jpeg_thumbnail: Some(vec![1, 2, 3]),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Chats with Ana and Ben and a group, each with a message from Ben or Ana: their chat IDs.
async fn three_chats(ingest: &Ingest) -> (i64, i64, i64) {
    play(
        ingest,
        &[
            message(ANA, ANA, "A1", 10, text("hello")),
            message(BEN, BEN, "B1", 11, text("made up words")),
            message(GROUP, BEN, "G1", 12, text("all")),
        ],
    )
    .await;
    (chat_and_places(ingest, ANA).await.0, chat_and_places(ingest, BEN).await.0, chat_and_places(ingest, GROUP).await.0)
}

#[tokio::test]
async fn a_text_goes_to_each_chat_as_a_forwarded_message_of_its_own() {
    let (_folder, ingest) = start("forward-text").await;
    let (ana, _, group) = three_chats(&ingest).await;
    let source = msg_id(&ingest, "B1").await;
    let unread = number(&ingest, format!("SELECT unread FROM chat WHERE chat_id = {ana}")).await;

    let sent = forward(&ingest, source, &[ana, group]).await.expect("forwarded");
    assert_eq!(sent.len(), 2);
    for (chat, one) in &sent {
        let id = one.expect("stored");
        let row = format!("SELECT chat_id * 0 + kind * 100 + forwarded * 10 + ack FROM message WHERE msg_id = {id} AND chat_id = {chat} AND sender_key = 0");
        assert_eq!(number(&ingest, row).await, 110, "a text of the user's, forwarded once, pending");
        assert_eq!(number(&ingest, format!("SELECT text = 'made up words' FROM message WHERE msg_id = {id}")).await, 1);
    }
    assert_eq!(number(&ingest, "SELECT count(*) FROM outbox WHERE kind = 3".into()).await, 2);
    assert_eq!(number(&ingest, format!("SELECT unread FROM chat WHERE chat_id = {ana}")).await, unread, "the user didn't write there: unread stays");
    let due = ingest.store().read(|c| sends::due(c, NOW)).await.expect("due");
    assert_eq!(due.iter().map(|d| (d.text.as_str(), d.forwarded)).collect::<Vec<_>>(), [("made up words", 1), ("made up words", 1)]);
    assert_eq!(number(&ingest, format!("SELECT forwarded FROM message WHERE msg_id = {source}")).await, 0, "the original is as it was");
}

#[tokio::test]
async fn a_message_forwarded_many_times_goes_to_one_chat_only() {
    let (_folder, ingest) = start("forward-many").await;
    let (ana, _, group) = three_chats(&ingest).await;
    let source = msg_id(&ingest, "B1").await;
    at(&ingest, move |b| sql!(b.c, "UPDATE message SET forwarded = 5 WHERE msg_id = ?", source)).await;

    assert_eq!(forward(&ingest, source, &[ana, group]).await, Err(NotForwarded::Chats));
    let sent = forward(&ingest, source, &[ana]).await.expect("forwarded");
    let id = sent[0].1.expect("stored");
    assert_eq!(number(&ingest, format!("SELECT forwarded FROM message WHERE msg_id = {id}")).await, 6, "one more than it had");
}

#[tokio::test]
async fn what_the_phone_doesnt_forward_is_refused() {
    let (_folder, ingest) = start("forward-refused").await;
    let (ana, ben, group) = three_chats(&ingest).await;
    let source = msg_id(&ingest, "B1").await;

    assert_eq!(forward(&ingest, 999_999, &[ana]).await, Err(NotForwarded::NoMessage));
    assert_eq!(forward(&ingest, source, &[]).await, Err(NotForwarded::Chats), "no chat");
    assert_eq!(forward(&ingest, source, &[ana, ana]).await, Err(NotForwarded::Chats), "a chat twice");
    assert_eq!(forward(&ingest, source, &[ana, group, 7, 8, 9, 10]).await, Err(NotForwarded::Chats), "six chats");

    // Deleted for everyone, deleted here, view-once, a notice.
    for (wa_id, change) in [
        ("A1", "UPDATE message SET revoked = 1 WHERE wa_id = 'A1'"),
        ("G1", "UPDATE message SET deleted_for_me = 1 WHERE wa_id = 'G1'"),
    ] {
        at(&ingest, move |b| sql!(b.c, change)).await;
        let id = msg_id(&ingest, wa_id).await;
        assert_eq!(forward(&ingest, id, &[ben]).await, Err(NotForwarded::CantForward), "{change}");
    }
    for kind in [19, 16, 0, 9] {
        at(&ingest, move |b| sql!(b.c, "UPDATE message SET kind = ? WHERE wa_id = 'B1'", kind)).await;
        assert_eq!(forward(&ingest, source, &[ana]).await, Err(NotForwarded::CantForward), "kind {kind}");
    }
    assert_eq!(number(&ingest, "SELECT count(*) FROM outbox".into()).await, 0, "nothing was stored");
}

#[tokio::test]
async fn the_users_own_message_goes_unmarked_once_it_went() {
    let (_folder, ingest) = start("forward-own").await;
    let (ana, ben, _) = three_chats(&ingest).await;
    let own = at(&ingest, move |b| sends::send_text(b, ben, "3EB0OWN1", "made up", None)).await.expect("sent");
    assert_eq!(forward(&ingest, own, &[ana]).await, Err(NotForwarded::CantForward), "not sent yet");

    at(&ingest, move |b| sql!(b.c, "UPDATE message SET ack = 1 WHERE msg_id = ?", own)).await;
    let sent = forward(&ingest, own, &[ana]).await.expect("forwarded");
    let id = sent[0].1.expect("stored");
    assert_eq!(number(&ingest, format!("SELECT forwarded FROM message WHERE msg_id = {id}")).await, 0, "the user's own: no label");
}

#[tokio::test]
async fn a_chat_the_user_cant_write_in_is_refused_and_the_others_still_go() {
    let (_folder, ingest) = start("forward-cant-write").await;
    let (ana, _, group) = three_chats(&ingest).await;
    at(&ingest, move |b| sql!(b.c, "UPDATE chat SET not_member = 1 WHERE chat_id = ?", group)).await;
    let source = msg_id(&ingest, "B1").await;

    let sent = forward(&ingest, source, &[group, ana, 424_242]).await.expect("forwarded");
    assert_eq!(sent[0], (group, Err(Refused::CantWrite)));
    assert!(sent[1].1.is_ok());
    assert_eq!(sent[2], (424_242, Err(Refused::NoChat)));
    assert_eq!(number(&ingest, "SELECT count(*) FROM outbox".into()).await, 1);
}

#[tokio::test]
async fn into_a_disappearing_chat_the_copy_takes_its_timer() {
    let (_folder, ingest) = start("forward-timer").await;
    let (ana, ben, _) = three_chats(&ingest).await;
    at(&ingest, move |b| sql!(b.c, "UPDATE chat SET ephemeral_expiry_s = 86400 WHERE chat_id = ?", ana)).await;
    // A disappearing message forwarded into a chat without a timer stays.
    at(&ingest, move |b| sql!(b.c, "UPDATE message SET expires_ms = ? WHERE wa_id = 'B1'", NOW + 5)).await;
    let source = msg_id(&ingest, "B1").await;

    let sent = forward(&ingest, source, &[ana, ben]).await.expect("forwarded");
    let (into_ana, into_ben) = (sent[0].1.expect("ana"), sent[1].1.expect("ben"));
    assert_eq!(number(&ingest, format!("SELECT expires_ms FROM message WHERE msg_id = {into_ana}")).await, NOW + 86_400_000);
    assert_eq!(number(&ingest, format!("SELECT expires_ms FROM message WHERE msg_id = {into_ben}")).await, 0);
    let due = ingest.store().read(|c| sends::due(c, NOW)).await.expect("due");
    assert_eq!(due.iter().map(|d| d.expiry_s).collect::<Vec<_>>(), [86_400, 0]);
}

#[tokio::test]
async fn a_photo_goes_with_the_servers_copy_and_is_not_uploaded_again() {
    let (_folder, ingest) = start("forward-photo").await;
    let (ana, _, _) = three_chats(&ingest).await;
    play(&ingest, &[message(BEN, BEN, "P1", FRESH_S, photo("/v/t62/made-up"))]).await;
    let source = msg_id(&ingest, "P1").await;

    let sent = forward(&ingest, source, &[ana]).await.expect("forwarded");
    let id = sent[0].1.expect("stored");
    let media = format!(
        "SELECT (direct_path = '/v/t62/made-up') + (media_key IS NOT NULL) * 10 + state * 100 + (size = 1234) * 1000
         FROM media WHERE msg_id = {id}"
    );
    assert_eq!(number(&ingest, media).await, 1011, "the same file on the server, not here yet");
    assert_eq!(number(&ingest, format!("SELECT count(*) FROM thumbnail WHERE msg_id = {id}")).await, 1);
    assert_eq!(number(&ingest, "SELECT count(*) FROM outbox WHERE kind = 11".into()).await, 1);
    let waiting = ingest.store().read(|c| outgoing::waiting(c, NOW)).await.expect("waiting");
    assert!(waiting.is_empty(), "nothing to upload");
    let due = ingest.store().read(|c| sends::due(c, NOW)).await.expect("due");
    assert_eq!(due.len(), 1, "its message is due at once");
    let ready = ingest.store().read(move |c| outgoing::ready(c, id, 0)).await.expect("read").expect("ready");
    assert_eq!((ready.upload.url.as_str(), ready.forwarded, ready.caption.as_deref()), ("https://mmg.whatsapp.net/v/t62/made-up", 1, Some("made up")));
    assert_eq!(ready.upload.media_key, vec![7; 32]);

    // Acked: the upload row goes, and there is no file of its own to delete.
    at(&ingest, move |b| sql!(b.c, "UPDATE message SET ack = 1 WHERE msg_id = ?", id)).await;
    let finished = ingest.store().read(outgoing::finished).await.expect("finished");
    assert_eq!(finished, [(id, 0, String::new())]);
}

/// Phase E: the copy keeps the file's upload age and key time, as the phone sends them, instead of
/// "uploaded now" and none. A file stored before key times were kept counts from its message.
#[tokio::test]
async fn a_file_keeps_its_upload_age_and_key_time() {
    let (_folder, ingest) = start("forward-age").await;
    let (ana, ben, group) = three_chats(&ingest).await;
    // Each forward under WhatsApp IDs of its own (`forward` above repeats them).
    async fn forward(ingest: &Ingest, msg: i64, chat: i64, id: &str) -> Forwarded {
        let id = vec![id.to_owned()];
        at(ingest, move |b| forward::forward(b, msg, &[chat], &id)).await
    }
    let mut keyed = photo("/v/t62/made-up-keyed");
    keyed.image_message.as_option_mut().expect("a photo").media_key_timestamp = Some(KEY_S);
    play(&ingest, &[message(BEN, BEN, "P1", FRESH_S, keyed), message(BEN, BEN, "P2", FRESH_S + 1, photo("/v/t62/made-up"))]).await;
    let (with_key, without) = (msg_id(&ingest, "P1").await, msg_id(&ingest, "P2").await);
    assert_eq!(number(&ingest, format!("SELECT key_at_s FROM media WHERE msg_id = {with_key}")).await, KEY_S, "kept as it came");

    let copy = forward(&ingest, with_key, ana, "3EB0AG1").await.expect("forwarded")[0].1.expect("stored");
    let ready = ingest.store().read(move |c| outgoing::ready(c, copy, 0)).await.expect("read").expect("ready");
    assert_eq!(ready.upload.key_at_s, KEY_S, "the key time goes with it");
    assert_eq!(number(&ingest, format!("SELECT uploaded_ms FROM upload WHERE msg_id = {copy}")).await, KEY_S * 1000, "uploaded when its key was made, not now");
    assert_eq!(number(&ingest, format!("SELECT key_at_s FROM media WHERE msg_id = {copy}")).await, KEY_S, "kept past the ack, for a forward of the copy");

    let old = forward(&ingest, without, ben, "3EB0AG2").await.expect("forwarded")[0].1.expect("stored");
    let sent_ms = number(&ingest, format!("SELECT ts_ms FROM message WHERE msg_id = {without}")).await;
    assert_eq!(number(&ingest, format!("SELECT uploaded_ms FROM upload WHERE msg_id = {old}")).await, sent_ms, "no key time: its message's");
    let ready = ingest.store().read(move |c| outgoing::ready(c, old, 0)).await.expect("read").expect("ready");
    assert_eq!(ready.upload.key_at_s, 0, "none known: none sent");

    // The copy, acked, goes on with the same age and key time.
    at(&ingest, move |b| sql!(b.c, "UPDATE message SET ack = 1 WHERE msg_id = ?", copy)).await;
    let done = ingest.store().read(outgoing::finished).await.expect("finished");
    at(&ingest, move |b| outgoing::forget(b, &done.iter().map(|(msg, copy, _)| (*msg, *copy)).collect::<Vec<_>>())).await;
    let again = forward(&ingest, copy, group, "3EB0AG3").await.expect("forwarded")[0].1.expect("stored");
    assert_eq!(number(&ingest, format!("SELECT uploaded_ms * 10 + (key_at_s = {KEY_S}) FROM upload WHERE msg_id = {again}")).await, KEY_S * 10_000 + 1);
}

/// e4 (d17 test: a photo weeks old, not downloaded, arrived as "ask to send it again"): past a week
/// its upload may be gone, so the file here goes up again, under the same key; a file that isn't here
/// is refused, and the app downloads it first. Another message's copy of the same file will do.
#[tokio::test]
async fn a_file_uploaded_over_a_week_ago_goes_up_again_from_here() {
    let (_folder, ingest) = start("forward-stale").await;
    let (ana, ben, group) = three_chats(&ingest).await;
    play(&ingest, &[message(BEN, BEN, "P1", STALE_S, photo("/v/t62/made-up")), message(ANA, ANA, "P2", STALE_S, photo("/v/t62/made-up-too"))]).await;
    let (source, same) = (msg_id(&ingest, "P1").await, msg_id(&ingest, "P2").await);
    async fn forward(ingest: &Ingest, msg: i64, chat: i64, id: &str) -> Forwarded {
        let id = vec![id.to_owned()];
        at(ingest, move |b| forward::forward(b, msg, &[chat], &id)).await
    }

    assert_eq!(forward(&ingest, source, ana, "3EB0ST1").await, Err(NotForwarded::CantForward), "not here: downloaded first");

    at(&ingest, move |b| sql!(b.c, "UPDATE media SET state = 2, local_path = 'made-up.jpg' WHERE msg_id = ?", source)).await;
    let copy = forward(&ingest, source, ana, "3EB0ST2").await.expect("forwarded")[0].1.expect("stored");
    let upload = format!(
        "SELECT (local_name = 'made-up.jpg') + (enc_name = '3EB0ST2.enc') * 10 + (enc_len = 1258) * 100 + (uploaded_ms = 0) * 1000
                + (media_key IS NOT NULL) * 10000 + (url IS NULL) * 100000
         FROM upload WHERE msg_id = {copy} AND copy = 0"
    );
    assert_eq!(number(&ingest, upload).await, 111_111, "from the file here, with its key, not uploaded yet");
    let waiting = ingest.store().read(|c| outgoing::waiting(c, NOW)).await.expect("waiting");
    assert_eq!(waiting.iter().map(|file| (file.msg_id, file.local_name.as_str())).collect::<Vec<_>>(), [(copy, "made-up.jpg")]);
    assert!(ingest.store().read(move |c| outgoing::ready(c, copy, 0)).await.expect("read").is_none(), "its message waits for the upload");
    assert_eq!(number(&ingest, format!("SELECT (direct_path IS NULL) + key_at_s FROM media WHERE msg_id = {copy}")).await, 1, "no address until it is uploaded");

    // The same file under another message: its copy goes up (the file's hash names it).
    let by_hash = forward(&ingest, same, group, "3EB0ST3").await.expect("forwarded")[0].1.expect("stored");
    assert_eq!(number(&ingest, format!("SELECT local_name = 'made-up.jpg' FROM upload WHERE msg_id = {by_hash}")).await, 1);

    // A fresh upload still goes by reference.
    at(&ingest, move |b| sql!(b.c, "UPDATE media SET key_at_s = ? WHERE msg_id = ?", FRESH_S, same)).await;
    let fresh = forward(&ingest, same, ben, "3EB0ST4").await.expect("forwarded")[0].1.expect("stored");
    assert_eq!(number(&ingest, format!("SELECT (uploaded_ms > 0) + (local_name = '') * 10 FROM upload WHERE msg_id = {fresh}")).await, 11);
}

#[tokio::test]
async fn a_file_without_its_key_or_gone_from_the_server_is_refused() {
    let (_folder, ingest) = start("forward-no-key").await;
    let (ana, _, _) = three_chats(&ingest).await;
    play(&ingest, &[message(BEN, BEN, "P1", FRESH_S, photo("/v/t62/made-up"))]).await;
    let source = msg_id(&ingest, "P1").await;

    at(&ingest, move |b| sql!(b.c, "UPDATE media SET state = 4 WHERE msg_id = ?", source)).await;
    assert_eq!(forward(&ingest, source, &[ana]).await, Err(NotForwarded::CantForward), "expired");
    at(&ingest, move |b| sql!(b.c, "UPDATE media SET state = 0, media_key = NULL WHERE msg_id = ?", source)).await;
    assert_eq!(forward(&ingest, source, &[ana]).await, Err(NotForwarded::CantForward), "no key");
}

#[test]
fn the_context_says_forwarded_only_when_it_was() {
    let mut context = wa::ContextInfo::default();
    forward::mark(&mut context, 0);
    assert_eq!((context.is_forwarded, context.forwarding_score), (None, None));
    forward::mark(&mut context, 6);
    assert_eq!((context.is_forwarded, context.forwarding_score), (Some(true), Some(6)));
}
