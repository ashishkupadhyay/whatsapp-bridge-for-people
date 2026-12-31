//! A file's message waits for its upload and then goes as a text does; Cancel, "Try again", "Delete",
//! albums and HD copies keep the order WhatsApp expects. Made-up data only (SEC-REL-03). Sending marks
//! the chat read, so the outbox has read receipts too: these count files' rows only.

use super::ingest::Ingest;
use super::ingest::tests::{BEN, event, jid, message, one, play, start, text, time};
use super::outbox_tests::chat_and_places;
use super::outgoing::{self, Prepared};
use super::sends;
use whatsapp_rust::types::events::{Event, ServerAck};

/// A made-up photo, as `session::uploading::prepare` would make it.
pub(super) fn photo(enc_name: &str) -> Prepared {
    Prepared {
        kind: outgoing::IMAGE,
        media_type: 0,
        mime: "image/jpeg".into(),
        caption: Some("made up".into()),
        width: Some(1600),
        height: Some(900),
        thumbnail: Some(vec![0xFF, 0xD8, 0xFF, 0xE0]),
        file_len: 1000,
        enc_len: 1018,
        media_key: vec![1; 32],
        file_sha256: vec![2; 32],
        file_enc_sha256: vec![3; 32],
        extension: "jpg".into(),
        enc_name: enc_name.into(),
        ..Default::default()
    }
}

async fn ben(ingest: &Ingest) -> i64 {
    play(ingest, &[message(BEN, BEN, "B1", 10, text("hi"))]).await;
    chat_and_places(ingest, BEN).await.0
}

async fn send_photo(ingest: &Ingest, chat: i64, wa_id: &'static str, album: Option<&'static str>) -> i64 {
    let file = photo(&format!("{wa_id}.enc"));
    ingest.write(move |b| outgoing::send_media(b, chat, wa_id, &file, None, album, |_, _| Ok(()))).await.expect("stored").expect("sent")
}

async fn due(ingest: &Ingest) -> Vec<String> {
    let now = super::ingest::now_ms();
    let due = ingest.store().read(move |c| sends::due(c, now)).await.expect("due");
    due.into_iter().map(|due| due.wa_id).collect()
}

async fn uploaded(ingest: &Ingest, id: i64) {
    ingest.write(move |b| outgoing::uploaded(b, id, 0, "https://example.com/made-up", "/made/up", 1_800_000_000)).await.expect("uploaded");
}

async fn ack(ingest: &Ingest, id: &str) {
    let ack = ServerAck::builder().id(id.to_owned()).class("message".into()).from(jid(BEN)).timestamp(time(1_800_000_100));
    play(ingest, &[event(Event::ServerAck(ack.build()))]).await;
}

#[tokio::test]
async fn a_files_message_is_stored_with_its_file_and_goes_once_the_server_has_it() {
    let (_folder, ingest) = start("outgoing-stored").await;
    let chat = ben(&ingest).await;
    let id = send_photo(&ingest, chat, "3EB0F1", None).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = '3EB0F1' AND kind = 2 AND caption = 'made up' AND ack = 0").await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM media WHERE state = 2 AND width = 1600 AND local_path LIKE '%.jpg' AND size = 1000").await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM thumbnail").await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 11").await, 1);
    assert!(due(&ingest).await.is_empty(), "not due before the upload");
    let now = super::ingest::now_ms();
    let waiting = ingest.store().read(move |c| outgoing::waiting(c, now)).await.expect("waiting");
    assert_eq!(waiting.iter().map(|file| (file.msg_id, file.enc_len)).collect::<Vec<_>>(), [(id, 1018)]);

    uploaded(&ingest, id).await;
    assert_eq!(due(&ingest).await, ["3EB0F1"], "due once on the server");
    let ready = ingest.store().read(move |c| outgoing::ready(c, id, 0)).await.expect("read").expect("ready");
    assert_eq!((ready.upload.direct_path.as_str(), ready.width, ready.caption.as_deref()), ("/made/up", Some(1600), Some("made up")));
    let now = super::ingest::now_ms();
    assert!(ingest.store().read(move |c| outgoing::waiting(c, now)).await.expect("waiting").is_empty(), "uploaded once");

    ack(&ingest, "3EB0F1").await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind >= 11").await, 0, "acked: it left the outbox");
    let finished = ingest.store().read(outgoing::finished).await.expect("finished");
    assert_eq!(finished, [(id, 0, "3EB0F1.enc".to_owned())], "its encrypted file can go");
    ingest.write(move |b| outgoing::forget(b, &[(id, 0)])).await.expect("forget");
    assert_eq!(one(&ingest, "SELECT count(*) FROM upload").await, 0);
    assert_eq!(one(&ingest, "SELECT count(*) FROM media WHERE direct_path = '/made/up'").await, 1, "the file stays with its message");
}

#[tokio::test]
async fn a_text_written_after_a_file_still_uploading_goes_first() {
    let (_folder, ingest) = start("outgoing-order").await;
    let chat = ben(&ingest).await;
    let id = send_photo(&ingest, chat, "3EB0F2", None).await;
    ingest.write(move |b| sends::send_text(b, chat, "3EB0T2", "made up", None)).await.expect("stored").expect("sent");
    assert_eq!(due(&ingest).await, ["3EB0T2"], "the text doesn't wait for the upload");
    uploaded(&ingest, id).await;
    assert_eq!(due(&ingest).await, ["3EB0F2"], "then the file's message, one at a time per chat");
}

#[tokio::test]
async fn cancel_leaves_not_sent_and_try_again_puts_it_back() {
    let (_folder, ingest) = start("outgoing-cancel").await;
    let chat = ben(&ingest).await;
    let id = send_photo(&ingest, chat, "3EB0F3", None).await;
    assert!(ingest.write(move |b| outgoing::cancel(b, id)).await.expect("cancel"), "a waiting upload stops");
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = '3EB0F3' AND send_error = -1").await, 1, "Not sent");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind >= 11").await, 0);
    assert!(!ingest.write(move |b| outgoing::cancel(b, id)).await.expect("cancel"), "nothing more to stop");

    assert!(ingest.write(move |b| sends::try_again(b, id)).await.expect("again"), "Try again");
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = '3EB0F3' AND send_error IS NULL").await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM upload WHERE stopped = 0 AND uploaded_ms = 0").await, 1, "it uploads again");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 11").await, 1);

    // The server had it lately: "Try again" writes the message without a new upload.
    uploaded(&ingest, id).await;
    ingest.write(move |b| outgoing::stopped(b, id, 0, outgoing::REFUSED)).await.expect("refused");
    assert!(ingest.write(move |b| sends::try_again(b, id)).await.expect("again"));
    assert_eq!(due(&ingest).await, ["3EB0F3"], "due at once");
}

#[tokio::test]
async fn deleting_a_file_that_wasnt_sent_takes_its_files_away() {
    let (_folder, ingest) = start("outgoing-delete").await;
    let chat = ben(&ingest).await;
    let id = send_photo(&ingest, chat, "3EB0F4", None).await;
    ingest.write(move |b| outgoing::stopped(b, id, 0, outgoing::REFUSED)).await.expect("refused");
    assert!(ingest.write(move |b| sends::delete_unsent(b, id)).await.expect("delete"));
    assert_eq!(one(&ingest, "SELECT count(*) FROM media").await, 0);
    assert_eq!(one(&ingest, "SELECT count(*) FROM left_file WHERE name LIKE '%.jpg'").await, 1, "its copy leaves the media folder");
    let finished = ingest.store().read(outgoing::finished).await.expect("finished");
    assert_eq!(finished.len(), 1, "and its encrypted file the outgoing folder");
}

#[tokio::test]
async fn failed_uploads_on_an_up_connection_wait_longer_and_end_not_sent() {
    let (_folder, ingest) = start("outgoing-failed").await;
    let chat = ben(&ingest).await;
    let id = send_photo(&ingest, chat, "3EB0F5", None).await;
    ingest.write(move |b| outgoing::upload_failed(b, id, 0, false)).await.expect("offline");
    assert_eq!(one(&ingest, "SELECT tries FROM upload").await, 0, "offline: uncounted");
    ingest.write(move |b| outgoing::upload_failed(b, id, 0, true)).await.expect("failed");
    assert_eq!(one(&ingest, "SELECT tries FROM upload").await, 1);
    let now = super::ingest::now_ms();
    assert!(ingest.store().read(move |c| outgoing::waiting(c, now)).await.expect("waiting").is_empty(), "it waits");
    assert!(ingest.store().read(move |c| outgoing::next_waiting(c, now)).await.expect("next").is_some());
    for _ in 1..sends::MOST_TRIES {
        ingest.write(move |b| outgoing::upload_failed(b, id, 0, true)).await.expect("failed");
    }
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE send_error = -1").await, 1, "Not sent in the end");
}

#[tokio::test]
async fn an_albums_header_goes_first_and_its_items_after_its_ack() {
    let (_folder, ingest) = start("outgoing-album").await;
    let chat = ben(&ingest).await;
    ingest.write(move |b| outgoing::new_album(b, chat, "3EB0AL", 2, 0)).await.expect("stored").expect("album");
    let one_id = send_photo(&ingest, chat, "3EB0AL1", Some("3EB0AL")).await;
    let two_id = send_photo(&ingest, chat, "3EB0AL2", Some("3EB0AL")).await;
    uploaded(&ingest, one_id).await;
    uploaded(&ingest, two_id).await;
    let now = super::ingest::now_ms();
    let first = ingest.store().read(move |c| sends::due(c, now)).await.expect("due");
    assert_eq!(first.iter().map(|due| (due.wa_id.as_str(), due.kind)).collect::<Vec<_>>(), [("3EB0AL", outgoing::ALBUM)]);
    assert_eq!(outgoing::album_counts(first[0].payload.as_deref()), (2, 0));
    let header = first[0].outbox_id;
    ingest.write(move |b| sends::written(b, header, false)).await.expect("written");
    assert!(due(&ingest).await.is_empty(), "the items wait for the header's ack");
    ack(&ingest, "3EB0AL").await;
    assert_eq!(due(&ingest).await, ["3EB0AL1"]);
    let ready = ingest.store().read(move |c| outgoing::ready(c, one_id, 0)).await.expect("read").expect("ready");
    assert_eq!(ready.album.as_deref(), Some("3EB0AL"), "each item names its header");
}

#[test]
fn an_albums_counts_are_bounded() {
    assert_eq!(outgoing::album_counts(Some(br#"{"images":3,"videos":1}"#)), (3, 1));
    assert_eq!(outgoing::album_counts(Some(br#"{"images":999}"#)), (outgoing::MOST_IN_ALBUM, 0));
    assert_eq!(outgoing::album_counts(None), (0, 0));
}

#[tokio::test]
async fn an_hd_copy_goes_after_its_photos_ack_and_its_file_stays_until_it_went() {
    let (_folder, ingest) = start("outgoing-hd").await;
    let chat = ben(&ingest).await;
    let mut file = photo("3EB0F9.enc");
    file.hd = Some(outgoing::HdCopy {
        wa_id: "3EB0F9H".into(),
        enc_name: "3EB0F9H.enc".into(),
        file_len: 9000,
        enc_len: 9018,
        media_key: vec![4; 32],
        file_sha256: vec![5; 32],
        file_enc_sha256: vec![6; 32],
        sidecar: None,
        width: 4000,
        height: 2250,
    });
    let id = ingest.write(move |b| outgoing::send_media(b, chat, "3EB0F9", &file, None, None, |_, _| Ok(()))).await.expect("stored").expect("sent");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 13 AND wa_id = '3EB0F9H'").await, 1);
    let now = super::ingest::now_ms();
    let waiting = ingest.store().read(move |c| outgoing::waiting(c, now)).await.expect("waiting");
    assert_eq!(waiting.iter().map(|file| (file.copy, file.local_name.is_empty())).collect::<Vec<_>>(), [(0, false), (1, false)], "both upload; each has its copy here");

    uploaded(&ingest, id).await;
    ingest.write(move |b| outgoing::uploaded(b, id, 1, "https://example.com/made-up-hd", "/made/up/hd", 1_800_000_000)).await.expect("uploaded");
    assert_eq!(due(&ingest).await, ["3EB0F9"], "the photo first; its HD copy waits for its ack");
    ack(&ingest, "3EB0F9").await;
    assert_eq!(due(&ingest).await, ["3EB0F9H"], "then the HD copy");
    let ready = ingest.store().read(move |c| outgoing::ready(c, id, 1)).await.expect("read").expect("ready");
    assert_eq!((ready.width, ready.height, ready.upload.file_len), (Some(4000), Some(2250), 9000), "with its own sides");
    let finished = ingest.store().read(outgoing::finished).await.expect("finished");
    assert_eq!(finished, [(id, 0, "3EB0F9.enc".to_owned())], "the HD copy's file stays until it went");

    ack(&ingest, "3EB0F9H").await;
    let hd = format!("SELECT count(*) FROM media WHERE hd = 1 AND local_path = '{id}.hd.jpg' AND size = 9000 AND width = 4000 AND direct_path = '/made/up/hd'");
    assert_eq!(one(&ingest, hd.leak()).await, 1, "the photo shows HD and is the HD copy now");
    assert_eq!(one(&ingest, format!("SELECT count(*) FROM left_file WHERE name = '{id}.jpg'").leak()).await, 1, "the standard copy leaves the media folder");
    let finished = ingest.store().read(outgoing::finished).await.expect("finished");
    assert_eq!(finished.len(), 2, "both files can go");
    let keys: Vec<(i64, i64)> = finished.into_iter().map(|(msg_id, copy, _)| (msg_id, copy)).collect();
    ingest.write(move |b| outgoing::forget(b, &keys)).await.expect("forget");
    assert_eq!(one(&ingest, "SELECT count(*) FROM left_file").await, 1, "the HD copy stays");
}

#[tokio::test]
async fn deleting_a_photo_before_its_hd_copy_went_takes_the_hd_copy_away() {
    let (_folder, ingest) = start("outgoing-hd-delete").await;
    let chat = ben(&ingest).await;
    let mut file = photo("3EB0FC.enc");
    file.hd = Some(outgoing::HdCopy { wa_id: "3EB0FCH".into(), enc_name: "3EB0FCH.enc".into(), file_len: 9, enc_len: 27, width: 4, height: 3, ..Default::default() });
    let id = ingest.write(move |b| outgoing::send_media(b, chat, "3EB0FC", &file, None, None, |_, _| Ok(()))).await.expect("stored").expect("sent");
    ingest.write(move |b| outgoing::stopped(b, id, 0, outgoing::REFUSED)).await.expect("refused");
    assert!(ingest.write(move |b| sends::delete_unsent(b, id)).await.expect("delete"));
    let keys: Vec<(i64, i64)> = ingest.store().read(outgoing::finished).await.expect("finished").into_iter().map(|(msg_id, copy, _)| (msg_id, copy)).collect();
    assert_eq!(keys.len(), 2);
    ingest.write(move |b| outgoing::forget(b, &keys)).await.expect("forget");
    let names = format!("SELECT count(*) FROM left_file WHERE name IN ('{id}.jpg', '{id}.hd.jpg')");
    assert_eq!(one(&ingest, names.leak()).await, 2, "both copies leave the media folder");
}

#[tokio::test]
async fn cancel_on_a_photo_holds_its_hd_copy_back() {
    let (_folder, ingest) = start("outgoing-hd-cancel").await;
    let chat = ben(&ingest).await;
    let mut file = photo("3EB0FA.enc");
    file.hd = Some(outgoing::HdCopy { wa_id: "3EB0FAH".into(), enc_name: "3EB0FAH.enc".into(), file_len: 9, enc_len: 27, width: 4, height: 3, ..Default::default() });
    let id = ingest.write(move |b| outgoing::send_media(b, chat, "3EB0FA", &file, None, None, |_, _| Ok(()))).await.expect("stored").expect("sent");
    assert!(ingest.write(move |b| outgoing::cancel(b, id)).await.expect("cancel"));
    let now = super::ingest::now_ms();
    assert!(ingest.store().read(move |c| outgoing::waiting(c, now)).await.expect("waiting").is_empty(), "its HD copy doesn't upload alone");
}
#[tokio::test]
async fn a_videos_hd_copy_keeps_its_own_sidecar_and_sides() {
    let (_folder, ingest) = start("outgoing-hd-video").await;
    let chat = ben(&ingest).await;
    let mut file = Prepared { kind: outgoing::VIDEO, media_type: 1, mime: "video/mp4".into(), width: Some(1280), height: Some(720), duration_ms: Some(4200), sidecar: Some(vec![7; 10]), ..photo("3EB0FB.enc") };
    file.hd = Some(outgoing::HdCopy { wa_id: "3EB0FBH".into(), enc_name: "3EB0FBH.enc".into(), file_len: 9, enc_len: 27, sidecar: Some(vec![8; 20]), width: 1920, height: 1080, ..Default::default() });
    let id = ingest.write(move |b| outgoing::send_media(b, chat, "3EB0FB", &file, None, None, |_, _| Ok(()))).await.expect("stored").expect("sent");
    ingest.write(move |b| outgoing::uploaded(b, id, 1, "https://example.com/made-up-hd", "/made/up/hd", 1_800_000_000)).await.expect("uploaded");
    let ready = ingest.store().read(move |c| outgoing::ready(c, id, 1)).await.expect("read").expect("ready");
    assert_eq!((ready.upload.sidecar.map(|s| s.len()), ready.width, ready.height, ready.duration_ms), (Some(20), Some(1920), Some(1080), Some(4200)));
}
/// A photo stored while the app makes its copies (`outgoing::PREPARING`), as `session::uploading::reserve` stores it.
async fn reserve_photo(ingest: &Ingest, chat: i64, wa_id: &'static str) -> i64 {
    let file = Prepared { enc_len: outgoing::PREPARING, file_len: 0, media_key: vec![], file_sha256: vec![], file_enc_sha256: vec![], ..photo(&format!("{wa_id}.enc")) };
    ingest.write(move |b| outgoing::send_media(b, chat, wa_id, &file, None, None, |_, _| Ok(()))).await.expect("stored").expect("sent")
}

async fn waiting_ids(ingest: &Ingest) -> Vec<i64> {
    let now = super::ingest::now_ms();
    ingest.store().read(move |c| outgoing::waiting(c, now)).await.expect("waiting").into_iter().map(|file| file.msg_id).collect()
}

#[tokio::test]
async fn a_photo_shows_before_its_copies_are_made_and_uploads_once_they_are() {
    let (_folder, ingest) = start("outgoing-preparing").await;
    let chat = ben(&ingest).await;
    let id = reserve_photo(&ingest, chat, "3EB0P1").await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = '3EB0P1' AND kind = 2 AND ack = 0").await, 1, "the bubble is there");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 11").await, 1, "in its place in the outbox");
    assert!(waiting_ids(&ingest).await.is_empty(), "nothing to upload yet");
    assert!(!ingest.write(move |b| sends::try_again(b, id)).await.expect("again"), "nothing to try again");

    let mut file = photo("3EB0P1.enc");
    file.hd = Some(outgoing::HdCopy { wa_id: "3EB0P1HD".into(), enc_name: "3EB0P1HD.enc".into(), file_len: 5000, enc_len: 5018, width: 4096, height: 2304, ..Default::default() });
    let named = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    let seen = named.clone();
    let stored = ingest.write(move |b| outgoing::ready_media(b, id, &file, |name, _| {
        *seen.lock().expect("name") = name.to_owned();
        Ok(())
    }));
    assert!(stored.await.expect("ready"), "its file came");
    assert_eq!(*named.lock().expect("name"), format!("{id}.jpg"));
    assert_eq!(waiting_ids(&ingest).await, [id, id], "the photo and its HD copy upload now");
    assert_eq!(one(&ingest, "SELECT count(*) FROM media WHERE size = 1000 AND state = 2 AND length(media_key) = 32").await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 13").await, 1, "the HD copy waits for the photo's ack");
    let file = photo("3EB0P1.enc");
    assert!(!ingest.write(move |b| outgoing::ready_media(b, id, &file, |_, _| Ok(()))).await.expect("ready"), "only once");
}

#[tokio::test]
async fn cancel_and_delete_work_while_the_copies_are_made() {
    let (_folder, ingest) = start("outgoing-preparing-cancel").await;
    let chat = ben(&ingest).await;
    let id = reserve_photo(&ingest, chat, "3EB0P2").await;
    assert!(ingest.write(move |b| outgoing::cancel(b, id)).await.expect("cancel"), "Cancel stops it before its upload");
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = '3EB0P2' AND send_error = -1").await, 1, "Not sent");
    let mut file = photo("3EB0P2.enc");
    file.hd = Some(outgoing::HdCopy { wa_id: "3EB0P2HD".into(), enc_name: "3EB0P2HD.enc".into(), ..Default::default() });
    assert!(ingest.write(move |b| outgoing::ready_media(b, id, &file, |_, _| Ok(()))).await.expect("ready"), "a cancelled one takes its file all the same");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind IN (11, 13)").await, 0, "and doesn't go");
    assert!(ingest.write(move |b| sends::try_again(b, id)).await.expect("again"), "Try again sends it");
    assert_eq!(waiting_ids(&ingest).await, [id], "without the HD copy, as a stop leaves it");

    let gone = reserve_photo(&ingest, chat, "3EB0P3").await;
    assert!(ingest.write(move |b| outgoing::cancel(b, gone)).await.expect("cancel"));
    assert!(ingest.write(move |b| sends::delete_unsent(b, gone)).await.expect("delete"), "Delete while it is prepared");
    let file = photo("3EB0P3.enc");
    assert!(!ingest.write(move |b| outgoing::ready_media(b, gone, &file, |_, _| Ok(()))).await.expect("ready"), "deleted: its files go");
}

/// Cancel while the copies are made, then Try again before they are done (d15): it goes once they are,
/// with its HD copy, as if it hadn't been cancelled.
#[tokio::test]
async fn try_again_while_the_copies_are_made_sends_it_once_they_are() {
    let (_folder, ingest) = start("outgoing-preparing-again").await;
    let chat = ben(&ingest).await;
    let id = reserve_photo(&ingest, chat, "3EB0P6").await;
    assert!(ingest.write(move |b| outgoing::cancel(b, id)).await.expect("cancel"));
    assert!(ingest.write(move |b| sends::try_again(b, id)).await.expect("again"), "Try again at once");
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = '3EB0P6' AND send_error IS NULL").await, 1);
    assert!(waiting_ids(&ingest).await.is_empty(), "nothing to upload before its copies");
    let mut file = photo("3EB0P6.enc");
    file.hd = Some(outgoing::HdCopy { wa_id: "3EB0P6HD".into(), enc_name: "3EB0P6HD.enc".into(), file_len: 5000, enc_len: 5018, ..Default::default() });
    assert!(ingest.write(move |b| outgoing::ready_media(b, id, &file, |_, _| Ok(()))).await.expect("ready"));
    assert_eq!(waiting_ids(&ingest).await, [id, id], "the photo and its HD copy upload now");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 11").await, 1, "in the outbox once");
}

/// The question before quitting names a photo whose copies are still being made apart (d15): a quit
/// loses it, where a message in the outbox goes at the next start.
#[tokio::test]
async fn a_photo_being_prepared_is_counted_apart_for_quitting() {
    let (_folder, ingest) = start("outgoing-preparing-counted").await;
    let chat = ben(&ingest).await;
    let sending = || async { ingest.store().read(crate::engine::query::sending::sending).await.expect("read") };
    let id = reserve_photo(&ingest, chat, "3EB0P7").await;
    send_photo(&ingest, chat, "3EB0P8", None).await;
    assert_eq!(sending().await, (1, 0, 1), "one to send at the next start, one being prepared");
    let file = photo("3EB0P7.enc");
    assert!(ingest.write(move |b| outgoing::ready_media(b, id, &file, |_, _| Ok(()))).await.expect("ready"));
    assert_eq!(sending().await, (2, 0, 0), "its copies are made");
}

#[tokio::test]
async fn a_start_drops_the_photos_whose_copies_a_quit_cut_off() {
    let (_folder, ingest) = start("outgoing-preparing-quit").await;
    let chat = ben(&ingest).await;
    let cut = reserve_photo(&ingest, chat, "3EB0P4").await;
    let kept = send_photo(&ingest, chat, "3EB0P5", None).await;
    ingest.write(outgoing::drop_unprepared).await.expect("dropped");
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = '3EB0P4' AND deleted_for_me = 1").await, 1, "nothing of it was kept");
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = '3EB0P5' AND deleted_for_me = 0").await, 1);
    assert_eq!(waiting_ids(&ingest).await, [kept]);
    let _ = cut;
}
/// The HD copy made after its message went (31 Dec: a video's message waited for both its
/// copies): it uploads at once and goes after the message's ack, as one made with it.
fn late_hd(wa_id: &str) -> outgoing::HdCopy {
    outgoing::HdCopy { wa_id: wa_id.into(), enc_name: format!("{wa_id}.enc"), file_len: 9000, enc_len: 9018, width: 1280, height: 720, media_key: vec![4; 32], file_sha256: vec![5; 32], file_enc_sha256: vec![6; 32], ..Default::default() }
}

fn video(enc_name: &str) -> Prepared {
    Prepared { kind: outgoing::VIDEO, media_type: 1, mime: "video/mp4".into(), width: Some(848), height: Some(478), duration_ms: Some(4200), extension: "mp4".into(), ..photo(enc_name) }
}

async fn ready_hd(ingest: &Ingest, id: i64, hd: outgoing::HdCopy) -> (bool, Option<String>) {
    let named = std::sync::Arc::new(std::sync::Mutex::new(None));
    let seen = named.clone();
    let kept = ingest.write(move |b| outgoing::ready_hd(b, id, &hd, |name| {
        *seen.lock().expect("name") = Some(name.to_owned());
        Ok(())
    }));
    let kept = kept.await.expect("ready_hd");
    let named = named.lock().expect("name").clone();
    (kept, named)
}

#[tokio::test]
async fn a_videos_hd_copy_made_after_its_message_goes_after_its_ack() {
    let (_folder, ingest) = start("outgoing-hd-later").await;
    let chat = ben(&ingest).await;
    let file = video("3EB0L1.enc");
    let id = ingest.write(move |b| outgoing::send_media(b, chat, "3EB0L1", &file, None, None, |_, _| Ok(()))).await.expect("stored").expect("sent");
    assert_eq!(waiting_ids(&ingest).await, [id], "the standard copy uploads alone, at once");
    uploaded(&ingest, id).await;
    assert_eq!(due(&ingest).await, ["3EB0L1"], "its message goes without waiting for an HD copy");

    let (kept, named) = ready_hd(&ingest, id, late_hd("3EB0L1H")).await;
    assert!(kept, "the HD copy comes while the message is on its way");
    assert_eq!(named, Some(format!("{id}.hd.mp4")), "named as one made with its message");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 13").await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM upload WHERE copy = 1 AND media_type = 1 AND width = 1280").await, 1, "a video's upload");
    assert_eq!(one(&ingest, "SELECT count(*) FROM media WHERE hd = 0").await, 1, "the bubble shows HD only once it went");

    ack(&ingest, "3EB0L1").await;
    ingest.write(move |b| outgoing::uploaded(b, id, 1, "https://example.com/made-up-hd", "/made/up/hd", 1_800_000_000)).await.expect("uploaded");
    assert_eq!(due(&ingest).await, ["3EB0L1H"], "after the ack, once uploaded");
    let (again, _) = ready_hd(&ingest, id, late_hd("3EB0L1J")).await;
    assert!(!again, "one HD copy only");
}

/// e3 (d16: People was quit before a video's HD copy went): an HD copy the core has stored uploads and
/// goes after a restart. One the app was still making is lost; the quit question says so, and the tester
/// chose that warning over resuming it (31 Dec).
#[tokio::test]
async fn a_stored_hd_copy_goes_after_a_restart() {
    let (folder, ingest) = start("outgoing-hd-restart").await;
    let chat = ben(&ingest).await;
    let file = video("3EB0R1.enc");
    let id = ingest.write(move |b| outgoing::send_media(b, chat, "3EB0R1", &file, None, None, |_, _| Ok(()))).await.expect("stored").expect("sent");
    uploaded(&ingest, id).await;
    let (kept, _) = ready_hd(&ingest, id, late_hd("3EB0R1H")).await;
    assert!(kept);
    ack(&ingest, "3EB0R1").await;
    drop(ingest);

    let ingest = Ingest::new(std::sync::Arc::new(folder.open()));
    assert_eq!(waiting_ids(&ingest).await, [id], "its upload starts again");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 13").await, 1, "and its message waits");
    ingest.write(move |b| outgoing::uploaded(b, id, 1, "https://example.com/made-up-hd", "/made/up/hd", 1_800_000_000)).await.expect("uploaded");
    assert_eq!(due(&ingest).await, ["3EB0R1H"], "it goes");
}

#[tokio::test]
async fn an_hd_copy_made_after_its_message_was_acked_goes_too() {
    let (_folder, ingest) = start("outgoing-hd-after-ack").await;
    let chat = ben(&ingest).await;
    let file = video("3EB0L2.enc");
    let id = ingest.write(move |b| outgoing::send_media(b, chat, "3EB0L2", &file, None, None, |_, _| Ok(()))).await.expect("stored").expect("sent");
    uploaded(&ingest, id).await;
    ack(&ingest, "3EB0L2").await;
    let keys: Vec<(i64, i64)> = ingest.store().read(outgoing::finished).await.expect("finished").into_iter().map(|(msg_id, copy, _)| (msg_id, copy)).collect();
    ingest.write(move |b| outgoing::forget(b, &keys)).await.expect("forget");
    assert_eq!(one(&ingest, "SELECT count(*) FROM upload").await, 0, "the standard copy's upload is done with");

    assert!(ready_hd(&ingest, id, late_hd("3EB0L2H")).await.0, "the message went and was acked: its HD copy still follows");
    assert_eq!(waiting_ids(&ingest).await, [id], "it uploads");
    ingest.write(move |b| outgoing::uploaded(b, id, 1, "https://example.com/made-up-hd", "/made/up/hd", 1_800_000_000)).await.expect("uploaded");
    assert_eq!(due(&ingest).await, ["3EB0L2H"]);
    ack(&ingest, "3EB0L2H").await;
    let hd = format!("SELECT count(*) FROM media WHERE hd = 1 AND local_path = '{id}.hd.mp4' AND width = 1280");
    assert_eq!(one(&ingest, hd.leak()).await, 1, "the video is its HD copy now, as one sent with it");
}

#[tokio::test]
async fn an_hd_copy_made_after_its_message_doesnt_come_once_it_was_cancelled_or_deleted() {
    let (_folder, ingest) = start("outgoing-hd-later-gone").await;
    let chat = ben(&ingest).await;
    let file = video("3EB0L3.enc");
    let cancelled = ingest.write(move |b| outgoing::send_media(b, chat, "3EB0L3", &file, None, None, |_, _| Ok(()))).await.expect("stored").expect("sent");
    assert!(ingest.write(move |b| outgoing::cancel(b, cancelled)).await.expect("cancel"));
    let (kept, named) = ready_hd(&ingest, cancelled, late_hd("3EB0L3H")).await;
    assert!(!kept && named.is_none(), "cancelled: no HD copy, and its file is never named");
    assert!(ingest.write(move |b| sends::try_again(b, cancelled)).await.expect("again"));
    assert_eq!(waiting_ids(&ingest).await, [cancelled], "Try again sends the standard copy alone, as a stop leaves it");

    let file = video("3EB0L4.enc");
    let deleted = ingest.write(move |b| outgoing::send_media(b, chat, "3EB0L4", &file, None, None, |_, _| Ok(()))).await.expect("stored").expect("sent");
    ingest.write(move |b| outgoing::stopped(b, deleted, 0, outgoing::REFUSED)).await.expect("refused");
    assert!(!ready_hd(&ingest, deleted, late_hd("3EB0L4H")).await.0, "refused: none");
    assert!(ingest.write(move |b| sends::delete_unsent(b, deleted)).await.expect("delete"));
    assert!(!ready_hd(&ingest, deleted, late_hd("3EB0L4J")).await.0, "deleted: none");

    let preparing = reserve_photo(&ingest, chat, "3EB0L5").await;
    assert!(!ready_hd(&ingest, preparing, late_hd("3EB0L5H")).await.0, "not before its own copy");
    let document = Prepared { kind: outgoing::DOCUMENT, media_type: 3, ..photo("3EB0L6.enc") };
    let document = ingest.write(move |b| outgoing::send_media(b, chat, "3EB0L6", &document, None, None, |_, _| Ok(()))).await.expect("stored").expect("sent");
    assert!(!ready_hd(&ingest, document, late_hd("3EB0L6H")).await.0, "photos and videos only");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 13").await, 0);
}

#[tokio::test]
async fn an_hd_copy_whose_file_cant_be_named_isnt_kept() {
    let (_folder, ingest) = start("outgoing-hd-later-io").await;
    let chat = ben(&ingest).await;
    let file = video("3EB0L7.enc");
    let id = ingest.write(move |b| outgoing::send_media(b, chat, "3EB0L7", &file, None, None, |_, _| Ok(()))).await.expect("stored").expect("sent");
    let hd = late_hd("3EB0L7H");
    let failed = ingest.write(move |b| outgoing::ready_hd(b, id, &hd, |_| Err(std::io::Error::other("made up")))).await;
    assert!(failed.is_err(), "the error comes back");
    assert_eq!(one(&ingest, "SELECT count(*) FROM upload WHERE copy = 1").await, 0, "nothing of it stays");
    assert!(ready_hd(&ingest, id, late_hd("3EB0L7J")).await.0, "a later one can still come");
}