//! The user's messages go while connected, wait offline and go again under the same ID after a
//! reconnect, one at a time per chat. A fake writer stands for the library; made-up data (SEC-REL-03).

use super::sending::{NotWritten, Sent, Writer, keep_sending};
use super::status::{Phase, Status};
use crate::engine::ingest::Ingest;
use crate::engine::ingest::tests::{BEN, event, jid, message, one, play, start, text, time};
use crate::engine::outbox_tests::chat_and_places;
use crate::engine::sends;
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use whatsapp_rust::types::events::{Event, ServerAck};
use whatsapp_rust::waproto::whatsapp as wa;
use whatsapp_rust::{Jid, async_trait};

/// Remembers each write: to whom, under which ID, with which timer.
#[derive(Default)]
struct Library {
    written: Mutex<Vec<(String, String, u32)>>,
}

#[async_trait]
impl Writer for Library {
    async fn write_text(&self, to: &Jid, wa_id: &str, sent: &Sent<'_>) -> Result<(), NotWritten> {
        self.written.lock().expect("written").push((to.to_string(), wa_id.to_owned(), sent.expiry_s));
        Ok(())
    }

    async fn write_message(&self, to: &Jid, wa_id: &str, expiry_s: u32, _message: wa::Message) -> Result<(), NotWritten> {
        self.written.lock().expect("written").push((to.to_string(), wa_id.to_owned(), expiry_s));
        Ok(())
    }
}

impl Library {
    fn ids(&self) -> Vec<String> {
        self.written.lock().expect("written").iter().map(|(_, id, _)| id.clone()).collect()
    }

    async fn wait_for(&self, count: usize) {
        while self.written.lock().expect("written").len() < count {
            sleep(Duration::from_millis(20)).await;
        }
    }
}

fn up() -> Status {
    Status { phase: Phase::Connected, catching_up: 0 }
}

async fn ack(ingest: &Ingest, id: &str) {
    let ack = ServerAck::builder().id(id.to_owned()).class("message".into()).from(jid(BEN)).timestamp(time(1_800_000_100));
    play(ingest, &[event(Event::ServerAck(ack.build()))]).await;
}

#[tokio::test]
async fn a_message_waits_offline_goes_once_connected_and_again_under_its_id_after_a_reconnect() {
    let (_folder, ingest) = start("sending-reconnect").await;
    play(&ingest, &[message(BEN, BEN, "B1", 10, text("hi"))]).await;
    let (ben, _) = chat_and_places(&ingest, BEN).await;
    ingest.write(move |b| sends::send_text(b, ben, "3EB0LOOP1", "made up", None)).await.expect("stored").expect("sent");

    let library = Library::default();
    let (status, connected) = watch::channel(Status::START);
    let (stop, stopping) = watch::channel(false);
    let steps = async {
        sleep(Duration::from_millis(300)).await;
        assert!(library.ids().is_empty(), "offline: nothing goes");
        status.send_replace(up());
        timeout(Duration::from_secs(10), library.wait_for(1)).await.expect("written once connected");
        // The connection goes before the ack came: on the next one it goes again, the same ID.
        status.send_replace(Status::START);
        sleep(Duration::from_millis(200)).await;
        status.send_replace(up());
        timeout(Duration::from_secs(10), library.wait_for(2)).await.expect("written again");
        ack(&ingest, "3EB0LOOP1").await;
        sleep(Duration::from_millis(300)).await;
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_sending(&ingest, &library, connected, stopping), steps) })
        .await
        .expect("ends");

    assert_eq!(library.ids(), ["3EB0LOOP1", "3EB0LOOP1"], "never under another ID, and not again after the ack");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 3").await, 0, "nothing left");
    assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = '3EB0LOOP1' AND ack = 1 AND send_error IS NULL").await, 1);
}

#[tokio::test]
async fn messages_of_a_chat_go_in_order_each_after_the_ack_of_the_one_before() {
    let (_folder, ingest) = start("sending-order").await;
    play(&ingest, &[message(BEN, BEN, "B1", 10, text("hi"))]).await;
    let (ben, _) = chat_and_places(&ingest, BEN).await;
    for id in ["3EB0ORD1", "3EB0ORD2", "3EB0ORD3"] {
        ingest.write(move |b| sends::send_text(b, ben, id, "made up", None)).await.expect("stored").expect("sent");
    }
    let library = Library::default();
    let (_status, connected) = watch::channel(up());
    let (stop, stopping) = watch::channel(false);
    let steps = async {
        for (n, id) in ["3EB0ORD1", "3EB0ORD2", "3EB0ORD3"].into_iter().enumerate() {
            timeout(Duration::from_secs(10), library.wait_for(n + 1)).await.expect("written");
            sleep(Duration::from_millis(150)).await;
            assert_eq!(library.ids().len(), n + 1, "the next waits for this one's ack");
            ack(&ingest, id).await;
        }
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_sending(&ingest, &library, connected, stopping), steps) })
        .await
        .expect("ends");
    assert_eq!(library.ids(), ["3EB0ORD1", "3EB0ORD2", "3EB0ORD3"]);
}

/// An idle loop makes no commit: each one is a revision, which wakes the loops again (D1 build: a
/// write every 64 ms while connected, for as long as People ran).
#[tokio::test]
async fn connected_with_nothing_to_send_or_waiting_for_an_ack_it_makes_no_commit() {
    let (_folder, ingest) = start("sending-idle").await;
    play(&ingest, &[message(BEN, BEN, "B1", 10, text("hi"))]).await;
    let (ben, _) = chat_and_places(&ingest, BEN).await;
    let library = Library::default();
    let (_status, connected) = watch::channel(up());
    let (stop, stopping) = watch::channel(false);
    let committed = ingest.committed();
    let steps = async {
        sleep(Duration::from_millis(400)).await;
        let settled = *committed.borrow();
        sleep(Duration::from_millis(1500)).await;
        assert_eq!(*committed.borrow(), settled, "nothing to send: no commit");
        // Two messages: the first is written and waits for its ack, the second waits behind it.
        for id in ["3EB0IDLE1", "3EB0IDLE2"] {
            ingest.write(move |b| sends::send_text(b, ben, id, "made up", None)).await.expect("stored").expect("sent");
        }
        timeout(Duration::from_secs(10), library.wait_for(1)).await.expect("the first is written");
        sleep(Duration::from_millis(400)).await;
        let waiting = *committed.borrow();
        sleep(Duration::from_millis(1500)).await;
        assert_eq!(*committed.borrow(), waiting, "waiting for an ack: no commit");
        assert_eq!(library.ids(), ["3EB0IDLE1"], "the second still waits");
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_sending(&ingest, &library, connected, stopping), steps) })
        .await
        .expect("ends");
}

/// The app quits while a message waits for its ack: on the next start it goes again, under its own ID.
#[tokio::test]
async fn a_message_left_waiting_for_its_ack_at_a_quit_goes_again_under_its_id_after_the_next_start() {
    let (_folder, ingest) = start("sending-quit").await;
    play(&ingest, &[message(BEN, BEN, "B1", 10, text("hi"))]).await;
    let (ben, _) = chat_and_places(&ingest, BEN).await;
    ingest.write(move |b| sends::send_text(b, ben, "3EB0QUIT1", "made up", None)).await.expect("stored").expect("sent");
    let library = Library::default();
    let (_status, connected) = watch::channel(up());
    let (stop, stopping) = watch::channel(false);
    let before_the_quit = async {
        timeout(Duration::from_secs(10), library.wait_for(1)).await.expect("written");
        sleep(Duration::from_millis(200)).await;
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_sending(&ingest, &library, connected, stopping), before_the_quit) })
        .await
        .expect("ends");
    let (_status, connected) = watch::channel(up());
    let (stop, stopping) = watch::channel(false);
    let after_the_start = async {
        timeout(Duration::from_secs(10), library.wait_for(2)).await.expect("written again after the start");
        ack(&ingest, "3EB0QUIT1").await;
        sleep(Duration::from_millis(300)).await;
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_sending(&ingest, &library, connected, stopping), after_the_start) })
        .await
        .expect("ends");
    assert_eq!(library.ids(), ["3EB0QUIT1", "3EB0QUIT1"], "never under another ID, and not again after the ack");
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 3").await, 0, "nothing left");
}

/// Two messages of a chat keep their order through a dropped connection: the first goes again before
/// the second goes at all.
#[tokio::test]
async fn waiting_messages_keep_their_order_through_a_dropped_connection() {
    let (_folder, ingest) = start("sending-drop-order").await;
    play(&ingest, &[message(BEN, BEN, "B1", 10, text("hi"))]).await;
    let (ben, _) = chat_and_places(&ingest, BEN).await;
    for id in ["3EB0DROP1", "3EB0DROP2"] {
        ingest.write(move |b| sends::send_text(b, ben, id, "made up", None)).await.expect("stored").expect("sent");
    }
    let library = Library::default();
    let (status, connected) = watch::channel(up());
    let (stop, stopping) = watch::channel(false);
    let steps = async {
        timeout(Duration::from_secs(10), library.wait_for(1)).await.expect("the first is written");
        status.send_replace(Status::START);
        sleep(Duration::from_millis(200)).await;
        status.send_replace(up());
        timeout(Duration::from_secs(10), library.wait_for(2)).await.expect("written again");
        sleep(Duration::from_millis(150)).await;
        assert_eq!(library.ids(), ["3EB0DROP1", "3EB0DROP1"], "the second still waits for the first's ack");
        ack(&ingest, "3EB0DROP1").await;
        timeout(Duration::from_secs(10), library.wait_for(3)).await.expect("the second is written");
        ack(&ingest, "3EB0DROP2").await;
        sleep(Duration::from_millis(300)).await;
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_sending(&ingest, &library, connected, stopping), steps) })
        .await
        .expect("ends");
    assert_eq!(library.ids(), ["3EB0DROP1", "3EB0DROP1", "3EB0DROP2"]);
    assert_eq!(one(&ingest, "SELECT count(*) FROM outbox WHERE kind = 3").await, 0, "nothing left");
}
#[test]
fn a_link_preview_goes_in_an_extended_text() {
    use crate::engine::links::Link;
    let link = Link { link: "https://example.com/a".into(), title: Some("Made up".into()), description: Some("words".into()), thumbnail: Some(vec![0xFF, 0xD8, 0xFF]), picture: None };
    let sent = Sent { text: "see https://example.com/a", expiry_s: 0, quoted: None, link: Some(&link), forwarded: 0 };
    let message = super::sending::message(&sent);
    let text = message.extended_text_message.as_option().expect("an extended text");
    assert_eq!(text.matched_text.as_deref(), Some("https://example.com/a"));
    assert_eq!((text.title.as_deref(), text.description.as_deref()), (Some("Made up"), Some("words")));
    assert_eq!(text.jpeg_thumbnail.as_deref(), Some(&[0xFF, 0xD8, 0xFF][..]));
    assert_eq!(text.thumbnail_direct_path, None, "no larger picture: the small one only");
    let plain = super::sending::message(&Sent { link: None, ..sent });
    assert_eq!(plain.conversation.as_deref(), Some("see https://example.com/a"), "without one, plain text as before");
}

#[test]
fn a_forwarded_text_and_file_say_so_as_the_phone_sends_them() {
    use super::sending_media::file_message;
    use crate::engine::outgoing::{self, Ready, Uploaded};
    let sent = Sent { text: "made up", expiry_s: 0, quoted: None, link: None, forwarded: 2 };
    let message = super::sending::message(&sent);
    let context = message.extended_text_message.as_option().and_then(|text| text.context_info.as_option()).expect("a context");
    assert_eq!((context.is_forwarded, context.forwarding_score), (Some(true), Some(2)));

    let ready = Ready { kind: outgoing::IMAGE, forwarded: 1, upload: Uploaded { url: "https://mmg.whatsapp.net/v/made-up".into(), ..Default::default() }, ..Default::default() };
    let photo = file_message(&ready, None);
    let image = photo.image_message.as_option().expect("a photo");
    let context = image.context_info.as_option().expect("a context");
    assert_eq!((context.is_forwarded, context.forwarding_score), (Some(true), Some(1)));
    assert_eq!(image.media_key_timestamp, None, "a file whose key time isn't known goes without one");
    let plain = file_message(&Ready { forwarded: 0, ..ready }, None);
    assert!(plain.image_message.as_option().expect("a photo").context_info.as_option().is_none(), "not forwarded, no reply: no context");
}

#[test]
fn a_link_with_its_larger_picture_on_the_media_server_says_where_it_is() {
    use super::sending::{Uploaded, message_with};
    use crate::engine::links::Link;
    let link = Link { link: "https://example.com/a".into(), title: Some("Made up".into()), thumbnail: Some(vec![0xFF, 0xD8, 0xFF]), ..Default::default() };
    let sent = Sent { text: "see https://example.com/a", expiry_s: 0, quoted: None, link: Some(&link), forwarded: 0 };
    let up = Uploaded {
        direct_path: "/made/up/path".into(),
        media_key: vec![1; 32],
        sha256: vec![2; 32],
        enc_sha256: vec![3; 32],
        key_at_s: 1_800_000_000,
        width: 1024,
        height: 576,
    };
    let message = message_with(&sent, Some(&up));
    let text = message.extended_text_message.as_option().expect("an extended text");
    assert_eq!(text.thumbnail_direct_path.as_deref(), Some("/made/up/path"));
    assert_eq!(text.media_key.as_deref(), Some(&[1; 32][..]));
    assert_eq!((text.thumbnail_sha256.as_deref(), text.thumbnail_enc_sha256.as_deref()), (Some(&[2; 32][..]), Some(&[3; 32][..])));
    assert_eq!((text.thumbnail_width, text.thumbnail_height, text.media_key_timestamp), (Some(1024), Some(576), Some(1_800_000_000)));
    assert_eq!(text.jpeg_thumbnail.as_deref(), Some(&[0xFF, 0xD8, 0xFF][..]), "the small one goes too, as the phone's");
}