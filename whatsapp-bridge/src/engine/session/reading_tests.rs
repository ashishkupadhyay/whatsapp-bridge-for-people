//! The read receipts go out while connected, and wait when they can't. Made-up data (SEC-REL-03).

use super::reading::{NotSent, Sender, keep_sending};
use super::status::{Phase, Status};
use crate::engine::ingest::tests::{BEN, GROUP, play, start};
use crate::engine::outbox_tests::{a_group_and_ben, chat_and_places, mark, place};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::timeout;
use whatsapp_rust::{Jid, async_trait};

/// Remembers what it was asked to send; the first try fails.
#[derive(Default)]
struct Phone {
    sent: Mutex<Vec<(String, Option<String>, Vec<String>)>>,
    tries: Mutex<usize>,
    played: Mutex<Vec<(String, Option<String>, Vec<String>)>>,
    /// The server gives no answer about the user's read receipts.
    silent: AtomicBool,
    /// The server's answer: read receipts off.
    off: AtomicBool,
    /// The library's copy of the setting, which picks "read" or "read-self" in a chat of two.
    library_off: AtomicBool,
    /// For each receipt sent in a chat of two, whether the library would send it as read-self.
    to_self: Mutex<Vec<bool>>,
    /// Chats marked read in the phone's chat list, with the time they were read up to.
    chat_reads: Mutex<Vec<(String, i64)>>,
}

#[async_trait]
impl Sender for Phone {
    async fn mark_read(&self, chat: &Jid, sender: Option<&Jid>, ids: &[&str]) -> Result<(), NotSent> {
        let first = {
            let mut tries = self.tries.lock().expect("tries");
            *tries += 1;
            *tries == 1
        };
        if first {
            return Err(NotSent);
        }
        if sender.is_none() {
            self.to_self.lock().expect("to self").push(self.library_off.load(Ordering::SeqCst));
        }
        let ids = ids.iter().map(|&id| id.to_owned()).collect();
        self.sent.lock().expect("sent").push((chat.to_string(), sender.map(Jid::to_string), ids));
        Ok(())
    }

    async fn mark_played(&self, chat: &Jid, sender: Option<&Jid>, ids: &[&str]) -> Result<(), NotSent> {
        if sender.is_none() {
            self.to_self.lock().expect("to self").push(self.library_off.load(Ordering::SeqCst));
        }
        let ids = ids.iter().map(|&id| id.to_owned()).collect();
        self.played.lock().expect("played").push((chat.to_string(), sender.map(Jid::to_string), ids));
        Ok(())
    }

    async fn mark_chat_read(&self, chat: &Jid, last_s: i64) -> Result<(), NotSent> {
        self.chat_reads.lock().expect("chat reads").push((chat.to_string(), last_s));
        Ok(())
    }

    async fn receipts_off_now(&self) -> Option<bool> {
        if self.silent.load(Ordering::SeqCst) { None } else { Some(self.off.load(Ordering::SeqCst)) }
    }

    async fn use_receipts_off(&self, off: bool) -> bool {
        self.library_off.swap(off, Ordering::SeqCst) != off
    }
}

impl Phone {
    async fn wait_for(&self, count: usize) {
        while self.sent.lock().expect("sent").len() < count {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

#[tokio::test]
async fn receipts_go_while_connected_and_wait_after_a_failure() {
    let (_folder, ingest) = start("reading").await;
    play(&ingest, &a_group_and_ben()).await;
    let (ben, places) = chat_and_places(&ingest, BEN).await;
    assert!(mark(&ingest, ben, place(&places, "B2")).await);

    let phone = Phone::default();
    let (status, connected) = watch::channel(Status::START);
    let (stop, stopping) = watch::channel(false);
    let steps = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(*phone.tries.lock().expect("tries"), 0, "not connected yet");
        status.send_replace(Status { phase: Phase::Connected, catching_up: 0 });
        while *phone.tries.lock().expect("tries") == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Ben's failed and waits half a minute. The group's goes soon after it was read.
        let (group, places) = chat_and_places(&ingest, GROUP).await;
        assert!(mark(&ingest, group, place(&places, "G5")).await);
        timeout(Duration::from_secs(10), phone.wait_for(2)).await.expect("the group's went");
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_sending(&ingest, &phone, connected, stopping), steps) })
        .await
        .expect("ends");

    let sent = phone.sent.into_inner().expect("sent");
    let to = |who: &str, ids: &[&str]| (GROUP.to_owned(), Some(who.to_owned()), ids.iter().map(|&id| id.to_owned()).collect());
    assert_eq!(sent, [to(crate::engine::ingest::tests::ANA, &["G1", "G3"]), to(BEN, &["G2", "G5"])]);
    let waiting = ingest.store().read(|c| crate::engine::testing::number(c, "SELECT count(*) FROM outbox WHERE attempts = 1"));
    assert_eq!(waiting.await.expect("read"), 1, "Ben's, for the next try");
}

/// C3b (plan C3 decision 4): a voice note played on the PC tells the sender once, through the outbox.
#[tokio::test]
async fn a_voice_note_played_here_tells_its_sender_once() {
    use crate::engine::ingest::tests::{ANA, message, voice};
    let (_folder, ingest) = start("played").await;
    play(&ingest, &[message(GROUP, ANA, "V1", 10, voice()), message(BEN, BEN, "V2", 11, voice())]).await;
    let id = |wa_id: &'static str| {
        let ingest = &ingest;
        async move {
            let found = ingest.store().read(move |c| crate::engine::store::sql::row!(c, diesel::sql_types::BigInt, "SELECT msg_id FROM message WHERE wa_id = ?", wa_id));
            found.await.expect("read").expect("one")
        }
    };
    for wa_id in ["V1", "V2"] {
        let note = id(wa_id).await;
        assert!(ingest.write(move |b| crate::engine::outbox::mark_played(b, note)).await.expect("written"));
    }

    let phone = Phone { tries: Mutex::new(1), ..Phone::default() };
    let (_status, connected) = watch::channel(Status { phase: Phase::Connected, catching_up: 0 });
    let (stop, stopping) = watch::channel(false);
    let steps = async {
        while phone.played.lock().expect("played").len() < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(10), async { tokio::join!(keep_sending(&ingest, &phone, connected, stopping), steps) })
        .await
        .expect("ends");
    let played = phone.played.into_inner().expect("played");
    let ids = |id: &str| vec![id.to_owned()];
    assert_eq!(played, [(GROUP.to_owned(), Some(ANA.to_owned()), ids("V1")), (BEN.to_owned(), None, ids("V2"))]);
    let left = ingest.store().read(|c| crate::engine::testing::number(c, "SELECT count(*) FROM outbox"));
    assert_eq!(left.await.expect("read"), 0, "sent, so gone");
}

/// C4 retest 2 (SEC-PRIV-02): while the user's read receipts are off, nobody else gets a read receipt.
/// In a chat of two the library sends read-self only if its copy of the setting says off, and it
/// learns that once per connect; so People asks the server before those receipts go and tells the
/// library. A change on the phone applies to the next read, without a reconnect. Without an answer
/// they wait, and groups, which the setting doesn't cover, still go.
#[tokio::test]
async fn while_read_receipts_are_off_nobody_else_gets_a_read_receipt() {
    use crate::engine::ingest::tests::{message, text, voice};
    let (_folder, ingest) = start("reading-privacy").await;
    play(&ingest, &a_group_and_ben()).await;
    let (ben, places) = chat_and_places(&ingest, BEN).await;
    assert!(mark(&ingest, ben, place(&places, "B2")).await);

    // Off on the phone; the library still thinks on, as after a change while connected.
    let phone = Phone { tries: Mutex::new(1), ..Phone::default() };
    phone.off.store(true, Ordering::SeqCst);
    let (_status, connected) = watch::channel(Status { phase: Phase::Connected, catching_up: 0 });
    let (stop, stopping) = watch::channel(false);
    let held = || {
        let ingest = &ingest;
        async move { ingest.store().read(|c| crate::engine::testing::number(c, "SELECT count(*) FROM outbox WHERE attempts > 0")).await.expect("read") }
    };
    let steps = async {
        timeout(Duration::from_secs(10), phone.wait_for(1)).await.expect("Ben's went");
        // Turned on on the phone while connected: the next read uses it.
        phone.off.store(false, Ordering::SeqCst);
        play(&ingest, &[message(BEN, BEN, "B3", 22, text("again"))]).await;
        let (_, places) = chat_and_places(&ingest, BEN).await;
        assert!(mark(&ingest, ben, place(&places, "B3")).await);
        timeout(Duration::from_secs(10), phone.wait_for(2)).await.expect("the second went");
        // Off again, and now the server doesn't answer: Ben's waits; the group's goes.
        phone.off.store(true, Ordering::SeqCst);
        phone.silent.store(true, Ordering::SeqCst);
        play(&ingest, &[message(BEN, BEN, "B4", 23, text("later")), message(BEN, BEN, "V1", 24, voice())]).await;
        let (_, places) = chat_and_places(&ingest, BEN).await;
        assert!(mark(&ingest, ben, place(&places, "V1")).await);
        let voice_note = ingest.store().read(|c| crate::engine::store::sql::row!(c, diesel::sql_types::BigInt, "SELECT msg_id FROM message WHERE wa_id = 'V1'"));
        let voice_note = voice_note.await.expect("read").expect("one");
        assert!(ingest.write(move |b| crate::engine::outbox::mark_played(b, voice_note)).await.expect("written"));
        let (group, places) = chat_and_places(&ingest, GROUP).await;
        assert!(mark(&ingest, group, place(&places, "G5")).await);
        timeout(Duration::from_secs(10), phone.wait_for(3)).await.expect("the group's went");
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while held().await < 2 {
            assert!(std::time::Instant::now() < deadline, "Ben's read and played wait");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_sending(&ingest, &phone, connected, stopping), steps) })
        .await
        .expect("ends");

    let sent = phone.sent.into_inner().expect("sent");
    // Ben's two reads, then the group's, one per sender: nothing of Ben's while the server was silent.
    let chats: Vec<&str> = sent.iter().map(|(chat, _, _)| chat.as_str()).collect();
    assert_eq!(chats, [BEN, BEN, GROUP, GROUP], "{sent:?}");
    assert!(phone.played.into_inner().expect("played").is_empty(), "the played receipt waits too");
    assert_eq!(phone.to_self.into_inner().expect("to self"), [true, false], "read-self while off, read once on");
}
/// C4 (Ashish's yes of 25 Dec): reading a chat marked unread on the phone marks it read there too,
/// once, after its receipts; with read receipts off those stay read-self, so nobody else learns of it.
#[tokio::test]
async fn a_chat_marked_unread_is_marked_read_on_the_phone_and_nobody_else_is_told() {
    use crate::engine::ingest::tests::mark_read;
    let (_folder, ingest) = start("reading-marked").await;
    play(&ingest, &a_group_and_ben()).await;
    let (ben, places) = chat_and_places(&ingest, BEN).await;
    play(&ingest, &[mark_read(BEN, false, 21, 100)]).await;
    assert!(mark(&ingest, ben, place(&places, "B2")).await);

    let phone = Phone { tries: Mutex::new(1), ..Phone::default() };
    phone.off.store(true, Ordering::SeqCst);
    let (_status, connected) = watch::channel(Status { phase: Phase::Connected, catching_up: 0 });
    let (stop, stopping) = watch::channel(false);
    let steps = async {
        while phone.chat_reads.lock().expect("chat reads").is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Nothing more goes, whatever is stored next.
        play(&ingest, &[message_in_group()]).await;
        tokio::time::sleep(Duration::from_millis(600)).await;
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(10), async { tokio::join!(keep_sending(&ingest, &phone, connected, stopping), steps) })
        .await
        .expect("ends");
    let b2 = place(&places, "B2").ts_ms / 1000;
    assert_eq!(phone.chat_reads.into_inner().expect("chat reads"), [(BEN.to_owned(), b2)], "once");
    assert_eq!(phone.to_self.into_inner().expect("to self"), [true], "read-self: Ben gets no read receipt");
    let left = ingest.store().read(|c| crate::engine::testing::number(c, "SELECT count(*) FROM outbox"));
    assert_eq!(left.await.expect("read"), 0);
}

fn message_in_group() -> crate::engine::ingest::tests::Step {
    use crate::engine::ingest::tests::{ANA, message, text};
    message(GROUP, ANA, "G6", 30, text("later"))
}

/// An idle loop makes no commit and asks the server nothing (the D1 build's sending loop woke itself
/// every 64 ms; this one must not either).
#[tokio::test]
async fn connected_with_nothing_due_it_makes_no_commit_and_sends_nothing() {
    let (_folder, ingest) = start("reading-idle").await;
    play(&ingest, &a_group_and_ben()).await;
    let phone = Phone::default();
    let (_status, connected) = watch::channel(Status { phase: Phase::Connected, catching_up: 0 });
    let (stop, stopping) = watch::channel(false);
    let committed = ingest.committed();
    let steps = async {
        tokio::time::sleep(Duration::from_millis(400)).await;
        let settled = *committed.borrow();
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(*committed.borrow(), settled, "no commit");
        stop.send_replace(true);
    };
    timeout(Duration::from_secs(30), async { tokio::join!(keep_sending(&ingest, &phone, connected, stopping), steps) })
        .await
        .expect("ends");
    assert_eq!(*phone.tries.lock().expect("tries"), 0, "no receipt to send");
    assert!(phone.chat_reads.lock().expect("chat reads").is_empty());
}