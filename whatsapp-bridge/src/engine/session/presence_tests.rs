//! The user's presence and typing (plan-09 D2, part 2), with a made-up library and people.

use super::presence::{Presenter, Wanted, address, keep_in_step, typing};
use super::status::{Phase, Status};
use crate::engine::ingest::Ingest;
use crate::engine::ingest::tests::{BEN, GROUP, message, play, start, text};
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::watch;
use whatsapp_rust::{Jid, async_trait};

#[derive(Default)]
struct Library {
    said: Mutex<Vec<String>>,
}

impl Library {
    fn said(&self) -> Vec<String> {
        std::mem::take(&mut *self.said.lock().expect("said"))
    }
}

#[async_trait]
impl Presenter for Library {
    async fn set_present(&self, present: bool) -> bool {
        self.said.lock().expect("said").push(if present { "available" } else { "unavailable" }.to_owned());
        true
    }

    async fn subscribe(&self, jid: &Jid) -> bool {
        self.said.lock().expect("said").push(format!("subscribe {jid}"));
        true
    }

    async fn chat_state(&self, to: &Jid, typing: bool) -> bool {
        self.said.lock().expect("said").push(format!("{} {to}", if typing { "composing" } else { "paused" }));
        true
    }
}

async fn number(ingest: &Ingest, sql: &str) -> i64 {
    let sql = sql.to_owned();
    ingest.store().read(move |c| crate::engine::testing::number(c, &sql)).await.expect("read")
}

async fn chats(ingest: &Ingest) -> (i64, i64) {
    play(ingest, &[message(BEN, BEN, "B1", 10, text("hi")), message(GROUP, BEN, "G1", 11, text("all"))]).await;
    let ben = number(ingest, &format!("SELECT c.chat_id FROM chat AS c JOIN person_jid AS j ON j.person_id = c.person_id WHERE j.jid = '{BEN}'")).await;
    let group = number(ingest, &format!("SELECT chat_id FROM chat WHERE jid = '{GROUP}'")).await;
    (ben, group)
}

fn connected() -> Status {
    Status { phase: Phase::Connected, ..Status::START }
}

async fn settle() {
    tokio::time::sleep(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn online_only_while_present_and_told_again_on_each_connection() {
    let (_folder, ingest) = start("presence-online").await;
    let (ben, _) = chats(&ingest).await;
    let library = Library::default();
    let (status, watched) = watch::channel(Status::START);
    let (wanted, asked) = watch::channel(Wanted::default());
    let (stop, stopping) = watch::channel(false);
    let running = keep_in_step(&ingest, &library, watched, asked, stopping);
    let test = async {
        settle().await;
        assert!(library.said().is_empty(), "nothing while offline");
        status.send_replace(connected());
        settle().await;
        assert_eq!(library.said(), ["unavailable"], "a new connection: away until the window is active");
        wanted.send_replace(Wanted { present: true, chat: ben });
        settle().await;
        assert_eq!(library.said(), ["available".to_owned(), format!("subscribe {BEN}")], "online, and the open chat's person");
        wanted.send_replace(Wanted { present: true, chat: 0 });
        wanted.send_replace(Wanted { present: true, chat: ben });
        settle().await;
        assert!(library.said().is_empty(), "subscribed once a run: the library keeps it over reconnects");
        wanted.send_replace(Wanted { present: false, chat: ben });
        settle().await;
        assert_eq!(library.said(), ["unavailable"], "minimised or in the tray");
        status.send_replace(Status::START);
        settle().await;
        status.send_replace(connected());
        settle().await;
        assert_eq!(library.said(), ["unavailable"], "told again on the next connection");
        let _ = stop.send(true);
    };
    tokio::join!(running, test);
}

#[tokio::test]
async fn typing_goes_only_while_connected_and_present_and_never_to_oneself() {
    let (_folder, ingest) = start("presence-typing").await;
    let (ben, group) = chats(&ingest).await;
    let library = Library::default();
    let (status, watched) = watch::channel(Status::START);
    let here = Wanted { present: true, chat: ben };
    assert!(!typing(&ingest, &library, &watched, here, ben, true).await, "offline: nothing, and nothing kept");
    status.send_replace(connected());
    assert!(typing(&ingest, &library, &watched, here, ben, true).await);
    assert!(typing(&ingest, &library, &watched, here, group, false).await);
    assert_eq!(library.said(), [format!("composing {BEN}"), format!("paused {GROUP}")]);
    assert!(!typing(&ingest, &library, &watched, Wanted { present: false, chat: ben }, ben, true).await, "away: no typing");
    assert!(typing(&ingest, &library, &watched, Wanted { present: false, chat: ben }, ben, false).await, "but paused goes");
    library.said();
    let made = crate::engine::batch::write(ingest.store(), 1, |b| {
        crate::engine::store::sql::row!(b.c, diesel::sql_types::BigInt, "INSERT INTO chat (kind, person_id) VALUES (0, 0) RETURNING chat_id")
    });
    let me = made.await.expect("stored").0.expect("a chat");
    let none = ingest.store().read(move |c| address(c, me)).await.expect("read");
    assert_eq!(none, None, "the chat with oneself takes no typing");
    assert!(!typing(&ingest, &library, &watched, here, me, true).await);
    assert!(library.said().is_empty());
}
