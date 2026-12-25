//! Old group notices that read "Someone created / renamed / described the group" (UX-CHAT-68, schema
//! 11): WhatsApp's server is asked who made the group and who set its name and description, so that
//! `groups::who_did_it` can name them. Asked only when the user opens one of those groups, once per
//! group, one ask at a time and at least `BETWEEN` apart, and only while connected. After an ask
//! that failed (no answer, or a rate limit), nothing more is asked until People starts again.

use super::recover::{NoAnswer, Server};
use super::status::{Phase, Status};
use crate::engine::ingest::{Ingest, groups};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::{Mutex, watch};
use tokio::time::{Instant, sleep};
use whatsapp_rust::{Client, Jid};

/// Between two asks. Asking too often can end in a ban.
const BETWEEN: Duration = Duration::from_secs(20);

#[derive(Default)]
pub(super) struct Gate {
    last: Option<Instant>,
    stopped: bool,
}

pub(super) struct Notices {
    ingest: Arc<Ingest>,
    client: Weak<Client>,
    status: watch::Receiver<Status>,
    gate: Arc<Mutex<Gate>>,
}

impl Notices {
    pub(super) fn new(ingest: Arc<Ingest>, client: Weak<Client>, status: watch::Receiver<Status>) -> Self {
        Self { ingest, client, status, gate: Arc::default() }
    }

    /// The user opened `chat`.
    pub(super) fn opened(&self, chat: i64) -> impl Future<Output = ()> + Send + 'static {
        let (ingest, client, status, gate) = (self.ingest.clone(), self.client.clone(), self.status.clone(), self.gate.clone());
        async move {
            let Some(client) = client.upgrade() else { return };
            ask(&ingest, &*client, &status, &gate, chat).await;
        }
    }
}

pub(super) async fn ask(ingest: &Ingest, server: &impl Server, status: &watch::Receiver<Status>, gate: &Mutex<Gate>, chat: i64) {
    // One at a time: a second open waits here, then finds out whether it is still due.
    let mut gate = gate.lock().await;
    if gate.stopped || status.borrow().phase != Phase::Connected {
        return;
    }
    let Ok(Some(group)) = ingest.store().read(move |c| groups::notices_due(c, chat)).await else { return };
    let Ok(id) = group.parse::<Jid>() else { return };
    if let Some(last) = gate.last {
        sleep(BETWEEN.saturating_sub(last.elapsed())).await;
    }
    gate.last = Some(Instant::now());
    match server.groups(&[id]).await {
        Ok(found) => {
            let answer = found.into_iter().find(|answer| answer.id.to_string() == group);
            let _ = ingest.write(move |b| groups::notices_answered(b, chat, answer.as_ref())).await;
        }
        Err(NoAnswer) => {
            gate.stopped = true;
            let _ = ingest.write(|b| Ok(b.count("notices_ask_stopped"))).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::ingest::tests::one;
    use crate::engine::testing::Folder;
    use diesel::connection::SimpleConnection;
    use std::sync::Mutex as Plain;
    use whatsapp_rust::features::GroupMetadata;
    use whatsapp_rust::{WAPatchName, async_trait};

    const GROUP: &str = "123456@g.us";
    const OTHER: &str = "654321@g.us";
    const ANA: &str = "491111@s.whatsapp.net";

    /// Answers with Ana as the maker; fails when `failing`.
    struct MadeUp {
        asked: Plain<Vec<String>>,
        failing: bool,
    }

    #[async_trait]
    impl Server for MadeUp {
        async fn send_again(&self, _: &[WAPatchName]) -> Result<Vec<WAPatchName>, NoAnswer> {
            Err(NoAnswer)
        }

        async fn groups(&self, groups: &[Jid]) -> Result<Vec<GroupMetadata>, NoAnswer> {
            self.asked.lock().expect("asked").extend(groups.iter().map(Jid::to_string));
            if self.failing {
                return Err(NoAnswer);
            }
            let id = groups[0].clone();
            Ok(vec![GroupMetadata { id, creator: Some(ANA.parse().expect("ID")), ..Default::default() }])
        }
    }

    /// Two groups with a "Someone created" notice each, due as schema 11 leaves them; a third without.
    async fn store(name: &str) -> (Folder, Ingest) {
        let folder = Folder::new(name);
        let ingest = Ingest::new(Arc::new(folder.open()));
        let rows = format!(
            r#"INSERT INTO chat (chat_id, kind, jid, notices_ask) VALUES (1, 1, '{GROUP}', 1), (2, 1, '{OTHER}', 1), (3, 1, '9@g.us', 0);
               INSERT INTO message (msg_id, chat_id, sender_key, wa_id, ts_ms, local_ts_ms, kind, details)
               SELECT chat_id, chat_id, 0, 'H' || chat_id, 1000, 1, 16, '{{"type":"GROUP_CREATE","values":[],"by":"unknown"}}' FROM chat;"#
        );
        ingest.store().write(move |c| Ok(c.batch_execute(&rows)?)).await.expect("rows");
        (folder, ingest)
    }

    #[tokio::test]
    async fn only_an_opened_group_is_asked_about_once_and_apart() {
        let (_folder, ingest) = store("notices-ask").await;
        let server = MadeUp { asked: Plain::default(), failing: false };
        let (status, connected) = watch::channel(Status::START);
        let gate = Mutex::default();
        ask(&ingest, &server, &connected, &gate, 1).await;
        assert!(server.asked.lock().expect("asked").is_empty(), "not connected");

        status.send_replace(Status { phase: Phase::Connected, catching_up: 0 });
        tokio::time::pause();
        let start = Instant::now();
        for chat in [1, 1, 3, 2] {
            ask(&ingest, &server, &connected, &gate, chat).await;
        }
        assert_eq!(*server.asked.lock().expect("asked"), [GROUP, OTHER], "once each; the third had nothing to ask");
        assert!(start.elapsed() >= BETWEEN, "the second waited");
        assert_eq!(one(&ingest, "SELECT count(*) FROM chat WHERE notices_ask = 2").await, 2);
        let named = "SELECT count(*) FROM message AS m JOIN person AS p ON p.person_id = m.sender_key
                     WHERE p.pn = '491111@s.whatsapp.net' AND json_extract(m.details, '$.by') IS NULL";
        assert_eq!(one(&ingest, named).await, 2);
        assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE json_extract(details, '$.by') = 'unknown'").await, 1, "the group never opened");
    }

    #[tokio::test]
    async fn after_a_failed_ask_nothing_more_is_asked() {
        let (_folder, ingest) = store("notices-fail").await;
        let server = MadeUp { asked: Plain::default(), failing: true };
        let (_status, connected) = watch::channel(Status { phase: Phase::Connected, catching_up: 0 });
        let gate = Mutex::default();
        ask(&ingest, &server, &connected, &gate, 1).await;
        ask(&ingest, &server, &connected, &gate, 2).await;
        assert_eq!(*server.asked.lock().expect("asked"), [GROUP]);
        assert_eq!(one(&ingest, "SELECT count(*) FROM chat WHERE notices_ask = 1").await, 2, "asked again after a restart");
    }
}
