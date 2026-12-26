//! The user's own presence and typing (plan-09 D2, part 2).
//!
//! People is "online" only while its window is active, as WhatsApp's own desktop app: minimised, in
//! the tray or behind another window it is unavailable (the app says which, `pe_present`). The
//! library shows nothing by itself (`PresencePolicy::Manual`, SEC-PRIV-02). WhatsApp applies the
//! user's "Last seen and online" setting to what others see; People sends nothing around it.
//!
//! While the user is there, the open chat of two is subscribed to, as on WhatsApp Web, so that its
//! person's typing comes. "typing…" goes to a chat only while the user types in it with the window
//! active (`pe_typing`), never for opening a chat or for a draft coming back; it is sent and not
//! stored, and dropped while offline.

use super::status::{Phase, Status};
use crate::engine::ingest::{Ingest, stopped};
use crate::engine::store::StoreError;
use crate::engine::store::sql::{row, rows};
use diesel::sql_types::{BigInt, Text};
use diesel::sqlite::SqliteConnection;
use std::collections::HashSet;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::timeout;
use whatsapp_rust::features::ChatStateType;
use whatsapp_rust::{Client, Jid, async_trait};

/// A presence or subscription that failed is tried again after this, or at the next change.
const AGAIN: Duration = Duration::from_secs(30);
/// The longest a stanza may take to go out.
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// What the app says: the user is at the window (`present`), with chat `chat` open (0 none).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Wanted {
    pub(crate) present: bool,
    pub(crate) chat: i64,
}

/// Who sends them. The tests have their own.
#[async_trait]
pub(super) trait Presenter: Send + Sync {
    async fn set_present(&self, present: bool) -> bool;
    async fn subscribe(&self, jid: &Jid) -> bool;
    async fn chat_state(&self, to: &Jid, typing: bool) -> bool;
}

#[async_trait]
impl Presenter for Client {
    async fn set_present(&self, present: bool) -> bool {
        let presence = self.presence();
        let sent = if present { timeout(WRITE_TIMEOUT, presence.set_available()).await } else { timeout(WRITE_TIMEOUT, presence.set_unavailable()).await };
        matches!(sent, Ok(Ok(())))
    }

    async fn subscribe(&self, jid: &Jid) -> bool {
        matches!(timeout(WRITE_TIMEOUT, self.presence().subscribe(jid.clone())).await, Ok(Ok(())))
    }

    async fn chat_state(&self, to: &Jid, typing: bool) -> bool {
        let state = if typing { ChatStateType::Composing } else { ChatStateType::Paused };
        matches!(timeout(WRITE_TIMEOUT, self.chatstate().send(to, state)).await, Ok(Ok(())))
    }
}

/// Where typing in `chat` goes: the group, or the other person, the LID first, as texts go. None for
/// a chat the user can't write in, a broadcast list and the chat with oneself.
pub(crate) fn address(c: &mut SqliteConnection, chat: i64) -> Result<Option<String>, StoreError> {
    let writing = crate::engine::sends::writing_sql("ch");
    let yes = crate::engine::sends::Writing::Yes as i64;
    row!(
        c,
        Text,
        &format!(
            "SELECT coalesce(ch.jid, p.lid, p.pn) FROM chat AS ch LEFT JOIN person AS p ON p.person_id = ch.person_id
             WHERE ch.chat_id = ? AND ch.deleted_ms = 0 AND ch.kind <> 2 AND coalesce(ch.person_id, -1) <> 0
               AND {writing} = ? AND coalesce(ch.jid, p.lid, p.pn) IS NOT NULL"
        ),
        chat,
        yes,
    )
}

/// The IDs of the other person in chat `chat`, to subscribe to; none in a group or with oneself.
fn peer_ids(c: &mut SqliteConnection, chat: i64) -> Result<Vec<String>, StoreError> {
    let person: Option<i64> = row!(c, BigInt, "SELECT person_id FROM chat WHERE chat_id = ? AND kind = 0 AND person_id > 0", chat)?;
    let Some(person) = person else { return Ok(Vec::new()) };
    rows::<Text, String>(c, "SELECT jid FROM person_jid WHERE person_id = ? ORDER BY jid", &[person.into()])
}

fn connected(status: &watch::Receiver<Status>) -> bool {
    status.borrow().phase == Phase::Connected
}

/// Keeps WhatsApp told of the user's presence, and subscribed to the open chat's person, until `stop`.
pub(super) async fn keep_in_step(
    ingest: &Ingest,
    presenter: &impl Presenter,
    mut status: watch::Receiver<Status>,
    mut wanted: watch::Receiver<Wanted>,
    stop: watch::Receiver<bool>,
) {
    // The library subscribes again by itself after a reconnect: once a run is enough.
    let mut subscribed = HashSet::new();
    loop {
        tokio::select! {
            up = status.wait_for(|status| status.phase == Phase::Connected) => if up.is_err() { return },
            () = stopped(stop.clone()) => return,
        }
        // A new connection knows nothing of the last one's presence.
        let mut told: Option<bool> = None;
        while connected(&status) {
            let now = *wanted.borrow_and_update();
            let mut failed = false;
            if told != Some(now.present) {
                if presenter.set_present(now.present).await {
                    told = Some(now.present);
                } else {
                    failed = true;
                }
            }
            if now.present && now.chat > 0 && !subscribed.contains(&now.chat) {
                let ids = ingest.store().read(move |c| peer_ids(c, now.chat)).await.unwrap_or_default();
                let mut all = true;
                for jid in ids.iter().filter_map(|id| id.parse::<Jid>().ok()) {
                    all &= presenter.subscribe(&jid).await;
                }
                if all {
                    subscribed.insert(now.chat);
                } else {
                    failed = true;
                }
            }
            let again = async {
                if failed {
                    tokio::time::sleep(AGAIN).await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            tokio::select! {
                changed = wanted.changed() => if changed.is_err() { return },
                changed = status.changed() => if changed.is_err() { return },
                () = again => {}
                () = stopped(stop.clone()) => return,
            }
        }
    }
}

/// The user types in `chat` (`typing`), or stopped. Sent only while connected, and "typing…" only
/// while the user is there; nothing is kept for later.
pub(super) async fn typing(
    ingest: &Ingest,
    presenter: &impl Presenter,
    status: &watch::Receiver<Status>,
    wanted: Wanted,
    chat: i64,
    typing: bool,
) -> bool {
    if !connected(status) || (typing && !wanted.present) {
        return false;
    }
    let Some(to) = ingest.store().read(move |c| address(c, chat)).await.ok().flatten() else { return false };
    let Ok(to) = to.parse::<Jid>() else { return false };
    presenter.chat_state(&to, typing).await
}
