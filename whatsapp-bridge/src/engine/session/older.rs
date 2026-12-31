//! Older messages from the phone, on the user's click (plan-09 E3, `UX-CHAT-45`, `REL-SYNC-03`).
//!
//! The library asks the phone for the 50 messages before the chat's oldest one here
//! (`fetch_message_history`); the phone answers with a history chunk of its own kind, which goes through
//! the one ingest path (`history.rs`: stored as read, no unread count, no notification, no move in the
//! list). The core keeps WhatsApp's limits: one request per chat at a time, 10 s between requests for
//! one chat, 20 a minute in all, and after 10 unanswered requests in a row none for 2 hours. Nothing is
//! asked on its own. Nothing of the chat or its messages is logged (SEC-LOG-01).

use super::status::{Phase, Status};
use crate::engine::ingest::history::Older;
use crate::engine::ingest::{Ingest, OlderNews};
use crate::engine::store::StoreError;
use crate::engine::store::sql::row;
use diesel::sql_types::{BigInt, Nullable, Text};
use diesel::sqlite::SqliteConnection;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, watch};
use whatsapp_rust::{Client, Jid, async_trait};

/// Messages a request asks for, as WhatsApp's own clients.
pub(crate) const PER_REQUEST: i32 = 50;
/// The phone's time to answer, as WhatsApp's own clients wait.
const ANSWER: Duration = Duration::from_secs(10);
/// Once the answer came, the most its storing may take: it waits behind other history.
const STORING: Duration = Duration::from_secs(60);
/// Between two requests for one chat.
const PER_CHAT: Duration = Duration::from_secs(10);
/// Requests a minute in all.
const PER_MINUTE: usize = 20;
/// Unanswered requests in a row before a pause, and the pause, as WhatsApp's defaults.
const FAILURES: u32 = 10;
const PAUSE: Duration = Duration::from_secs(2 * 60 * 60);

/// What a request came to; the app's words for each are in `UX-CHAT-45`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Answer {
    /// Messages came; `added` of them are new here.
    Got { added: i64 },
    /// The phone has nothing older: "No older messages on your phone".
    NothingOlder,
    /// The phone didn't answer in time: "Your phone didn't answer. Try again".
    NoAnswer,
    /// A request for this chat waits already.
    Waiting,
    /// Too soon after the last one for this chat, or the minute's or the pause's limit.
    TooSoon,
    /// Not connected: nothing is asked or kept for later.
    Offline,
    /// The chat has no address to ask about (a broadcast list, an unknown chat).
    NoChat,
}

impl Answer {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Got { .. } => "got",
            Self::NothingOlder => "none",
            Self::NoAnswer => "noAnswer",
            Self::Waiting => "waiting",
            Self::TooSoon => "tooSoon",
            Self::Offline => "offline",
            Self::NoChat => "noChat",
        }
    }
}

/// The chat's oldest message here, which the phone answers from.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Anchor {
    pub(crate) wa_id: String,
    pub(crate) from_me: bool,
    pub(crate) ts_ms: i64,
}

/// Who asks the phone. The tests have their own.
#[async_trait]
pub(super) trait Asker: Send + Sync {
    /// The request's ID, `Err` when it couldn't go out.
    async fn ask(&self, chat: &Jid, anchor: &Anchor, count: i32) -> Result<String, ()>;
}

#[async_trait]
impl Asker for Arc<Client> {
    async fn ask(&self, chat: &Jid, anchor: &Anchor, count: i32) -> Result<String, ()> {
        let asking = self.fetch_message_history(chat, &anchor.wa_id, anchor.from_me, anchor.ts_ms, count);
        match tokio::time::timeout(ANSWER, asking).await {
            Ok(Ok(id)) => Ok(id),
            _ => Err(()),
        }
    }
}

/// WhatsApp's limits, in memory: they start again with the app, as on the phone.
#[derive(Default)]
pub(crate) struct Limits {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    waiting: HashSet<i64>,
    last: HashMap<i64, Instant>,
    minute: VecDeque<Instant>,
    failures: u32,
    paused_until: Option<Instant>,
}

impl Limits {
    /// Takes a request for `chat` at `now`, or says why not.
    pub(super) fn take(&self, chat: i64, now: Instant) -> Result<(), Answer> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.waiting.contains(&chat) {
            return Err(Answer::Waiting);
        }
        if state.paused_until.is_some_and(|until| now < until)
            || state.last.get(&chat).is_some_and(|&last| now.duration_since(last) < PER_CHAT)
        {
            return Err(Answer::TooSoon);
        }
        while state.minute.front().is_some_and(|&at| now.duration_since(at) >= Duration::from_secs(60)) {
            state.minute.pop_front();
        }
        if state.minute.len() >= PER_MINUTE {
            return Err(Answer::TooSoon);
        }
        state.minute.push_back(now);
        state.last.insert(chat, now);
        state.waiting.insert(chat);
        Ok(())
    }

    /// The request for `chat` ended with `answer`, at `now`.
    pub(super) fn ended(&self, chat: i64, answer: Answer, now: Instant) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.waiting.remove(&chat);
        if answer == Answer::NoAnswer {
            state.failures += 1;
            if state.failures >= FAILURES {
                state.failures = 0;
                state.paused_until = Some(now + PAUSE);
            }
        } else {
            state.failures = 0;
        }
    }
}

/// Where to ask and from which message: the group, or the other person, the LID first as texts go;
/// the oldest message with a WhatsApp ID. `None` without an address.
fn anchor(c: &mut SqliteConnection, chat: i64) -> Result<Option<(String, Anchor)>, StoreError> {
    let address: Option<String> = row!(
        c,
        Text,
        "SELECT coalesce(ch.jid, p.lid, p.pn) FROM chat AS ch LEFT JOIN person AS p ON p.person_id = ch.person_id
         WHERE ch.chat_id = ? AND ch.deleted_ms = 0 AND ch.kind <> 2 AND coalesce(ch.jid, p.lid, p.pn) IS NOT NULL",
        chat,
    )?;
    let Some(address) = address else { return Ok(None) };
    let oldest: Option<(Option<String>, i64, i64)> = row!(
        c,
        (Nullable<Text>, BigInt, BigInt),
        "SELECT wa_id, sender_key, ts_ms FROM message WHERE chat_id = ? AND kind <> 0 AND wa_id IS NOT NULL
         ORDER BY ts_ms, msg_id LIMIT 1",
        chat,
    )?;
    // Without a message the phone answers from now.
    let anchor = oldest.map_or_else(Anchor::default, |(wa_id, sender, ts_ms)| Anchor {
        wa_id: wa_id.unwrap_or_default(),
        from_me: sender == crate::engine::identity::ME,
        ts_ms,
    });
    Ok(Some((address, anchor)))
}

/// Asks the phone for the messages before chat `chat`'s oldest one, and waits for them to be stored.
pub(super) async fn request(
    ingest: &Ingest,
    asker: &impl Asker,
    status: &watch::Receiver<Status>,
    limits: &Limits,
    chat: i64,
) -> Result<Answer, StoreError> {
    if status.borrow().phase != Phase::Connected {
        return Ok(Answer::Offline);
    }
    let Some((address, anchor)) = ingest.store().read(move |c| anchor(c, chat)).await? else { return Ok(Answer::NoChat) };
    let Ok(jid) = address.parse::<Jid>() else { return Ok(Answer::NoChat) };
    if let Err(answer) = limits.take(chat, Instant::now()) {
        return Ok(answer);
    }
    // Listening before asking: an answer can't come before it is heard.
    let news = ingest.older();
    let answer = match asker.ask(&jid, &anchor, PER_REQUEST).await {
        Ok(id) => wait(news, chat, &id).await,
        Err(()) => Answer::NoAnswer,
    };
    limits.ended(chat, answer, Instant::now());
    let by = if jid.is_lid() { "LID" } else if jid.server == "g.us" { "group" } else { "number" };
    crate::bridge_log(crate::BRIDGE_LOG_INFO, &format!("older messages: a request by {by} answered {}", answer.name()));
    Ok(answer)
}

/// The phone's answer for `chat`: its arrival within `ANSWER`, then its storing within `STORING`. An
/// answer whose chunk has nothing for the chat says there is nothing older. One that names no request
/// counts too, as the phone's answer may not say which request it answers.
async fn wait(mut news: broadcast::Receiver<OlderNews>, chat: i64, request: &str) -> Answer {
    let stored = |older: Older| if older.added > 0 || !older.nothing_older { Answer::Got { added: older.added } } else { Answer::NothingOlder };
    let came = tokio::time::timeout(ANSWER, async {
        loop {
            match news.recv().await {
                Ok(OlderNews::Stored(older)) if older.chat == chat => return Some(stored(older)),
                Ok(OlderNews::Came(id)) if id.as_deref().is_none_or(|id| id == request) => return None,
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => return Some(Answer::NoAnswer),
            }
        }
    })
    .await;
    match came {
        Err(_) => Answer::NoAnswer,
        Ok(Some(answer)) => answer,
        Ok(None) => tokio::time::timeout(STORING, async {
            loop {
                match news.recv().await {
                    Ok(OlderNews::Stored(older)) if older.chat == chat => return stored(older),
                    Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                    Err(broadcast::error::RecvError::Closed) => return Answer::NoAnswer,
                }
            }
        })
        .await
        .unwrap_or(Answer::NothingOlder),
    }
}
