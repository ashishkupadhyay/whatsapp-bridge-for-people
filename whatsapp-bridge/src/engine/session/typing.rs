//! Typing indicators (plan-09 D2, part 2): who is typing or recording a voice note now, in which
//! chat, for the chat list and the open chat's header, and the user's own "typing…" to the others.
//!
//! What others do is held in memory only and never stored: it lasts seconds, and a write would be a
//! new revision for every key they press. WhatsApp sends "composing" while someone types and
//! "paused" when they stop; a "typing…" that hears nothing more ends after `SHOWN_FOR`, as does one
//! whose message has come, and all of them when the connection goes. The library drops the echo of
//! the user's own typing from their other devices.

use super::status::{Phase, Status};
use crate::engine::identity::Ids;
use crate::engine::ingest::stopped;
use crate::engine::query::{self, Person, PersonColumns};
use crate::engine::store::StoreError;
use crate::engine::store::sql::row;
use diesel::sql_types::BigInt;
use diesel::sqlite::SqliteConnection;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;
use whatsapp_rust::types::events::{Event, EventHandler, EventInterest, EventKind};
use whatsapp_rust::types::presence::{ChatPresence, ChatPresenceMedia};
use whatsapp_rust::{Jid, Server};

/// How long a "composing" shows without another. WhatsApp's clients send it again while the person
/// goes on typing, and "paused" when they stop.
pub(crate) const SHOWN_FOR: Duration = Duration::from_secs(25);

/// Where someone types: a group by its ID, or a chat of two by the person's IDs.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Place {
    Group(String),
    Person(Ids),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Key {
    place: Place,
    sender: Ids,
}

/// Someone typing now. `audio`: recording a voice note.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Heard {
    place: Place,
    sender: Ids,
    pub(crate) audio: bool,
}

/// What the app shows: in `chat`, `person` types (or records, `audio`).
#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Typist {
    pub(crate) chat: i64,
    pub(crate) person: Person,
    pub(crate) audio: bool,
}

pub(crate) struct Typing {
    now: Mutex<HashMap<Key, (bool, Instant)>>,
    /// A new number whenever who types changes.
    changed: watch::Sender<u64>,
}

impl Default for Typing {
    fn default() -> Self {
        Self { now: Mutex::default(), changed: watch::Sender::new(0) }
    }
}

impl Typing {
    pub(crate) fn changes(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    fn changed(&self) {
        self.changed.send_modify(|n| *n = n.wrapping_add(1));
    }

    fn place(chat: &Jid) -> Option<Place> {
        match chat.server {
            Server::Group => Some(Place::Group(chat.to_non_ad_string())),
            Server::Broadcast | Server::Newsletter | Server::Call => None,
            _ => Some(Place::Person(Ids::of([chat]))).filter(|place| !matches!(place, Place::Person(ids) if ids.is_empty())),
        }
    }

    /// WhatsApp said that `sender` types in `chat` (`Some(audio)`), or stopped (`None`), at `now`.
    pub(crate) fn heard(&self, chat: &Jid, sender: &Jid, typing: Option<bool>, now: Instant) {
        let (Some(place), sender) = (Self::place(chat), Ids::of([sender])) else { return };
        if sender.is_empty() {
            return;
        }
        let key = Key { place, sender };
        let mut map = self.now.lock().unwrap_or_else(PoisonError::into_inner);
        let changed = match typing {
            Some(audio) => map.insert(key, (audio, now + SHOWN_FOR)).is_none_or(|(was, _)| was != audio),
            None => map.remove(&key).is_some(),
        };
        drop(map);
        if changed {
            self.changed();
        }
    }

    /// A message from `sender` came in `chat`: they aren't typing it any more.
    pub(crate) fn message_came(&self, chat: &Jid, sender: &Jid) {
        let (Some(place), sender) = (Self::place(chat), Ids::of([sender])) else { return };
        let removed = self.now.lock().unwrap_or_else(PoisonError::into_inner).remove(&Key { place, sender }).is_some();
        if removed {
            self.changed();
        }
    }

    /// No one is typing that we know of: the connection went.
    pub(crate) fn clear(&self) {
        let mut map = self.now.lock().unwrap_or_else(PoisonError::into_inner);
        let had = !map.is_empty();
        map.clear();
        drop(map);
        if had {
            self.changed();
        }
    }

    /// Who types at `now`; those not heard from for `SHOWN_FOR` are gone. Also the next time one ends.
    pub(crate) fn at(&self, now: Instant) -> (Vec<Heard>, Option<Instant>) {
        let mut map = self.now.lock().unwrap_or_else(PoisonError::into_inner);
        let before = map.len();
        map.retain(|_, (_, until)| *until > now);
        let ended = map.len() < before;
        let next = map.values().map(|(_, until)| *until).min();
        let heard = map.iter().map(|(key, (audio, _))| Heard { place: key.place.clone(), sender: key.sender.clone(), audio: *audio }).collect();
        drop(map);
        if ended {
            self.changed();
        }
        (heard, next)
    }

    /// Ends each "typing…" on time, and all of them when the connection goes, until `stop`.
    pub(crate) async fn keep_fresh(&self, mut status: watch::Receiver<Status>, stop: watch::Receiver<bool>) {
        let mut changes = self.changes();
        loop {
            let (_, next) = self.at(Instant::now());
            changes.borrow_and_update();
            let ends = async {
                match next {
                    Some(next) => tokio::time::sleep_until(next).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                () = ends => {}
                changed = changes.changed() => if changed.is_err() { return },
                changed = status.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    if status.borrow_and_update().phase != Phase::Connected {
                        self.clear();
                    }
                }
                () = stopped(stop.clone()) => return,
            }
        }
    }
}

/// Takes the library's chat states, and its messages, which end a "typing…".
pub(crate) struct TypingEvents(pub(crate) Arc<Typing>);

impl EventHandler for TypingEvents {
    fn handle_event(&self, event: Arc<Event>) {
        match &*event {
            Event::ChatPresence(update) => {
                let typing = match update.state {
                    ChatPresence::Composing => Some(update.media == ChatPresenceMedia::Audio),
                    ChatPresence::Paused => None,
                };
                self.0.heard(&update.source.chat, &update.source.sender, typing, Instant::now());
            }
            Event::Messages(batch) => {
                for message in batch.messages.iter().filter(|message| !message.info.source.is_from_me) {
                    self.0.message_came(&message.info.source.chat, &message.info.source.sender);
                }
            }
            _ => {}
        }
    }

    fn interest(&self) -> EventInterest {
        EventInterest::of(&[EventKind::ChatPresence, EventKind::Messages])
    }
}

/// `heard` as the app shows it: by the store's chat and person. Who the store doesn't know, in a
/// chat it doesn't have or deleted, is left out; the user is never shown typing.
pub(crate) fn typists(c: &mut SqliteConnection, heard: &[Heard]) -> Result<Vec<Typist>, StoreError> {
    let mut typists = Vec::new();
    for heard in heard {
        let Some(person) = person_of(c, &heard.sender)? else { continue };
        if person == crate::engine::identity::ME {
            continue;
        }
        let chat = match &heard.place {
            Place::Group(jid) => row!(c, BigInt, "SELECT chat_id FROM chat WHERE jid = ? AND deleted_ms = 0", jid)?,
            Place::Person(ids) => match person_of(c, ids)? {
                Some(peer) => row!(c, BigInt, "SELECT chat_id FROM chat WHERE person_id = ? AND deleted_ms = 0", peer)?,
                None => None,
            },
        };
        let Some(chat) = chat else { continue };
        let named: Option<Person> = row!(
            c,
            PersonColumns,
            &format!("SELECT {} FROM person AS p WHERE p.person_id = ?", query::person("p.person_id", "p")),
            person
        )?;
        if let Some(person) = named {
            typists.push(Typist { chat, person, audio: heard.audio });
        }
    }
    typists.sort_by_key(|typist| (typist.chat, typist.person.id));
    Ok(typists)
}

fn person_of(c: &mut SqliteConnection, ids: &Ids) -> Result<Option<i64>, StoreError> {
    for jid in ids.jids() {
        if let Some(person) = row!(c, BigInt, "SELECT person_id FROM person_jid WHERE jid = ?", jid)? {
            return Ok(Some(person));
        }
    }
    Ok(None)
}
