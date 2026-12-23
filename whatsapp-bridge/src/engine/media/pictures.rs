//! Profile photos (plan-09 C3b): the small photo of the person or group of a chat, asked for only when
//! the app shows that chat, at most once a day unless WhatsApp said it changed (`ingest` then sets
//! `asked_ms` back to 0). C3c: also a person who isn't a chat of the user's, by their ID: a group's
//! sender beside their messages, and a shared contact's number (`Pictures::person`), with the same
//! rules and the same `picture` rows, so a person's photo is asked for once for all of them. The photo comes from WhatsApp's own servers by the address WhatsApp gives,
//! into the avatars folder as `<owner>-<time>.jpg`, written as a `.part` with Mark-of-the-Web and
//! renamed. A new photo gets a new name, so the app never shows an old copy it decoded before.
//!
//! Rules: at most `AT_ONCE` asks at once, one per owner; after "rate-overlimit" no ask for
//! `LIMITED_FOR`; a person whose photo is hidden from the user, or who has none, has no file. Only
//! JPEG under `MAX_PICTURE` is kept.

use super::files;
use crate::engine::batch::Batch;
use crate::engine::identity::{self, Ids};
use crate::engine::ingest::{Ingest, now_ms};
use crate::engine::store::StoreError;
use crate::engine::store::sql::{row, rows, sql};
use crate::{LockOrRecover, WA_ERR_CANCELLED, WA_ERR_INVALID_ARGUMENT, WA_ERR_IO, WA_ERR_NETWORK, WA_ERR_NOT_FOUND, WA_ERR_REMOTE, WA_ERR_TIMEOUT};
use diesel::Queryable;
use diesel::sql_types::{BigInt, Nullable, Text};
use diesel::sqlite::SqliteConnection;
use std::collections::HashSet;
use std::ffi::c_int;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};
use crate::engine::session::{Phase, Status};
use tokio::sync::{Semaphore, watch};
use whatsapp_rust::{Client, async_trait};

#[cfg(test)]
#[path = "pictures_tests.rs"]
mod tests;

pub(crate) const PERSON: i64 = 0;
pub(crate) const GROUP: i64 = 1;
/// Asked again after this, unless WhatsApp said the photo changed.
pub(crate) const DAY_MS: i64 = 24 * 60 * 60 * 1000;
/// WhatsApp's small photos are 96 px, a few KB.
const MAX_PICTURE: usize = 512 * 1024;
const AT_ONCE: usize = 2;
const LIMITED_FOR: Duration = Duration::from_secs(60);
const TIMEOUT: Duration = Duration::from_secs(15);
/// An ask made before the connection is up (the list shows at once on start) waits this long for it.
const CONNECT_WAIT: Duration = Duration::from_secs(60);

/// WhatsApp's answer about a photo.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Look {
    Found { id: String, url: String },
    /// The same photo as `known`.
    Unchanged,
    /// None, or hidden from the user.
    None,
    Limited,
    /// No answer; asked again on the next show.
    Failed,
}

/// Who asks WhatsApp. The tests have their own.
#[async_trait]
pub(crate) trait Looker: Send + Sync + 'static {
    async fn look(&self, jid: &str, group: bool, known: Option<&str>) -> Look;
    async fn fetch(&self, url: &str) -> Result<Vec<u8>, c_int>;
}

#[async_trait]
impl Looker for Weak<Client> {
    async fn look(&self, jid: &str, group: bool, known: Option<&str>) -> Look {
        use whatsapp_rust::wacore::iq::contacts::ProfilePictureLookup as Answer;
        let (Some(client), Ok(jid)) = (self.upgrade(), jid.parse::<whatsapp_rust::Jid>()) else { return Look::Failed };
        let answer = if group {
            tokio::time::timeout(TIMEOUT, client.groups().lookup_profile_picture(&jid, true, known)).await.map(|a| a.ok())
        } else {
            tokio::time::timeout(TIMEOUT, client.contacts().lookup_profile_picture(&jid, true, known)).await.map(|a| a.ok())
        };
        match answer {
            Ok(Some(Answer::Found(picture))) => Look::Found { id: picture.id, url: picture.url },
            Ok(Some(Answer::Unchanged)) => Look::Unchanged,
            Ok(Some(Answer::NotFound | Answer::NotAuthorized)) => Look::None,
            Ok(Some(Answer::RateOverlimit)) => Look::Limited,
            _ => Look::Failed,
        }
    }

    async fn fetch(&self, url: &str) -> Result<Vec<u8>, c_int> {
        let Some(client) = self.upgrade() else { return Err(WA_ERR_CANCELLED) };
        let request = whatsapp_rust::wacore::net::HttpRequest::get(url);
        let answer = tokio::time::timeout(TIMEOUT, client.http_client.execute(request)).await;
        match answer {
            Ok(Ok(response)) if response.status_code == 200 => Ok(response.body),
            Ok(Ok(response)) if matches!(response.status_code, 404 | 410) => Err(WA_ERR_NOT_FOUND),
            Ok(Ok(_)) => Err(WA_ERR_REMOTE),
            Ok(Err(_)) => Err(WA_ERR_NETWORK),
            Err(_) => Err(WA_ERR_TIMEOUT),
        }
    }
}

/// What a chat's photo needs, from the store.
#[derive(Clone, Debug, Queryable)]
struct Owner {
    kind: i64,
    owner: i64,
    jid: Option<String>,
    picture_id: Option<String>,
    local_path: Option<String>,
    asked_ms: i64,
    /// The chat the chat list shows the photo in: the group, or the person's chat with the user.
    chat: Option<i64>,
}
type OwnerColumns = (BigInt, BigInt, Nullable<Text>, Nullable<Text>, Nullable<Text>, BigInt, Nullable<BigInt>);

/// A person's photo, and their chat with the user if there is one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PersonPicture {
    pub(crate) path: Option<PathBuf>,
    pub(crate) chat: Option<i64>,
}

/// A person's chat has the person's photo; a group or community its own. A broadcast list has none.
fn owner(c: &mut SqliteConnection, chat: i64) -> Result<Option<Owner>, StoreError> {
    let found = rows::<OwnerColumns, Owner>(
        c,
        "SELECT iif(c.kind = 0, 0, 1), iif(c.kind = 0, c.person_id, c.chat_id), coalesce(c.jid, p.pn, p.lid),
                v.picture_id, v.local_path, coalesce(v.asked_ms, 0), c.chat_id
         FROM chat AS c
         LEFT JOIN person AS p ON p.person_id = c.person_id
         LEFT JOIN picture AS v ON v.kind = iif(c.kind = 0, 0, 1) AND v.owner_id = iif(c.kind = 0, c.person_id, c.chat_id)
         WHERE c.chat_id = ? AND c.kind <> 2",
        &[chat.into()],
    )?;
    Ok(found.into_iter().next())
}

/// Person `person`, as `owner` gives a chat's. The user's own photo is their chat's.
fn person_owner(c: &mut SqliteConnection, person: i64) -> Result<Option<Owner>, StoreError> {
    let found = rows::<OwnerColumns, Owner>(
        c,
        "SELECT 0, p.person_id, coalesce(p.pn, p.lid), v.picture_id, v.local_path, coalesce(v.asked_ms, 0),
                (SELECT c.chat_id FROM chat AS c WHERE c.kind = 0 AND c.person_id = p.person_id ORDER BY c.chat_id LIMIT 1)
         FROM person AS p
         LEFT JOIN picture AS v ON v.kind = 0 AND v.owner_id = p.person_id
         WHERE p.person_id = ?",
        &[person.into()],
    )?;
    Ok(found.into_iter().next())
}

/// The person known by `ids`, if the store knows them.
fn known_person(c: &mut SqliteConnection, ids: &Ids) -> Result<Option<i64>, StoreError> {
    for jid in ids.jids() {
        if let Some(person) = row!(c, BigInt, "SELECT person_id FROM person_jid WHERE jid = ?", jid)? {
            return Ok(Some(person));
        }
    }
    Ok(None)
}

/// Writes WhatsApp's answer down, and has the chat list read the chat again when its photo changed.
fn answered(b: &mut Batch, chat: Option<i64>, kind: i64, owner: i64, picture_id: Option<&str>, name: Option<&str>, changed: bool) -> Result<(), StoreError> {
    sql!(
        b.c,
        "INSERT INTO picture (kind, owner_id, picture_id, local_path, asked_ms) VALUES (?, ?, ?, ?, ?)
         ON CONFLICT (kind, owner_id) DO UPDATE SET picture_id = excluded.picture_id, local_path = excluded.local_path,
                                                    asked_ms = excluded.asked_ms",
        kind,
        owner,
        picture_id,
        name,
        now_ms()
    )?;
    if let (true, Some(chat)) = (changed, chat) {
        b.touch(chat);
    }
    Ok(())
}

/// WhatsApp said a photo changed: it is asked for again the next time the app shows it.
pub(crate) fn changed(b: &mut Batch, kind: i64, owner: i64) -> Result<(), StoreError> {
    sql!(b.c, "UPDATE picture SET asked_ms = 0 WHERE kind = ? AND owner_id = ?", kind, owner)?;
    Ok(())
}

pub(crate) struct Pictures {
    ingest: Arc<Ingest>,
    looker: Box<dyn Looker>,
    at_once: Semaphore,
    asking: Mutex<HashSet<(i64, i64)>>,
    limited_until: Mutex<Option<Instant>>,
    /// The session's status; `None` in the tests, always connected.
    status: Option<watch::Receiver<Status>>,
}

impl Pictures {
    pub(crate) fn new(ingest: Arc<Ingest>, looker: Box<dyn Looker>, status: Option<watch::Receiver<Status>>) -> Self {
        Self { ingest, looker, at_once: Semaphore::new(AT_ONCE), asking: Mutex::default(), limited_until: Mutex::default(), status }
    }

    async fn connected(&self) -> bool {
        let Some(mut status) = self.status.clone() else { return true };
        let up = status.wait_for(|status| status.phase == Phase::Connected);
        matches!(tokio::time::timeout(CONNECT_WAIT, up).await, Ok(Ok(_)))
    }

    /// Chat `chat`'s photo in `folder`, asked for when it is due: `None` when it has none, or
    /// WhatsApp doesn't show it to the user.
    pub(crate) async fn get(&self, chat: i64, folder: PathBuf) -> Result<Option<PathBuf>, c_int> {
        let found = self.ingest.store().read(move |c| owner(c, chat)).await.map_err(|_| WA_ERR_IO)?;
        let Some(o) = found else { return Ok(None) };
        self.owned(o, folder).await
    }

    /// The photo of the person WhatsApp knows by `jid` (a phone number's or a LID), with their chat.
    /// A number the store doesn't know yet (a shared contact's) becomes a person, without a name.
    pub(crate) async fn person(&self, jid: String, folder: PathBuf) -> Result<PersonPicture, c_int> {
        let ids = Ids::parse([Some(jid.as_str())]);
        if ids.is_empty() {
            return Err(WA_ERR_INVALID_ARGUMENT);
        }
        let looked = ids.clone();
        let known = self.ingest.store().read(move |c| known_person(c, &looked)).await.map_err(|_| WA_ERR_IO)?;
        let person = match known {
            Some(person) => person,
            None => self.ingest.write(move |b| identity::person(b, &ids)).await.map_err(|_| WA_ERR_IO)?.ok_or(WA_ERR_INVALID_ARGUMENT)?,
        };
        let found = self.ingest.store().read(move |c| person_owner(c, person)).await.map_err(|_| WA_ERR_IO)?;
        let Some(o) = found else { return Ok(PersonPicture { path: None, chat: None }) };
        let chat = o.chat;
        Ok(PersonPicture { path: self.owned(o, folder).await?, chat })
    }

    async fn owned(&self, o: Owner, folder: PathBuf) -> Result<Option<PathBuf>, c_int> {
        let kept = o.local_path.as_deref().map(|name| folder.join(name)).filter(|path| path.is_file());
        let due = now_ms() - o.asked_ms >= DAY_MS || (o.local_path.is_some() && kept.is_none());
        let limited = self.limited_until.lock_or_recover().is_some_and(|until| Instant::now() < until);
        let Some(jid) = o.jid.clone().filter(|_| due && !limited) else { return Ok(kept) };
        // One ask per owner; a second one meanwhile has what is here.
        if !self.asking.lock_or_recover().insert((o.kind, o.owner)) {
            return Ok(kept);
        }
        let asked = self.ask(o.chat, &o, &jid, &folder, kept.clone()).await;
        self.asking.lock_or_recover().remove(&(o.kind, o.owner));
        asked
    }

    async fn ask(&self, chat: Option<i64>, o: &Owner, jid: &str, folder: &Path, kept: Option<PathBuf>) -> Result<Option<PathBuf>, c_int> {
        if !self.connected().await {
            return Ok(kept);
        }
        let Ok(_turn) = self.at_once.acquire().await else { return Err(WA_ERR_CANCELLED) };
        let known = o.picture_id.as_deref().filter(|_| kept.is_some());
        let (kind, owner) = (o.kind, o.owner);
        let look = self.looker.look(jid, kind == GROUP, known).await;
        // Who and what only, never the ID or the address (SEC-LOG-01): the C3b retest showed no group photos.
        let what = match &look {
            Look::Found { .. } => "a photo",
            Look::Unchanged => "unchanged",
            Look::None => "none or hidden",
            Look::Limited => "too many asks",
            Look::Failed => "no answer",
        };
        crate::bridge_log(crate::BRIDGE_LOG_INFO, &format!("pe_picture: {}: {what}", if kind == GROUP { "a group" } else { "a person" }));
        match look {
            Look::Found { id, url } => {
                let fetched = if url.starts_with("https://") { self.looker.fetch(&url).await } else { Err(WA_ERR_REMOTE) };
                let bytes = match fetched {
                    Ok(bytes) if bytes.len() <= MAX_PICTURE && bytes.starts_with(&[0xFF, 0xD8, 0xFF]) => bytes,
                    // Not a photo WhatsApp sends: what is here stays, and it isn't asked for again today.
                    Ok(_) | Err(WA_ERR_REMOTE | WA_ERR_NOT_FOUND) => {
                        let (id, name) = (o.picture_id.clone(), o.local_path.clone());
                        let _ = self.ingest.write(move |b| answered(b, chat, kind, owner, id.as_deref(), name.as_deref(), false)).await;
                        return Ok(kept);
                    }
                    // No network or no answer: asked again on the next show.
                    Err(_) => return Ok(kept),
                };
                let name = format!("{owner}-{}.jpg", now_ms());
                let path = folder.join(&name);
                if !write(folder, &path, &bytes).await {
                    return Err(WA_ERR_IO);
                }
                let saved = self.ingest.write(move |b| answered(b, chat, kind, owner, Some(&id), Some(&name), true)).await;
                if saved.is_err() {
                    let _ = tokio::fs::remove_file(&path).await;
                    return Err(WA_ERR_IO);
                }
                if let Some(old) = kept {
                    let _ = tokio::fs::remove_file(old).await;
                }
                Ok(Some(path))
            }
            Look::Unchanged => {
                let (id, name) = (o.picture_id.clone(), o.local_path.clone());
                let _ = self.ingest.write(move |b| answered(b, chat, kind, owner, id.as_deref(), name.as_deref(), false)).await;
                Ok(kept)
            }
            Look::None => {
                let had = kept.is_some();
                let _ = self.ingest.write(move |b| answered(b, chat, kind, owner, None, None, had)).await;
                if let Some(old) = kept {
                    let _ = tokio::fs::remove_file(old).await;
                }
                Ok(None)
            }
            Look::Limited => {
                *self.limited_until.lock_or_recover() = Some(Instant::now() + LIMITED_FOR);
                Ok(kept)
            }
            Look::Failed => Ok(kept),
        }
    }
}

/// `.part`, Mark-of-the-Web, then its name (`ARCH-DATA-17`, `SEC-FILE-01`).
async fn write(folder: &Path, path: &Path, bytes: &[u8]) -> bool {
    let part = path.with_extension("jpg.part");
    let written = async {
        tokio::fs::create_dir_all(folder).await?;
        tokio::fs::write(&part, bytes).await?;
        files::mark_from_internet(&part);
        tokio::fs::rename(&part, path).await
    };
    if written.await.is_ok() {
        return true;
    }
    let _ = tokio::fs::remove_file(&part).await;
    false
}
