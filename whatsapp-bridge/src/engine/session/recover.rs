//! Finds out what the store is missing, and gets it from WhatsApp: changes made on the phone that a
//! crash swallowed (REL-STATE-02), and the members of groups. What is missing is written down in the
//! store, so nothing is forgotten when the connection or the app ends. There is no polling: it looks
//! once after connecting, and then when something new was stored (REL-SYNC-03).

use super::status::{Phase, Status};
use crate::engine::batch::Batch;
use crate::engine::ingest::{Ingest, app_state, groups, stopped};
use crate::engine::store::StoreError;
use std::collections::BTreeSet;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{Instant, sleep};
use whatsapp_rust::features::{GroupMetadata, GroupMetadataResult};
use whatsapp_rust::store::traits::Backend;
use whatsapp_rust::{AppStateResyncMode, Client, Jid, WAPatchName, async_trait};

const COLLECTIONS: [WAPatchName; 5] = [
    WAPatchName::CriticalBlock,
    WAPatchName::CriticalUnblockLow,
    WAPatchName::RegularLow,
    WAPatchName::RegularHigh,
    WAPatchName::Regular,
];
/// Groups in one request, the most recently active first. After a store step that asks about every
/// group again (schema 14: 109 groups on the developer's PC), that is a few requests, with a pause
/// between them, and none before the start has settled, so the first sends go first.
const GROUPS: usize = 20;
/// Between two requests about groups.
const BETWEEN_GROUPS: Duration = Duration::from_secs(5);
/// After connecting, and once the messages that waited on the server are in, before groups are asked.
const SETTLE: Duration = Duration::from_secs(10);
/// New things are stored in bursts. One look afterwards is enough for all of them.
const BETWEEN_LOOKS: Duration = Duration::from_secs(2);
/// The wait after WhatsApp didn't answer, or refused because of too many requests, doubled each time.
/// Asking too often can end in a ban.
const FIRST_RETRY: Duration = Duration::from_secs(30);
const LAST_RETRY: Duration = Duration::from_secs(15 * 60);

/// What is asked from WhatsApp. The tests have their own.
#[async_trait]
pub(super) trait Server: Send + Sync {
    /// Has whole collections sent again. They come in as events. Returns those that don't have to be
    /// asked for again.
    async fn send_again(&self, collections: &[WAPatchName]) -> Result<Vec<WAPatchName>, NoAnswer>;
    /// The groups the user is in; those that are missing in the answer the user has left.
    async fn groups(&self, groups: &[Jid]) -> Result<Vec<GroupMetadata>, NoAnswer>;
}

pub(super) struct NoAnswer;

#[async_trait]
impl Server for Client {
    async fn send_again(&self, collections: &[WAPatchName]) -> Result<Vec<WAPatchName>, NoAnswer> {
        let asked = self.resync_app_state(collections.iter().copied(), AppStateResyncMode::Snapshot);
        let report = asked.await.map_err(|_| NoAnswer)?;
        // A refused collection stays refused.
        Ok(report.synced.into_iter().chain(report.fatal).collect())
    }

    async fn groups(&self, groups: &[Jid]) -> Result<Vec<GroupMetadata>, NoAnswer> {
        let mut found = Vec::new();
        for result in self.groups().fetch_metadata_batch(groups).await.map_err(|_| NoAnswer)? {
            match result {
                GroupMetadataResult::Full(group) => found.push(*group),
                // Too large for an answer about many.
                GroupMetadataResult::Truncated { id, .. } => {
                    found.push(self.groups().fetch_metadata(&id).await.map_err(|_| NoAnswer)?);
                }
                GroupMetadataResult::Forbidden(_) | GroupMetadataResult::NotFound(_) => {}
            }
        }
        Ok(found)
    }
}

/// Compares the store with the library's database and writes down which collections have to come
/// again. Only before the library starts: afterwards a page can be in the one and still on its way
/// to the other.
pub(super) async fn compare(ingest: &Ingest, library: &dyn Backend) -> Result<(), super::SessionError> {
    let (mut versions, mut absent) = (Vec::new(), Vec::new());
    for collection in COLLECTIONS {
        match library.get_version(collection.as_str()).await.map_err(|_| super::SessionError::Library)? {
            Some(state) => versions.push((collection.as_str().to_owned(), state.version)),
            None => absent.push(collection.as_str()),
        }
    }
    // With the critical ones there the library went on to the others. One that still isn't there never
    // came, and the library doesn't ask for it again (the first real connection, 2026-12-21).
    let started = !absent.contains(&WAPatchName::CriticalBlock.as_str())
        && !absent.contains(&WAPatchName::CriticalUnblockLow.as_str());
    let write = move |b: &mut Batch| {
        app_state::compare(b, &versions)?;
        let never_came = absent.iter().filter(|_| started);
        never_came.copied().try_for_each(|collection| app_state::ask_again(b, collection, "phone_changes_never_came"))
    };
    Ok(ingest.write(write).await?)
}

/// Runs until `stop`. A request that is under way then is finished first: the library may be in the
/// middle of writing.
pub(super) async fn keep_complete(
    ingest: &Ingest,
    server: &impl Server,
    mut status: watch::Receiver<Status>,
    stop: watch::Receiver<bool>,
) {
    let mut committed = ingest.committed();
    // Came again in this session. If that didn't help, the next start tries once more.
    let mut done = BTreeSet::new();
    let mut retry = FIRST_RETRY;
    // Since when the connection is up and nothing waits on the server any more.
    let mut settled_since: Option<Instant> = None;
    loop {
        if status.borrow().phase != Phase::Connected {
            settled_since = None;
        }
        tokio::select! {
            connected = status.wait_for(|status| status.phase == Phase::Connected) => {
                if connected.is_err() {
                    return;
                }
            }
            () = stopped(stop.clone()) => return,
        }
        committed.borrow_and_update();
        if status.borrow().catching_up > 0 {
            settled_since = None;
        } else if settled_since.is_none() {
            settled_since = Some(Instant::now());
        }
        let groups_now = settled_since.is_some_and(|since| since.elapsed() >= SETTLE);
        let looked = look(ingest, server, &mut done, groups_now).await;
        let pause = async {
            match looked {
                Ok(Looked::Complete) => {
                    let _ = committed.changed().await;
                    sleep(BETWEEN_LOOKS).await;
                }
                Ok(Looked::MoreGroups) => sleep(BETWEEN_GROUPS).await,
                Ok(Looked::GroupsLater) => sleep(BETWEEN_LOOKS).await,
                Err(NoAnswer) => sleep(retry).await,
            }
        };
        tokio::select! {
            () = pause => {}
            () = stopped(stop.clone()) => return,
        }
        retry = if looked.is_ok() { FIRST_RETRY } else { (retry * 2).min(LAST_RETRY) };
    }
}

enum Looked {
    Complete,
    /// Some groups were asked about; there may be more.
    MoreGroups,
    /// Groups wait until the start has settled.
    GroupsLater,
}

async fn look(
    ingest: &Ingest,
    server: &impl Server,
    done: &mut BTreeSet<&'static str>,
    groups_now: bool,
) -> Result<Looked, NoAnswer> {
    let missing = |c: &mut _| Ok((app_state::behind(c)?, groups::unknown(c, GROUPS as i64)?));
    let (behind, unknown) = ingest.store().read(missing).await?;

    let behind: Vec<WAPatchName> = behind
        .iter()
        .filter_map(|name| COLLECTIONS.into_iter().find(|collection| collection.as_str() == name))
        .filter(|collection| !done.contains(collection.as_str()))
        .collect();
    if !behind.is_empty() {
        let came = server.send_again(&behind).await?;
        done.extend(came.iter().map(WAPatchName::as_str));
        if came.len() < behind.len() {
            return Err(NoAnswer);
        }
    }
    if unknown.is_empty() {
        return Ok(Looked::Complete);
    }
    if !groups_now {
        return Ok(Looked::GroupsLater);
    }
    {
        let asking = unknown.clone();
        ingest.write(move |b| asking.iter().try_for_each(|group| groups::asked(b, group))).await?;
        let ids: Vec<Jid> = unknown.iter().filter_map(|group| group.parse().ok()).collect();
        let found = std::sync::Arc::new(server.groups(&ids).await?);
        // One write a group, so that a send, which is stored first, never waits behind all of them.
        for group in unknown {
            let found = found.clone();
            let store = move |b: &mut Batch| {
                let answer = found.iter().find(|answer| answer.id.to_string() == group);
                groups::answered(b, &group, answer)
            };
            ingest.write(store).await?;
        }
    }
    Ok(Looked::MoreGroups)
}

/// The store can't be read or written now. Later, like an answer that didn't come.
impl From<StoreError> for NoAnswer {
    fn from(_: StoreError) -> Self {
        Self
    }
}
