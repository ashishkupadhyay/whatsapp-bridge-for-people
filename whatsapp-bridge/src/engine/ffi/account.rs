//! The account an engine runs: opening it, telling the app what happens, and deleting its files.
//! The exports in `mod.rs` only check their arguments and hand over to this.

use super::rows;
use crate::engine::session::typing::{Typing, typists};
use crate::engine::session::{DATABASE, DEVICE_DATABASE, KEY_FILE, Network, Session, SessionError, Status};
use crate::engine::names;
use crate::engine::store::{Key, Store, StoreError};
use crate::{
    Completion, LockOrRecover, TaskResult, WA_ERR_IO, WA_ERR_KEY_LOST, WA_ERR_NO_CLIENT, WA_ERR_TOO_NEW, WA_OK, events,
    owned_str, spawn_request,
};
use std::ffi::{c_char, c_int};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::runtime::Runtime;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use whatsapp_rust::http::HttpClient;
use whatsapp_rust::transport::TransportFactory;

/// Binds the store's key to this app (SEC-DATA-07). Never change it: the key couldn't be read.
pub(super) const ENTROPY: &[u8] = b"People.v1 engine";

pub(crate) struct Engine {
    pub(super) runtime: Runtime,
    pub(super) slot: Arc<Mutex<Slot>>,
}

#[derive(Default)]
pub(super) enum Slot {
    #[default]
    Idle,
    /// `pe_start` is opening the store. Nothing else can start or stop meanwhile.
    Starting,
    Running(Running),
}

impl Slot {
    pub(super) fn running(&self) -> Option<&Running> {
        match self {
            Self::Running(running) => Some(running),
            _ => None,
        }
    }
}

pub(super) struct Running {
    pub(super) session: Session,
    pub(super) store: Arc<Store>,
    pub(super) telling: JoinHandle<()>,
}

impl Engine {
    fn store(&self) -> Result<Arc<Store>, c_int> {
        self.slot.lock_or_recover().running().map(|running| running.store.clone()).ok_or(WA_ERR_NO_CLIENT)
    }

    /// Answers `request_id` with what `work` reads from the store.
    pub(super) fn read(
        &self,
        request_id: u64,
        work: impl FnOnce(&mut diesel::SqliteConnection) -> Result<String, StoreError> + Send + 'static,
    ) -> c_int {
        let store = match self.store() {
            Ok(store) => store,
            Err(status) => return status,
        };
        let completion = match Completion::try_new(request_id) {
            Ok(completion) => completion,
            Err(status) => return status,
        };
        spawn_request(&self.runtime, completion, async move { store.read(work).await.map_err(failed) });
        WA_OK
    }
}

/// A store error as a status code. Its text stays here: it can hold a value (SEC-LOG-01).
pub(super) fn failed(error: StoreError) -> c_int {
    match error {
        StoreError::KeyLost | StoreError::CannotDecrypt => WA_ERR_KEY_LOST,
        StoreError::TooNew => WA_ERR_TOO_NEW,
        _ => WA_ERR_IO,
    }
}

/// Opens the account and tells the app about it until it is stopped. The slot is `Starting`.
pub(super) async fn start(
    folder: PathBuf,
    network: Network<impl TransportFactory + 'static, impl HttpClient + 'static>,
    slot: Arc<Mutex<Slot>>,
) -> TaskResult {
    let started = Session::start(&folder, ENTROPY, network).await;
    let mut slot = slot.lock_or_recover();
    let session = match started {
        Ok(session) => session,
        Err(error) => {
            *slot = Slot::Idle;
            // Kinds only: the store's and the library's texts can hold values (SEC-LOG-01).
            crate::bridge_log(crate::BRIDGE_LOG_WARNING, &format!("pe_start: the account didn't open: {error}"));
            return Err(match error {
                SessionError::Store(error) => failed(error),
                SessionError::Library => WA_ERR_IO,
            });
        }
    };
    let store = session.store();
    let telling = tokio::spawn(tell(session.status(), session.committed(), session.typing(), session.arrivals(), store.clone()));
    *slot = Slot::Running(Running { session, store, telling });
    Ok(String::new())
}

/// Hands every change of the connection, of the store's revision and of who types (D2) to the
/// event stream, and the messages that came live worth a notification (D5a).
async fn tell(
    mut status: watch::Receiver<Status>,
    mut committed: watch::Receiver<i64>,
    typing: Arc<Typing>,
    mut arrivals: Option<tokio::sync::mpsc::UnboundedReceiver<Vec<crate::engine::batch::Arrived>>>,
    store: Arc<Store>,
) {
    events::push_encoded(rows::status(&status.borrow_and_update()));
    events::push_progress("engineRev".into(), rows::committed(*committed.borrow_and_update()));
    // Refusals of the user's changes (D2b): only those after this start.
    let mut refused = store.read(crate::engine::changes::newest_refusal).await.unwrap_or(0);
    let mut typed = typing.changes();
    loop {
        tokio::select! {
            changed = typed.changed() => {
                if changed.is_err() { return; }
                typed.borrow_and_update();
                let (heard, _) = typing.at(tokio::time::Instant::now());
                // Only the newest matters: an older list waiting in the queue is replaced.
                if let Ok(typists) = store.read(move |c| typists(c, &heard)).await {
                    events::push_progress("engineTyping".into(), rows::typing(&typists));
                }
            }
            changed = status.changed() => {
                if changed.is_err() { return; }
                events::push_encoded(rows::status(&status.borrow_and_update()));
            }
            arrived = next_arrivals(&mut arrivals) => {
                let Some(mut ids) = arrived else {
                    arrivals = None;
                    continue;
                };
                // All that wait, in one look at the store.
                while let Some(more) = arrivals.as_mut().and_then(|arrivals| arrivals.try_recv().ok()) {
                    ids.extend(more);
                }
                let now = crate::engine::ingest::now_ms();
                if let Ok(incoming) = store.read(move |c| crate::engine::query::incoming::notifiable(c, &ids, now)).await
                    && !incoming.is_empty()
                {
                    // Each one counts: never replaced by a newer one, as progress is.
                    events::push_encoded(rows::incoming(&incoming));
                }
            }
            changed = committed.changed() => {
                if changed.is_err() { return; }
                events::push_progress("engineRev".into(), rows::committed(*committed.borrow_and_update()));
                let after = refused;
                if let Ok(new) = store.read(move |c| crate::engine::changes::refusals(c, after)).await
                    && let Some(newest) = new.last()
                {
                    refused = newest.id;
                    events::push_progress("engineRefused".into(), rows::refusals(&new));
                }
            }
        }
    }
}

/// The next batch of messages that came live; never, once there are none to wait for.
async fn next_arrivals(arrivals: &mut Option<tokio::sync::mpsc::UnboundedReceiver<Vec<crate::engine::batch::Arrived>>>) -> Option<Vec<crate::engine::batch::Arrived>> {
    match arrivals {
        Some(arrivals) => arrivals.recv().await,
        None => std::future::pending().await,
    }
}

/// An absolute folder from the app, or `None`.
///
/// SAFETY: `folder` is null or a NUL-terminated string.
pub(super) unsafe fn folder_path(folder: *const c_char) -> Option<PathBuf> {
    (unsafe { owned_str(folder) }).map(PathBuf::from).filter(|folder| folder.is_absolute())
}

/// Deletes the account's files in `folder`, and nothing else there: the folder came from the app.
/// The names people chose go to their own file first, for the next link of the same account.
pub(crate) fn forget(folder: &Path, entropy: &[u8]) -> TaskResult {
    keep_names(folder, entropy);
    let mut files = Vec::new();
    for database in [DATABASE, DEVICE_DATABASE] {
        for end in ["", "-wal", "-shm", "-journal"] {
            files.push(folder.join(format!("{database}{end}")));
        }
    }
    let key = folder.join(KEY_FILE);
    files.push(key.clone());
    for file in files {
        match std::fs::remove_file(&file) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err(WA_ERR_IO),
        }
    }
    // The key's folder, if nothing else is in it.
    if let Some(keys) = key.parent() {
        let _ = std::fs::remove_dir(keys);
    }
    Ok(String::new())
}

/// Nothing here stops the delete: linking again matters more than the names.
fn keep_names(folder: &Path, entropy: &[u8]) {
    let (key_file, database, device) = (folder.join(KEY_FILE), folder.join(DATABASE), folder.join(DEVICE_DATABASE));
    // Without both there is nothing to read, and no key may be made here.
    if !key_file.exists() || !database.exists() {
        return;
    }
    let kept = Key::load_or_create(&key_file, &[&database, &device], entropy).and_then(|key| names::keep(folder, &key));
    match kept {
        Ok(true) => crate::bridge_log(crate::BRIDGE_LOG_INFO, "names: kept for the next link"),
        Ok(false) => {}
        // The kind only (SEC-LOG-01).
        Err(error) => crate::bridge_log(crate::BRIDGE_LOG_WARNING, &format!("names: not kept ({error})")),
    }
}
