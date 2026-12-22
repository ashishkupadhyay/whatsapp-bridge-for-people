//! Received files on the new core (plan-09 stage C3a; decisions 1, 2 and 6 in its plan). The app asks
//! for a message's file and gets its path: at once when it is here, else once it has come.
//!
//! Rules:
//! * One download per file: a second ask waits for the first one's answer.
//! * At most `AT_ONCE` run; the others wait, and the one asked for last goes first, since it is the
//!   one on the screen now.
//! * A file is written as "<name>.part", gets Mark-of-the-Web (`SEC-FILE-01`), and only then its name
//!   (`ARCH-DATA-17`): a file with its name is always whole and checked.
//! * The folder stays under `FOLDER_LIMIT`; the files shown longest ago go first (decision 6). They
//!   can be downloaded again while the phone has them.
//! * The download itself, its stall timeout and the request to the phone to upload an expired file
//!   again are the old core's (`media_fetch`), unchanged.

mod files;
#[cfg(test)]
mod tests;

use super::batch::Batch;
use super::ingest::{Ingest, now_ms};
use crate::{LockOrRecover, StoredDownloadParams, WA_ERR_CANCELLED, WA_ERR_IO, WA_ERR_NOT_FOUND};
use files::Wanted;
use std::collections::HashMap;
use std::ffi::c_int;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{oneshot, watch};
use whatsapp_rust::{Client, async_trait};

/// Downloads at once.
const AT_ONCE: usize = 3;
/// The media folder's size (decision 6).
pub(crate) const FOLDER_LIMIT: i64 = 5 * 1024 * 1024 * 1024;
/// A file shown again within this time isn't written down as shown again.
const TOUCH_EVERY_MS: i64 = 60 * 60 * 1000;

/// The file's path, or why it isn't here: a `WA_ERR_` status.
pub(crate) type Outcome = Result<PathBuf, c_int>;

/// Who fetches a file. The tests have their own.
#[async_trait]
pub(crate) trait Fetcher: Send + Sync + 'static {
    /// Fetches `file` into `part`. `Ok` with a new direct path when the phone uploaded it again.
    async fn fetch(&self, file: &Wanted, params: &StoredDownloadParams, part: &Path, progress_id: &str, cancel: Arc<AtomicBool>) -> Result<Option<String>, c_int>;
}

#[async_trait]
impl Fetcher for Weak<Client> {
    async fn fetch(&self, file: &Wanted, params: &StoredDownloadParams, part: &Path, progress_id: &str, cancel: Arc<AtomicBool>) -> Result<Option<String>, c_int> {
        let Some(client) = self.upgrade() else { return Err(WA_ERR_CANCELLED) };
        let part_path = part.to_string_lossy();
        let raw_path = format!("{part_path}.raw");
        let target = crate::media_fetch::Target { part_path: &part_path, raw_path: &raw_path, progress_id, cancel: Some(cancel), label: "pe_download" };
        crate::media_fetch::fetch(&client, params, &file.wa_id, &target, |own| file.origin(own)).await
    }
}

pub(crate) struct Downloads {
    ingest: Arc<Ingest>,
    fetcher: Box<dyn Fetcher>,
    limit: i64,
    queue: Mutex<Queue>,
}

#[derive(Default)]
struct Queue {
    running: usize,
    /// Waiting for a turn; the last one goes first.
    waiting: Vec<(i64, oneshot::Sender<()>)>,
    /// Files being fetched or waiting for a turn.
    jobs: HashMap<i64, Job>,
    closed: bool,
}

struct Job {
    done: watch::Receiver<Option<Outcome>>,
    cancel: Arc<AtomicBool>,
}

impl Downloads {
    pub(crate) fn new(ingest: Arc<Ingest>, fetcher: Box<dyn Fetcher>, limit: i64) -> Self {
        Self { ingest, fetcher, limit, queue: Mutex::default() }
    }

    /// Message `id`'s file in `folder`: there already, or once it has come.
    pub(crate) async fn get(self: &Arc<Self>, id: i64, folder: PathBuf) -> Outcome {
        let file = self.ingest.store().read(move |c| files::wanted(c, id)).await.map_err(|_| WA_ERR_IO)?;
        let Some(file) = file else { return Err(WA_ERR_NOT_FOUND) };
        if let Some(path) = file.here(&folder) {
            self.touch(id);
            return Ok(path);
        }
        if file.state == files::EXPIRED {
            return Err(WA_ERR_NOT_FOUND);
        }
        let Some(params) = file.params() else { return Err(WA_ERR_NOT_FOUND) };
        let started = {
            let mut queue = self.queue.lock_or_recover();
            if queue.closed {
                return Err(WA_ERR_CANCELLED);
            }
            match queue.jobs.get(&id) {
                Some(job) => Err(job.done.clone()),
                None => {
                    let (done, waiting) = watch::channel(None);
                    let cancel = Arc::new(AtomicBool::new(false));
                    queue.jobs.insert(id, Job { done: waiting, cancel: cancel.clone() });
                    Ok((done, cancel))
                }
            }
        };
        match started {
            Ok((done, cancel)) => {
                let finish = Finish { downloads: self, id, done };
                finish.with(self.run(id, &file, &params, &folder, cancel).await)
            }
            Err(mut done) => match done.wait_for(Option::is_some).await {
                Ok(outcome) => outcome.clone().unwrap_or(Err(WA_ERR_CANCELLED)),
                Err(_) => Err(WA_ERR_CANCELLED),
            },
        }
    }

    /// Stops message `id`'s download, waiting or running. False when there was none.
    pub(crate) fn cancel(&self, id: i64) -> bool {
        let mut queue = self.queue.lock_or_recover();
        let Some(job) = queue.jobs.get(&id) else { return false };
        job.cancel.store(true, Ordering::SeqCst);
        // Its sender gone, the wait ends.
        queue.waiting.retain(|(waiting, _)| *waiting != id);
        true
    }

    /// Stops every download and takes no more (sign-out, quit).
    pub(crate) fn close(&self) {
        let mut queue = self.queue.lock_or_recover();
        queue.closed = true;
        queue.jobs.values().for_each(|job| job.cancel.store(true, Ordering::SeqCst));
        queue.waiting.clear();
    }

    async fn run(&self, id: i64, file: &Wanted, params: &StoredDownloadParams, folder: &Path, cancel: Arc<AtomicBool>) -> Outcome {
        let Some(_turn) = self.turn(id).await else { return Err(WA_ERR_CANCELLED) };
        if cancel.load(Ordering::SeqCst) {
            return Err(WA_ERR_CANCELLED);
        }
        if tokio::fs::create_dir_all(folder).await.is_err() {
            return Err(WA_ERR_IO);
        }
        let name = files::name(id, file);
        let part = folder.join(format!("{name}.part"));
        let fetched = self.fetcher.fetch(file, params, &part, &id.to_string(), cancel).await;
        let outcome = match fetched {
            Ok(direct_path) => self.keep(id, &part, folder, name, direct_path).await,
            Err(status) => Err(status),
        };
        let Err(status) = outcome else { return outcome };
        let _ = tokio::fs::remove_file(&part).await;
        let state = match status {
            WA_ERR_CANCELLED => return outcome,
            WA_ERR_NOT_FOUND => files::EXPIRED,
            _ => files::FAILED,
        };
        let _ = self.ingest.write(move |b| files::failed(b, id, state)).await;
        outcome
    }

    /// The part file checked out: it gets its name, and the folder is trimmed.
    async fn keep(&self, id: i64, part: &Path, folder: &Path, name: String, direct_path: Option<String>) -> Outcome {
        // Before it has its name, so the file never shows without it (SEC-FILE-01).
        let marked = files::mark_from_internet(part);
        let target = folder.join(&name);
        tokio::fs::rename(part, &target).await.map_err(|_| WA_ERR_IO)?;
        let limit = self.limit;
        let kept = move |b: &mut Batch| {
            files::here(b, id, &name, direct_path.as_deref(), marked)?;
            files::trim(b, limit, id)
        };
        let dropped = self.ingest.write(kept).await.map_err(|_| WA_ERR_IO)?;
        for old in dropped {
            let _ = tokio::fs::remove_file(folder.join(old)).await;
        }
        Ok(target)
    }

    /// Waits for one of the `AT_ONCE` places. `None`: cancelled or closed.
    async fn turn(&self, id: i64) -> Option<Turn<'_>> {
        let wait = {
            let mut queue = self.queue.lock_or_recover();
            if queue.closed {
                return None;
            }
            if queue.running < AT_ONCE {
                queue.running += 1;
                None
            } else {
                let (go, wait) = oneshot::channel();
                queue.waiting.push((id, go));
                Some(wait)
            }
        };
        // The one that ends hands its place on.
        if let Some(wait) = wait {
            wait.await.ok()?;
        }
        Some(Turn(self))
    }

    /// Notes that the file was shown, after the answer: the app doesn't wait for it.
    fn touch(&self, id: i64) {
        let store = self.ingest.store().clone();
        tokio::spawn(async move { store.write(move |c| files::touch(c, id, now_ms(), TOUCH_EVERY_MS)).await });
    }
}

/// Ends a job: those waiting for it get its answer, or WA_ERR_CANCELLED if it was dropped.
struct Finish<'a> {
    downloads: &'a Downloads,
    id: i64,
    done: watch::Sender<Option<Outcome>>,
}

impl Finish<'_> {
    fn with(self, outcome: Outcome) -> Outcome {
        self.done.send_replace(Some(outcome.clone()));
        outcome
    }
}

impl Drop for Finish<'_> {
    fn drop(&mut self) {
        self.downloads.queue.lock_or_recover().jobs.remove(&self.id);
        self.done.send_if_modified(|outcome| outcome.is_none() && outcome.replace(Err(WA_ERR_CANCELLED)).is_none());
    }
}

struct Turn<'a>(&'a Downloads);

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut queue = self.0.queue.lock_or_recover();
        while let Some((_, next)) = queue.waiting.pop() {
            if next.send(()).is_ok() {
                return;
            }
        }
        queue.running -= 1;
    }
}
