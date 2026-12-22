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
//! * A file WhatsApp no longer had is asked for again when the user asks for it, at most every
//!   `ASK_AGAIN` (C3b): the request goes to the phone, which may have the file now. The app never
//!   asks for an expired file by itself.
//! * Without a network, a download ends at once with `WA_ERR_NETWORK`: the app hears from Windows
//!   within a second, while the connection itself notices only after a minute or more (C3a retest).

mod files;
pub(crate) mod pictures;
pub(crate) mod preview;
#[cfg(test)]
mod tests;

use super::batch::Batch;
use super::ingest::{Ingest, now_ms};
use crate::{LockOrRecover, StoredDownloadParams, WA_ERR_CANCELLED, WA_ERR_IO, WA_ERR_NETWORK, WA_ERR_NOT_FOUND};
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
/// An expired file the phone didn't have is asked for again after this, not before (C3b).
const ASK_AGAIN: std::time::Duration = std::time::Duration::from_secs(10 * 60);

/// The file's path, or why it isn't here: a `WA_ERR_` status.
pub(crate) type Outcome = Result<PathBuf, c_int>;

/// Who fetches a file. The tests have their own.
#[async_trait]
pub(crate) trait Fetcher: Send + Sync + 'static {
    /// Fetches `file` into `part`. `Ok` with a new direct path when the phone uploaded it again.
    async fn fetch(&self, file: &Wanted, params: &StoredDownloadParams, part: &Path, progress_id: &str, cancel: Arc<AtomicBool>) -> Result<Option<String>, c_int>;

    /// A link's or document's larger preview, whole and checked (`preview`).
    async fn fetch_preview(&self, params: &preview::Params, cancel: Arc<AtomicBool>) -> Result<Vec<u8>, c_int>;
}

/// How long a preview may take: it is small, and the small picture shows meanwhile.
const PREVIEW_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

#[async_trait]
impl Fetcher for Weak<Client> {
    async fn fetch(&self, file: &Wanted, params: &StoredDownloadParams, part: &Path, progress_id: &str, cancel: Arc<AtomicBool>) -> Result<Option<String>, c_int> {
        let Some(client) = self.upgrade() else { return Err(WA_ERR_CANCELLED) };
        let part_path = part.to_string_lossy();
        let raw_path = format!("{part_path}.raw");
        let target = crate::media_fetch::Target { part_path: &part_path, raw_path: &raw_path, progress_id, cancel: Some(cancel), label: "pe_download" };
        crate::media_fetch::fetch(&client, params, &file.wa_id, &target, |own| file.origin(own)).await
    }

    async fn fetch_preview(&self, params: &preview::Params, cancel: Arc<AtomicBool>) -> Result<Vec<u8>, c_int> {
        use whatsapp_rust::ErrorChainExt;
        let Some(client) = self.upgrade() else { return Err(WA_ERR_CANCELLED) };
        let fetched = tokio::select! {
            fetched = tokio::time::timeout(PREVIEW_TIMEOUT, client.download(params)) => fetched,
            () = crate::media_fetch::stopped(&cancel) => return Err(WA_ERR_CANCELLED),
        };
        let answer = match fetched {
            Ok(Ok(bytes)) if bytes.len() <= preview::MAX_PREVIEW && !params.is_document() => return Ok(bytes),
            Ok(Ok(bytes)) if bytes.len() <= preview::MAX_PREVIEW => {
                return preview::open_document_page(bytes, &params.0.media_key, params.0.sha256.as_deref()).ok_or_else(|| {
                    crate::bridge_log(crate::BRIDGE_LOG_WARNING, "pe_preview: a document's page didn't open");
                    crate::WA_ERR_REMOTE
                });
            }
            Ok(Ok(_)) => return Err(crate::WA_ERR_TOO_LARGE),
            Ok(Err(e)) => e.http_status(),
            Err(_) => None,
        };
        // The status only, never the path or a hash (SEC-LOG-01).
        let why = answer.map_or_else(|| "no answer or a failed check".to_owned(), |status| format!("the media server answered {status}"));
        crate::bridge_log(crate::BRIDGE_LOG_WARNING, &format!("pe_preview: {why}"));
        Err(match answer {
            Some(404 | 410) => WA_ERR_NOT_FOUND,
            _ => WA_ERR_NETWORK,
        })
    }
}

pub(crate) struct Downloads {
    ingest: Arc<Ingest>,
    fetcher: Box<dyn Fetcher>,
    limit: i64,
    queue: Mutex<Queue>,
    /// Windows has no network: no download starts.
    offline: AtomicBool,
    /// When this run last heard that WhatsApp and the phone don't have a file, by message.
    expired: Mutex<HashMap<i64, std::time::Instant>>,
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
    /// Stopped because the network went: it ends with `WA_ERR_NETWORK`, not as cancelled.
    lost: Arc<AtomicBool>,
}

impl Downloads {
    pub(crate) fn new(ingest: Arc<Ingest>, fetcher: Box<dyn Fetcher>, limit: i64) -> Self {
        Self { ingest, fetcher, limit, queue: Mutex::default(), offline: AtomicBool::new(false), expired: Mutex::default() }
    }

    /// Message `id`'s file in `folder`: there already, or once it has come.
    pub(crate) async fn get(self: &Arc<Self>, id: i64, folder: PathBuf) -> Outcome {
        let file = self.ingest.store().read(move |c| files::wanted(c, id)).await.map_err(|_| WA_ERR_IO)?;
        let Some(file) = file else { return Err(WA_ERR_NOT_FOUND) };
        if let Some(path) = file.here(&folder) {
            self.touch(id);
            return Ok(path);
        }
        if file.state == files::EXPIRED && self.expired.lock_or_recover().get(&id).is_some_and(|at| at.elapsed() < ASK_AGAIN) {
            return Err(WA_ERR_NOT_FOUND);
        }
        let Some(params) = file.params() else { return Err(WA_ERR_NOT_FOUND) };
        if self.offline.load(Ordering::SeqCst) {
            return Err(WA_ERR_NETWORK);
        }
        self.job(id, |cancel| self.run(id, &file, &params, &folder, cancel)).await
    }

    /// Message `id`'s larger preview in `folder` (a link's or a document's): there already, or once
    /// it has come. `WA_ERR_NOT_FOUND` when it has none, or WhatsApp no longer has it.
    pub(crate) async fn preview(self: &Arc<Self>, id: i64, folder: PathBuf) -> Outcome {
        let found = self.ingest.store().read(move |c| preview::wanted(c, id)).await.map_err(|_| WA_ERR_IO)?;
        let Some(file) = found else { return Err(WA_ERR_NOT_FOUND) };
        if let Some(path) = file.here(&folder) {
            return Ok(path);
        }
        if file.state == files::EXPIRED {
            return Err(WA_ERR_NOT_FOUND);
        }
        if self.offline.load(Ordering::SeqCst) {
            return Err(WA_ERR_NETWORK);
        }
        // Its own key in the jobs, beside the message's file.
        self.job(-id, |cancel| self.run_preview(id, file, &folder, cancel)).await
    }

    /// Chat `chat`'s files that are here: how many, and their bytes.
    pub(crate) async fn chat_size(&self, chat: i64) -> Result<(i64, i64), c_int> {
        self.ingest.store().read(move |c| files::chat_size(c, chat)).await.map_err(|_| WA_ERR_IO)
    }

    /// Free up space (UX-CHAT-52): deletes chat `chat`'s files from `folder`, the messages stay.
    /// Returns how many files went and their bytes. A file that can't be deleted now (open in another
    /// app) is forgotten all the same; it is in the folder's count no more.
    pub(crate) async fn free_chat(&self, chat: i64, folder: PathBuf) -> Result<(i64, i64), c_int> {
        let (names, bytes) = self.ingest.write(move |b| files::free_chat(b, chat)).await.map_err(|_| WA_ERR_IO)?;
        let count = names.len() as i64;
        for name in names {
            let _ = tokio::fs::remove_file(folder.join(name)).await;
        }
        Ok((count, bytes))
    }

    /// One job per key: a second ask waits for the first one's answer.
    async fn job<F: Future<Output = Outcome>>(&self, key: i64, work: impl FnOnce(Arc<AtomicBool>) -> F) -> Outcome {
        let id = key;
        let started = {
            let mut queue = self.queue.lock_or_recover();
            if queue.closed {
                return Err(WA_ERR_CANCELLED);
            }
            match queue.jobs.get(&id) {
                Some(job) => Err(job.done.clone()),
                None => {
                    let (done, waiting) = watch::channel(None);
                    let (cancel, lost) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
                    queue.jobs.insert(id, Job { done: waiting, cancel: cancel.clone(), lost: lost.clone() });
                    Ok((done, cancel, lost))
                }
            }
        };
        match started {
            Ok((done, cancel, lost)) => {
                let finish = Finish { downloads: self, id, done };
                let outcome = match work(cancel).await {
                    Err(WA_ERR_CANCELLED) if lost.load(Ordering::SeqCst) => Err(WA_ERR_NETWORK),
                    outcome => outcome,
                };
                finish.with(outcome)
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

    /// The network went (`gone`: Windows has none at all) or the connection proved dead: every
    /// download ends with `WA_ERR_NETWORK`, and while `gone` no new one starts. Their files stay as
    /// they were, so they can be asked for again.
    pub(crate) fn lost_network(&self, gone: bool) {
        if gone {
            self.offline.store(true, Ordering::SeqCst);
        }
        let mut queue = self.queue.lock_or_recover();
        for job in queue.jobs.values() {
            job.lost.store(true, Ordering::SeqCst);
            job.cancel.store(true, Ordering::SeqCst);
        }
        queue.waiting.clear();
    }

    /// Windows has a network again.
    pub(crate) fn network_back(&self) {
        self.offline.store(false, Ordering::SeqCst);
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
            WA_ERR_NOT_FOUND => {
                self.expired.lock_or_recover().insert(id, std::time::Instant::now());
                files::EXPIRED
            }
            _ => files::FAILED,
        };
        let _ = self.ingest.write(move |b| files::failed(b, id, state)).await;
        outcome
    }

    async fn run_preview(&self, id: i64, file: preview::Wanted, folder: &Path, cancel: Arc<AtomicBool>) -> Outcome {
        let Some(_turn) = self.turn(-id).await else { return Err(WA_ERR_CANCELLED) };
        if cancel.load(Ordering::SeqCst) {
            return Err(WA_ERR_CANCELLED);
        }
        let fetched = self.fetcher.fetch_preview(&preview::Params(file), cancel).await;
        let kept = match fetched {
            Ok(bytes) => self.keep_preview(id, folder, bytes).await,
            Err(status) => Err(status),
        };
        if let Err(status) = kept
            && status != WA_ERR_CANCELLED
        {
            let state = preview::state_after(status);
            let _ = self.ingest.write(move |b| preview::failed(b, id, state)).await;
        }
        kept
    }

    async fn keep_preview(&self, id: i64, folder: &Path, bytes: Vec<u8>) -> Outcome {
        let name = preview::name(id);
        let (part, target) = (folder.join(format!("{name}.part")), folder.join(&name));
        let written = async {
            tokio::fs::create_dir_all(folder).await?;
            tokio::fs::write(&part, &bytes).await?;
            // Before it has its name (SEC-FILE-01), as a received file.
            files::mark_from_internet(&part);
            tokio::fs::rename(&part, &target).await
        };
        if written.await.is_err() {
            let _ = tokio::fs::remove_file(&part).await;
            return Err(WA_ERR_IO);
        }
        self.ingest.write(move |b| preview::here(b, id, &name)).await.map_err(|_| WA_ERR_IO)?;
        Ok(target)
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
