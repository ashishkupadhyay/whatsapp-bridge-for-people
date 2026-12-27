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
//! * A file that failed for good (`files::lasting`: the phone no longer has it, or its new copy
//!   can't be opened) answers with that at once, even after a restart, until the user asks for it
//!   `again` (C3b retest 3: a click a few seconds after the automatic try sent the phone the same
//!   request again, which it never answered, and the app said the phone was off). Asked again, the
//!   request goes to the phone no sooner than `AGAIN_AFTER_MS` after its last answer. The app never
//!   asks for such a file by itself. A network failure or an unanswered request is never remembered.
//! * A video's first frame is made once by the app and kept beside it (`files::frame_name`, plan-09
//!   performance, 2026-12-23). The app says how large it is (`frame_kept`), so it counts towards the
//!   limit, and it is deleted with its video by the limit and by Free up space. A download that
//!   fails, or a new copy of the file, deletes the frame of the file it replaces, and an HD copy's
//!   download deletes the standard copy's file. Once a run, before the first download, the folder's
//!   clean-up (`sweep`) deletes frames whose video isn't here and files the store no longer counts.
//! * A message that went (it disappeared, or was deleted) leaves its file's name in `left_file`. The
//!   files go as soon as the core knows the folder: from the app's first ask for a file in a run,
//!   then after each pass that removed messages (`remove_left`, plan-09 disappearing messages).
//! * Without a network, a download ends at once with `WA_ERR_NETWORK`: the app hears from Windows
//!   within a second, while the connection itself notices only after a minute or more (C3a retest).

pub(crate) mod files;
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
/// A request to upload a file again goes to the phone no sooner than this after the phone's last
/// answer about it: one sent 2 to 7 s after an answer was never answered, one 20 s or more after was
/// (C3b retest 3, the tester's log; why WhatsApp ignores it isn't known).
pub(crate) const AGAIN_AFTER_MS: i64 = 30 * 1000;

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
    /// The folder's clean-up ran this run.
    swept: tokio::sync::OnceCell<()>,
    /// The media folder, from the app's first ask for a file.
    folder: Mutex<Option<PathBuf>>,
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
        Self { ingest, fetcher, limit, queue: Mutex::default(), offline: AtomicBool::new(false), swept: tokio::sync::OnceCell::new(), folder: Mutex::default() }
    }

    /// Message `id`'s file in `folder`: there already, or once it has come. `again`: the user asked to
    /// try a file that failed for good once more.
    pub(crate) async fn get(self: &Arc<Self>, id: i64, folder: PathBuf, again: bool) -> Outcome {
        self.remember(&folder);
        self.swept.get_or_init(|| self.sweep(folder.clone())).await;
        let file = self.ingest.store().read(move |c| files::wanted(c, id)).await.map_err(|_| WA_ERR_IO)?;
        let Some(file) = file else { return Err(WA_ERR_NOT_FOUND) };
        if let Some(path) = file.here(&folder) {
            self.touch(id);
            return Ok(path);
        }
        let lasting = files::lasting(file.state);
        if let Some(status) = files::remembered(file.state, file.failed_ms, now_ms()).filter(|_| !again) {
            return Err(status);
        }
        let Some(params) = file.params() else { return Err(WA_ERR_NOT_FOUND) };
        if self.offline.load(Ordering::SeqCst) {
            return Err(WA_ERR_NETWORK);
        }
        let wait = if lasting.is_some() { (file.failed_ms + AGAIN_AFTER_MS - now_ms()).clamp(0, AGAIN_AFTER_MS) } else { 0 };
        self.job(id, |cancel| async move {
            // Inside the job, so that a cancel stops the wait too; the ring turns meanwhile.
            if wait > 0 {
                tokio::select! {
                    () = tokio::time::sleep(std::time::Duration::from_millis(wait.unsigned_abs())) => {}
                    () = crate::media_fetch::stopped(&cancel) => return Err(WA_ERR_CANCELLED),
                }
            }
            self.run(id, &file, &params, &folder, cancel).await
        })
        .await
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
            remove(&folder, &name).await;
        }
        Ok((count, bytes))
    }

    /// The app kept video `id`'s first frame in `folder`, `bytes` long: it counts towards the limit,
    /// which may drop the files shown longest ago. False when the video was freed meanwhile; the frame
    /// is deleted then.
    pub(crate) async fn frame_kept(&self, id: i64, bytes: i64, folder: PathBuf) -> Result<bool, c_int> {
        let limit = self.limit;
        let kept = move |b: &mut Batch| -> Result<(bool, Vec<String>), _> {
            if !files::frame_kept(b, id, bytes)? {
                return Ok((false, Vec::new()));
            }
            Ok((true, files::trim(b, limit, id)?))
        };
        let (here, dropped) = self.ingest.write(kept).await.map_err(|_| WA_ERR_IO)?;
        for old in dropped {
            remove(&folder, &old).await;
        }
        Ok(here)
    }

    /// The folder's clean-up, once a run before the first download: deletes the files the store no
    /// longer counts but still names (a standard copy an HD copy replaced) with their frames, and
    /// every frame, whole or part, whose video isn't here. Nothing else: a file it doesn't know stays.
    async fn sweep(&self, folder: PathBuf) {
        self.remove_left_in(&folder).await;
        let Ok((here, left)) = self.ingest.write(files::sweep).await else { return };
        for name in &left {
            remove(&folder, name).await;
        }
        let Ok(mut entries) = tokio::fs::read_dir(&folder).await else { return };
        while let Ok(Some(entry)) = entries.next_entry().await {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let video = name.strip_suffix(".frame.jpg").or_else(|| name.strip_suffix(".frame.jpg.part"));
            let Some(video) = video else { continue };
            if !here.contains(video) || !folder.join(video).is_file() {
                let _ = tokio::fs::remove_file(entry.path()).await;
            }
        }
    }

    /// The media folder, once the app has named it in this run (plan-09 D4b: a file the user sends is
    /// copied there, and an upload makes its encrypted file again from it).
    pub(crate) fn known_folder(&self) -> Option<PathBuf> {
        self.folder.lock_or_recover().clone()
    }

    pub(crate) fn remember(&self, folder: &Path) {
        let mut known = self.folder.lock_or_recover();
        if known.is_none() {
            *known = Some(folder.to_owned());
        }
    }

    /// Deletes the files of messages that went, if the folder is known; else the first ask for a file
    /// does it.
    pub(crate) async fn remove_left(&self) {
        let folder = self.folder.lock_or_recover().clone();
        if let Some(folder) = folder {
            self.remove_left_in(&folder).await;
        }
    }

    /// A file that can't be deleted now (open in another app) stays named, for the next time.
    async fn remove_left_in(&self, folder: &Path) {
        use crate::engine::ingest::ending;
        let Ok(names) = self.ingest.store().read(ending::left_files).await else { return };
        let mut gone = Vec::new();
        for name in names {
            let deleted = match tokio::fs::remove_file(folder.join(&name)).await {
                Ok(()) => true,
                Err(error) => error.kind() == std::io::ErrorKind::NotFound,
            };
            let _ = tokio::fs::remove_file(folder.join(files::frame_name(&name))).await;
            if deleted {
                gone.push(name);
            }
        }
        if !gone.is_empty() {
            let _ = self.ingest.write(move |b| ending::forget_left_files(b, &gone)).await;
        }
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
        // A copy the store no longer counts (an HD copy replaced it), with its frame.
        let old = file.local_path.clone().filter(|old| *old != name && file.state != files::HERE);
        let outcome = match fetched {
            Ok(direct_path) => self.keep(id, &part, folder, name.clone(), direct_path).await,
            Err(status) => Err(status),
        };
        if let Some(old) = old {
            remove(folder, &old).await;
        }
        let Err(status) = outcome else { return outcome };
        let _ = tokio::fs::remove_file(&part).await;
        // The file isn't here: the frame of an earlier copy goes, and the copy too if the store had
        // stopped counting it (an HD copy replaced it).
        remove(folder, &name).await;
        if status == WA_ERR_CANCELLED {
            return outcome;
        }
        let state = files::failed_state(status);
        // Asked again, an unanswered request or a failed network leaves the phone's last answer as it was.
        if files::lasting(state).is_none() && files::lasting(file.state).is_some() {
            return outcome;
        }
        let now = now_ms();
        let _ = self.ingest.write(move |b| files::failed(b, id, state, now)).await;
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
        // An earlier copy's frame: the app makes the new copy's.
        let _ = tokio::fs::remove_file(folder.join(files::frame_name(&name))).await;
        tokio::fs::rename(part, &target).await.map_err(|_| WA_ERR_IO)?;
        let limit = self.limit;
        let kept = move |b: &mut Batch| {
            files::here(b, id, &name, direct_path.as_deref(), marked)?;
            files::trim(b, limit, id)
        };
        let dropped = self.ingest.write(kept).await.map_err(|_| WA_ERR_IO)?;
        for old in dropped {
            remove(folder, &old).await;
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

/// Deletes the file `name` in `folder` and its video frame, if it has one. A file that can't be deleted
/// now (open in another app) stays; it is out of the folder's count all the same.
async fn remove(folder: &Path, name: &str) {
    let _ = tokio::fs::remove_file(folder.join(name)).await;
    let _ = tokio::fs::remove_file(folder.join(files::frame_name(name))).await;
}