//! Received files with made-up messages and a made-up fetcher (SEC-REL-03): the queue, the file's
//! name and mark, the states the chat shows, and the folder's limit. The library's own download and
//! decryption are the old core's, tested in `downloads.rs`.

use super::*;
use crate::engine::ingest::tests::{ANA, GROUP, ME_PN, message, play, start};
use crate::engine::store::sql::{row, sql};
use crate::engine::testing::Folder;
use crate::{WA_ERR_NETWORK, WA_ERR_REMOTE, WA_ERR_TIMEOUT};
use diesel::sql_types::{BigInt, Nullable, Text};
use std::time::Duration;
use tokio::sync::Semaphore;
use whatsapp_rust::buffa::MessageField;
use whatsapp_rust::waproto::whatsapp as wa;

/// Writes a made-up file once the gate lets it, and answers what `fail` says.
#[derive(Clone)]
struct Fake {
    started: Arc<Mutex<Vec<String>>>,
    gate: Arc<Semaphore>,
    fail: Arc<Mutex<Option<c_int>>>,
}

impl Fake {
    fn open() -> Self {
        Self::closed(1000)
    }

    fn closed(permits: usize) -> Self {
        Self { started: Arc::default(), gate: Arc::new(Semaphore::new(permits)), fail: Arc::default() }
    }

    fn started(&self) -> Vec<String> {
        self.started.lock_or_recover().clone()
    }
}

#[async_trait]
impl Fetcher for Fake {
    async fn fetch(&self, file: &Wanted, _: &StoredDownloadParams, part: &Path, _: &str, cancel: Arc<AtomicBool>) -> Result<Option<String>, c_int> {
        self.started.lock_or_recover().push(file.wa_id.clone());
        self.gate.acquire().await.expect("gate").forget();
        if cancel.load(Ordering::SeqCst) {
            return Err(WA_ERR_CANCELLED);
        }
        std::fs::write(part, b"made-up picture").expect("part");
        match *self.fail.lock_or_recover() {
            Some(status) => Err(status),
            None => Ok(None),
        }
    }

    async fn fetch_preview(&self, params: &preview::Params, cancel: Arc<AtomicBool>) -> Result<Vec<u8>, c_int> {
        self.started.lock_or_recover().push(format!("preview of kind {}", params.0.kind));
        self.gate.acquire().await.expect("gate").forget();
        if cancel.load(Ordering::SeqCst) {
            return Err(WA_ERR_CANCELLED);
        }
        match *self.fail.lock_or_recover() {
            Some(status) => Err(status),
            None => Ok(b"made-up preview".to_vec()),
        }
    }
}

fn photo(path: &str, size: u64) -> wa::Message {
    wa::Message {
        image_message: MessageField::some(wa::message::ImageMessage {
            direct_path: Some(path.into()),
            media_key: Some(vec![7; 32]),
            file_sha256: Some(vec![1; 32]),
            file_enc_sha256: Some(vec![2; 32]),
            file_length: Some(size),
            mimetype: Some("image/jpeg".into()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

struct Setup {
    _folder: Folder,
    ingest: Arc<Ingest>,
    media: PathBuf,
    fake: Fake,
    downloads: Arc<Downloads>,
}

/// Photos `P1`…`Pn` from Ana in a group, `size` bytes each, and downloads with `limit`.
async fn setup(name: &str, photos: usize, size: u64, limit: i64, fake: Fake) -> Setup {
    let (folder, ingest) = start(name).await;
    let steps: Vec<_> = (1..=photos).map(|n| message(GROUP, ANA, &format!("P{n}"), 1000 + n as i64, photo("/v/t62/x", size))).collect();
    play(&ingest, &steps).await;
    let ingest = Arc::new(ingest);
    let media = folder.0.join("media");
    let downloads = Arc::new(Downloads::new(ingest.clone(), Box::new(fake.clone()), limit));
    Setup { _folder: folder, ingest, media, fake, downloads }
}

impl Setup {
    async fn id(&self, wa_id: &'static str) -> i64 {
        let read = self.ingest.store().read(move |c| row!(c, BigInt, "SELECT msg_id FROM message WHERE wa_id = ?", wa_id));
        read.await.expect("read").expect("the message")
    }

    async fn get(&self, wa_id: &'static str) -> Outcome {
        self.downloads.get(self.id(wa_id).await, self.media.clone(), false).await
    }

    /// The user's "Try again".
    async fn again(&self, wa_id: &'static str) -> Outcome {
        self.downloads.get(self.id(wa_id).await, self.media.clone(), true).await
    }

    /// As if the phone's last answer about the file came `ms` ago.
    async fn answered_ago(&self, wa_id: &'static str, ms: i64) {
        let id = self.id(wa_id).await;
        let at = now_ms() - ms;
        let set = self.ingest.write(move |b| sql!(b.c, "UPDATE media SET failed_ms = ? WHERE msg_id = ?", at, id).map(|_| ()));
        set.await.expect("set");
    }

    /// The file's state, name and its message's revision.
    async fn row(&self, wa_id: &'static str) -> (i64, Option<String>, i64) {
        let read = self.ingest.store().read(move |c| {
            row!(
                c,
                (BigInt, Nullable<Text>, BigInt),
                "SELECT f.state, f.local_path, m.rev FROM media AS f JOIN message AS m USING (msg_id) WHERE m.wa_id = ?",
                wa_id
            )
        });
        read.await.expect("read").expect("the file")
    }

    fn spawn(&self, id: i64) -> tokio::task::JoinHandle<Outcome> {
        let (downloads, media) = (self.downloads.clone(), self.media.clone());
        tokio::spawn(async move { downloads.get(id, media, false).await })
    }

    fn waiting(&self) -> usize {
        self.downloads.queue.lock_or_recover().waiting.len()
    }
}

async fn until(what: &str, check: impl Fn() -> bool) {
    for _ in 0..500 {
        if check() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never: {what}");
}

#[tokio::test]
async fn a_file_comes_once_with_its_name_and_mark_and_the_chat_sees_it() {
    let s = setup("media-once", 1, 100, FOLDER_LIMIT, Fake::open()).await;
    let id = s.id("P1").await;
    let (_, _, rev) = s.row("P1").await;

    let path = s.get("P1").await.expect("downloaded");
    assert_eq!(path, s.media.join(format!("{id}.jpg")), "named by its message");
    assert_eq!(std::fs::read(&path).expect("file"), b"made-up picture");
    assert!(!s.media.join(format!("{id}.jpg.part")).exists(), "no part file left");
    let mark = std::fs::read_to_string(format!("{}:Zone.Identifier", path.display())).expect("Mark-of-the-Web");
    assert!(mark.contains("ZoneId=3"));
    let (state, name, changed) = s.row("P1").await;
    assert_eq!((state, name.as_deref()), (files::HERE, Some(format!("{id}.jpg").as_str())));
    assert!(changed > rev, "an open chat reads the message again");

    assert_eq!(s.get("P1").await, Ok(path.clone()), "the second time it is there");
    std::fs::remove_file(&path).expect("deleted outside");
    assert_eq!(s.get("P1").await, Ok(path), "a file deleted outside the app comes again");
    assert_eq!(s.fake.started(), ["P1", "P1"]);
}

#[tokio::test]
async fn two_asks_for_one_file_make_one_download() {
    let s = setup("media-twice", 1, 100, FOLDER_LIMIT, Fake::closed(0)).await;
    let id = s.id("P1").await;
    let (first, second) = (s.spawn(id), s.spawn(id));
    until("the download started", || s.fake.started().len() == 1).await;
    s.fake.gate.add_permits(1);
    let (first, second) = (first.await.expect("first"), second.await.expect("second"));
    assert!(first.is_ok() && first == second, "both get the file");
    assert_eq!(s.fake.started(), ["P1"]);
}

#[tokio::test]
async fn three_run_at_once_and_the_last_asked_goes_first() {
    let s = setup("media-queue", 5, 100, FOLDER_LIMIT, Fake::closed(0)).await;
    let mut asked = Vec::new();
    for (n, wa_id) in ["P1", "P2", "P3", "P4", "P5"].into_iter().enumerate() {
        asked.push(s.spawn(s.id(wa_id).await));
        // One by one, so that the order is the one asked in.
        until("asked", || s.fake.started().len() + s.waiting() == n + 1).await;
    }
    assert_eq!(s.fake.started(), ["P1", "P2", "P3"], "three at once");
    s.fake.gate.add_permits(1);
    until("a fourth started", || s.fake.started().len() == 4).await;
    assert_eq!(s.fake.started()[3], "P5", "the one asked for last is on the screen now");
    s.fake.gate.add_permits(10);
    for download in asked {
        assert!(download.await.expect("joined").is_ok());
    }
    assert_eq!(s.fake.started()[4], "P4");
}

#[tokio::test]
async fn a_failed_download_leaves_nothing_and_the_chat_says_why() {
    let s = setup("media-failed", 2, 100, FOLDER_LIMIT, Fake::open()).await;
    *s.fake.fail.lock_or_recover() = Some(WA_ERR_NETWORK);
    assert_eq!(s.get("P1").await, Err(WA_ERR_NETWORK));
    assert_eq!(s.row("P1").await.0, files::FAILED, "it can be tried again");
    assert_eq!(std::fs::read_dir(&s.media).expect("folder").count(), 0, "no file and no part file");

    *s.fake.fail.lock_or_recover() = Some(WA_ERR_TIMEOUT);
    assert_eq!(s.get("P1").await, Err(WA_ERR_TIMEOUT), "the phone didn't answer: another try later");
    assert_eq!(s.row("P1").await.0, files::FAILED);

    *s.fake.fail.lock_or_recover() = Some(WA_ERR_NOT_FOUND);
    assert_eq!(s.get("P2").await, Err(WA_ERR_NOT_FOUND));
    assert_eq!(s.row("P2").await.0, files::EXPIRED, "the phone no longer has it");
    assert_eq!(s.get("P2").await, Err(WA_ERR_NOT_FOUND), "not asked for again");
    assert_eq!(s.fake.started(), ["P1", "P1", "P2"]);

    // The user's "Try again" goes to the phone, which has it now.
    *s.fake.fail.lock_or_recover() = None;
    s.answered_ago("P2", AGAIN_AFTER_MS).await;
    assert!(s.again("P2").await.is_ok(), "the phone uploaded it again");
    assert_eq!(s.row("P2").await.0, files::HERE);
    assert_eq!(s.fake.started(), ["P1", "P1", "P2", "P2"]);
}

/// C3b retest 3: the automatic try ended with a copy that can't be opened, and a click a few
/// seconds later sent the phone the same request again. The phone never answered that one, and after
/// 35 s the app said it was off. Now the answer is remembered, after a restart too, and only "Try
/// again" asks the phone, no sooner than 30 s after its last answer.
#[tokio::test]
async fn a_copy_that_cant_be_opened_is_remembered_and_tried_again_only_when_asked() {
    let s = setup("media-unreadable", 1, 100, FOLDER_LIMIT, Fake::open()).await;
    *s.fake.fail.lock_or_recover() = Some(WA_ERR_REMOTE);
    assert_eq!(s.get("P1").await, Err(WA_ERR_REMOTE), "the automatic try");
    assert_eq!(s.row("P1").await.0, files::UNREADABLE);
    assert_eq!(s.get("P1").await, Err(WA_ERR_REMOTE), "the click: the same words at once");
    let later = Arc::new(Downloads::new(s.ingest.clone(), Box::new(s.fake.clone()), FOLDER_LIMIT));
    assert_eq!(later.get(s.id("P1").await, s.media.clone(), false).await, Err(WA_ERR_REMOTE), "after a restart too");
    assert_eq!(s.fake.started(), ["P1"], "the phone was asked once");

    // "Try again" at once waits out the 30 s, and a cancel stops the wait.
    let waiting = {
        let (downloads, media, id) = (s.downloads.clone(), s.media.clone(), s.id("P1").await);
        tokio::spawn(async move { downloads.get(id, media, true).await })
    };
    until("waiting", || s.downloads.queue.lock_or_recover().jobs.len() == 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(s.fake.started(), ["P1"], "not sent so soon after the answer");
    assert!(s.downloads.cancel(s.id("P1").await));
    assert_eq!(waiting.await.expect("joined"), Err(WA_ERR_CANCELLED));

    // Later, it goes to the phone. No answer or no network keeps what the phone said last.
    s.answered_ago("P1", AGAIN_AFTER_MS).await;
    *s.fake.fail.lock_or_recover() = Some(WA_ERR_TIMEOUT);
    assert_eq!(s.again("P1").await, Err(WA_ERR_TIMEOUT));
    assert_eq!(s.row("P1").await.0, files::UNREADABLE, "an unanswered request is never remembered");
    assert_eq!(s.get("P1").await, Err(WA_ERR_REMOTE));
    *s.fake.fail.lock_or_recover() = Some(WA_ERR_NETWORK);
    assert_eq!(s.again("P1").await, Err(WA_ERR_NETWORK));
    assert_eq!(s.row("P1").await.0, files::UNREADABLE);
    *s.fake.fail.lock_or_recover() = None;
    assert!(s.again("P1").await.is_ok(), "the phone sent one that opens");
    assert_eq!(s.row("P1").await.0, files::HERE);
    assert_eq!(s.fake.started(), ["P1", "P1", "P1", "P1"]);
}

/// Ashish, after C3b retest 3: no "Try again" when the answer is final. A WhatsApp update could fix
/// a copy that can't be opened, so 30 days later a click asks the phone once more; "the phone no
/// longer has it" stays.
#[tokio::test]
async fn a_copy_that_cant_be_opened_is_asked_for_again_on_a_click_30_days_later() {
    let s = setup("media-unreadable-later", 2, 100, FOLDER_LIMIT, Fake::open()).await;
    *s.fake.fail.lock_or_recover() = Some(WA_ERR_REMOTE);
    assert_eq!(s.get("P1").await, Err(WA_ERR_REMOTE));
    *s.fake.fail.lock_or_recover() = Some(WA_ERR_NOT_FOUND);
    assert_eq!(s.get("P2").await, Err(WA_ERR_NOT_FOUND));
    s.answered_ago("P1", files::UNREADABLE_FOR_MS - 60_000).await;
    s.answered_ago("P2", files::UNREADABLE_FOR_MS * 12).await;
    assert_eq!(s.get("P1").await, Err(WA_ERR_REMOTE), "29 days on: still remembered");
    assert_eq!(s.get("P2").await, Err(WA_ERR_NOT_FOUND), "gone stays gone");
    assert_eq!(s.fake.started(), ["P1", "P2"]);

    s.answered_ago("P1", files::UNREADABLE_FOR_MS).await;
    *s.fake.fail.lock_or_recover() = Some(WA_ERR_REMOTE);
    assert_eq!(s.get("P1").await, Err(WA_ERR_REMOTE), "the click asked the phone");
    assert_eq!(s.fake.started(), ["P1", "P2", "P1"]);
    assert_eq!(s.get("P1").await, Err(WA_ERR_REMOTE), "remembered again, for 30 more days");
    assert_eq!(s.fake.started(), ["P1", "P2", "P1"]);
}

#[tokio::test]
async fn a_cancelled_download_ends_and_keeps_its_state() {
    let s = setup("media-cancel", 4, 100, FOLDER_LIMIT, Fake::closed(0)).await;
    let mut ids = Vec::new();
    for wa_id in ["P1", "P2", "P3", "P4"] {
        ids.push(s.id(wa_id).await);
    }
    let running: Vec<_> = ids[..3].iter().map(|id| s.spawn(*id)).collect();
    until("three running", || s.fake.started().len() == 3).await;
    let waiting = s.spawn(ids[3]);
    until("one waiting", || s.waiting() == 1).await;

    assert!(s.downloads.cancel(ids[3]) && s.downloads.cancel(ids[0]));
    assert!(!s.downloads.cancel(999), "nothing to stop");
    assert_eq!(waiting.await.expect("joined"), Err(WA_ERR_CANCELLED));
    s.fake.gate.add_permits(10);
    let outcomes: Vec<_> = futures_outcomes(running).await;
    assert_eq!(outcomes[0], Err(WA_ERR_CANCELLED), "a running one stops too");
    assert!(outcomes[1].is_ok() && outcomes[2].is_ok());
    assert_eq!((s.row("P1").await.0, s.row("P4").await.0), (files::REMOTE, files::REMOTE), "it can be asked for again");

    s.downloads.close();
    assert_eq!(s.get("P4").await, Err(WA_ERR_CANCELLED), "nothing after a sign-out or quit");
}

/// C3a retest: with Wi-Fi off a download kept trying for minutes, until the connection noticed.
#[tokio::test]
async fn without_a_network_downloads_end_at_once_and_can_be_asked_for_again() {
    let s = setup("media-offline", 5, 100, FOLDER_LIMIT, Fake::closed(0)).await;
    let mut ids = Vec::new();
    for wa_id in ["P1", "P2", "P3", "P4", "P5"] {
        ids.push(s.id(wa_id).await);
    }
    let running: Vec<_> = ids[..3].iter().map(|id| s.spawn(*id)).collect();
    until("three running", || s.fake.started().len() == 3).await;
    let waiting = s.spawn(ids[3]);
    until("one waiting", || s.waiting() == 1).await;

    s.downloads.lost_network(true);
    assert_eq!(waiting.await.expect("joined"), Err(WA_ERR_NETWORK), "a waiting one ends at once");
    s.fake.gate.add_permits(10);
    assert!(futures_outcomes(running).await.iter().all(|outcome| *outcome == Err(WA_ERR_NETWORK)), "the running ones too");
    assert_eq!(s.get("P5").await, Err(WA_ERR_NETWORK), "no new one starts");
    assert_eq!(s.fake.started().len(), 3);
    assert_eq!(s.row("P1").await.0, files::REMOTE, "it can be asked for again");

    s.downloads.network_back();
    assert!(s.get("P5").await.is_ok(), "back online");

    // A dead connection, while Windows still has a network: the next ask starts again.
    s.fake.gate.forget_permits(s.fake.gate.available_permits());
    let again = s.spawn(ids[0]);
    until("started again", || s.fake.started().len() == 5).await;
    s.downloads.lost_network(false);
    s.fake.gate.add_permits(10);
    assert_eq!(again.await.expect("joined"), Err(WA_ERR_NETWORK));
    assert!(s.get("P2").await.is_ok());
}

async fn futures_outcomes(handles: Vec<tokio::task::JoinHandle<Outcome>>) -> Vec<Outcome> {
    let mut outcomes = Vec::new();
    for handle in handles {
        outcomes.push(handle.await.expect("joined"));
    }
    outcomes
}

#[tokio::test]
async fn the_folder_drops_the_files_shown_longest_ago() {
    // 100 bytes each; the limit is 250, so the third one is too many.
    let s = setup("media-trim", 3, 100, 250, Fake::open()).await;
    let first = s.get("P1").await.expect("P1");
    let second = s.get("P2").await.expect("P2");
    let third = s.get("P3").await.expect("P3");
    assert!(!first.exists() && second.exists() && third.exists(), "the oldest went");
    assert_eq!(s.row("P1").await.0, files::REMOTE, "it can be downloaded again");
    assert_eq!(s.row("P2").await.0, files::HERE);
}

/// A link with a larger preview on WhatsApp's servers, all made up (C3a retest).
#[tokio::test]
async fn freeing_a_chat_deletes_its_files_and_keeps_its_messages() {
    let s = setup("media-free", 3, 100, FOLDER_LIMIT, Fake::open()).await;
    let (one, two) = (s.get("P1").await.expect("here"), s.get("P2").await.expect("here"));
    let group = s.ingest.store().read(|c| row!(c, BigInt, "SELECT chat_id FROM message WHERE wa_id = 'P1'")).await.expect("read").expect("the chat");
    assert_eq!(s.downloads.chat_size(group).await, Ok((2, 200)), "P3 was never downloaded");

    let rev = s.row("P1").await.2;
    assert_eq!(s.downloads.free_chat(group, s.media.clone()).await, Ok((2, 200)));
    assert!(!one.exists() && !two.exists(), "the files are gone");
    let (state, name, after) = s.row("P1").await;
    assert_eq!((state, name), (files::REMOTE, None), "it downloads again when shown");
    assert!(after > rev, "the open chat reads it again");
    assert_eq!(s.downloads.chat_size(group).await, Ok((0, 0)));
    let messages = s.ingest.store().read(|c| row!(c, BigInt, "SELECT count(*) FROM message WHERE wa_id LIKE 'P%'")).await;
    assert_eq!(messages.expect("read"), Some(3), "the messages stay");
}

/// The app's frame of a video (the photos stand in for videos: the core treats them alike).
fn frame(path: &std::path::Path) -> std::path::PathBuf {
    let name = path.file_name().and_then(|n| n.to_str()).expect("name");
    path.with_file_name(files::frame_name(name))
}

#[tokio::test]
async fn a_videos_frame_counts_towards_the_limit_and_goes_with_its_video() {
    // 100 bytes each and a 30-byte frame for the first: the limit is 250, so the frame makes it 230,
    // and the third file is too many for both.
    let s = setup("media-frame", 3, 100, 250, Fake::open()).await;
    let first = s.get("P1").await.expect("P1");
    std::fs::write(frame(&first), [0u8; 30]).expect("frame");
    assert_eq!(s.downloads.frame_kept(s.id("P1").await, 30, s.media.clone()).await, Ok(true));
    let second = s.get("P2").await.expect("P2");
    let group = s.ingest.store().read(|c| row!(c, BigInt, "SELECT chat_id FROM message WHERE wa_id = 'P1'")).await.expect("read").expect("the chat");
    assert_eq!(s.downloads.chat_size(group).await, Ok((2, 230)), "Free up space counts the frame");

    let third = s.get("P3").await.expect("P3");
    assert!(!first.exists() && !frame(&first).exists(), "the oldest went with its frame");
    assert!(second.exists() && third.exists());
    let kept = s.ingest.store().read(|c| row!(c, BigInt, "SELECT sum(frame_size) FROM media")).await.expect("read");
    assert_eq!(kept, Some(0), "the frame is out of the count");
    assert_eq!(s.downloads.frame_kept(s.id("P1").await, 30, s.media.clone()).await, Ok(false), "no video, no frame");

    std::fs::write(frame(&second), [0u8; 30]).expect("frame");
    assert_eq!(s.downloads.frame_kept(s.id("P2").await, 30, s.media.clone()).await, Ok(true));
    assert_eq!(s.downloads.free_chat(group, s.media.clone()).await, Ok((2, 230)));
    assert!(!second.exists() && !frame(&second).exists(), "Free up space deletes the frame too");
}

impl Setup {
    /// As the ingest does when an HD copy replaces the standard one: not here, the name kept.
    async fn replaced_by_hd(&self, wa_id: &'static str) {
        let id = self.id(wa_id).await;
        let set = self.ingest.write(move |b| sql!(b.c, "UPDATE media SET state = 0, frame_size = 0, hd = 1 WHERE msg_id = ?", id).map(|_| ()));
        set.await.expect("set");
    }

    /// A frame beside `video`, counted by the store.
    async fn with_frame(&self, wa_id: &'static str, video: &Path) {
        std::fs::write(frame(video), [0u8; 30]).expect("frame");
        assert_eq!(self.downloads.frame_kept(self.id(wa_id).await, 30, self.media.clone()).await, Ok(true));
    }
}

#[tokio::test]
async fn a_failed_download_deletes_the_frame_of_the_file_it_had() {
    let s = setup("media-frame-failed", 1, 100, FOLDER_LIMIT, Fake::open()).await;
    let video = s.get("P1").await.expect("P1");
    s.with_frame("P1", &video).await;
    std::fs::remove_file(&video).expect("deleted outside the app");

    *s.fake.fail.lock_or_recover() = Some(WA_ERR_NETWORK);
    assert_eq!(s.get("P1").await, Err(WA_ERR_NETWORK));
    assert!(!frame(&video).exists(), "no frame without its video");
    let counted = s.ingest.store().read(|c| row!(c, BigInt, "SELECT frame_size FROM media")).await.expect("read");
    assert_eq!(counted, Some(0));
}

#[tokio::test]
async fn an_hd_copy_deletes_the_standard_copys_frame_and_file() {
    let s = setup("media-frame-hd", 1, 100, FOLDER_LIMIT, Fake::open()).await;
    let video = s.get("P1").await.expect("P1");
    s.with_frame("P1", &video).await;
    s.replaced_by_hd("P1").await;

    assert_eq!(s.get("P1").await, Ok(video.clone()), "the HD copy, under the same name");
    assert!(!frame(&video).exists(), "the standard copy's frame went; the app makes the HD one's");

    // A failed download of the HD copy deletes the standard copy and its frame.
    s.with_frame("P1", &video).await;
    s.replaced_by_hd("P1").await;
    *s.fake.fail.lock_or_recover() = Some(WA_ERR_NETWORK);
    assert_eq!(s.get("P1").await, Err(WA_ERR_NETWORK));
    assert!(!video.exists() && !frame(&video).exists(), "neither is left");
}

#[tokio::test]
async fn the_first_download_of_a_run_cleans_the_folder_of_frames_without_a_video() {
    let s = setup("media-frame-sweep", 3, 100, FOLDER_LIMIT, Fake::open()).await;
    let (one, two) = (s.get("P1").await.expect("P1"), s.get("P2").await.expect("P2"));
    s.with_frame("P1", &one).await;
    s.with_frame("P2", &two).await;
    s.replaced_by_hd("P2").await;
    let stray = s.media.join("12345.mp4.frame.jpg");
    let part = s.media.join("12346.mp4.frame.jpg.part");
    let other = s.media.join("notes.txt");
    for path in [&stray, &part, &other] {
        std::fs::write(path, b"x").expect("file");
    }

    // The next start: a new run of downloads.
    let later = Arc::new(Downloads::new(s.ingest.clone(), Box::new(s.fake.clone()), FOLDER_LIMIT));
    later.get(s.id("P3").await, s.media.clone(), false).await.expect("P3");

    assert!(one.exists() && frame(&one).exists(), "a video that is here keeps its frame");
    assert!(!two.exists() && !frame(&two).exists(), "the replaced standard copy went with its frame");
    assert!(!stray.exists() && !part.exists(), "frames without a video went");
    assert!(other.exists(), "a file it doesn't know stays");
    assert_eq!(s.row("P2").await.1, None, "the store forgot the replaced copy");
}

fn link(with_preview: bool) -> wa::Message {
    let preview = |value: Vec<u8>| with_preview.then_some(value);
    wa::Message {
        extended_text_message: MessageField::some(wa::message::ExtendedTextMessage {
            text: Some("https://example.com/a".into()),
            matched_text: Some("https://example.com/a".into()),
            title: Some("A made-up page".into()),
            jpeg_thumbnail: Some(vec![0xFF, 0xD8, 0xFF]),
            thumbnail_direct_path: with_preview.then(|| "/v/t62/link".into()),
            media_key: preview(vec![7; 32]),
            thumbnail_sha256: preview(vec![1; 32]),
            thumbnail_enc_sha256: preview(vec![2; 32]),
            thumbnail_width: Some(1200),
            thumbnail_height: Some(630),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_links_larger_preview_comes_once_and_its_size_is_known() {
    let (folder, ingest) = start("media-preview").await;
    play(&ingest, &[message(GROUP, ANA, "L1", 1000, link(true)), message(GROUP, ANA, "L2", 1001, link(false))]).await;
    let ingest = Arc::new(ingest);
    let media = folder.0.join("media");
    let fake = Fake::open();
    let downloads = Arc::new(Downloads::new(ingest.clone(), Box::new(fake.clone()), FOLDER_LIMIT));
    let id = |wa_id: &'static str| {
        let ingest = ingest.clone();
        async move { ingest.store().read(move |c| row!(c, BigInt, "SELECT msg_id FROM message WHERE wa_id = ?", wa_id)).await.expect("read").expect("one") }
    };
    let (with, without) = (id("L1").await, id("L2").await);
    let size = ingest.store().read(move |c| row!(c, (Nullable<BigInt>, Nullable<BigInt>), "SELECT width, height FROM preview WHERE msg_id = ?", with));
    assert_eq!(size.await.expect("read"), Some((Some(1200), Some(630))), "the layout knows its shape before it comes");

    let path = downloads.preview(with, media.clone()).await.expect("fetched");
    assert_eq!(path, media.join(format!("{with}.preview.jpg")));
    assert_eq!(std::fs::read(&path).expect("file"), b"made-up preview");
    assert!(std::fs::read_to_string(format!("{}:Zone.Identifier", path.display())).expect("mark").contains("ZoneId=3"));
    assert_eq!(downloads.preview(with, media.clone()).await, Ok(path), "the second time it is there");
    assert_eq!(fake.started(), ["preview of kind 1"], "a link's own keys");

    assert_eq!(downloads.preview(without, media.clone()).await, Err(WA_ERR_NOT_FOUND), "only the small picture");
    std::fs::remove_file(media.join(format!("{with}.preview.jpg"))).expect("deleted outside");
    *fake.fail.lock_or_recover() = Some(WA_ERR_NOT_FOUND);
    assert_eq!(downloads.preview(with, media.clone()).await, Err(WA_ERR_NOT_FOUND));
    assert_eq!(downloads.preview(with, media).await, Err(WA_ERR_NOT_FOUND), "not asked for again: the small one stays");
    assert_eq!(fake.started().len(), 2);
}

/// A made-up page, encrypted as WhatsApp encrypts a document's first page.
fn sealed_page(key: &[u8], page: &[u8]) -> Vec<u8> {
    use whatsapp_rust::wacore::libsignal::crypto::{aes_256_cbc_encrypt_into, hmac_sha256_two_part};
    let mut keys = [0u8; 112];
    whatsapp_rust::wacore::crypto::hkdf_sha256_into(key, None, b"WhatsApp Document Thumbnail Keys", &mut keys).expect("keys");
    let mut sealed = Vec::new();
    aes_256_cbc_encrypt_into(page, &keys[16..48], &keys[..16], &mut sealed).expect("sealed");
    let mac = hmac_sha256_two_part(&keys[48..80], &keys[..16], &sealed);
    sealed.extend_from_slice(&mac[..10]);
    sealed
}

#[test]
fn a_documents_first_page_opens_with_its_own_keys_and_nothing_else() {
    let key = [9u8; 32];
    let page = b"made-up first page".to_vec();
    let mut sha = whatsapp_rust::wacore::libsignal::crypto::CryptographicHash::new("SHA-256").expect("sha");
    sha.update(&page);
    let hash = sha.finalize();
    let sealed = sealed_page(&key, &page);
    assert_eq!(preview::open_document_page(sealed.clone(), &key, Some(&hash)), Some(page.clone()));
    assert_eq!(preview::open_document_page(sealed.clone(), &key, None), Some(page));
    assert_eq!(preview::open_document_page(sealed.clone(), &[8u8; 32], None), None, "another key");
    assert_eq!(preview::open_document_page(sealed.clone(), &key, Some(&[0u8; 32])), None, "another picture");
    let mut changed = sealed.clone();
    changed[0] ^= 1;
    assert_eq!(preview::open_document_page(changed, &key, None), None, "a changed byte");
    assert_eq!(preview::open_document_page(sealed[..10].to_vec(), &key, None), None, "too short");
}

#[test]
fn file_names_take_only_a_plain_extension() {
    let name = |kind, mime: Option<&str>, file: Option<&str>| files::name(7, &Wanted { kind, mime: mime.map(str::to_owned), file_name: file.map(str::to_owned), ..wanted() });
    assert_eq!(name(9, Some("image/webp"), None), "7.webp", "a sticker");
    assert_eq!(name(2, Some("image/png"), None), "7.png");
    assert_eq!(name(2, None, None), "7.jpg");
    assert_eq!(name(3, Some("video/mp4"), None), "7.mp4");
    assert_eq!(name(8, Some("application/pdf"), Some("..\\..\\x.exe")), "7.pdf", "the type wins over the name");
    assert_eq!(name(8, Some("application/zip"), Some("Report.TAR.GZ")), "7.gz");
    assert_eq!(name(8, None, Some("a\\b.ex e")), "7.bin", "nothing odd from the sender's name");
    assert_eq!(name(8, None, None), "7.bin");
}

#[test]
fn the_upload_request_names_the_sender_only_in_a_group() {
    let group = Wanted { group: true, chat_jid: Some(GROUP.into()), sender_jid: Some(ANA.into()), ..wanted() };
    assert_eq!(group.origin(Some(ME_PN)).participant.as_deref(), Some(ANA));
    let mine = Wanted { from_me: true, sender_jid: None, ..group.clone() };
    assert_eq!(mine.origin(Some(ME_PN)).participant.as_deref(), Some(ME_PN), "the user's own ID for their messages");
    let direct = Wanted { group: false, chat_jid: Some(ANA.into()), ..group };
    let origin = direct.origin(Some(ME_PN));
    assert_eq!((origin.chat.as_str(), origin.participant), (ANA, None));
}

fn wanted() -> Wanted {
    Wanted {
        wa_id: "A".into(),
        kind: 2,
        group: false,
        chat_jid: None,
        from_me: false,
        sender_jid: None,
        mime: None,
        file_name: None,
        size: None,
        direct_path: None,
        media_key: None,
        file_sha256: None,
        file_enc_sha256: None,
        state: 0,
        local_path: None,
        failed_ms: 0,
    }
}

/// A message that disappeared leaves its file and frame for the folder (plan-09 disappearing messages);
/// a file open in another app stays named and goes the next time.
#[tokio::test]
async fn the_file_of_a_message_that_went_is_deleted_and_one_in_use_later() {
    use std::os::windows::fs::OpenOptionsExt;
    let s = setup("media-left", 2, 100, FOLDER_LIMIT, Fake::open()).await;
    let (one, two) = (s.get("P1").await.expect("P1"), s.get("P2").await.expect("P2"));
    std::fs::write(frame(&one), [0u8; 30]).expect("frame");
    let ended = s.ingest.write(|b| {
        sql!(b.c, "UPDATE message SET expires_ms = 1 WHERE wa_id IN ('P1', 'P2')")?;
        crate::engine::ingest::ending::remove_ended(b)
    });
    assert_eq!(ended.await.expect("pass"), 2);
    let named = || s.ingest.store().read(|c| row!(c, BigInt, "SELECT count(*) FROM left_file"));
    assert_eq!(named().await.expect("read"), Some(2));

    let open = std::fs::OpenOptions::new().read(true).share_mode(0).open(&two).expect("open, not shared");
    s.downloads.remove_left().await;
    assert!(!one.exists() && !frame(&one).exists(), "the file and its frame are gone");
    assert!(two.exists(), "in use");
    assert_eq!(named().await.expect("read"), Some(1), "kept for the next time");

    drop(open);
    s.downloads.remove_left().await;
    assert!(!two.exists());
    assert_eq!(named().await.expect("read"), Some(0));
}