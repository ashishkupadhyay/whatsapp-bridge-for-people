//! Files are copied and encrypted in pieces, uploaded by a fake that stands for the media server, and
//! their messages written after. A gone encrypted file is made again, the same; Cancel stops a running
//! upload. Made-up bytes only (SEC-REL-03).

use super::status::{Phase, Status};
use super::uploading::{Done, Request, Uploader, keep_uploading, part_of, prepare, store_file};
use crate::engine::ingest::Ingest;
use crate::engine::ingest::tests::{BEN, message, one, play, start, text};
use crate::engine::media::Downloads;
use crate::engine::outbox_tests::chat_and_places;
use crate::engine::outgoing;
use crate::uploads::{Failure, UploadControl};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use whatsapp_rust::async_trait;
use whatsapp_rust::wacore::download::MediaType;
use whatsapp_rust::wacore::upload::EncryptedMediaInfo;

/// Reads each file it is given to the end and remembers its length and hash; `hold` makes it wait
/// for a Cancel instead.
#[derive(Default)]
struct Server {
    got: Mutex<Vec<(u64, [u8; 32])>>,
    hold: bool,
}

#[async_trait]
impl Uploader for Server {
    async fn upload(&self, file: PathBuf, enc_len: u64, info: EncryptedMediaInfo, _: MediaType, control: Arc<UploadControl>) -> Result<Done, Failure> {
        if self.hold {
            while control.stopped().is_none() {
                sleep(Duration::from_millis(20)).await;
            }
            return Err(Failure::Cancelled);
        }
        let bytes = std::fs::read(&file).expect("the encrypted file");
        assert_eq!(bytes.len() as u64, enc_len);
        self.got.lock().expect("got").push((enc_len, info.file_enc_sha256));
        Ok(Done { url: "https://example.com/made-up".into(), direct_path: "/made/up".into(), key_at_s: 1_800_000_000 })
    }
}

/// Running uploads are known by their message's ID (`crate::uploads`), and every test's store starts
/// its IDs at 1: the tests that run the loop take turns.
static ONE_LOOP: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Downloads nothing: these files are the user's own.
struct NoFetch;

#[async_trait]
impl crate::engine::media::Fetcher for NoFetch {
    async fn fetch(
        &self,
        _: &crate::engine::media::files::Wanted,
        _: &crate::StoredDownloadParams,
        _: &Path,
        _: &str,
        _: Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<Option<String>, std::ffi::c_int> {
        Err(crate::WA_ERR_NOT_FOUND)
    }

    async fn fetch_preview(&self, _: &crate::engine::media::preview::Params, _: Arc<std::sync::atomic::AtomicBool>) -> Result<Vec<u8>, std::ffi::c_int> {
        Err(crate::WA_ERR_NOT_FOUND)
    }
}

fn up() -> Status {
    Status { phase: Phase::Connected, catching_up: 0 }
}

/// A made-up file of `len` bytes in `folder`.
fn made_up_file(folder: &Path, len: usize) -> PathBuf {
    let path = folder.join("made-up-source.jpg");
    let bytes: Vec<u8> = (0..len).map(|n| (n % 251) as u8).collect();
    std::fs::write(&path, bytes).expect("source");
    path
}

fn request(source: PathBuf, folder: PathBuf) -> Request {
    let (kind, media_type) = outgoing::kind_of("image").expect("a kind");
    Request { source, folder, kind, media_type, width: Some(640), height: Some(480), ..Default::default() }
}

struct Setup {
    _folder: crate::engine::testing::Folder,
    ingest: Arc<Ingest>,
    chat: i64,
    media: PathBuf,
    outgoing: PathBuf,
    source: PathBuf,
}

async fn setup(name: &str, len: usize) -> Setup {
    let (folder, ingest) = start(name).await;
    play(&ingest, &[message(BEN, BEN, "B1", 10, text("hi"))]).await;
    let chat = chat_and_places(&ingest, BEN).await.0;
    let (media, outgoing) = (folder.0.join("media"), folder.0.join("outgoing"));
    std::fs::create_dir_all(&media).expect("media");
    let source = made_up_file(&folder.0, len);
    Setup { _folder: folder, ingest: Arc::new(ingest), chat, media, outgoing, source }
}

fn no_limits() -> crate::MediaLimits {
    crate::MediaLimits { image: 1 << 30, video: 1 << 30, audio: 1 << 30, document: 1 << 30, from_server: [true; 3] }
}

#[test]
fn a_file_is_copied_and_encrypted_in_one_pass_and_the_same_key_makes_the_same_bytes() {
    let folder = crate::engine::testing::Folder::new("uploading-prepare");
    let source = made_up_file(&folder.0, 300_000);
    let (copy, encrypted) = (folder.0.join("copy"), folder.0.join("out").join("file.enc"));
    let made = prepare(&source, Some(&copy), &encrypted, MediaType::Image, None).expect("prepared");
    assert_eq!(std::fs::read(part_of(&copy)).expect("copy"), std::fs::read(&source).expect("source"), "the copy is the file");
    assert_eq!(std::fs::metadata(&encrypted).expect("encrypted").len(), made.enc_len);
    assert_eq!(made.enc_len, (300_000 / 16 + 1) * 16 + 10, "AES blocks and the MAC");
    assert!(!part_of(&encrypted).exists(), "the encrypted file has its name once whole");

    let again = folder.0.join("again.enc");
    let remade = prepare(&source, None, &again, MediaType::Image, Some(&made.info.media_key)).expect("again");
    assert_eq!(remade.info.file_enc_sha256, made.info.file_enc_sha256, "the same key, the same bytes");
    assert_eq!(std::fs::read(&again).expect("again"), std::fs::read(&encrypted).expect("first"));

    let gone = folder.0.join("gone.jpg");
    assert!(prepare(&gone, Some(&folder.0.join("c2")), &folder.0.join("e2.enc"), MediaType::Image, None).is_err());
    assert!(!part_of(&folder.0.join("c2")).exists() && !folder.0.join("e2.enc").exists(), "nothing left behind");
}

#[tokio::test]
async fn a_file_goes_to_the_media_server_then_its_message_and_its_encrypted_file_goes_after_the_ack() {
    let _turn = ONE_LOOP.lock().await;
    let s = setup("uploading-flow", 200_000).await;
    let id = store_file(&s.ingest, s.chat, ("3EB0UP1".into(), "3EB0UP1H".into()), request(s.source.clone(), s.media.clone()), &s.outgoing, no_limits())
        .await
        .expect("stored");
    let name = one(&s.ingest, "SELECT count(*) FROM media WHERE local_path IS NOT NULL").await;
    assert_eq!(name, 1);
    assert!(s.media.join(format!("{id}.jpg")).is_file(), "the copy has its name in the media folder");
    assert!(s.outgoing.join("3EB0UP1.enc").is_file());
    assert!(std::fs::read_dir(&s.media).expect("media").all(|entry| !entry.expect("entry").file_name().to_string_lossy().ends_with(".part")));

    let server = Arc::new(Server::default());
    let downloads = Arc::new(Downloads::new(s.ingest.clone(), Box::new(NoFetch), 1 << 30));
    downloads.remember(&s.media);
    let (_status, connected) = watch::channel(up());
    let (stop, stopping) = watch::channel(false);
    let uploader: Arc<dyn Uploader> = server.clone();
    let loop_ = tokio::spawn(keep_uploading(s.ingest.clone(), uploader, connected, stopping, s.outgoing.clone(), downloads));
    timeout(Duration::from_secs(10), async {
        while one(&s.ingest, "SELECT count(*) FROM upload WHERE uploaded_ms > 0").await == 0 {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("uploaded");
    assert_eq!(server.got.lock().expect("got").len(), 1, "once");
    assert_eq!(one(&s.ingest, "SELECT count(*) FROM media WHERE direct_path = '/made/up'").await, 1);

    // Acked: the encrypted file goes.
    s.ingest.write(|b| crate::engine::sends::acked(b, 0, "", false)).await.expect("nothing");
    s.ingest
        .write(|b| crate::engine::store::sql::sql!(b.c, "UPDATE message SET ack = 1 WHERE wa_id = '3EB0UP1'").map(drop))
        .await
        .expect("acked");
    timeout(Duration::from_secs(10), async {
        while s.outgoing.join("3EB0UP1.enc").exists() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("its encrypted file went");
    stop.send_replace(true);
    timeout(Duration::from_secs(10), loop_).await.expect("ends").expect("ran");
    assert_eq!(one(&s.ingest, "SELECT count(*) FROM upload").await, 0);
}

#[tokio::test]
async fn an_encrypted_file_that_is_gone_is_made_again_the_same() {
    let _turn = ONE_LOOP.lock().await;
    let s = setup("uploading-remade", 100_000).await;
    store_file(&s.ingest, s.chat, ("3EB0UP2".into(), "3EB0UP2H".into()), request(s.source.clone(), s.media.clone()), &s.outgoing, no_limits()).await.expect("stored");
    let first = std::fs::read(s.outgoing.join("3EB0UP2.enc")).expect("encrypted");
    std::fs::remove_file(s.outgoing.join("3EB0UP2.enc")).expect("gone");
    let server = Arc::new(Server::default());
    let downloads = Arc::new(Downloads::new(s.ingest.clone(), Box::new(NoFetch), 1 << 30));
    downloads.remember(&s.media);
    let (_status, connected) = watch::channel(up());
    let (stop, stopping) = watch::channel(false);
    let uploader: Arc<dyn Uploader> = server.clone();
    let loop_ = tokio::spawn(keep_uploading(s.ingest.clone(), uploader, connected, stopping, s.outgoing.clone(), downloads));
    timeout(Duration::from_secs(10), async {
        while one(&s.ingest, "SELECT count(*) FROM upload WHERE uploaded_ms > 0").await == 0 {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("uploaded");
    assert_eq!(std::fs::read(s.outgoing.join("3EB0UP2.enc")).expect("made again"), first, "byte for byte");
    stop.send_replace(true);
    timeout(Duration::from_secs(10), loop_).await.expect("ends").expect("ran");
}

#[tokio::test]
async fn cancel_stops_a_running_upload_and_leaves_not_sent() {
    let _turn = ONE_LOOP.lock().await;
    let s = setup("uploading-cancel", 50_000).await;
    let id = store_file(&s.ingest, s.chat, ("3EB0UP3".into(), "3EB0UP3H".into()), request(s.source.clone(), s.media.clone()), &s.outgoing, no_limits())
        .await
        .expect("stored");
    let server = Arc::new(Server { hold: true, ..Default::default() });
    let downloads = Arc::new(Downloads::new(s.ingest.clone(), Box::new(NoFetch), 1 << 30));
    let (_status, connected) = watch::channel(up());
    let (stop, stopping) = watch::channel(false);
    let uploader: Arc<dyn Uploader> = server.clone();
    let loop_ = tokio::spawn(keep_uploading(s.ingest.clone(), uploader, connected, stopping, s.outgoing.clone(), downloads));
    timeout(Duration::from_secs(10), async {
        while !crate::uploads::is_running(&id.to_string()) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("running");
    assert_eq!(crate::uploads::cancel(&id.to_string()), crate::uploads::CancelResult::Stopped);
    timeout(Duration::from_secs(10), async {
        while one(&s.ingest, "SELECT count(*) FROM message WHERE wa_id = '3EB0UP3' AND send_error = -1").await == 0 {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("Not sent");
    assert_eq!(one(&s.ingest, "SELECT stopped FROM upload").await, outgoing::CANCELLED);
    assert!(s.outgoing.join("3EB0UP3.enc").is_file(), "kept for Try again");
    stop.send_replace(true);
    timeout(Duration::from_secs(10), loop_).await.expect("ends").expect("ran");
}

#[tokio::test]
async fn a_file_over_whatsapps_limit_is_refused_before_anything_is_written() {
    let s = setup("uploading-limit", 10_000).await;
    let limits = crate::MediaLimits { image: 5_000, ..no_limits() };
    let refused = store_file(&s.ingest, s.chat, ("3EB0UP4".into(), "3EB0UP4H".into()), request(s.source.clone(), s.media.clone()), &s.outgoing, limits).await;
    assert!(matches!(refused, Err(super::uploading::NotStored::TooLarge)));
    assert_eq!(one(&s.ingest, "SELECT count(*) FROM message WHERE wa_id = '3EB0UP4'").await, 0);
    assert!(!s.outgoing.exists() || std::fs::read_dir(&s.outgoing).expect("outgoing").next().is_none(), "nothing written");
}
