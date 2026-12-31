//! Takes the files the user sends to WhatsApp's media server (plan-09 stage D4b), as `sending.rs`
//! takes texts to WhatsApp: while the connection is up, when something was stored, and when a wait
//! ends. Once the server has a file, its message is due and `sending.rs` writes it.
//!
//! Rules:
//! * A file is never read whole into memory. `prepare` copies it into the media folder and encrypts
//!   it into the outgoing folder in one pass of 64 KB pieces; the upload reads the encrypted file in
//!   pieces too (the old core's `StagedUploadSource`).
//! * The encrypted file stays until the message is acked, deleted or revoked: a restart, a lost
//!   connection or a stall uploads it again, and the server resumes where it stopped. One that is gone
//!   is made again from the file in the media folder with the stored key, which gives the same bytes.
//! * At most `AT_ONCE` uploads run; large ones also wait for the old core's gate.
//! * Progress goes as the old core's `uploadProgress` events, with the message's ID as text, at most
//!   every 150 ms (UX-CHAT-32). A message's copies count as one: an HD copy's bytes are its photo's or
//!   video's too (`Shown`). Cancel (`crate::uploads::cancel`) stops a running one within a buffer.
//! * Sizes, counts and times only in the log, never a path, a name or a URL (SEC-LOG-01).

use super::status::{Phase, Status};
use crate::engine::ingest::{Ingest, now_ms, stopped};
use crate::engine::media::Downloads;
use crate::engine::outgoing::{self, CANCELLED, REFUSED, Together, Waiting};
use crate::uploads::{self as control, Ended, Failure, Phase as Step, Stop, UploadControl, UploadGuard};
use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::sleep;
use whatsapp_rust::wacore::download::MediaType;
use whatsapp_rust::wacore::upload::EncryptedMediaInfo;
use whatsapp_rust::{Client, async_trait};

/// Uploads at once.
const AT_ONCE: usize = 3;
/// Pieces read and written at a time.
const PIECE: usize = 64 * 1024;
/// As in `sending.rs`.
const LONGEST: Duration = Duration::from_secs(15 * 60);
const AFTER_WRITES: Duration = Duration::from_millis(50);
/// How long a quit waits for the uploads to stop; they stop within a buffer.
const STOPPING: Duration = Duration::from_secs(5);

/// The account's folder for encrypted files on their way.
pub(crate) const FOLDER: &str = "outgoing";

/// Where the server keeps an uploaded file.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Done {
    pub(crate) url: String,
    pub(crate) direct_path: String,
    pub(crate) key_at_s: i64,
}

/// Who uploads. The tests have their own.
#[async_trait]
pub(crate) trait Uploader: Send + Sync + 'static {
    /// Uploads the encrypted file `file`, `enc_len` bytes, made with `info`. A stop of `control`
    /// ends it within a buffer.
    async fn upload(&self, file: PathBuf, enc_len: u64, info: EncryptedMediaInfo, media_type: MediaType, control: Arc<UploadControl>) -> Result<Done, Failure>;
}

#[async_trait]
impl Uploader for std::sync::Weak<Client> {
    async fn upload(&self, file: PathBuf, enc_len: u64, info: EncryptedMediaInfo, media_type: MediaType, control: Arc<UploadControl>) -> Result<Done, Failure> {
        let Some(client) = self.upgrade() else { return Err(Failure::Shutdown) };
        // Large files wait for one of the old core's places; waiting isn't a stall.
        let _place = if enc_len > crate::LARGE_UPLOAD_BYTES {
            match control::watch(&control, crate::LARGE_UPLOAD_GATE.acquire(), false).await {
                Ended::Done(Ok(place)) => Some(place),
                Ended::Done(Err(_)) => return Err(Failure::Shutdown),
                Ended::Stopped(stop) => return Err(Failure::from_stop(stop)),
            }
        } else {
            None
        };
        let source = Arc::new(crate::StagedUploadSource::new(file, enc_len, Arc::clone(&control)));
        let started = std::time::Instant::now();
        let upload = client.upload_stream(crate::SharedUploadSource(Arc::clone(&source)), info, media_type);
        match control::watch(&control, upload, true).await {
            Ended::Done(Ok(up)) if control.mark_uploaded() => Ok(Done { url: up.url, direct_path: up.direct_path, key_at_s: up.media_key_timestamp }),
            // Stopped just as the server took the file: the message isn't written.
            Ended::Done(Ok(_)) => Err(Failure::from_stop(control.stopped().unwrap_or(Stop::Cancelled))),
            Ended::Done(Err(error)) => {
                let attempts = source.attempts.load(std::sync::atomic::Ordering::Relaxed);
                crate::log_upload_failure(error.as_ref(), attempts.min(crate::MAX_UPLOAD_ATTEMPTS), started.elapsed());
                Err(control::classify(error.as_ref(), source.cap_hit_after_whole_body()))
            }
            Ended::Stopped(stop) => Err(Failure::from_stop(stop)),
        }
    }
}

/// The library's kind of file, from `upload.media_type`.
pub(crate) fn media_type(kind: i64) -> MediaType {
    match kind {
        0 => MediaType::Image,
        1 => MediaType::Video,
        2 => MediaType::Audio,
        _ => MediaType::Document,
    }
}

/// What `prepare` made.
pub(crate) struct Prepared {
    pub(crate) info: EncryptedMediaInfo,
    pub(crate) enc_len: u64,
}

/// Reads `from` and writes what it read to `copy` too.
struct Tee<R, W> {
    from: R,
    copy: W,
}

impl<R: Read, W: Write> Read for Tee<R, W> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.from.read(buf)?;
        self.copy.write_all(&buf[..n])?;
        Ok(n)
    }
}

/// Copies `source` to `copy` and encrypts it to `encrypted` in one pass, in pieces, with `key` (a new
/// one when `None`). Both are written under a ".part" name: the encrypted file gets its own when
/// whole, the copy keeps it, and the store gives it its name with its message. Blocking: run it off
/// the async workers. Nothing is left behind when it fails. `clean` says whether where a photo or video
/// was taken comes out of the copy (`location`, `Clean`).
pub(crate) fn prepare(source: &Path, copy: Option<&Path>, encrypted: &Path, media_type: MediaType, key: Option<&[u8; 32]>, clean: Clean) -> std::io::Result<Prepared> {
    let enc_part = part_of(encrypted);
    let copy_part = copy.map(part_of);
    let made = (|| {
        if let Some(parent) = encrypted.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let patches = if clean == Clean::No {
            Vec::new()
        } else {
            let started = std::time::Instant::now();
            let mut probe = std::fs::File::open(source)?;
            let len = probe.metadata()?.len();
            let patches = match (super::location::patches(&mut probe, len), clean) {
                (Ok(patches), _) => patches,
                (Err(super::location::Unreadable), Clean::IfReadable) => Vec::new(),
                (Err(super::location::Unreadable), _) => {
                    return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "its structure can't be read"));
                }
            };
            upload_log(&format!("a file was read for where it was taken in {} us: {} places written over", started.elapsed().as_micros(), patches.len()));
            patches
        };
        let from = super::location::Patched { inner: std::io::BufReader::with_capacity(PIECE, std::fs::File::open(source)?), at: 0, patches };
        let mut to = std::io::BufWriter::with_capacity(PIECE, std::fs::File::create(&enc_part)?);
        let info = match &copy_part {
            Some(copy_part) => {
                if let Some(parent) = copy_part.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                let copy = std::io::BufWriter::with_capacity(PIECE, std::fs::File::create(copy_part)?);
                let mut tee = Tee { from, copy };
                let info = whatsapp_rust::wacore::upload::encrypt_media_streaming_with_key(&mut tee, &mut to, media_type, key, None)
                    .map_err(std::io::Error::other)?;
                tee.copy.into_inner().map_err(|error| error.into_error())?.sync_all()?;
                info
            }
            None => whatsapp_rust::wacore::upload::encrypt_media_streaming_with_key(from, &mut to, media_type, key, None)
                .map_err(std::io::Error::other)?,
        };
        let file = to.into_inner().map_err(|error| error.into_error())?;
        file.sync_all()?;
        let enc_len = file.metadata()?.len();
        drop(file);
        std::fs::rename(&enc_part, encrypted)?;
        Ok(Prepared { info, enc_len })
    })();
    if made.is_err() {
        let _ = std::fs::remove_file(&enc_part);
        let _ = std::fs::remove_file(encrypted);
        if let Some(copy_part) = &copy_part {
            let _ = std::fs::remove_file(copy_part);
        }
    }
    made
}

/// Whether `prepare` takes where a photo or video was taken out of the copy (31 Dec: privacy at
/// a small cost).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Clean {
    /// As it is: a document the user chose to send as one, a sound, or a copy encrypted again (it was
    /// cleaned when it was made).
    No,
    /// A photo or video: one whose structure can't be read isn't sent (`NotStored::Unclean`).
    Must,
    /// A photo or video People itself sends as a document (over the video limit, or one Windows can't
    /// read): cleaned when its structure can be read, else it goes as it is.
    IfReadable,
}

/// A file the user sends, as the app asked (`pe_send_media`), checked.
#[derive(Clone, Debug, Default)]
pub(crate) struct Request {
    /// The user's file, only read (SEC-IPC-08).
    pub(crate) source: PathBuf,
    /// People's media folder, where its copy goes.
    pub(crate) folder: PathBuf,
    /// `outgoing::kind_of`.
    pub(crate) kind: i64,
    pub(crate) media_type: i64,
    pub(crate) caption: Option<String>,
    pub(crate) quoted: Option<i64>,
    /// A document's name as the user sees it.
    pub(crate) file_name: Option<String>,
    pub(crate) width: Option<i64>,
    pub(crate) height: Option<i64>,
    pub(crate) duration_ms: Option<i64>,
    pub(crate) waveform: Option<Vec<u8>>,
    pub(crate) thumbnail: Option<Vec<u8>>,
    /// The album's header (`Session::new_album`).
    pub(crate) album: Option<String>,
    /// A photo or video People itself sends as a document (`"clean"`): `Clean::IfReadable`.
    pub(crate) clean: bool,
    /// A photo's or video's HD copy (UX-CHAT-35): the one the app made of a photo, a video's original. Only read.
    pub(crate) hd: Option<HdRequest>,
}

/// A photo's or video's HD copy as the app gave it.
#[derive(Clone, Debug, Default)]
pub(crate) struct HdRequest {
    pub(crate) source: PathBuf,
    pub(crate) width: i64,
    pub(crate) height: i64,
}

/// Why a file wasn't stored.
#[derive(Debug)]
pub(crate) enum NotStored {
    Refused(crate::engine::sends::Refused),
    /// Over WhatsApp's limit for its kind (UX-CHAT-33).
    TooLarge,
    /// There is no such file, or it can't be read.
    NoFile,
    /// The copy or the encrypted file couldn't be written.
    Io,
    /// A photo or video that goes as it is whose structure can't be read safely, so where it was taken
    /// can't be taken out (`location`): the app sends a copy of it instead. The message stays.
    Unclean,
    Store(crate::engine::store::StoreError),
}

/// The file's type, from its name (the old core's rules: a phone names a received document by it).
pub(crate) fn mime_of(kind: i64, source: &Path, file_name: Option<&str>) -> String {
    let path = source.to_string_lossy();
    let named = file_name.unwrap_or(&path).to_ascii_lowercase();
    match kind {
        outgoing::IMAGE if named.ends_with(".png") => "image/png",
        outgoing::IMAGE if named.ends_with(".webp") => "image/webp",
        outgoing::IMAGE => "image/jpeg",
        outgoing::VIDEO | outgoing::GIF => crate::video_mimetype(&named),
        outgoing::VOICE => "audio/ogg; codecs=opus",
        outgoing::AUDIO => crate::audio_mimetype(&named),
        _ => crate::document_mimetype(&named),
    }
    .to_owned()
}

/// A file copied and encrypted for its message, with the names it was written under.
struct Made {
    file: outgoing::Prepared,
    /// The copy's ".part" name in the media folder; the store gives it its own.
    part: PathBuf,
    encrypted: PathBuf,
    /// The HD copy's, as `part` and `encrypted`.
    hd: Option<(PathBuf, PathBuf)>,
}

impl Made {
    /// The store didn't take it: nothing of it stays.
    async fn remove(&self) {
        let _ = tokio::fs::remove_file(&self.part).await;
        let _ = tokio::fs::remove_file(&self.encrypted).await;
        if let Some((part, encrypted)) = &self.hd {
            let _ = tokio::fs::remove_file(part).await;
            let _ = tokio::fs::remove_file(encrypted).await;
        }
    }

    /// Gives the copies in `folder` the names the store gave them (`outgoing::send_media`); an HD copy
    /// the store didn't keep is deleted.
    fn namer(&self, folder: PathBuf) -> impl FnOnce(&str, Option<&str>) -> std::io::Result<()> + Send + 'static {
        let (part, hd_part) = (self.part.clone(), self.hd.as_ref().map(|(part, _)| part.clone()));
        move |name, hd_name| {
            std::fs::rename(&part, folder.join(name))?;
            match (hd_part, hd_name) {
                (Some(hd_part), Some(hd_name)) => std::fs::rename(&hd_part, folder.join(hd_name)),
                (Some(hd_part), None) => {
                    let _ = std::fs::remove_file(hd_part);
                    Ok(())
                }
                (None, _) => Ok(()),
            }
        }
    }
}

/// Checks, copies and encrypts the user's file for the message `wa_id`, and its HD copy for `hd_wa_id`.
/// `limits`: WhatsApp's, as the old core knows them; a file over a fallback limit (WhatsApp hasn't sent
/// its own yet) goes, and the server has the last word.
async fn make(request: Request, (wa_id, hd_wa_id): (&str, String), outgoing_folder: &Path, limits: crate::MediaLimits) -> Result<Made, NotStored> {
    let len = match tokio::fs::metadata(&request.source).await {
        Ok(meta) if meta.is_file() => meta.len(),
        _ => return Err(NotStored::NoFile),
    };
    let library = media_type(request.media_type);
    if len == 0 || limits.refuses(library, len) {
        upload_log(&format!("a file of {len} bytes is over WhatsApp's limit for its kind"));
        return Err(if len == 0 { NotStored::NoFile } else { NotStored::TooLarge });
    }
    let mime = mime_of(request.kind, &request.source, request.file_name.as_deref());
    let file_name = request.file_name.clone().filter(|_| request.kind == outgoing::DOCUMENT);
    let extension = crate::engine::media::files::extension(request.kind, Some(&mime), file_name.as_deref());
    let copy = request.folder.join(wa_id);
    let enc_name = format!("{wa_id}.enc");
    let encrypted = outgoing_folder.join(&enc_name);
    let (source, copy_at, encrypted_at) = (request.source.clone(), copy.clone(), encrypted.clone());
    let clean = match request.kind {
        outgoing::IMAGE | outgoing::VIDEO => Clean::Must,
        outgoing::DOCUMENT if request.clean => Clean::IfReadable,
        _ => Clean::No,
    };
    let started = std::time::Instant::now();
    let made = match tokio::task::spawn_blocking(move || prepare(&source, Some(&copy_at), &encrypted_at, library, None, clean)).await {
        Ok(Ok(made)) => made,
        Ok(Err(error)) if error.kind() == std::io::ErrorKind::InvalidData => return Err(NotStored::Unclean),
        _ => {
            upload_log("a file couldn't be copied or encrypted");
            return Err(NotStored::Io);
        }
    };
    upload_log(&format!("a file of {len} bytes was copied and encrypted in {} ms", started.elapsed().as_millis()));
    let hd = match request.hd.filter(|_| [outgoing::IMAGE, outgoing::VIDEO].contains(&request.kind)) {
        Some(hd) => match hd_copy(hd, hd_wa_id, (&request.folder, outgoing_folder), library, limits).await {
            Ok(made) => made,
            Err(why) => {
                let _ = tokio::fs::remove_file(part_of(&copy)).await;
                let _ = tokio::fs::remove_file(&encrypted).await;
                return Err(why);
            }
        },
        None => None,
    };
    let hd_files = hd.as_ref().map(|hd| (part_of(&request.folder.join(&hd.wa_id)), outgoing_folder.join(&hd.enc_name)));
    let file = outgoing::Prepared {
        kind: request.kind,
        media_type: request.media_type,
        mime,
        file_name,
        caption: request.caption,
        width: request.width,
        height: request.height,
        duration_ms: request.duration_ms,
        waveform: request.waveform,
        thumbnail: request.thumbnail,
        file_len: i64::try_from(made.info.file_length).unwrap_or(i64::MAX),
        enc_len: i64::try_from(made.enc_len).unwrap_or(i64::MAX),
        media_key: made.info.media_key.to_vec(),
        file_sha256: made.info.file_sha256.to_vec(),
        file_enc_sha256: made.info.file_enc_sha256.to_vec(),
        sidecar: made.info.streaming_sidecar,
        extension,
        enc_name,
        hd,
    };
    Ok(Made { file, part: part_of(&copy), encrypted, hd: hd_files })
}

/// Checks, copies and encrypts the user's file, then stores its message under `wa_id` (`outgoing::
/// send_media`). Returns the message's ID.
pub(crate) async fn store_file(
    ingest: &Ingest,
    chat: i64,
    (wa_id, hd_wa_id): (String, String),
    request: Request,
    outgoing_folder: &Path,
    limits: crate::MediaLimits,
) -> Result<i64, NotStored> {
    let (folder, quoted, album) = (request.folder.clone(), request.quoted, request.album.clone());
    let made = make(request, (&wa_id, hd_wa_id), outgoing_folder, limits).await?;
    let (file, name_file) = (made.file.clone(), made.namer(folder));
    let stored = ingest.write(move |b| outgoing::send_media(b, chat, &wa_id, &file, quoted, album.as_deref(), name_file)).await;
    let answer = match stored {
        Ok(Ok(id)) => return Ok(id),
        Ok(Err(refused)) => NotStored::Refused(refused),
        Err(error) => NotStored::Store(error),
    };
    made.remove().await;
    Err(answer)
}

/// The photo or video the user sent, stored before the app made its copies (`outgoing::PREPARING`;
/// d9 test: its bubble took about 3 s): its message, with what the app knows already, under `wa_id`.
/// `request.source` is the user's own file, only named for its type. Its file comes with `fill`.
pub(crate) async fn reserve(ingest: &Ingest, chat: i64, wa_id: String, request: Request) -> Result<i64, NotStored> {
    let mime = mime_of(request.kind, &request.source, None);
    let extension = crate::engine::media::files::extension(request.kind, Some(&mime), None);
    let file = outgoing::Prepared {
        kind: request.kind,
        media_type: request.media_type,
        mime,
        caption: request.caption,
        width: request.width,
        height: request.height,
        duration_ms: request.duration_ms,
        thumbnail: request.thumbnail,
        enc_len: outgoing::PREPARING,
        enc_name: format!("{wa_id}.enc"),
        extension,
        ..outgoing::Prepared::default()
    };
    let (quoted, album) = (request.quoted, request.album);
    match ingest.write(move |b| outgoing::send_media(b, chat, &wa_id, &file, quoted, album.as_deref(), |_, _| Ok(()))).await {
        Ok(Ok(id)) => Ok(id),
        Ok(Err(refused)) => Err(NotStored::Refused(refused)),
        Err(error) => Err(NotStored::Store(error)),
    }
}

/// The file of message `id`, stored by `reserve`: copied, encrypted and stored with it, then uploaded.
/// `Ok(false)`: the message went meanwhile (the user deleted it); nothing of the file stays. A file that
/// can't be stored takes its message away, as one that was never stored: the line under the box says
/// it wasn't sent (UX-CTRL-08).
pub(crate) async fn fill(
    ingest: &Ingest,
    id: i64,
    hd_wa_id: String,
    request: Request,
    outgoing_folder: &Path,
    limits: crate::MediaLimits,
) -> Result<bool, NotStored> {
    let Some(wa_id) = ingest.store().read(move |c| outgoing::wa_id_of(c, id)).await.map_err(NotStored::Store)? else { return Ok(false) };
    let folder = request.folder.clone();
    let made = match make(request, (&wa_id, hd_wa_id), outgoing_folder, limits).await {
        Ok(made) => made,
        // The app makes a copy and asks again; the bubble waits as it is.
        Err(NotStored::Unclean) => return Err(NotStored::Unclean),
        Err(why) => {
            let dropped = ingest.write(move |b| {
                outgoing::stopped(b, id, 0, REFUSED)?;
                crate::engine::sends::delete_unsent(b, id)
            });
            if dropped.await.is_err() {
                upload_log("a file that couldn't be stored stays with its message");
            }
            return Err(why);
        }
    };
    let (file, name_file) = (made.file.clone(), made.namer(folder));
    match ingest.write(move |b| outgoing::ready_media(b, id, &file, name_file)).await {
        Ok(true) => Ok(true),
        Ok(false) => {
            made.remove().await;
            Ok(false)
        }
        Err(error) => {
            made.remove().await;
            Err(NotStored::Store(error))
        }
    }
}
/// The HD copy of message `id`, made after its message went on its way (31 Dec: a video's message
/// waited for both copies): copied and encrypted as one made with the message, then kept for its own
/// upload (`outgoing::ready_hd`). `Ok(false)`: the message can't take it any more (deleted, cancelled,
/// or over WhatsApp's limit); nothing of it stays. The message itself is never touched: it went.
pub(crate) async fn fill_hd(
    ingest: &Ingest,
    id: i64,
    hd_wa_id: String,
    hd: HdRequest,
    media_folder: &Path,
    outgoing_folder: &Path,
    limits: crate::MediaLimits,
) -> Result<bool, NotStored> {
    let Some((_, kind, _)) = ingest.store().read(move |c| outgoing::wants_hd(c, id)).await.map_err(NotStored::Store)? else { return Ok(false) };
    let library = media_type(if kind == outgoing::IMAGE { 0 } else { 1 });
    let (part, encrypted) = (part_of(&media_folder.join(&hd_wa_id)), outgoing_folder.join(format!("{hd_wa_id}.enc")));
    let made = match hd_copy(hd, hd_wa_id, (media_folder, outgoing_folder), library, limits).await {
        Ok(Some(made)) => made,
        Ok(None) => return Ok(false),
        Err(why) => {
            let _ = tokio::fs::remove_file(&part).await;
            let _ = tokio::fs::remove_file(&encrypted).await;
            return Err(why);
        }
    };
    let (from, folder) = (part.clone(), media_folder.to_path_buf());
    let name_file = move |name: &str| std::fs::rename(&from, folder.join(name));
    let kept = ingest.write(move |b| outgoing::ready_hd(b, id, &made, name_file)).await;
    if !matches!(kept, Ok(true)) {
        let _ = tokio::fs::remove_file(&part).await;
        let _ = tokio::fs::remove_file(&encrypted).await;
    }
    kept.map_err(NotStored::Store)
}

/// Copies a photo's or video's HD copy into the media folder (as "<its WhatsApp ID>.part"; the store
/// names it) and encrypts it into the outgoing folder, as the file itself. One over WhatsApp's limit
/// for its kind goes without its HD copy; one that can't be read stops the send, as the file itself
/// would.
async fn hd_copy(
    hd: HdRequest,
    wa_id: String,
    (media_folder, outgoing_folder): (&Path, &Path),
    library: MediaType,
    limits: crate::MediaLimits,
) -> Result<Option<outgoing::HdCopy>, NotStored> {
    let len = match tokio::fs::metadata(&hd.source).await {
        Ok(meta) if meta.is_file() && meta.len() > 0 => meta.len(),
        _ => return Err(NotStored::NoFile),
    };
    if limits.refuses(library, len) {
        upload_log(&format!("an HD copy of {len} bytes is over WhatsApp's limit; the file goes without it"));
        return Ok(None);
    }
    let enc_name = format!("{wa_id}.enc");
    let (source, copy, encrypted) = (hd.source.clone(), media_folder.join(&wa_id), outgoing_folder.join(&enc_name));
    let made = match tokio::task::spawn_blocking(move || prepare(&source, Some(&copy), &encrypted, library, None, Clean::Must)).await {
        Ok(Ok(made)) => made,
        Ok(Err(error)) if error.kind() == std::io::ErrorKind::InvalidData => return Err(NotStored::Unclean),
        _ => {
            upload_log("an HD copy couldn't be copied or encrypted");
            return Err(NotStored::Io);
        }
    };
    Ok(Some(outgoing::HdCopy {
        wa_id,
        enc_name,
        file_len: i64::try_from(made.info.file_length).unwrap_or(i64::MAX),
        enc_len: i64::try_from(made.enc_len).unwrap_or(i64::MAX),
        media_key: made.info.media_key.to_vec(),
        file_sha256: made.info.file_sha256.to_vec(),
        file_enc_sha256: made.info.file_enc_sha256.to_vec(),
        sidecar: made.info.streaming_sidecar,
        width: hd.width,
        height: hd.height,
    }))
}

/// The name a file has while it is written.
pub(crate) fn part_of(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".part");
    PathBuf::from(name)
}

/// The ID an upload runs under, which Cancel names: the message's, and ".hd" for its HD copy. Its
/// progress goes out as the message's (`Shown`).
fn progress_id(msg_id: i64, copy: i64) -> String {
    if copy == 0 { msg_id.to_string() } else { format!("{msg_id}.hd") }
}

fn connected(status: &watch::Receiver<Status>) -> bool {
    status.borrow().phase == Phase::Connected
}

/// How one upload ended, with its registration, which lives until the store has the answer.
struct Finished {
    msg_id: i64,
    copy: i64,
    file_len: i64,
    enc_len: i64,
    outcome: Result<Done, Failure>,
    _guard: Option<UploadGuard>,
}

/// One message's copies on their way, as its bubble counts them: one total for them all, so that an
/// HD copy never starts the count again (d13 retest: an HD photo showed "98 kB of 172 kB", its
/// standard copy alone, while 1.3 MB went). Encrypted bytes, as the uploads count them.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Shown {
    pub(super) total: u64,
    /// Of the copies already on the server.
    uploaded: u64,
    /// What each running copy sent so far.
    running: HashMap<i64, u64>,
    /// Copies not on the server yet.
    left: i64,
}

/// The messages whose copies go now. Small: a few at a time (`AT_ONCE`).
static SHOWN: LazyLock<Mutex<HashMap<i64, Shown>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

impl Shown {
    pub(super) fn new(together: Together) -> Self {
        let bytes = |n: i64| u64::try_from(n).unwrap_or(0);
        Self { total: bytes(together.len), uploaded: bytes(together.uploaded_len), running: HashMap::new(), left: together.left }
    }

    /// A running copy's step and bytes, as the message's: a copy that begins after another sent
    /// bytes goes on from them.
    pub(super) fn sent(&mut self, copy: i64, step: Step, done: u64) -> (Step, u64) {
        self.running.insert(copy, if step == Step::Preparing { 0 } else { done });
        let sum = self.sum();
        (if step == Step::Preparing && sum > 0 { Step::Uploading } else { step }, sum)
    }

    /// A copy is on the server (`uploaded`) or stops for good. True when it was the message's last.
    pub(super) fn ended(&mut self, copy: i64, enc_len: u64, uploaded: bool) -> bool {
        self.running.remove(&copy);
        self.left -= 1;
        if uploaded {
            self.uploaded += enc_len;
        } else {
            self.total = self.total.saturating_sub(enc_len);
        }
        self.left <= 0
    }

    pub(super) fn sum(&self) -> u64 {
        (self.uploaded + self.running.values().sum::<u64>()).min(self.total)
    }
}

fn shown_lock() -> std::sync::MutexGuard<'static, HashMap<i64, Shown>> {
    SHOWN.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Tells the app how far message `msg_id`'s copies got, as one; no lock is held while it does.
fn show(msg_id: i64, (step, done, total): (Step, u64, u64)) {
    let [done, total] = [done, total].map(|n| i64::try_from(n).unwrap_or(i64::MAX));
    crate::events::push_upload_progress(&msg_id.to_string(), step.as_str(), done, total);
}

/// A copy's progress, from its upload (`control::begin_reporting`).
fn sent(msg_id: i64, copy: i64, together: Together, step: Step, done: u64) {
    let told = {
        let mut shown = shown_lock();
        let one = shown.entry(msg_id).or_insert_with(|| Shown::new(together));
        let (step, done) = one.sent(copy, step, done);
        (step, done, one.total)
    };
    show(msg_id, told);
}

/// A copy's upload ended (`Some(true)` on the server, `Some(false)` stopped for good, `None` to go
/// again, from 0): what the bubble shows then.
fn copy_ended(msg_id: i64, copy: i64, enc_len: i64, outcome: Option<bool>) {
    let told = {
        let mut shown = shown_lock();
        let Some(one) = shown.get_mut(&msg_id) else { return };
        let told = match outcome {
            // The message's own copy can't go: nothing of it goes.
            Some(false) if copy == 0 => (Step::Stopped, 0, one.total),
            Some(uploaded) if one.ended(copy, u64::try_from(enc_len).unwrap_or(0), uploaded) => (Step::Uploaded, one.total, one.total),
            Some(_) => (Step::Uploading, one.sum(), one.total),
            None => {
                one.running.remove(&copy);
                (if copy == 0 { Step::Stopped } else { Step::Uploading }, one.sum(), one.total)
            }
        };
        if matches!(told.0, Step::Uploaded) || (outcome == Some(false) && copy == 0) {
            shown.remove(&msg_id);
        }
        told
    };
    show(msg_id, told);
}

/// Runs until `stop`. `outgoing` is the account's folder for encrypted files; `media` knows the media
/// folder, where a file's copy is, once the app has named it.
pub(crate) async fn keep_uploading(
    ingest: Arc<Ingest>,
    uploader: Arc<dyn Uploader>,
    mut status: watch::Receiver<Status>,
    stop: watch::Receiver<bool>,
    outgoing: PathBuf,
    media: Arc<Downloads>,
) {
    let mut committed = ingest.committed();
    clean_folder(&ingest, &outgoing).await;
    let mut running: JoinSet<Finished> = JoinSet::new();
    let mut busy: HashSet<(i64, i64)> = HashSet::new();
    loop {
        if running.is_empty() {
            tokio::select! {
                up = status.wait_for(|status| status.phase == Phase::Connected) => {
                    if up.is_err() {
                        return;
                    }
                }
                () = stopped(stop.clone()) => return,
            }
        }
        committed.borrow_and_update();
        finish(&ingest, &outgoing, &media).await;
        let now = now_ms();
        if connected(&status) && busy.len() < AT_ONCE {
            let waiting = ingest.store().read(move |c| outgoing::waiting(c, now)).await.unwrap_or_default();
            let room = AT_ONCE - busy.len();
            let new: Vec<_> = waiting.into_iter().filter(|file| !busy.contains(&(file.msg_id, file.copy))).take(room).collect();
            for file in new {
                busy.insert((file.msg_id, file.copy));
                let (uploader, outgoing, folder) = (uploader.clone(), outgoing.clone(), media.known_folder());
                running.spawn(async move { upload_one(&*uploader, file, &outgoing, folder).await });
            }
        }
        let next = ingest.store().read(move |c| outgoing::next_waiting(c, now)).await.ok().flatten();
        let wait = next.map_or(LONGEST, |at| Duration::from_millis(u64::try_from(at - now_ms()).unwrap_or(0)).min(LONGEST));
        tokio::select! {
            Some(ended) = running.join_next(), if !running.is_empty() => {
                if let Ok(ended) = ended {
                    busy.remove(&(ended.msg_id, ended.copy));
                    note(&ingest, &status, ended).await;
                } else {
                    // A task that panicked: its registration went with it, and its file waits for
                    // the next look.
                    busy.retain(|(msg_id, copy)| control::is_running(&progress_id(*msg_id, *copy)));
                }
            }
            changed = committed.changed() => {
                if changed.is_err() {
                    return;
                }
                sleep(AFTER_WRITES).await;
            }
            () = sleep(wait), if next.is_some() => {}
            () = stopped(stop.clone()) => {
                // The uploads stop within a buffer; the files stay for the next start.
                control::stop_running(busy.iter().map(|(msg_id, copy)| progress_id(*msg_id, *copy)));
                let _ = tokio::time::timeout(STOPPING, async { while running.join_next().await.is_some() {} }).await;
                shown_lock().clear();
                return;
            }
        }
    }
}

/// One upload of one file.
async fn upload_one(uploader: &dyn Uploader, file: Waiting, outgoing: &Path, folder: Option<PathBuf>) -> Finished {
    let (msg_id, copy, file_len, enc_len, together) = (file.msg_id, file.copy, file.file_len, file.enc_len, file.together);
    let ended = |outcome, guard| Finished { msg_id, copy, file_len, enc_len, outcome, _guard: guard };
    let id = progress_id(msg_id, copy);
    let reporter: control::Reporter = Box::new(move |step, done| sent(msg_id, copy, together, step, done));
    // Running already (a look just after a panic): this one does nothing, and writes nothing.
    let Some(guard) = control::begin_reporting(&id, Some(reporter)) else { return ended(Err(Failure::Shutdown), None) };
    let watched = Arc::clone(guard.control());
    let total = u64::try_from(file_len).unwrap_or(0);
    watched.report(control::Phase::Preparing, 0, total, true);
    let encrypted = outgoing.join(&file.enc_name);
    let whole = std::fs::metadata(&encrypted).is_ok_and(|meta| i64::try_from(meta.len()).ok() == Some(file.enc_len));
    if !whole {
        match remake(&file, &encrypted, folder.as_deref(), &watched).await {
            Ok(()) => upload_log(&format!("an encrypted file that was gone was made again ({} bytes)", file.enc_len)),
            Err(failure) => return ended(Err(failure), Some(guard)),
        }
    }
    let (Ok(media_key), Ok(file_sha256), Ok(file_enc_sha256)) =
        (<[u8; 32]>::try_from(&file.media_key[..]), <[u8; 32]>::try_from(&file.file_sha256[..]), <[u8; 32]>::try_from(&file.file_enc_sha256[..]))
    else {
        return ended(Err(Failure::Refused), Some(guard));
    };
    let info = EncryptedMediaInfo { media_key, file_sha256, file_enc_sha256, file_length: total, streaming_sidecar: file.sidecar.clone() };
    let enc_len = u64::try_from(file.enc_len).unwrap_or(0);
    let outcome = uploader.upload(encrypted, enc_len, info, media_type(file.media_type), Arc::clone(&watched)).await;
    ended(outcome, Some(guard))
}

/// Makes the encrypted file again from the copy in the media folder, with the stored key. The same
/// key gives the same bytes; a copy that changed or is gone can't go: "Not sent".
async fn remake(file: &Waiting, encrypted: &Path, folder: Option<&Path>, watched: &Arc<UploadControl>) -> Result<(), Failure> {
    let Some(source) = folder.map(|folder| folder.join(&file.local_name)) else {
        // The app hasn't named the media folder yet in this run: it does with its first file.
        return Err(Failure::Network);
    };
    let Ok(key) = <[u8; 32]>::try_from(&file.media_key[..]) else { return Err(Failure::Refused) };
    let (encrypted, media) = (encrypted.to_owned(), media_type(file.media_type));
    let making = tokio::task::spawn_blocking(move || prepare(&source, None, &encrypted, media, Some(&key), Clean::No));
    match control::watch(watched, making, false).await {
        Ended::Done(Ok(Ok(made))) if made.info.file_enc_sha256[..] == file.file_enc_sha256[..] => Ok(()),
        Ended::Done(Ok(Ok(_))) => {
            upload_log("the file in the media folder changed since it was sent; it can't go");
            Err(Failure::Refused)
        }
        Ended::Done(_) => {
            upload_log("the file in the media folder is gone; it can't go");
            Err(Failure::Refused)
        }
        Ended::Stopped(stop) => Err(Failure::from_stop(stop)),
    }
}

/// Writes down how an upload ended and tells the app.
async fn note(ingest: &Ingest, status: &watch::Receiver<Status>, ended: Finished) {
    let (msg_id, copy) = (ended.msg_id, ended.copy);
    let size = ended.file_len;
    let up = connected(status);
    match &ended.outcome {
        Ok(_) => copy_ended(msg_id, copy, ended.enc_len, Some(true)),
        Err(Failure::Refused | Failure::Cancelled) => copy_ended(msg_id, copy, ended.enc_len, Some(false)),
        Err(Failure::Network | Failure::Stalled) => copy_ended(msg_id, copy, ended.enc_len, None),
        Err(Failure::Shutdown) => {}
    }
    let written = match ended.outcome {
        Ok(done) => {
            upload_log(&format!("a file of {size} bytes is on the media server"));
            ingest.write(move |b| outgoing::uploaded(b, msg_id, copy, &done.url, &done.direct_path, done.key_at_s)).await
        }
        Err(failure) => {
            upload_log(&format!("an upload of {size} bytes ended: {}", failure.describe()));
            match failure {
                Failure::Network | Failure::Stalled => ingest.write(move |b| outgoing::upload_failed(b, msg_id, copy, up)).await,
                Failure::Refused => ingest.write(move |b| outgoing::stopped(b, msg_id, copy, REFUSED)).await,
                Failure::Cancelled => ingest.write(move |b| outgoing::stopped(b, msg_id, copy, CANCELLED)).await,
                Failure::Shutdown => Ok(()),
            }
        }
    };
    if written.is_err() {
        upload_log("an upload's end couldn't be stored; it is tried again");
    }
}

/// Deletes the encrypted files whose work is over, and in the media folder the copies they leave
/// (`outgoing::forget`, a standard copy its HD copy replaced). Read first: a write is a revision,
/// which wakes the loops (REL-SEND-07).
async fn finish(ingest: &Ingest, outgoing: &Path, media: &Downloads) {
    let done = ingest.store().read(outgoing::finished).await.unwrap_or_default();
    if done.is_empty() {
        return;
    }
    // A forwarded file has no encrypted copy of its own (D5c): its name is empty.
    for (_, _, name) in done.iter().filter(|(_, _, name)| !name.is_empty()) {
        let _ = tokio::fs::remove_file(outgoing.join(name)).await;
    }
    let keys: Vec<(i64, i64)> = done.into_iter().map(|(msg_id, copy, _)| (msg_id, copy)).collect();
    if ingest.write(move |b| outgoing::forget(b, &keys)).await.is_ok() {
        media.remove_left().await;
    }
}

/// Once a run: deletes what the store doesn't name in the outgoing folder (a crash while a file was
/// prepared). The folder is the core's own; nothing else is in it.
async fn clean_folder(ingest: &Ingest, outgoing: &Path) {
    let Ok(kept) = ingest.store().read(outgoing::kept_names).await else { return };
    let kept: HashSet<String> = kept.into_iter().collect();
    let Ok(mut entries) = tokio::fs::read_dir(outgoing).await else { return };
    let mut removed = 0;
    while let Ok(Some(entry)) = entries.next_entry().await {
        let name = entry.file_name();
        if name.to_str().is_some_and(|name| kept.contains(name)) {
            continue;
        }
        if tokio::fs::remove_file(entry.path()).await.is_ok() {
            removed += 1;
        }
    }
    if removed > 0 {
        upload_log(&format!("{removed} files left by an earlier run were deleted"));
    }
}

fn upload_log(line: &str) {
    crate::bridge_log(crate::BRIDGE_LOG_INFO, &format!("uploading: {line}"));
}
