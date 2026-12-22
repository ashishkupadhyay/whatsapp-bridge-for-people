//! Fetching one received file, for both cores: the old core's `wa_download_media` and the new core's
//! `engine::media` (plan-09 stage C3a). The steps are plan-02 stage 2d's, moved here unchanged from
//! `lib.rs`; `downloads.rs` has the parts they use and the reasons for each rule.
//!
//! One download into the part file; if it fails for a reason other than a stop, the sender's phone is
//! asked to upload the file again, and the copy it sends is fetched and opened with the message's key.
//! Logs carry kinds and numbers only, never a URL, hash, key or path (SEC-LOG-01). `label` starts each
//! line: the export that asked.

use crate::downloads::{self, AttemptFailure, DownloadWatch, Reupload, ReuploadOrigin};
use crate::{BRIDGE_LOG_INFO, BRIDGE_LOG_WARNING, StoredDownloadParams, WA_ERR_CANCELLED, WA_ERR_IO, WA_ERR_NOT_FOUND, WA_ERR_TIMEOUT, bridge_log};
use std::ffi::c_int;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use whatsapp_rust::{Client, Jid};

/// Where one file goes and who may stop it.
pub(crate) struct Target<'a> {
    /// Gets the file once it checks out; the caller renames it into place.
    pub(crate) part_path: &'a str,
    /// The phone's new copy, fetched as it is before it is opened. Removed again.
    pub(crate) raw_path: &'a str,
    /// The ID the `downloadProgress` events carry.
    pub(crate) progress_id: &'a str,
    /// Set by the caller to stop this one download (the new core's cancel). The old core has none.
    pub(crate) cancel: Option<Arc<AtomicBool>>,
    pub(crate) label: &'a str,
}

/// Fetches `params` into `target.part_path`. `wa_id` is WhatsApp's ID of the message, which the
/// re-upload request names; `origin` says where the message is, given the account's own phone-number
/// ID. `Ok` has the new direct path when the phone uploaded the file again: keep it for the next time.
/// On an error the part file is gone.
pub(crate) async fn fetch(
    client: &Client,
    params: &StoredDownloadParams,
    wa_id: &str,
    target: &Target<'_>,
    origin: impl FnOnce(Option<&str>) -> ReuploadOrigin,
) -> Result<Option<String>, c_int> {
    let label = target.label;
    let outcome = match attempt(client, params, target, target.part_path).await {
        Ok(()) => Ok(None),
        // A sign-out, quit or cancel: no re-upload request.
        Err(AttemptFailure::Shutdown) => Err(WA_ERR_CANCELLED),
        Err(AttemptFailure::Io) => {
            bridge_log(BRIDGE_LOG_WARNING, &format!("{label}: could not create the target file"));
            Err(WA_ERR_IO)
        }
        Err(first) => {
            // The link may have expired: ask the sender's phone to upload it again.
            bridge_log(BRIDGE_LOG_WARNING, &format!("{label}: {}; asking the sender's phone to upload it again", first.describe()));
            // Back to an empty ring, which the app draws as indeterminate while the phone answers
            // (MessageContent.IsProgressIndeterminate), instead of the last attempt's percentage.
            crate::events::push_download_progress(target.progress_id, 0, params.file_length as i64);
            match asked_again(client, params, wa_id, origin, target).await {
                // Stopped while the phone was asked: a cancel, or the network went (C3a retest).
                None => Err(WA_ERR_CANCELLED),
                Some(Reupload::NewPath(direct_path)) => {
                    let fresh = StoredDownloadParams { direct_path, ..params.clone() };
                    match reuploaded_copy(client, &fresh, target).await {
                        // Kept only once it opened: a copy that can't be opened would cost a whole
                        // download before every later request (retest 4).
                        Ok(()) => Ok(Some(fresh.direct_path)),
                        Err(again) => {
                            bridge_log(BRIDGE_LOG_WARNING, &format!("{label}: the phone uploaded it again, but {}", again.describe()));
                            Err(again.status())
                        }
                    }
                }
                Some(Reupload::Gone) => {
                    bridge_log(BRIDGE_LOG_WARNING, &format!("{label}: the sender's phone no longer has the file"));
                    Err(WA_ERR_NOT_FOUND)
                }
                // The phone is off or offline: the app says so (UX-CHAT-34, retest 3).
                Some(Reupload::NoAnswer) => Err(WA_ERR_TIMEOUT),
                // request_reupload logged why.
                Some(Reupload::Failed) => Err(first.status()),
            }
        }
    };
    if outcome.is_err() {
        let _ = tokio::fs::remove_file(target.part_path).await;
    }
    outcome
}

/// One download into `out_path`, stopped when no byte has moved for 30 s (plan-02 2d).
async fn attempt(client: &Client, params: &StoredDownloadParams, target: &Target<'_>, out_path: &str) -> Result<(), AttemptFailure> {
    use whatsapp_rust::ErrorChainExt;
    let label = target.label;
    let file = create_std_file(out_path).await.map_err(|_| AttemptFailure::Io)?;
    let watch = DownloadWatch::with_cancel(target.cancel.clone());
    let writer = downloads::ProgressFile::new(file, target.progress_id, params.file_length, Arc::clone(&watch));
    match downloads::watch(&watch, client.download_to_writer(params, writer)).await? {
        Ok(mut written) => {
            use std::io::Write;
            let _ = written.flush();
            Ok(())
        }
        // The writer refuses bytes once the watch stopped it, so the download ends with an error.
        Err(_) if watch.is_cancelled() => Err(AttemptFailure::Shutdown),
        Err(_) if watch.is_stopped() => Err(AttemptFailure::Stalled),
        // A whole file that didn't check out: the writer refused to fetch it again from the other
        // hosts (retest 4). The library's own reason went with the first host when others came
        // after it.
        Err(e) if watch.whole_copy_refused() => {
            let detail = downloads::failure_detail(e.as_ref());
            let why = if detail == "a read or write failed" { "its MAC or a hash didn't match" } else { detail };
            bridge_log(BRIDGE_LOG_WARNING, &format!("{label}: the whole file arrived, but {why}"));
            Err(AttemptFailure::Refused)
        }
        Err(e) => {
            // The media server's HTTP status (404 or 410 = the link expired), or why the file was
            // refused and how much of it had arrived; never the URL.
            let answer = match e.http_status() {
                Some(status) => format!("the media server answered {status}"),
                None => {
                    let got = watch.most_written();
                    let share = if params.file_length > 0 { got.saturating_mul(100) / params.file_length } else { 0 };
                    format!("{} ({share}% of the file had arrived)", downloads::failure_detail(e.as_ref()))
                }
            };
            bridge_log(BRIDGE_LOG_WARNING, &format!("{label}: {answer}"));
            Err(AttemptFailure::Failed)
        }
    }
}

/// Fetches the copy the phone sent again (`params` holds its new path) once, as it is, into the raw
/// file, then opens it into the part file with the message's key (2d retest 4).
///
/// Since late September 2026 an Android phone encrypts this copy with a new key it never shares: it
/// arrives whole, the same size as the original, and fails its MAC under the message's key for every
/// media type. Other projects found no way to open it, and report that WhatsApp Web can't either
/// (whatsapp-rust #2133, wacli #462, zapo #286). That is `Unreadable`, which the app tells the user.
/// Fetched through `RawCiphertext`, which the library checks against the original's encrypted hash,
/// so a success there means the copy is the original byte for byte.
async fn reuploaded_copy(client: &Client, params: &StoredDownloadParams, target: &Target<'_>) -> Result<(), AttemptFailure> {
    use whatsapp_rust::ErrorChainExt;
    use whatsapp_rust::wacore::download::Downloadable;
    let (label, raw_path) = (target.label, target.raw_path);
    let Some(key) = params.media_key.clone() else { return Err(AttemptFailure::Failed) };
    let file = create_std_file(raw_path).await.map_err(|_| AttemptFailure::Io)?;
    let watch = DownloadWatch::with_cancel(target.cancel.clone());
    let writer = downloads::ProgressFile::new(file, target.progress_id, params.file_length, Arc::clone(&watch));
    let fetched = downloads::watch(&watch, client.download_to_writer(&downloads::RawCiphertext(params), writer)).await;
    let is_original = match fetched {
        Ok(Ok(writer)) => {
            drop(writer);
            true
        }
        // A whole copy whose bytes aren't the original's, kept by the writer for the check below.
        Ok(Err(_)) if watch.whole_copy_refused() && !watch.is_stopped() => false,
        Ok(Err(e)) => {
            let _ = tokio::fs::remove_file(raw_path).await;
            if watch.is_cancelled() {
                return Err(AttemptFailure::Shutdown);
            }
            if watch.is_stopped() {
                return Err(AttemptFailure::Stalled);
            }
            let answer = match e.http_status() {
                Some(status) => format!("the media server answered {status}"),
                None => downloads::failure_detail(e.as_ref()).to_string(),
            };
            bridge_log(BRIDGE_LOG_WARNING, &format!("{label}: the phone's new copy: {answer}"));
            return Err(AttemptFailure::Failed);
        }
        Err(stopped) => {
            let _ = tokio::fs::remove_file(raw_path).await;
            return Err(stopped);
        }
    };

    let kind = params.app_info();
    let plain = if is_original { params.file_sha256().map(<[u8]>::to_vec) } else { None };
    let (raw, out) = (std::path::PathBuf::from(raw_path), std::path::PathBuf::from(target.part_path));
    let opened = tokio::task::spawn_blocking(move || downloads::open_reuploaded_copy(&raw, &out, &key, kind, plain.as_deref())).await;
    let _ = tokio::fs::remove_file(raw_path).await;
    match opened {
        Ok(Ok(_)) => {
            if !is_original {
                bridge_log(
                    BRIDGE_LOG_INFO,
                    &format!("{label}: the phone's new copy differs from the original but opens with the message's key (accepted by its MAC)"),
                );
            }
            Ok(())
        }
        Ok(Err(downloads::CopyFailure::Unreadable(why))) => {
            bridge_log(
                BRIDGE_LOG_WARNING,
                &format!("{label}: the phone's new copy can't be opened with the message's key ({why}); the phone most likely encrypted it with a new key it didn't share"),
            );
            Err(AttemptFailure::Unreadable)
        }
        Ok(Err(downloads::CopyFailure::Io)) => Err(AttemptFailure::Io),
        Err(_) => Err(AttemptFailure::Failed),
    }
}

/// The phone's answer to the re-upload request, or `None` once the caller stopped the download: the
/// wait is up to 35 s, and a cancel or a lost network must not wait it out.
async fn asked_again(
    client: &Client,
    params: &StoredDownloadParams,
    wa_id: &str,
    origin: impl FnOnce(Option<&str>) -> ReuploadOrigin,
    target: &Target<'_>,
) -> Option<Reupload> {
    let asked = request_reupload(client, params, wa_id, origin, target.label);
    let Some(cancel) = target.cancel.as_deref() else { return Some(asked.await) };
    tokio::select! {
        answer = asked => Some(answer),
        () = stopped(cancel) => None,
    }
}

/// Ends once `cancel` is set.
pub(crate) async fn stopped(cancel: &AtomicBool) {
    while !cancel.load(std::sync::atomic::Ordering::SeqCst) {
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

/// Asks the sender's phone to upload the file again (plan-02 2d), naming the chat, sender and
/// from-me flag as WhatsApp knows them.
///
/// Built here from the library's parts instead of `client.media_reupload()`, which addresses the
/// request to this PC's own device (`to` = the account JID with this device's number). WhatsApp Web,
/// whatsmeow and the library's own history-sync request send it to the account (`to_non_ad`), and in
/// the 2d retest no request of ours was ever answered, not even with "not found" for a photo the
/// phone no longer has.
async fn request_reupload(
    client: &Client,
    params: &StoredDownloadParams,
    wa_id: &str,
    origin: impl FnOnce(Option<&str>) -> ReuploadOrigin,
    label: &str,
) -> Reupload {
    use whatsapp_rust::wacore::media_retry::{build_media_retry_receipt, encrypt_media_retry_receipt, parse_media_retry_notification};
    let Some(key) = params.media_key.as_deref() else { return Reupload::Failed };
    let Some(own) = client.pn().map(|j| j.to_non_ad()) else { return Reupload::Failed };
    let origin = origin(Some(&own.to_string()));
    let Ok(chat_jid) = origin.chat.parse::<Jid>() else {
        bridge_log(BRIDGE_LOG_WARNING, &format!("{label}: the chat ID isn't a JID; no re-upload request"));
        return Reupload::Failed;
    };
    let participant: Option<Jid> = origin.participant.as_deref().and_then(|p| p.parse::<Jid>().ok()).map(|j| j.to_non_ad());
    let Ok((ciphertext, iv)) = encrypt_media_retry_receipt(key, wa_id) else { return Reupload::Failed };

    // Registered before sending, so an early answer isn't missed.
    let waiter = client.wait_for_node(whatsapp_rust::NodeFilter::tag("notification").attr("type", "mediaretry").attr("id", wa_id));
    let receipt = build_media_retry_receipt(&own, wa_id, &chat_jid, origin.from_me, participant.as_ref(), &ciphertext, &iv);
    if client.send_node(receipt).await.is_err() {
        bridge_log(BRIDGE_LOG_WARNING, &format!("{label}: the re-upload request couldn't be sent"));
        return Reupload::Failed;
    }
    // Kinds only (SEC-LOG-01): whether it was a group and the user's own message.
    let kind = format!(
        "{}{}",
        if chat_jid.to_string().ends_with("@g.us") { "group" } else { "direct chat" },
        if origin.from_me { ", own message" } else { "" }
    );
    match tokio::time::timeout(downloads::REUPLOAD_TIMEOUT, waiter).await {
        Ok(Ok(node)) => match parse_media_retry_notification(&node.get(), key) {
            Ok(answer) => {
                bridge_log(BRIDGE_LOG_INFO, &format!("{label}: the phone answered the re-upload request ({kind}): {}", downloads::describe_reupload(&answer)));
                downloads::classify_reupload(Some(answer))
            }
            Err(_) => {
                bridge_log(BRIDGE_LOG_WARNING, &format!("{label}: the phone's answer ({kind}) couldn't be read"));
                Reupload::Failed
            }
        },
        Ok(Err(_)) => {
            bridge_log(BRIDGE_LOG_WARNING, &format!("{label}: stopped waiting for the phone's answer ({kind})"));
            Reupload::Failed
        }
        Err(_) => {
            bridge_log(BRIDGE_LOG_WARNING, &format!("{label}: no answer to the re-upload request in 35 s ({kind})"));
            Reupload::NoAnswer
        }
    }
}

/// Creates (or truncates) a file without blocking a runtime worker thread.
async fn create_std_file(path: &str) -> std::io::Result<std::fs::File> {
    Ok(tokio::fs::File::create(path).await?.into_std().await)
}
