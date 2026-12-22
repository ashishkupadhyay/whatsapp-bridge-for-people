//! The larger preview of a link or a document (C3a retest: the small one in the message looked poor
//! beside the phone's). It is a small file on WhatsApp's own media servers, encrypted with the
//! message's key, so nothing goes to the linked site. It is fetched like a received file, into the
//! same folder as `<message id>.preview.jpg`, with Mark-of-the-Web. When WhatsApp no longer has it,
//! the small picture stays: the phone isn't asked to upload it again.
//!
//! A link's preview has keys the library knows ("WhatsApp Link Thumbnail Keys", as whatsmeow). A
//! document's first page has "WhatsApp Document Thumbnail Keys" (WhatsApp Web, as Baileys has it),
//! which the library has no media type for: the library fetches the encrypted file and checks its
//! hash, and `open_document_page` checks its MAC and decrypts it with the library's own HKDF,
//! HMAC and AES.

use super::files::{EXPIRED, FAILED, HERE};
use crate::engine::batch::Batch;
use crate::engine::store::StoreError;
use crate::engine::store::sql::{rows, sql};
use diesel::Queryable;
use diesel::sql_types::{BigInt, Binary, Nullable, Text};
use diesel::sqlite::SqliteConnection;
use std::path::{Path, PathBuf};
use whatsapp_rust::wacore::download::{Downloadable, DownloadUtils, MediaType};
use whatsapp_rust::wacore::libsignal::crypto::{aes_256_cbc_decrypt_in_place, hmac_sha256_two_part};

/// Larger than any preview WhatsApp makes; a bigger answer is refused before it is decoded.
pub(crate) const MAX_PREVIEW: usize = 2 * 1024 * 1024;

/// What a preview's download needs, from the store.
#[derive(Clone, Debug, Queryable)]
pub(crate) struct Wanted {
    /// `ingest::content::Kind`: 1 a link (text), 8 a document.
    pub(crate) kind: i64,
    pub(crate) direct_path: String,
    pub(crate) media_key: Vec<u8>,
    pub(crate) sha256: Option<Vec<u8>>,
    pub(crate) enc_sha256: Vec<u8>,
    pub(crate) state: i64,
    pub(crate) local_path: Option<String>,
}
type WantedColumns = (BigInt, Text, Binary, Nullable<Binary>, Binary, BigInt, Nullable<Text>);

/// Message `id`'s preview, unless the message was deleted.
pub(crate) fn wanted(c: &mut SqliteConnection, id: i64) -> Result<Option<Wanted>, StoreError> {
    let found = rows::<WantedColumns, Wanted>(
        c,
        "SELECT m.kind, v.direct_path, v.media_key, v.sha256, v.enc_sha256, v.state, v.local_path
         FROM preview AS v JOIN message AS m ON m.msg_id = v.msg_id
         WHERE v.msg_id = ? AND m.revoked = 0 AND m.deleted_for_me = 0",
        &[id.into()],
    )?;
    Ok(found.into_iter().next())
}

impl Wanted {
    pub(crate) fn here(&self, folder: &Path) -> Option<PathBuf> {
        let name = self.local_path.as_deref().filter(|_| self.state == HERE)?;
        let path = folder.join(name);
        path.is_file().then_some(path)
    }
}

pub(crate) fn name(id: i64) -> String {
    format!("{id}.preview.jpg")
}

/// What the library downloads: the preview's path and hashes, the message's key.
pub(crate) struct Params(pub(crate) Wanted);

impl Params {
    /// A document's first page: the library hands over the encrypted file, `open_document_page` opens it.
    pub(crate) fn is_document(&self) -> bool {
        self.0.kind == 8
    }
}

impl Downloadable for Params {
    fn direct_path(&self) -> Option<&str> {
        Some(&self.0.direct_path)
    }

    /// None for a document's page: then the library takes it as a plain file, checked by its hash.
    fn media_key(&self) -> Option<&[u8]> {
        (!self.is_document()).then_some(self.0.media_key.as_slice())
    }

    fn file_enc_sha256(&self) -> Option<&[u8]> {
        Some(&self.0.enc_sha256)
    }

    /// The encrypted file's hash for a document's page, which the library checks then.
    fn file_sha256(&self) -> Option<&[u8]> {
        if self.is_document() { Some(&self.0.enc_sha256) } else { self.0.sha256.as_deref() }
    }

    fn file_length(&self) -> Option<u64> {
        None
    }

    /// Only a link's is used: a document's page is opened here.
    fn app_info(&self) -> MediaType {
        if self.is_document() { MediaType::Document } else { MediaType::LinkThumbnail }
    }
}

const DOCUMENT_PAGE_KEYS: &[u8] = b"WhatsApp Document Thumbnail Keys";
const MAC_SIZE: usize = 10;

/// Checks the MAC of a document's encrypted first page and decrypts it, then checks the plain hash
/// when the message has one. `None` when anything doesn't match.
pub(crate) fn open_document_page(mut file: Vec<u8>, media_key: &[u8], sha256: Option<&[u8]>) -> Option<Vec<u8>> {
    let ciphertext = file.len().checked_sub(MAC_SIZE).filter(|len| *len > 0 && len % 16 == 0)?;
    let mut keys = [0u8; 112];
    whatsapp_rust::wacore::crypto::hkdf_sha256_into(media_key, None, DOCUMENT_PAGE_KEYS, &mut keys).ok()?;
    let (iv, cipher_key, mac_key) = (&keys[..16], &keys[16..48], &keys[48..80]);
    let mac = hmac_sha256_two_part(mac_key, iv, &file[..ciphertext]);
    // Every byte compared, whatever the first difference.
    let differs = mac[..MAC_SIZE].iter().zip(&file[ciphertext..]).fold(0u8, |acc, (a, b)| acc | (a ^ b));
    if differs != 0 {
        return None;
    }
    file.truncate(ciphertext);
    aes_256_cbc_decrypt_in_place(&mut file, cipher_key, iv).ok()?;
    if let Some(sha256) = sha256 {
        DownloadUtils::validate_plaintext_sha256(&file, sha256).ok()?;
    }
    Some(file)
}

/// It came. No new revision: the app that asked has its path, and the row says so the next time.
pub(crate) fn here(b: &mut Batch, id: i64, name: &str) -> Result<(), StoreError> {
    sql!(b.c, "UPDATE preview SET state = ?, local_path = ? WHERE msg_id = ?", HERE, name, id)?;
    b.count("previews_downloaded");
    Ok(())
}

/// It didn't come: `FAILED`, or `EXPIRED` when WhatsApp no longer has it.
pub(crate) fn failed(b: &mut Batch, id: i64, state: i64) -> Result<(), StoreError> {
    sql!(b.c, "UPDATE preview SET state = ?, local_path = NULL WHERE msg_id = ?", state, id)?;
    b.count(if state == EXPIRED { "previews_expired" } else { "previews_failed" });
    Ok(())
}

/// For `failed`: the state a status leaves. Gone, or a page that doesn't open, isn't asked for again.
pub(crate) fn state_after(status: std::ffi::c_int) -> i64 {
    if status == crate::WA_ERR_NOT_FOUND || status == crate::WA_ERR_REMOTE { EXPIRED } else { FAILED }
}
