//! The database key: 32 random bytes that only this Windows user can unwrap (SEC-DATA-01,
//! SEC-DATA-05 to SEC-DATA-07). It never reaches C#.

use super::StoreError;
use std::fmt::Write as _;
use std::io::Write as _;
use std::path::Path;
use std::ptr::{null, null_mut};
use windows_sys::Win32::Foundation::LocalFree;
use windows_sys::Win32::Security::Cryptography::{
    BCRYPT_USE_SYSTEM_PREFERRED_RNG, BCryptGenRandom, CRYPT_INTEGER_BLOB, CRYPTPROTECT_UI_FORBIDDEN, CryptProtectData,
    CryptUnprotectData,
};
use zeroize::{Zeroize, Zeroizing};

#[derive(Clone)]
pub(crate) struct Key(Zeroizing<[u8; 32]>);

impl Key {
    fn random() -> Result<Self, StoreError> {
        let mut key = Zeroizing::new([0u8; 32]);
        let status = unsafe { BCryptGenRandom(null_mut(), key.as_mut_ptr(), 32, BCRYPT_USE_SYSTEM_PREFERRED_RNG) };
        if status < 0 { Err(StoreError::Windows) } else { Ok(Self(key)) }
    }

    /// The key from `key_file`, or a new one on first use.
    ///
    /// `databases` are the files it encrypts. If one exists and the key is missing or can't be
    /// unwrapped (a new Windows profile, a copied folder), this returns `KeyLost` and changes
    /// nothing: the app then asks to link the device again (SEC-DATA-11).
    pub(crate) fn load_or_create(key_file: &Path, databases: &[&Path], entropy: &[u8]) -> Result<Self, StoreError> {
        match std::fs::read(key_file) {
            Ok(wrapped) => Self::unwrap(&wrapped, entropy),
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error.into()),
            Err(_) if databases.iter().any(|path| path.exists()) => Err(StoreError::KeyLost),
            Err(_) => {
                let key = Self::random()?;
                write_whole_file(key_file, &key.wrap(entropy)?)?;
                Ok(key)
            }
        }
    }

    fn wrap(&self, entropy: &[u8]) -> Result<Vec<u8>, StoreError> {
        let mut out = CRYPT_INTEGER_BLOB { cbData: 0, pbData: null_mut() };
        let flags = CRYPTPROTECT_UI_FORBIDDEN;
        let ok = unsafe {
            CryptProtectData(&blob(&self.0[..]), null(), &blob(entropy), null(), null(), flags, &mut out)
        };
        if ok == 0 { Err(StoreError::Windows) } else { Ok(take(out).to_vec()) }
    }

    fn unwrap(wrapped: &[u8], entropy: &[u8]) -> Result<Self, StoreError> {
        let mut out = CRYPT_INTEGER_BLOB { cbData: 0, pbData: null_mut() };
        let flags = CRYPTPROTECT_UI_FORBIDDEN;
        let ok = unsafe {
            CryptUnprotectData(&blob(wrapped), null_mut(), &blob(entropy), null(), null(), flags, &mut out)
        };
        if ok == 0 {
            return Err(StoreError::KeyLost);
        }
        let bytes = take(out);
        let mut key = Zeroizing::new([0u8; 32]);
        if bytes.len() != key.len() {
            return Err(StoreError::KeyLost);
        }
        key.copy_from_slice(&bytes);
        Ok(Self(key))
    }

    /// The statement that gives SQLCipher the key as it is, so that it skips its slow password
    /// derivation. That is safe because the key is random.
    pub(super) fn pragma(&self) -> Zeroizing<String> {
        let mut sql = Zeroizing::new(String::with_capacity(96)); // never grows, so leaves no copy
        sql.push_str("PRAGMA key = \"x'");
        for byte in self.0.iter() {
            let _ = write!(*sql, "{byte:02x}");
        }
        sql.push_str("'\"");
        sql
    }
}

fn blob(bytes: &[u8]) -> CRYPT_INTEGER_BLOB {
    // Windows only reads through this pointer.
    CRYPT_INTEGER_BLOB { cbData: bytes.len() as u32, pbData: bytes.as_ptr().cast_mut() }
}

/// Copies a result out of the memory Windows allocated for it, then clears and frees that.
fn take(out: CRYPT_INTEGER_BLOB) -> Zeroizing<Vec<u8>> {
    unsafe {
        let source = std::slice::from_raw_parts_mut(out.pbData, out.cbData as usize);
        let copy = Zeroizing::new(source.to_vec());
        source.zeroize();
        LocalFree(out.pbData.cast());
        copy
    }
}

/// Writes next to the target and renames, so a crash leaves no half-written key (ARCH-DATA-17).
fn write_whole_file(path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    if let Some(folder) = path.parent() {
        std::fs::create_dir_all(folder)?;
    }
    let temporary = path.with_extension("tmp");
    let mut file = std::fs::File::create(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&temporary, path)?;
    Ok(())
}
