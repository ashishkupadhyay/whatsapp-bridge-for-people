//! SQLCipher's crypto, done by Windows (CNG, bcrypt.dll) instead of OpenSSL.
//!
//! SQLCipher decides what is encrypted and how (AES-256-CBC with HMAC-SHA512 per page). It asks a
//! provider for the primitives, and this one passes each of them to Windows. So the DLL carries no
//! OpenSSL to build or keep up to date. SQLCipher calls `people_sqlcipher_setup` because
//! `.cargo/config.toml` names it in `SQLCIPHER_CRYPTO_CUSTOM`.

use std::ffi::{c_char, c_int, c_uchar, c_void};
use std::ptr::{null, null_mut};
use windows_sys::Win32::Security::Cryptography::{
    BCRYPT_AES_CBC_ALG_HANDLE, BCRYPT_ALG_HANDLE, BCRYPT_HMAC_SHA1_ALG_HANDLE, BCRYPT_HMAC_SHA256_ALG_HANDLE,
    BCRYPT_HMAC_SHA512_ALG_HANDLE, BCRYPT_USE_SYSTEM_PREFERRED_RNG, BCryptCreateHash, BCryptDecrypt,
    BCryptDeriveKeyPBKDF2, BCryptDestroyHash, BCryptDestroyKey, BCryptEncrypt, BCryptFinishHash, BCryptGenRandom,
    BCryptGenerateSymmetricKey, BCryptHashData,
};

const SQLITE_OK: c_int = 0;
const SQLITE_ERROR: c_int = 1;
const ENCRYPT: c_int = 1;
const KEY_SIZE: usize = 32;
const BLOCK_SIZE: usize = 16;

type Bytes = *const c_uchar;

/// `sqlcipher_provider` from sqlcipher.h in SQLCipher 4.14. Check it when libsqlite3-sys changes.
#[repr(C)]
pub struct Provider {
    init: Option<unsafe extern "C" fn() -> c_int>,
    shutdown: Option<unsafe extern "C" fn()>,
    get_provider_name: unsafe extern "C" fn(*mut c_void) -> *const c_char,
    add_random: unsafe extern "C" fn(*mut c_void, *const c_void, c_int) -> c_int,
    random: unsafe extern "C" fn(*mut c_void, *mut c_void, c_int) -> c_int,
    hmac: unsafe extern "C" fn(*mut c_void, c_int, Bytes, c_int, Bytes, c_int, Bytes, c_int, *mut c_uchar) -> c_int,
    kdf: unsafe extern "C" fn(*mut c_void, c_int, Bytes, c_int, Bytes, c_int, c_int, c_int, *mut c_uchar) -> c_int,
    cipher: unsafe extern "C" fn(*mut c_void, c_int, Bytes, c_int, Bytes, Bytes, c_int, *mut c_uchar) -> c_int,
    get_cipher: unsafe extern "C" fn(*mut c_void) -> *const c_char,
    get_key_sz: unsafe extern "C" fn(*mut c_void) -> c_int,
    get_iv_sz: unsafe extern "C" fn(*mut c_void) -> c_int,
    get_block_sz: unsafe extern "C" fn(*mut c_void) -> c_int,
    get_hmac_sz: unsafe extern "C" fn(*mut c_void, c_int) -> c_int,
    ctx_init: unsafe extern "C" fn(*mut *mut c_void) -> c_int,
    ctx_free: unsafe extern "C" fn(*mut *mut c_void) -> c_int,
    fips_status: unsafe extern "C" fn(*mut c_void) -> c_int,
    get_provider_version: unsafe extern "C" fn(*mut c_void) -> *const c_char,
    next: *mut Provider,
}

/// Fills in the provider. SQLCipher owns the memory and registers it.
///
/// # Safety
/// `provider` must point to memory for one `Provider`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn people_sqlcipher_setup(provider: *mut Provider) -> c_int {
    let filled = Provider {
        init: None,
        shutdown: None,
        get_provider_name: provider_name,
        add_random,
        random,
        hmac,
        kdf,
        cipher,
        get_cipher: cipher_name,
        get_key_sz: key_size,
        get_iv_sz: block_size,
        get_block_sz: block_size,
        get_hmac_sz: hmac_size,
        ctx_init: no_context,
        ctx_free: no_context,
        fips_status: not_reported,
        get_provider_version: provider_version,
        next: null_mut(),
    };
    unsafe { provider.write(filled) };
    SQLITE_OK
}

/// The HMAC for one of SQLCipher's algorithm numbers, and the size of its result.
fn hmac_for(algorithm: c_int) -> Option<(BCRYPT_ALG_HANDLE, u32)> {
    match algorithm {
        0 => Some((BCRYPT_HMAC_SHA1_ALG_HANDLE, 20)),
        1 => Some((BCRYPT_HMAC_SHA256_ALG_HANDLE, 32)),
        2 => Some((BCRYPT_HMAC_SHA512_ALG_HANDLE, 64)),
        _ => None,
    }
}

fn result(ok: bool) -> c_int {
    if ok { SQLITE_OK } else { SQLITE_ERROR }
}

unsafe extern "C" fn random(_: *mut c_void, out: *mut c_void, len: c_int) -> c_int {
    let Ok(len) = u32::try_from(len) else { return SQLITE_ERROR };
    result(unsafe { BCryptGenRandom(null_mut(), out.cast(), len, BCRYPT_USE_SYSTEM_PREFERRED_RNG) } >= 0)
}

unsafe extern "C" fn hmac(
    _: *mut c_void,
    algorithm: c_int,
    key: Bytes,
    key_len: c_int,
    first: Bytes,
    first_len: c_int,
    second: Bytes,
    second_len: c_int,
    out: *mut c_uchar,
) -> c_int {
    let Some((algorithm, size)) = hmac_for(algorithm) else { return SQLITE_ERROR };
    let (Ok(key_len), Ok(first_len), Ok(second_len)) =
        (u32::try_from(key_len), u32::try_from(first_len), u32::try_from(second_len))
    else {
        return SQLITE_ERROR;
    };
    if first.is_null() {
        return SQLITE_ERROR;
    }
    let mut hash = null_mut();
    unsafe {
        if BCryptCreateHash(algorithm, &mut hash, null_mut(), 0, key, key_len, 0) < 0 {
            return SQLITE_ERROR;
        }
        let ok = BCryptHashData(hash, first, first_len, 0) >= 0
            && (second.is_null() || BCryptHashData(hash, second, second_len, 0) >= 0)
            && BCryptFinishHash(hash, out, size, 0) >= 0;
        BCryptDestroyHash(hash);
        result(ok)
    }
}

unsafe extern "C" fn kdf(
    _: *mut c_void,
    algorithm: c_int,
    password: Bytes,
    password_len: c_int,
    salt: Bytes,
    salt_len: c_int,
    rounds: c_int,
    key_len: c_int,
    key: *mut c_uchar,
) -> c_int {
    let Some((algorithm, _)) = hmac_for(algorithm) else { return SQLITE_ERROR };
    let (Ok(password_len), Ok(salt_len), Ok(rounds), Ok(key_len)) =
        (u32::try_from(password_len), u32::try_from(salt_len), u64::try_from(rounds), u32::try_from(key_len))
    else {
        return SQLITE_ERROR;
    };
    let status =
        unsafe { BCryptDeriveKeyPBKDF2(algorithm, password, password_len, salt, salt_len, rounds, key, key_len, 0) };
    result(status >= 0)
}

/// AES-256-CBC without padding: SQLCipher always passes whole blocks.
unsafe extern "C" fn cipher(
    _: *mut c_void,
    mode: c_int,
    key: Bytes,
    key_len: c_int,
    iv: Bytes,
    input: Bytes,
    len: c_int,
    out: *mut c_uchar,
) -> c_int {
    let Ok(len) = u32::try_from(len) else { return SQLITE_ERROR };
    if key_len != KEY_SIZE as c_int || len as usize % BLOCK_SIZE != 0 {
        return SQLITE_ERROR;
    }
    let (key_len, iv_len) = (KEY_SIZE as u32, BLOCK_SIZE as u32);
    let mut handle = null_mut();
    let mut written = 0;
    unsafe {
        // Windows writes to the IV while it works, and SQLCipher still needs its own.
        let mut chain = iv.cast::<[u8; BLOCK_SIZE]>().read_unaligned();
        if BCryptGenerateSymmetricKey(BCRYPT_AES_CBC_ALG_HANDLE, &mut handle, null_mut(), 0, key, key_len, 0) < 0 {
            return SQLITE_ERROR;
        }
        let chain = chain.as_mut_ptr();
        let status = if mode == ENCRYPT {
            BCryptEncrypt(handle, input, len, null(), chain, iv_len, out, len, &mut written, 0)
        } else {
            BCryptDecrypt(handle, input, len, null(), chain, iv_len, out, len, &mut written, 0)
        };
        BCryptDestroyKey(handle);
        result(status >= 0 && written == len)
    }
}

/// Windows' generator needs no extra randomness from us.
unsafe extern "C" fn add_random(_: *mut c_void, _: *const c_void, _: c_int) -> c_int {
    SQLITE_OK
}

unsafe extern "C" fn no_context(_: *mut *mut c_void) -> c_int {
    SQLITE_OK
}

unsafe extern "C" fn not_reported(_: *mut c_void) -> c_int {
    0
}

unsafe extern "C" fn provider_name(_: *mut c_void) -> *const c_char {
    c"windows-cng".as_ptr()
}

unsafe extern "C" fn provider_version(_: *mut c_void) -> *const c_char {
    c"1".as_ptr()
}

unsafe extern "C" fn cipher_name(_: *mut c_void) -> *const c_char {
    c"aes-256-cbc".as_ptr()
}

unsafe extern "C" fn key_size(_: *mut c_void) -> c_int {
    KEY_SIZE as c_int
}

unsafe extern "C" fn block_size(_: *mut c_void) -> c_int {
    BLOCK_SIZE as c_int
}

unsafe extern "C" fn hmac_size(_: *mut c_void, algorithm: c_int) -> c_int {
    hmac_for(algorithm).map_or(0, |(_, size)| size as c_int)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(hex: &str) -> Vec<u8> {
        (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex")).collect()
    }

    /// RFC 4231, test case 2, in one piece and in two (SQLCipher adds the page number that way).
    #[test]
    fn hmac_matches_the_published_example() {
        let (key, data) = (b"Jefe", b"what do ya want for nothing?");
        let expected = bytes(concat!(
            "164b7a7bfcf819e2e395fbe73b56e0a387bd64222e831fd610270cd7ea250554",
            "9758bf75c05a994a6d034f65f8f0e6fdcaeab1a34d4a6b4b636e070a38bce737"
        ));
        for split in [data.len(), 10] {
            let (a, b) = data.split_at(split);
            let second = if b.is_empty() { null() } else { b.as_ptr() };
            let (a_len, b_len) = (a.len() as c_int, b.len() as c_int);
            let mut out = [0u8; 64];
            let rc =
                unsafe { hmac(null_mut(), 2, key.as_ptr(), 4, a.as_ptr(), a_len, second, b_len, out.as_mut_ptr()) };
            assert_eq!((rc, &out[..]), (SQLITE_OK, &expected[..]));
        }
    }

    /// PBKDF2-HMAC-SHA1 from RFC 6070 (2 rounds).
    #[test]
    fn key_derivation_matches_the_published_example() {
        let mut out = [0u8; 20];
        let rc = unsafe { kdf(null_mut(), 0, b"password".as_ptr(), 8, b"salt".as_ptr(), 4, 2, 20, out.as_mut_ptr()) };
        assert_eq!((rc, out.to_vec()), (SQLITE_OK, bytes("ea6c014dc72d6f8ccd1ed92ace1d41f0d8de8957")));
    }

    /// AES-256-CBC from NIST SP 800-38A, F.2.5 and F.2.6.
    #[test]
    fn aes_matches_the_published_example_both_ways() {
        let key = bytes("603deb1015ca71be2b73aef0857d77811f352c073b6108d72d9810a30914dff4");
        let iv = bytes("000102030405060708090a0b0c0d0e0f");
        let plain = bytes("6bc1bee22e409f96e93d7e117393172aae2d8a571e03ac9c9eb76fac45af8e51");
        let secret = bytes("f58c4c04d6e5f1ba779eabfb5f7bfbd69cfc4e967edb808d679f777bc6702c7d");
        for (mode, input, expected) in [(ENCRYPT, &plain, &secret), (0, &secret, &plain)] {
            let mut out = vec![0u8; 32];
            let rc =
                unsafe { cipher(null_mut(), mode, key.as_ptr(), 32, iv.as_ptr(), input.as_ptr(), 32, out.as_mut_ptr()) };
            assert_eq!((rc, &out), (SQLITE_OK, expected));
        }
        assert_eq!(iv, bytes("000102030405060708090a0b0c0d0e0f"), "SQLCipher's IV is left alone");
    }
}
