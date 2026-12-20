//! Only for the `engine` feature: lets SQLCipher build without OpenSSL.
//!
//! `libsqlite3-sys` always links a `libcrypto` on Windows, also when SQLCipher uses another crypto
//! provider. Ours is Windows' own crypto (src/engine/store/cipher.rs), so this library is empty.
fn main() {
    println!("cargo:rerun-if-changed=build/libcrypto.c");
    #[cfg(feature = "engine")]
    {
        cc::Build::new().file("build/libcrypto.c").static_crt(true).cargo_metadata(false).compile("libcrypto");
        println!("cargo:rustc-link-search=native={}", std::env::var("OUT_DIR").expect("cargo sets OUT_DIR"));
    }
}
