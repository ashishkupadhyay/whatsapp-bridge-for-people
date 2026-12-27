//! D2b test: how long pins from the phone say they last, from a copy of the app's store ("Always" is
//! still unknown). Not run by `cargo test`: run it with `--ignored` and `PEOPLE_INSPECT_FOLDER` as
//! `inspect.rs` says. Counts, days and seconds only (SEC-LOG-01).

use crate::engine::store::sql::rows;
use crate::engine::store::{Key, Store, StoreError};
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;
use std::path::PathBuf;

/// The app's: `ffi/account.rs`.
const ENTROPY: &[u8] = b"People.v1 engine";

const LOOKS: &[(&str, &str)] = &[
    ("schema version", "SELECT printf('%d', user_version) FROM pragma_user_version"),
    ("pin counters: day name value", "SELECT printf('%d %s %d', day, name, value) FROM counter WHERE name LIKE 'pin%' OR name = 'unpins' ORDER BY day, name"),
    (
        "pins now: by the user (1, here or on the phone) or someone else (0), seconds from pin to end, pinned at (UTC), count",
        "SELECT printf('%d %d %s %d', by_me, lasts, at, n) FROM (SELECT (pin.pinned_by = 0) AS by_me, (pin.ends_ms - pin.ts_ms) / 1000 AS lasts, \
         strftime('%Y-%m-%d %H:%M', pin.ts_ms / 1000, 'unixepoch') AS at, count(*) AS n FROM pin WHERE pin.pinned = 1 GROUP BY 1, 2, 3) ORDER BY at",
    ),
];

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn pins_test() {
    let folder = PathBuf::from(std::env::var_os("PEOPLE_INSPECT_FOLDER").expect("PEOPLE_INSPECT_FOLDER"));
    let database = folder.join("whatsapp_data.db");
    let key = Key::load_or_create(&folder.join("db.key.dpapi"), &[&database], ENTROPY).expect("the key");
    let store = Store::open(&database, key).expect("the store");
    let report = store
        .read(move |c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in LOOKS {
                out.push_str(&format!("== {title}\n"));
                match rows::<Text, String>(c, sql, &[]) {
                    Ok(lines) => lines.iter().for_each(|line| out.push_str(&format!("{line}\n"))),
                    Err(error) => out.push_str(&format!("(failed: {error:?})\n")),
                }
            }
            Ok::<_, StoreError>(out)
        })
        .await
        .expect("read");
    println!("{report}");
    store.close().await;
}
