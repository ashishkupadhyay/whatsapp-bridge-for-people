//! D4b, schema 19: a copy of the app's store, migrated, and what the new step left; then the
//! queries the upload loop runs on every turn, timed on its size. Not run by `cargo test`: run it with
//! `--ignored` and `PEOPLE_INSPECT_FOLDER` as `inspect.rs` says. Counts only (SEC-LOG-01).

use crate::engine::store::sql::rows;
use crate::engine::store::{Key, Store, StoreError};
use crate::engine::{outgoing, sends};
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;
use std::path::PathBuf;
use std::time::Instant;

/// The app's: `ffi/account.rs`.
const ENTROPY: &[u8] = b"People.v1 engine";

const LOOKS: &[(&str, &str)] = &[
    ("schema version", "SELECT printf('%d', user_version) FROM pragma_user_version"),
    ("messages chats media outbox uploads", "SELECT printf('%d %d %d %d %d', (SELECT count(*) FROM message), (SELECT count(*) FROM chat), (SELECT count(*) FROM media), (SELECT count(*) FROM outbox), (SELECT count(*) FROM upload))"),
    ("outbox rows of files (kinds 11 to 13)", "SELECT printf('%d', count(*)) FROM outbox WHERE kind IN (11, 12, 13)"),
    ("upload's columns", "SELECT group_concat(name, ' ') FROM pragma_table_info('upload')"),
    ("integrity", "SELECT integrity_check FROM pragma_integrity_check LIMIT 3"),
    ("foreign keys broken: count", "SELECT printf('%d', count(*)) FROM pragma_foreign_key_check"),
];

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn d4b_schema_step() {
    let folder = PathBuf::from(std::env::var_os("PEOPLE_INSPECT_FOLDER").expect("PEOPLE_INSPECT_FOLDER"));
    let database = folder.join("whatsapp_data.db");
    let key = Key::load_or_create(&folder.join("db.key.dpapi"), &[&database], ENTROPY).expect("the key");
    let opening = Instant::now();
    let store = Store::open(&database, key).expect("the store");
    println!("== opened and migrated in {} ms", opening.elapsed().as_millis());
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
            out.push_str("== the upload loop's queries: rows (ms), best of 3\n");
            let now = crate::engine::ingest::now_ms();
            let mut best = [u128::MAX; 3];
            let mut found = [0usize; 3];
            for _ in 0..3 {
                let started = Instant::now();
                found[0] = outgoing::waiting(c, now)?.len();
                best[0] = best[0].min(started.elapsed().as_micros());
                let started = Instant::now();
                found[1] = outgoing::finished(c)?.len();
                best[1] = best[1].min(started.elapsed().as_micros());
                let started = Instant::now();
                found[2] = sends::due(c, now)?.len();
                best[2] = best[2].min(started.elapsed().as_micros());
            }
            for (name, (rows, us)) in ["waiting", "finished", "due"].iter().zip(found.iter().zip(best)) {
                out.push_str(&format!("{name}: {rows} ({:.2} ms)\n", us as f64 / 1000.0));
            }
            Ok::<_, StoreError>(out)
        })
        .await
        .expect("read");
    println!("{report}");
    store.close().await;
}