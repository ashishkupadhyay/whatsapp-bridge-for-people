//! D3, schema 18: a copy of the app's store, migrated, and what the new step left. Not run by `cargo
//! test`: run it with `--ignored` and `PEOPLE_INSPECT_FOLDER` as `inspect.rs` says. Counts only
//! (SEC-LOG-01).

use crate::engine::store::sql::rows;
use crate::engine::store::{Key, Store, StoreError};
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;
use std::path::PathBuf;
use std::time::Instant;

/// The app's: `ffi/account.rs`.
const ENTROPY: &[u8] = b"People.v1 engine";

const LOOKS: &[(&str, &str)] = &[
    ("schema version", "SELECT printf('%d', user_version) FROM pragma_user_version"),
    ("messages chats receipts members recipients", "SELECT printf('%d %d %d %d %d', (SELECT count(*) FROM message), (SELECT count(*) FROM chat), (SELECT count(*) FROM receipt), (SELECT count(*) FROM member), (SELECT count(*) FROM recipient))"),
    ("the user's group messages: count with_receipts", "SELECT printf('%d %d', count(*), sum(EXISTS (SELECT 1 FROM receipt AS r WHERE r.msg_id = m.msg_id))) FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE c.kind = 1 AND m.sender_key = 0 AND m.kind NOT IN (0, 16)"),
    ("info of the newest 5 of them: people delivered read played (ms to read it)", "SELECT 'INFO'"),
    ("newest 5 of them: members_of_its_group members_known receipts", "SELECT printf('%d %d %d', (SELECT count(*) FROM member AS g WHERE g.chat_id = m.chat_id AND g.person_id <> 0), c.members_known, (SELECT count(*) FROM receipt AS r WHERE r.msg_id = m.msg_id)) FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE c.kind = 1 AND m.sender_key = 0 AND m.kind NOT IN (0, 16) ORDER BY m.ts_ms DESC LIMIT 5"),
    ("groups: all with_members", "SELECT printf('%d %d', count(*), sum(EXISTS (SELECT 1 FROM member AS g WHERE g.chat_id = chat.chat_id AND g.person_id <> 0))) FROM chat WHERE kind = 1"),
    ("integrity", "SELECT integrity_check FROM pragma_integrity_check LIMIT 3"),
    ("foreign keys broken: count", "SELECT printf('%d', count(*)) FROM pragma_foreign_key_check"),
];

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn d3_schema_step() {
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
                if *sql == "SELECT 'INFO'" {
                    let ids = rows::<diesel::sql_types::BigInt, i64>(c, "SELECT m.msg_id FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id
                        WHERE c.kind = 1 AND m.sender_key = 0 AND m.kind NOT IN (0, 16) ORDER BY m.ts_ms DESC LIMIT 5", &[])?;
                    for id in ids {
                        let started = Instant::now();
                        let info = crate::engine::query::info::info(c, id)?.expect("the user's");
                        let count = |f: fn(&crate::engine::query::info::Got) -> Option<i64>| info.people.iter().filter(|got| f(got).is_some()).count();
                        out.push_str(&format!("{} {} {} {} ({} ms)\n", info.people.len(), count(|g| g.delivered_ms), count(|g| g.read_ms), count(|g| g.played_ms), started.elapsed().as_millis()));
                    }
                    continue;
                }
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