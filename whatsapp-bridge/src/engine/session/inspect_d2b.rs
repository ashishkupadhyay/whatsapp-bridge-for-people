//! D2b, schema 17: a copy of the app's store, migrated, and what the new step left. Not run by `cargo
//! test`: run it with `--ignored` and `PEOPLE_INSPECT_FOLDER` as `inspect.rs` says. Counts and kinds
//! only (SEC-LOG-01).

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
    ("outbox by kind: kind rows with_target with_sent_id", "SELECT printf('%d %d %d %d', kind, count(*), count(msg_id), count(sent_id)) FROM outbox GROUP BY kind"),
    ("new tables: pins early_acks refusals", "SELECT printf('%d %d %d', (SELECT count(*) FROM pin), (SELECT count(*) FROM early_ack), (SELECT count(*) FROM refusal))"),
    ("groups: all asked_again admins_settings", "SELECT printf('%d %d %d', count(*), sum(members_known = 0), sum(admins_settings)) FROM chat WHERE kind = 1"),
    ("chats with the user's own lock (unchanged): count", "SELECT printf('%d', count(*)) FROM chat WHERE locked <> 0"),
    ("pin notices kept: count", "SELECT printf('%d', count(*)) FROM message WHERE kind = 16 AND json_extract(details, '$.type') = 'pinned'"),
    ("timer notices: count chats", "SELECT printf('%d %d', count(*), count(DISTINCT chat_id)) FROM message WHERE kind = 16 AND json_extract(details, '$.type') IN ('ephemeral', 'CHANGE_EPHEMERAL_SETTING')"),
    ("chats whose line is a timer notice: count", "SELECT printf('%d', count(*)) FROM chat AS c JOIN message AS m ON m.msg_id = c.last_msg_id WHERE m.kind = 16 AND json_extract(m.details, '$.type') IN ('ephemeral', 'CHANGE_EPHEMERAL_SETTING')"),
    ("chats whose line is older than a timer notice (should be 0): count", "SELECT printf('%d', count(*)) FROM chat AS c JOIN message AS l ON l.msg_id = c.last_msg_id WHERE EXISTS (SELECT 1 FROM message AS n WHERE n.chat_id = c.chat_id AND n.kind = 16 AND n.deleted_for_me = 0 AND json_extract(n.details, '$.type') IN ('ephemeral', 'CHANGE_EPHEMERAL_SETTING') AND (n.ts_ms, n.msg_id) > (l.ts_ms, l.msg_id))"),
    ("messages with a change waiting: count", "SELECT printf('%d', count(*)) FROM message AS m WHERE PENDING > 0"),
    ("integrity", "SELECT integrity_check FROM pragma_integrity_check LIMIT 3"),
    ("foreign keys broken: count", "SELECT printf('%d', count(*)) FROM pragma_foreign_key_check"),
];

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn d2b_test() {
    let folder = PathBuf::from(std::env::var_os("PEOPLE_INSPECT_FOLDER").expect("PEOPLE_INSPECT_FOLDER"));
    let database = folder.join("whatsapp_data.db");
    let key = Key::load_or_create(&folder.join("db.key.dpapi"), &[&database], ENTROPY).expect("the key");
    let opening = Instant::now();
    let store = Store::open(&database, key).expect("the store");
    println!("== opened and migrated in {} ms", opening.elapsed().as_millis());
    let pending = crate::engine::changes::pending_sql("m");
    let report = store
        .read(move |c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in LOOKS {
                out.push_str(&format!("== {title}\n"));
                match rows::<Text, String>(c, &sql.replace("PENDING", &pending), &[]) {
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
