//! d13: the 29 Dec retest of the d12 build (21:00 to 21:47 IST, 15:30 to 16:17 UTC): the user's
//! messages in the test group (times, deletes, HD), the phone's changes and the counters, from a copy
//! of the app's store. Not run by `cargo test`: run it with `--ignored` and `PEOPLE_INSPECT_FOLDER`
//! as `inspect.rs` says. Numbers and kinds only (SEC-LOG-01).

use crate::engine::store::sql::rows;
use crate::engine::store::{Key, Store, StoreError};
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;
use std::path::PathBuf;

/// The app's: `ffi/account.rs`.
const ENTROPY: &[u8] = b"People.v1 engine";

/// The chat of the user's newest photo: the test group.
const CHAT: &str = "(SELECT chat_id FROM message WHERE sender_key = 0 AND kind = 2 ORDER BY msg_id DESC LIMIT 1)";

const LOOKS: &[(&str, &str)] = &[
    (
        "the user's messages in the test group from 15:30 UTC: id, WhatsApp's time, stored first, its source, kind, revoked, deleted for me, ack, HD",
        "SELECT printf('id=%d ts=%s local=%s src=%d kind=%d revoked=%d dfm=%d ack=%d hd=%d', m.msg_id, strftime('%H:%M:%f', m.ts_ms / 1000.0, 'unixepoch'),
             strftime('%H:%M:%f', m.local_ts_ms / 1000.0, 'unixepoch'), m.ts_source, m.kind, m.revoked, m.deleted_for_me, m.ack, coalesce(d.hd, -1))
         FROM message AS m LEFT JOIN media AS d ON d.msg_id = m.msg_id
         WHERE m.chat_id = {CHAT} AND m.sender_key = 0 AND m.local_ts_ms >= unixepoch('2026-12-29 15:30:00') * 1000 ORDER BY m.msg_id",
    ),
    (
        "their uploads: copy, size, on the server at",
        "SELECT printf('id=%d copy=%d file=%d enc=%d up=%s stopped=%d', u.msg_id, u.copy, u.file_len, u.enc_len,
             iif(u.uploaded_ms > 0, strftime('%H:%M:%f', u.uploaded_ms / 1000.0, 'unixepoch'), '-'), u.stopped)
         FROM upload AS u JOIN message AS m ON m.msg_id = u.msg_id
         WHERE m.chat_id = {CHAT} AND m.local_ts_ms >= unixepoch('2026-12-29 15:30:00') * 1000 ORDER BY u.msg_id, u.copy",
    ),
    (
        "the phone's message changes in the store from 15:30 UTC: action, at (6 star; deletes for me keep no row)",
        "SELECT printf('action=%d at=%s', action, strftime('%H:%M:%f', ts_ms / 1000.0, 'unixepoch')) FROM applied_change
         WHERE ts_ms >= unixepoch('2026-12-29 15:30:00') * 1000 ORDER BY ts_ms",
    ),
    (
        "rows deleted for everyone and for me, in the whole store",
        "SELECT printf('revoked=%d revoked_and_dfm=%d dfm=%d', sum(revoked), sum(revoked AND deleted_for_me), sum(deleted_for_me)) FROM message",
    ),
    ("app state versions", "SELECT printf('%s v=%d at=%s', collection, version, strftime('%H:%M:%S', applied_ms / 1000, 'unixepoch')) FROM app_state_version"),
    ("outbox", "SELECT printf('kind=%d state=%d attempts=%d err=%s', kind, state, attempts, coalesce(last_error, '-')) FROM outbox"),
    (
        "counters of the newest day",
        "SELECT printf('%s %d', name, value) FROM counter WHERE day = (SELECT max(day) FROM counter) ORDER BY name",
    ),
];

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn d13_retest_of_29_dec() {
    let folder = PathBuf::from(std::env::var_os("PEOPLE_INSPECT_FOLDER").expect("PEOPLE_INSPECT_FOLDER"));
    let database = folder.join("whatsapp_data.db");
    let key = Key::load_or_create(&folder.join("db.key.dpapi"), &[&database], ENTROPY).expect("the key");
    let store = Store::open(&database, key).expect("the store");
    let report = store
        .read(move |c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in LOOKS {
                out.push_str(&format!("== {title}\n"));
                match rows::<Text, String>(c, &sql.replace("{CHAT}", CHAT), &[]) {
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
