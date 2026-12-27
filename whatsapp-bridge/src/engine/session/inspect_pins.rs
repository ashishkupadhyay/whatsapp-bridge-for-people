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
    // Album pins (joined-build test): the phone pins a whole grid by its header, which this core doesn't keep.
    (
        "pin rows by what they point at: pinned kind is_album_header ended count",
        "SELECT printf('%d %d %d %d %d', pinned, kind, header, ended, count(*)) FROM (SELECT p.pinned AS pinned, m.kind AS kind, \
         EXISTS (SELECT 1 FROM message AS a WHERE a.chat_id = m.chat_id AND a.kind IN (2, 3) AND json_extract(a.details, '$.album') = m.wa_id) AS header, \
         p.ends_ms <= CAST(strftime('%s', 'now') AS INTEGER) * 1000 AS ended FROM pin AS p JOIN message AS m ON m.msg_id = p.msg_id) \
         GROUP BY pinned, kind, header, ended ORDER BY pinned, kind, header, ended",
    ),
    (
        "album headers that have a row: kind starred revoked count",
        "SELECT printf('%d %d %d %d', m.kind, m.starred, m.revoked, count(*)) FROM message AS m WHERE m.kind NOT IN (2, 3) AND EXISTS (SELECT 1 FROM message AS a \
         WHERE a.chat_id = m.chat_id AND a.kind IN (2, 3) AND json_extract(a.details, '$.album') = m.wa_id) GROUP BY m.kind, m.starred, m.revoked",
    ),
    (
        "reactions on album headers, and on album items: on_header count",
        "SELECT printf('%d %d', on_header, count(*)) FROM (SELECT m.kind NOT IN (2, 3) AS on_header FROM reaction AS r JOIN message AS m ON m.msg_id = r.msg_id \
         WHERE r.emoji <> '' AND ((m.kind IN (2, 3) AND json_extract(m.details, '$.album') IS NOT NULL) OR EXISTS (SELECT 1 FROM message AS a \
         WHERE a.chat_id = m.chat_id AND a.kind IN (2, 3) AND json_extract(a.details, '$.album') = m.wa_id))) GROUP BY on_header",
    ),
    (
        "quotes of album headers, and of album items: quotes_header quoted_kind count",
        "SELECT printf('%d %d %d', h, coalesce(k, -1), count(*)) FROM (SELECT q.quoted_kind AS k, EXISTS (SELECT 1 FROM message AS a WHERE a.chat_id = q.chat_id \
         AND a.kind IN (2, 3) AND json_extract(a.details, '$.album') = q.quoted_wa_id) AS h, EXISTS (SELECT 1 FROM message AS a WHERE a.chat_id = q.chat_id \
         AND a.wa_id = q.quoted_wa_id AND a.kind IN (2, 3) AND json_extract(a.details, '$.album') IS NOT NULL) AS i FROM message AS q \
         WHERE q.quoted_wa_id IS NOT NULL) WHERE h OR i GROUP BY h, coalesce(k, -1) ORDER BY h, coalesce(k, -1)",
    ),
    (
        "starred album items: albums_all_starred albums_some_starred",
        "SELECT printf('%d %d', sum(s = n), sum(s > 0 AND s < n)) FROM (SELECT count(*) AS n, sum(starred) AS s FROM message WHERE kind IN (2, 3) \
         AND json_extract(details, '$.album') IS NOT NULL GROUP BY chat_id, json_extract(details, '$.album'))",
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
