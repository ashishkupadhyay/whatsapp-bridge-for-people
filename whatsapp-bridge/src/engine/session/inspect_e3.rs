//! e3: the 31 Dec test of the d16 build. Which photos the phone marks HD, by their longer side (People
//! shows HD over 1600 px), and the state of the videos sent with HD (one was quit before its HD copy
//! went). From a copy of the app's store, taken with People closed. Not run by `cargo test`: run it with
//! `--ignored` and `PEOPLE_INSPECT_FOLDER` as `inspect.rs` says. Numbers, times and kinds only (SEC-LOG-01).

use crate::engine::store::sql::rows;
use crate::engine::store::StoreError;
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;

/// An IST time of day from a column of milliseconds.
const IST: &str = "strftime('%H:%M:%S', {}/ 1000.0, 'unixepoch', '+330 minutes')";

/// A photo's longer side, in bands.
const SIDE: &str = "CASE WHEN d.width IS NULL OR d.height IS NULL THEN 'unknown'
    WHEN max(d.width, d.height) <= 1280 THEN '<=1280' WHEN max(d.width, d.height) <= 1600 THEN '1281-1600'
    WHEN max(d.width, d.height) <= 2048 THEN '1601-2048' WHEN max(d.width, d.height) <= 2560 THEN '2049-2560'
    ELSE '>2560' END";

const LOOKS: &[(&str, &str)] = &[
    (
        "received photos: longer side, marked HD, count",
        "SELECT printf('%s hd=%d n=%d', {SIDE}, d.hd, count(*)) FROM message AS m JOIN media AS d ON d.msg_id = m.msg_id
         WHERE m.kind = 2 AND m.sender_key <> 0 GROUP BY {SIDE}, d.hd ORDER BY min(max(coalesce(d.width, 0), coalesce(d.height, 0))), d.hd",
    ),
    (
        "received HD photos: the smallest and largest longer side",
        "SELECT printf('min=%d max=%d n=%d', min(max(d.width, d.height)), max(max(d.width, d.height)), count(*))
         FROM message AS m JOIN media AS d ON d.msg_id = m.msg_id WHERE m.kind = 2 AND m.sender_key <> 0 AND d.hd = 1 AND d.width IS NOT NULL",
    ),
    (
        "received standard photos: the largest longer sides (top 5)",
        "SELECT printf('side=%d', max(d.width, d.height)) FROM message AS m JOIN media AS d ON d.msg_id = m.msg_id
         WHERE m.kind = 2 AND m.sender_key <> 0 AND d.hd = 0 AND d.width IS NOT NULL ORDER BY max(d.width, d.height) DESC LIMIT 5",
    ),
    (
        "received videos: longer side, marked HD, count",
        "SELECT printf('%s hd=%d n=%d', {SIDE}, d.hd, count(*)) FROM message AS m JOIN media AS d ON d.msg_id = m.msg_id
         WHERE m.kind = 3 AND m.sender_key <> 0 GROUP BY {SIDE}, d.hd ORDER BY min(max(coalesce(d.width, 0), coalesce(d.height, 0))), d.hd",
    ),
    (
        "the user's photos and videos from 31 Dec 12:00 UTC: id, kind, written (IST), ack, error, sides, hd, bytes (the HD copy's once it went), uploads (copy:file bytes:on server at:stopped)",
        "SELECT printf('id=%d kind=%d written=%s ack=%d error=%d sides=%dx%d hd=%d bytes=%d up=%s', m.msg_id, m.kind, {IST:m.local_ts_ms}, m.ack,
             m.send_error IS NOT NULL, coalesce(d.width, -1), coalesce(d.height, -1), d.hd, coalesce(d.size, -1),
             coalesce((SELECT group_concat(printf('%d:%d:%s:%d', u.copy, u.file_len, iif(u.uploaded_ms > 0, {IST:u.uploaded_ms}, '-'), u.stopped), ' ')
                 FROM upload AS u WHERE u.msg_id = m.msg_id), '-'))
         FROM message AS m JOIN media AS d ON d.msg_id = m.msg_id
         WHERE m.sender_key = 0 AND m.kind IN (2, 3) AND m.local_ts_ms >= unixepoch('2026-12-31 12:00:00') * 1000 ORDER BY m.msg_id",
    ),
    (
        "outbox rows still there: kind, state, attempts, count",
        "SELECT printf('kind=%d state=%d attempts=%d n=%d', kind, state, attempts, count(*)) FROM outbox GROUP BY kind, state, attempts",
    ),
];

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn e3_test_of_31_dec() {
    let store = super::inspect::open_copy();
    let report = store
        .read(move |c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in LOOKS {
                out.push_str(&format!("== {title}\n"));
                let mut sql = sql.replace("{SIDE}", SIDE);
                while let Some(start) = sql.find("{IST:") {
                    let end = start + sql[start..].find('}').expect("a closing brace");
                    let column = sql[start + 5..end].to_owned();
                    sql.replace_range(start..=end, &IST.replace("{}", &column));
                }
                match rows::<Text, String>(c, &sql, &[]) {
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
