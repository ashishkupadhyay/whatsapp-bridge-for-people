//! d10: the four test videos of 29 Dec (sides, length, size, bit rate, HD), the grid's reaction and
//! the replies to the grid, from a copy of the app's store. Not run by `cargo test`: run it with
//! `--ignored` and `PEOPLE_INSPECT_FOLDER` as `inspect.rs` says. Numbers and kinds only (SEC-LOG-01).

use crate::engine::store::sql::rows;
use crate::engine::store::{Key, Store, StoreError};
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;
use std::path::PathBuf;

/// The app's: `ffi/account.rs`.
const ENTROPY: &[u8] = b"People.v1 engine";

const VIDEO: &str = "printf('id=%d mine=%d at=%s kind=%d size=%d w=%d h=%d ms=%d hd=%d state=%d kbps=%d mime=%s frame=%d keys=%s raw=%d',
    m.msg_id, m.sender_key = 0, strftime('%H:%M:%S', m.ts_ms / 1000, 'unixepoch'), m.kind, coalesce(d.size, -1), coalesce(d.width, -1),
    coalesce(d.height, -1), coalesce(d.duration_ms, -1), d.hd, d.state, iif(coalesce(d.duration_ms, 0) > 0, d.size * 8 / d.duration_ms, -1),
    coalesce(d.mime, '-'), d.frame_size, coalesce((SELECT group_concat(key, ',') FROM json_each(m.details) WHERE json_valid(m.details)), '-'),
    coalesce(length(m.raw), 0))";

const LOOKS: &[(&str, &str)] = &[
    ("schema version", "SELECT printf('%d', user_version) FROM pragma_user_version"),
    (
        "videos and photos, 28 Dec 20:10 to 20:45 UTC",
        "SELECT {VIDEO} FROM message AS m JOIN media AS d ON d.msg_id = m.msg_id
         WHERE m.kind IN (2, 3) AND m.ts_ms BETWEEN unixepoch('2026-12-28 20:10:00') * 1000 AND unixepoch('2026-12-28 20:45:00') * 1000 ORDER BY m.ts_ms",
    ),
    (
        "uploads of the user's own in that time: copy, sides, file and encrypted size",
        "SELECT printf('id=%d copy=%d type=%d w=%d h=%d file=%d enc=%d uploaded=%d stopped=%d', u.msg_id, u.copy, u.media_type, coalesce(u.width, -1),
             coalesce(u.height, -1), u.file_len, u.enc_len, u.uploaded_ms > 0, u.stopped)
         FROM upload AS u JOIN message AS m ON m.msg_id = u.msg_id
         WHERE m.ts_ms BETWEEN unixepoch('2026-12-28 18:00:00') * 1000 AND unixepoch('2026-12-28 20:45:00') * 1000 ORDER BY u.msg_id, u.copy",
    ),
    (
        "messages that reply to a grid item, 28 Dec 20:15 to 20:25 UTC: id, kind, time, the item's id and kind, its grid's size",
        "SELECT printf('id=%d mine=%d at=%s kind=%d quoted_kind=%d quoted_found=%d quoted_id=%d grid=%d', m.msg_id, m.sender_key = 0,
             strftime('%H:%M:%S', m.ts_ms / 1000, 'unixepoch'), m.kind, coalesce(m.quoted_kind, -1), q.msg_id IS NOT NULL, coalesce(q.msg_id, -1),
             coalesce((SELECT count(*) FROM message AS a WHERE a.chat_id = q.chat_id AND json_valid(a.details) AND json_valid(q.details)
                 AND json_extract(a.details, '$.album') = json_extract(q.details, '$.album')), -1))
         FROM message AS m LEFT JOIN message AS q ON q.chat_id = m.chat_id AND q.wa_id = m.quoted_wa_id
         WHERE m.quoted_wa_id IS NOT NULL AND m.ts_ms BETWEEN unixepoch('2026-12-28 20:15:00') * 1000 AND unixepoch('2026-12-28 20:25:00') * 1000",
    ),
    (
        "grids' first messages (the album message, kind 0 or 2/3 with album_counts) of 28 Dec 18:00 to 18:30 UTC, and reactions on them or their items",
        "SELECT printf('id=%d kind=%d at=%s keys=%s reactions=%d item_reactions=%d', m.msg_id, m.kind, strftime('%H:%M:%S', m.ts_ms / 1000, 'unixepoch'),
             coalesce((SELECT group_concat(key, ',') FROM json_each(m.details) WHERE json_valid(m.details)), '-'),
             (SELECT count(*) FROM reaction AS r WHERE r.msg_id = m.msg_id AND r.emoji <> ''),
             (SELECT count(*) FROM reaction AS r JOIN message AS a ON a.msg_id = r.msg_id WHERE r.emoji <> '' AND a.chat_id = m.chat_id
                 AND json_valid(a.details) AND json_extract(a.details, '$.album') = m.wa_id))
         FROM message AS m WHERE m.ts_ms BETWEEN unixepoch('2026-12-28 18:00:00') * 1000 AND unixepoch('2026-12-28 18:30:00') * 1000
           AND (m.kind NOT IN (1) OR EXISTS (SELECT 1 FROM message AS a WHERE a.chat_id = m.chat_id AND json_valid(a.details) AND json_extract(a.details, '$.album') = m.wa_id))
           AND EXISTS (SELECT 1 FROM message AS a WHERE a.chat_id = m.chat_id AND json_valid(a.details) AND json_extract(a.details, '$.album') = m.wa_id)",
    ),
    (
        "reactions stored 28 Dec 18:00 to 20:45 UTC: on what kind, whether that is in a grid or is a grid's own message",
        "SELECT printf('msg=%d kind=%d mine=%d at=%s in_grid=%d is_grid=%d', r.msg_id, m.kind, r.sender_key = 0, strftime('%H:%M:%S', r.ts_ms / 1000, 'unixepoch'),
             json_valid(m.details) AND json_extract(m.details, '$.album') IS NOT NULL,
             EXISTS (SELECT 1 FROM message AS a WHERE a.chat_id = m.chat_id AND json_valid(a.details) AND json_extract(a.details, '$.album') = m.wa_id))
         FROM reaction AS r JOIN message AS m ON m.msg_id = r.msg_id
         WHERE r.emoji <> '' AND r.ts_ms BETWEEN unixepoch('2026-12-28 18:00:00') * 1000 AND unixepoch('2026-12-28 20:45:00') * 1000",
    ),
    ("kinds of messages without content, count by kind (0 waits for its message)", "SELECT printf('kind=%d n=%d', kind, count(*)) FROM message WHERE kind IN (0, 15, 16, 17) GROUP BY kind"),
];

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn d10_videos_and_grids() {
    let folder = PathBuf::from(std::env::var_os("PEOPLE_INSPECT_FOLDER").expect("PEOPLE_INSPECT_FOLDER"));
    let database = folder.join("whatsapp_data.db");
    let key = Key::load_or_create(&folder.join("db.key.dpapi"), &[&database], ENTROPY).expect("the key");
    let store = Store::open(&database, key).expect("the store");
    let report = store
        .read(move |c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in LOOKS {
                out.push_str(&format!("== {title}\n"));
                let sql = sql.replace("{VIDEO}", VIDEO);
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