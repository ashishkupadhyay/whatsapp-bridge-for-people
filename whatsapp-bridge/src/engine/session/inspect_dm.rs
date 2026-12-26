//! Disappearing messages, step 1 (plan-09, after D2): what the store holds of Ashish's timer test, on a
//! copy of the app's store. Not run by `cargo test`: run it with `--ignored` and
//! `PEOPLE_INSPECT_FOLDER` as `inspect.rs` says. Counts, flags, kinds and times of day only (SEC-LOG-01).

use crate::engine::store::sql::rows;
use crate::engine::store::{Key, Store, StoreError};
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;
use std::path::PathBuf;

/// The app's: `ffi/account.rs`.
const ENTROPY: &[u8] = b"People.v1 engine";
/// The store's newest message.
const NEWEST: &str = "(SELECT max(ts_ms) FROM message)";
/// The group with the newest message.
const THEGROUP: &str = "(SELECT m.chat_id FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE c.kind = 1 ORDER BY m.ts_ms DESC LIMIT 1)";

const LOOKS: &[(&str, &str)] = &[
    ("the newest group's last 16: utc_sent utc_stored mine kind timer_h ts_source has_raw quoted", "SELECT printf('%s %s %d %d %d %d %d %d', strftime('%H:%M:%S', ts_ms / 1000, 'unixepoch'),
            strftime('%H:%M:%S', local_ts_ms / 1000, 'unixepoch'), sender_key = 0, kind, CASE WHEN expires_ms > 0 THEN (expires_ms - ts_ms) / 3600000 ELSE 0 END,
            ts_source, raw IS NOT NULL, quoted_wa_id IS NOT NULL)
        FROM message WHERE chat_id = THEGROUP ORDER BY ts_ms DESC LIMIT 16"),
    ("the newest group: kind timer_s members announce", "SELECT printf('%d %d %d %d', kind, ephemeral_expiry_s, (SELECT count(*) FROM member WHERE member.chat_id = chat.chat_id), announce) FROM chat WHERE chat_id = THEGROUP"),
    ("chats with messages in the store's last 3 hours: chat_kind timer_h own others own_with_timer others_with_timer", "SELECT printf('%d %d %d %d %d %d', c.kind, c.ephemeral_expiry_s / 3600,
            sum(m.sender_key = 0), sum(m.sender_key <> 0), sum(m.sender_key = 0 AND m.expires_ms > 0), sum(m.sender_key <> 0 AND m.expires_ms > 0))
        FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE m.ts_ms > NEWEST - 3 * 3600000 GROUP BY m.chat_id ORDER BY max(m.ts_ms) DESC"),
    ("messages with a timer, by day of sending: day chat_kind mine timer_h count", "SELECT printf('%s %d %d %d %d', date(m.ts_ms / 1000, 'unixepoch'), c.kind, m.sender_key = 0, (m.expires_ms - m.ts_ms) / 3600000, count(*))
        FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE m.expires_ms > 0 AND m.ts_ms > NEWEST - 30 * 86400000
        GROUP BY date(m.ts_ms / 1000, 'unixepoch'), c.kind, m.sender_key = 0, (m.expires_ms - m.ts_ms) / 3600000 ORDER BY min(m.ts_ms) DESC LIMIT 30"),
    ("chats with a timer of a day or a week: chat_kind timer_h utc_newest_message own_7d others_7d own_7d_with_timer others_7d_with_timer members", "SELECT printf('%d %d %s %d %d %d %d %d', c.kind, c.ephemeral_expiry_s / 3600,
            coalesce((SELECT strftime('%Y-%m-%d %H:%M', max(m.ts_ms) / 1000, 'unixepoch') FROM message AS m WHERE m.chat_id = c.chat_id), '-'),
            (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.sender_key = 0 AND m.ts_ms > NEWEST - 7 * 86400000),
            (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.sender_key <> 0 AND m.ts_ms > NEWEST - 7 * 86400000),
            (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.sender_key = 0 AND m.ts_ms > NEWEST - 7 * 86400000 AND m.expires_ms > 0),
            (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.sender_key <> 0 AND m.ts_ms > NEWEST - 7 * 86400000 AND m.expires_ms > 0),
            (SELECT count(*) FROM member WHERE member.chat_id = c.chat_id))
        FROM chat AS c WHERE c.ephemeral_expiry_s IN (86400, 604800)"),
    ("the user's messages with a timer, ever: chat_kind count newest_day", "SELECT printf('%d %d %s', c.kind, count(*), date(max(m.ts_ms) / 1000, 'unixepoch'))
        FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE m.expires_ms > 0 AND m.sender_key = 0 GROUP BY c.kind"),
    ("timer notices, ever: chat_kind mine day count", "SELECT printf('%d %d %s %d', c.kind, m.sender_key = 0, date(max(m.ts_ms) / 1000, 'unixepoch'), count(*))
        FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE m.kind = 16 AND json_extract(m.details, '$.type') = 'ephemeral' GROUP BY c.kind, m.sender_key = 0"),
    ("chats with a timer: chat_kind timer_h count", "SELECT printf('%d %d %d', kind, ephemeral_expiry_s / 3600, count(*)) FROM chat WHERE ephemeral_expiry_s > 0 GROUP BY kind, ephemeral_expiry_s"),
    ("schema: version", "SELECT printf('%d', user_version) FROM pragma_user_version"),
    ("messages with a timer, by state now: chat_kind mine ended keep_state count", "SELECT printf('%d %d %d %d %d', c.kind, m.sender_key = 0, m.expires_ms <= NOW, m.kept, count(*))
        FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE m.expires_ms > 0 AND m.deleted_for_me = 0
        GROUP BY c.kind, m.sender_key = 0, m.expires_ms <= NOW, m.kept"),
    ("ended ones by month of their end: month count with_file", "SELECT printf('%s %d %d', strftime('%Y-%m', expires_ms / 1000, 'unixepoch'), count(*),
            sum(EXISTS (SELECT 1 FROM media AS f WHERE f.msg_id = message.msg_id AND f.local_path IS NOT NULL)))
        FROM message WHERE expires_ms > 0 AND expires_ms <= NOW AND deleted_for_me = 0
        GROUP BY strftime('%Y-%m', expires_ms / 1000, 'unixepoch') ORDER BY min(expires_ms)"),
    ("keeps dropped by earlier versions, ever: day value", "SELECT printf('%s %d', day, value) FROM counter WHERE name = 'later_keep_in_chat' ORDER BY day"),
    ("the user's messages with a link in the store's last day: utc_sent kind chat_kind thumbnail_bytes detail_keys", "SELECT printf('%s %d %d %d %s', strftime('%H:%M:%S', m.ts_ms / 1000, 'unixepoch'), m.kind, c.kind,
            coalesce((SELECT length(t.jpeg) FROM thumbnail AS t WHERE t.msg_id = m.msg_id), 0),
            coalesce((SELECT group_concat(key) FROM json_each(m.details)), '-'))
        FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id
        WHERE m.sender_key = 0 AND m.ts_ms > NEWEST - 86400000 AND (m.text LIKE '%https://%' OR json_extract(m.details, '$.link') IS NOT NULL) ORDER BY m.ts_ms DESC LIMIT 20"),
    ("the same link sent before or after it, and when: utc_sent thumbnail_bytes same_host same_link", "SELECT printf('%s %d %d %d', strftime('%H:%M:%S', o.ts_ms / 1000, 'unixepoch'),
            coalesce((SELECT length(t.jpeg) FROM thumbnail AS t WHERE t.msg_id = o.msg_id), 0),
            substr(json_extract(o.details, '$.link'), 1, 30) = substr(json_extract(m.details, '$.link'), 1, 30), json_extract(o.details, '$.link') = json_extract(m.details, '$.link'))
        FROM message AS m JOIN message AS o ON o.msg_id <> m.msg_id AND json_extract(o.details, '$.link') IS NOT NULL
        WHERE m.sender_key = 0 AND strftime('%H:%M', m.ts_ms / 1000, 'unixepoch') = '12:41' AND m.ts_ms > NEWEST - 86400000 AND json_extract(m.details, '$.link') IS NOT NULL
        ORDER BY o.ts_ms DESC LIMIT 8"),
    ("the user's messages that waited 5 s or more in the store's last day: utc_written utc_server wait_s chat_kind kind", "SELECT printf('%s %s %d %d %d', strftime('%H:%M:%S', m.local_ts_ms / 1000, 'unixepoch'),
            strftime('%H:%M:%S', m.ts_ms / 1000, 'unixepoch'), (m.ts_ms - m.local_ts_ms) / 1000, c.kind, m.kind)
        FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id
        WHERE m.sender_key = 0 AND m.ts_ms > NEWEST - 86400000 AND m.ts_ms - m.local_ts_ms >= 5000 ORDER BY m.ts_ms DESC LIMIT 12"),
    ("counters of the last 2 days: day name value", "SELECT printf('%s %s %d', day, name, value) FROM counter WHERE day >= (SELECT max(day) FROM counter) - 1 ORDER BY day, name"),
];

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn dm_test() {
    let folder = PathBuf::from(std::env::var_os("PEOPLE_INSPECT_FOLDER").expect("PEOPLE_INSPECT_FOLDER"));
    let database = folder.join("whatsapp_data.db");
    let key = Key::load_or_create(&folder.join("db.key.dpapi"), &[&database], ENTROPY).expect("the key");
    let store = Store::open(&database, key).expect("the store");
    let now = crate::engine::ingest::now_ms().to_string();
    let report = store
        .read(move |c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in LOOKS {
                out.push_str(&format!("== {title}\n"));
                match rows::<Text, String>(c, &sql.replace("THEGROUP", THEGROUP).replace("NEWEST", NEWEST).replace("NOW", &now), &[]) {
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
