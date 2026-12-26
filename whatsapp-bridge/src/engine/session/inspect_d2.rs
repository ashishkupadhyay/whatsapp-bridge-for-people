//! The D2 test's questions, on a copy of the app's store (plan-09 D2): how large the pictures of the
//! newest link cards are, whether disappearing messages and "Keep" came, a queued message's times,
//! albums and the archived count. Not run by `cargo test`: run it with `--ignored` and
//! `PEOPLE_INSPECT_FOLDER` as `inspect.rs` says. Counts, flags, sizes and minutes only (SEC-LOG-01).

use crate::engine::store::sql::rows;
use crate::engine::store::{Key, Store, StoreError};
use diesel::Queryable;
use diesel::sql_types::{BigInt, Binary, Nullable, Text};
use diesel::sqlite::SqliteConnection;
use std::path::PathBuf;

/// The app's: `ffi/account.rs`.
const ENTROPY: &[u8] = b"People.v1 engine";
/// The last two days, in the store's own milliseconds.
const RECENT: &str = "(SELECT max(ts_ms) FROM message) - 2 * 86400000";

const LOOKS: &[(&str, &str)] = &[
    ("schema version", "SELECT printf('%d', user_version) FROM pragma_user_version"),
    ("timer messages, 2 days: chat_kind mine kind hours_left_from_sent count", "SELECT printf('%d %d %d %d %d', c.kind, m.sender_key = 0, m.kind, (m.expires_ms - m.ts_ms) / 3600000, count(*))
        FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE m.expires_ms > 0 AND m.ts_ms > RECENT GROUP BY c.kind, m.sender_key = 0, m.kind, (m.expires_ms - m.ts_ms) / 3600000"),
    ("groups with a timer now: hours count", "SELECT printf('%d %d', ephemeral_expiry_s / 3600, count(*)) FROM chat WHERE ephemeral_expiry_s > 0 GROUP BY ephemeral_expiry_s / 3600"),
    ("timer notices, 2 days: type count", "SELECT printf('%s %d', coalesce(json_extract(details, '$.type'), '-'), count(*)) FROM message WHERE kind = 16 AND ts_ms > RECENT AND (json_extract(details, '$.type') LIKE '%ephemeral%' OR json_extract(details, '$.type') LIKE '%timer%' OR json_extract(details, '$.type') LIKE '%disappear%') GROUP BY json_extract(details, '$.type')"),
    ("keep and album counters, all days: name total", "SELECT printf('%s %d', name, sum(value)) FROM counter WHERE name IN ('later_keep_in_chat', 'album_headers', 'got_timer') GROUP BY name"),
    ("keep and album counters by day from newest: day name value", "SELECT printf('%d %s %d', day - (SELECT max(day) FROM counter), name, value) FROM counter WHERE name IN ('later_keep_in_chat', 'album_headers') AND day >= (SELECT max(day) FROM counter) - 1"),
    ("own messages, 2 days: kind ack ts_source stored_minus_sent_s count", "SELECT printf('%d %d %d %d %d', kind, ack, ts_source, (local_ts_ms - ts_ms) / 1000, count(*))
        FROM message WHERE sender_key = 0 AND ts_ms > RECENT GROUP BY kind, ack, ts_source, (local_ts_ms - ts_ms) / 1000 ORDER BY (local_ts_ms - ts_ms) / 1000"),
    ("own messages, 2 days, newest 12: kind ack ts_source stored_minus_sent_s sent_minute_of_hour stored_minute_of_hour", "SELECT printf('%d %d %d %d %d %d', kind, ack, ts_source, (local_ts_ms - ts_ms) / 1000, (ts_ms / 60000) % 60, (local_ts_ms / 60000) % 60)
        FROM message WHERE sender_key = 0 AND ts_ms > RECENT ORDER BY ts_ms DESC LIMIT 12"),
    ("outbox now: kind attempts", "SELECT printf('%d %d', kind, attempts) FROM outbox"),
    ("albums, 2 days: mine photos videos newest_kind_in_list", "SELECT printf('%d %d %d %d', min(m.sender_key = 0), sum(m.kind = 2), sum(m.kind = 3), coalesce((SELECT l.kind FROM chat AS c JOIN message AS l ON l.msg_id = c.last_msg_id WHERE c.chat_id = m.chat_id), -1))
        FROM message AS m WHERE m.ts_ms > RECENT AND json_extract(m.details, '$.album') IS NOT NULL GROUP BY m.chat_id, json_extract(m.details, '$.album')"),
    ("photos and videos, 2 days, not in an album: mine kind count", "SELECT printf('%d %d %d', sender_key = 0, kind, count(*)) FROM message WHERE ts_ms > RECENT AND kind IN (2, 3) AND json_extract(details, '$.album') IS NULL GROUP BY sender_key = 0, kind"),
    ("folders: folder archived kind count", "SELECT printf('%d %d %d %d', folder, archived, kind, count(*)) FROM chat GROUP BY folder, archived, kind"),
    ("archived, by what they hold: kind has_messages has_shown_last not_member deleted count", "SELECT printf('%d %d %d %d %d %d', c.kind, EXISTS (SELECT 1 FROM message AS m WHERE m.chat_id = c.chat_id), c.last_msg_id IS NOT NULL, coalesce(c.not_member, 0), c.deleted_ms > 0, count(*))
        FROM chat AS c WHERE c.archived <> 0 GROUP BY c.kind, EXISTS (SELECT 1 FROM message AS m WHERE m.chat_id = c.chat_id), c.last_msg_id IS NOT NULL, coalesce(c.not_member, 0), c.deleted_ms > 0"),
    ("all notice types, 2 days: type count", "SELECT printf('%s %d', coalesce(json_extract(details, '$.type'), '-'), count(*)) FROM message WHERE kind = 16 AND ts_ms > RECENT GROUP BY json_extract(details, '$.type')"),
    ("own messages People queued (stored over 20 s before or after their time): ack ts_source stored_minus_sent_s sent_min stored_min", "SELECT printf('%d %d %d %d %d', ack, ts_source, (local_ts_ms - ts_ms) / 1000, (ts_ms / 60000) % 60, (local_ts_ms / 60000) % 60)
        FROM message WHERE sender_key = 0 AND kind = 1 AND abs(local_ts_ms - ts_ms) > 20000 AND ts_ms > RECENT ORDER BY ts_ms DESC LIMIT 12"),
    ("archived on the phone but not in the store: chats whose newest message is gone: kind archived folder last_ts_set count", "SELECT printf('%d %d %d %d %d', kind, archived, folder, last_ts_ms > 0, count(*)) FROM chat WHERE archived <> 0 AND last_msg_id IS NULL GROUP BY kind, archived, folder, last_ts_ms > 0"),
    ("groups by newest message, 6 newest: timer_hours minutes_before_store_newest own_2d own_2d_with_timer own_texts_2d own_photos_2d quote_of_own", "SELECT printf('%d %d %d %d %d %d %d', c.ephemeral_expiry_s / 3600,
            ((SELECT max(ts_ms) FROM message) - (SELECT max(m.ts_ms) FROM message AS m WHERE m.chat_id = c.chat_id)) / 60000,
            (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.sender_key = 0 AND m.ts_ms > RECENT),
            (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.sender_key = 0 AND m.ts_ms > RECENT AND m.expires_ms > 0),
            (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.sender_key = 0 AND m.ts_ms > RECENT AND m.kind = 1),
            (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.sender_key = 0 AND m.ts_ms > RECENT AND m.kind = 2),
            (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.sender_key = 0 AND m.ts_ms > RECENT AND m.quoted_sender_key = 0))
        FROM chat AS c WHERE c.kind = 1 ORDER BY (SELECT max(m.ts_ms) FROM message AS m WHERE m.chat_id = c.chat_id) DESC LIMIT 6"),
    ("counters of the newest day, all names: name value", "SELECT printf('%s %d', name, value) FROM counter WHERE day = (SELECT max(day) FROM counter) ORDER BY name"),
    ("chats that are archived but shown in no folder: kind count", "SELECT printf('%d %d', kind, count(*)) FROM chat WHERE archived <> 0 AND folder <> 2 GROUP BY kind"),
    ("chats in no folder with archived history: kind has_messages deleted count", "SELECT printf('%d %d %d %d', c.kind, EXISTS (SELECT 1 FROM message AS m WHERE m.chat_id = c.chat_id), c.deleted_ms > 0, count(*)) FROM chat AS c WHERE c.folder = 0 AND c.archived = 0 AND EXISTS (SELECT 1 FROM message AS m WHERE m.chat_id = c.chat_id) GROUP BY c.kind, c.deleted_ms > 0"),
];
/// A newest link card: whose, which of two sites (a flag, not the address), its small picture's
/// bytes and sides, and its larger preview's sides and state.
#[derive(Queryable)]
struct Card {
    mine: i64,
    age_min: i64,
    site: String,
    jpeg: Option<Vec<u8>>,
    preview: Option<String>,
}
type CardColumns = (BigInt, BigInt, Text, Nullable<Binary>, Nullable<Text>);

const CARDS: &str = "SELECT m.sender_key = 0, ((SELECT max(ts_ms) FROM message) - m.ts_ms) / 60000,
        CASE WHEN json_extract(m.details, '$.link') LIKE '%instagram.%' THEN 'instagram' WHEN json_extract(m.details, '$.link') LIKE '%x.com%' OR json_extract(m.details, '$.link') LIKE '%twitter.%' THEN 'x'
             WHEN json_extract(m.details, '$.link') LIKE '%github.%' THEN 'github' ELSE 'other' END,
        t.jpeg,
        CASE WHEN v.msg_id IS NULL THEN NULL ELSE printf('%d %d %d %d', coalesce(v.width, -1), coalesce(v.height, -1), v.state, length(v.direct_path) > 0) END
    FROM message AS m LEFT JOIN thumbnail AS t ON t.msg_id = m.msg_id LEFT JOIN preview AS v ON v.msg_id = m.msg_id
    WHERE m.kind = 1 AND json_extract(m.details, '$.link') IS NOT NULL ORDER BY m.ts_ms DESC LIMIT 16";

/// A JPEG's sides from its frame header, as `People.Core/Engine/JpegSize.cs` reads them.
fn sides(jpeg: &[u8]) -> Option<(u32, u32)> {
    if jpeg.len() < 4 || jpeg[0] != 0xFF || jpeg[1] != 0xD8 {
        return None;
    }
    let mut at = 2;
    while at + 4 <= jpeg.len() {
        if jpeg[at] != 0xFF {
            return None;
        }
        let marker = jpeg[at + 1];
        if marker == 0xFF {
            at += 1;
            continue;
        }
        if marker == 0xD8 || marker == 0x01 || (0xD0..=0xD7).contains(&marker) {
            at += 2;
            continue;
        }
        let len = usize::from(jpeg[at + 2]) << 8 | usize::from(jpeg[at + 3]);
        if matches!(marker, 0xC0..=0xCF) && !matches!(marker, 0xC4 | 0xC8 | 0xCC) {
            let h = u32::from(*jpeg.get(at + 5)?) << 8 | u32::from(*jpeg.get(at + 6)?);
            let w = u32::from(*jpeg.get(at + 7)?) << 8 | u32::from(*jpeg.get(at + 8)?);
            return Some((w, h));
        }
        at += 2 + len;
    }
    None
}

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn d2_test() {
    let folder = PathBuf::from(std::env::var_os("PEOPLE_INSPECT_FOLDER").expect("PEOPLE_INSPECT_FOLDER"));
    let database = folder.join("whatsapp_data.db");
    let key = Key::load_or_create(&folder.join("db.key.dpapi"), &[&database], ENTROPY).expect("the key");
    let store = Store::open(&database, key).expect("the store");
    let report = store
        .read(|c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in LOOKS {
                out.push_str(&format!("== {title}\n"));
                match rows::<Text, String>(c, &sql.replace("RECENT", RECENT), &[]) {
                    Ok(lines) => lines.iter().for_each(|line| out.push_str(&format!("{line}\n"))),
                    Err(error) => out.push_str(&format!("(failed: {error:?})\n")),
                }
            }
            out.push_str("== newest link cards: mine age_min site small_bytes small_w small_h | preview w h state uploaded\n");
            match rows::<CardColumns, Card>(c, CARDS, &[]) {
                Ok(cards) => {
                    for card in cards {
                        let (bytes, (w, h)) = match card.jpeg.as_deref() {
                            Some(jpeg) => (jpeg.len(), sides(jpeg).unwrap_or((0, 0))),
                            None => (0, (0, 0)),
                        };
                        let preview = card.preview.unwrap_or_else(|| "none".into());
                        out.push_str(&format!("{} {} {} {bytes} {w} {h} | {preview}\n", card.mine, card.age_min, card.site));
                    }
                }
                Err(error) => out.push_str(&format!("(failed: {error:?})\n")),
            }
            Ok::<_, StoreError>(out)
        })
        .await
        .expect("read");
    println!("{report}");
    store.close().await;
}
