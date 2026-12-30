//! E1: the 30 Dec test of the d13 build. Why a deleted HD photo moved under "Today", what the slow
//! PC clock left in the store, and where the Archived row's 14 missing chats are (95 here, 109 on the
//! phone). From a copy of the app's store. Not run by `cargo test`: run it with `--ignored` and
//! `PEOPLE_INSPECT_FOLDER` as `inspect.rs` says. Numbers and kinds only (SEC-LOG-01).

use crate::engine::store::sql::rows;
use crate::engine::store::StoreError;
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;

/// The chat of the user's newest message deleted for everyone: the test group.
const CHAT: &str = "(SELECT chat_id FROM message WHERE sender_key = 0 AND revoked = 1 ORDER BY msg_id DESC LIMIT 1)";

const LOOKS: &[(&str, &str)] = &[
    (
        "the user's newest 14 deleted rows in the test group: id, WhatsApp's time, stored first, source, kind, ack, HD copy, details keys",
        "SELECT printf('id=%d ts=%s local=%s src=%d kind=%d ack=%d media=%d hd=%d keys=%s', m.msg_id,
             strftime('%m-%d %H:%M:%f', m.ts_ms / 1000.0, 'unixepoch'), strftime('%m-%d %H:%M:%f', m.local_ts_ms / 1000.0, 'unixepoch'),
             m.ts_source, m.kind, m.ack, (SELECT count(*) FROM media AS d WHERE d.msg_id = m.msg_id), coalesce((SELECT max(d.hd) FROM media AS d WHERE d.msg_id = m.msg_id), -1),
             coalesce((SELECT group_concat(key) FROM json_each(m.details) WHERE json_valid(m.details)), '-'))
         FROM message AS m WHERE m.chat_id = {CHAT} AND m.sender_key = 0 AND m.revoked = 1 ORDER BY m.msg_id DESC LIMIT 14",
    ),
    (
        "rows of the test group stored since 30 Dec 00:00 IST: id, sender is me, time, stored, source, kind, revoked",
        "SELECT printf('id=%d me=%d ts=%s local=%s src=%d kind=%d revoked=%d', msg_id, sender_key = 0,
             strftime('%m-%d %H:%M:%f', ts_ms / 1000.0, 'unixepoch'), strftime('%m-%d %H:%M:%f', local_ts_ms / 1000.0, 'unixepoch'), ts_source, kind, revoked)
         FROM message WHERE chat_id = {CHAT} AND local_ts_ms >= unixepoch('2026-12-29 18:30:00') * 1000 ORDER BY msg_id",
    ),
    (
        "the user's messages since 30 Dec 05:00 UTC, all chats: WhatsApp's time minus stored, in minutes; source; count",
        "SELECT printf('%d %d %d', (ts_ms - local_ts_ms) / 60000, ts_source, count(*)) FROM message
         WHERE sender_key = 0 AND local_ts_ms >= unixepoch('2026-12-30 05:00:00') * 1000 GROUP BY (ts_ms - local_ts_ms) / 60000, ts_source",
    ),
    (
        "others' messages since 30 Dec 05:00 UTC: WhatsApp's time minus stored, in minutes; count",
        "SELECT printf('%d %d', (ts_ms - local_ts_ms) / 60000, count(*)) FROM message
         WHERE sender_key <> 0 AND local_ts_ms >= unixepoch('2026-12-30 05:00:00') * 1000 GROUP BY (ts_ms - local_ts_ms) / 60000",
    ),
    (
        "chats by archived flag and folder: archived folder kind chats unread_or_marked no_messages",
        "SELECT printf('%d %d %d %d %d %d', archived, folder, kind, count(*), sum(unread > 0 OR marked_unread),
             sum(NOT EXISTS (SELECT 1 FROM message AS m WHERE m.chat_id = c.chat_id)))
         FROM chat AS c WHERE archived = 1 OR folder = 2 GROUP BY archived, folder, kind",
    ),
    (
        "archived, not in the Archived folder: folder deleted cleared merged unread_older unread marked count",
        "SELECT printf('%d %d %d %d %d %d %d %d', folder, deleted_ms > 0, cleared_before_ms > 0, chat_id IN (SELECT chat_id FROM merged_chat),
             unread_older > 0, unread > 0, marked_unread, count(*))
         FROM chat WHERE archived = 1 AND folder <> 2
         GROUP BY folder, deleted_ms > 0, cleared_before_ms > 0, chat_id IN (SELECT chat_id FROM merged_chat), unread_older > 0, unread > 0, marked_unread",
    ),
    (
        "Archived folder, not counted, something after the read point: newest's kind, sender is me, from others after the read point, muted, days old; count",
        "SELECT printf('%d %d %d %d %d %d', kind, mine, after, muted, days, count(*)) FROM (
             SELECT n.kind AS kind, n.sender_key = 0 AS mine,
                 (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.sender_key <> 0 AND m.kind NOT IN (0, 16) AND m.deleted_for_me = 0
                      AND (m.ts_ms, m.msg_id) > (c.read_ts_ms, c.read_msg_id)) AS after,
                 c.muted_until_ms <> 0 AS muted, (now - n.ts_ms) / 86400000 AS days
             FROM chat AS c JOIN message AS n ON n.msg_id = (SELECT m.msg_id FROM message AS m WHERE m.chat_id = c.chat_id AND m.deleted_for_me = 0 ORDER BY m.ts_ms DESC, m.msg_id DESC LIMIT 1),
                  (SELECT CAST(unixepoch('subsec') * 1000 AS INTEGER) AS now)
             WHERE c.folder = 2 AND c.unread = 0 AND c.marked_unread = 0 AND (c.read_ts_ms, c.read_msg_id) < (n.ts_ms, n.msg_id))
         GROUP BY kind, mine, after, muted, days",
    ),
    (
        "Archived folder, not counted: notices after the read point by chat kind, type, mine, days old; count",
        "SELECT printf('%d %s %d %d %d', c.kind, json_extract(m.details, '$.type'), m.sender_key = 0,
             (CAST(unixepoch('subsec') * 1000 AS INTEGER) - m.ts_ms) / 86400000, count(*))
         FROM chat AS c JOIN message AS m ON m.chat_id = c.chat_id
         WHERE c.folder = 2 AND c.unread = 0 AND c.marked_unread = 0 AND m.kind = 16 AND m.deleted_for_me = 0 AND json_valid(m.details)
             AND (m.ts_ms, m.msg_id) > (c.read_ts_ms, c.read_msg_id)
         GROUP BY c.kind, json_extract(m.details, '$.type'), m.sender_key = 0, (CAST(unixepoch('subsec') * 1000 AS INTEGER) - m.ts_ms) / 86400000",
    ),
    (
        "All chats: missed calls from others after the read point, counted or not; chats",
        "SELECT printf('%d %d %d', c.folder, c.unread > 0 OR c.marked_unread, count(DISTINCT c.chat_id))
         FROM chat AS c JOIN message AS m ON m.chat_id = c.chat_id
         WHERE m.kind = 16 AND m.sender_key <> 0 AND json_valid(m.details) AND lower(json_extract(m.details, '$.type')) GLOB 'call_*'
             AND (m.ts_ms, m.msg_id) > (c.read_ts_ms, c.read_msg_id)
         GROUP BY c.folder, c.unread > 0 OR c.marked_unread",
    ),
    (
        "Archived folder, the 7 without messages: kind, unread_older, last_phone_ts set, history complete; count",
        "SELECT printf('%d %d %d %d %d', kind, unread_older, last_phone_ts_ms > 0, history_complete, count(*)) FROM chat AS c
         WHERE folder = 2 AND NOT EXISTS (SELECT 1 FROM message AS m WHERE m.chat_id = c.chat_id) GROUP BY kind, unread_older, last_phone_ts_ms > 0, history_complete",
    ),
    (
        "Archived folder, counted only by the phone's history count: unread_older; messages from others after the read point; count",
        "SELECT printf('%d %d %d', older, after, count(*)) FROM (
             SELECT c.unread_older AS older,
                 (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.sender_key <> 0 AND m.kind NOT IN (0, 16) AND m.deleted_for_me = 0
                      AND (m.ts_ms, m.msg_id) > (c.read_ts_ms, c.read_msg_id)) AS after
             FROM chat AS c WHERE c.folder = 2 AND c.unread_older > 0 AND c.unread = c.unread_older)
         GROUP BY older, after",
    ),
    (
        "Archived folder, counted: unread_from_history_only after_read_only both marked_only muted",
        "SELECT printf('%d %d %d %d %d', sum(unread_older > 0 AND unread = unread_older), sum(unread_older = 0 AND unread > 0),
             sum(unread_older > 0 AND unread > unread_older), sum(unread = 0 AND marked_unread), sum(muted_until_ms <> 0))
         FROM chat WHERE folder = 2 AND (unread > 0 OR marked_unread = 1)",
    ),
    (
        "Archived folder, not counted: person_chats groups lists; of the person chats: business_name, lid_only, pn_only, both",
        "SELECT printf('%d %d %d; %d %d %d %d', sum(c.kind = 0), sum(c.kind = 1), sum(c.kind = 2), sum(p.verified_name IS NOT NULL),
             sum(p.lid IS NOT NULL AND p.pn IS NULL), sum(p.lid IS NULL AND p.pn IS NOT NULL), sum(p.lid IS NOT NULL AND p.pn IS NOT NULL))
         FROM chat AS c LEFT JOIN person AS p ON p.person_id = c.person_id WHERE c.folder = 2 AND c.unread = 0 AND c.marked_unread = 0",
    ),
    (
        "Archived folder, not counted: newest_from_others newest_mine newest_call_or_notice no_message; read point at or past the newest",
        "SELECT printf('%d %d %d %d; %d', sum(n.kind IS NOT NULL AND n.kind NOT IN (0, 16) AND n.sender_key <> 0), sum(n.kind IS NOT NULL AND n.kind NOT IN (0, 16) AND n.sender_key = 0),
             sum(n.kind IN (0, 16)), sum(n.kind IS NULL), sum(n.kind IS NOT NULL AND (c.read_ts_ms, c.read_msg_id) >= (n.ts_ms, n.msg_id)))
         FROM chat AS c LEFT JOIN message AS n ON n.msg_id = (SELECT m.msg_id FROM message AS m WHERE m.chat_id = c.chat_id AND m.deleted_for_me = 0 ORDER BY m.ts_ms DESC, m.msg_id DESC LIMIT 1)
         WHERE c.folder = 2 AND c.unread = 0 AND c.marked_unread = 0",
    ),
    (
        "Archived folder, not counted, newest from others: its age in days 0-2 3-7 8-30 31-365 older; received live",
        "SELECT printf('%d %d %d %d %d; %d', sum(now - n.ts_ms <= 2 * 86400000), sum(now - n.ts_ms > 2 * 86400000 AND now - n.ts_ms <= 7 * 86400000),
             sum(now - n.ts_ms > 7 * 86400000 AND now - n.ts_ms <= 30 * 86400000), sum(now - n.ts_ms > 30 * 86400000 AND now - n.ts_ms <= 365 * 86400000),
             sum(now - n.ts_ms > 365 * 86400000), sum(n.ts_source = 0 AND n.local_ts_ms - n.ts_ms < 600000))
         FROM chat AS c JOIN message AS n ON n.msg_id = (SELECT m.msg_id FROM message AS m WHERE m.chat_id = c.chat_id AND m.deleted_for_me = 0 AND m.kind NOT IN (0, 16) ORDER BY m.ts_ms DESC, m.msg_id DESC LIMIT 1),
              (SELECT CAST(unixepoch('subsec') * 1000 AS INTEGER) AS now)
         WHERE c.folder = 2 AND c.unread = 0 AND c.marked_unread = 0 AND n.sender_key <> 0",
    ),
    (
        "two chats for one person's two IDs (a LID-only person and a number-only person with the same name), archived on either side",
        "SELECT printf('%d', count(*)) FROM chat AS a JOIN person AS pa ON pa.person_id = a.person_id
         JOIN person AS pb ON pb.person_id <> pa.person_id AND coalesce(pb.saved_name, pb.verified_name, pb.push_name) = coalesce(pa.saved_name, pa.verified_name, pa.push_name)
         JOIN chat AS b ON b.person_id = pb.person_id
         WHERE pa.lid IS NOT NULL AND pa.pn IS NULL AND pb.pn IS NOT NULL AND pb.lid IS NULL AND (a.folder = 2 OR b.folder = 2)",
    ),
    ("merged chats and people", "SELECT printf('%d %d', (SELECT count(*) FROM merged_chat), (SELECT count(*) FROM merged_person))"),
    ("history pieces not stored yet", "SELECT printf('%d', count(*)) FROM history_chunk"),
    (
        "counters about archiving, unread and reading, last 3 days",
        "SELECT printf('day-%d %s %d', day - (SELECT max(day) FROM counter), name, value) FROM counter WHERE day >= (SELECT max(day) FROM counter) - 2
             AND (name LIKE '%archiv%' OR name LIKE '%unread%' OR name LIKE '%read%' OR name LIKE '%delete%' OR name LIKE '%revok%') ORDER BY day, name",
    ),
];

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn e1_test_of_30_dec() {
    let store = super::inspect::open_copy();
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

/// How long the look that picks what a notification is for takes on the real store (the notification
/// doc's measured times): the newest 50 messages from others and 20 reactions, as one burst, 20 times.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn e1_notification_look_time() {
    use crate::engine::batch::Arrived;
    use diesel::sql_types::BigInt;
    let store = super::inspect::open_copy();
    let report = store
        .read(move |c: &mut SqliteConnection| {
            let messages = rows::<BigInt, i64>(c, "SELECT msg_id FROM message WHERE sender_key <> 0 ORDER BY msg_id DESC LIMIT 50", &[])?;
            let reactions = rows::<(BigInt, BigInt), (i64, i64)>(c, "SELECT msg_id, sender_key FROM reaction ORDER BY ts_ms DESC LIMIT 20", &[])?;
            let mut arrived: Vec<Arrived> = messages.into_iter().map(Arrived::Message).collect();
            arrived.extend(reactions.into_iter().map(|(msg, sender)| Arrived::Reaction { msg, sender }));
            let now = crate::engine::ingest::now_ms();
            let mut times = Vec::new();
            let mut found = 0;
            for _ in 0..20 {
                let start = std::time::Instant::now();
                found = crate::engine::query::incoming::notifiable(c, &arrived, now)?.len();
                times.push(start.elapsed().as_micros());
            }
            times.sort_unstable();
            Ok::<_, StoreError>(format!("arrived {} found {found}; microseconds: fastest {} median {} slowest {}", arrived.len(), times[0], times[10], times[19]))
        })
        .await
        .expect("read");
    println!("{report}");
    store.close().await;
}

/// One arrival, as a single live message makes it: the usual case.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn e1_notification_look_time_one() {
    use crate::engine::batch::Arrived;
    use diesel::sql_types::BigInt;
    let store = super::inspect::open_copy();
    let report = store
        .read(move |c: &mut SqliteConnection| {
            let newest = rows::<BigInt, i64>(c, "SELECT msg_id FROM message WHERE sender_key <> 0 ORDER BY msg_id DESC LIMIT 1", &[])?;
            let arrived: Vec<Arrived> = newest.into_iter().map(Arrived::Message).collect();
            let now = crate::engine::ingest::now_ms();
            let mut times = Vec::new();
            for _ in 0..20 {
                let start = std::time::Instant::now();
                crate::engine::query::incoming::notifiable(c, &arrived, now)?;
                times.push(start.elapsed().as_micros());
            }
            times.sort_unstable();
            Ok::<_, StoreError>(format!("microseconds: fastest {} median {} slowest {}", times[0], times[10], times[19]))
        })
        .await
        .expect("read");
    println!("{report}");
    store.close().await;
}
