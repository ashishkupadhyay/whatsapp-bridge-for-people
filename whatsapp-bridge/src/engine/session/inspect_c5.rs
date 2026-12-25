//! C5 test (25 Dec): where the Meta AI messages of 14:00 to 14:07 UTC went, what else never became a
//! message, and why archived chats the phone counts as unread aren't counted here. Runs like
//! `inspect.rs`, on a copy of the store. Counts, kinds, ID suffixes and ages only (SEC-LOG-01).

use super::inspect::open_copy;
use crate::engine::store::StoreError;
use crate::engine::store::sql::rows;
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;

/// The chat's ID kinds ("@s.whatsapp.net", "@lid", "@bot").
const SUFFIXES: &str = "CASE c.kind WHEN 0 THEN (SELECT group_concat(substr(j.jid, instr(j.jid, '@')), '+') FROM person_jid AS j WHERE j.person_id = c.person_id)
    ELSE substr(c.jid, instr(c.jid, '@')) END";
/// Meta AI's chat under its number, or a bot's under its own ID.
const IS_BOT: &str = "(c.kind = 0 AND EXISTS (SELECT 1 FROM person_jid AS j WHERE j.person_id = c.person_id AND (j.jid LIKE '13135550002@%' OR j.jid LIKE '%@bot')))";
const IS_BOT_ID: &str = "(c.kind = 0 AND EXISTS (SELECT 1 FROM person_jid AS j WHERE j.person_id = c.person_id AND j.jid LIKE '%@bot'))";
const FROM: &str = "unixepoch('2026-12-25 13:55:00') * 1000";
const TO: &str = "unixepoch('2026-12-25 14:10:00') * 1000";
const NOW: &str = "CAST(unixepoch() * 1000 AS INTEGER)";

/// Counts the rows of `rest` by the words `key` makes of each.
fn grouped(key: &str, rest: &str) -> String {
    format!("SELECT printf('%s %d', k, count(*)) FROM (SELECT printf({key}) AS k {rest}) GROUP BY k ORDER BY count(*) DESC LIMIT 60")
}

fn looks() -> Vec<(&'static str, String)> {
    let messages = "FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id";
    let window = |column: &str| format!("{messages} WHERE m.{column} BETWEEN {FROM} AND {TO}");
    let newest_other = "FROM chat AS c JOIN message AS m ON m.msg_id = (SELECT n.msg_id FROM message AS n WHERE n.chat_id = c.chat_id AND n.sender_key <> 0 AND n.kind <> 0 ORDER BY n.ts_ms DESC, n.msg_id DESC LIMIT 1)";
    let not_counted = "c.folder = 2 AND c.unread = 0 AND NOT c.marked_unread";
    vec![
        ("counters today: name value", "SELECT printf('%s %d', name, value) FROM counter WHERE day = (SELECT max(day) FROM counter) ORDER BY name".into()),
        (
            "stored on this PC 13:55-14:10: chat_kind suffixes bot folder mine kind ts_source edited age_days",
            grouped(&format!("'%d %s %d %d %d %d %d %d %d', c.kind, {SUFFIXES}, {IS_BOT}, c.folder, m.sender_key = 0, m.kind, m.ts_source, m.edited_ts_ms > 0, ({NOW} - m.ts_ms) / 86400000"), &window("local_ts_ms")),
        ),
        (
            "sent 13:55-14:10 (WhatsApp's time): chat_kind suffixes bot folder mine kind",
            grouped(&format!("'%d %s %d %d %d %d', c.kind, {SUFFIXES}, {IS_BOT}, c.folder, m.sender_key = 0, m.kind"), &window("ts_ms")),
        ),
        (
            "edited 13:55-14:10: chat_kind suffixes bot mine kind",
            grouped(&format!("'%d %s %d %d %d', c.kind, {SUFFIXES}, {IS_BOT}, m.sender_key = 0, m.kind"), &window("edited_ts_ms")),
        ),
        (
            "the @bot chat: minutes_ago mine kind ts_source edited fields text_len has_raw quoted",
            format!(
                "SELECT printf('%d %d %d %d %d %s %d %d %d', ({NOW} - m.ts_ms) / 60000, m.sender_key = 0, m.kind, m.ts_source, m.edited_ts_ms > 0,
                    coalesce(json_extract(m.details, '$.fields'), '-'), length(coalesce(m.text, m.caption, '')), m.raw IS NOT NULL, m.quoted_wa_id IS NOT NULL)
                 {messages} WHERE {IS_BOT_ID} ORDER BY m.ts_ms"
            ),
        ),
        (
            "Meta AI under its number: month mine kind fields edited",
            grouped(
                &format!("'%s %d %d %s %d', strftime('%Y-%m', m.ts_ms / 1000, 'unixepoch'), m.sender_key = 0, m.kind, coalesce(json_extract(m.details, '$.fields'), '-'), m.edited_ts_ms > 0"),
                &format!("{messages} WHERE {IS_BOT} AND NOT {IS_BOT_ID}"),
            ),
        ),
        (
            "can't show (17), waiting for a copy (18), not here (0): kind folder mine after_read",
            grouped("'%d %d %d %d', m.kind, c.folder, m.sender_key = 0, (m.ts_ms, m.msg_id) > (c.read_ts_ms, c.read_msg_id)", &format!("{messages} WHERE m.kind IN (0, 17, 18)")),
        ),
        ("can't show (17) by fields", grouped("'%s', coalesce(json_extract(details, '$.fields'), '-')", "FROM message WHERE kind = 17")),
        // The archived count (phone 112, People 97).
        ("archived: total counted marked", "SELECT printf('%d %d %d', count(*), sum(unread > 0 OR marked_unread), sum(marked_unread)) FROM chat WHERE folder = 2".into()),
        (
            "archived, not counted, newest row by someone else: kind after_read after_19nov",
            grouped(
                "'%d %d %d', m.kind, (m.ts_ms, m.msg_id) > (c.read_ts_ms, c.read_msg_id), m.ts_ms >= unixepoch('2026-11-19') * 1000",
                &format!("{newest_other} WHERE {not_counted}"),
            ),
        ),
        (
            "archived, not counted, others' newest after mine: read place",
            grouped(
                "'%s', CASE WHEN c.read_ts_ms = 0 THEN 'none' WHEN (c.read_ts_ms, c.read_msg_id) >= (m.ts_ms, m.msg_id) THEN 'at_or_after_theirs' ELSE 'before_theirs' END",
                &format!(
                    "{newest_other} WHERE {not_counted} AND m.kind <> 16
                       AND m.ts_ms > coalesce((SELECT max(ts_ms) FROM message WHERE chat_id = c.chat_id AND sender_key = 0 AND kind NOT IN (0, 16)), 0)"
                ),
            ),
        ),
        (
            "archived, not counted: read place source (equals phone newest, equals newest row, other)",
            grouped(
                "'%s', CASE WHEN c.read_ts_ms = 0 THEN 'none' WHEN c.read_ts_ms = c.last_phone_ts_ms THEN 'phone_newest'
                    WHEN c.read_msg_id = (SELECT x.msg_id FROM message AS x WHERE x.chat_id = c.chat_id AND x.kind <> 0 ORDER BY x.ts_ms DESC, x.msg_id DESC LIMIT 1) THEN 'newest_row' ELSE 'other' END",
                &format!("FROM chat AS c WHERE {not_counted}"),
            ),
        ),
        (
            "archived, not counted, phone's newest newer than our newest row: kind_of_chat",
            grouped(
                "'%d', c.kind",
                &format!("FROM chat AS c WHERE {not_counted} AND c.last_phone_ts_ms > coalesce((SELECT max(ts_ms) FROM message WHERE chat_id = c.chat_id AND kind <> 0), 0)"),
            ),
        ),
        (
            "archived, counted: history_unread newest_other_kind",
            grouped(
                "'%d %d', c.unread_older > 0, coalesce((SELECT n.kind FROM message AS n WHERE n.chat_id = c.chat_id AND n.sender_key <> 0 AND n.kind <> 0 ORDER BY n.ts_ms DESC LIMIT 1), -1)",
                "FROM chat AS c WHERE c.folder = 2 AND (c.unread > 0 OR c.marked_unread)",
            ),
        ),
        // Empty list lines (B): what is newest in chats with no line.
        (
            "list rows without a line: folder kind newest_kind newest_type mine",
            grouped(
                "'%d %d %d %s %d', c.folder, c.kind, coalesce(n.kind, -1), coalesce(json_extract(n.details, '$.type'), '-'), coalesce(n.sender_key = 0, -1)",
                "FROM chat AS c LEFT JOIN message AS n ON n.msg_id = (SELECT x.msg_id FROM message AS x WHERE x.chat_id = c.chat_id AND x.kind <> 0 ORDER BY x.ts_ms DESC, x.msg_id DESC LIMIT 1)
                 WHERE c.folder IN (1, 2) AND c.last_msg_id IS NULL",
            ),
        ),
        (
            "list rows with a line whose newest row is a hidden notice: folder type mine",
            grouped(
                "'%d %s %d', c.folder, json_extract(n.details, '$.type'), n.sender_key = 0",
                "FROM chat AS c JOIN message AS n ON n.msg_id = (SELECT x.msg_id FROM message AS x WHERE x.chat_id = c.chat_id AND x.kind <> 0 ORDER BY x.ts_ms DESC, x.msg_id DESC LIMIT 1)
                 WHERE c.folder IN (1, 2) AND c.last_msg_id IS NOT NULL AND n.kind = 16 AND n.msg_id <> c.last_msg_id",
            ),
        ),
        (
            "list rows without a line: last_ts from (phone newest, notice, none)",
            grouped(
                "'%s', CASE WHEN c.last_ts_ms = 0 THEN 'none' WHEN c.last_ts_ms = c.last_phone_ts_ms THEN 'phone_newest' ELSE 'notice' END",
                "FROM chat AS c WHERE c.folder IN (1, 2) AND c.last_msg_id IS NULL",
            ),
        ),
    ]
}

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c5() {
    let store = open_copy();
    let looks = looks();
    let report = store
        .read(move |c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in &looks {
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

/// The archived chats whose phone's newest is newer than anything here (C5: 14 of them), and the
/// @bot chat. Numbers only, printed.
fn suspects() -> Vec<(&'static str, String)> {
    let newer = "c.folder = 2 AND c.unread = 0 AND NOT c.marked_unread
        AND c.last_phone_ts_ms > coalesce((SELECT max(ts_ms) FROM message WHERE chat_id = c.chat_id AND kind <> 0), 0)";
    vec![
        (
            "phone newer: kind unread_older complete read_src rows phone_newest_after_19nov phone_ahead_days newest_here_kind",
            grouped(
                "'%d %d %d %s %d %d %d %d', c.kind, c.unread_older, c.history_complete,
                    CASE WHEN c.read_ts_ms = 0 THEN 'none' WHEN c.read_msg_id = (SELECT x.msg_id FROM message AS x WHERE x.chat_id = c.chat_id AND x.kind <> 0 ORDER BY x.ts_ms DESC, x.msg_id DESC LIMIT 1) THEN 'newest_row' ELSE 'other' END,
                    min((SELECT count(*) FROM message AS x WHERE x.chat_id = c.chat_id AND x.kind <> 0), 9),
                    c.last_phone_ts_ms >= unixepoch('2026-11-19') * 1000,
                    (c.last_phone_ts_ms - coalesce((SELECT max(ts_ms) FROM message WHERE chat_id = c.chat_id AND kind <> 0), 0)) / 86400000,
                    coalesce((SELECT x.kind FROM message AS x WHERE x.chat_id = c.chat_id AND x.kind <> 0 ORDER BY x.ts_ms DESC LIMIT 1), -1)",
                &format!("FROM chat AS c WHERE {newer}"),
            ),
        ),
        (
            "all chats, phone newer than here: folder counted",
            grouped(
                "'%d %d', c.folder, c.unread > 0 OR c.marked_unread",
                "FROM chat AS c WHERE c.folder IN (1, 2) AND c.last_phone_ts_ms > coalesce((SELECT max(ts_ms) FROM message WHERE chat_id = c.chat_id AND kind <> 0), 0) + 1000",
            ),
        ),
        (
            "bot people: suffixes saved verified push verified_level",
            "SELECT printf('%s %d %d %d %d', (SELECT group_concat(substr(j.jid, instr(j.jid, '@')), '+') FROM person_jid AS j WHERE j.person_id = p.person_id),
                p.saved_name IS NOT NULL, p.verified_name IS NOT NULL, p.push_name IS NOT NULL, p.verified_level)
             FROM person AS p WHERE EXISTS (SELECT 1 FROM person_jid AS j WHERE j.person_id = p.person_id AND (j.jid LIKE '13135550002@%' OR j.jid LIKE '%@bot'))".into(),
        ),
    ]
}

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c5_suspects() {
    let store = open_copy();
    let looks = suspects();
    // The names go to a file of the user's only, never to the output (SEC-LOG-01).
    let names_file = std::env::var_os("PEOPLE_NAMES_FILE").map(std::path::PathBuf::from);
    let report = store
        .read(move |c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in &looks {
                out.push_str(&format!("== {title}\n"));
                match rows::<Text, String>(c, sql, &[]) {
                    Ok(lines) => lines.iter().for_each(|line| out.push_str(&format!("{line}\n"))),
                    Err(error) => out.push_str(&format!("(failed: {error:?})\n")),
                }
            }
            if let Some(file) = names_file {
                let names = rows::<Text, String>(
                    c,
                    "SELECT printf('%s | newest here %s | phone newest %s', coalesce(c.title, p.saved_name, p.verified_name, p.push_name, p.pn, '-'),
                        coalesce((SELECT date(max(ts_ms) / 1000, 'unixepoch') FROM message WHERE chat_id = c.chat_id AND kind <> 0), '-'),
                        date(c.last_phone_ts_ms / 1000, 'unixepoch'))
                     FROM chat AS c LEFT JOIN person AS p ON p.person_id = c.person_id
                     WHERE c.folder = 2 AND c.unread = 0 AND NOT c.marked_unread
                       AND c.last_phone_ts_ms > coalesce((SELECT max(ts_ms) FROM message WHERE chat_id = c.chat_id AND kind <> 0), 0)
                     ORDER BY c.last_phone_ts_ms DESC",
                    &[],
                )?;
                let _ = std::fs::write(&file, names.join("\r\n"));
                out.push_str(&format!("== names written: {}\n", names.len()));
            }
            Ok::<_, StoreError>(out)
        })
        .await
        .expect("read");
    println!("{report}");
    store.close().await;
}
/// Whether anything stored in Meta AI's old chat names a bot ID, and how the bot chat's ID compares.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c5_bot_links() {
    let store = open_copy();
    let looks: Vec<(&str, String)> = vec![
        (
            "old chat raws: kind mine has_raw raw_has_@bot raw_has_bot_id",
            grouped(
                &format!("'%d %d %d %d %d', m.kind, m.sender_key = 0, m.raw IS NOT NULL, coalesce(instr(m.raw, CAST('@bot' AS BLOB)) > 0, 0),
                    coalesce(instr(m.raw, CAST((SELECT substr(j.jid, 1, instr(j.jid, '@') - 1) FROM person_jid AS j WHERE j.jid LIKE '%@bot' LIMIT 1) AS BLOB)) > 0, 0)"),
                &format!("FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE {IS_BOT} AND NOT {IS_BOT_ID}"),
            ),
        ),
        ("bot ids: count", "SELECT printf('%d', count(*)) FROM person_jid WHERE jid LIKE '%@bot'".into()),
        ("bot id user equals a lid user: count", "SELECT printf('%d', count(*)) FROM person_jid AS b JOIN person_jid AS l ON l.jid = substr(b.jid, 1, instr(b.jid, '@') - 1) || '@lid' WHERE b.jid LIKE '%@bot'".into()),
        ("bot id user length, old lid user length", "SELECT printf('%d %d', (SELECT length(jid) - 4 FROM person_jid WHERE jid LIKE '%@bot'), (SELECT length(j.jid) - 4 FROM person_jid AS j WHERE j.jid LIKE '%@lid' AND j.person_id = (SELECT person_id FROM person_jid WHERE jid LIKE '13135550002@%'))) ".into()),
    ];
    let report = store
        .read(move |c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in &looks {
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
/// The bot merge on the copy (C5): counts before and after. Changes the copy only.
#[tokio::test]
#[ignore = "changes a copy of the app's store; see inspect.rs"]
async fn c5_bot_merge_on_copy() {
    use crate::engine::identity::{self, Ids};
    use std::sync::Arc;
    let store = Arc::new(open_copy());
    let ingest = crate::engine::ingest::Ingest::new(store.clone());
    let counts = format!(
        "SELECT printf('chats=%d bot_chats=%d folders=%s messages=%d bot_messages=%d unread=%d archived=%d merged=%d lid_is_bot=%d', (SELECT count(*) FROM chat),
            (SELECT count(*) FROM chat AS c WHERE {IS_BOT}), (SELECT group_concat(c.folder) FROM chat AS c WHERE {IS_BOT}), (SELECT count(*) FROM message),
            (SELECT count(*) FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE {IS_BOT}), (SELECT coalesce(sum(c.unread), -1) FROM chat AS c WHERE {IS_BOT}),
            (SELECT coalesce(sum(c.archived), -1) FROM chat AS c WHERE {IS_BOT}), (SELECT count(*) FROM merged_chat),
            (SELECT count(*) FROM person WHERE lid LIKE '%@bot'))"
    );
    let look = |sql: String| {
        let store = store.clone();
        async move { store.read(move |c: &mut SqliteConnection| rows::<Text, String>(c, &sql, &[])).await.expect("counts").join("") }
    };
    println!("before: {}", look(counts.clone()).await);
    let bot: String = look("SELECT jid FROM person_jid WHERE jid LIKE '%@bot' LIMIT 1".into()).await;
    let bot: whatsapp_rust::Jid = bot.parse().expect("a bot ID");
    let number: whatsapp_rust::Jid = "13135550002@s.whatsapp.net".parse().expect("the number");
    let merged = ingest.write(move |b| identity::bot_was(b, &bot, &Ids::of([&number]))).await.expect("merge");
    println!("merged: {merged}");
    println!("after: {}", look(counts.clone()).await);
    let again = {
        let bot: whatsapp_rust::Jid = look("SELECT jid FROM person_jid WHERE jid LIKE '%@bot' LIMIT 1".into()).await.parse().expect("a bot ID");
        let number: whatsapp_rust::Jid = "13135550002@s.whatsapp.net".parse().expect("the number");
        ingest.write(move |b| identity::bot_was(b, &bot, &Ids::of([&number]))).await.expect("again")
    };
    println!("again: {again}; after again: {}", look(counts).await);
    store.close().await;
}
/// The shape of the rich replies that can't be shown (C5): types, counts, lengths and JSON keys only.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c5_rich_shapes() {
    use whatsapp_rust::buffa::Message as _;
    let store = open_copy();
    let raws = store
        .read(|c: &mut SqliteConnection| rows::<diesel::sql_types::Binary, Vec<u8>>(c, "SELECT raw FROM message WHERE kind = 17 AND raw IS NOT NULL AND json_extract(details, '$.fields') = '[97]'", &[]))
        .await
        .expect("raws");
    fn keys(value: &serde_json::Value, path: &str, out: &mut Vec<String>, depth: usize) {
        if depth > 8 {
            return;
        }
        match value {
            serde_json::Value::Object(map) => map.iter().for_each(|(k, v)| {
                let path = format!("{path}.{k}");
                // Type names are the schema's, not content.
                out.push(match (k.as_str(), v.as_str()) { ("__typename", Some(name)) => format!("{path}={name}"), _ => path.clone() });
                keys(v, &path, out, depth + 1);
            }),
            serde_json::Value::Array(items) => {
                out.push(format!("{path}[{}]", items.len()));
                for (n, item) in items.iter().enumerate().take(6) {
                    keys(item, &format!("{path}[{n}]"), out, depth + 1);
                }
            }
            _ => {}
        }
    }
    for raw in raws {
        let Ok(message) = whatsapp_rust::waproto::whatsapp::Message::decode(&mut raw.as_slice()) else { println!("doesn't decode"); continue };
        let Some(rich) = message.rich_response_message.as_option() else { println!("no rich part"); continue };
        let subs: Vec<String> = rich.submessages.iter().map(|s| format!("{:?}/text={}/grid={}/image={}/dynamic={}/items={}", s.message_type, s.message_text.is_some(), s.grid_image_metadata.is_set(), s.image_metadata.is_set(), s.dynamic_metadata.is_set(), s.content_items_metadata.is_set())).collect();
        let data = rich.unified_response.as_option().and_then(|u| u.data.clone()).unwrap_or_default();
        let mut found = Vec::new();
        if let Ok(json) = serde_json::from_slice::<serde_json::Value>(&data) {
            keys(&json, "", &mut found, 0);
        }
        println!("type={:?} subs={} {:?} unified_len={} json_keys={:?}", rich.message_type, rich.submessages.len(), subs, data.len(), found);
    }
    store.close().await;
}
/// The start's re-read on the copy (C5): how many rich replies become texts. Changes the copy only.
#[tokio::test]
#[ignore = "changes a copy of the app's store; see inspect.rs"]
async fn c5_reread_on_copy() {
    use std::sync::Arc;
    let store = Arc::new(open_copy());
    let ingest = crate::engine::ingest::Ingest::new(store.clone());
    let counts = "SELECT printf('unsupported_97=%d texts_in_bot_chats=%d', (SELECT count(*) FROM message WHERE kind = 17 AND json_extract(details, '$.fields') = '[97]'),
        (SELECT count(*) FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE m.kind = 1 AND c.person_id IN (SELECT person_id FROM person_jid WHERE jid LIKE '13135550002@%')))";
    let look = || {
        let store = store.clone();
        async move { store.read(move |c: &mut SqliteConnection| rows::<Text, String>(c, counts, &[])).await.expect("counts").join("") }
    };
    println!("before: {}", look().await);
    let result = ingest.write(crate::engine::ingest::reread::texts).await;
    println!("reread ok: {}", result.is_ok());
    println!("after: {}", look().await);
    store.close().await;
}
/// The archived gap's new theory (C5, coordinator 14:41): numbers only.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c5_archived_theory() {
    let store = open_copy();
    const IST: &str = "19800";
    let day = |ts: &str| format!("coalesce(date({ts} / 1000 + {IST}, 'unixepoch'), '-')");
    let received = "(SELECT max(m.ts_ms) FROM message AS m WHERE m.chat_id = c.chat_id AND m.sender_key <> 0 AND m.kind NOT IN (0, 16))";
    let newest = "(SELECT max(m.ts_ms) FROM message AS m WHERE m.chat_id = c.chat_id AND m.kind NOT IN (0, 16))";
    let after_read = "(SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.sender_key <> 0 AND m.kind NOT IN (0, 16) AND (m.ts_ms, m.msg_id) > (c.read_ts_ms, c.read_msg_id))";
    let report: Vec<(&str, String)> = vec![
        ("counters with read in their name, by day", "SELECT group_concat(name || ' ' || date(day * 86400, 'unixepoch') || '=' || value, '; ') FROM (SELECT * FROM counter WHERE name LIKE '%read%' ORDER BY name, day)".into()),
        ("archived: all, counted, marked, unread_older>0", "SELECT printf('%d %d %d %d', count(*), sum(unread > 0 OR marked_unread), sum(marked_unread), sum(unread_older > 0)) FROM chat WHERE folder = 2".into()),
        ("archived on the two days (phone, newest, newest received): kind unread older marked read_is_newest_received after_read messages lid_and_pn", format!(
            "SELECT group_concat(line, ' | ') FROM (SELECT printf('folder %d %s/%s/%s: kind %d unread %d older %d marked %d at_newest %d after_read %d messages %d both_ids %d', c.folder, {p}, {n}, {r}, c.kind, c.unread, c.unread_older, c.marked_unread,
                 c.read_ts_ms = coalesce({received}, -1), {after_read}, (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id),
                 coalesce((SELECT p.lid IS NOT NULL AND p.pn IS NOT NULL FROM person AS p WHERE p.person_id = c.person_id), 0)) AS line
             FROM chat AS c WHERE c.folder >= 0 AND ('2024-12-15' IN ({p}, {n}, {r}) OR '2025-06-28' IN ({p}, {n}, {r})
                 OR '2024-12-14' IN ({p}, {n}, {r}) OR '2025-06-27' IN ({p}, {n}, {r})))",
            p = day("nullif(c.last_phone_ts_ms, 0)"), n = day(newest), r = day(received))),
        ("archived without received messages: all, phone time set, read place set", "SELECT printf('%d %d %d', count(*), sum(last_phone_ts_ms > 0), sum(read_ts_ms > 0)) FROM chat AS c WHERE folder = 2 AND NOT EXISTS (SELECT 1 FROM message AS m WHERE m.chat_id = c.chat_id AND m.sender_key <> 0 AND m.kind NOT IN (0, 16))".into()),
        ("merged chats: all, into an archived chat", "SELECT printf('%d %d', count(*), sum((SELECT folder FROM chat WHERE chat_id = into_id) = 2)) FROM merged_chat".into()),
        ("archived, unread 0, newest received after the read place's time (read here without moving?)", format!("SELECT count(*) FROM chat AS c WHERE c.folder = 2 AND c.unread = 0 AND {received} > c.read_ts_ms")),
        ("archived, unread 0: read place at the newest received / below it / none", format!("SELECT printf('%d %d %d', sum(c.read_ts_ms = {received}), sum(c.read_ts_ms < {received}), sum({received} IS NULL)) FROM chat AS c WHERE c.folder = 2 AND c.unread = 0")),
        ("archived, unread 0, with received messages newer than the link (23 Dec 06:45 UTC)", format!("SELECT count(*) FROM chat AS c WHERE c.folder = 2 AND c.unread = 0 AND {received} > 1766472345000")),
    ];
    let out = store
        .read(move |c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in &report {
                let lines = rows::<diesel::sql_types::Nullable<Text>, Option<String>>(c, sql, &[]);
                out.push_str(&format!("== {title}\n{}\n", match lines { Ok(lines) => lines.into_iter().flatten().collect::<Vec<_>>().join("\n"), Err(e) => format!("failed: {e:?}") }));
            }
            Ok::<_, StoreError>(out)
        })
        .await
        .expect("read");
    println!("{out}");
    store.close().await;
}
/// One person's chats, by a number given in `PEOPLE_LOOKUP` (digits), never printed (C5).
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c5_lookup() {
    let digits = std::env::var("PEOPLE_LOOKUP").expect("PEOPLE_LOOKUP");
    assert!(digits.chars().all(|c| c.is_ascii_digit()), "digits only");
    let store = open_copy();
    let day = |ts: &str| format!("coalesce(datetime({ts} / 1000 + 19800, 'unixepoch'), '-')");
    let sql = format!(
        "SELECT printf('person: ids %d (pn %d, lid %d), chats %d', (SELECT count(*) FROM person_jid WHERE person_id = p.person_id),
                p.pn IS NOT NULL, p.lid IS NOT NULL, (SELECT count(*) FROM chat WHERE person_id = p.person_id))
            || coalesce((SELECT group_concat(printf('chat kind %d folder %d archived %d unread %d older %d marked %d phone %s newest %s read %s rows %d received %d notices %d', c.kind, c.folder, c.archived,
                c.unread, c.unread_older, c.marked_unread, {phone}, {last}, {read},
                (SELECT count(*) FROM message WHERE chat_id = c.chat_id), (SELECT count(*) FROM message WHERE chat_id = c.chat_id AND sender_key <> 0 AND kind NOT IN (0, 16)),
                (SELECT count(*) FROM message WHERE chat_id = c.chat_id AND kind = 16)), ' | ') FROM chat AS c WHERE c.person_id = p.person_id), ' no chat')
         FROM person AS p WHERE p.person_id IN (SELECT person_id FROM person_jid WHERE jid = '{digits}@s.whatsapp.net')
            OR p.pn = '{digits}@s.whatsapp.net'",
        phone = day("nullif(c.last_phone_ts_ms, 0)"), last = day("nullif(c.last_ts_ms, 0)"), read = day("nullif(c.read_ts_ms, 0)"),
    );
    let in_groups = format!("SELECT printf('in groups: %d', count(*)) FROM group_member AS g JOIN person_jid AS j ON j.person_id = g.person_id WHERE j.jid = '{digits}@s.whatsapp.net'");
    let out = store
        .read(move |c: &mut SqliteConnection| {
            let mut lines = rows::<Text, String>(c, &sql, &[])?;
            lines.extend(rows::<Text, String>(c, &in_groups, &[]).unwrap_or_else(|e| vec![format!("groups: {e:?}")]));
            Ok::<_, StoreError>(lines)
        })
        .await
        .expect("read");
    println!("found {} people", out.len().saturating_sub(1));
    out.iter().for_each(|line| println!("{line}"));
    store.close().await;
}
/// The notices that are a chat's newest row where it has no message (C5): types and counts only.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c5_notice_lines() {
    let store = open_copy();
    let sql = "SELECT printf('%s %d', coalesce(t, '-'), count(*)) FROM (
                   SELECT (SELECT json_extract(n.details, '$.type') FROM message AS n WHERE n.chat_id = c.chat_id AND n.kind = 16
                           ORDER BY n.ts_ms DESC, n.msg_id DESC LIMIT 1) AS t
                   FROM chat AS c WHERE c.folder IN (1, 2) AND (c.last_msg_id IS NULL OR c.last_msg_id = 0)) AS x GROUP BY x.t ORDER BY count(*) DESC";
    let all = "SELECT printf('%s %d', coalesce(json_extract(details, '$.type'), '-'), count(*)) FROM message WHERE kind = 16 GROUP BY json_extract(details, '$.type') ORDER BY count(*) DESC";
    let out = store
        .read(move |c: &mut SqliteConnection| Ok::<_, StoreError>((rows::<Text, String>(c, sql, &[])?, rows::<Text, String>(c, all, &[])?)))
        .await
        .expect("read");
    println!("newest notice of chats without a line: {}", out.0.join("; "));
    println!("all notices: {}", out.1.join("; "));
    let shape = "SELECT printf('4th starts with + %d, 3rd is a known LID %d, lengths %d/%d/%d/%d, digits only %d/%d/%d/%d, chat kind %d',
                     json_extract(details, '$.values[3]') LIKE '+%', EXISTS (SELECT 1 FROM person_jid WHERE jid = json_extract(details, '$.values[2]') || '@lid'),
                     length(json_extract(details, '$.values[0]')), length(json_extract(details, '$.values[1]')), length(json_extract(details, '$.values[2]')), length(json_extract(details, '$.values[3]')),
                     json_extract(details, '$.values[0]') GLOB '[0-9]*', json_extract(details, '$.values[1]') GLOB '[0-9]*', json_extract(details, '$.values[2]') GLOB '[0-9]*', json_extract(details, '$.values[3]') GLOB '[0-9]*',
                     (SELECT kind FROM chat WHERE chat_id = message.chat_id))
                 FROM message WHERE kind = 16 AND json_extract(details, '$.type') = 'CHANGE_USERNAME'";
    let again = open_copy();
    let shapes = again.read(move |c: &mut SqliteConnection| rows::<Text, String>(c, shape, &[])).await.expect("shape");
    println!("CHANGE_USERNAME: {}", shapes.join("; "));
    again.close().await;
    store.close().await;
}
/// The ticks of the user's own messages in disappearing chats (C5): acks by kind of chat, counts only.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c5_disappearing_ticks() {
    let store = open_copy();
    let sql = "SELECT printf('timer %d, ack %d, source %d, expires set %d: %d', c.ephemeral_expiry_s > 0, m.ack, m.ts_source, m.expires_ms > 0, count(*))
               FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id
               WHERE m.sender_key = 0 AND m.kind NOT IN (0, 16) AND (c.ephemeral_expiry_s > 0 OR m.expires_ms > 0 OR m.msg_id = c.last_msg_id)
               GROUP BY c.ephemeral_expiry_s > 0, m.ack, m.ts_source, m.expires_ms > 0";
    let last = "SELECT printf('list lines that are mine in timer chats: ack %d: %d', m.ack, count(*)) FROM chat AS c JOIN message AS m ON m.msg_id = c.last_msg_id
                WHERE c.ephemeral_expiry_s > 0 AND m.sender_key = 0 GROUP BY m.ack";
    let out = store
        .read(move |c: &mut SqliteConnection| Ok::<_, StoreError>((rows::<Text, String>(c, sql, &[])?, rows::<Text, String>(c, last, &[])?)))
        .await
        .expect("read");
    out.0.iter().chain(&out.1).for_each(|line| println!("{line}"));
    store.close().await;
}
/// H: what the store already has for WhatsApp's and Meta AI's accounts (yes/no and counts only).
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c5_known_accounts() {
    let store = open_copy();
    let sql = "SELECT printf('%s: verified name %d, level %d, chosen name %d, saved %d, photo id %d, photo file %d, messages %d',
                   CASE WHEN j.jid = '0@s.whatsapp.net' THEN 'whatsapp' WHEN j.jid LIKE '%@bot' THEN 'a bot id' ELSE 'meta ai number' END,
                   p.verified_name IS NOT NULL, p.verified_level, p.push_name IS NOT NULL, p.saved_name IS NOT NULL,
                   (SELECT count(*) FROM picture AS x WHERE x.kind = 0 AND x.owner_id = p.person_id AND x.picture_id IS NOT NULL),
                   (SELECT count(*) FROM picture AS x WHERE x.kind = 0 AND x.owner_id = p.person_id AND x.local_path IS NOT NULL),
                   (SELECT count(*) FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE c.person_id = p.person_id))
               FROM person_jid AS j JOIN person AS p ON p.person_id = j.person_id
               WHERE j.jid IN ('0@s.whatsapp.net', '13135550002@s.whatsapp.net') OR j.jid LIKE '%@bot'";
    let out = store.read(move |c: &mut SqliteConnection| rows::<Text, String>(c, sql, &[])).await.expect("read");
    out.iter().for_each(|line| println!("{line}"));
    store.close().await;
}
/// Kill test: history chunks left in the store, by tries and progress (counts only).
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c5_waiting_chunks() {
    let store = open_copy();
    let sql = "SELECT printf('chunks: type %d, tries %d, done %d, size %d', sync_type, tries, done, size) FROM history_chunk ORDER BY chunk_id";
    let counters = "SELECT printf('%s %s %d', day, name, value) FROM counter WHERE name LIKE 'history%' ORDER BY day, name";
    let out = store
        .read(move |c: &mut SqliteConnection| Ok::<_, StoreError>((rows::<Text, String>(c, sql, &[])?, rows::<Text, String>(c, counters, &[])?)))
        .await
        .expect("read");
    println!("waiting chunks: {}", out.0.len());
    out.0.iter().chain(&out.1).for_each(|line| println!("{line}"));
    store.close().await;
}