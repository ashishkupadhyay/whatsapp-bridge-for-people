//! C5 retest of 25 Dec, evening: Meta AI's two chats, the chats a notice placed, and the chats with
//! no line. Runs like `inspect.rs`, on a copy of the store. Counts, kinds, ID shapes and dates only
//! (SEC-LOG-01): no names, numbers or words.

use super::inspect::open_copy;
use crate::engine::store::sql::rows;
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;

async fn print(title: &str, sql: &'static str) {
    let store = open_copy();
    let out = store.read(move |c: &mut SqliteConnection| rows::<Text, String>(c, sql, &[])).await;
    println!("== {title}");
    match out {
        Ok(lines) => lines.iter().for_each(|line| println!("{line}")),
        Err(error) => println!("(failed: {error:?})"),
    }
    store.close().await;
}

/// A: every ID of the people with Meta AI's number or a bot ID: which person, the ID's kind, whether
/// it is the person's main one, and the two bot IDs compared by length and their last 3 digits.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c6_bot_people() {
    bot_people().await;
}

async fn bot_people() {
    print(
        "bot people: person# kind main bot_id_len last3 chat folder archived messages",
        "WITH bots AS (SELECT DISTINCT person_id FROM person_jid WHERE jid = '13135550002@s.whatsapp.net' OR jid LIKE '%@bot')
         SELECT printf('%d %s main=%d len=%d ..%s chat=%d folder=%d archived=%d messages=%d',
             dense_rank() OVER (ORDER BY j.person_id), substr(j.jid, instr(j.jid, '@')), j.jid = p.lid,
             instr(j.jid, '@') - 1, substr(j.jid, instr(j.jid, '@') - 3, 3),
             c.chat_id IS NOT NULL, coalesce(c.folder, -1), coalesce(c.archived, -1),
             (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id))
         FROM bots JOIN person_jid AS j ON j.person_id = bots.person_id JOIN person AS p ON p.person_id = j.person_id
         LEFT JOIN chat AS c ON c.kind = 0 AND c.person_id = j.person_id ORDER BY j.person_id, j.jid",
    )
    .await;
    print("Meta AI's public bot ID is known here", "SELECT printf('%d', count(*)) FROM person_jid WHERE jid = '867051314767696@bot'").await;
    print("merges and bot counters", "SELECT printf('%s %s %d', day, name, value) FROM counter WHERE name LIKE '%bot%' OR name LIKE '%merge%' ORDER BY day, name").await;
}

/// C: chats whose newest row is a notice, by the notice's kind, and how the list time stands to the
/// newest message and the phone's time.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c6_notice_placed() {
    print(
        "chats placed by a notice: kind folder notice_type phone_ts_vs_newest_msg_days has_other_rows unread",
        "SELECT printf('%s : %d', k, count(*)) FROM (
           SELECT printf('%d %d %s other_rows=%d unread=%d phone_after_notice=%d', c.kind, c.folder, coalesce(json_extract(m.details, '$.type'), '-'),
               EXISTS (SELECT 1 FROM message AS n WHERE n.chat_id = c.chat_id AND n.kind <> 16), c.unread > 0, c.last_phone_ts_ms >= m.ts_ms) AS k
           FROM chat AS c JOIN message AS m ON m.msg_id = (SELECT n.msg_id FROM message AS n WHERE n.chat_id = c.chat_id ORDER BY n.ts_ms DESC, n.msg_id DESC LIMIT 1)
           WHERE m.kind = 16) GROUP BY k ORDER BY count(*) DESC LIMIT 40",
    )
    .await;
}

/// A on the real store: the start's own step, `bots::link_default`, on a copy, never connected and with
/// no answer from the directory, as at the app's start. Then the Meta AI chats again.
#[tokio::test]
#[ignore = "changes a copy of the app's store; see inspect.rs"]
async fn c6_join_meta_ai_on_the_copy() {
    struct Silent;
    #[whatsapp_rust::async_trait]
    impl super::bots::Directory for Silent {
        async fn default_bot(&self) -> Option<whatsapp_rust::Jid> {
            None
        }
    }
    let ingest = crate::engine::ingest::Ingest::new(std::sync::Arc::new(open_copy()));
    let (_status, never) = tokio::sync::watch::channel(super::status::Status::START);
    let (stop_send, stop) = tokio::sync::watch::channel(false);
    let linking = super::bots::link_default(&ingest, &Silent, never, stop);
    let stopping = async {
        tokio::task::yield_now().await;
        let _ = stop_send.send(true);
    };
    tokio::join!(linking, stopping);
    drop(ingest);
    bot_people().await;
    print(
        "the one Meta AI chat: folder archived unread rows by kind",
        "SELECT printf('folder=%d archived=%d unread=%d kind %d: %d', c.folder, c.archived, c.unread, m.kind, count(*))
         FROM chat AS c JOIN message AS m ON m.chat_id = c.chat_id
         WHERE c.kind = 0 AND c.person_id IN (SELECT person_id FROM person_jid WHERE jid = '867051314767696@bot') GROUP BY m.kind",
    )
    .await;
}

/// C: archived groups without a line: their list date, unread, and the kinds of notice they hold.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c6_groups_without_a_line() {
    print(
        "archived and listed groups without a line: folder list_date unread messages notice_types(count)",
        "SELECT printf('%d %s unread=%d messages=%d %s', c.folder, date(c.last_ts_ms / 1000, 'unixepoch'), c.unread,
             (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.kind NOT IN (0, 16)),
             (SELECT group_concat(t || '(' || n || ')', ' ') FROM (SELECT coalesce(json_extract(m.details, '$.type'), '-') AS t, count(*) AS n
                FROM message AS m WHERE m.chat_id = c.chat_id AND m.kind = 16 GROUP BY t)))
         FROM chat AS c WHERE c.kind = 1 AND c.folder IN (1, 2) AND c.last_msg_id IS NULL ORDER BY c.folder, c.last_ts_ms DESC",
    )
    .await;
    print(
        "groups whose newest row is a notice newer than their line: folder notice_type (count)",
        "SELECT printf('%d %s: %d', folder, t, count(*)) FROM (SELECT c.folder, json_extract(n.details, '$.type') AS t
           FROM chat AS c JOIN message AS l ON l.msg_id = c.last_msg_id
           JOIN message AS n ON n.msg_id = (SELECT x.msg_id FROM message AS x WHERE x.chat_id = c.chat_id AND x.kind = 16 ORDER BY x.ts_ms DESC LIMIT 1)
           WHERE c.kind = 1 AND c.folder IN (1, 2) AND n.ts_ms > l.ts_ms) GROUP BY folder, t ORDER BY count(*) DESC",
    )
    .await;
    print(
        "chats of two placed by an encryption notice: folder has_messages (count)",
        "SELECT printf('%d messages=%d: %d', folder, has, count(*)) FROM (SELECT c.folder, EXISTS (SELECT 1 FROM message AS m WHERE m.chat_id = c.chat_id AND m.kind NOT IN (0, 16)) AS has
         FROM chat AS c WHERE c.kind = 0 AND c.folder IN (1, 2) AND c.last_ts_ms > coalesce((SELECT max(m.ts_ms) FROM message AS m WHERE m.chat_id = c.chat_id AND m.kind NOT IN (0, 16)), 0)
           AND c.last_ts_ms = (SELECT max(m.ts_ms) FROM message AS m WHERE m.chat_id = c.chat_id AND m.kind = 16 AND json_extract(m.details, '$.type') GLOB 'E2E_*'))
         GROUP BY folder, has",
    )
    .await;
}

/// F: pin notices of the last three days and where they stand to their chat's line (kinds, minutes).
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c6_pins() {
    print(
        "pin rows: type mine chat_kind is_line minutes_after_line source",
        "SELECT printf('%s mine=%d kind=%d is_line=%d after_line_s=%d source=%d', coalesce(json_extract(m.details, '$.type'), '-'), m.sender_key = 0, c.kind,
             m.msg_id = c.last_msg_id, (m.ts_ms - coalesce(l.ts_ms, 0)) / 1000, m.ts_source)
         FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id LEFT JOIN message AS l ON l.msg_id = c.last_msg_id
         WHERE m.kind = 16 AND lower(json_extract(m.details, '$.type')) GLOB '*pin*' AND m.ts_ms > (unixepoch() - 3 * 86400) * 1000",
    )
    .await;
}

/// D and B: chats of two that share a name with another one (a business split in two), by their IDs' kinds.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c6_twins() {
    print(
        "pairs of chats of two with one name: folders ids_a ids_b verified_a verified_b messages_a messages_b newest_a_vs_b_days",
        "WITH named AS (SELECT c.chat_id, c.folder, c.last_ts_ms, p.person_id, coalesce(p.verified_name, p.saved_name, p.push_name) AS name, p.verified_name IS NOT NULL AS verified,
             (SELECT group_concat(substr(j.jid, instr(j.jid, '@')), '+') FROM person_jid AS j WHERE j.person_id = p.person_id) AS ids,
             (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.kind NOT IN (0, 16)) AS messages
           FROM chat AS c JOIN person AS p ON p.person_id = c.person_id WHERE c.kind = 0 AND c.folder IN (1, 2))
         SELECT printf('%d/%d %s %s %d %d %d %d %d', a.folder, b.folder, a.ids, b.ids, a.verified, b.verified, a.messages, b.messages, (a.last_ts_ms - b.last_ts_ms) / 86400000)
         FROM named AS a JOIN named AS b ON a.name = b.name AND a.chat_id < b.chat_id WHERE a.name IS NOT NULL AND a.name <> ''",
    )
    .await;
}

/// D: the two halves of that business: each ID's kind, length and last 3 digits, and its messages by month.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c6_twin_ids() {
    print(
        "twin ids: half kind len last3 main",
        "WITH named AS (SELECT c.chat_id, p.person_id, p.lid, coalesce(p.verified_name, p.saved_name, p.push_name) AS name FROM chat AS c JOIN person AS p ON p.person_id = c.person_id WHERE c.kind = 0 AND c.folder IN (1, 2)),
              twins AS (SELECT a.person_id FROM named AS a JOIN named AS b ON a.name = b.name AND a.chat_id <> b.chat_id WHERE a.name <> '')
         SELECT printf('%d %s len=%d ..%s main=%d', dense_rank() OVER (ORDER BY j.person_id), substr(j.jid, instr(j.jid, '@')), instr(j.jid, '@') - 1, substr(j.jid, instr(j.jid, '@') - 3, 3), j.jid = p.lid)
         FROM twins JOIN person_jid AS j ON j.person_id = twins.person_id JOIN person AS p ON p.person_id = j.person_id ORDER BY j.person_id, j.jid",
    )
    .await;
    print(
        "twin messages: half month mine kind",
        "WITH named AS (SELECT c.chat_id, p.person_id, coalesce(p.verified_name, p.saved_name, p.push_name) AS name FROM chat AS c JOIN person AS p ON p.person_id = c.person_id WHERE c.kind = 0 AND c.folder IN (1, 2)),
              twins AS (SELECT a.chat_id, a.person_id FROM named AS a JOIN named AS b ON a.name = b.name AND a.chat_id <> b.chat_id WHERE a.name <> '')
         SELECT printf('%d %s mine=%d kind=%d raw=%d', dense_rank() OVER (ORDER BY t.person_id), strftime('%Y-%m-%d', m.ts_ms / 1000, 'unixepoch'), m.sender_key = 0, m.kind, m.raw IS NOT NULL)
         FROM twins AS t JOIN message AS m ON m.chat_id = t.chat_id ORDER BY t.person_id, m.ts_ms",
    )
    .await;
}

/// D on the copy: what the start's re-read changed (it ran in `c5_reread_on_copy`), and the business
/// messages that now are a picture, video or file with words.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c6_headers() {
    print("re-read counters", "SELECT printf('%s %d', name, value) FROM counter WHERE name LIKE 'read_again%' ORDER BY name").await;
    print(
        "media with raw (business): kind has_caption has_file (count)",
        "SELECT printf('kind=%d caption=%d file=%d: %d', kind, caption IS NOT NULL, has, count(*)) FROM (SELECT m.kind, m.caption,
            EXISTS (SELECT 1 FROM media AS f WHERE f.msg_id = m.msg_id AND f.direct_path IS NOT NULL) AS has
          FROM message AS m WHERE m.raw IS NOT NULL AND m.kind IN (2, 3, 6)) GROUP BY kind, caption IS NOT NULL, has",
    )
    .await;
}

/// D: how far back the store goes: messages by quarter, and the ones from 10 to 20 Nov 2025 by kind.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c6_window() {
    print(
        "messages by quarter (not notices)",
        "SELECT printf('%s %d', q, n) FROM (SELECT strftime('%Y', ts_ms / 1000, 'unixepoch') || '-Q' || ((CAST(strftime('%m', ts_ms / 1000, 'unixepoch') AS INTEGER) + 2) / 3) AS q, count(*) AS n
         FROM message WHERE kind NOT IN (0, 16) AND ts_ms > 0 GROUP BY q) ORDER BY q",
    )
    .await;
    print(
        "10-20 Nov 2025: day kind chat_kind raw (count)",
        "SELECT printf('%s kind=%d chat=%d raw=%d: %d', d, k, ck, r, n) FROM (SELECT strftime('%m-%d', m.ts_ms / 1000, 'unixepoch') AS d, m.kind AS k, c.kind AS ck, m.raw IS NOT NULL AS r, count(*) AS n
         FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE m.ts_ms BETWEEN 1762732800000 AND 1763683200000 GROUP BY d, k, ck, r) ORDER BY d",
    )
    .await;
}
/// D: the 14 Nov 2025 message that can't be shown: which of the message's fields it has.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c6_nov_14() {
    use whatsapp_rust::buffa::Message as _;
    let store = open_copy();
    let found = store
        .read(|c| {
            crate::engine::store::sql::rows::<(diesel::sql_types::Binary, diesel::sql_types::Nullable<diesel::sql_types::Text>), (Vec<u8>, Option<String>)>(
                c,
                "SELECT raw, details FROM message WHERE kind = 17 AND raw IS NOT NULL AND ts_ms BETWEEN 1763078400000 AND 1763164800000",
                &[],
            )
        })
        .await
        .expect("read");
    for (raw, details) in found {
        let message = whatsapp_rust::waproto::whatsapp::Message::decode_from_slice(&raw).expect("a message");
        let shown = format!("{message:?}");
        // Only the field names: the words and numbers stay out of the output.
        let fields: Vec<&str> = shown.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).filter(|w| w.ends_with("_message") || w.ends_with("Message")).collect();
        println!("details={details:?} raw={} fields={:?} placeholder={:?}", raw.len(), fields.len(), message.placeholder_message.as_option().map(|p| p.r#type));
    }
    store.close().await;
}

/// F: chats whose newest history pin is newer than their line: the pin's date and the line's kind.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c6_history_pins() {
    print(
        "history pin newer than the line: chat_kind folder pin_day line_day line_kind line_mine",
        "SELECT printf('%d %d %s %s kind=%d mine=%d', c.kind, c.folder, strftime('%Y-%m-%d %H:%M', p.ts_ms / 1000, 'unixepoch'), strftime('%Y-%m-%d %H:%M', l.ts_ms / 1000, 'unixepoch'), l.kind, l.sender_key = 0)
         FROM chat AS c JOIN message AS l ON l.msg_id = c.last_msg_id
         JOIN message AS p ON p.msg_id = (SELECT msg_id FROM message WHERE chat_id = c.chat_id AND kind = 16 AND json_extract(details, '$.type') = 'PINNED_MESSAGE_IN_CHAT' ORDER BY ts_ms DESC LIMIT 1)
         WHERE p.ts_ms > l.ts_ms ORDER BY p.ts_ms DESC",
    )
    .await;
}

/// F: every pin row from 24 Dec on (live or history), by time, with whether it is its chat's line.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c6_recent_pins() {
    print(
        "recent pins: type ts_utc local_ts_utc is_line chat_kind folder mine line_kind line_ts_utc",
        "SELECT printf('%s %s %s line=%d chat=%d folder=%d mine=%d line_kind=%d line=%s', json_extract(p.details, '$.type'), strftime('%m-%d %H:%M', p.ts_ms / 1000, 'unixepoch'),
             strftime('%m-%d %H:%M', p.local_ts_ms / 1000, 'unixepoch'), c.last_msg_id = p.msg_id, c.kind, c.folder, p.sender_key = 0, l.kind, strftime('%m-%d %H:%M', l.ts_ms / 1000, 'unixepoch'))
         FROM message AS p JOIN chat AS c ON c.chat_id = p.chat_id LEFT JOIN message AS l ON l.msg_id = c.last_msg_id
         WHERE p.kind = 16 AND json_extract(p.details, '$.type') IN ('pinned', 'PINNED_MESSAGE_IN_CHAT') AND max(p.ts_ms, p.local_ts_ms) > 1766534400000 ORDER BY p.ts_ms",
    )
    .await;
}
