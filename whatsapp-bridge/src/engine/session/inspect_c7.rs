//! C5 retest 2 of 26 Dec: an archived chat of two with a timer that opens empty, and a group whose own
//! reaction isn't its line. Runs like `inspect.rs`, on a copy of the store. Counts, kinds, dates and
//! ranks only (SEC-LOG-01): no names, numbers or words.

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

/// A: the archived chats of two with a timer: their list date, last message, messages by kind, notices
/// by type, and whether the phone said it has nothing older.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c7_archived_timer_chats() {
    print(
        "archived timer chats: chat# list_day last_msg last_kind last_phone_day timer_s complete messages kinds notices",
        "SELECT ifnull(printf('%d %s last=%d kind=%s phone=%s timer=%d complete=%d messages=%d kinds=[%s] notices=[%s] cleared=%d',
             dense_rank() OVER (ORDER BY c.chat_id), date(c.last_ts_ms / 1000, 'unixepoch'), c.last_msg_id IS NOT NULL,
             coalesce((SELECT kind FROM message WHERE msg_id = c.last_msg_id), '-'),
             date(c.last_phone_ts_ms / 1000, 'unixepoch'), c.ephemeral_expiry_s, c.history_complete,
             (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id),
             coalesce((SELECT group_concat(k || ':' || n || ':' || d, ' ') FROM (SELECT m.kind AS k, count(*) AS n, date(max(m.ts_ms) / 1000, 'unixepoch') AS d FROM message AS m WHERE m.chat_id = c.chat_id GROUP BY m.kind)), ''),
             coalesce((SELECT group_concat(t || ':' || n || ':' || d, ' ') FROM (SELECT coalesce(json_extract(m.details, '$.type'), 'none') AS t, count(*) AS n, date(max(m.ts_ms) / 1000, 'unixepoch') AS d FROM message AS m WHERE m.chat_id = c.chat_id AND m.kind = 16 AND json_valid(m.details) GROUP BY 1)), ''),
             c.cleared_before_ms > 0), 'null')
         FROM chat AS c WHERE c.kind = 0 AND c.folder = 2 AND (c.ephemeral_expiry_s > 0 OR c.last_ts_ms BETWEEN 1729468800000 AND 1730419200000)
         ORDER BY c.last_ts_ms DESC",
    )
    .await;
}

/// B: the groups listed between 16 and 31 Oct 2024: the line's kind and date, and the user's newest
/// reaction: its date, its message's kind and rank among the newest, and whether it is newer than the line.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c7_own_reaction_lines() {
    print(
        "groups 16-31 Oct 2024: chat# folder list_day line_kind own_reactions newest_own_day its_kind its_rank newer_than_line emoji_empty",
        "SELECT printf('%d folder=%d %s line_kind=%s own=%d day=%s kind=%s rank=%s newer=%s empty=%s',
             dense_rank() OVER (ORDER BY c.chat_id), c.folder, date(c.last_ts_ms / 1000, 'unixepoch'),
             coalesce((SELECT kind FROM message WHERE msg_id = c.last_msg_id), '-'),
             (SELECT count(*) FROM reaction AS r JOIN message AS m ON m.msg_id = r.msg_id WHERE m.chat_id = c.chat_id AND r.sender_key = 0),
             coalesce(date(r.ts_ms / 1000, 'unixepoch'), '-'), coalesce(rm.kind, '-'),
             coalesce((SELECT count(*) FROM message AS o WHERE o.chat_id = c.chat_id AND o.ts_ms > rm.ts_ms), '-'),
             coalesce(r.ts_ms > c.last_ts_ms, '-'), coalesce(r.emoji = '', '-'))
         FROM chat AS c
         LEFT JOIN (SELECT m.chat_id AS chat_id, max(r.ts_ms) AS ts_ms, r.emoji AS emoji, m.msg_id AS msg_id
                    FROM reaction AS r JOIN message AS m ON m.msg_id = r.msg_id WHERE r.sender_key = 0 GROUP BY m.chat_id) AS r ON r.chat_id = c.chat_id
         LEFT JOIN message AS rm ON rm.msg_id = r.msg_id
         WHERE c.kind = 1 AND c.last_ts_ms BETWEEN 1729036800000 AND 1730419200000
         ORDER BY c.last_ts_ms DESC",
    )
    .await;
}

/// C: the newest 12 messages of the groups listed between 16 and 31 Oct 2024, newest first: kind,
/// day, mine, how many reactions and whether any is the user's; the reactions by anyone in the group.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c7_group_tails() {
    print(
        "group tails: chat# rank kind day mine reactions mine_reacted",
        "SELECT printf('%d #%d kind=%d %s mine=%d reactions=%d by_me=%d revoked=%d', g.n, m.rank, m.kind, date(m.ts_ms / 1000, 'unixepoch'), m.sender_key = 0,
             (SELECT count(*) FROM reaction AS r WHERE r.msg_id = m.msg_id), (SELECT count(*) FROM reaction AS r WHERE r.msg_id = m.msg_id AND r.sender_key = 0), m.revoked)
         FROM (SELECT chat_id, dense_rank() OVER (ORDER BY chat_id) AS n FROM chat WHERE kind = 1 AND last_ts_ms BETWEEN 1729036800000 AND 1730419200000) AS g
         JOIN (SELECT chat_id, msg_id, kind, ts_ms, sender_key, revoked, row_number() OVER (PARTITION BY chat_id ORDER BY ts_ms DESC) AS rank FROM message) AS m
              ON m.chat_id = g.chat_id AND m.rank <= 12
         ORDER BY g.n, m.rank",
    )
    .await;
    print(
        "reactions anywhere by the user: count, newest day; reactions on messages the store only knows by ID",
        "SELECT printf('%d %s missing_targets=%d', count(*), date(max(r.ts_ms) / 1000, 'unixepoch'), sum(m.kind = 0)) FROM reaction AS r JOIN message AS m ON m.msg_id = r.msg_id WHERE r.sender_key = 0",
    )
    .await;
    print(
        "ingest counters with reaction in their name",
        "SELECT printf('%s %d', name, sum(value)) FROM counter WHERE name LIKE '%reaction%' GROUP BY name",
    )
    .await;
}

/// D: the DISAPPEARING_MODE notices: how many, by whom (the user or not), their values' shapes, and
/// the chat's timer.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn c7_default_timer_notices() {
    print(
        "DISAPPEARING_MODE: chat_kind mine by_unknown values shapes chat_timer_s count",
        "SELECT DISTINCT printf('kind=%d mine=%d by=%s values=%d shapes=[%s] timer=%d', c.kind, m.sender_key = 0,
             coalesce(json_extract(m.details, '$.by'), '-'), json_array_length(m.details, '$.values'),
             coalesce((SELECT group_concat(CASE WHEN v.value GLOB '[0-9]*' AND v.value NOT GLOB '*[^0-9]*' THEN 'digits:' || v.value
                                                WHEN instr(v.value, '@') THEN 'id' ELSE 'text:' || length(v.value) END, ' ')
                       FROM json_each(m.details, '$.values') AS v), ''),
             c.ephemeral_expiry_s)
         FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id
         WHERE m.kind = 16 AND json_valid(m.details) AND json_extract(m.details, '$.type') = 'DISAPPEARING_MODE'",
    )
    .await;
    print(
        "hidden history notice types with no words yet, by count (top 15)",
        "SELECT printf('%s %d', json_extract(details, '$.type'), count(*)) FROM message WHERE kind = 16 AND json_valid(details)
             AND json_extract(details, '$.type') GLOB '[A-Z]*' GROUP BY json_extract(details, '$.type') ORDER BY count(*) DESC LIMIT 25",
    )
    .await;
}
