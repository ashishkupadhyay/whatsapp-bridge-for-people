//! A numbers-only look at a copy of the app's store, to find out why something shows wrong on the
//! developer's PC (plan-09 C2 test). Not run by `cargo test`: run it with `--ignored` and
//! `PEOPLE_INSPECT_FOLDER` set to a folder with a copy of `whatsapp_data.db` and `keys\db.key.dpapi`.
//! It prints counts, kinds, times and states only: no names, IDs or content (SEC-LOG-01).

use crate::engine::store::sql::rows;
use crate::engine::store::{Key, Store, StoreError};
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;
use std::path::PathBuf;

const FOLDER: &str = "PEOPLE_INSPECT_FOLDER";
/// The app's: `ffi/account.rs`.
const ENTROPY: &[u8] = b"People.v1 engine";

const LOOKS: &[(&str, &str)] = &[
    ("counters, last 2 days", "SELECT printf('day-%d %s %d', day - (SELECT max(day) FROM counter), name, value) FROM counter WHERE day >= (SELECT max(day) FROM counter) - 1 ORDER BY day, name"),
    ("outbox: kind attempts wait_s error", "SELECT printf('%d %d %d %s', kind, attempts, (next_attempt_ms - CAST(unixepoch('subsec') * 1000 AS INTEGER)) / 1000, coalesce(last_error, '-')) FROM outbox"),
    ("unread chats: kind folder unread older marked read_at_newest after_read", "SELECT printf('%d %d %d %d %d %d %d', c.kind, c.folder, c.unread, c.unread_older, c.marked_unread,
        (c.read_ts_ms, c.read_msg_id) >= (SELECT m.ts_ms, m.msg_id FROM message AS m WHERE m.chat_id = c.chat_id AND m.kind NOT IN (0, 16) ORDER BY m.ts_ms DESC, m.msg_id DESC LIMIT 1),
        (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND (m.ts_ms, m.msg_id) > (c.read_ts_ms, c.read_msg_id) AND m.sender_key <> 0 AND m.kind NOT IN (0, 16)))
        FROM chat AS c WHERE c.unread > 0 OR c.marked_unread ORDER BY c.folder"),
    ("people: all saved first push verified saved_without_first", "SELECT printf('%d %d %d %d %d %d', count(*), count(saved_name), count(first_name), count(push_name), count(verified_name), sum(saved_name IS NOT NULL AND first_name IS NULL)) FROM person"),
    ("saved without first: one_word several_words", "SELECT printf('%d %d', sum(instr(trim(saved_name), ' ') = 0), sum(instr(trim(saved_name), ' ') > 0)) FROM person WHERE saved_name IS NOT NULL AND first_name IS NULL"),
    ("saved with first: first_is_first_word first_is_whole other", "SELECT printf('%d %d %d', sum(first_name = substr(trim(saved_name), 1, instr(trim(saved_name) || ' ', ' ') - 1)), sum(first_name = trim(saved_name)), sum(first_name <> substr(trim(saved_name), 1, instr(trim(saved_name) || ' ', ' ') - 1) AND first_name <> trim(saved_name))) FROM person WHERE first_name IS NOT NULL"),
    ("first differs: prefix inside one_word first_len_minus_word_len", "SELECT printf('%d %d %d %d', instr(saved_name, first_name) = 1, instr(saved_name, first_name) > 1, instr(trim(first_name), ' ') = 0, length(first_name) - length(substr(trim(saved_name), 1, instr(trim(saved_name) || ' ', ' ') - 1))) FROM person WHERE first_name IS NOT NULL AND first_name <> trim(saved_name) LIMIT 30"),
    ("app state: collection version", "SELECT printf('%s %d', collection, version) FROM app_state_version"),
    ("chat with me: kind ts_source ack count", "SELECT printf('%d %d %d %d', m.kind, m.ts_source, m.ack, count(*)) FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE c.person_id = 0 GROUP BY m.kind, m.ts_source, m.ack"),
    ("chat with me, newest 6: age_min ack receipts", "SELECT printf('%d %d %d', (CAST(unixepoch('subsec') * 1000 AS INTEGER) - m.ts_ms) / 60000, m.ack, (SELECT count(*) FROM receipt AS r WHERE r.msg_id = m.msg_id)) FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE c.person_id = 0 ORDER BY m.ts_ms DESC LIMIT 6"),
    ("group senders without a name: has_lid has_pn ids count", "SELECT printf('%d %d %d %d', p.lid IS NOT NULL, p.pn IS NOT NULL, (SELECT count(*) FROM person_jid AS j WHERE j.person_id = p.person_id), count(*)) FROM person AS p
        WHERE p.saved_name IS NULL AND p.verified_name IS NULL AND p.push_name IS NULL AND p.person_id <> 0
          AND EXISTS (SELECT 1 FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE c.kind = 1 AND m.sender_key = p.person_id) GROUP BY p.lid IS NOT NULL, p.pn IS NOT NULL, (SELECT count(*) FROM person_jid AS j WHERE j.person_id = p.person_id)"),
    ("group senders with a name: has_lid has_pn count", "SELECT printf('%d %d %d', p.lid IS NOT NULL, p.pn IS NOT NULL, count(*)) FROM person AS p
        WHERE (p.saved_name IS NOT NULL OR p.verified_name IS NOT NULL OR p.push_name IS NOT NULL) AND p.person_id <> 0
          AND EXISTS (SELECT 1 FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE c.kind = 1 AND m.sender_key = p.person_id) GROUP BY p.lid IS NOT NULL, p.pn IS NOT NULL"),
];

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn inspect() {
    let folder = PathBuf::from(std::env::var_os(FOLDER).expect("PEOPLE_INSPECT_FOLDER"));
    let database = folder.join("whatsapp_data.db");
    let key = Key::load_or_create(&folder.join("db.key.dpapi"), &[&database], ENTROPY).expect("the key");
    let store = Store::open(&database, key).expect("the store");
    let report = store
        .read(|c: &mut SqliteConnection| {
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
