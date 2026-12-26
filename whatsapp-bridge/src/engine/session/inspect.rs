//! A numbers-only look at a copy of the app's store, to find out why something shows wrong on the
//! developer's PC (plan-09 C2 test). Not run by `cargo test`: run it with `--ignored` and
//! `PEOPLE_INSPECT_FOLDER` set to a folder with a copy of `whatsapp_data.db` and `keys\db.key.dpapi`.
//! It prints counts, kinds, times and states only: no names, IDs or content (SEC-LOG-01).

use crate::engine::query::messages::{self, Part};
use crate::engine::store::sql::rows;
use crate::engine::store::{Key, Store, StoreError};
use diesel::sql_types::{BigInt, Text};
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
    ("counter days: first last today", "SELECT printf('%d %d %d', min(day), max(day), CAST(unixepoch() / 86400 AS INTEGER)) FROM counter"),
    // Live: after the day the store began (its first counter), so not from the phone's history.
    ("unnamed group senders: with_live_messages only_history", "WITH s AS (SELECT p.person_id AS id FROM person AS p
        WHERE p.saved_name IS NULL AND p.verified_name IS NULL AND p.push_name IS NULL AND p.person_id <> 0
          AND EXISTS (SELECT 1 FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE c.kind = 1 AND m.sender_key = p.person_id))
        SELECT printf('%d %d', sum(EXISTS (SELECT 1 FROM message AS m WHERE m.sender_key = s.id AND m.ts_ms >= ((SELECT min(day) FROM counter) + 1) * 86400000)),
                               sum(NOT EXISTS (SELECT 1 FROM message AS m WHERE m.sender_key = s.id AND m.ts_ms >= ((SELECT min(day) FROM counter) + 1) * 86400000))) FROM s"),
    ("unnamed group senders: messages_total messages_live", "WITH s AS (SELECT p.person_id AS id FROM person AS p
        WHERE p.saved_name IS NULL AND p.verified_name IS NULL AND p.push_name IS NULL AND p.person_id <> 0)
        SELECT printf('%d %d', count(*), sum(m.ts_ms >= ((SELECT min(day) FROM counter) + 1) * 86400000)) FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id JOIN s ON s.id = m.sender_key WHERE c.kind = 1"),
    ("named group senders: messages_total messages_live", "WITH s AS (SELECT p.person_id AS id FROM person AS p
        WHERE p.push_name IS NOT NULL AND p.saved_name IS NULL AND p.person_id <> 0)
        SELECT printf('%d %d', count(*), sum(m.ts_ms >= ((SELECT min(day) FROM counter) + 1) * 86400000)) FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id JOIN s ON s.id = m.sender_key WHERE c.kind = 1"),
    ("push-named people with nothing else: has_lid has_pn ids count", "SELECT printf('%d %d %d %d', p.lid IS NOT NULL, p.pn IS NOT NULL, (SELECT count(*) FROM person_jid AS j WHERE j.person_id = p.person_id), count(*)) FROM person AS p
        WHERE p.push_name IS NOT NULL AND p.saved_name IS NULL AND p.person_id <> 0
          AND NOT EXISTS (SELECT 1 FROM message AS m WHERE m.sender_key = p.person_id)
          AND NOT EXISTS (SELECT 1 FROM member AS g WHERE g.person_id = p.person_id)
          AND NOT EXISTS (SELECT 1 FROM chat AS c WHERE c.person_id = p.person_id)
        GROUP BY p.lid IS NOT NULL, p.pn IS NOT NULL, (SELECT count(*) FROM person_jid AS j WHERE j.person_id = p.person_id)"),
    ("live messages of unnamed group senders: kind ts_source", "SELECT printf('%d %d', m.kind, m.ts_source) FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id JOIN person AS p ON p.person_id = m.sender_key
        WHERE c.kind = 1 AND p.person_id <> 0 AND p.saved_name IS NULL AND p.verified_name IS NULL AND p.push_name IS NULL AND m.ts_ms >= ((SELECT min(day) FROM counter) + 1) * 86400000"),
    // C3a test: whether "Getting your chats from your phone" ended by itself (it shows while pieces wait).
    ("history pieces waiting", "SELECT printf('%d', count(*)) FROM history_chunk"),
    // D1: the step to schema 14 on a copy of the store, before it goes on the real one.
    ("schema version", "SELECT printf('%d', user_version) FROM pragma_user_version"),
    ("D1 groups: members_known announce not_member count", "SELECT printf('%d %d %d %d', members_known, announce, not_member, count(*)) FROM chat WHERE kind = 1 GROUP BY members_known, announce, not_member"),
    ("D1: drafts text_outbox_rows", "SELECT printf('%d %d', (SELECT count(*) FROM draft), (SELECT count(*) FROM outbox WHERE kind = 3))"),
    ("group members: named unnamed", "SELECT printf('%d %d', sum(p.saved_name IS NOT NULL OR p.push_name IS NOT NULL OR p.verified_name IS NOT NULL), sum(p.saved_name IS NULL AND p.push_name IS NULL AND p.verified_name IS NULL)) FROM (SELECT DISTINCT person_id FROM member) AS g JOIN person AS p ON p.person_id = g.person_id"),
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

/// How long opening a chat takes in the core, the first time after the store opens and again, for
/// the ten busiest chats (C2 test: the first open after a start took 110 to 190 ms). Times only.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn open_times() {
    let folder = PathBuf::from(std::env::var_os(FOLDER).expect("PEOPLE_INSPECT_FOLDER"));
    let database = folder.join("whatsapp_data.db");
    let key = Key::load_or_create(&folder.join("db.key.dpapi"), &[&database], ENTROPY).expect("the key");
    let store = Store::open(&database, key).expect("the store");
    let report = store
        .read(|c: &mut SqliteConnection| {
            let started = std::time::Instant::now();
            let chats = rows::<BigInt, i64>(c, "SELECT chat_id FROM chat ORDER BY rev DESC LIMIT 10", &[])?;
            let mut out = format!("picking the chats: {} ms (cold: nothing else read before)\nround chat_rank opening_us page_us people_us rows\n", started.elapsed().as_millis());
            for round in 1..=2 {
                for (rank, &chat) in chats.iter().enumerate() {
                    let t0 = std::time::Instant::now();
                    messages::opening(c, chat)?;
                    let t1 = std::time::Instant::now();
                    let page = messages::page(c, chat, Part::Newest, 40)?;
                    let t2 = std::time::Instant::now();
                    crate::engine::query::mentions::named(c, &page.messages)?;
                    let t3 = std::time::Instant::now();
                    out.push_str(&format!("{round} {rank} {} {} {} {}\n", (t1 - t0).as_micros(), (t2 - t1).as_micros(), (t3 - t2).as_micros(), page.messages.len()));
                }
            }
            Ok::<_, StoreError>(out)
        })
        .await
        .expect("read");
    println!("{report}");
    store.close().await;
}

/// How much room messages take beside media (plan C3, "Clearing a chat"): counts and bytes only.
const SPACE: &[(&str, &str)] = &[
    ("file: pages page_size", "SELECT printf('%d %d', (SELECT page_count FROM pragma_page_count), (SELECT page_size FROM pragma_page_size))"),
    ("tables by bytes on disk (dbstat)", "SELECT printf('%s %d', name, sum(pgsize)) FROM dbstat GROUP BY name ORDER BY sum(pgsize) DESC LIMIT 14"),
    ("messages: count text_bytes caption_bytes details_bytes preview_bytes", "SELECT printf('%d %d %d %d %d', count(*), coalesce(sum(length(CAST(text AS BLOB))), 0), coalesce(sum(length(CAST(caption AS BLOB))), 0), coalesce(sum(length(CAST(details AS BLOB))), 0), coalesce(sum(length(CAST(quoted_preview AS BLOB))), 0)) FROM message"),
    ("small pictures: count bytes", "SELECT printf('%d %d', count(*), coalesce(sum(length(jpeg)), 0)) FROM thumbnail"),
    ("media on WhatsApp by kind: kind count bytes", "SELECT printf('%d %d %d', m.kind, count(*), coalesce(sum(d.size), 0)) FROM media AS d JOIN message AS m ON m.msg_id = d.msg_id GROUP BY m.kind ORDER BY m.kind"),
    ("messages by age: last_30_days 31_to_365 older", "SELECT printf('%d %d %d', sum(ts_ms >= n - 30 * 86400000), sum(ts_ms < n - 30 * 86400000 AND ts_ms >= n - 365 * 86400000), sum(ts_ms < n - 365 * 86400000)) FROM message, (SELECT CAST(unixepoch('subsec') * 1000 AS INTEGER) AS n)"),
    ("media bytes by age: last_30_days 31_to_365 older", "SELECT printf('%d %d %d', coalesce(sum(CASE WHEN m.ts_ms >= n - 30 * 86400000 THEN d.size END), 0), coalesce(sum(CASE WHEN m.ts_ms < n - 30 * 86400000 AND m.ts_ms >= n - 365 * 86400000 THEN d.size END), 0), coalesce(sum(CASE WHEN m.ts_ms < n - 365 * 86400000 THEN d.size END), 0)) FROM media AS d JOIN message AS m ON m.msg_id = d.msg_id, (SELECT CAST(unixepoch('subsec') * 1000 AS INTEGER) AS n)"),
    ("busiest chats: messages", "SELECT printf('%d', count(*)) FROM message GROUP BY chat_id ORDER BY count(*) DESC LIMIT 5"),
    ("chats: count with_messages", "SELECT printf('%d %d', (SELECT count(*) FROM chat), (SELECT count(DISTINCT chat_id) FROM message))"),
];

pub(super) fn open_copy() -> Store {
    let folder = PathBuf::from(std::env::var_os(FOLDER).expect("PEOPLE_INSPECT_FOLDER"));
    let database = folder.join("whatsapp_data.db");
    let key = Key::load_or_create(&folder.join("db.key.dpapi"), &[&database], ENTROPY).expect("the key");
    Store::open(&database, key).expect("the store")
}

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn space() {
    let store = open_copy();
    let report = store
        .read(|c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in SPACE {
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

/// Whether the old core's cache (`cache.json` in the folder, a copy of `whatsapp_session.db.cache.json`)
/// has names for the group senders the store has none for, and where they come from. Counts only.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn old_names() {
    use std::collections::{HashMap, HashSet};
    let folder = PathBuf::from(std::env::var_os(FOLDER).expect("PEOPLE_INSPECT_FOLDER"));
    let old: serde_json::Value = serde_json::from_slice(&std::fs::read(folder.join("cache.json")).expect("cache.json")).expect("json");
    // A JID without its device part: "123:4@lid" is "123@lid".
    let bare = |jid: &str| match (jid.find(':'), jid.find('@')) {
        (Some(colon), Some(at)) if colon < at => format!("{}{}", &jid[..colon], &jid[at..]),
        _ => jid.to_owned(),
    };
    let map = |name: &str| -> HashMap<String, String> {
        old[name].as_object().map(|o| o.iter().filter_map(|(k, v)| Some((bare(k), v.as_str()?.trim().to_owned()))).filter(|(_, v)| !v.is_empty()).collect()).unwrap_or_default()
    };
    let (push, saved, lids) = (map("pushnames"), map("contact_names"), map("lid_mappings"));
    let mut from_messages: HashMap<String, String> = HashMap::new();
    for list in old["messages"].as_object().into_iter().flat_map(|o| o.values()) {
        for m in list.as_array().into_iter().flatten() {
            let (Some(id), Some(name)) = (m["senderId"].as_str(), m["senderName"].as_str()) else { continue };
            let name = name.trim();
            // A number shown in place of a name isn't one.
            if !name.is_empty() && !name.trim_start_matches('+').chars().all(|c| c.is_ascii_digit() || c == ' ') {
                from_messages.insert(bare(id), name.to_owned());
            }
        }
    }
    let store = open_copy();
    let (unnamed, named, names) = store
        .read(|c: &mut SqliteConnection| {
            let mut pick = |sql: &str| -> Result<Vec<(i64, String)>, StoreError> {
                Ok(rows::<Text, String>(c, sql, &[])?.into_iter().filter_map(|r| { let (a, b) = r.split_once('|')?; Some((a.parse().ok()?, b.to_owned())) }).collect())
            };
            let ids = "SELECT printf('%d|%s', p.person_id, j.jid) FROM person AS p JOIN person_jid AS j ON j.person_id = p.person_id WHERE p.person_id <> 0
                AND EXISTS (SELECT 1 FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id WHERE c.kind = 1 AND m.sender_key = p.person_id) AND ";
            let unnamed = pick(&format!("{ids} p.saved_name IS NULL AND p.verified_name IS NULL AND p.push_name IS NULL"))?;
            let named = pick(&format!("{ids} p.push_name IS NOT NULL AND p.saved_name IS NULL"))?;
            // Kept in memory to compare, never printed (SEC-LOG-01).
            let names = pick("SELECT printf('%d|%s', person_id, trim(push_name)) FROM person WHERE push_name IS NOT NULL AND saved_name IS NULL")?;
            Ok::<_, StoreError>((unnamed, named, names.into_iter().collect::<HashMap<i64, String>>()))
        })
        .await
        .expect("read");
    store.close().await;

    let group = |list: Vec<(i64, String)>| {
        let mut people: HashMap<i64, Vec<String>> = HashMap::new();
        for (person, jid) in list {
            let jid = bare(&jid);
            let other = lids.get(&jid).cloned();
            let ids = people.entry(person).or_default();
            ids.push(jid);
            ids.extend(other);
        }
        people
    };
    let find = |ids: &[String], names: &HashMap<String, String>| ids.iter().find_map(|id| names.get(id).cloned());
    let unnamed = group(unnamed);
    let (mut by_push, mut by_saved, mut by_message, mut any) = (0, 0, 0, HashSet::new());
    for (person, ids) in &unnamed {
        if find(ids, &push).is_some() { by_push += 1; any.insert(*person); }
        if find(ids, &saved).is_some() { by_saved += 1; any.insert(*person); }
        if find(ids, &from_messages).is_some() { by_message += 1; any.insert(*person); }
    }
    let named = group(named);
    let (mut same, mut differs, mut missing) = (0, 0, 0);
    for (person, ids) in &named {
        match find(ids, &push) {
            Some(old) if names.get(person) == Some(&old) => same += 1,
            Some(_) => differs += 1,
            None => missing += 1,
        }
    }
    println!("old cache: push_names {} saved_names {} lid_mappings {} senders_named_in_messages {}", push.len(), saved.len(), lids.len(), from_messages.len());
    println!("unnamed group senders {}: old_push_name {by_push} old_saved_name {by_saved} old_message_name {by_message} any {}", unnamed.len(), any.len());
    println!("push-named group senders {}: old_same {same} old_differs {differs} old_has_none {missing}", named.len());
}

/// Whether the store has a chosen name for some unsaved people of chats of two (C3b retest: the
/// header showed their number without "~name"). The numbers come from `PEOPLE_INSPECT_NUMBERS`
/// (digits, comma-separated) and are never printed: each line is the number's place in that list
/// and flags or counts. Then the same flags over all unsaved people with a chat of two.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn unsaved_people() {
    let numbers = std::env::var("PEOPLE_INSPECT_NUMBERS").unwrap_or_default();
    let numbers: Vec<String> = numbers.split(',').map(|n| n.chars().filter(char::is_ascii_digit).collect()).filter(|n: &String| n.len() >= 8).collect();
    let store = open_copy();
    let report = store
        .read(move |c: &mut SqliteConnection| {
            let live = "((SELECT min(day) FROM counter) + 1) * 86400000";
            let flags = format!(
                "printf('people %d saved %d first %d push %d verified %d hidden %d lid %d pn %d chats %d incoming %d incoming_live %d newest_incoming_days %d push_in_history_names %d',
                    count(DISTINCT p.person_id), sum(p.saved_name IS NOT NULL), sum(p.first_name IS NOT NULL), sum(p.push_name IS NOT NULL),
                    sum(p.verified_name IS NOT NULL), sum(p.hidden_number IS NOT NULL), sum(p.lid IS NOT NULL), sum(p.pn IS NOT NULL),
                    (SELECT count(*) FROM chat AS c WHERE c.person_id IN (SELECT person_id FROM s)),
                    (SELECT count(*) FROM message AS m WHERE m.sender_key IN (SELECT person_id FROM s)),
                    (SELECT count(*) FROM message AS m WHERE m.sender_key IN (SELECT person_id FROM s) AND m.ts_ms >= {live}),
                    coalesce((SELECT (CAST(unixepoch('subsec') * 1000 AS INTEGER) - max(m.ts_ms)) / 86400000 FROM message AS m WHERE m.sender_key IN (SELECT person_id FROM s)), -1),
                    (SELECT count(*) FROM counter WHERE name = 'history_push_names'))"
            );
            let mut out = String::new();
            for (place, number) in numbers.iter().enumerate() {
                let sql = format!(
                    "WITH s AS (SELECT DISTINCT j.person_id FROM person_jid AS j WHERE j.jid LIKE '{number}@%' OR j.jid LIKE '{number}:%'
                                UNION SELECT person_id FROM person WHERE pn LIKE '{number}@%')
                     SELECT {flags} FROM person AS p WHERE p.person_id IN (SELECT person_id FROM s)"
                );
                for line in rows::<Text, String>(c, &sql, &[])? {
                    out.push_str(&format!("number {place}: {line}\n"));
                }
            }
            let all = format!(
                "WITH s AS (SELECT c.person_id FROM chat AS c JOIN person AS p ON p.person_id = c.person_id WHERE c.kind = 0 AND p.person_id <> 0 AND p.saved_name IS NULL)
                 SELECT printf('unsaved with a chat of two: %d, push %d, verified %d, hidden %d, none %d, none_with_incoming %d, none_with_incoming_live %d',
                    count(*), sum(p.push_name IS NOT NULL), sum(p.verified_name IS NOT NULL), sum(p.hidden_number IS NOT NULL),
                    sum(p.push_name IS NULL AND p.verified_name IS NULL),
                    sum(p.push_name IS NULL AND p.verified_name IS NULL AND EXISTS (SELECT 1 FROM message AS m WHERE m.sender_key = p.person_id)),
                    sum(p.push_name IS NULL AND p.verified_name IS NULL AND EXISTS (SELECT 1 FROM message AS m WHERE m.sender_key = p.person_id AND m.ts_ms >= {live})))
                 FROM person AS p WHERE p.person_id IN (SELECT person_id FROM s)"
            );
            for line in rows::<Text, String>(c, &all, &[])? {
                out.push_str(&format!("{line}\n"));
            }
            for line in rows::<Text, String>(c, "SELECT printf('counter %s %d', name, sum(value)) FROM counter WHERE name IN ('history_push_names', 'phone_changes', 'played_on_pc', 'masked_numbers') GROUP BY name", &[])? {
                out.push_str(&format!("{line}\n"));
            }
            Ok::<_, StoreError>(out)
        })
        .await
        .expect("read");
    println!("{report}");
    store.close().await;
}
/// C4 retest 2: the Archived row counts 15 fewer than the phone's, and reactions to calls never show.
/// Counts and kinds only (SEC-LOG-01).
const ARCHIVED_AND_CALLS: &[(&str, &str)] = &[
    ("archived flag by folder: archived folder kind count counted", "SELECT printf('%d %d %d %d %d', archived, folder, kind, count(*), sum(unread > 0 OR marked_unread)) FROM chat WHERE archived = 1 OR folder = 2 GROUP BY archived, folder, kind"),
    ("archived and counted: unread_older_only after_read_only both marked_only", "SELECT printf('%d %d %d %d', sum(unread_older > 0 AND unread = unread_older), sum(unread_older = 0 AND unread > 0), sum(unread_older > 0 AND unread > unread_older), sum(unread = 0 AND marked_unread)) FROM chat WHERE folder = 2"),
    ("archived, not counted: newest_from_others newest_mine newest_call_or_notice no_message", "SELECT printf('%d %d %d %d',
        sum(n.kind IS NOT NULL AND n.kind NOT IN (0, 16) AND n.sender_key <> 0), sum(n.kind IS NOT NULL AND n.kind NOT IN (0, 16) AND n.sender_key = 0),
        sum(n.kind IN (0, 16)), sum(n.kind IS NULL))
        FROM chat AS c LEFT JOIN message AS n ON n.msg_id = (SELECT m.msg_id FROM message AS m WHERE m.chat_id = c.chat_id AND m.deleted_for_me = 0 ORDER BY m.ts_ms DESC, m.msg_id DESC LIMIT 1)
        WHERE c.folder = 2 AND c.unread = 0 AND c.marked_unread = 0"),
    ("archived, not counted, newest from others: read_point_set read_point_at_newest days_since_newest<=2 <=7 older", "SELECT printf('%d %d %d %d %d', sum(c.read_ts_ms > 0), sum((c.read_ts_ms, c.read_msg_id) >= (n.ts_ms, n.msg_id)),
        sum(n.ts_ms >= now - 2 * 86400000), sum(n.ts_ms < now - 2 * 86400000 AND n.ts_ms >= now - 7 * 86400000), sum(n.ts_ms < now - 7 * 86400000))
        FROM chat AS c JOIN message AS n ON n.msg_id = (SELECT m.msg_id FROM message AS m WHERE m.chat_id = c.chat_id AND m.deleted_for_me = 0 AND m.kind NOT IN (0, 16) ORDER BY m.ts_ms DESC, m.msg_id DESC LIMIT 1),
             (SELECT CAST(unixepoch('subsec') * 1000 AS INTEGER) AS now)
        WHERE c.folder = 2 AND c.unread = 0 AND c.marked_unread = 0 AND n.sender_key <> 0"),
    ("archived, not counted, newest from others: newest_after_link received_live", "SELECT printf('%d %d', sum(n.ts_ms >= ((SELECT min(day) FROM counter) + 1) * 86400000), sum(n.ts_source = 0 AND n.local_ts_ms - n.ts_ms < 600000))
        FROM chat AS c JOIN message AS n ON n.msg_id = (SELECT m.msg_id FROM message AS m WHERE m.chat_id = c.chat_id AND m.deleted_for_me = 0 AND m.kind NOT IN (0, 16) ORDER BY m.ts_ms DESC, m.msg_id DESC LIMIT 1)
        WHERE c.folder = 2 AND c.unread = 0 AND c.marked_unread = 0 AND n.sender_key <> 0"),
    ("merged chats and people", "SELECT printf('%d %d', (SELECT count(*) FROM merged_chat), (SELECT count(*) FROM merged_person))"),
    ("counters about reading, archiving and app state, all days", "SELECT printf('%s %d', name, sum(value)) FROM counter WHERE name LIKE '%read%' OR name LIKE '%archiv%' OR name LIKE '%unread%' OR name LIKE '%state%' OR name LIKE '%mark%' GROUP BY name ORDER BY name"),
    ("calls: type with_seconds count", "SELECT printf('%s %d %d', json_extract(details, '$.type'), json_extract(details, '$.seconds') IS NOT NULL, count(*)) FROM message WHERE kind = 16 AND lower(json_extract(details, '$.type')) GLOB 'call_*' GROUP BY json_extract(details, '$.type'), json_extract(details, '$.seconds') IS NOT NULL"),
    ("calls: mine count", "SELECT printf('%d %d', sender_key = 0, count(*)) FROM message WHERE kind = 16 AND json_extract(details, '$.type') LIKE '%call%' GROUP BY sender_key = 0"),
    ("counters about calls, all days", "SELECT printf('%s %d', name, sum(value)) FROM counter WHERE name LIKE '%call%' GROUP BY name"),
    ("waiting rows: count with_reactions id_of_a_call", "SELECT printf('%d %d %d', count(*), sum(EXISTS (SELECT 1 FROM reaction AS r WHERE r.msg_id = m.msg_id)),
        sum(EXISTS (SELECT 1 FROM message AS k WHERE k.chat_id = m.chat_id AND k.wa_id = 'call-' || m.wa_id))) FROM message AS m WHERE m.kind = 0"),
    ("waiting rows with reactions: mine_reaction days_old<=2 id_length", "SELECT printf('%d %d %d', r.sender_key = 0, r.ts_ms >= CAST(unixepoch('subsec') * 1000 AS INTEGER) - 2 * 86400000, length(m.wa_id)) FROM message AS m JOIN reaction AS r ON r.msg_id = m.msg_id WHERE m.kind = 0 ORDER BY r.ts_ms DESC LIMIT 20"),
    ("call notices: id_length", "SELECT printf('%d %d', length(wa_id) - 5, count(*)) FROM message WHERE wa_id LIKE 'call-%' GROUP BY length(wa_id)"),
];

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn archived_and_calls() {
    let store = open_copy();
    let report = store
        .read(|c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in ARCHIVED_AND_CALLS {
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

/// The kinds of messages People can't show yet and of notices, for plan-09 C4 (Meta AI replies,
/// business messages, calls). Kinds, field numbers, notice types and counts only (SEC-LOG-01).
const TYPES: &[(&str, &str)] = &[
    ("unsupported: fields count", "SELECT printf('%s %d', coalesce(json_extract(details, '$.fields'), '-'), count(*)) FROM message WHERE kind = 17 GROUP BY json_extract(details, '$.fields') ORDER BY count(*) DESC LIMIT 30"),
    ("notices: type count", "SELECT printf('%s %d', coalesce(json_extract(details, '$.type'), '-'), count(*)) FROM message WHERE kind = 16 GROUP BY json_extract(details, '$.type') ORDER BY count(*) DESC LIMIT 60"),
    ("counters about calls, all days", "SELECT printf('%s %d', name, sum(value)) FROM counter WHERE name LIKE '%call%' GROUP BY name"),
    ("whatsapp's own accounts: which chat_kind mine kind fields count", "SELECT printf('%s %d %d %d %s %d', CASE WHEN j.jid LIKE '13135550002@%' THEN 'meta_ai' WHEN j.jid LIKE '0@%' THEN 'whatsapp' ELSE 'bot' END, c.kind, m.sender_key = 0, m.kind, coalesce(json_extract(m.details, '$.fields'), '-'), count(*))
        FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id JOIN person_jid AS j ON j.person_id = c.person_id
        WHERE j.jid LIKE '13135550002@%' OR j.jid LIKE '0@%' OR j.jid LIKE '%@bot' GROUP BY j.jid, c.kind, m.sender_key = 0, m.kind, json_extract(m.details, '$.fields')"),
    ("their ids: which kind", "SELECT printf('%s %s', CASE WHEN jid LIKE '13135550002@%' THEN 'meta_ai' WHEN jid LIKE '0@%' THEN 'whatsapp' ELSE 'bot' END, substr(jid, instr(jid, '@'))) FROM person_jid WHERE jid LIKE '13135550002@%' OR jid LIKE '0@%' OR jid LIKE '%@bot'"),
    ("their pictures: which picture_kind has_file asked", "SELECT printf('%s %d %d %d', CASE WHEN j.jid LIKE '13135550002@%' THEN 'meta_ai' WHEN j.jid LIKE '0@%' THEN 'whatsapp' ELSE 'bot' END, v.kind, v.local_path IS NOT NULL, v.asked_ms > 0)
        FROM person_jid AS j JOIN picture AS v ON v.kind = 0 AND v.owner_id = j.person_id WHERE j.jid LIKE '13135550002@%' OR j.jid LIKE '0@%' OR j.jid LIKE '%@bot'"),
    ("their edits: edited revoked count", "SELECT printf('%d %d %d', m.edited_ts_ms > 0, m.revoked, count(*)) FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id JOIN person_jid AS j ON j.person_id = c.person_id WHERE j.jid LIKE '13135550002@%' GROUP BY m.edited_ts_ms > 0, m.revoked"),
    ("texts with raw: count", "SELECT printf('%d', count(*)) FROM message WHERE kind = 1 AND raw IS NOT NULL"),
];

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn types() {
    let store = open_copy();
    let report = store
        .read(|c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in TYPES {
                out.push_str(&format!("== {title}\n"));
                match rows::<Text, String>(c, sql, &[]) {
                    Ok(lines) => lines.iter().for_each(|line| out.push_str(&format!("{line}\n"))),
                    Err(error) => out.push_str(&format!("(failed: {error:?})\n")),
                }
            }
            // Business messages: how many have a template now, and their buttons' kinds.
            let raws = rows::<diesel::sql_types::Binary, Vec<u8>>(c, "SELECT raw FROM message WHERE kind = 1 AND raw IS NOT NULL", &[])?;
            let mut kinds = std::collections::BTreeMap::<String, usize>::new();
            let mut with = 0;
            for raw in &raws {
                if let Some(template) = crate::engine::ingest::templates::template(raw) {
                    with += 1;
                    for part in ["title", "footer"] {
                        if template[part].is_string() {
                            *kinds.entry(part.to_owned()).or_default() += 1;
                        }
                    }
                    for button in template["buttons"].as_array().into_iter().flatten() {
                        *kinds.entry(format!("button_{}", button["kind"].as_str().unwrap_or("-"))).or_default() += 1;
                    }
                }
            }
            out.push_str(&format!("== business: texts_with_raw {} with_template {with} parts {kinds:?}\n", raws.len()));
            Ok::<_, StoreError>(out)
        })
        .await
        .expect("read");
    println!("{report}");
    store.close().await;
}
/// The schema update on a copy of the real store (C4 retest 2): counts before and after, the
/// integrity check, how long the open with the update takes, and that a second open changes nothing.
const UPDATE_COUNTS: &str = "SELECT printf('version=%d chats=%d messages=%d reactions=%d calls=%d calls_named_call_dash=%d waiting=%d unread_chats=%d unread_archived=%d max_rev=%d',
    (SELECT user_version FROM pragma_user_version), (SELECT count(*) FROM chat), (SELECT count(*) FROM message), (SELECT count(*) FROM reaction),
    (SELECT count(*) FROM message WHERE kind = 16 AND lower(json_extract(details, '$.type')) GLOB 'call_*'),
    (SELECT count(*) FROM message WHERE kind = 16 AND wa_id LIKE 'call-%'), (SELECT count(*) FROM message WHERE kind = 0),
    (SELECT count(*) FROM chat WHERE unread > 0 OR marked_unread), (SELECT count(*) FROM chat WHERE folder = 2 AND (unread > 0 OR marked_unread)),
    (SELECT coalesce(max(rev), 0) FROM message))";

fn update_look(database: &std::path::Path, key: &Key) -> String {
    let mut c = crate::engine::store::connect(database, key).expect("connect");
    let counts = rows::<Text, String>(&mut c, UPDATE_COUNTS, &[]).expect("counts");
    let integrity = rows::<Text, String>(&mut c, "SELECT integrity_check FROM pragma_integrity_check", &[]).expect("integrity");
    let keys = rows::<Text, String>(&mut c, "SELECT printf('foreign_key_problems=%d', count(*)) FROM pragma_foreign_key_check", &[]).expect("foreign keys");
    // Schema 11: the "Someone" notices the server may name, and their groups, asked about when opened.
    let someone = "SELECT printf('someone_notices=%d', count(*)) FROM message WHERE kind = 16 AND json_valid(details) AND json_extract(details, '$.by') = 'unknown'
        AND json_extract(details, '$.type') IN ('GROUP_CREATE', 'GROUP_CHANGE_SUBJECT', 'GROUP_CHANGE_DESCRIPTION')";
    let someone = rows::<Text, String>(&mut c, someone, &[]).expect("someone").join("");
    let due = "SELECT printf('groups_to_ask=%d', count(*)) FROM chat WHERE notices_ask = 1";
    let due = rows::<Text, String>(&mut c, due, &[]).map_or_else(|_| "groups_to_ask=-".to_owned(), |due| due.join(""));
    // Schema 15 (D2): drafts listed in the chat list, and drafts with a reply.
    let drafts = "SELECT printf('drafts=%d listed=%d listed_as_typed=%d with_reply=%d', count(*), count(listed_text), sum(listed_text IS text), count(quoted_msg_id)) FROM draft";
    let drafts = rows::<Text, String>(&mut c, drafts, &[]).map_or_else(|_| "drafts=-".to_owned(), |drafts| drafts.join(""));
    format!("{} {someone} {due} {drafts} integrity={} {}", counts.join(" "), integrity.join(","), keys.join(" "))
}

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn schema_update() {
    let folder = PathBuf::from(std::env::var_os(FOLDER).expect("PEOPLE_INSPECT_FOLDER"));
    let database = folder.join("whatsapp_data.db");
    let key = Key::load_or_create(&folder.join("db.key.dpapi"), &[&database], ENTROPY).expect("the key");
    println!("before: {}", update_look(&database, &key));
    for open in ["first open (updates)", "second open"] {
        let started = std::time::Instant::now();
        let store = Store::open(&database, key.clone()).expect("the store");
        let opened = started.elapsed();
        store.close().await;
        println!("{open}: open {} ms, open and close {} ms", opened.as_millis(), started.elapsed().as_millis());
        println!("after {open}: {}", update_look(&database, &key));
    }
}
/// C4 retest 3 (25 Dec): whether the phone's call log reached the store and found its calls, and
/// whether the archived chats the phone counts and People doesn't have notices after the read place.
const CALLS_AND_NOTICES: &[(&str, &str)] = &[
    ("call counters by day: day name value", "SELECT printf('day-%d %s %d', day - (SELECT max(day) FROM counter), name, value) FROM counter
        WHERE name LIKE '%call%' ORDER BY day, name"),
    ("calls: type has_seconds mine hours_ago id_len", "SELECT printf('%s %d %d %d %d', json_extract(details, '$.type'), json_extract(details, '$.seconds') IS NOT NULL, sender_key = 0,
        (CAST(unixepoch('subsec') * 1000 AS INTEGER) - ts_ms) / 3600000, length(wa_id)) FROM message
        WHERE kind = 16 AND lower(json_extract(details, '$.type')) GLOB 'call_*' ORDER BY ts_ms"),
    ("archived, not counted, with notices after the read place: chats", "SELECT printf('%d', count(*)) FROM chat AS c WHERE c.folder = 2 AND c.unread = 0 AND c.marked_unread = 0
        AND EXISTS (SELECT 1 FROM message AS m WHERE m.chat_id = c.chat_id AND m.kind = 16 AND (m.ts_ms, m.msg_id) > (c.read_ts_ms, c.read_msg_id))"),
    ("those notices by type: kind_of_chat type mine count", "SELECT printf('%d %s %d %d', c.kind, json_extract(m.details, '$.type'), m.sender_key = 0, count(*)) FROM chat AS c JOIN message AS m ON m.chat_id = c.chat_id
        WHERE c.folder = 2 AND c.unread = 0 AND c.marked_unread = 0 AND m.kind = 16 AND (m.ts_ms, m.msg_id) > (c.read_ts_ms, c.read_msg_id)
        GROUP BY c.kind, json_extract(m.details, '$.type'), m.sender_key = 0 ORDER BY count(*) DESC"),
    ("archived, not counted, newest is a notice: kind_of_chat type mine count", "SELECT printf('%d %s %d %d', c.kind, json_extract(m.details, '$.type'), m.sender_key = 0, count(*)) FROM chat AS c
        JOIN message AS m ON m.msg_id = (SELECT n.msg_id FROM message AS n WHERE n.chat_id = c.chat_id AND n.kind <> 0 ORDER BY n.ts_ms DESC, n.msg_id DESC LIMIT 1)
        WHERE c.folder = 2 AND c.unread = 0 AND c.marked_unread = 0 AND m.kind = 16 GROUP BY c.kind, json_extract(m.details, '$.type'), m.sender_key = 0 ORDER BY count(*) DESC"),
    ("all chats, counted, with notices after the read place: count", "SELECT printf('%d', count(*)) FROM chat AS c WHERE (c.unread > 0 OR c.marked_unread)
        AND EXISTS (SELECT 1 FROM message AS m WHERE m.chat_id = c.chat_id AND m.kind = 16 AND (m.ts_ms, m.msg_id) > (c.read_ts_ms, c.read_msg_id))"),
    ("notice types in the store: type count", "SELECT printf('%s %d', json_extract(details, '$.type'), count(*)) FROM message WHERE kind = 16 GROUP BY json_extract(details, '$.type') ORDER BY count(*) DESC LIMIT 40"),
    ("what was skipped, all days: name value", "SELECT printf('%s %d', name, sum(value)) FROM counter WHERE name LIKE 'later_%' OR name LIKE 'skipped%' OR name = 'protocol' GROUP BY name ORDER BY name"),
    ("pins skipped by day: day value", "SELECT printf('day-%d %d', day - (SELECT max(day) FROM counter), value) FROM counter WHERE name = 'later_pin_in_chat' ORDER BY day"),
    ("archived counted: total", "SELECT printf('%d', count(*)) FROM chat WHERE folder = 2 AND (unread > 0 OR marked_unread)"),
    ("archived chats by folder: folder kind count", "SELECT printf('%d %d %d', folder, kind, count(*)) FROM chat WHERE archived GROUP BY folder, kind"),
    ("archived, not counted, anything after the read place: kind mine deleted count", "SELECT printf('%d %d %d %d', m.kind, m.sender_key = 0, m.deleted_for_me, count(DISTINCT c.chat_id)) FROM chat AS c JOIN message AS m ON m.chat_id = c.chat_id
        WHERE c.archived AND c.unread = 0 AND NOT c.marked_unread AND (m.ts_ms, m.msg_id) > (c.read_ts_ms, c.read_msg_id) GROUP BY m.kind, m.sender_key = 0, m.deleted_for_me"),
    ("archived, not counted: read place zero, unread_older, history_complete", "SELECT printf('%d %d %d %d', c.read_ts_ms = 0, c.unread_older > 0, c.history_complete, count(*)) FROM chat AS c
        WHERE c.archived AND c.unread = 0 AND NOT c.marked_unread GROUP BY c.read_ts_ms = 0, c.unread_older > 0, c.history_complete"),
    ("archived, not counted, newest message by someone else after the newest of mine: count", "SELECT printf('%d', count(*)) FROM chat AS c WHERE c.archived AND c.unread = 0 AND NOT c.marked_unread
        AND (SELECT max(ts_ms) FROM message WHERE chat_id = c.chat_id AND sender_key <> 0 AND kind NOT IN (0, 16)) > coalesce((SELECT max(ts_ms) FROM message WHERE chat_id = c.chat_id AND sender_key = 0), 0)"),
    ("archived, counted: unread from history vs counted here: older>0 count", "SELECT printf('%d %d', unread_older > 0, count(*)) FROM chat WHERE archived AND (unread > 0 OR marked_unread) GROUP BY unread_older > 0"),
    ("archived, not counted, others newer than mine: kind_of_chat, read place set, count", "SELECT printf('%d %d %d', c.kind, c.read_ts_ms > 0, count(*)) FROM chat AS c
        WHERE c.archived AND c.unread = 0 AND NOT c.marked_unread
        AND (SELECT max(ts_ms) FROM message WHERE chat_id = c.chat_id AND sender_key <> 0 AND kind NOT IN (0, 16)) > coalesce((SELECT max(ts_ms) FROM message WHERE chat_id = c.chat_id AND sender_key = 0), 0)
        GROUP BY c.kind, c.read_ts_ms > 0"),
    ("receipt reads by day: day name value", "SELECT printf('day-%d %s %d', day - (SELECT max(day) FROM counter), name, value) FROM counter WHERE name LIKE '%read%' AND day >= (SELECT max(day) FROM counter) - 2 ORDER BY day, name"),
];

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn calls_and_notices() {
    let store = open_copy();
    let report = store
        .read(|c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in CALLS_AND_NOTICES {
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