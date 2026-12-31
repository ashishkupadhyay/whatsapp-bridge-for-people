use super::sql::sql;
use super::*;
use crate::engine::testing::{ENTROPY, Folder, confirm, kill_folder, number, run_and_kill};
use diesel::sql_query;
use diesel::sql_types::Text;
use std::time::{Duration, Instant};

fn add_chats(c: &mut SqliteConnection, count: i64) -> Result<(), StoreError> {
    for id in 1..=count {
        c.batch_execute(&format!("INSERT INTO chat (chat_id, kind, jid) VALUES ({id}, 1, 'chat{id}')"))?;
    }
    Ok(())
}

/// One message, the way ingest will add it: a second delivery of the same message adds nothing.
fn add_message(c: &mut SqliteConnection, chat: i64, sender: i64, id: &str, at: i64, text: &str) -> Result<usize, StoreError> {
    let added = sql!(
        c,
        "INSERT INTO message (msg_id, chat_id, sender_key, wa_id, ts_ms, local_ts_ms, kind, text)
         VALUES ((SELECT value FROM meta WHERE key = 'next_msg_id'), ?, ?, ?, ?, ?, 1, ?)
         ON CONFLICT (chat_id, sender_key, wa_id) DO NOTHING",
        chat,
        sender,
        id,
        at,
        at,
        text,
    )?;
    if added > 0 {
        sql!(c, "UPDATE meta SET value = value + 1 WHERE key = 'next_msg_id'")?;
    }
    Ok(added)
}

#[tokio::test]
async fn nothing_readable_is_on_the_disk() {
    let folder = Folder::new("unreadable");
    let store = folder.open();
    store
        .write(|c| {
            add_chats(c, 1)?;
            add_message(c, 1, 0, "SECRETID", 5, "secret words in a message")
        })
        .await
        .expect("written");
    // While it is open the message is in the write-ahead log, afterwards in the database.
    let readable = || {
        std::fs::read_dir(&folder.0).expect("folder").flatten().filter(|f| f.path().is_file()).any(|file| {
            let bytes = std::fs::read(file.path()).unwrap_or_default();
            ["secret words", "SECRETID", "sender_key", "SQLite format"]
                .iter()
                .any(|text| bytes.windows(text.len()).any(|part| part == text.as_bytes()))
        })
    };
    assert!(!readable());
    store.close().await;
    assert!(!readable());

    let store = folder.open();
    assert_eq!(store.read(|c| number(c, "SELECT count(*) FROM message")).await.expect("read"), 1);
    store.close().await;
}

#[tokio::test]
async fn a_lost_or_foreign_key_is_reported_and_changes_nothing() {
    let folder = Folder::new("key");
    folder.open().close().await;
    let before = std::fs::read(folder.database()).expect("database");
    let key_file = folder.0.join("keys").join("db.key.dpapi");
    let wrapped = std::fs::read(&key_file).expect("key file");
    let load = |entropy: &[u8]| Key::load_or_create(&key_file, &[&folder.database()], entropy).err();

    assert!(matches!(load(b"another app"), Some(StoreError::KeyLost)));
    let mut damaged = wrapped.clone();
    let middle = damaged.len() / 2;
    damaged[middle] ^= 1;
    std::fs::write(&key_file, &damaged).expect("damage");
    assert!(matches!(load(ENTROPY), Some(StoreError::KeyLost)));
    std::fs::remove_file(&key_file).expect("remove");
    assert!(matches!(load(ENTROPY), Some(StoreError::KeyLost)), "no new key over an existing database");
    assert!(!key_file.exists());

    let other = Folder::new("other-key");
    let refused = Store::open(&folder.database(), other.key().expect("key")).err();
    assert!(matches!(refused, Some(StoreError::CannotDecrypt)));
    assert_eq!(std::fs::read(folder.database()).expect("database"), before);

    std::fs::write(&key_file, &wrapped).expect("restore");
    folder.open().close().await;
}

#[tokio::test]
async fn a_failed_write_leaves_nothing_and_the_store_goes_on() {
    let folder = Folder::new("rollback");
    let store = folder.open();
    let failed = store
        .write(|c| {
            add_chats(c, 1)?;
            Ok(sql_query("INSERT INTO nowhere VALUES (1)").execute(c)?)
        })
        .await;
    assert!(matches!(failed, Err(StoreError::Database(_))));
    let panicked = store
        .write(|c| {
            add_chats(c, 1)?;
            if number(c, "SELECT count(*) FROM chat")? == 1 { panic!("a bug in a handler (expected in this test)") }
            Ok(())
        })
        .await;
    assert!(matches!(panicked, Err(StoreError::Stopped)));
    assert_eq!(store.read(|c| number(c, "SELECT count(*) FROM chat")).await.expect("read"), 0);

    store.write(|c| add_chats(c, 1)).await.expect("the next write works");
    assert!(store.read(|c| add_chats(c, 2)).await.is_err(), "readers can't write");
    assert_eq!(store.read(|c| number(c, "SELECT count(*) FROM chat")).await.expect("read"), 1);
    store.close().await;
}

#[tokio::test]
async fn a_message_has_one_row_however_often_it_arrives() {
    let folder = Folder::new("once");
    let store = folder.open();
    let added = store
        .write(|c| {
            add_chats(c, 2)?;
            let mut added = Vec::new();
            // Mine twice, then the same ID from someone else and in another chat.
            for (chat, sender) in [(1, 0), (1, 0), (1, 7), (2, 0), (1, 7)] {
                added.push(add_message(c, chat, sender, "SAME", 5, "hello")?);
            }
            Ok(added)
        })
        .await
        .expect("written");
    assert_eq!(added, [1, 0, 1, 1, 0]);
    store.close().await;
}

#[derive(QueryableByName)]
struct Plan {
    #[diesel(sql_type = Text)]
    detail: String,
}

#[tokio::test]
async fn the_lists_read_from_their_index_without_sorting() {
    let folder = Folder::new("plans");
    let store = folder.open();
    for (index, sql) in [
        (
            "chat_list",
            "SELECT chat_id FROM chat WHERE folder = 1 AND (pinned_ts_ms, last_ts_ms, chat_id) < (9, 9, 9)
             ORDER BY pinned_ts_ms DESC, last_ts_ms DESC, chat_id DESC LIMIT 50",
        ),
        (
            "message_page",
            "SELECT * FROM message WHERE chat_id = 1 AND (ts_ms, msg_id) < (9, 9) ORDER BY ts_ms DESC, msg_id DESC LIMIT 40",
        ),
        ("sqlite_autoindex_message_1", "SELECT * FROM message WHERE chat_id = 1 AND sender_key = 0 AND wa_id = 'A'"),
        ("outbox_chat", "SELECT * FROM outbox WHERE chat_id = 1 ORDER BY outbox_id LIMIT 1"),
    ] {
        let plan = store
            .read(move |c| Ok(sql_query(format!("EXPLAIN QUERY PLAN {sql}")).load::<Plan>(c)?))
            .await
            .expect("plan")
            .into_iter()
            .map(|step| step.detail)
            .collect::<Vec<_>>()
            .join("; ");
        assert!(plan.contains(index) && !plan.contains("SCAN") && !plan.contains("TEMP"), "{index}: {plan}");
    }
    store.close().await;
}

#[tokio::test]
async fn search_follows_every_change() {
    let folder = Folder::new("search");
    let store = folder.open();
    let hits = |word: &'static str| {
        store.read(move |c| number(c, &format!("SELECT count(*) FROM message_fts WHERE message_fts MATCH '{word}'")))
    };
    let run = |sql: &'static str| store.write(move |c| Ok(c.batch_execute(sql)?));
    store
        .write(|c| {
            add_chats(c, 1)?;
            add_message(c, 1, 0, "A", 5, "Café tomorrow")
        })
        .await
        .expect("written");
    assert_eq!(hits("cafe").await.expect("found"), 1, "accents don't matter");

    run("INSERT INTO media (msg_id, file_name) VALUES (1, 'invoice.pdf')").await.expect("file");
    assert_eq!((hits("invoice").await.expect("file"), hits("cafe").await.expect("text")), (1, 1));
    run("UPDATE message SET text = 'Cinema tomorrow'").await.expect("edit");
    assert_eq!((hits("cafe").await.expect("old"), hits("cinema").await.expect("new")), (0, 1));
    assert_eq!(hits("invoice").await.expect("file"), 1);
    run("DELETE FROM chat").await.expect("delete");
    assert_eq!((hits("cinema").await.expect("text"), hits("invoice").await.expect("file")), (0, 0));
    run("INSERT INTO message_fts (message_fts) VALUES ('integrity-check')").await.expect("the index is sound");
    store.close().await;
}

#[test]
fn a_failed_or_newer_schema_leaves_the_database_alone() {
    let folder = Folder::new("schema");
    let mut c = connect(&folder.database(), &folder.key().expect("key")).expect("open");
    let one = "CREATE TABLE a (x); INSERT INTO a VALUES (1);";
    let version = |c: &mut SqliteConnection| number(c, "PRAGMA user_version").expect("version");

    migrate(&mut c, &[one]).expect("step 1");
    assert!(migrate(&mut c, &[one, "CREATE TABLE b (x)", "not sql"]).is_err());
    assert_eq!((version(&mut c), number(&mut c, "SELECT count(*) FROM sqlite_master").expect("tables")), (1, 1));

    migrate(&mut c, &[one, "ALTER TABLE a ADD COLUMN y"]).expect("step 2 only");
    migrate(&mut c, &[one, "ALTER TABLE a ADD COLUMN y"]).expect("nothing to do");
    assert_eq!((version(&mut c), number(&mut c, "SELECT count(*) FROM a").expect("rows")), (2, 1));
    assert!(matches!(migrate(&mut c, &[one]), Err(StoreError::TooNew)));
    assert_eq!(version(&mut c), 2);
}

/// The newest version: a store that went through every step has it.
fn newest() -> i64 {
    i64::try_from(MIGRATIONS.len()).expect("steps")
}

/// Stage C2's version 2, on a store that stage C1 made.
#[tokio::test]
async fn version_2_keeps_what_was_there_and_asks_for_the_contacts_again() {
    let folder = Folder::new("schema-v2");
    let mut c = connect(&folder.database(), &folder.key().expect("key")).expect("open");
    migrate(&mut c, &MIGRATIONS[..1]).expect("version 1");
    let filled = "INSERT INTO person (lid, saved_name) VALUES ('71111@lid', 'Ana');
        INSERT INTO app_state_version VALUES ('critical_unblock_low', 7, 1), ('regular', 9, 1);";
    c.batch_execute(filled).expect("filled");
    drop(c);

    let store = folder.open();
    let checks = store.read(|c| {
        Ok([
            "PRAGMA user_version",
            "SELECT count(*) FROM sqlite_master WHERE name IN ('chat_changes', 'person_changes')",
            "SELECT count(*) FROM person WHERE saved_name = 'Ana' AND first_name IS NULL",
            "SELECT version FROM app_state_version WHERE collection = 'critical_unblock_low'",
            "SELECT version FROM app_state_version WHERE collection = 'regular'",
        ]
        .map(|sql| number(c, sql).expect(sql)))
    });
    assert_eq!(checks.await.expect("read"), [newest(), 2, 1, -1, 9], "the contacts come again, the rest stays");
    store.close().await;
}

/// Version 3: messages to oneself from another device become read; nothing else changes.
#[tokio::test]
async fn version_3_shows_messages_to_oneself_read() {
    let folder = Folder::new("schema-v3");
    let mut c = connect(&folder.database(), &folder.key().expect("key")).expect("open");
    migrate(&mut c, &MIGRATIONS[..2]).expect("version 2");
    let filled = "INSERT INTO person (person_id, lid) VALUES (5, '71111@lid');
        INSERT INTO chat (chat_id, kind, person_id) VALUES (1, 0, 0), (2, 0, 5);
        INSERT INTO message (msg_id, chat_id, sender_key, wa_id, local_ts_ms, kind, ack) VALUES
            (1, 1, 0, 'A', 1, 1, 1), (2, 1, 0, 'B', 1, 1, 2), (3, 1, 0, 'C', 1, 1, 0),
            (4, 2, 0, 'D', 1, 1, 1), (5, 2, 5, 'E', 1, 1, 0);";
    c.batch_execute(filled).expect("filled");
    drop(c);

    let store = folder.open();
    let acks = store.read(|c| {
        let version = number(c, "PRAGMA user_version").expect("version");
        let acks = number(c, "SELECT sum(ack * (CASE msg_id WHEN 1 THEN 10000 WHEN 2 THEN 1000 WHEN 3 THEN 100 WHEN 4 THEN 10 ELSE 1 END)) FROM message")
            .expect("acks");
        Ok((version, acks))
    });
    assert_eq!(acks.await.expect("read"), (newest(), 33010), "sent and delivered to oneself are read; pending and others stay");
    store.close().await;
}

/// Version 4 (C3a): files to download start from nothing, and groups' members are asked for again.
#[tokio::test]
async fn version_4_starts_the_media_from_nothing_and_asks_for_groups_again() {
    let folder = Folder::new("schema-v4");
    let mut c = connect(&folder.database(), &folder.key().expect("key")).expect("open");
    migrate(&mut c, &MIGRATIONS[..3]).expect("version 3");
    let filled = "INSERT INTO chat (chat_id, kind, jid, members_known) VALUES (1, 1, 'g1@g.us', 1), (2, 1, 'g2@g.us', 2);
        INSERT INTO chat (chat_id, kind, person_id, members_known) VALUES (3, 0, 0, 1);
        INSERT INTO message (msg_id, chat_id, sender_key, wa_id, local_ts_ms, kind) VALUES (1, 1, 0, 'A', 1, 2), (2, 1, 0, 'B', 1, 2);
        INSERT INTO media (msg_id, state, local_path) VALUES (1, 2, 'x.jpg'), (2, 3, NULL);";
    c.batch_execute(filled).expect("filled");
    drop(c);

    let store = folder.open();
    let checks = store.read(|c| {
        Ok([
            "SELECT user_version FROM pragma_user_version",
            "SELECT count(*) FROM media WHERE state = 0 AND local_path IS NULL AND used_ms = 0",
            "SELECT count(*) FROM sqlite_master WHERE name = 'media_here'",
            "SELECT group_concat(members_known, ',') FROM (SELECT members_known FROM chat ORDER BY chat_id)",
        ]
        .map(|sql| diesel::dsl::sql::<diesel::sql_types::Text>(&format!("SELECT CAST(({sql}) AS TEXT)")).get_result::<String>(c).ok()))
    });
    let expected = [newest().to_string().as_str(), "2", "1", "0,0,1"].map(|text| Some(text.to_owned()));
    assert_eq!(checks.await.expect("read"), expected, "the media start again; only groups are asked for again");
    store.close().await;
}

/// Version 5 (C3a retest, C3b): the larger previews and profile photos, empty; nothing else changes.
#[tokio::test]
async fn version_5_adds_previews_and_pictures_and_keeps_the_rest() {
    let folder = Folder::new("schema-v5");
    let mut c = connect(&folder.database(), &folder.key().expect("key")).expect("open");
    migrate(&mut c, &MIGRATIONS[..4]).expect("version 4");
    let filled = "INSERT INTO chat (chat_id, kind, person_id) VALUES (1, 0, 0);
        INSERT INTO message (msg_id, chat_id, sender_key, wa_id, local_ts_ms, kind) VALUES (1, 1, 0, 'A', 1, 1);";
    c.batch_execute(filled).expect("filled");
    drop(c);

    let store = folder.open();
    let checks = store.read(|c| {
        Ok([
            "PRAGMA user_version",
            "SELECT count(*) FROM message",
            "SELECT count(*) FROM preview",
            "SELECT count(*) FROM picture",
        ]
        .map(|sql| number(c, sql).expect(sql)))
    });
    assert_eq!(checks.await.expect("read"), [newest(), 1, 0, 0]);
    store.close().await;
}

/// Version 6 (C3b retest 3): a file the phone no longer had is remembered from now on, and a
/// partly hidden number kept as a chosen name moves to `hidden_number`; real names stay.
#[tokio::test]
async fn version_6_remembers_lost_files_and_drops_hidden_numbers_kept_as_names() {
    let folder = Folder::new("schema-v6");
    let mut c = connect(&folder.database(), &folder.key().expect("key")).expect("open");
    migrate(&mut c, &MIGRATIONS[..5]).expect("version 5");
    let filled = "INSERT INTO person (person_id, push_name) VALUES (1, '+91·······61'), (2, '~ +44 •••• •••• 07'), (3, 'Ana · Work'),
            (4, 'Ana'), (5, '2024'), (6, '★ 12 ★'), (7, '•'), (8, '+91\u{00A0}·····61');
        INSERT INTO chat (chat_id, kind, person_id) VALUES (1, 0, 4);
        INSERT INTO message (msg_id, chat_id, sender_key, wa_id, local_ts_ms, kind) VALUES (1, 1, 4, 'A', 1, 2), (2, 1, 4, 'B', 1, 2);
        INSERT INTO media (msg_id, state) VALUES (1, 4), (2, 3);";
    c.batch_execute(filled).expect("filled");
    drop(c);

    let store = folder.open();
    let checks = store.read(|c| {
        Ok([
            "SELECT user_version FROM pragma_user_version",
            "SELECT group_concat(person_id) FROM (SELECT person_id FROM person WHERE push_name IS NULL AND person_id <> 0 ORDER BY person_id)",
            "SELECT count(*) FROM media WHERE failed_ms > 0 AND state = 4",
            "SELECT count(*) FROM media WHERE failed_ms = 0 AND state = 3",
            "SELECT count(*) FROM person WHERE hidden_number IS NOT NULL",
            "SELECT hidden_number FROM person WHERE person_id = 2",
        ]
        .map(|sql| diesel::dsl::sql::<Text>(&format!("SELECT CAST(({sql}) AS TEXT)")).get_result::<String>(c).ok()))
    });
    let expected = [newest().to_string().as_str(), "1,2,8", "1", "1", "3", "+44 •••• •••• 07"].map(|text| Some(text.to_owned()));
    assert_eq!(checks.await.expect("read"), expected, "only the hidden numbers go, to show only without a name");
    store.close().await;
}

/// Version 9 (C4 retest): the history's group notices stored as the user's own say they don't know who;
/// live ones, joins named in their values, one-to-one chats and other people's notices stay.
#[tokio::test]
async fn version_9_marks_group_notices_whose_person_is_unknown() {
    let folder = Folder::new("schema-v9");
    let mut c = connect(&folder.database(), &folder.key().expect("key")).expect("open");
    migrate(&mut c, &MIGRATIONS[..8]).expect("version 8");
    let filled = r#"INSERT INTO person (person_id) VALUES (1);
        INSERT INTO chat (chat_id, kind, person_id, jid) VALUES (1, 1, NULL, 'g@g.us'), (2, 0, 1, NULL);
        INSERT INTO message (msg_id, chat_id, sender_key, wa_id, local_ts_ms, kind, details) VALUES
            (1, 1, 0, 'A', 1, 16, '{"type":"GROUP_CREATE","values":["Trip"]}'),
            (2, 1, 0, 'B', 1, 16, '{"type":"GROUP_PARTICIPANT_ADD","values":["1@lid"]}'),
            (3, 1, 0, 'C', 1, 16, '{"type":"GROUP_PARTICIPANT_INVITE","values":["1@lid"]}'),
            (4, 1, 0, 'D', 1, 16, '{"type":"add","values":["1@lid"]}'),
            (5, 1, 1, 'E', 1, 16, '{"type":"GROUP_CHANGE_SUBJECT","values":["New","Old"]}'),
            (6, 2, 0, 'F', 1, 16, '{"type":"CHANGE_EPHEMERAL_SETTING","values":["86400"]}'),
            (7, 1, 0, 'G', 1, 1, NULL);
        INSERT INTO message (msg_id, chat_id, sender_key, wa_id, local_ts_ms, ts_ms, kind, details) VALUES
            (8, 2, 1, 'H', 1, 50, 1, NULL),
            (9, 2, 1, 'call-1', 1, 60, 16, '{"type":"CALL_MISSED_VOICE","values":[]}'),
            (10, 1, 1, 'call-2', 1, 0, 16, '{"type":"call_missed","values":[]}');
        UPDATE chat SET last_msg_id = 8, last_ts_ms = 50 WHERE chat_id = 2;
        UPDATE chat SET last_msg_id = 7 WHERE chat_id = 1;"#;
    c.batch_execute(filled).expect("filled");
    drop(c);

    let store = folder.open();
    let checks = store.read(|c| {
        Ok([
            "SELECT user_version FROM pragma_user_version",
            "SELECT group_concat(msg_id) FROM (SELECT msg_id FROM message WHERE json_extract(details, '$.by') = 'unknown' ORDER BY msg_id)",
            "SELECT json_extract(details, '$.values[0]') FROM message WHERE msg_id = 1",
            "SELECT group_concat(chat_id || '=' || last_msg_id || '@' || last_ts_ms) FROM (SELECT * FROM chat ORDER BY chat_id)",
        ]
        .map(|sql| diesel::dsl::sql::<Text>(&format!("SELECT CAST(({sql}) AS TEXT)")).get_result::<String>(c).ok()))
    });
    // A call newer than the chat's line becomes it; one older (or as old) doesn't.
    let expected = [newest().to_string().as_str(), "1,2", "Trip", "1=7@0,2=9@60"].map(|text| Some(text.to_owned()));
    assert_eq!(checks.await.expect("read"), expected, "only the history's group notices that name who did it; newer calls");
    store.close().await;
}

/// C4 retest 2: a call's notice takes the call's ID, and reactions that waited for that ID move to it.
#[tokio::test]
async fn version_10_gives_calls_their_own_ids() {
    let folder = Folder::new("schema-v10");
    let mut c = connect(&folder.database(), &folder.key().expect("key")).expect("open");
    migrate(&mut c, &MIGRATIONS[..9]).expect("version 9");
    let filled = r#"INSERT INTO person (person_id) VALUES (1);
        INSERT INTO chat (chat_id, kind, person_id, jid) VALUES (1, 0, 1, NULL);
        INSERT INTO message (msg_id, chat_id, sender_key, wa_id, local_ts_ms, ts_ms, kind, details) VALUES
            (1, 1, 1, 'call-A', 1, 60, 16, '{"type":"CALL_MISSED_VOICE","values":[]}'),
            (2, 1, 1, 'A', 1, 0, 0, NULL),
            (3, 1, 1, 'call-B', 1, 70, 16, '{"type":"call_missed","values":[]}'),
            (4, 1, 1, 'C', 1, 0, 0, NULL);
        INSERT INTO reaction (msg_id, sender_key, emoji, ts_ms) VALUES (2, 0, 'x', 80), (4, 0, 'y', 90);"#;
    c.batch_execute(filled).expect("filled");
    drop(c);

    let store = folder.open();
    let checks = store.read(|c| {
        Ok([
            "SELECT group_concat(msg_id || ':' || wa_id || ':' || kind) FROM (SELECT * FROM message ORDER BY msg_id)",
            "SELECT group_concat(msg_id || ':' || emoji) FROM (SELECT * FROM reaction ORDER BY msg_id)",
        ]
        .map(|sql| diesel::dsl::sql::<Text>(&format!("SELECT CAST(({sql}) AS TEXT)")).get_result::<String>(c).ok()))
    });
    // A waiting row for an ID that is no call's stays.
    let expected = ["1:A:16,3:B:16,4:C:0", "1:x,4:y"].map(|text| Some(text.to_owned()));
    assert_eq!(checks.await.expect("read"), expected);
    store.close().await;
}

/// C5 retest: a chat without messages and without a line takes its newest notice the phone shows as a
/// line; an encryption notice isn't one, and a chat with a line keeps it.
#[tokio::test]
async fn version_12_gives_chats_of_notices_their_line() {
    let folder = Folder::new("schema-v12");
    let mut c = connect(&folder.database(), &folder.key().expect("key")).expect("open");
    migrate(&mut c, &MIGRATIONS[..11]).expect("version 11");
    let filled = r#"INSERT INTO person (person_id) VALUES (1);
        INSERT INTO chat (chat_id, kind, jid, last_msg_id) VALUES (1, 1, 'g1@g.us', NULL), (2, 1, 'g2@g.us', NULL), (3, 1, 'g3@g.us', 5);
        INSERT INTO message (msg_id, chat_id, sender_key, wa_id, local_ts_ms, ts_ms, kind, details) VALUES
            (1, 1, 1, 'A', 1, 50, 16, '{"type":"GROUP_PARTICIPANT_CHANGE_NUMBER","values":[]}'),
            (2, 1, 1, 'B', 1, 60, 16, '{"type":"CHANGE_USERNAME","values":[]}'),
            (3, 1, 1, 'C', 1, 70, 16, '{"type":"E2E_ENCRYPTED_NOW","values":[]}'),
            (4, 2, 1, 'D', 1, 80, 16, '{"type":"E2E_ENCRYPTED","values":[]}'),
            (5, 3, 1, 'E', 1, 10, 1, NULL),
            (6, 3, 1, 'F', 1, 90, 16, '{"type":"left","values":[]}');"#;
    c.batch_execute(filled).expect("filled");
    drop(c);

    let store = folder.open();
    let lines = store.read(|c| {
        diesel::dsl::sql::<Text>("SELECT CAST((SELECT group_concat(chat_id || ':' || coalesce(last_msg_id, '-')) FROM (SELECT * FROM chat ORDER BY chat_id)) AS TEXT)")
            .get_result::<String>(c)
            .map_err(Into::into)
    });
    assert_eq!(lines.await.expect("read"), "1:2,2:-,3:5", "the newest line notice; none for an encryption notice; a line stays");
    store.close().await;
}

/// C5 retest 2: a chat of two with only someone's default timer takes it as its line; a chat with a line
/// keeps it, and one with only the encryption notice still has none.
#[tokio::test]
async fn version_13_gives_chats_of_a_default_timer_their_line() {
    let folder = Folder::new("schema-v13");
    let mut c = connect(&folder.database(), &folder.key().expect("key")).expect("open");
    migrate(&mut c, &MIGRATIONS[..12]).expect("version 12");
    let filled = r#"INSERT INTO person (person_id) VALUES (1), (2), (3);
        INSERT INTO chat (chat_id, kind, person_id, last_msg_id) VALUES (1, 0, 1, NULL), (2, 0, 2, NULL), (3, 0, 3, 4);
        INSERT INTO message (msg_id, chat_id, sender_key, wa_id, local_ts_ms, ts_ms, kind, details) VALUES
            (1, 1, 0, 'A', 1, 50, 16, '{"type":"DISAPPEARING_MODE","values":["7776000","x@lid"]}'),
            (2, 2, 0, 'B', 1, 60, 16, '{"type":"E2E_ENCRYPTED","values":[]}'),
            (3, 3, 0, 'C', 1, 70, 16, '{"type":"DISAPPEARING_MODE","values":["7776000","y@lid"]}'),
            (4, 3, 3, 'D', 1, 10, 1, NULL);"#;
    c.batch_execute(filled).expect("filled");
    drop(c);

    let store = folder.open();
    let lines = store.read(|c| {
        diesel::dsl::sql::<Text>("SELECT CAST((SELECT group_concat(chat_id || ':' || coalesce(last_msg_id, '-')) FROM (SELECT * FROM chat ORDER BY chat_id)) AS TEXT)")
            .get_result::<String>(c)
            .map_err(Into::into)
    });
    assert_eq!(lines.await.expect("read"), "1:1,2:-,3:4", "the default timer; none for an encryption notice; a line stays");
    store.close().await;
}

#[tokio::test]
async fn version_14_asks_about_every_group_again_and_lets_everyone_write() {
    let folder = Folder::new("schema-v14");
    let mut c = connect(&folder.database(), &folder.key().expect("key")).expect("open");
    migrate(&mut c, &MIGRATIONS[..13]).expect("version 13");
    let filled = r#"INSERT INTO person (person_id) VALUES (1);
        INSERT INTO chat (chat_id, kind, person_id, jid, members_known) VALUES (1, 0, 1, NULL, 0), (2, 1, NULL, 'g1@g.us', 1), (3, 1, NULL, 'g2@g.us', 1);"#;
    c.batch_execute(filled).expect("filled");
    drop(c);

    let store = folder.open();
    let seen = store.read(|c| {
        diesel::dsl::sql::<Text>(
            "SELECT CAST((SELECT group_concat(chat_id || ':' || members_known || announce || not_member) FROM (SELECT * FROM chat ORDER BY chat_id)) AS TEXT)
             || '/' || (SELECT count(*) FROM draft)",
        )
        .get_result::<String>(c)
        .map_err(Into::into)
    });
    assert_eq!(seen.await.expect("read"), "1:000,2:000,3:000/0", "groups asked about again; nobody admins-only or gone yet");
    store.close().await;
}
/// The schema steps' copies of the notices that are a line, which can't name the Rust constant, have them all,
/// but the group's settings: those became lines on 31 Dec for new notices only (a shipped step never changes,
/// and old lines aren't repaired, BUILD-QA-06).
#[test]
fn versions_12_and_13_know_every_line_notice() {
    let steps = [include_str!("schema_v12.sql"), include_str!("schema_v13.sql")].concat();
    let settings = ["'GROUP_CHANGE_RESTRICT'", "'GROUP_CHANGE_ANNOUNCE'", "'GROUP_CHANGE_INVITE_LINK'", "'locked'", "'unlocked'",
        "'announcement'", "'not_announcement'", "'member_add_mode'", "'membership_approval_mode'", "'invite_link'"];
    for name in crate::engine::batch::LINE_NOTICES.split(',').map(str::trim).filter(|name| !settings.contains(name)) {
        assert!(steps.contains(name), "{name} is in schema_v12.sql or schema_v13.sql");
    }
}

const BATCH: i64 = 25;

/// Not a test of its own: the process that `a_killed_app_keeps_every_confirmed_message` kills.
/// It stores batches for ever and prints each one once the store confirmed it.
#[tokio::test]
#[ignore = "started by a_killed_app_keeps_every_confirmed_message"]
async fn kill_target() {
    let Some(folder) = kill_folder() else { return };
    let store = folder.open();
    let mut batch = store
        .write(|c| {
            sql_query("INSERT OR IGNORE INTO chat (chat_id, kind, jid) VALUES (1, 1, 'chat1')").execute(c)?;
            number(c, "SELECT count(*) FROM message")
        })
        .await
        .expect("start")
        / BATCH;
    loop {
        store
            .write(move |c| {
                // The batch before comes again, like a message whose confirmation got lost.
                for n in ((batch - 1).max(0) * BATCH)..((batch + 1) * BATCH) {
                    add_message(c, 1, 0, &format!("M{n}"), n, "a message")?;
                }
                Ok(())
            })
            .await
            .expect("stored");
        confirm(batch);
        batch += 1;
    }
}

/// REL-TEST-01 for the store: 20 kills at different moments lose and double nothing.
#[tokio::test]
async fn a_killed_app_keeps_every_confirmed_message() {
    let folder = Folder::new("kill");
    let mut kept = 0;
    for round in 0..20u64 {
        let after = Duration::from_millis(round * 7 % 60);
        let confirmed = run_and_kill("engine::store::tests::kill_target", &folder, after).expect("the app stored something");

        let store = folder.open();
        let (rows, highest, sound) = store
            .read(|c| {
                Ok((
                    number(c, "SELECT count(DISTINCT wa_id) FROM message")?,
                    number(c, "SELECT max(ts_ms) + 1 FROM message")?,
                    number(c, "SELECT (SELECT count(*) FROM message) = (SELECT value - 1 FROM meta WHERE key = 'next_msg_id') AND (SELECT integrity_check = 'ok' FROM pragma_integrity_check)")?,
                ))
            })
            .await
            .expect("read");
        store.close().await;
        assert!(rows >= (confirmed + 1) * BATCH, "round {round}: {rows} rows, confirmed up to batch {confirmed}");
        assert_eq!((rows, rows % BATCH, sound), (highest, 0, 1), "round {round}: whole batches, no holes, no doubles");
        assert!(rows > kept, "round {round}");
        kept = rows;
    }
}

/// Run alone: cargo test --lib --profile recorder --features engine --target-dir target\engine
/// store_speed -- --ignored --nocapture
#[tokio::test]
#[ignore = "a measurement"]
async fn store_speed() {
    const MESSAGES: i64 = 50_000;
    const CHATS: i64 = 200;
    let folder = Folder::new("speed");
    let store = folder.open();
    store.write(|c| add_chats(c, CHATS)).await.expect("chats");
    let text = "Some words of an ordinary message, about as long as people write them";
    // History comes chat by chat, newest message first. Batches spread over every chat are the
    // worst case: each message touches other pages of the indexes.
    for (history, size) in [(true, 500i64), (false, 1), (false, 50), (false, 500)] {
        let total = if size == 1 { 300 } else { MESSAGES };
        let start = Instant::now();
        for first in (0..total).step_by(size as usize) {
            store
                .write(move |c| {
                    for n in first..first + size {
                        let (chat, at) = if history { (n * CHATS / MESSAGES + 1, -n) } else { (n % CHATS + 1, n) };
                        add_message(c, chat, n % 7, &format!("{history}-{size}-{n}"), at * 1000, text)?;
                    }
                    Ok(())
                })
                .await
                .expect("stored");
        }
        let took = start.elapsed();
        let rate = total as f64 / took.as_secs_f64();
        let shape = if history { "history" } else { "spread out" };
        println!("{shape}, {size} per commit: {rate:.0} messages/s, {:?} per commit", took / (total / size) as u32);
    }
    store.close().await;

    let start = Instant::now();
    let store = folder.open();
    println!("open: {:?}", start.elapsed());
    for pass in ["first", "second"] {
        let start = Instant::now();
        for chat in 1..=CHATS {
            let page = "SELECT count(length(text)) FROM (SELECT text FROM message WHERE chat_id = ";
            let sql = format!("{page}{chat} ORDER BY ts_ms DESC, msg_id DESC LIMIT 40)");
            assert_eq!(store.read(move |c| number(c, &sql)).await.expect("page"), 40);
        }
        println!("page of 40 messages, {pass} time: {:?}", start.elapsed() / CHATS as u32);
    }
    println!("file: {} bytes", std::fs::metadata(folder.database()).expect("file").len());
    store.close().await;
}

/// Version 16 (disappearing messages): a message with a time that came before keeps were read may be
/// kept on the phone, so it isn't removed until its keep is known; a deleted one loses its time.
#[tokio::test]
async fn version_16_never_removes_a_message_whose_keep_was_dropped() {
    let folder = Folder::new("schema-v16");
    let mut c = connect(&folder.database(), &folder.key().expect("key")).expect("open");
    migrate(&mut c, &MIGRATIONS[..15]).expect("version 15");
    let filled = "INSERT INTO chat (chat_id, kind, person_id) VALUES (1, 0, 0);
        INSERT INTO message (msg_id, chat_id, sender_key, wa_id, ts_ms, local_ts_ms, kind, expires_ms, deleted_for_me) VALUES
            (1, 1, 0, 'A', 1, 1, 1, 5, 0), (2, 1, 0, 'B', 1, 1, 1, 0, 0), (3, 1, 0, 'C', 1, 1, 1, 5, 1);";
    c.batch_execute(filled).expect("filled");
    drop(c);

    let store = folder.open();
    let checks = store.read(|c| {
        Ok([
            "PRAGMA user_version",
            "SELECT kept FROM message WHERE msg_id = 1",
            "SELECT kept FROM message WHERE msg_id = 2",
            "SELECT expires_ms FROM message WHERE msg_id = 3",
            "SELECT count(*) FROM left_file",
        ]
        .map(|sql| number(c, sql).expect(sql)))
    });
    assert_eq!(checks.await.expect("read"), [newest(), 2, 0, 0, 0]);
    let (ended, _) = crate::engine::batch::write(&store, 10, crate::engine::ingest::ending::remove_ended).await.expect("pass");
    assert_eq!(ended, 0, "unknown keep: stays");
    store.close().await;
}
/// Version 17 (D2b): the outbox can hold changes to a message, groups are asked about once more for
/// who may pin, and what was there stays.
#[tokio::test]
async fn version_17_adds_changes_and_pins_and_asks_about_groups_again() {
    let folder = Folder::new("schema-v17");
    let mut c = connect(&folder.database(), &folder.key().expect("key")).expect("open");
    migrate(&mut c, &MIGRATIONS[..16]).expect("version 16");
    let filled = "INSERT INTO chat (chat_id, kind, person_id, members_known) VALUES (1, 0, 0, 2);
        INSERT INTO chat (chat_id, kind, jid, members_known) VALUES (2, 1, 'g1@g.us', 2);
        INSERT INTO message (msg_id, chat_id, sender_key, wa_id, ts_ms, local_ts_ms, kind) VALUES (1, 1, 0, 'A', 1, 1, 1);
        INSERT INTO outbox (wa_id, chat_id, kind, payload, created_ms) VALUES ('A', 1, 3, x'', 1);";
    c.batch_execute(filled).expect("filled");
    drop(c);

    let store = folder.open();
    let checks = store.read(|c| {
        Ok([
            "PRAGMA user_version",
            "SELECT count(*) FROM outbox WHERE kind = 3 AND msg_id IS NULL AND sent_id IS NULL",
            "SELECT members_known FROM chat WHERE chat_id = 1",
            "SELECT members_known FROM chat WHERE chat_id = 2",
            "SELECT admins_settings FROM chat WHERE chat_id = 2",
            "SELECT count(*) FROM pin",
            "SELECT count(*) FROM early_ack",
            "SELECT count(*) FROM refusal",
        ]
        .map(|sql| number(c, sql).expect(sql)))
    });
    assert_eq!(checks.await.expect("read"), [newest(), 1, 2, 0, 0, 0, 0, 0]);
    store.close().await;
}

/// Version 18 (D3): who a group message went to has its own table, empty for what was there, which
/// stays.
#[tokio::test]
async fn version_18_adds_recipients() {
    let folder = Folder::new("schema-v18");
    let mut c = connect(&folder.database(), &folder.key().expect("key")).expect("open");
    migrate(&mut c, &MIGRATIONS[..17]).expect("version 17");
    let filled = "INSERT INTO chat (chat_id, kind, jid) VALUES (2, 1, 'g1@g.us');
        INSERT INTO message (msg_id, chat_id, sender_key, wa_id, ts_ms, local_ts_ms, kind) VALUES (1, 2, 0, 'A', 1, 1, 1);";
    c.batch_execute(filled).expect("filled");
    drop(c);

    let store = folder.open();
    let checks = store.read(|c| {
        Ok(["PRAGMA user_version", "SELECT count(*) FROM message", "SELECT count(*) FROM recipient"].map(|sql| number(c, sql).expect(sql)))
    });
    assert_eq!(checks.await.expect("read"), [newest(), 1, 0]);
    let kept = store.write(|c| Ok(diesel::sql_query("INSERT INTO recipient (msg_id, person_id) VALUES (1, 5)").execute(c)?));
    assert_eq!(kept.await.expect("write"), 1);
    let gone = store.write(|c| Ok(diesel::sql_query("DELETE FROM message").execute(c)?));
    gone.await.expect("write");
    assert_eq!(store.read(|c| number(c, "SELECT count(*) FROM recipient")).await.expect("read"), 0, "it goes with its message");
    store.close().await;
}