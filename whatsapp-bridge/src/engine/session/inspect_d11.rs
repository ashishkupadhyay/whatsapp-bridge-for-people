//! d11: the 29 Dec test (15:10 to 15:30 IST, 09:40 to 10:00 UTC): the two test videos, the grid's
//! reaction, the two replies to the grid, and the archived count, from a copy of the app's store. Not
//! run by `cargo test`: run it with `--ignored` and `PEOPLE_INSPECT_FOLDER` as `inspect.rs` says.
//! Numbers, kinds and field names only (SEC-LOG-01).

use crate::engine::store::sql::rows;
use crate::engine::store::{Key, Store, StoreError};
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;
use std::path::PathBuf;

/// The app's: `ffi/account.rs`.
const ENTROPY: &[u8] = b"People.v1 engine";

const LOOKS: &[(&str, &str)] = &[
    ("schema version", "SELECT printf('%d', user_version) FROM pragma_user_version"),
    (
        "messages of 09:40 to 10:00 UTC in the chat that has the 09:45 to 09:47 videos: id, mine, time, kind, ack, media, details as key=type:number",
        "WITH c AS (SELECT DISTINCT m.chat_id FROM message AS m WHERE m.kind = 3 AND m.ts_ms BETWEEN unixepoch('2026-12-29 09:44:00') * 1000 AND unixepoch('2026-12-29 09:47:00') * 1000)
         SELECT printf('id=%d mine=%d at=%s kind=%d ack=%d fwd=%d quoted_kind=%d quoted_found=%d preview_len=%d raw=%d | size=%d w=%d h=%d ms=%d hd=%d state=%d kbps=%d mime=%s frame=%d | %s',
             m.msg_id, m.sender_key = 0, strftime('%H:%M:%S', m.ts_ms / 1000, 'unixepoch'), m.kind, m.ack, m.forwarded, coalesce(m.quoted_kind, -1),
             (SELECT count(*) FROM message AS q WHERE q.chat_id = m.chat_id AND q.wa_id = m.quoted_wa_id), coalesce(length(m.quoted_preview), -1), coalesce(length(m.raw), 0),
             coalesce(d.size, -1), coalesce(d.width, -1), coalesce(d.height, -1), coalesce(d.duration_ms, -1), coalesce(d.hd, -1), coalesce(d.state, -1),
             iif(coalesce(d.duration_ms, 0) > 0, d.size * 8 / d.duration_ms, -1), coalesce(d.mime, '-'), coalesce(d.frame_size, -1),
             coalesce((SELECT group_concat(key || '=' || type || iif(type IN ('integer', 'real'), ':' || value, iif(type = 'text', ':' || length(value), '')), ',') FROM json_each(m.details) WHERE json_valid(m.details)), '-'))
         FROM message AS m LEFT JOIN media AS d ON d.msg_id = m.msg_id
         WHERE m.chat_id IN (SELECT chat_id FROM c) AND m.ts_ms BETWEEN unixepoch('2026-12-29 09:40:00') * 1000 AND unixepoch('2026-12-29 10:00:00') * 1000 ORDER BY m.ts_ms",
    ),
    (
        "uploads made 29 Dec 08:00 to 10:05 UTC: id, copy, type, sides, file and encrypted size",
        "SELECT printf('id=%d copy=%d type=%d w=%d h=%d file=%d enc=%d uploaded=%d stopped=%d', u.msg_id, u.copy, u.media_type, coalesce(u.width, -1),
             coalesce(u.height, -1), u.file_len, u.enc_len, u.uploaded_ms > 0, u.stopped)
         FROM upload AS u JOIN message AS m ON m.msg_id = u.msg_id
         WHERE m.ts_ms BETWEEN unixepoch('2026-12-29 08:00:00') * 1000 AND unixepoch('2026-12-29 10:05:00') * 1000 ORDER BY u.msg_id, u.copy",
    ),
    (
        "videos sent by the user 29 Dec 08:00 to 10:05 UTC, from any device: id, time, with an upload here (sent from People)",
        "SELECT printf('id=%d at=%s size=%d w=%d h=%d hd=%d uploaded_here=%d', m.msg_id, strftime('%H:%M:%S', m.ts_ms / 1000, 'unixepoch'), coalesce(d.size, -1),
             coalesce(d.width, -1), coalesce(d.height, -1), d.hd, EXISTS (SELECT 1 FROM upload AS u WHERE u.msg_id = m.msg_id))
         FROM message AS m JOIN media AS d ON d.msg_id = m.msg_id
         WHERE m.sender_key = 0 AND m.kind = 3 AND m.ts_ms BETWEEN unixepoch('2026-12-29 08:00:00') * 1000 AND unixepoch('2026-12-29 10:05:00') * 1000 ORDER BY m.ts_ms",
    ),
    (
        "reactions stored 29 Dec 09:40 to 10:05 UTC: on which message id, its kind, mine, time, whether that message is a grid's own or in a grid",
        "SELECT printf('msg=%d kind=%d mine=%d at=%s emoji_len=%d is_grid=%d in_grid=%d', r.msg_id, m.kind, r.sender_key = 0, strftime('%H:%M:%S', r.ts_ms / 1000, 'unixepoch'),
             length(r.emoji),
             EXISTS (SELECT 1 FROM message AS a WHERE a.chat_id = m.chat_id AND json_valid(a.details) AND json_extract(a.details, '$.album') = m.wa_id),
             json_valid(m.details) AND json_extract(m.details, '$.album') IS NOT NULL)
         FROM reaction AS r JOIN message AS m ON m.msg_id = r.msg_id
         WHERE r.ts_ms BETWEEN unixepoch('2026-12-29 09:40:00') * 1000 AND unixepoch('2026-12-29 10:05:00') * 1000",
    ),
    (
        "the test chat in the list: last message id and time, folder, unread",
        "WITH c AS (SELECT DISTINCT m.chat_id FROM message AS m WHERE m.kind = 3 AND m.ts_ms BETWEEN unixepoch('2026-12-29 09:44:00') * 1000 AND unixepoch('2026-12-29 09:47:00') * 1000)
         SELECT printf('chat last=%d last_at=%s folder=%d unread=%d', coalesce(last_msg_id, -1), strftime('%H:%M:%S', last_ts_ms / 1000, 'unixepoch'), folder, unread) FROM chat WHERE chat_id IN (SELECT chat_id FROM c)",
    ),
    (
        "archived chats: all, with something unread, marked unread, muted, groups, with no messages",
        "SELECT printf('archived=%d unread=%d marked=%d unread_or_marked=%d muted=%d groups=%d no_last=%d deleted=%d', count(*), sum(unread > 0), sum(marked_unread), sum(unread > 0 OR marked_unread),
             sum(muted_until_ms <> 0), sum(kind = 1), sum(last_msg_id IS NULL), sum(deleted_ms > 0)) FROM chat WHERE archived = 1",
    ),
    (
        "the two replies to the grid: quoted sender is me, the grid found under that sender, the album counts the reply's copy is made from (replies.rs)",
        "SELECT printf('reply=%d quoted_sender_me=%d grid_found=%d grid_kind=%d grid_sender_me=%d counts=%s items_any_sender=%d grid_details=%s', r.msg_id, r.quoted_sender_key = 0,
             q.msg_id IS NOT NULL, coalesce(q.kind, -1), coalesce(q.sender_key = 0, -1),
             (SELECT printf('%d,%d', coalesce(sum(a.kind = 2), 0), coalesce(sum(a.kind = 3), 0)) FROM message AS a
                 WHERE a.chat_id = r.chat_id AND a.sender_key = r.quoted_sender_key AND a.kind IN (2, 3) AND json_valid(a.details) AND json_extract(a.details, '$.album') = r.quoted_wa_id),
             (SELECT count(*) FROM message AS a WHERE a.chat_id = r.chat_id AND json_valid(a.details) AND json_extract(a.details, '$.album') = r.quoted_wa_id),
             coalesce((SELECT group_concat(key || '=' || type || iif(type IN ('integer', 'real'), ':' || value, ''), ',') FROM json_each(q.details) WHERE json_valid(q.details)), '-'))
         FROM message AS r LEFT JOIN message AS q ON q.chat_id = r.chat_id AND q.wa_id = r.quoted_wa_id AND q.sender_key = r.quoted_sender_key
         WHERE r.msg_id IN (44874, 44875)",
    ),
    (
        "the grid's items (album = the grid's id): kind, sender is me, details keys",
        "SELECT printf('item=%d kind=%d mine=%d keys=%s', a.msg_id, a.kind, a.sender_key = 0,
             coalesce((SELECT group_concat(key || '=' || type, ',') FROM json_each(a.details)), '-'))
         FROM message AS g JOIN message AS a ON a.chat_id = g.chat_id AND json_valid(a.details) AND json_extract(a.details, '$.album') = g.wa_id
         WHERE g.msg_id = 44765",
    ),
    (
        "the reacted grid against the row's reaction rule (query/chats.rs reaction_sql): its time, its place among the chat's newest, the 50th newest's time, revoked, sender",
        "SELECT printf('grid at=%s newer_messages=%d fiftieth_at=%s revoked=%d deleted=%d mine=%d text_null=%d caption_null=%d',
             strftime('%Y-%m-%d %H:%M:%S', g.ts_ms / 1000, 'unixepoch'), (SELECT count(*) FROM message AS n WHERE n.chat_id = g.chat_id AND n.ts_ms > g.ts_ms),
             strftime('%Y-%m-%d %H:%M:%S', (SELECT ts_ms FROM message WHERE chat_id = g.chat_id ORDER BY ts_ms DESC LIMIT 1 OFFSET 49) / 1000, 'unixepoch'),
             g.revoked, g.deleted_for_me, g.sender_key = 0, g.text IS NULL, g.caption IS NULL)
         FROM message AS g WHERE g.msg_id = 44765",
    ),
    (
        "messages of the test chat after the grid, by kind",
        "SELECT printf('kind=%d n=%d', n.kind, count(*)) FROM message AS g JOIN message AS n ON n.chat_id = g.chat_id AND n.ts_ms > g.ts_ms WHERE g.msg_id = 44765 GROUP BY n.kind",
    ),
    (
        "the downloaded test videos' files (to measure on disk; the file names stay on this PC)",
        "SELECT printf('id=%d file=%s', msg_id, coalesce(local_path, '-')) FROM media WHERE msg_id IN (44866, 44867, 44869, 44870)",
    ),
    (
        "the test videos compared in pairs: same file hash, same encrypted hash, same direct path, same key, same file name",
        "SELECT printf('%d vs %d: sha=%d enc=%d path=%d key=%d local=%d revoked=%d/%d deleted=%d/%d used=%d/%d failed=%d/%d', a.msg_id, b.msg_id,
             a.file_sha256 IS b.file_sha256, a.file_enc_sha256 IS b.file_enc_sha256, a.direct_path IS b.direct_path, a.media_key IS b.media_key, a.local_path IS b.local_path,
             ma.revoked, mb.revoked, ma.deleted_for_me, mb.deleted_for_me, a.used_ms > 0, b.used_ms > 0, a.failed_ms > 0, b.failed_ms > 0)
         FROM media AS a JOIN media AS b ON a.msg_id < b.msg_id JOIN message AS ma ON ma.msg_id = a.msg_id JOIN message AS mb ON mb.msg_id = b.msg_id
         WHERE a.msg_id IN (44866, 44867, 44869, 44870) AND b.msg_id IN (44866, 44867, 44869, 44870)",
    ),
    (
        "the user's photos, videos and documents of 29 Dec 08:00 to 10:05 UTC: sent from People (an ID People makes: 3EB0, 22 long) or another device",
        "SELECT printf('id=%d at=%s kind=%d from_people=%d id_length=%d size=%d w=%d h=%d hd=%d', m.msg_id, strftime('%H:%M:%S', m.ts_ms / 1000, 'unixepoch'), m.kind,
             substr(m.wa_id, 1, 4) = '3EB0' AND length(m.wa_id) = 22, length(m.wa_id), coalesce(d.size, -1), coalesce(d.width, -1), coalesce(d.height, -1), coalesce(d.hd, -1))
         FROM message AS m JOIN media AS d ON d.msg_id = m.msg_id
         WHERE m.sender_key = 0 AND m.kind IN (2, 3, 6) AND m.ts_ms BETWEEN unixepoch('2026-12-29 08:00:00') * 1000 AND unixepoch('2026-12-29 10:05:00') * 1000 ORDER BY m.ts_ms",
    ),
    (
        "the reacted grid's items: their time, and how many of the chat's messages are as new or newer",
        "SELECT printf('items from %s to %s, messages as new or newer %d', strftime('%H:%M:%S', min(a.ts_ms) / 1000, 'unixepoch'), strftime('%H:%M:%S', max(a.ts_ms) / 1000, 'unixepoch'),
             (SELECT count(*) FROM message AS n WHERE n.chat_id = h.chat_id AND n.ts_ms >= max(a.ts_ms)))
         FROM message AS h JOIN message AS a ON a.chat_id = h.chat_id AND json_valid(a.details) AND json_extract(a.details, '$.album') = h.wa_id
         WHERE h.msg_id = 44765",
    ),
    (
        "archived by folder",
        "SELECT printf('folder=%d archived=%d n=%d', folder, archived, count(*)) FROM chat WHERE archived = 1 OR folder = 2 GROUP BY folder, archived",
    ),
];

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn d11_test_of_29_dec() {
    let folder = PathBuf::from(std::env::var_os("PEOPLE_INSPECT_FOLDER").expect("PEOPLE_INSPECT_FOLDER"));
    let database = folder.join("whatsapp_data.db");
    let key = Key::load_or_create(&folder.join("db.key.dpapi"), &[&database], ENTROPY).expect("the key");
    let store = Store::open(&database, key).expect("the store");
    let report = store
        .read(move |c: &mut SqliteConnection| {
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

/// A message's fields as the wire has them: number, wire type, and a varint's value, one level, and
/// one more for length-delimited fields named in `open` (numbers only, no content).
pub(super) fn wire(raw: &[u8], open: &[u64], depth: usize) -> String {
    fn varint(raw: &mut &[u8]) -> Option<u64> {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let (&byte, rest) = raw.split_first()?;
            *raw = rest;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Some(value);
            }
        }
        None
    }
    let mut out = Vec::new();
    let mut rest = raw;
    while !rest.is_empty() {
        let Some(tag) = varint(&mut rest) else { break };
        let (number, kind) = (tag >> 3, tag & 7);
        match kind {
            0 => out.push(format!("{number}=v{}", varint(&mut rest).unwrap_or(0))),
            1 => { rest = rest.get(8..).unwrap_or_default(); out.push(format!("{number}=f64")) }
            5 => { rest = rest.get(4..).unwrap_or_default(); out.push(format!("{number}=f32")) }
            2 => {
                let length = varint(&mut rest).unwrap_or(0) as usize;
                let inner = rest.get(..length).unwrap_or_default();
                rest = rest.get(length..).unwrap_or_default();
                if depth > 0 && open.contains(&number) {
                    out.push(format!("{number}={{{}}}", wire(inner, open, depth - 1)));
                } else {
                    out.push(format!("{number}=len{length}"));
                }
            }
            _ => break,
        }
    }
    out.join(" ")
}

/// The recorded history chunks (`native\fixtures-local`, only read): every reply whose quote is a
/// grid (an album message), as the phone sent it: the reply's context and its quoted copy, by field
/// number (ContextInfo: 1 stanza_id, 2 participant, 3 quoted_message; Message: 83 album_message;
/// AlbumMessage: 2 expected_image_count, 3 expected_video_count).
#[test]
#[ignore = "looks at the PC's recordings; see the file's comment"]
fn d11_history_grid_replies() {
    use whatsapp_rust::buffa::Message as _;
    use whatsapp_rust::waproto::codec::history_sync_decode;
    let folder = PathBuf::from(std::env::var_os("PEOPLE_FIXTURES").expect("PEOPLE_FIXTURES"));
    let mut found = std::collections::BTreeMap::<String, u64>::new();
    let mut runs: Vec<_> = std::fs::read_dir(&folder).expect("the recordings").flatten().map(|entry| entry.path()).collect();
    runs.sort();
    for run in runs.iter().filter(|run| run.is_dir()) {
        let mut chunks: Vec<_> = std::fs::read_dir(run).expect("a run").flatten().map(|entry| entry.path()).collect();
        chunks.retain(|file| file.extension().is_some_and(|extension| extension == "pb"));
        for chunk in chunks {
            let Ok(history) = history_sync_decode(&std::fs::read(&chunk).expect("a chunk")) else { continue };
            for conversation in &history.conversations {
                let mine: std::collections::HashSet<String> = conversation.messages.iter()
                    .filter_map(|one| one.message.as_option()?.key.as_option())
                    .filter(|key| key.from_me == Some(true))
                    .filter_map(|key| key.id.clone())
                    .collect();
                let domain = |jid: Option<&str>| jid.map_or("none", |jid| if jid.ends_with("@lid") { "lid" } else if jid.ends_with("@s.whatsapp.net") { "pn" } else { "other" });
                for one in &conversation.messages {
                    let Some(info) = one.message.as_option() else { continue };
                    if let Some(context) = info.message.as_option().and_then(|m| m.extended_text_message.as_option()).and_then(|m| m.context_info.as_option()) {
                        if context.stanza_id.as_deref().is_some_and(|id| mine.contains(id)) {
                            let group = conversation.id.ends_with("@g.us");
                            let line = format!("quotes own: group {group}, reply from_me {}, participant {}, quoted_type {:?}, album {}", info.key.as_option().and_then(|k| k.from_me).unwrap_or(false),
                                domain(context.participant.as_deref()), context.quoted_type.map(|t| t as i32), context.quoted_message.as_option().is_some_and(|q| q.album_message.is_set()));
                            *found.entry(line).or_default() += 1;
                        }
                    }
                    let Some(message) = info.message.as_option() else { continue };
                    let context = message.extended_text_message.as_option().and_then(|m| m.context_info.as_option());
                    let Some(context) = context else { continue };
                    let Some(quoted) = context.quoted_message.as_option() else { continue };
                    if !quoted.album_message.is_set() { continue }
                    let line = format!("context: {} || quoted: {}", wire(&context.encode_to_vec(), &[3], 0), wire(&quoted.encode_to_vec(), &[83], 1));
                    *found.entry(line).or_default() += 1;
                }
            }
        }
    }
    for (line, count) in &found {
        println!("{count} x {line}");
    }
    println!("{} kinds", found.len());
}
/// What People sends with its reply to the grid (message 44874 of the copy), by field number, as the
/// history test prints the phone's: the reply's context and its quoted copy (`replies::context_info`).
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn d11_people_grid_reply() {
    use whatsapp_rust::buffa::Message as _;
    let folder = PathBuf::from(std::env::var_os("PEOPLE_INSPECT_FOLDER").expect("PEOPLE_INSPECT_FOLDER"));
    let database = folder.join("whatsapp_data.db");
    let key = Key::load_or_create(&folder.join("db.key.dpapi"), &[&database], ENTROPY).expect("the key");
    let store = Store::open(&database, key).expect("the store");
    let quoted = store.read(|c: &mut SqliteConnection| crate::engine::replies::quoted(c, 44874)).await.expect("read").expect("a quote");
    let context = crate::engine::replies::context_info(&quoted);
    let quote = context.quoted_message.as_option().map(|m| wire(&m.encode_to_vec(), &[83], 1)).unwrap_or_default();
    println!("participant set {} (length {}, lid {}), kind {}, album {:?}", quoted.participant.is_some(), quoted.participant.as_deref().map_or(0, str::len),
        quoted.participant.as_deref().is_some_and(|p| p.ends_with("@lid")), quoted.kind, quoted.album);
    println!("context: {} || quoted: {quote}", wire(&context.encode_to_vec(), &[3], 0));
    store.close().await;
}
/// The test chat's row through the list's own query, after the d10 fix: its reaction line, by kinds
/// and counts only (the emoji's length, not the emoji).
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn d11_chat_row_reaction() {
    let folder = PathBuf::from(std::env::var_os("PEOPLE_INSPECT_FOLDER").expect("PEOPLE_INSPECT_FOLDER"));
    let database = folder.join("whatsapp_data.db");
    let key = Key::load_or_create(&folder.join("db.key.dpapi"), &[&database], ENTROPY).expect("the key");
    let store = Store::open(&database, key).expect("the store");
    let row = store
        .read(|c: &mut SqliteConnection| {
            let id: Vec<String> = rows::<Text, String>(c, "SELECT printf('%d', chat_id) FROM message WHERE msg_id = 44765", &[])?;
            let id = id.first().and_then(|id| id.parse::<i64>().ok()).unwrap_or(0);
            crate::engine::query::chats::by_id(c, id)
        })
        .await
        .expect("read")
        .expect("the chat");
    let preview = row.preview.expect("a preview");
    match preview.reaction.as_deref().map(|json| serde_json::from_str::<serde_json::Value>(json).expect("json")) {
        Some(line) => println!("reaction line: emoji length {}, byMe {}, kind {}, album {}", line["emoji"].as_str().map_or(0, str::len), line["byMe"], line["kind"], line["album"]),
        None => println!("no reaction line"),
    }
    store.close().await;
}