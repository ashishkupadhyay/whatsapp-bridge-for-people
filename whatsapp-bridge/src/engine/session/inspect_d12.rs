//! d12: the 29 Dec retest (17:10 to 18:20 IST, 11:40 to 12:50 UTC): the two camera videos sent from
//! People at 12:26 and 12:31 UTC, their uploads and HD copies against the phone's pair of 09:45 to
//! 09:47 UTC, and the archived count, from a copy of the app's store. Not run by `cargo test`: run it
//! with `--ignored` and `PEOPLE_INSPECT_FOLDER` as `inspect.rs` says. Numbers and kinds only (SEC-LOG-01).

use crate::engine::store::sql::rows;
use crate::engine::store::{Key, Store, StoreError};
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;
use std::path::PathBuf;

/// The app's: `ffi/account.rs`.
const ENTROPY: &[u8] = b"People.v1 engine";

const LOOKS: &[(&str, &str)] = &[
    (
        "the user's videos of 29 Dec 09:40 to 12:50 UTC: id, time, sent from People, the message's size, sides, length, HD",
        "SELECT printf('id=%d at=%s from_people=%d size=%d w=%d h=%d ms=%d hd=%d kbps=%d local=%d', m.msg_id, strftime('%H:%M:%S', m.ts_ms / 1000, 'unixepoch'),
             substr(m.wa_id, 1, 4) = '3EB0' AND length(m.wa_id) = 22, coalesce(d.size, -1), coalesce(d.width, -1), coalesce(d.height, -1), coalesce(d.duration_ms, -1),
             coalesce(d.hd, -1), iif(coalesce(d.duration_ms, 0) > 0, d.size * 8 / d.duration_ms, -1), d.local_path IS NOT NULL)
         FROM message AS m JOIN media AS d ON d.msg_id = m.msg_id
         WHERE m.sender_key = 0 AND m.kind = 3 AND m.ts_ms BETWEEN unixepoch('2026-12-29 09:40:00') * 1000 AND unixepoch('2026-12-29 12:50:00') * 1000 ORDER BY m.ts_ms",
    ),
    (
        "their uploads: copy 0 is the message's file, copy 1 the HD copy: its sides, file and encrypted size",
        "SELECT printf('id=%d copy=%d type=%d w=%d h=%d file=%d enc=%d uploaded=%d stopped=%d', u.msg_id, u.copy, u.media_type, coalesce(u.width, -1),
             coalesce(u.height, -1), u.file_len, u.enc_len, u.uploaded_ms > 0, u.stopped)
         FROM upload AS u JOIN message AS m ON m.msg_id = u.msg_id
         WHERE m.kind = 3 AND m.ts_ms BETWEEN unixepoch('2026-12-29 11:40:00') * 1000 AND unixepoch('2026-12-29 12:50:00') * 1000 ORDER BY u.msg_id, u.copy",
    ),
    (
        "their files on this PC (to measure on disk; the names stay here)",
        "SELECT printf('id=%d copy=%d file=%s', u.msg_id, u.copy, u.local_name) FROM upload AS u JOIN message AS m ON m.msg_id = u.msg_id
         WHERE m.kind = 3 AND m.ts_ms BETWEEN unixepoch('2026-12-29 11:40:00') * 1000 AND unixepoch('2026-12-29 12:50:00') * 1000
         UNION ALL SELECT printf('id=%d media file=%s', d.msg_id, coalesce(d.local_path, '-')) FROM media AS d JOIN message AS m ON m.msg_id = d.msg_id
         WHERE m.kind = 3 AND m.ts_ms BETWEEN unixepoch('2026-12-29 11:40:00') * 1000 AND unixepoch('2026-12-29 12:50:00') * 1000",
    ),
    (
        "the media rows' HD fields: every column name with a value, for the videos of 09:40 to 12:50 UTC",
        "SELECT printf('id=%d hd_cols=%s', d.msg_id, (SELECT group_concat(name, ',') FROM pragma_table_info('media') WHERE name LIKE '%hd%'))
         FROM media AS d JOIN message AS m ON m.msg_id = d.msg_id
         WHERE m.sender_key = 0 AND m.kind = 3 AND m.ts_ms BETWEEN unixepoch('2026-12-29 09:40:00') * 1000 AND unixepoch('2026-12-29 12:50:00') * 1000 LIMIT 1",
    ),
    (
        "archived chats: all, with something unread, marked unread",
        "SELECT printf('archived=%d unread=%d marked=%d unread_or_marked=%d', count(*), sum(unread > 0), sum(marked_unread), sum(unread > 0 OR marked_unread)) FROM chat WHERE archived = 1",
    ),
];

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn d12_retest_of_29_dec() {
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
/// The phone's own pair (09:45:19 regular, 09:46:04 HD) and People's two sends as the store keeps
/// their raw messages: top-level field numbers, and the video message's (VideoMessage: 4 file_length,
/// 5 seconds, 8 height, 9 width), numbers only.
#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn d12_raw_video_fields() {
    let folder = PathBuf::from(std::env::var_os("PEOPLE_INSPECT_FOLDER").expect("PEOPLE_INSPECT_FOLDER"));
    let database = folder.join("whatsapp_data.db");
    let key = Key::load_or_create(&folder.join("db.key.dpapi"), &[&database], ENTROPY).expect("the key");
    let store = Store::open(&database, key).expect("the store");
    let raws = store
        .read(|c: &mut SqliteConnection| rows::<Text, String>(c, "SELECT printf('%d:%s', msg_id, coalesce(hex(raw), '')) FROM message WHERE msg_id IN (44866, 44867, 44869, 44870, 44902, 44903)", &[]))
        .await
        .expect("read");
    for line in raws {
        let (id, hex) = line.split_once(':').unwrap_or_default();
        let bytes: Vec<u8> = (0..hex.len() / 2).filter_map(|i| u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).ok()).collect();
        println!("{id}: raw {} bytes: {}", bytes.len(), super::inspect_d11::wire(&bytes, &[9, 92, 26, 37, 2], 3));
    }
    store.close().await;
}
/// The recorded history chunks (`native\fixtures-local`, only read): every HD copy the phone sent
/// (an associated child of type HD_IMAGE/VIDEO_DUAL_UPLOAD) against its parent: their file lengths
/// and sides, so what the phone puts in each. Numbers only.
#[test]
#[ignore = "looks at the PC's recordings; see the file's comment"]
fn d12_history_hd_pairs() {
    use whatsapp_rust::waproto::codec::history_sync_decode;
    use whatsapp_rust::waproto::whatsapp as wa;
    let folder = PathBuf::from(std::env::var_os("PEOPLE_FIXTURES").expect("PEOPLE_FIXTURES"));
    let mut runs: Vec<_> = std::fs::read_dir(&folder).expect("the recordings").flatten().map(|entry| entry.path()).collect();
    runs.sort();
    let mut lines = std::collections::BTreeSet::new();
    let sizes = |m: &wa::Message| -> Option<(u64, u32, u32, bool)> {
        if let Some(v) = m.video_message.as_option() { return Some((v.file_length.unwrap_or(0), v.width.unwrap_or(0), v.height.unwrap_or(0), true)); }
        m.image_message.as_option().map(|i| (i.file_length.unwrap_or(0), i.width.unwrap_or(0), i.height.unwrap_or(0), false))
    };
    for run in runs.iter().filter(|run| run.is_dir()) {
        let mut chunks: Vec<_> = std::fs::read_dir(run).expect("a run").flatten().map(|entry| entry.path()).collect();
        chunks.retain(|file| file.extension().is_some_and(|extension| extension == "pb"));
        for chunk in chunks {
            let Ok(history) = history_sync_decode(&std::fs::read(&chunk).expect("a chunk")) else { continue };
            for conversation in &history.conversations {
                let mut by_id = std::collections::HashMap::new();
                for one in &conversation.messages {
                    let Some(info) = one.message.as_option() else { continue };
                    let (Some(id), Some(message)) = (info.key.as_option().and_then(|k| k.id.clone()), info.message.as_option()) else { continue };
                    if let Some(found) = sizes(message) { by_id.insert(id, found); }
                }
                for one in &conversation.messages {
                    let Some(message) = one.message.as_option().and_then(|info| info.message.as_option()) else { continue };
                    let Some(association) = message.message_context_info.as_option().and_then(|c| c.message_association.as_option()) else { continue };
                    let kind = association.association_type.map(|t| t as i32).unwrap_or(-1);
                    let Some(inner) = message.associated_child_message.as_option().and_then(|f| f.message.as_option()) else {
                        lines.insert(format!("association {kind} without a child message; own media {:?}", sizes(message)));
                        continue;
                    };
                    let parent = association.parent_message_key.as_option().and_then(|k| k.id.clone()).and_then(|id| by_id.get(&id).copied());
                    lines.insert(format!("association {kind}: child {:?} parent {:?}", sizes(inner), parent));
                }
            }
        }
    }
    for line in lines.iter().filter(|l| !l.starts_with("association 1 ") && (l.contains("true") || !l.starts_with("association 10"))).take(60) { println!("{line}"); }
    println!("albums: {}, HD photos {}", lines.iter().filter(|l| l.starts_with("association 1 ")).count(), lines.iter().filter(|l| l.starts_with("association 10") && !l.contains("true")).count());
    println!("{} lines", lines.len());
}