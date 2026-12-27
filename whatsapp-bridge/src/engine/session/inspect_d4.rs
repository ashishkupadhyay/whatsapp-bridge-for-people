//! The album grid's questions, on a copy of the app's store (plan-09 D4a): how many items WhatsApp's
//! albums have, how far apart they come, and how photos and videos sent one after the other without
//! an album link differ from a real album. Not run by `cargo test`: run it with `--ignored` and
//! `PEOPLE_INSPECT_FOLDER` as `inspect.rs` says. Counts, kinds, flags and seconds only (SEC-LOG-01).

use crate::engine::store::sql::rows;
use crate::engine::store::{Key, Store, StoreError};
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;
use std::collections::BTreeMap;
use std::path::PathBuf;
use whatsapp_rust::waproto::codec::history_sync_decode;
use whatsapp_rust::waproto::whatsapp as wa;

/// The app's: `ffi/account.rs`.
const ENTROPY: &[u8] = b"People.v1 engine";

/// Photos and videos in chat order, each with the message before it in its chat.
const MEDIA: &str = "WITH o AS (
    SELECT m.chat_id, m.kind, m.sender_key, m.ts_ms, json_extract(m.details, '$.album') AS album,
        (m.caption IS NOT NULL AND m.caption <> '') AS captioned,
        lag(m.kind) OVER w AS p_kind, lag(m.sender_key) OVER w AS p_sender, lag(m.ts_ms) OVER w AS p_ts,
        lag(json_extract(m.details, '$.album')) OVER w AS p_album,
        lead(m.kind) OVER w AS n_kind, lead(m.sender_key) OVER w AS n_sender, lead(m.ts_ms) OVER w AS n_ts
    FROM message AS m WHERE m.kind <> 0
    WINDOW w AS (PARTITION BY m.chat_id ORDER BY m.ts_ms, m.msg_id))";

const LOOKS: &[(&str, &str)] = &[
    ("album counter, all days: name total", "SELECT printf('%s %d', name, sum(value)) FROM counter WHERE name LIKE 'album%' GROUP BY name"),
    ("albums, all days: items albums", "SELECT printf('%d %d', n, count(*)) FROM (SELECT count(*) AS n FROM message WHERE kind IN (2, 3) AND json_extract(details, '$.album') IS NOT NULL
        GROUP BY chat_id, json_extract(details, '$.album')) GROUP BY n ORDER BY n"),
    ("albums, all days: items spread_s_bucket albums (spread: newest less oldest item)", "SELECT printf('%d %d %d', n, b, count(*)) FROM (SELECT n, CASE WHEN s < 2000 THEN 0 WHEN s < 10000 THEN 2 WHEN s < 60000 THEN 10 WHEN s < 600000 THEN 60 ELSE 600 END AS b FROM (SELECT count(*) AS n, max(ts_ms) - min(ts_ms) AS s FROM message WHERE kind IN (2, 3) AND json_extract(details, '$.album') IS NOT NULL
        GROUP BY chat_id, json_extract(details, '$.album'))) GROUP BY n, b ORDER BY n, b"),
    ("albums, all days: items with_other_messages_between albums", "SELECT printf('%d %d %d', n, between_ > 0, count(*)) FROM (SELECT count(*) AS n,
        (SELECT count(*) FROM message AS x WHERE x.chat_id = a.chat_id AND x.ts_ms BETWEEN min(a.ts_ms) AND max(a.ts_ms)
            AND (x.kind NOT IN (2, 3) OR json_extract(x.details, '$.album') IS NOT json_extract(a.details, '$.album')) AND x.kind <> 0) AS between_
        FROM message AS a WHERE a.kind IN (2, 3) AND json_extract(a.details, '$.album') IS NOT NULL GROUP BY a.chat_id, json_extract(a.details, '$.album')) GROUP BY n, between_ > 0"),
    ("albums, all days: items captioned_items albums", "SELECT printf('%d %d %d', n, c, count(*)) FROM (SELECT count(*) AS n, sum(caption IS NOT NULL AND caption <> '') AS c
        FROM message WHERE kind IN (2, 3) AND json_extract(details, '$.album') IS NOT NULL GROUP BY chat_id, json_extract(details, '$.album')) GROUP BY n, c ORDER BY n"),
    ("photos and videos straight after one of the same sender, no album: gap_s_bucket count", "MEDIA SELECT printf('%d %d', b, count(*)) FROM (SELECT CASE WHEN g < 2000 THEN 0 WHEN g < 10000 THEN 2 WHEN g < 60000 THEN 10 WHEN g < 600000 THEN 60 ELSE 600 END AS b FROM (SELECT ts_ms - p_ts AS g FROM o WHERE kind IN (2, 3) AND p_kind IN (2, 3) AND sender_key = p_sender AND album IS NULL AND p_album IS NULL)) GROUP BY b ORDER BY b"),
    ("bursts: media of one sender with nothing between and at most 60 s apart: items with_album captioned_items bursts", "MEDIA, s AS (SELECT chat_id, ts_ms, album, captioned, CASE WHEN p_kind IN (2, 3) AND p_sender = sender_key AND ts_ms - p_ts <= 60000 THEN 0 ELSE 1 END AS starts FROM o WHERE kind IN (2, 3)),
        r AS (SELECT chat_id, album, captioned, sum(starts) OVER (PARTITION BY chat_id ORDER BY ts_ms ROWS UNBOUNDED PRECEDING) AS run FROM s)
        SELECT printf('%d %d %d %d', n, a, c, count(*)) FROM (SELECT count(*) AS n, count(album) > 0 AS a, sum(captioned) AS c FROM r GROUP BY chat_id, run) WHERE n > 1 GROUP BY n, a, c ORDER BY n, a, c"),
    ("bursts of 2 or more by day from newest, and album headers that day: day bursts headers", "MEDIA, s AS (SELECT chat_id, ts_ms, CASE WHEN p_kind IN (2, 3) AND p_sender = sender_key AND ts_ms - p_ts <= 60000 THEN 0 ELSE 1 END AS starts FROM o WHERE kind IN (2, 3)),
        r AS (SELECT chat_id, ts_ms, sum(starts) OVER (PARTITION BY chat_id ORDER BY ts_ms ROWS UNBOUNDED PRECEDING) AS run FROM s),
        k AS (SELECT CAST(max(ts_ms) / 86400000 AS INTEGER) AS day FROM r GROUP BY chat_id, run HAVING count(*) > 1)
        SELECT printf('%d %d %d', day - (SELECT max(day) FROM counter), count(*), coalesce((SELECT value FROM counter AS x WHERE x.name = 'album_headers' AND x.day = k.day), 0)) FROM k WHERE day >= (SELECT max(day) FROM counter) - 6 GROUP BY day ORDER BY day"),
    ("newest 16 pairs without an album, 3 days: hours_ago chat_kind mine kinds gap_ms captions next_same_sender_media", "MEDIA SELECT printf('%d %d %d %d%d %d %d %d', ((SELECT max(ts_ms) FROM message) - ts_ms) / 3600000,
        (SELECT c.kind FROM chat AS c WHERE c.chat_id = o.chat_id), sender_key = 0, p_kind, kind, ts_ms - p_ts, captioned,
        coalesce(n_kind IN (2, 3) AND n_sender = sender_key, 0))
        FROM o WHERE kind IN (2, 3) AND p_kind IN (2, 3) AND sender_key = p_sender AND album IS NULL AND p_album IS NULL
            AND ts_ms > (SELECT max(ts_ms) FROM message) - 3 * 86400000 ORDER BY ts_ms DESC LIMIT 16"),
    ("newest 8 albums, 3 days: hours_ago chat_kind mine photos videos spread_ms", "SELECT printf('%d %d %d %d %d %d', ((SELECT max(ts_ms) FROM message) - max(ts_ms)) / 3600000,
        (SELECT c.kind FROM chat AS c WHERE c.chat_id = m.chat_id), min(sender_key = 0), sum(kind = 2), sum(kind = 3), max(ts_ms) - min(ts_ms))
        FROM message AS m WHERE kind IN (2, 3) AND json_extract(details, '$.album') IS NOT NULL AND ts_ms > (SELECT max(ts_ms) FROM message) - 3 * 86400000
        GROUP BY chat_id, json_extract(details, '$.album') ORDER BY max(ts_ms) DESC LIMIT 8"),
];

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn d4_albums() {
    let folder = PathBuf::from(std::env::var_os("PEOPLE_INSPECT_FOLDER").expect("PEOPLE_INSPECT_FOLDER"));
    let database = folder.join("whatsapp_data.db");
    let key = Key::load_or_create(&folder.join("db.key.dpapi"), &[&database], ENTROPY).expect("the key");
    let store = Store::open(&database, key).expect("the store");
    let report = store
        .read(|c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in LOOKS {
                out.push_str(&format!("== {title}\n"));
                match rows::<Text, String>(c, &sql.replace("MEDIA", MEDIA), &[]) {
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

/// What a history message is to the album question.
enum Item {
    /// An album header: how many photos and videos it says will follow, and its message ID.
    Header(u32, String),
    /// A photo or video: its album link, and whether it has a caption.
    Media(Option<String>, bool),
    Other,
}

fn item(message: &wa::Message, id: &str) -> Item {
    use wa::message_association::AssociationType;
    let mut current = message;
    let mut link = None;
    for _ in 0..8 {
        if current.associated_child_message.is_set() {
            return Item::Other;
        }
        if let Some(association) = current.message_context_info.as_option().and_then(|info| info.message_association.as_option()) {
            if association.association_type == Some(AssociationType::MEDIA_ALBUM) {
                link = link.or_else(|| association.parent_message_key.as_option().and_then(|key| key.id.clone()));
            }
        }
        if let Some(album) = current.album_message.as_option() {
            return Item::Header(album.expected_image_count.unwrap_or(0) + album.expected_video_count.unwrap_or(0), id.to_owned());
        }
        if let Some(image) = current.image_message.as_option() {
            return Item::Media(link, image.caption.as_deref().is_some_and(|text| !text.trim().is_empty()));
        }
        if let Some(video) = current.video_message.as_option() {
            return Item::Media(link, video.caption.as_deref().is_some_and(|text| !text.trim().is_empty()));
        }
        let next = current.ephemeral_message.as_option().and_then(|inner| inner.message.as_option())
            .or_else(|| current.view_once_message.as_option().and_then(|inner| inner.message.as_option()))
            .or_else(|| current.view_once_message_v2.as_option().and_then(|inner| inner.message.as_option()))
            .or_else(|| current.device_sent_message.as_option().and_then(|inner| inner.message.as_option()));
        match next {
            Some(inner) => current = inner,
            None => return Item::Other,
        }
    }
    Item::Other
}

fn bucket(n: usize) -> String {
    if n <= 6 { n.to_string() } else if n <= 10 { "7-10".into() } else { "11+".into() }
}

fn gap_bucket(seconds: u64) -> &'static str {
    match seconds { 0..=1 => "0-1s", 2..=9 => "2-9s", 10..=59 => "10-59s", _ => "60s+" }
}

/// The recorded history chunks (`native\fixtures-local`, a copy of the PC's recordings, only read):
/// whether each album header is followed by as many photos and videos of its sender as it says,
/// whether they carry its link, and how many runs of photos would group only by time.
#[test]
#[ignore = "looks at the PC's recordings; see the file's comment"]
fn d4_history_albums() {
    let folder = PathBuf::from(std::env::var_os("PEOPLE_FIXTURES").expect("PEOPLE_FIXTURES"));
    let mut looks: BTreeMap<String, u64> = BTreeMap::new();
    let mut add = |name: String| *looks.entry(name).or_default() += 1;
    let mut runs: Vec<_> = std::fs::read_dir(&folder).expect("the recordings").flatten().map(|entry| entry.path()).collect();
    runs.sort();
    for run in runs.iter().filter(|run| run.is_dir()) {
        let mut chunks: Vec<_> = std::fs::read_dir(run).expect("a run").flatten().map(|entry| entry.path()).collect();
        chunks.retain(|file| file.extension().is_some_and(|extension| extension == "pb"));
        chunks.sort();
        for chunk in chunks {
            let Ok(history) = history_sync_decode(&std::fs::read(&chunk).expect("a chunk")) else {
                add("chunks: undecodable".into());
                continue;
            };
            add("chunks: read".into());
            for conversation in &history.conversations {
                let mut all: Vec<(u64, (bool, String), Item)> = conversation.messages.iter().rev()
                    .filter_map(|one| one.message.as_option())
                    .map(|info| {
                        let key = info.key.as_option();
                        let sender = (key.and_then(|key| key.from_me).unwrap_or(false),
                            key.and_then(|key| key.participant.clone()).or_else(|| info.participant.clone()).unwrap_or_default());
                        let id = key.and_then(|key| key.id.clone()).unwrap_or_default();
                        let what = info.message.as_option().map_or(Item::Other, |message| item(message, &id));
                        (info.message_timestamp.unwrap_or(0), sender, what)
                    })
                    .collect();
                all.sort_by_key(|(ts, _, _)| *ts);
                let mut in_header = vec![false; all.len()];
                for (i, (ts, sender, what)) in all.iter().enumerate() {
                    match what {
                        Item::Media(link, captioned) => add(format!("items: linked {} captioned {}", link.is_some(), captioned)),
                        Item::Header(expected, id) => {
                            let mut following = 0;
                            let mut linked = 0;
                            let mut captioned = 0;
                            let mut spread = 0;
                            for j in i + 1..all.len() {
                                let (at, by, next) = &all[j];
                                let Item::Media(link, words) = next else { break };
                                if by != sender { break; }
                                if following == *expected as usize { break; }
                                following += 1;
                                in_header[j] = true;
                                linked += usize::from(link.as_deref() == Some(id.as_str()));
                                captioned += usize::from(*words);
                                spread = at - ts;
                            }
                            let fit = match following.cmp(&(*expected as usize)) {
                                std::cmp::Ordering::Equal => "all follow",
                                std::cmp::Ordering::Less => "fewer follow",
                                std::cmp::Ordering::Greater => "more",
                            };
                            let linked = if linked == following { "all linked" } else if linked == 0 { "none linked" } else { "some linked" };
                            add(format!("headers: expected {} / {fit} / {linked} / captioned {} / header to last {}", bucket(*expected as usize), bucket(captioned), gap_bucket(spread)));
                        }
                        Item::Other => {}
                    }
                }
                // Runs of the same sender's photos and videos with nothing between, each at most 10 s
                // after the one before: those no header holds are what a time rule alone would group.
                let mut i = 0;
                while i < all.len() {
                    if !matches!(all[i].2, Item::Media(..)) { i += 1; continue; }
                    let mut j = i + 1;
                    while j < all.len() && matches!(all[j].2, Item::Media(..)) && all[j].1 == all[i].1 && all[j].0 - all[j - 1].0 <= 10 { j += 1; }
                    let size = j - i;
                    if size >= 2 {
                        let held = (i..j).filter(|&k| in_header[k]).count();
                        let held = if held == size { "all in a header" } else if held == 0 { "no header" } else { "partly in a header" };
                        let linked = (i..j).filter(|&k| matches!(&all[k].2, Item::Media(Some(_), _))).count();
                        let linked = if linked == size { "all linked" } else if linked == 0 { "none linked" } else { "some linked" };
                        add(format!("runs within 10 s: size {} / {held} / {linked}", bucket(size)));
                    }
                    i = j;
                }
            }
        }
    }
    let report: String = looks.iter().map(|(name, count)| format!("{name}: {count}\n")).collect();
    println!("{report}");
}