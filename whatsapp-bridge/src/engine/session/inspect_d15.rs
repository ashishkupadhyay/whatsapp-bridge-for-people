//! d15: the 30 Dec test of the d14 + E1 build. The slow HD video send (22:19 to 22:31 IST, 16:49 to
//! 17:02 UTC), the HD photo the phone showed without its blurred picture, and the Archived row's unread
//! chats (110 on the phone, 95 here), to be matched with the phone's list by date and count. From a
//! copy of the app's store. Not run by `cargo test`: run it with `--ignored` and
//! `PEOPLE_INSPECT_FOLDER` as `inspect.rs` says. Numbers, dates and kinds only (SEC-LOG-01).

use crate::engine::store::sql::rows;
use crate::engine::store::StoreError;
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;

/// A row's newest message that isn't a notice or a call (kinds 0 and 16), for a chat `c`.
const REAL: &str = "(SELECT m.ts_ms FROM message AS m WHERE m.chat_id = c.chat_id AND m.deleted_for_me = 0 AND m.kind NOT IN (0, 16)
    ORDER BY m.ts_ms DESC LIMIT 1)";
/// A chat's newest notice, for a chat `c`.
const NOTICE: &str = "(SELECT m.ts_ms FROM message AS m WHERE m.chat_id = c.chat_id AND m.deleted_for_me = 0 AND m.kind = 16
    ORDER BY m.ts_ms DESC LIMIT 1)";
/// g group, b business, p person, l list.
const KIND: &str = "CASE WHEN c.kind = 1 THEN 'g' WHEN c.kind = 2 THEN 'l' WHEN p.verified_name IS NOT NULL THEN 'b' ELSE 'p' END";

/// The values a look may print: settings' words, never a name or a username.
const WORDS: &str = "'on', 'off', 'true', 'false', 'regular', 'admin_add', 'all_member_add', 'admin_link', 'all_member_link', 'admin_share', 'all_member_share'";

const LOOKS: &[(&str, &str)] = &[
    (
        "The 23 Dec read points (read_msg_id past every message): the read point against its chat's Read change (applied_change action 5), in seconds; the Read change's day; marked_unread; how many share the same read point",
        "SELECT printf('read-change=%s change_day=%s marked=%d same_point=%d', coalesce((c.read_ts_ms - a.ts_ms) / 1000, '-'), coalesce(strftime('%Y-%m-%d', a.ts_ms / 1000.0, 'unixepoch'), '-'),
             c.marked_unread, (SELECT count(*) FROM chat AS o WHERE o.read_ts_ms = c.read_ts_ms))
         FROM chat AS c LEFT JOIN applied_change AS a ON a.action = 5 AND a.id = c.chat_id
         WHERE c.read_msg_id = 9223372036854775807 AND strftime('%Y-%m-%d', c.read_ts_ms / 1000.0, 'unixepoch') = '2026-12-23' AND c.folder = 2",
    ),
    (
        "Read points a day or more after the chat's newest message, by the read point's day (UTC) and folder: day, folder, chats, of them with read_msg_id past every message (i64 max)",
        "SELECT printf('%s folder=%d chats=%d max_id=%d none_here=%d', day, folder, count(*), sum(max_id), sum(real IS NULL)) FROM (
             SELECT strftime('%Y-%m-%d', c.read_ts_ms / 1000.0, 'unixepoch') AS day, c.folder AS folder, c.read_msg_id = 9223372036854775807 AS max_id, {REAL} AS real
             FROM chat AS c WHERE c.read_ts_ms > coalesce({REAL}, c.last_phone_ts_ms, 0) + 86400000)
         GROUP BY day, folder ORDER BY day",
    ),
    (
        "Archived here, not counted, on a day of the phone's unmatched unread chats: day, kind, read point against the newest real message (s), unread_older, messages from others here, from the user, history complete, marked read how (rev of the read point not kept: -)",
        "SELECT printf('%s %s read-real=%d older=%d others=%d mine=%d complete=%d phone_ts=%s', day, kind, (read_ts - real) / 1000, older, others, mine, complete, phone) FROM (
             SELECT strftime('%d/%m/%Y', {REAL} / 1000.0, 'unixepoch', '+330 minutes') AS day, {KIND} AS kind, c.read_ts_ms AS read_ts, {REAL} AS real, c.unread_older AS older,
                 (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.sender_key <> 0 AND m.kind NOT IN (0, 16)) AS others,
                 (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.sender_key = 0 AND m.kind NOT IN (0, 16)) AS mine,
                 c.history_complete AS complete, coalesce(strftime('%d/%m/%Y', nullif(c.last_phone_ts_ms, 0) / 1000.0, 'unixepoch', '+330 minutes'), '-') AS phone
             FROM chat AS c LEFT JOIN person AS p ON p.person_id = c.person_id WHERE c.folder = 2 AND c.unread = 0 AND c.marked_unread = 0)
         WHERE day IN ('25/10/2026', '04/10/2025', '29/09/2025', '18/08/2025', '13/02/2025', '23/01/2025', '20/09/2024', '15/08/2024', '08/06/2024',
                       '07/06/2024', '03/06/2024', '22/04/2024', '06/12/2023', '18/11/2023', '04/11/2023', '29/09/2023', '17/09/2023', '19/01/2023')
         ORDER BY real DESC",
    ),
    (
        "Unread chats on the phone's Archived that may be elsewhere here: chats with unread or marked, not in Archived; folder, archived, kind, unread, older, newest real message's date",
        "SELECT printf('folder=%d archived=%d %s unread=%d older=%d marked=%d real=%s', c.folder, c.archived, {KIND}, c.unread, c.unread_older, c.marked_unread,
             coalesce(strftime('%d/%m/%Y', {REAL} / 1000.0, 'unixepoch', '+330 minutes'), '-'))
         FROM chat AS c LEFT JOIN person AS p ON p.person_id = c.person_id WHERE c.folder <> 2 AND c.archived AND (c.unread > 0 OR c.marked_unread)",
    ),
    (
        "Archived here, not counted, with a newest real message from someone else after the read point or none read: kind, date, read point set",
        "SELECT printf('%s real=%s read_set=%d older=%d', {KIND}, coalesce(strftime('%d/%m/%Y', {REAL} / 1000.0, 'unixepoch', '+330 minutes'), '-'), c.read_ts_ms > 0, c.unread_older)
         FROM chat AS c LEFT JOIN person AS p ON p.person_id = c.person_id
         WHERE c.folder = 2 AND c.unread = 0 AND c.marked_unread = 0 AND {REAL} IS NOT NULL AND c.read_ts_ms = 0
         ORDER BY {REAL} DESC",
    ),
    (
        "the user's photos and videos from 28 Dec: id, stored at (UTC), chat kind, message kind, ack, mime, size, sides, length, hd, state, small picture bytes, uploads (copy:file:encrypted:on server:stopped)",
        "SELECT printf('id=%d at=%s chat=%d kind=%d ack=%d mime=%s size=%d sides=%dx%d ms=%d hd=%d state=%d thumb=%d up=%s revoked=%d dfm=%d',
             m.msg_id, strftime('%m-%d %H:%M:%S', m.local_ts_ms / 1000.0, 'unixepoch'), c.kind, m.kind, m.ack, coalesce(d.mime, '-'), coalesce(d.size, -1),
             coalesce(d.width, -1), coalesce(d.height, -1), coalesce(d.duration_ms, -1), d.hd, d.state, coalesce((SELECT length(t.jpeg) FROM thumbnail AS t WHERE t.msg_id = m.msg_id), 0),
             coalesce((SELECT group_concat(printf('%d:%d:%d:%s:%d', u.copy, u.file_len, u.enc_len, iif(u.uploaded_ms > 0, strftime('%H:%M:%S', u.uploaded_ms / 1000.0, 'unixepoch'), '-'), u.stopped), ' ')
                 FROM upload AS u WHERE u.msg_id = m.msg_id), '-'), m.revoked, m.deleted_for_me)
         FROM message AS m JOIN media AS d ON d.msg_id = m.msg_id JOIN chat AS c ON c.chat_id = m.chat_id
         WHERE m.sender_key = 0 AND m.local_ts_ms >= unixepoch('2026-12-28 00:00:00') * 1000 AND (d.mime LIKE 'image/%' OR d.mime LIKE 'video/%')
         ORDER BY m.msg_id",
    ),
    (
        "notices from 29 Dec 12:00 UTC in all groups: at (UTC), by me, the chat is the test group, type, values that are words (others counted), keys",
        "SELECT printf('at=%s me=%d test=%d type=%s words=%s others=%d keys=%s', strftime('%m-%d %H:%M:%S', m.ts_ms / 1000.0, 'unixepoch'), m.sender_key = 0,
             m.chat_id = (SELECT chat_id FROM message WHERE sender_key = 0 AND kind = 2 ORDER BY msg_id DESC LIMIT 1),
             coalesce(json_extract(m.details, '$.type'), '-'),
             coalesce((SELECT group_concat(v.value, ',') FROM json_each(m.details, '$.values') AS v WHERE v.value IN ({WORDS})), '-'),
             coalesce((SELECT count(*) FROM json_each(m.details, '$.values') AS v WHERE v.value NOT IN ({WORDS})), 0),
             coalesce((SELECT group_concat(key) FROM json_each(m.details)), '-'))
         FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id
         WHERE c.kind = 1 AND m.kind = 16 AND json_valid(m.details) AND m.ts_ms >= unixepoch('2026-12-29 12:00:00') * 1000 ORDER BY m.ts_ms",
    ),
    (
        "notice types in the whole store, with words among their values: type, words, count",
        "SELECT printf('%s %s %d', type, words, count(*)) FROM (SELECT coalesce(json_extract(m.details, '$.type'), '-') AS type,
             coalesce((SELECT group_concat(v.value, ',') FROM json_each(m.details, '$.values') AS v WHERE v.value IN ({WORDS})), '-') AS words
             FROM message AS m WHERE m.kind = 16 AND json_valid(m.details)) GROUP BY type, words ORDER BY count(*) DESC",
    ),
    ("uploads still in the table", "SELECT printf('id=%d copy=%d file=%d enc=%d up=%d stopped=%d', msg_id, copy, file_len, enc_len, uploaded_ms > 0, stopped) FROM upload ORDER BY msg_id"),
    ("outbox", "SELECT printf('kind=%d state=%d attempts=%d err=%s', kind, state, attempts, coalesce(last_error, '-')) FROM outbox"),
    (
        "Archived, counted here: newest real message's date, unread, marked, kind; newest notice's date when newer",
        "SELECT printf('%s:%d%s%s%s', coalesce(strftime('%d/%m/%Y', real / 1000.0, 'unixepoch', '+330 minutes'), '-'), unread, kind, iif(marked, ' marked', ''),
             iif(notice > coalesce(real, 0), ' notice ' || strftime('%d/%m/%Y', notice / 1000.0, 'unixepoch', '+330 minutes'), ''))
         FROM (SELECT c.unread AS unread, c.marked_unread AS marked, {KIND} AS kind, {REAL} AS real, {NOTICE} AS notice
               FROM chat AS c LEFT JOIN person AS p ON p.person_id = c.person_id WHERE c.folder = 2 AND (c.unread > 0 OR c.marked_unread = 1))
         ORDER BY coalesce(real, 0) DESC",
    ),
    (
        "Archived, not counted here, with something from others after the read point: newest real message's date, kind, items after the read point (messages, notices, calls), unread_older; newest notice's date when newer",
        "SELECT printf('%s:%s msgs=%d notices=%d older=%d%s', coalesce(strftime('%d/%m/%Y', real / 1000.0, 'unixepoch', '+330 minutes'), '-'), kind, msgs, notices, older,
             iif(notice > coalesce(real, 0), ' notice ' || strftime('%d/%m/%Y', notice / 1000.0, 'unixepoch', '+330 minutes'), ''))
         FROM (SELECT {KIND} AS kind, {REAL} AS real, {NOTICE} AS notice, c.unread_older AS older,
                   (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.sender_key <> 0 AND m.kind NOT IN (0, 16) AND m.deleted_for_me = 0
                        AND (m.ts_ms, m.msg_id) > (c.read_ts_ms, c.read_msg_id)) AS msgs,
                   (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id AND m.kind IN (0, 16) AND m.deleted_for_me = 0
                        AND (m.ts_ms, m.msg_id) > (c.read_ts_ms, c.read_msg_id)) AS notices
               FROM chat AS c LEFT JOIN person AS p ON p.person_id = c.person_id WHERE c.folder = 2 AND c.unread = 0 AND c.marked_unread = 0)
         WHERE msgs > 0 OR notices > 0 OR older > 0
         ORDER BY coalesce(real, 0) DESC",
    ),
    (
        "Archived chats without any real message: kind, unread_older, last_phone_ts date, notices; count",
        "SELECT printf('%s older=%d phone=%s notices=%d count=%d', kind, older, phone, notices, count(*)) FROM (
             SELECT {KIND} AS kind, c.unread_older AS older, coalesce(strftime('%d/%m/%Y', nullif(c.last_phone_ts_ms, 0) / 1000.0, 'unixepoch', '+330 minutes'), '-') AS phone,
                 (SELECT count(*) FROM message AS m WHERE m.chat_id = c.chat_id) AS notices
             FROM chat AS c LEFT JOIN person AS p ON p.person_id = c.person_id WHERE c.folder = 2 AND {REAL} IS NULL)
         GROUP BY kind, older, phone, notices",
    ),
    (
        "All folders: chats whose list time is a notice's, newer than their newest real message; by folder",
        "SELECT printf('folder=%d %d', c.folder, count(*)) FROM chat AS c WHERE c.folder IN (1, 2) AND {NOTICE} > coalesce({REAL}, 0) GROUP BY c.folder",
    ),
    (
        "Archived chats in the order the app shows them (last_ts_ms) against the order by real messages: how many sit higher than the phone puts them",
        "SELECT printf('%d of %d', sum(last_ts_ms > coalesce(real, 0) + 60000), count(*)) FROM (SELECT c.last_ts_ms AS last_ts_ms, {REAL} AS real FROM chat AS c WHERE c.folder = 2)",
    ),
];

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn d15_test_of_30_dec() {
    let store = super::inspect::open_copy();
    let report = store
        .read(move |c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in LOOKS {
                out.push_str(&format!("== {title}\n"));
                let sql = sql.replace("{REAL}", REAL).replace("{NOTICE}", NOTICE).replace("{KIND}", KIND).replace("{WORDS}", WORDS);
                match rows::<Text, String>(c, &sql, &[]) {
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
