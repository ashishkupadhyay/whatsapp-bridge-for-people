//! e2: the 31 Dec test of the d15 build. The HD video sent at 10:18 IST (its two copies and its times:
//! the bubble's 10:18, then 10:22, the phone's 10:26), the group settings notice the list didn't show
//! (10:52 IST, and the retest at 11:18), and a business chat whose line was "This message can't be
//! shown here yet". From a copy of the app's store. Not run by `cargo test`: run it with `--ignored`
//! and `PEOPLE_INSPECT_FOLDER` as `inspect.rs` says. Numbers, times, kinds and protobuf field numbers
//! only (SEC-LOG-01).

use crate::engine::store::sql::rows;
use crate::engine::store::StoreError;
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;

/// An IST time of day from a column of milliseconds.
const IST: &str = "strftime('%H:%M:%S', {}/ 1000.0, 'unixepoch', '+330 minutes')";

const LOOKS: &[(&str, &str)] = &[
    (
        "the user's photos and videos from 31 Dec 04:40 UTC: id, chat kind, message kind, written (local_ts), WhatsApp's time (ts), ack, error, size, hd, state, uploads (copy:file bytes:on server at)",
        "SELECT printf('id=%d chat=%d kind=%d written=%s ts=%s source=%d ack=%d error=%d size=%d hd=%d state=%d up=%s', m.msg_id, c.kind, m.kind,
             {IST:m.local_ts_ms}, {IST:m.ts_ms}, m.ts_source, m.ack, m.send_error IS NOT NULL, coalesce(d.size, -1), d.hd, d.state,
             coalesce((SELECT group_concat(printf('%d:%d:%s', u.copy, u.file_len, iif(u.uploaded_ms > 0, {IST:u.uploaded_ms}, '-')), ' ')
                 FROM upload AS u WHERE u.msg_id = m.msg_id), '-'))
         FROM message AS m JOIN media AS d ON d.msg_id = m.msg_id JOIN chat AS c ON c.chat_id = m.chat_id
         WHERE m.sender_key = 0 AND m.local_ts_ms >= unixepoch('2026-12-31 04:40:00') * 1000 ORDER BY m.msg_id",
    ),
    (
        "group notices from 31 Dec 05:00 UTC: at (IST), by me, type, is its chat's line, the line's kind and type",
        "SELECT printf('at=%s me=%d type=%s is_line=%d line_kind=%d line_type=%s', {IST:m.ts_ms}, m.sender_key = 0, coalesce(json_extract(m.details, '$.type'), '-'),
             c.last_msg_id = m.msg_id, coalesce(l.kind, -1), coalesce(json_extract(l.details, '$.type'), '-'))
         FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id LEFT JOIN message AS l ON l.msg_id = c.last_msg_id
         WHERE c.kind = 1 AND m.kind = 16 AND json_valid(m.details) AND m.ts_ms >= unixepoch('2026-12-31 05:00:00') * 1000 ORDER BY m.ts_ms",
    ),
    (
        "business chats whose line is a message People can't show (kind 17): its day (IST), from me, its protobuf fields, raw bytes kept",
        "SELECT printf('day=%s me=%d fields=%s raw=%d', strftime('%d/%m', l.ts_ms / 1000.0, 'unixepoch', '+330 minutes'), l.sender_key = 0,
             coalesce(json_extract(l.details, '$.fields'), '-'), coalesce(length(l.raw), -1))
         FROM chat AS c JOIN person AS p ON p.person_id = c.person_id JOIN message AS l ON l.msg_id = c.last_msg_id
         WHERE p.verified_name IS NOT NULL AND l.kind = 17",
    ),
    (
        "messages People can't show, from 25 Dec: chat kind (b business), fields, count",
        "SELECT printf('%s fields=%s %d', chat, fields, count(*)) FROM (
             SELECT iif(p.verified_name IS NOT NULL, 'b', c.kind) AS chat, coalesce(json_extract(m.details, '$.fields'), '-') AS fields
             FROM message AS m JOIN chat AS c ON c.chat_id = m.chat_id LEFT JOIN person AS p ON p.person_id = c.person_id
             WHERE m.kind = 17 AND m.ts_ms >= unixepoch('2026-12-25') * 1000)
         GROUP BY chat, fields ORDER BY count(*) DESC",
    ),
];

/// The field numbers inside field `outer` of a stored message's protobuf, for the business message
/// above: they name its kind (`wa::Message`'s sub-message) without its content.
fn inner_fields(raw: &[u8]) -> Vec<(u64, Vec<u64>)> {
    fn varint(raw: &mut &[u8]) -> Option<u64> {
        let mut value = 0;
        for shift in (0..64).step_by(7) {
            let (&byte, rest) = raw.split_first()?;
            *raw = rest;
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Some(value);
            }
        }
        None
    }
    fn fields(mut raw: &[u8]) -> Option<Vec<(u64, &[u8])>> {
        let mut out = Vec::new();
        while !raw.is_empty() {
            let tag = varint(&mut raw)?;
            let len = match tag & 7 {
                0 => {
                    varint(&mut raw)?;
                    0
                }
                1 => 8,
                2 => usize::try_from(varint(&mut raw)?).ok()?,
                5 => 4,
                _ => return None,
            };
            let (part, rest) = (raw.get(..len)?, raw.get(len..)?);
            out.push((tag >> 3, if tag & 7 == 2 { part } else { &[][..] }));
            raw = rest;
        }
        Some(out)
    }
    fields(raw)
        .unwrap_or_default()
        .into_iter()
        .map(|(number, part)| (number, fields(part).map(|inner| inner.into_iter().map(|(n, _)| n).collect()).unwrap_or_default()))
        .collect()
}

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see the file's comment"]
async fn e2_test_of_31_dec() {
    let store = super::inspect::open_copy();
    let report = store
        .read(move |c: &mut SqliteConnection| {
            let mut out = String::new();
            for (title, sql) in LOOKS {
                out.push_str(&format!("== {title}\n"));
                let mut sql = sql.to_string();
                while let Some(start) = sql.find("{IST:") {
                    let end = start + sql[start..].find('}').expect("a closing brace");
                    let column = sql[start + 5..end].to_owned();
                    sql.replace_range(start..=end, &IST.replace("{}", &column));
                }
                match rows::<Text, String>(c, &sql, &[]) {
                    Ok(lines) => lines.iter().for_each(|line| out.push_str(&format!("{line}\n"))),
                    Err(error) => out.push_str(&format!("(failed: {error:?})\n")),
                }
            }
            out.push_str("== the business lines' inner fields (field: its fields)\n");
            let raws = rows::<diesel::sql_types::Binary, Vec<u8>>(
                c,
                "SELECT l.raw FROM chat AS c JOIN person AS p ON p.person_id = c.person_id JOIN message AS l ON l.msg_id = c.last_msg_id
                 WHERE p.verified_name IS NOT NULL AND l.kind = 17 AND l.raw IS NOT NULL",
                &[],
            );
            match raws {
                Ok(raws) => raws.iter().for_each(|raw| out.push_str(&format!("{:?}\n", inner_fields(raw)))),
                Err(error) => out.push_str(&format!("(failed: {error:?})\n")),
            }
            Ok::<_, StoreError>(out)
        })
        .await
        .expect("read");
    println!("{report}");
    store.close().await;
}
