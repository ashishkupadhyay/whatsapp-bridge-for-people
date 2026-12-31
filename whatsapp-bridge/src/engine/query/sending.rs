//! What is still on its way to WhatsApp, for the question before quitting (`UX-NOTIF-15`, D5b).

use crate::engine::changes::KINDS;
use crate::engine::outgoing::{MEDIA, PREPARING};
use crate::engine::sends::TEXT;
use crate::engine::store::StoreError;
use crate::engine::store::sql::row;
use diesel::sql_types::BigInt;
use diesel::sqlite::SqliteConnection;

/// The user's messages (texts and files, each file of an album once) and changes to messages (a
/// reaction, an edit, a delete, a star, a pin, a keep) that wait in the outbox. Read and played receipts
/// aren't the user's sends, and a message that was given up on ("Not sent") has left the outbox.
/// Third, the photos and videos whose copies the app is still making (`PREPARING`): apart, because a
/// quit loses them (`outgoing::drop_unprepared`), where the others go at the next start (d15).
pub(crate) fn sending(c: &mut SqliteConnection) -> Result<(i64, i64, i64), StoreError> {
    let found: Option<(i64, i64, i64)> = row!(
        c,
        (BigInt, BigInt, BigInt),
        &format!(
            "SELECT count(*) FILTER (WHERE kind IN (?, ?) AND NOT preparing), count(*) FILTER (WHERE kind IN {KINDS}),
                    count(*) FILTER (WHERE kind = ? AND preparing)
             FROM (SELECT o.kind, EXISTS (SELECT 1 FROM upload AS u WHERE u.msg_id = o.msg_id AND u.copy = 0 AND u.enc_len = ?) AS preparing
                   FROM outbox AS o)"
        ),
        TEXT,
        MEDIA,
        MEDIA,
        PREPARING,
    )?;
    Ok(found.unwrap_or((0, 0, 0)))
}