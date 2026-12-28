//! What is still on its way to WhatsApp, for the question before quitting (`UX-NOTIF-15`, D5b).

use crate::engine::changes::{FIRST, LAST};
use crate::engine::outgoing::MEDIA;
use crate::engine::sends::TEXT;
use crate::engine::store::StoreError;
use crate::engine::store::sql::row;
use diesel::sql_types::BigInt;
use diesel::sqlite::SqliteConnection;

/// The user's messages (texts and files, each file of an album once) and changes to messages (a
/// reaction, an edit, a delete, a star, a pin) that wait in the outbox. Read and played receipts
/// aren't the user's sends, and a message that was given up on ("Not sent") has left the outbox.
pub(crate) fn sending(c: &mut SqliteConnection) -> Result<(i64, i64), StoreError> {
    let found: Option<(i64, i64)> = row!(
        c,
        (BigInt, BigInt),
        "SELECT count(*) FILTER (WHERE kind IN (?, ?)), count(*) FILTER (WHERE kind BETWEEN ? AND ?) FROM outbox",
        TEXT,
        MEDIA,
        FIRST,
        LAST,
    )?;
    Ok(found.unwrap_or((0, 0)))
}