//! "Frequently contacted" at the top of the forward picker (fix 5, UX-CHAT-42), as on the phone: the
//! chats the user wrote to most lately. Only chat IDs leave here; the picker has their names.

use super::chats::Folder;
use crate::engine::store::StoreError;
use crate::engine::store::sql::rows;
use diesel::sql_types::BigInt;
use diesel::sqlite::SqliteConnection;

/// How far back the user's own messages count: 30 days (our choice; the phone doesn't say).
pub(crate) const WINDOW_MS: i64 = 30 * 24 * 60 * 60 * 1000;

/// A chat counts from this many of the user's messages in the window on, so one reply doesn't make it frequent.
pub(crate) const FEWEST: i64 = 3;

/// The most the picker shows: as many as one forward takes.
pub(crate) const MOST: i64 = 5;

/// The chats the user wrote the most messages to in the 30 days before `now_ms`, most first, then
/// the newest. Notices, placeholders and messages deleted for the user don't count; locked chats
/// never show. The `message_page` index reads each recently active chat's window only.
pub(crate) fn frequent(c: &mut SqliteConnection, now_ms: i64) -> Result<Vec<i64>, StoreError> {
    let since = now_ms - WINDOW_MS;
    let sql = format!(
        "SELECT chat_id FROM (
             SELECT c.chat_id AS chat_id, c.last_ts_ms AS last_ts_ms,
                    (SELECT count(*) FROM message AS m
                     WHERE m.chat_id = c.chat_id AND m.ts_ms >= ? AND m.sender_key = 0
                           AND m.kind NOT IN (0, 16) AND m.deleted_for_me = 0) AS sent
             FROM chat AS c
             WHERE c.last_ts_ms >= ? AND c.folder IN ({}, {}))
         WHERE sent >= ? ORDER BY sent DESC, last_ts_ms DESC, chat_id DESC LIMIT ?",
        Folder::Chats as i64,
        Folder::Archived as i64,
    );
    let found = rows::<(BigInt,), (i64,)>(c, &sql, &[since.into(), since.into(), FEWEST.into(), MOST.into()])?;
    Ok(found.into_iter().map(|(chat,)| chat).collect())
}

#[cfg(test)]
mod tests {
    use super::frequent;
    use crate::engine::ingest::tests::{ANA, BEN, GROUP, ME_PN, message, play, start, text};

    const DAY_S: i64 = 24 * 60 * 60;

    async fn chat_of(ingest: &crate::engine::ingest::Ingest, jid: &'static str) -> i64 {
        crate::engine::outbox_tests::chat_and_places(ingest, jid).await.0
    }

    #[tokio::test]
    async fn the_chats_the_user_wrote_to_most_lately_come_first() {
        let (_folder, ingest) = start("frequent").await;
        let now_s = 100 * DAY_S;
        let mut steps = Vec::new();
        // Ben: four of the user's messages this week; the group: three; Ana: two, and many more
        // from her and from long ago, which don't count.
        for n in 0..4 {
            steps.push(message(BEN, ME_PN, &format!("B{n}"), now_s - DAY_S + n, text("made up")));
        }
        for n in 0..3 {
            steps.push(message(GROUP, ME_PN, &format!("G{n}"), now_s - 2 * DAY_S + n, text("made up")));
        }
        for n in 0..2 {
            steps.push(message(ANA, ME_PN, &format!("A{n}"), now_s - DAY_S + n, text("made up")));
        }
        for n in 0..6 {
            steps.push(message(ANA, ANA, &format!("R{n}"), now_s - DAY_S + 10 + n, text("made up")));
            steps.push(message(ANA, ME_PN, &format!("O{n}"), now_s - 40 * DAY_S + n, text("made up")));
        }
        play(&ingest, &steps).await;
        let (ana, ben, group) = (chat_of(&ingest, ANA).await, chat_of(&ingest, BEN).await, chat_of(&ingest, GROUP).await);
        assert!(ana > 0 && ben > 0 && group > 0);

        let found = ingest.store().read(move |c| frequent(c, now_s * 1000)).await.expect("read");
        assert_eq!(found, [ben, group], "Ana has only two of the user's messages in the 30 days");
    }
}
