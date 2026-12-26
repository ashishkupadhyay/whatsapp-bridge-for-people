//! A bot's chat is one chat (C5 test, 25 Dec). WhatsApp's phone app kept Meta AI under a phone
//! number, and the history brings its chat under that number. Live, Meta AI writes under its own bot
//! ID, so the user's three messages to it and its three replies went into a second chat, and the old one
//! ended a week earlier. WhatsApp Web shows them as one chat.
//!
//! The number Meta AI had before bots had IDs of their own is public and fixed, and so is its bot ID
//! (the store had exactly it), so at every start, before any connection, the two are joined by that
//! known pair; `identity::bot_was` makes one account of them. The step logs what it did, kinds only.
//!
//! People asked WhatsApp's bot directory for the default bot's ID after the first connect, as WhatsApp
//! Web does. The C5 retest (25 Dec) showed its answer was nothing `bot_was` could use, and the known pair
//! has joined the chats since, so that request is gone (C5 retest 2, part 4).

use crate::engine::identity::{self, Ids};
use crate::engine::ingest::Ingest;
use whatsapp_rust::Jid;

/// The number WhatsApp's phone app kept Meta AI's chat under (`KnownAccounts` in the app names it).
pub(super) const DEFAULT_BOT_NUMBER: &str = "13135550002@s.whatsapp.net";
/// Meta AI's own bot ID, as WhatsApp Web knows it (a public account, the same for every user).
pub(super) const DEFAULT_BOT_ID: &str = "867051314767696@bot";

/// Makes one account of the default bot's number and its bot ID; once per start, before any connection.
pub(super) async fn link_default(ingest: &Ingest) {
    let (Ok(bot), Ok(number)) = (DEFAULT_BOT_ID.parse::<Jid>(), DEFAULT_BOT_NUMBER.parse::<Jid>()) else { return };
    match ingest.write(move |b| identity::bot_was(b, &bot, &Ids::of([&number]))).await {
        Ok(true) => log("the default bot's two chats are one now"),
        Ok(false) => log("the default bot: nothing to join"),
        Err(error) => log(&format!("the default bot's chats couldn't be joined: {error}")),
    }
}

fn log(line: &str) {
    crate::bridge_log(crate::BRIDGE_LOG_INFO, &format!("bots: {line}"));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::ingest::tests::{ME_PN, archive, edit, message, one, play, reaction, start, text};

    /// The C5 retest: the old chat under the number, archived, and the live one under Meta AI's own ID,
    /// with an edit of a reply and a reaction to it. The start joins them, and a later reply lands in the
    /// one chat; another start changes nothing.
    #[tokio::test]
    async fn the_bots_new_chat_becomes_part_of_the_old_one() {
        let (_folder, ingest) = start("bot-merge").await;
        play(&ingest, &[message(DEFAULT_BOT_NUMBER, DEFAULT_BOT_NUMBER, "OLD1", 100, text("an old answer")), archive(DEFAULT_BOT_NUMBER, true, 150)]).await;
        play(
            &ingest,
            &[
                message(DEFAULT_BOT_ID, ME_PN, "ASK1", 200, text("a question")),
                message(DEFAULT_BOT_ID, DEFAULT_BOT_ID, "ANS1", 210, text("a sh")),
                message(DEFAULT_BOT_ID, DEFAULT_BOT_ID, "ED1", 215, edit("ANS1", "a short answer")),
                message(DEFAULT_BOT_ID, ME_PN, "RE1", 220, reaction("ANS1", false, None, "👍", 220)),
            ],
        )
        .await;
        assert_eq!(one(&ingest, "SELECT count(*) FROM chat WHERE kind = 0 AND person_id <> 0").await, 2, "two chats before");

        link_default(&ingest).await;

        assert_eq!(one(&ingest, "SELECT count(*) FROM chat WHERE kind = 0 AND person_id <> 0").await, 1, "one chat after");
        assert_eq!(one(&ingest, "SELECT count(*) FROM merged_chat").await, 1, "the app hears that the new one moved");
        assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE kind = 1").await, 3, "every message in the one chat");
        assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = 'ANS1' AND text = 'a short answer' AND edited_ts_ms > 0").await, 1);
        assert_eq!(one(&ingest, "SELECT count(*) FROM reaction").await, 1);
        assert_eq!(one(&ingest, "SELECT archived FROM chat WHERE kind = 0 AND person_id <> 0").await, 1, "still archived");
        assert_eq!(one(&ingest, "SELECT count(*) FROM person WHERE lid = '867051314767696@bot'").await, 1, "receipts go to the bot ID");

        play(&ingest, &[message(DEFAULT_BOT_ID, DEFAULT_BOT_ID, "ANS2", 300, text("more"))]).await;
        link_default(&ingest).await;
        assert_eq!(one(&ingest, "SELECT count(*) FROM chat WHERE kind = 0 AND person_id <> 0").await, 1, "a later reply joins it");
        assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE kind = 1").await, 4);
        assert_eq!(one(&ingest, "SELECT value FROM counter WHERE name = 'bot_chats_merged'").await, 1, "joined once");
    }

    #[tokio::test]
    async fn without_the_old_chat_nothing_changes() {
        let (_folder, ingest) = start("bot-alone").await;
        play(&ingest, &[message(DEFAULT_BOT_ID, DEFAULT_BOT_ID, "ANS1", 210, text("hello"))]).await;
        link_default(&ingest).await;
        assert_eq!(one(&ingest, "SELECT count(*) FROM chat WHERE kind = 0 AND person_id <> 0").await, 1);
        assert_eq!(one(&ingest, "SELECT count(*) FROM merged_chat").await, 0);
    }
}
