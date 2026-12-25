//! A bot's chat is one chat (C5 test, 25 Dec). WhatsApp's phone app kept Meta AI under a phone
//! number, and the history brings its chat under that number. Live, Meta AI writes under its own bot
//! ID, so the user's three messages to it and its three replies went into a second chat, and the old one
//! ended a week earlier. WhatsApp Web shows them as one chat.
//!
//! WhatsApp's bot directory names the default bot, Meta AI, by its bot ID: WhatsApp Web asks for it
//! once per start, and so does People, after the first connect. The number Meta AI had before bots had
//! IDs of their own is public and fixed; the directory doesn't give it. `identity::bot_was` makes one
//! account of the two, whichever bot it is.

use super::status::{Phase, Status};
use crate::engine::identity::{self, Ids};
use crate::engine::ingest::{Ingest, stopped};
use tokio::sync::watch;
use whatsapp_rust::{Client, Jid, async_trait};

/// The number WhatsApp's phone app kept Meta AI's chat under (`KnownAccounts` in the app names it).
pub(super) const DEFAULT_BOT_NUMBER: &str = "13135550002@s.whatsapp.net";

/// Who answers. The tests have their own.
#[async_trait]
pub(super) trait Directory: Send + Sync {
    /// The default bot's ID, or `None` when the server didn't say.
    async fn default_bot(&self) -> Option<Jid>;
}

#[async_trait]
impl Directory for Client {
    async fn default_bot(&self) -> Option<Jid> {
        self.bots().list().await.ok()?.default_bot.map(|bot| bot.jid)
    }
}

/// Asks once, after the first connect of this start; runs until then or `stop`.
pub(super) async fn link_default(ingest: &Ingest, directory: &impl Directory, mut status: watch::Receiver<Status>, stop: watch::Receiver<bool>) {
    tokio::select! {
        connected = status.wait_for(|status| status.phase == Phase::Connected) => {
            if connected.is_err() {
                return;
            }
        }
        () = stopped(stop) => return,
    }
    let Some(bot) = directory.default_bot().await else {
        return log("the bot directory named no default bot");
    };
    let Ok(number) = DEFAULT_BOT_NUMBER.parse::<Jid>() else { return };
    match ingest.write(move |b| identity::bot_was(b, &bot, &Ids::of([&number]))).await {
        Ok(true) => log("the default bot's two chats are one now"),
        Ok(false) => {}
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

    const BOT: &str = "100000000000001@bot";

    struct Answers(Option<&'static str>);

    #[async_trait]
    impl Directory for Answers {
        async fn default_bot(&self) -> Option<Jid> {
            self.0.and_then(|bot| bot.parse().ok())
        }
    }

    fn connected() -> watch::Receiver<Status> {
        watch::channel(Status { phase: Phase::Connected, catching_up: 0 }).1
    }

    #[tokio::test]
    async fn the_bots_new_chat_becomes_part_of_the_old_one() {
        let (_folder, ingest) = start("bot-merge").await;
        // The history's chat under the number, archived; then live messages under the bot ID, with an
        // edit of the reply and a reaction to it.
        play(&ingest, &[message(DEFAULT_BOT_NUMBER, DEFAULT_BOT_NUMBER, "OLD1", 100, text("an old answer")), archive(DEFAULT_BOT_NUMBER, true, 150)]).await;
        play(
            &ingest,
            &[
                message(BOT, ME_PN, "ASK1", 200, text("a question")),
                message(BOT, BOT, "ANS1", 210, text("a sh")),
                message(BOT, BOT, "ED1", 215, edit("ANS1", "a short answer")),
                message(BOT, ME_PN, "RE1", 220, reaction("ANS1", false, None, "👍", 220)),
            ],
        )
        .await;
        assert_eq!(one(&ingest, "SELECT count(*) FROM chat WHERE kind = 0 AND person_id <> 0").await, 2, "two chats before");

        let (_stop_send, stop) = watch::channel(false);
        link_default(&ingest, &Answers(Some(BOT)), connected(), stop).await;

        assert_eq!(one(&ingest, "SELECT count(*) FROM chat WHERE kind = 0 AND person_id <> 0").await, 1, "one chat after");
        assert_eq!(one(&ingest, "SELECT count(*) FROM merged_chat").await, 1, "the app hears that the new one moved");
        assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE kind = 1").await, 3, "every message in the one chat");
        assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = 'ANS1' AND text = 'a short answer' AND edited_ts_ms > 0").await, 1);
        assert_eq!(one(&ingest, "SELECT count(*) FROM reaction").await, 1);
        assert_eq!(one(&ingest, "SELECT archived FROM chat WHERE kind = 0 AND person_id <> 0").await, 1, "still archived");
        assert_eq!(one(&ingest, "SELECT count(*) FROM person WHERE lid = '100000000000001@bot'").await, 1, "receipts go to the bot ID");

        // A later reply under the bot ID lands there too; asking again changes nothing.
        play(&ingest, &[message(BOT, BOT, "ANS2", 300, text("more"))]).await;
        let (_stop_send, stop) = watch::channel(false);
        link_default(&ingest, &Answers(Some(BOT)), connected(), stop).await;
        assert_eq!(one(&ingest, "SELECT count(*) FROM chat WHERE kind = 0 AND person_id <> 0").await, 1);
        assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE kind = 1").await, 4);
        assert_eq!(one(&ingest, "SELECT value FROM counter WHERE name = 'bot_chats_merged'").await, 1, "joined once");
    }

    #[tokio::test]
    async fn without_the_old_chat_or_an_answer_nothing_changes() {
        let (_folder, ingest) = start("bot-alone").await;
        play(&ingest, &[message(BOT, BOT, "ANS1", 210, text("hello"))]).await;
        let (_stop_send, stop) = watch::channel(false);
        link_default(&ingest, &Answers(Some(BOT)), connected(), stop).await;
        let (_stop_send, stop) = watch::channel(false);
        link_default(&ingest, &Answers(None), connected(), stop).await;
        assert_eq!(one(&ingest, "SELECT count(*) FROM chat WHERE kind = 0 AND person_id <> 0").await, 1);
        assert_eq!(one(&ingest, "SELECT count(*) FROM merged_chat").await, 0);
    }
}
