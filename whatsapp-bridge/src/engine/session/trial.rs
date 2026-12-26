//! The first connections to a real account, before there is an app around the new core.
//! `People\tools\engine\Start-FirstConnection.ps1` starts it and shows what it says. That is numbers
//! only (SEC-LOG-01), and the code to link with, which goes to the script's window and nowhere else.
//! It reads and links, and never sends a message.

use super::status::Phase;
use super::tests::Nowhere;
use super::{Network, Session, Status};
use crate::engine::ingest::{app_state, groups};
use crate::engine::query::chats::{self, Chat, Preview};
use crate::engine::store::StoreError;
use crate::engine::store::sql::{row, rows};
use crate::engine::testing::number;
use diesel::sql_types::{BigInt, Text};
use diesel::sqlite::SqliteConnection;
use std::collections::HashMap;
use std::io::Write;
use std::path::PathBuf;
use std::time::{Duration, Instant};

const FOLDER: &str = "PEOPLE_FIRST_CONNECTION";
/// Set to try out the script: no network, and a made-up code.
const OFFLINE: &str = "PEOPLE_FIRST_CONNECTION_OFFLINE";
/// A key of its own, so that its files and the app's can't be mixed up.
const ENTROPY: &[u8] = b"People.v1 first connection";
const BETWEEN_LOOKS: Duration = Duration::from_secs(1);
const BETWEEN_NUMBERS: Duration = Duration::from_secs(5);

/// What has come so far.
struct Numbers {
    rev: i64,
    chats: i64,
    archived: i64,
    messages: i64,
    /// Pieces of history that came and aren't stored yet.
    history: i64,
    /// Groups and collections WhatsApp still has to be asked for.
    missing: i64,
}

impl Numbers {
    /// Whether older chats still come. New messages don't count: in a busy account they never stop.
    fn still_come(&self, before: Option<&Self>) -> bool {
        let sync = |n: &Self| (n.chats + n.archived, n.missing);
        self.history > 0 || before.is_none_or(|before| sync(before) != sync(self))
    }

    fn read(c: &mut SqliteConnection) -> Result<Self, StoreError> {
        Ok(Self {
            rev: chats::rev(c)?,
            chats: number(c, "SELECT count(*) FROM chat WHERE folder = 1")?,
            archived: number(c, "SELECT count(*) FROM chat WHERE folder = 2")?,
            // The exact number is too slow to count every second.
            messages: number(c, "SELECT value - 1 FROM meta WHERE key = 'next_msg_id'")?,
            history: number(c, "SELECT count(*) FROM history_chunk")?,
            missing: groups::unknown(c, i64::MAX)?.len() as i64 + app_state::behind(c)?.len() as i64,
        })
    }
}

/// What is said at the end: how many of everything, and the delivery counters.
fn totals(c: &mut SqliteConnection) -> Result<Vec<(String, i64)>, StoreError> {
    rows::<(Text, BigInt), _>(
        c,
        "SELECT 'chats in the list', count(*) FROM chat WHERE folder = 1
         UNION ALL SELECT 'chats archived', count(*) FROM chat WHERE folder = 2
         UNION ALL SELECT 'chats locked', count(*) FROM chat WHERE folder = 3
         UNION ALL SELECT 'chats not shown', count(*) FROM chat WHERE folder = 0
         UNION ALL SELECT 'unread chats in the list', count(*) FROM chat WHERE folder = 1 AND (unread > 0 OR marked_unread = 1)
         UNION ALL SELECT 'messages', count(*) FROM message WHERE kind <> 0
         UNION ALL SELECT 'messages that could not be decrypted', count(*) FROM message WHERE kind = 18
         UNION ALL SELECT 'messages not here, known from a receipt or reaction', count(*) FROM message WHERE kind = 0
         UNION ALL SELECT 'people with a saved name', count(*) FROM person WHERE saved_name IS NOT NULL
         UNION ALL SELECT 'history not stored yet', count(*) FROM history_chunk
         UNION ALL SELECT * FROM (SELECT 'counter ' || name, sum(value) FROM counter GROUP BY name ORDER BY name)",
        &[],
    )
}

/// Tells what happens to the archive when a message comes: does the phone take the chat out of it?
#[derive(Default)]
struct Archive {
    rev: i64,
    /// Messages older than this came with the history.
    since_ms: i64,
    chats: HashMap<i64, Chat>,
    /// Archived chats that got a message, and when.
    waiting: HashMap<i64, Instant>,
}

impl Archive {
    /// Looks at what changed since the last time.
    fn look(&mut self, changes: chats::Changes, say: &mut impl FnMut(String)) {
        let first = self.rev == 0;
        self.rev = changes.rev;
        for (gone, _) in changes.merged {
            self.chats.remove(&gone);
            self.waiting.remove(&gone);
        }
        for chat in changes.chats {
            let Some(before) = self.chats.insert(chat.id, chat.clone()) else { continue };
            if first || before.folder != 2 {
                continue;
            }
            let newer = |new: &&Preview| before.preview.as_ref().is_none_or(|old| old.msg_id < new.msg_id);
            if let Some(new) = chat.preview.as_ref().filter(newer).filter(|_| chat.last_ts_ms > self.since_ms) {
                let who = if new.sender.id == 0 { "you sent" } else { "received" };
                let muted = if chat.muted_until_ms == 0 { "not muted" } else { "muted" };
                say(format!("ARCHIVE: a message came to an archived chat ({who}, the chat is {muted})"));
                self.waiting.insert(chat.id, Instant::now());
            }
            if chat.folder == 1 {
                say(match self.waiting.remove(&chat.id) {
                    Some(since) => format!("ARCHIVE: the phone took that chat out, {} s after the message", since.elapsed().as_secs()),
                    None => "ARCHIVE: a chat was taken out, without a new message".into(),
                });
            }
        }
    }

    fn still_waiting(&mut self, longer_than: Duration, say: &mut impl FnMut(String)) {
        self.waiting.retain(|_, since| {
            let waits = since.elapsed() < longer_than;
            if !waits {
                say(format!("ARCHIVE: {} s later that chat is still archived", longer_than.as_secs()));
            }
            waits
        });
    }
}

/// Follows the session until `stop`, or until it ended, and closes it. `quiet`: how long nothing has
/// to come for "everything is here".
async fn follow(session: Session, stop: impl Future<Output = ()>, quiet: Duration, mut say: impl FnMut(String)) {
    let (store, mut status) = (session.ingest.store().clone(), session.status());
    // Scanning the code takes as long as it takes: the time counts from the first connection.
    let (mut start, mut connected) = (Instant::now(), false);
    let (mut changed, mut shown) = (start, None::<(Instant, String)>);
    let (mut told, mut numbers) = (None, None::<Numbers>);
    let (mut first_chats, mut complete) = (false, false);
    let mut archive = Archive::default();
    tokio::pin!(stop);
    loop {
        let now = status.borrow_and_update().clone();
        if told.as_ref() != Some(&now) {
            say_status(&now, &mut say);
            if !connected && matches!(now.phase, Phase::Connected) {
                (start, changed, connected) = (Instant::now(), Instant::now(), true);
            }
            told = Some(now.clone());
        }
        let Ok(found) = store.read(Numbers::read).await else { break };
        if found.still_come(numbers.as_ref()) {
            changed = Instant::now();
            complete &= found.history == 0;
        }
        let text = format!(
            "chats {}, archived {}, messages {}, history waiting {}, still to ask for {}",
            found.chats, found.archived, found.messages, found.history, found.missing
        );
        if shown.as_ref().is_none_or(|(at, shown)| *shown != text && at.elapsed() >= BETWEEN_NUMBERS) {
            say(text.clone());
            shown = Some((Instant::now(), text));
        }
        if !first_chats && found.chats > 0 {
            first_chats = true;
            say(format!("FIRST CHATS after {} s", start.elapsed().as_secs()));
        }
        if archive.rev > 0 && archive.rev != found.rev {
            let rev = archive.rev;
            let Ok(changes) = store.read(move |c| chats::changes(c, rev)).await else { break };
            archive.look(changes, &mut say);
        }
        // WhatsApp may never answer for a group the user has left.
        let wait = if found.missing > 0 { quiet * 3 } else { quiet };
        let waits = now.catching_up > 0 || found.chats + found.archived == 0;
        if !complete && !waits && changed.elapsed() >= wait {
            complete = true;
            say(format!("EVERYTHING STORED after {} s. No older chats or messages since then", (changed - start).as_secs()));
            let setting = store.read(|c| row!(c, BigInt, "SELECT value FROM meta WHERE key = 'unarchive_chats'")).await;
            say(match setting {
                Ok(Some(1)) => "ARCHIVE: the phone's setting says that a new message takes a chat out".into(),
                Ok(Some(_)) => "ARCHIVE: the phone's setting says that chats stay archived".into(),
                _ => "ARCHIVE: the phone didn't say what its setting is".into(),
            });
            if archive.rev == 0 {
                archive.since_ms = whatsapp_rust::chrono::Utc::now().timestamp_millis();
                let Ok(all) = store.read(|c| chats::changes(c, 0)).await else { break };
                archive.look(all, &mut say);
                say("READY for a message to an archived chat".into());
            }
        }
        numbers = Some(found);
        archive.still_waiting(Duration::from_secs(60), &mut say);
        if matches!(now.phase, Phase::Ended(_)) {
            break;
        }
        tokio::select! {
            _ = status.changed() => {}
            () = tokio::time::sleep(BETWEEN_LOOKS) => {}
            () = &mut stop => break,
        }
    }
    for (name, value) in store.read(totals).await.unwrap_or_default() {
        say(format!("TOTAL {name}: {value}"));
    }
    let closing = Instant::now();
    session.shut_down().await;
    say(format!("CLOSED in {} ms", closing.elapsed().as_millis()));
}

fn say_status(status: &Status, say: &mut impl FnMut(String)) {
    say(match &status.phase {
        Phase::Connecting => "STATUS connecting".into(),
        // Not what the code is.
        Phase::Linking { valid, .. } => format!("STATUS a code to scan, valid for {} s", valid.as_secs()),
        Phase::Connected => format!("STATUS connected, {} waiting on the server", status.catching_up),
        Phase::Ended(super::status::End::LoggedOut(_)) => {
            "STATUS ended: this device was removed on the phone. Delete this folder with -Remove, then start again.".into()
        }
        Phase::Ended(end) => format!("STATUS ended: {end:?}"),
    });
}

/// One line for the script. It may be gone already; then the files still have to be closed, and
/// `println!` would panic.
fn tell(kind: &str, text: &str) {
    let _ = writeln!(std::io::stdout(), "\n{kind} {text}");
}

/// The library's messages about the phone's change lists, which tell why one doesn't come. IDs, keys
/// and long numbers in them are replaced (SEC-LOG-01). Of the detailed ones only those about a
/// snapshot that doesn't validate (they say whether the key or the count is wrong) and about the copy
/// the phone is asked for.
struct LibraryLines;

impl log::Log for LibraryLines {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        // "pdo": the phone's answer when it is asked to send a list back.
        let ours = ["AppState", "pdo"].iter().any(|part| metadata.target().contains(part));
        metadata.level() <= log::Level::Debug && ours
    }

    fn log(&self, record: &log::Record) {
        if self.enabled(record.metadata()) {
            let text = record.args().to_string();
            if record.level() == log::Level::Debug && !text.contains("MAC mismatch:") && !text.contains("recover") {
                return;
            }
            let text = scrub(&text);
            tell("say", &format!("LIBRARY {}: {}", record.level(), text.chars().take(240).collect::<String>()));
        }
    }

    fn flush(&self) {}
}

/// Keeps words, and short ones such as counts; a long one with a digit (a phone number, a key, a MAC)
/// and any with an @ becomes #.
fn scrub(text: &str) -> String {
    let word = |word: &str| {
        let plain = word.chars().all(|c| c.is_ascii_alphabetic() || "_-:=,.()[]{}\"'/".contains(c));
        let short = word.chars().filter(char::is_ascii_alphanumeric).count() <= 6 && !word.contains('@');
        if plain || short { word.to_owned() } else { "#".to_owned() }
    };
    text.split_whitespace().map(word).collect::<Vec<_>>().join(" ")
}

/// Not a test: the script starts it, with the folder for its files.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "links to a WhatsApp account; Start-FirstConnection.ps1 starts it"]
async fn first_connection() {
    let Some(folder) = std::env::var_os(FOLDER).map(PathBuf::from) else { return };
    let offline = std::env::var_os(OFFLINE).is_some();
    if log::set_logger(&LibraryLines).is_ok() {
        log::set_max_level(log::LevelFilter::Debug);
    }
    let started = if offline {
        let nowhere = Nowhere::default();
        Session::start(&folder, ENTROPY, Network { sockets: nowhere.clone(), http: nowhere }).await
    } else {
        Session::start(&folder, ENTROPY, Network::real()).await
    };
    let session = match started {
        Ok(session) => session,
        Err(error) => return tell("say", &format!("ERROR it can't start: {error}")),
    };
    let mut status = session.status();
    let codes = tokio::spawn(async move {
        loop {
            // An empty one takes the old code off the screen.
            let code = match &status.borrow_and_update().phase {
                Phase::Linking { code, .. } => code.clone(),
                _ if offline => "not a real code".into(),
                _ => String::new(),
            };
            tell("code", &code);
            if status.changed().await.is_err() {
                return;
            }
        }
    });
    let (send, stop) = tokio::sync::oneshot::channel();
    // Its own thread, because nothing can interrupt it. Also ends when the script is gone.
    std::thread::spawn(move || {
        let _ = std::io::stdin().read_line(&mut String::new());
        let _ = send.send(());
    });
    let stop = async { drop(stop.await) };
    follow(session, stop, Duration::from_secs(20), |text| tell("say", &text)).await;
    codes.abort();
}

#[test]
fn library_lines_keep_words_only() {
    let line = "Snapshot regular_low v1234 MAC mismatch: computed=3f9a0b1c2d3e4f5a6b7c, the fold folded 412 of 415 records, \
                for 491234567890 and 4912@lid, key 0a1b2c3d";
    let kept = "Snapshot regular_low v1234 MAC mismatch: # the fold folded 412 of 415 records, for # and # key #";
    assert_eq!(scrub(line), kept);
}

#[tokio::test]
async fn it_tells_what_happens_to_archived_chats() {
    use crate::engine::ingest::tests::{ANA, BEN, archive, message, play, text};
    use crate::engine::testing::Folder;
    let folder = Folder::new("trial");
    let network = Nowhere::default();
    let session = super::tests::start(&folder, &network).await;
    let ingest = session.ingest.clone();
    play(&ingest, &[message(ANA, ANA, "A1", 10, text("secret")), message(BEN, BEN, "B1", 11, text("secret"))]).await;
    play(&ingest, &[archive(ANA, true, 12)]).await;
    let (said, mut heard) = tokio::sync::mpsc::unbounded_channel();
    let (send, stop) = tokio::sync::oneshot::channel::<()>();
    let following = follow(session, async { drop(stop.await) }, Duration::from_millis(1), move |text| {
        let _ = said.send(text);
    });
    let steps = async {
        let mut all = Vec::new();
        let mut until = async |part: &str| loop {
            let text = heard.recv().await.unwrap_or_else(|| panic!("never said: {part}"));
            all.push(text.clone());
            if text.contains(part) {
                return;
            }
        };
        until("FIRST CHATS").await;
        until("READY").await;
        // History that comes later is older than READY, and isn't what the test waits for.
        play(&ingest, &[message(ANA, ANA, "A0", 20, text("secret"))]).await;
        let now = whatsapp_rust::chrono::Utc::now().timestamp() + 1;
        play(&ingest, &[message(ANA, ANA, "A2", now, text("secret"))]).await;
        until("a message came to an archived chat (received, the chat is not muted)").await;
        play(&ingest, &[archive(ANA, false, now + 1)]).await;
        until("the phone took that chat out").await;
        send.send(()).expect("still there");
        until("TOTAL chats in the list: 2").await;
        until("TOTAL messages: 4").await;
        until("CLOSED").await;
        all
    };
    let ((), all) = tokio::join!(following, steps);
    // The made-up numbers' digits, not "49": "CLOSED in 149 ms" failed it once (26 Dec).
    assert!(all.iter().all(|text| !text.contains("secret") && !text.contains("491111") && !text.contains("71111")), "numbers only: {all:#?}");
    assert_eq!(all.iter().filter(|text| text.contains("a message came")).count(), 1, "{all:#?}");
}

