//! What the user sends from this PC, in the store (plan-09 stage D1: text). A message is stored with
//! its outbox row in one transaction before anything goes out (REL-SEND-01): a restart, a crash or
//! being offline loses nothing, and every try uses the ID made here, so WhatsApp never gets it twice.
//! `session::sending` takes the rows to WhatsApp; this file says what is due and what became of a try.
//!
//! "Not sent" (REL-SEND-02, ADR-P11, the coordinator's note of 26 Dec): only a refusal from WhatsApp,
//! or tries that failed on a connection that was up. Time offline, asleep or with People closed
//! doesn't count, and neither does a try that failed for want of a connection: the message keeps
//! its clock and goes when the PC is online again, as on the phone.

use super::batch::Batch;
use super::query::messages::Place;
use super::store::StoreError;
use super::store::sql::{row, rows, sql};
use diesel::sql_types::{BigInt, Binary, Nullable, Text};
use diesel::sqlite::SqliteConnection;

/// `outbox.kind` of a text message (1 and 2 are read and played receipts, `outbox.rs`).
pub(crate) const TEXT: i64 = 3;
/// `outbox.state`: waiting for a connection or its turn.
const WAITING: i64 = 0;
/// Written to WhatsApp, waiting for its ack.
const WRITTEN: i64 = 1;
/// `message.send_error` when the outbox gave up. WhatsApp's refusals are its positive codes.
pub(crate) const GAVE_UP: i64 = -1;
/// Tries on an up connection, each without an ack or with an error, before "Not sent".
pub(crate) const MOST_TRIES: i64 = 15;
/// The wait for an ack after the first try, then doubled, at most `LONGEST_WAIT_MS`: 15 tries take
/// about 2 hours of connected time (REL-SEND-02).
const FIRST_WAIT_MS: i64 = 30_000;
const LONGEST_WAIT_MS: i64 = 10 * 60_000;
/// The longest text WhatsApp takes, in characters.
pub(crate) const MAX_TEXT_CHARS: usize = 65_536;
/// The longest draft kept.
pub(crate) const MAX_DRAFT_CHARS: usize = MAX_TEXT_CHARS;

/// Whether the user can write in a chat (`query::chats::Chat::writing`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Writing {
    Yes = 0,
    /// The group lets only its admins send, and the user isn't one.
    AdminsOnly = 1,
    /// The user isn't a member of the group any more.
    NotMember = 2,
    /// A broadcast list: sent from the phone for now.
    Broadcast = 3,
}

/// `Writing` of the chat `c`, in SQL, for a chat row.
pub(crate) fn writing_sql(c: &str) -> String {
    let (yes, admins, gone, broadcast) =
        (Writing::Yes as i64, Writing::AdminsOnly as i64, Writing::NotMember as i64, Writing::Broadcast as i64);
    format!(
        "CASE WHEN {c}.kind = 2 THEN {broadcast}
              WHEN {c}.kind = 1 AND {c}.not_member <> 0 THEN {gone}
              WHEN {c}.kind = 1 AND {c}.announce <> 0
                   AND NOT EXISTS (SELECT 1 FROM member WHERE chat_id = {c}.chat_id AND person_id = 0 AND role > 0) THEN {admins}
              ELSE {yes} END"
    )
}

pub(crate) fn writing(c: &mut SqliteConnection, chat: i64) -> Result<Option<i64>, StoreError> {
    row!(c, BigInt, &format!("SELECT {} FROM chat AS c WHERE c.chat_id = ? AND c.deleted_ms = 0", writing_sql("c")), chat)
}

/// The text as it is stored and sent. Line breaks become `\n`, as the phone writes them: Windows'
/// text box gives `\r`, which the phone showed as a wide space (D1 test, "Multi     Line     Test").
/// `\r\n`, `\r`, U+0085, U+2028 and U+2029 are each one break. Other control characters, which
/// can come with a paste, are left out; tabs stay. The draft is cleaned the same way, so a draft
/// sent later is the same text.
pub(crate) fn clean_text(text: &str) -> String {
    let mut clean = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\r' => {
                chars.next_if_eq(&'\n');
                clean.push('\n');
            }
            '\n' | '\u{85}' | '\u{2028}' | '\u{2029}' => clean.push('\n'),
            '\t' => clean.push('\t'),
            c if c.is_control() => {}
            c => clean.push(c),
        }
    }
    clean
}

/// Why a text wasn't stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// There is no such chat.
    NoChat,
    /// The user can't write there (`Writing`).
    CantWrite,
}

/// The user sent `text` in `chat`: the message and its outbox row, under the WhatsApp ID `wa_id`,
/// with the chat's draft gone and the chat read up to it, as on the phone (SEC-PRIV-06: the user
/// acted). Returns the message's ID. The chat is the one the text was written in, whatever is on the
/// screen by now (pitfall on `CurrentChat`). `quoted`: the message it answers (D2, `replies.rs`); one
/// that went meanwhile is left out, and the text goes on its own.
pub(crate) fn send_text(b: &mut Batch, chat: i64, wa_id: &str, text: &str, quoted: Option<i64>) -> Result<Result<i64, Refused>, StoreError> {
    send_text_with(b, chat, wa_id, text, quoted, None)
}

/// `send_text` with the preview of a link in the text (D2, `links.rs`), which goes with it.
pub(crate) fn send_text_with(
    b: &mut Batch,
    chat: i64,
    wa_id: &str,
    text: &str,
    quoted: Option<i64>,
    link: Option<&super::links::Link>,
) -> Result<Result<i64, Refused>, StoreError> {
    match writing(b.c, chat)? {
        None => return Ok(Err(Refused::NoChat)),
        Some(can) if can == Writing::Yes as i64 => {}
        Some(_) => return Ok(Err(Refused::CantWrite)),
    }
    let (expiry_s, unread): (i64, bool) =
        row!(b.c, (BigInt, diesel::sql_types::Bool), "SELECT ephemeral_expiry_s, unread > 0 OR marked_unread <> 0 FROM chat WHERE chat_id = ?", chat)?
            .unwrap_or((0, false));
    let (id, now) = (b.new_msg_id(), b.now_ms);
    let expires_ms = if expiry_s > 0 { now + expiry_s * 1000 } else { 0 };
    let text = clean_text(text);
    sql!(
        b.c,
        "INSERT INTO message (msg_id, chat_id, sender_key, wa_id, ts_ms, ts_source, local_ts_ms, kind, text, ack, expires_ms, rev)
         VALUES (?, ?, 0, ?, ?, 1, ?, 1, ?, 0, ?, ?)",
        id,
        chat,
        wa_id,
        now,
        now,
        &text,
        expires_ms,
        b.rev,
    )?;
    sql!(
        b.c,
        "INSERT INTO outbox (wa_id, chat_id, kind, payload, created_ms) VALUES (?, ?, ?, ?, ?)",
        wa_id,
        chat,
        TEXT,
        Some(&[][..]),
        now,
    )?;
    // In a group, who it goes to (D3); a person chat has no members.
    crate::engine::ingest::receipts::keep_recipients(b, chat, wa_id)?;
    if let Some(link) = link.filter(|link| text.contains(&link.link)) {
        super::links::store(b, id, link)?;
    }
    if let Some(quoted) = quoted {
        let answered = super::replies::answer(b, id, chat, quoted)?;
        b.count(if answered { "replies_stored" } else { "replies_without_their_message" });
    }
    sql!(b.c, "DELETE FROM draft WHERE chat_id = ?", chat)?;
    if unread {
        super::outbox::mark_read(b, chat, Place { ts_ms: now, id })?;
    }
    b.touch(chat);
    b.count("sent_here_stored");
    Ok(Ok(id))
}

/// A message that is due to go, as the library sends it: a text, a file's message once its file is
/// on the media server, an album's header or an HD copy (D4b, `outgoing.rs`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Due {
    pub(crate) outbox_id: i64,
    pub(crate) chat_id: i64,
    /// The message's row, for what it answers (`replies::quoted`); an album's header has none (0).
    pub(crate) msg_id: i64,
    pub(crate) wa_id: String,
    /// Where it goes: the group's ID, or the person's, the LID first, as the read receipts go.
    pub(crate) to: String,
    pub(crate) group: bool,
    pub(crate) text: String,
    /// `outbox.kind`: `TEXT`, or `outgoing::MEDIA`, `ALBUM` or `HD_COPY`.
    pub(crate) kind: i64,
    /// An album header's counts (`outgoing::album_counts`).
    pub(crate) payload: Option<Vec<u8>>,
    /// The chat's disappearing timer, which goes with the message; 0 none.
    pub(crate) expiry_s: i64,
    /// Tries on an up connection that got no ack or an error.
    pub(crate) attempts: i64,
    /// It was written before and no ack came within the wait: this try counts, unless the wait
    /// ended long before this look (the PC slept).
    pub(crate) unanswered: bool,
    /// When its wait ended.
    pub(crate) late_from_ms: i64,
    /// How many forwards a forwarded text counts (D5c); 0: it wasn't forwarded.
    pub(crate) forwarded: i64,
}

/// The messages due now, in the order they were written. Those of a chat after one that isn't due
/// wait too, so that order holds within a chat (REL-SEND-03). A file whose upload isn't done doesn't
/// hold its chat up, as on the phone: a text written after a large video goes first. An HD copy goes
/// after its message's ack.
pub(crate) fn due(c: &mut SqliteConnection, now_ms: i64) -> Result<Vec<Due>, StoreError> {
    use super::outgoing::{ALBUM, HD_COPY, MEDIA};
    type Columns = (
        (BigInt, BigInt, Text, BigInt, BigInt, BigInt, Nullable<BigInt>, Nullable<Text>),
        (Nullable<Text>, BigInt, BigInt, BigInt, Nullable<Binary>, Nullable<BigInt>, Nullable<BigInt>, Nullable<BigInt>),
    );
    type Found = (
        (i64, i64, String, i64, i64, i64, Option<i64>, Option<String>),
        (Option<String>, i64, i64, i64, Option<Vec<u8>>, Option<i64>, Option<i64>, Option<i64>),
    );
    let found = rows::<Columns, Found>(
        c,
        "SELECT o.outbox_id, o.chat_id, o.wa_id, o.state, o.attempts, o.next_attempt_ms, m.msg_id,
                coalesce(ch.jid, p.lid, p.pn), m.text, ch.kind, ch.ephemeral_expiry_s, o.kind, o.payload,
                (SELECT u.uploaded_ms FROM upload AS u WHERE u.msg_id = m.msg_id AND u.wa_id = o.wa_id), m.ack, m.forwarded
         FROM outbox AS o
         JOIN chat AS ch ON ch.chat_id = o.chat_id
         LEFT JOIN person AS p ON p.person_id = ch.person_id
         LEFT JOIN message AS m ON (m.chat_id = o.chat_id AND m.sender_key = 0 AND m.wa_id = o.wa_id)
                                OR (o.kind = ? AND m.msg_id = o.msg_id)
         WHERE o.kind IN (?, ?, ?, ?)
         ORDER BY o.outbox_id",
        &[HD_COPY.into(), TEXT.into(), MEDIA.into(), ALBUM.into(), HD_COPY.into()],
    )?;
    let mut waiting_chats = Vec::new();
    let mut due = Vec::new();
    for ((outbox_id, chat_id, wa_id, state, attempts, next_ms, message, to), (text, chat_kind, expiry_s, kind, payload, uploaded, ack, forwarded)) in found {
        if waiting_chats.contains(&chat_id) {
            continue;
        }
        // A file still uploading, or an HD copy before its message's ack: not due, and its chat goes on.
        let files_wait = match kind {
            MEDIA => uploaded.unwrap_or(0) <= 0,
            HD_COPY => uploaded.unwrap_or(0) <= 0 || ack.unwrap_or(0) <= 0,
            _ => false,
        };
        if files_wait && state != WRITTEN {
            continue;
        }
        // No wait is longer than `LONGEST_WAIT_MS`. One that ends later began before the clock was
        // set back: it ends now rather than hours from now.
        if next_ms > now_ms && next_ms <= now_ms + LONGEST_WAIT_MS {
            waiting_chats.push(chat_id);
            continue;
        }
        // The message went (deleted for the user): `drop_unsendable` takes it. A chat without an
        // address goes with an empty one, which counts as a failed try and ends "Not sent": skipped
        // here, it would stay due and keep the loop awake.
        let (msg_id, text) = match (kind, message, text) {
            (TEXT, Some(msg_id), Some(text)) => (msg_id, text),
            (MEDIA | HD_COPY, Some(msg_id), _) => (msg_id, String::new()),
            (ALBUM, _, _) => (0, String::new()),
            _ => continue,
        };
        let to = to.unwrap_or_default();
        due.push(Due {
            outbox_id,
            chat_id,
            msg_id,
            wa_id,
            to,
            group: chat_kind == 1,
            text,
            kind,
            payload,
            expiry_s,
            attempts,
            unanswered: state == WRITTEN,
            late_from_ms: next_ms,
            forwarded: forwarded.unwrap_or(0),
        });
        // One at a time per chat: the next goes after this one was written.
        waiting_chats.push(chat_id);
    }
    Ok(due)
}
/// Outbox rows whose message is gone, deleted by the user before it went, or has no text: nothing
/// to send.
const UNSENDABLE: &str = "kind = ? AND NOT EXISTS (
     SELECT 1 FROM message AS m WHERE m.chat_id = outbox.chat_id AND m.sender_key = 0 AND m.wa_id = outbox.wa_id
         AND m.text IS NOT NULL)";

/// Whether `drop_unsendable` has anything to do. Read first: every write is a new revision, which
/// wakes the loops that wait for one, the sending loop too (D1 build: a write every 64 ms).
pub(crate) fn any_unsendable(c: &mut SqliteConnection) -> Result<bool, StoreError> {
    Ok(row!(c, BigInt, &format!("SELECT count(*) FROM outbox WHERE {UNSENDABLE}"), TEXT)?.unwrap_or(0) > 0)
}

pub(crate) fn drop_unsendable(b: &mut Batch) -> Result<usize, StoreError> {
    sql!(b.c, &format!("DELETE FROM outbox WHERE {UNSENDABLE}"), TEXT)
}

fn wait_ms(attempts: i64) -> i64 {
    (FIRST_WAIT_MS << attempts.clamp(0, 16)).min(LONGEST_WAIT_MS)
}

/// The library wrote it: it waits for its ack. A try that got no ack before counts now.
pub(crate) fn written(b: &mut Batch, outbox_id: i64, unanswered: bool) -> Result<(), StoreError> {
    let attempts: i64 = row!(b.c, BigInt, "SELECT attempts FROM outbox WHERE outbox_id = ?", outbox_id)?.unwrap_or(0) + i64::from(unanswered);
    if attempts >= MOST_TRIES {
        return give_up(b, outbox_id, "sends_given_up_unanswered");
    }
    sql!(
        b.c,
        "UPDATE outbox SET state = ?, attempts = ?, next_attempt_ms = ? WHERE outbox_id = ?",
        WRITTEN,
        attempts,
        b.now_ms + wait_ms(attempts),
        outbox_id,
    )?;
    b.count("sends_written");
    Ok(())
}

/// When this PC's clock said the library wrote message `wa_id` of `chat` last, while it waits for
/// its ack (`written`): `None` when it isn't such a message.
pub(crate) fn written_at(b: &mut Batch, chat: i64, wa_id: &str) -> Result<Option<i64>, StoreError> {
    let found: Option<(i64, i64)> = row!(
        b.c,
        (BigInt, BigInt),
        "SELECT next_attempt_ms, attempts FROM outbox WHERE kind IN (?, ?) AND chat_id = ? AND wa_id = ? AND state = ?",
        TEXT,
        super::outgoing::MEDIA,
        chat,
        wa_id,
        WRITTEN,
    )?;
    Ok(found.map(|(next, attempts)| next - wait_ms(attempts)))
}

/// The library couldn't write it. `connected`: the connection was up all along, so the try counts;
/// otherwise it waits for the next connection without counting.
pub(crate) fn not_written(b: &mut Batch, outbox_id: i64, connected: bool) -> Result<(), StoreError> {
    if !connected {
        sql!(b.c, "UPDATE outbox SET state = ?, next_attempt_ms = 0 WHERE outbox_id = ?", WAITING, outbox_id)?;
        b.count("sends_waiting_for_a_connection");
        return Ok(());
    }
    let attempts: i64 = row!(b.c, BigInt, "SELECT attempts + 1 FROM outbox WHERE outbox_id = ?", outbox_id)?.unwrap_or(1);
    if attempts >= MOST_TRIES {
        return give_up(b, outbox_id, "sends_given_up_after_errors");
    }
    sql!(
        b.c,
        "UPDATE outbox SET state = ?, attempts = ?, next_attempt_ms = ? WHERE outbox_id = ?",
        WAITING,
        attempts,
        b.now_ms + wait_ms(attempts - 1),
        outbox_id,
    )?;
    b.count("sends_failed_while_connected");
    Ok(())
}

/// The connection went: what waited for an ack is written again on the next one, under its ID,
/// and the wait so far doesn't count (the coordinator's note of 26 Dec).
pub(crate) fn connection_lost(b: &mut Batch) -> Result<(), StoreError> {
    use super::outgoing::{ALBUM, HD_COPY, MEDIA};
    sql!(
        b.c,
        "UPDATE outbox SET state = ?, next_attempt_ms = 0 WHERE kind IN (?, ?, ?, ?) AND state = ?",
        WAITING,
        TEXT,
        MEDIA,
        ALBUM,
        HD_COPY,
        WRITTEN,
    )?;
    Ok(())
}

/// Not sent: the message shows the red mark with "Try again" and "Delete" (UX-CHAT-29).
fn give_up(b: &mut Batch, outbox_id: i64, counter: &'static str) -> Result<(), StoreError> {
    let found: Option<(i64, String)> =
        row!(b.c, (BigInt, Text), "DELETE FROM outbox WHERE outbox_id = ? RETURNING chat_id, wa_id", outbox_id)?;
    if let Some((chat, wa_id)) = found {
        failed(b, chat, &wa_id, GAVE_UP)?;
    }
    b.count(counter);
    Ok(())
}

fn failed(b: &mut Batch, chat: i64, wa_id: &str, code: i64) -> Result<(), StoreError> {
    sql!(
        b.c,
        "UPDATE message SET send_error = ?, rev = ? WHERE chat_id = ? AND sender_key = 0 AND wa_id = ? AND ack = 0",
        code,
        b.rev,
        chat,
        wa_id,
    )?;
    b.touch(chat);
    Ok(())
}

/// WhatsApp's ack for one of the user's messages in `chat`: it leaves the outbox. `refused`:
/// `receipts::server_ack` marked it "Not sent".
pub(crate) fn acked(b: &mut Batch, chat: i64, wa_id: &str, refused: bool) -> Result<(), StoreError> {
    let gone = sql!(b.c, "DELETE FROM outbox WHERE kind IN (?, ?) AND chat_id = ? AND wa_id = ?", TEXT, super::outgoing::MEDIA, chat, wa_id)?;
    if gone > 0 {
        b.count(if refused { "sends_refused" } else { "sends_acked" });
    }
    Ok(())
}

/// The user's "Try again" on a message that wasn't sent: back in the outbox under the same ID, at
/// the end of its chat's queue. It counts as sent now, as on the phone (d9 test of 2026-12-29: a
/// photo cancelled at 00:51 and sent again showed 01:15 there): its time, and so its place in the
/// chat and the chat list's time, are the retry's. `false`: it isn't such a message.
pub(crate) fn try_again(b: &mut Batch, msg_id: i64) -> Result<bool, StoreError> {
    let found: Option<(i64, String)> = row!(
        b.c,
        (BigInt, Text),
        "UPDATE message SET send_error = NULL, ts_ms = ?, local_ts_ms = ?, ts_source = 1, rev = ? WHERE msg_id = ? AND sender_key = 0 AND ack = 0
             AND send_error IS NOT NULL AND kind = 1 AND revoked = 0 AND deleted_for_me = 0
         RETURNING chat_id, wa_id",
        b.now_ms,
        b.now_ms,
        b.rev,
        msg_id,
    )?;
    // A file's message goes again with its file (D4b).
    let Some((chat, wa_id)) = found else { return super::outgoing::try_again(b, msg_id) };
    sql!(
        b.c,
        "INSERT OR IGNORE INTO outbox (wa_id, chat_id, kind, payload, created_ms) VALUES (?, ?, ?, ?, ?)",
        &wa_id,
        chat,
        TEXT,
        Some(&[][..]),
        b.now_ms,
    )?;
    b.touch(chat);
    b.count("sends_tried_again");
    Ok(true)
}

/// The user's "Delete" on a message that wasn't sent: it leaves the chat for good, as WhatsApp's
/// "Delete for me" does. Only a failed one: one still pending may be on WhatsApp already, which D2's
/// delete handles. `false`: it isn't such a message.
pub(crate) fn delete_unsent(b: &mut Batch, msg_id: i64) -> Result<bool, StoreError> {
    let found: Option<(i64, String)> = row!(
        b.c,
        (BigInt, Text),
        "UPDATE message SET deleted_for_me = 1, text = NULL, rev = ? WHERE msg_id = ? AND sender_key = 0 AND ack = 0
             AND send_error IS NOT NULL AND deleted_for_me = 0
         RETURNING chat_id, wa_id",
        b.rev,
        msg_id,
    )?;
    let Some((chat, wa_id)) = found else { return Ok(false) };
    sql!(b.c, "DELETE FROM outbox WHERE kind IN (?, ?) AND chat_id = ? AND wa_id = ?", TEXT, super::outgoing::MEDIA, chat, &wa_id)?;
    // A file's message: its file leaves the media folder, its encrypted copy the outgoing folder
    // (`session::uploading`).
    super::ingest::messages::clear_if_deleted(b, msg_id)?;
    b.touch(chat);
    b.count("unsent_deleted");
    Ok(true)
}

/// When the next text is due after `now_ms`, if any waits for a time. One whose time has come but
/// waits behind an earlier one of its chat isn't counted: that one's ack or wait wakes the loop, and
/// counted, it would make the wait 0 again and again until then.
pub(crate) fn next_due(c: &mut SqliteConnection, now_ms: i64) -> Result<Option<i64>, StoreError> {
    use super::outgoing::{ALBUM, HD_COPY, MEDIA};
    row!(
        c,
        Nullable<BigInt>,
        "SELECT min(next_attempt_ms) FROM outbox WHERE kind IN (?, ?, ?, ?) AND next_attempt_ms > ?",
        TEXT,
        MEDIA,
        ALBUM,
        HD_COPY,
        now_ms,
    )
    .map(Option::flatten)
}

/// What the user left in a chat's message box: the text, and the message the reply bar answers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Draft {
    pub(crate) text: String,
    pub(crate) quoted: Option<i64>,
}

/// The user's unsent text in `chat`, kept for when it opens again (UX-CHAT-22), with the message it
/// answers (D2); nothing in both forgets it. `leaving`: the user left the chat (or People closes), so
/// the chat list shows it now, "Draft: …" with this time, and the chat takes its place by it (D2, as
/// the phone shows it). Saves while typing keep what the list shows: the row doesn't move under the
/// user's eyes, and a crash loses at most the last pause.
pub(crate) fn save_draft(b: &mut Batch, chat: i64, text: &str, quoted: Option<i64>, leaving: bool) -> Result<(), StoreError> {
    let text = clean_text(text);
    let quoted = match quoted {
        Some(quoted) if super::replies::answerable(b.c, chat, quoted)? => Some(quoted),
        _ => None,
    };
    let empty = text.trim().is_empty() && quoted.is_none();
    if empty {
        if leaving {
            if sql!(b.c, "DELETE FROM draft WHERE chat_id = ?", chat)? > 0 {
                b.touch(chat);
            }
        } else {
            // Emptied while typing: the list keeps its line until the user leaves.
            sql!(b.c, "DELETE FROM draft WHERE chat_id = ? AND listed_text IS NULL", chat)?;
            sql!(b.c, "UPDATE draft SET text = '', quoted_msg_id = NULL, saved_ms = ? WHERE chat_id = ?", b.now_ms, chat)?;
        }
        return Ok(());
    }
    let listed = (leaving && !text.trim().is_empty()).then_some(text.as_str());
    let saved = sql!(
        b.c,
        "INSERT INTO draft (chat_id, text, saved_ms, quoted_msg_id, listed_text, listed_ms)
         SELECT chat_id, ?, ?, ?, ?, iif(? IS NULL, 0, ?) FROM chat WHERE chat_id = ?
         ON CONFLICT (chat_id) DO UPDATE SET text = excluded.text, saved_ms = excluded.saved_ms,
             quoted_msg_id = excluded.quoted_msg_id,
             listed_text = iif(?, excluded.listed_text, draft.listed_text),
             listed_ms = iif(?, excluded.listed_ms, draft.listed_ms)",
        &text,
        b.now_ms,
        quoted,
        listed,
        listed,
        b.now_ms,
        chat,
        leaving,
        leaving,
    )?;
    if leaving && saved > 0 {
        b.touch(chat);
    }
    Ok(())
}

pub(crate) fn draft(c: &mut SqliteConnection, chat: i64) -> Result<Option<Draft>, StoreError> {
    let found: Option<(String, Option<i64>)> =
        row!(c, (Text, Nullable<BigInt>), "SELECT text, quoted_msg_id FROM draft WHERE chat_id = ?", chat)?;
    Ok(found
        .map(|(text, quoted)| Draft { text, quoted })
        .filter(|draft| !draft.text.is_empty() || draft.quoted.is_some()))
}
/// At start no chat is open, so a draft that was only saved while typing is one the user left, when
/// People closed or stopped: the list shows it now, from when it was last typed (D2). One left empty
/// goes. No write when there is nothing to do (REL-SEND-07).
pub(crate) fn list_left_drafts(b: &mut Batch) -> Result<(), StoreError> {
    let left = "listed_text IS NOT nullif(text, '') OR (text = '' AND quoted_msg_id IS NULL)";
    let chats = rows::<BigInt, i64>(b.c, &format!("SELECT chat_id FROM draft WHERE {left}"), &[])?;
    if chats.is_empty() {
        return Ok(());
    }
    sql!(b.c, "DELETE FROM draft WHERE text = '' AND quoted_msg_id IS NULL")?;
    sql!(
        b.c,
        "UPDATE draft SET listed_text = nullif(text, ''), listed_ms = iif(text = '', 0, saved_ms)
         WHERE listed_text IS NOT nullif(text, '')"
    )?;
    for chat in chats {
        b.touch(chat);
    }
    Ok(())
}