//! Who received, read and played a message, and how far the user has read (REL-TIME-04).

use super::messages::row_for;
use crate::engine::batch::Batch;
use crate::engine::identity::{self, Ids, ME};
use crate::engine::store::StoreError;
use crate::engine::store::sql::{row, sql};
use diesel::sql_types::{BigInt, Bool};
use whatsapp_rust::CompactString;
use whatsapp_rust::types::events::{Receipt, ServerAck};
use whatsapp_rust::types::presence::ReceiptType;

// `receipt.type`, and what `message.ack` becomes.
pub(crate) const SENT: i64 = 1;
pub(crate) const DELIVERED: i64 = 2;
pub(crate) const READ: i64 = 3;
pub(crate) const PLAYED: i64 = 4;

pub(crate) fn receipt(b: &mut Batch, receipt: &Receipt) -> Result<(), StoreError> {
    let source = &receipt.source;
    let (kind, own) = match &receipt.r#type {
        ReceiptType::Delivered => (DELIVERED, false),
        ReceiptType::Read => (READ, false),
        ReceiptType::Played => (PLAYED, false),
        ReceiptType::ReadSelf => (READ, true),
        ReceiptType::PlayedSelf => (PLAYED, true),
        // Between the devices and the server, handled by the library.
        _ => return Ok(()),
    };
    let alt = source.sender_alt.as_ref().filter(|_| !source.is_group);
    let Some(chat) = identity::chat(b, &source.chat, alt)? else { return Ok(()) };
    let reader = identity::person(b, &Ids::of([&source.sender].into_iter().chain(&source.sender_alt)))?;
    let ts_ms = receipt.timestamp.timestamp_millis();
    if own || source.is_from_me || reader == Some(ME) {
        return if kind == DELIVERED { Ok(()) } else { read_by_me(b, chat, kind, &receipt.message_ids, ts_ms) };
    }
    let Some(reader) = reader else { return Ok(()) };
    for id in &receipt.message_ids {
        received(b, chat, id, reader, kind, ts_ms)?;
    }
    Ok(())
}

/// `reader` got, read or played the user's own message.
pub(crate) fn received(
    b: &mut Batch,
    chat: i64,
    wa_id: &str,
    reader: i64,
    kind: i64,
    ts_ms: i64,
) -> Result<(), StoreError> {
    // An ID that isn't stored may be an edit's or an HD copy's, which count for their message
    // (`messages::keep_id`), or a delete's (`messages::revoke`) or a keep's (E2), which show no ticks.
    // Looked for only then; else a row waits for the message, as before. Before E1 the HD copy's and
    // the delete's left empty hidden rows.
    let message = match super::messages::stored_row(b, chat, ME, wa_id)? {
        Some(message) => message,
        None => match row!(
            b.c,
            (BigInt, Bool),
            "SELECT msg_id, revoked = 1 FROM message WHERE chat_id = ? AND sender_key = 0 AND json_valid(details)
               AND ((edited_ts_ms > 0 AND json_extract(details, '$.edit_id') = ?)
                    OR (kind IN (2, 3) AND json_extract(details, '$.hd_id') = ?)
                    OR (revoked = 1 AND json_extract(details, '$.revoke_id') = ?))
             ORDER BY msg_id DESC LIMIT 1",
            chat,
            wa_id,
            wa_id,
            wa_id,
        )? {
            Some((_, true)) => {
                b.count("receipts_for_a_delete");
                return Ok(());
            }
            Some((message, false)) => {
                b.count("receipts_for_an_edit_or_hd_copy");
                message
            }
            // The user's keep of a message (E2): its message, anyone's, shows nothing of it.
            None if crate::engine::keeps::is_a_keeps_id(b, chat, wa_id)? => {
                b.count("receipts_for_a_keep");
                return Ok(());
            }
            None => match row_for(b, chat, ME, wa_id)? {
                Some(message) => message,
                None => return Ok(()),
            },
        },
    };
    let new = sql!(
        b.c,
        "INSERT OR IGNORE INTO receipt (msg_id, recipient_id, type, ts_ms) VALUES (?, ?, ?, ?)",
        message,
        reader,
        kind,
        ts_ms,
    )?;
    if new == 0 {
        return Ok(());
    }
    b.count(if kind == DELIVERED { "delivered" } else { "read" });
    // In a group a message counts as delivered or read once every member it went to who is still in
    // the group has it (D3: one who joined later doesn't count). Without a member list that can't be
    // known, so it stays at sent.
    let ack = if identity::peer(b, chat)?.is_some() {
        kind
    } else {
        let mut ack = kind;
        while ack > SENT {
            let reached: Option<bool> = row!(
                b.c,
                Bool,
                "SELECT EXISTS (SELECT 1 FROM member WHERE chat_id = ? AND person_id <> 0) AND NOT EXISTS (
                     SELECT 1 FROM member AS m WHERE m.chat_id = ? AND m.person_id <> 0
                       AND (NOT EXISTS (SELECT 1 FROM recipient WHERE msg_id = ?)
                            OR EXISTS (SELECT 1 FROM recipient AS t WHERE t.msg_id = ? AND t.person_id = m.person_id))
                       AND NOT EXISTS (
                         SELECT 1 FROM receipt AS r WHERE r.msg_id = ? AND r.recipient_id = m.person_id AND r.type >= ?))",
                chat,
                chat,
                message,
                message,
                message,
                ack,
            )?;
            if reached == Some(true) {
                break;
            }
            ack -= 1;
        }
        ack
    };
    sql!(b.c, "UPDATE message SET ack = max(ack, ?), rev = ? WHERE msg_id = ?", ack, b.rev, message)?;
    b.touch(chat);
    Ok(())
}

/// Keeps who the user's own group message `wa_id` went to: the members now (D3, F-MSG-08). Once only,
/// so that a repeat of the message changes nothing; nothing when the members aren't known.
pub(crate) fn keep_recipients(b: &mut Batch, chat: i64, wa_id: &str) -> Result<(), StoreError> {
    let kept = sql!(
        b.c,
        "INSERT OR IGNORE INTO recipient (msg_id, person_id)
         SELECT m.msg_id, g.person_id FROM message AS m JOIN member AS g ON g.chat_id = m.chat_id
         WHERE m.chat_id = ? AND m.sender_key = 0 AND m.wa_id = ? AND m.kind NOT IN (0, 16) AND g.person_id <> 0
           AND NOT EXISTS (SELECT 1 FROM recipient AS t WHERE t.msg_id = m.msg_id)",
        chat,
        wa_id,
    )?;
    if kept > 0 {
        b.count("recipients_kept");
    }
    Ok(())
}

/// The user read or played these on another device. Everything before them is read too.
fn read_by_me(b: &mut Batch, chat: i64, kind: i64, ids: &[CompactString], ts_ms: i64) -> Result<(), StoreError> {
    let mut read = None;
    let mut waiting = Vec::new();
    for id in ids {
        let found: Option<(i64, i64)> = row!(
            b.c,
            (BigInt, BigInt),
            "SELECT ts_ms, msg_id FROM message WHERE chat_id = ? AND wa_id = ? AND sender_key <> 0
                 AND kind <> 0 AND ts_source <> 3",
            chat,
            id.as_str(),
        )?;
        if let (Some((_, message)), PLAYED) = (found, kind) {
            sql!(b.c, "UPDATE message SET ack = ?, rev = ? WHERE msg_id = ?", PLAYED, b.rev, message)?;
            b.touch(chat);
        }
        if found.is_none() {
            waiting.push(id);
        }
        read = read.max(found);
    }
    b.count(if kind == PLAYED { "played_on_another_device" } else { "read_on_another_device" });
    // Not here yet, or without its own time: the receipt waits a few minutes for its message, which
    // then counts as read (`read_before`), and moves nothing now. Before d15 it read the chat up to the
    // receipt's time, past every message; on 23 Dec that took away the phone's unread counts of 41
    // archived chats whose unread messages People never had. Kept with the early acks (`changes`):
    // the same wait, under a key no ack's ID has.
    if !waiting.is_empty() {
        b.count("read_before_its_message");
        sql!(b.c, "DELETE FROM early_ack WHERE at_ms < ?", b.now_ms - crate::engine::changes::EARLY_ACK_MS)?;
        for id in waiting {
            sql!(
                b.c,
                "INSERT OR REPLACE INTO early_ack (sent_id, error, ts_ms, at_ms) VALUES (?, NULL, ?, ?)",
                &read_key(id),
                ts_ms,
                b.now_ms,
            )?;
        }
    }
    match read {
        Some((ts_ms, message)) => read_up_to(b, chat, ts_ms, message),
        None => Ok(()),
    }
}

/// By the message's WhatsApp ID alone: the chat the receipt named can be merged into another before
/// the message comes (a person's phone-number chat and their LID chat).
fn read_key(wa_id: &str) -> String {
    format!("read:{wa_id}")
}

/// Message `message` from someone else came: read already if the user's phone said so before it came.
pub(crate) fn read_before(b: &mut Batch, chat: i64, wa_id: &str, message: i64, ts_ms: i64) -> Result<(), StoreError> {
    let waited = sql!(
        b.c,
        "DELETE FROM early_ack WHERE sent_id = ? AND at_ms >= ?",
        &read_key(wa_id),
        b.now_ms - crate::engine::changes::EARLY_ACK_MS,
    )?;
    if waited == 0 {
        return Ok(());
    }
    b.count("read_when_it_came");
    read_up_to(b, chat, ts_ms, message)
}

/// Moves the point up to which the chat is read. It never moves back.
pub(crate) fn read_up_to(b: &mut Batch, chat: i64, ts_ms: i64, message: i64) -> Result<(), StoreError> {
    let moved = sql!(
        b.c,
        "UPDATE chat SET unread_older = 0, read_ts_ms = ?, read_msg_id = ?
         WHERE chat_id = ? AND (read_ts_ms, read_msg_id) < (?, ?)",
        ts_ms,
        message,
        chat,
        ts_ms,
        message,
    )?;
    if moved == 0 {
        // Read up to somewhere inside what the phone had counted as unread.
        sql!(
            b.c,
            "UPDATE chat SET unread_older = min(unread_older, (
                 SELECT count(*) FROM message AS m
                 WHERE m.chat_id = chat.chat_id AND (m.ts_ms, m.msg_id) > (?, ?)
                   AND (m.ts_ms, m.msg_id) <= (chat.read_ts_ms, chat.read_msg_id)
                   AND m.sender_key <> 0 AND m.deleted_for_me = 0
                   AND (m.kind NOT IN (0, 16) OR (m.kind = 16 AND json_extract(m.details, '$.type') = 'pinned'))))
             WHERE chat_id = ? AND unread_older > 0",
            ts_ms,
            message,
            chat,
        )?;
    }
    sql!(b.c, "UPDATE chat SET marked_unread = 0 WHERE chat_id = ?", chat)?;
    b.touch(chat);
    Ok(())
}

/// How far this PC's clock may be from WhatsApp's and still count as right: WhatsApp's time is in
/// whole seconds and comes a network trip after this PC's.
const CLOCK_OFF_MS: i64 = 10_000;

/// WhatsApp has the user's message, and its time is the one that counts (REL-TIME-01). The time the
/// user pressed Send, which the bubble shows (UX-CHAT-100), was this PC's clock: when the time
/// WhatsApp got the message and this PC's time of writing it (`sends::written_at`) are more than
/// `CLOCK_OFF_MS` apart, the clock was wrong, and the pressed time moves by as much, so that a wrong
/// clock doesn't stay in the bubble (REL-TIME-03, REL-TEST-03). A late ack changes nothing of that.
pub(crate) fn server_ack(b: &mut Batch, ack: &ServerAck) -> Result<(), StoreError> {
    let (Some("message"), Some(to)) = (ack.class.as_deref(), &ack.from) else { return Ok(()) };
    let Some(chat) = identity::chat(b, to, None)? else { return Ok(()) };
    // A row that waits for its message (kind 0) gets its time from the message.
    let message: Option<i64> = row!(
        b.c,
        BigInt,
        "SELECT msg_id FROM message WHERE chat_id = ? AND sender_key = 0 AND wa_id = ? AND kind <> 0",
        chat,
        &ack.id,
    )?;
    let Some(message) = message else {
        // An album's header or an HD copy, which have no row of their own (D4b).
        if crate::engine::outgoing::acked_without_message(b, chat, &ack.id)? {
            return Ok(());
        }
        // No message of the user's: a change's ack, a reaction's or a delete's (D2b).
        let error = ack.error.as_deref().map(|error| error.parse().unwrap_or(0));
        let ts_ms = ack.timestamp.map(|at| at.timestamp_millis());
        return crate::engine::changes::server_ack(b, &ack.id, error, ts_ms);
    };
    if let Some(error) = &ack.error {
        sql!(
            b.c,
            "UPDATE message SET send_error = ?, rev = ? WHERE msg_id = ? AND ack = 0",
            error.parse().unwrap_or(0),
            b.rev,
            message,
        )?;
        b.count("send_errors");
        crate::engine::sends::acked(b, chat, &ack.id, true)?;
    } else {
        let at = ack.timestamp.map(|at| at.timestamp_millis());
        let off = at.zip(crate::engine::sends::written_at(b, chat, &ack.id)?).map(|(at, written)| at - written).filter(|off| off.abs() > CLOCK_OFF_MS);
        sql!(
            b.c,
            "UPDATE message SET ack = max(ack, ?), send_error = NULL, ts_ms = coalesce(?, ts_ms),
                 local_ts_ms = CASE WHEN ts_source <> 0 THEN local_ts_ms + coalesce(?, 0) ELSE local_ts_ms END,
                 ts_source = CASE WHEN ? THEN 0 ELSE ts_source END, rev = ? WHERE msg_id = ?",
            SENT,
            at,
            off,
            at.is_some(),
            b.rev,
            message,
        )?;
        b.count("server_acks");
        crate::engine::sends::acked(b, chat, &ack.id, false)?;
    }
    b.touch(chat);
    Ok(())
}