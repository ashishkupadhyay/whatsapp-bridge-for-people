//! The history the phone sends after linking, and older messages on request.
//!
//! The library tells the phone that a chunk arrived before we get it, and the phone never sends it
//! again. So a chunk is saved as it came first, and leaves the store in the same commit as its last
//! messages: an app that is killed halfway goes on with it at the next start.

use super::app_state::{Action, set_from_history};
use super::content::{self, Body, Content, Kind};
use super::messages::{self, Arrival, notice};
use super::receipts::{self, DELIVERED, PLAYED, READ, SENT};
use crate::engine::batch::{self, Batch};
use crate::engine::identity::{self, Ids, ME, Name};
use crate::engine::store::sql::{row, sql};
use crate::engine::store::{Store, StoreError};
use diesel::sql_types::{BigInt, Binary};
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::watch;
use wa::conversation::EndOfHistoryTransferType as End;
use wa::web_message_info::{Status, StubType};
use whatsapp_rust::buffa::Enumeration;
use whatsapp_rust::wacore::history_sync::HistorySyncStream;
use whatsapp_rust::waproto::codec::conversation_merge_from_slice;
use whatsapp_rust::waproto::whatsapp as wa;
use whatsapp_rust::{Jid, types::events::LazyHistorySync};

/// Messages per commit. One conversation is never split.
const PER_COMMIT: usize = 500;
/// A chunk whose storing failed this often (an error, or a panic) is set aside.
const MAX_TRIES: i64 = 3;
/// A chunk is set aside, too, after this many starts in a row that ended before its next commit: the
/// app was closed, killed or brought down (out of memory, an abort), maybe by the chunk itself. Each
/// start used to be a try, so three closes in a row gave a chunk up (C5); this limit is only there so
/// that a chunk that brings the app down can't do so at every start.
const MAX_STARTS: i64 = 10;
// A chunk set aside stays in the store as it came, for a version that can read it, and the log says
// so at each start (`set_aside`).

/// The phone's answer to a request for older messages (`pe_request_older`, E3) is a chunk of this kind.
pub(crate) const ON_DEMAND: i64 = 6;

/// What an answer to a request for older messages stored for one chat (E3), told once committed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Older {
    pub(crate) chat: i64,
    /// Messages new in the store.
    pub(crate) added: i64,
    /// The phone said it has nothing older: no message at all, or the end of the chat's history.
    pub(crate) nothing_older: bool,
}

pub(crate) fn save(b: &mut Batch, chunk: &LazyHistorySync) -> Result<(), StoreError> {
    sql!(
        b.c,
        "INSERT INTO history_chunk (sync_type, size, packed) VALUES (?, ?, ?)",
        i64::from(chunk.sync_type()),
        i64::try_from(chunk.decompressed_size()).unwrap_or(i64::MAX),
        Some(&chunk.compressed_bytes()[..]),
    )?;
    b.count("history_chunks");
    // Which kinds came, to find out why most group senders have no name (C2 test).
    b.count(match i64::from(chunk.sync_type()) {
        0 => "history_chunks_bootstrap",
        2 => "history_chunks_full",
        3 => "history_chunks_recent",
        4 => "history_chunks_push_name",
        5 => "history_chunks_non_blocking",
        6 => "history_chunks_on_demand",
        _ => "history_chunks_other",
    });
    Ok(())
}

/// Stores the oldest saved chunk. `false`: there was none. After `stop` it ends with the next
/// commit; the rest of the chunk waits for the next start.
pub(crate) async fn store_next(
    store: &Arc<Store>,
    stop: watch::Receiver<bool>,
    committed: impl Fn(i64, Vec<Older>) + Send + 'static,
) -> Result<bool, StoreError> {
    let Some((id, size, done, packed, sync_type)) = take(store).await? else { return Ok(false) };
    let failed = |store: Arc<Store>| async move {
        store.write(move |c| sql!(c, "UPDATE history_chunk SET tries = tries + 1 WHERE chunk_id = ?", id).map(drop)).await
    };
    let owner = store.clone();
    let store = store.clone();
    let runtime = tokio::runtime::Handle::current();
    let write = move |work: Box<dyn FnOnce(&mut Batch) -> Result<Vec<Older>, StoreError> + Send>| {
        let (older, rev) = runtime.block_on(batch::write(&store, super::now_ms(), work))?;
        committed(rev, older);
        Ok(())
    };
    let size = u64::try_from(size).unwrap_or_default();
    let on_demand = sync_type == ON_DEMAND;
    let storing = tokio::task::spawn_blocking(move || store_chunk(id, &packed, size, done, on_demand, &stop, write));
    match storing.await {
        Ok(Ok(())) => Ok(true),
        Ok(Err(StoreError::Stopped)) => Err(StoreError::Stopped),
        Ok(Err(error)) => {
            failed(owner).await?;
            Err(error)
        }
        // A panic in the chunk's storing.
        Err(_) => {
            failed(owner).await?;
            Err(StoreError::Stopped)
        }
    }
}

/// The oldest chunk that isn't set aside, its start counted (`MAX_STARTS`).
pub(super) async fn take(store: &Store) -> Result<Option<(i64, i64, i64, Vec<u8>, i64)>, StoreError> {
    store
        .write(|c| {
            row!(
                c,
                (BigInt, BigInt, BigInt, Binary, BigInt),
                "UPDATE history_chunk SET starts = starts + 1
                 WHERE chunk_id = (SELECT min(chunk_id) FROM history_chunk WHERE tries < ? AND starts < ?)
                 RETURNING chunk_id, size, done, packed, sync_type",
                MAX_TRIES,
                MAX_STARTS,
            )
        })
        .await
}

/// The chunks set aside: (failed, brought the app down). Logged at each start, counts only.
pub(crate) async fn set_aside(store: &Store) -> Result<(i64, i64), StoreError> {
    let (failed, down) = store
        .read(|c| {
            row!(
                c,
                (BigInt, BigInt),
                "SELECT coalesce(sum(tries >= ?), 0), coalesce(sum(tries < ? AND starts >= ?), 0) FROM history_chunk",
                MAX_TRIES,
                MAX_TRIES,
                MAX_STARTS,
            )
        })
        .await?
        .unwrap_or_default();
    if failed + down > 0 {
        crate::bridge_log(
            crate::BRIDGE_LOG_INFO,
            &format!("{failed} history chunks are set aside after failing, {down} after the app came down while storing them; kept as they came"),
        );
    }
    Ok((failed, down))
}

fn store_chunk(
    id: i64,
    packed: &[u8],
    size: u64,
    mut done: i64,
    on_demand: bool,
    stop: &watch::Receiver<bool>,
    write: impl Fn(Box<dyn FnOnce(&mut Batch) -> Result<Vec<Older>, StoreError> + Send>) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    // Names, and which IDs belong together, come first although they are at the end: then no chat
    // has to be joined with another one later.
    let mut stream = HistorySyncStream::new(packed, size);
    while done == 0 && matches!(stream.next_conversation_bytes(), Ok(Some(_))) {}
    if done == 0
        && let Ok(rest) = stream.remainder()
    {
        write(Box::new(move |b| people(b, &rest).map(|()| Vec::new())))?;
    }
    let mut stream = HistorySyncStream::new(packed, size);
    for _ in 0..done {
        let _ = stream.next_conversation_bytes();
    }
    loop {
        let mut conversations = Vec::new();
        let (mut messages, mut damaged) = (0, 0);
        while messages < PER_COMMIT {
            // After an error the rest can't be read, now or later. It ends like a whole chunk.
            let Ok(Some(bytes)) = stream.next_conversation_bytes() else { break };
            let mut conversation = wa::Conversation::default();
            let decoded = conversation_merge_from_slice(&mut conversation, bytes);
            done += 1;
            messages += conversation.messages.len().max(1);
            match decoded {
                Ok(()) => conversations.push(conversation),
                Err(_) => damaged += 1,
            }
        }
        let last = messages < PER_COMMIT;
        write(Box::new(move |b| {
            let mut older = Vec::new();
            for conversation in &conversations {
                older.extend(self::conversation(b, conversation, on_demand)?);
            }
            (0..damaged).for_each(|_| b.count("history_damaged"));
            // A message whose time ended before it came is never shown (`ending.rs`).
            super::ending::remove_ended(b)?;
            if last {
                sql!(b.c, "DELETE FROM history_chunk WHERE chunk_id = ?", id)?;
            } else {
                sql!(b.c, "UPDATE history_chunk SET done = ?, tries = 0, starts = 0 WHERE chunk_id = ?", done, id)?;
            }
            Ok(older)
        }))?;
        if last || *stop.borrow() {
            return Ok(());
        }
    }
}

fn people(b: &mut Batch, rest: &wa::HistorySync) -> Result<(), StoreError> {
    // A number can be there more than once, first with LIDs nobody uses any more. The last one counts.
    let pairs = rest.phone_number_to_lid_mappings.iter();
    let current: BTreeMap<_, _> = pairs.map(|pair| (pair.pn_jid.as_deref(), pair.lid_jid.as_deref())).collect();
    for (pn, lid) in current {
        identity::person(b, &Ids::parse([pn, lid]))?;
    }
    for name in &rest.pushnames {
        // "-" stands for no name.
        let Some(push) = name.pushname.as_deref().filter(|&name| name != "-") else { continue };
        if let Some(person) = identity::person(b, &Ids::parse([name.id.as_deref()]))? {
            identity::set_name(b, person, Name::Push, Some(push))?;
            b.count("history_push_names");
        }
    }
    Ok(())
}

fn conversation(b: &mut Batch, conversation: &wa::Conversation, on_demand: bool) -> Result<Option<Older>, StoreError> {
    let Ok(jid) = conversation.id.parse::<Jid>() else { return Ok(None) };
    let ids = [Some(conversation.id.as_str()), conversation.pn_jid.as_deref(), conversation.lid_jid.as_deref()];
    let person = identity::person(b, &Ids::parse(ids))?;
    let Some(chat) = identity::chat(b, &jid, None)? else { return Ok(None) };
    b.touch(chat);
    if on_demand {
        return older(b, chat, person, conversation).map(Some);
    }

    let name = conversation.name.as_deref().or(conversation.display_name.as_deref());
    if let Some(person) = person {
        // What the phone calls the chat. A name that came from the person is newer.
        let named: Option<i64> =
            row!(b.c, BigInt, "SELECT 1 FROM person WHERE person_id = ? AND push_name IS NOT NULL", person)?;
        if named.is_none() {
            identity::set_name(b, person, Name::Push, name)?;
        }
    } else {
        super::groups::set_title(b, chat, name, true)?;
    }
    settings(b, chat, conversation)?;
    super::groups::members_from_history(b, chat, conversation)?;

    // The phone sends the newest first. Stored oldest first, messages of the same second keep
    // their order.
    let messages = oldest_first(conversation);
    for message in &messages {
        self::message(b, chat, person, message)?;
    }
    let newest = messages.iter().filter_map(|message| message.message_timestamp).max();
    // The chat's place: the phone's time for it, or its newest message that isn't a notice. A notice
    // doesn't move a chat (C5 retest: chats with only a newer encryption notice stood by its date here,
    // while the phone and WhatsApp Web keep them where their last message was). Only a chat with
    // nothing else takes its notice's time.
    let said = messages.iter().filter(|message| message.message_stub_type.is_none()).filter_map(|message| message.message_timestamp).max();
    let phone = millis(conversation.conversation_timestamp.or(conversation.last_msg_timestamp).max(said).or(newest));
    unread(b, chat, conversation.unread_count.unwrap_or_default(), millis(newest), phone)?;

    sql!(
        b.c,
        "UPDATE chat SET last_phone_ts_ms = max(last_phone_ts_ms, ?), history_complete = max(history_complete, ?)
         WHERE chat_id = ? AND deleted_ms < ?",
        phone,
        conversation.end_of_history_transfer_type == Some(End::COMPLETE_AND_NO_MORE_MESSAGE_REMAIN_ON_PRIMARY),
        chat,
        phone.max(1),
    )?;
    Ok(None)
}

/// A conversation's messages, which the phone sends newest first, oldest first; messages of the same second keep their order.
fn oldest_first(conversation: &wa::Conversation) -> Vec<&wa::WebMessageInfo> {
    let mut messages: Vec<_> = conversation.messages.iter().filter_map(|m| m.message.as_option()).collect();
    if let [first, .., last] = &messages[..]
        && first.message_timestamp >= last.message_timestamp
    {
        messages.reverse();
    }
    messages
}

/// An answer to a request for older messages (E3): only its messages, and they come in as read, as
/// on the phone. Names, settings, the phone's unread count and the chat's time stay as they are: the
/// answer is older than all of them. Through the one path every message takes (`REL-INGEST-02`), so a
/// message that is here already is skipped, and one before a clear stays away.
fn older(b: &mut Batch, chat: i64, person: Option<i64>, conversation: &wa::Conversation) -> Result<Older, StoreError> {
    let stored = |b: &mut Batch| -> Result<i64, StoreError> {
        let count: Option<i64> = row!(b.c, BigInt, "SELECT count(*) FROM message WHERE chat_id = ?", chat)?;
        Ok(count.unwrap_or(0))
    };
    let before = stored(b)?;
    let messages = oldest_first(conversation);
    for message in &messages {
        self::message(b, chat, person, message)?;
    }
    let added = stored(b)? - before;
    b.count("older_answers");
    // The read place moves past them, never back: they never raise the unread count.
    if let Some(newest) = messages.iter().filter_map(|message| message.message_timestamp).max() {
        let place: Option<(i64, i64)> = row!(
            b.c,
            (BigInt, BigInt),
            "SELECT ts_ms, msg_id FROM message WHERE chat_id = ? AND ts_ms <= ? ORDER BY ts_ms DESC, msg_id DESC LIMIT 1",
            chat,
            millis(Some(newest)),
        )?;
        if let Some((ts_ms, message)) = place {
            sql!(
                b.c,
                "UPDATE chat SET read_ts_ms = ?, read_msg_id = ? WHERE chat_id = ? AND (read_ts_ms, read_msg_id) < (?, ?)",
                ts_ms,
                message,
                chat,
                ts_ms,
                message,
            )?;
        }
    }
    let nothing_older = messages.is_empty()
        || conversation.end_of_history_transfer_type == Some(End::COMPLETE_AND_NO_MORE_MESSAGE_REMAIN_ON_PRIMARY);
    if nothing_older {
        sql!(b.c, "UPDATE chat SET history_complete = 1 WHERE chat_id = ?", chat)?;
    }
    Ok(Older { chat, added, nothing_older })
}

/// The chat's settings when the history was made.
fn settings(b: &mut Batch, chat: i64, conversation: &wa::Conversation) -> Result<(), StoreError> {
    let muted = conversation.mute_end_time.unwrap_or_default();
    for (action, value) in [
        (Action::Pin, conversation.pinned.map(|at| i64::from(at) * 1000)),
        // "For good" is a number that is no time.
        (Action::Mute, Some(if i64::try_from(muted).is_ok() { millis(Some(muted)) } else { -1 })),
        (Action::Archive, conversation.archived.map(i64::from)),
        (Action::Lock, conversation.locked.map(i64::from)),
        (Action::Read, conversation.marked_as_unread.map(i64::from)),
    ] {
        if let Some(value) = value {
            set_from_history(b, chat, action, value)?;
        }
    }
    if let Some(seconds) = conversation.ephemeral_expiration {
        sql!(b.c, "UPDATE chat SET ephemeral_expiry_s = ? WHERE chat_id = ?", i64::from(seconds), chat)?;
    }
    Ok(())
}

/// The phone counted the unread messages up to its newest one; here only messages after that one
/// are counted. A chunk that is no newer than what is known says nothing new.
fn unread(b: &mut Batch, chat: i64, count: u32, newest_ms: i64, phone_ms: i64) -> Result<(), StoreError> {
    let newest: Option<(i64, i64)> = row!(
        b.c,
        (BigInt, BigInt),
        "SELECT ts_ms, msg_id FROM message WHERE chat_id = ? AND ts_ms <= ? AND kind <> 0
         ORDER BY ts_ms DESC, msg_id DESC LIMIT 1",
        chat,
        newest_ms,
    )?;
    let Some((ts_ms, message)) = newest else {
        // Nothing here to put the count after (C5 test: a chat unread on the phone whose message never
        // came): the phone's unread ones are all messages People doesn't have. The read place goes to
        // the phone's time for the chat, so that the count stays until the chat is read here or on the
        // phone, an older chunk can't undo it, and a newer message still counts.
        if phone_ms > 0 {
            let kept = sql!(
                b.c,
                "UPDATE chat SET unread_older = ?, read_ts_ms = ?, read_msg_id = 0
                 WHERE chat_id = ? AND (read_ts_ms, read_msg_id) < (?, 0)",
                i64::from(count),
                phone_ms,
                chat,
                phone_ms,
            )?;
            if kept > 0 && count > 0 {
                b.count("history_unread_without_messages");
            }
        }
        return Ok(());
    };
    sql!(
        b.c,
        "UPDATE chat SET unread_older = ?, read_ts_ms = ?, read_msg_id = ?
         WHERE chat_id = ? AND (read_ts_ms, read_msg_id) < (?, ?)",
        i64::from(count),
        ts_ms,
        message,
        chat,
        ts_ms,
        message,
    )?;
    Ok(())
}

fn message(b: &mut Batch, chat: i64, peer: Option<i64>, message: &wa::WebMessageInfo) -> Result<(), StoreError> {
    let Some((key, wa_id)) = message.key.as_option().and_then(|key| Some((key, key.id.as_deref()?))) else {
        return Ok(());
    };
    let stub = message.message_stub_type.filter(|&stub| stub != StubType::UNKNOWN);
    // The history marks every group notice "from me", whoever did it (C4 retest: all 1281 joins by
    // link, all 25 groups made); who did it is the `participant`. Deleted and unreadable messages say
    // it right.
    let group_notice = peer.is_none() && stub.is_some_and(|stub| !matches!(stub, StubType::REVOKE | StubType::CIPHERTEXT));
    let from_me = key.from_me.unwrap_or_default() && !group_notice;
    let participant = message.participant.as_deref().or(key.participant.as_deref());
    let mut by_unknown = false;
    let sender = match person_of(b, peer, from_me, participant)? {
        Some(sender) => sender,
        // A notice in a group can be without one: it says so, rather than that the user did it.
        None if stub.is_some() => {
            by_unknown = group_notice;
            ME
        }
        None => {
            b.count("history_without_sender");
            return Ok(());
        }
    };
    if sender != ME {
        if let Some(name) = message.verified_biz_name.as_deref() {
            identity::set_name(b, sender, Name::Verified, Some(name))?;
        } else if let Some(name) = message.push_name.as_deref() {
            identity::set_name(b, sender, Name::Push, Some(name))?;
        }
    }
    let expires = message.ephemeral_start_timestamp.zip(message.ephemeral_duration);
    let mut arrival = Arrival {
        chat,
        sender,
        wa_id,
        ts_ms: millis(message.message_timestamp),
        ack: match message.status {
            Some(Status::SERVER_ACK) if from_me => SENT,
            Some(Status::DELIVERY_ACK) if from_me => DELIVERED,
            Some(Status::READ) if from_me => READ,
            Some(Status::PLAYED) if from_me => PLAYED,
            _ => 0,
        },
        starred: message.starred.unwrap_or_default(),
        expires_ms: expires.map_or(0, |(start, seconds)| millis(Some(start.saturating_add(u64::from(seconds))))),
        by_admin: false,
        live: false,
    };
    b.count("history_messages");
    let content = match message.message_stub_type {
        Some(StubType::REVOKE) => {
            messages::revoke(b, chat, sender, wa_id, arrival.ts_ms, None)?;
            // Brings the message's own time.
            Content::Message(Body::of(Kind::Text))
        }
        Some(StubType::CIPHERTEXT) => Content::Message(Body::of(Kind::Undecryptable)),
        Some(stub) if stub != StubType::UNKNOWN => {
            let details = notice_by(stub.proto_name(), &message.message_stub_parameters, by_unknown);
            if group_notice {
                stored_as_unknown(b, &arrival, details.as_deref())?;
            }
            Content::Message(Body { details, ..Body::of(Kind::System) })
        }
        _ => message.message.as_option().map_or(Content::Nothing("skipped_empty"), content::read),
    };
    // Without the timer's own start and length, the one inside the message, from its sent time.
    if arrival.expires_ms == 0
        && let Some(seconds) = content.expiration()
    {
        arrival.expires_ms = arrival.ts_ms + i64::from(seconds) * 1000;
    }
    let shown = matches!(content, Content::Message(_));
    messages::apply(b, &arrival, content)?;
    if !shown {
        return Ok(());
    }
    if let Some(keep) = message.keep_in_chat.as_option()
        && let Some(id) = messages::row_for(b, chat, sender, wa_id)?
    {
        let kept = keep.keep_type == Some(wa::KeepType::KEEP_FOR_ALL);
        let at = keep.server_timestamp_ms.or(keep.client_timestamp_ms).unwrap_or(arrival.ts_ms);
        super::ending::keep(b, chat, id, kept, at)?;
    }
    extras(b, &arrival, peer, message)
}

/// The reactions to a message, and who has received and read it.
fn extras(
    b: &mut Batch,
    arrival: &Arrival,
    peer: Option<i64>,
    message: &wa::WebMessageInfo,
) -> Result<(), StoreError> {
    for reaction in &message.reactions {
        // The key is that of the reaction's own message.
        let Some(key) = reaction.key.as_option() else { continue };
        let from_me = key.from_me.unwrap_or_default();
        if let Some(person) = person_of(b, peer, from_me, key.participant.as_deref())? {
            let emoji = reaction.text.as_deref().unwrap_or_default();
            let at = reaction.sender_timestamp_ms.unwrap_or(arrival.ts_ms);
            messages::react(b, arrival.chat, (arrival.sender, arrival.wa_id), person, emoji, at, false)?;
        }
    }
    if arrival.sender != ME {
        return Ok(());
    }
    for receipt in &message.user_receipt {
        let Some(reader) = identity::person(b, &Ids::parse([Some(receipt.user_jid.as_str())]))? else { continue };
        for (kind, at) in [
            (DELIVERED, receipt.receipt_timestamp),
            (READ, receipt.read_timestamp),
            (PLAYED, receipt.played_timestamp),
        ] {
            if let Some(at) = at.filter(|&at| at > 0 && reader != ME) {
                receipts::received(b, arrival.chat, arrival.wa_id, reader, kind, at.saturating_mul(1000))?;
            }
        }
    }
    Ok(())
}

/// A notice's details; `"by": "unknown"` when the history doesn't say who did it (UX-CHAT-68).
fn notice_by(name: &str, values: &[String], by_unknown: bool) -> Option<String> {
    if !by_unknown {
        return notice(name, values);
    }
    Some(serde_json::json!({ "type": name, "values": values, "by": "unknown" }).to_string())
}

/// A group notice stored before the C4 retest (schema 9 marked those "by unknown") gets its person when
/// the history brings it again, rather than being added a second time under them.
fn stored_as_unknown(b: &mut Batch, arrival: &Arrival, details: Option<&str>) -> Result<(), StoreError> {
    let fixed = sql!(
        b.c,
        "UPDATE message SET sender_key = ?, details = ?, rev = ?
         WHERE chat_id = ? AND wa_id = ? AND sender_key = 0 AND kind = ? AND json_extract(details, '$.by') = 'unknown'
           AND (? = 0 OR NOT EXISTS (SELECT 1 FROM message WHERE chat_id = ? AND sender_key = ? AND wa_id = ?))",
        arrival.sender,
        details,
        b.rev,
        arrival.chat,
        arrival.wa_id,
        Kind::System as i64,
        arrival.sender,
        arrival.chat,
        arrival.sender,
        arrival.wa_id,
    )?;
    if fixed > 0 {
        b.touch(arrival.chat);
        b.count("notices_given_their_person");
    }
    Ok(())
}

/// Who did something in a chat: the user, the other person, or in a group `participant`.
fn person_of(
    b: &mut Batch,
    peer: Option<i64>,
    from_me: bool,
    participant: Option<&str>,
) -> Result<Option<i64>, StoreError> {
    match peer {
        _ if from_me => Ok(Some(ME)),
        Some(peer) => Ok(Some(peer)),
        None => identity::person(b, &Ids::parse([participant])),
    }
}

/// The history gives times in seconds. 0 when missing.
fn millis(seconds: Option<u64>) -> i64 {
    seconds.and_then(|seconds| i64::try_from(seconds).ok()?.checked_mul(1000)).unwrap_or_default()
}
