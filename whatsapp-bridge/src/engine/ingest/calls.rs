//! Calls in the chat (plan-09 C4, item 1, `UX-CHAT-64`). Two ways bring them:
//!
//! - A call that rings here: its offer is kept at once as a missed call ("CALL_MISSED_VOICE" and the
//!   others, the names the history uses), as People can't answer one yet (plan-07). If another of the
//!   user's devices answers it, WhatsApp ends it here with "accepted_elsewhere" and the notice becomes
//!   "call_answered_…"; one it declined ends with "rejected_elsewhere" and becomes "call_declined_…".
//!   An offer replayed from the offline queue comes without its kind and is kept as "call_missed".
//! - The phone's call log (`CallLogSync`, app state): the one way a linked device hears of a call the
//!   user placed on the phone, which puts nothing on this socket, and of a call's length. C4 retest 2:
//!   the phone showed "Voice call · 8 secs" where People had "Answered on another device", five call
//!   log records had arrived and were only counted, and no call's end had carried a length.
//!
//! A notice's message ID is the call's ID: a reaction or a reply to a call names the call by it (C4
//! retest 2: two reactions waited for a message with the ID of a call that was there as "call-…").

use super::content::{Body, Content, Kind};
use super::messages::{self, Arrival, notice};
use super::{Batch, identity};
use crate::engine::identity::{Ids, ME};
use crate::engine::store::StoreError;
use crate::engine::store::sql::row;
use diesel::sql_types::BigInt;
use whatsapp_rust::Jid;
use whatsapp_rust::types::call::{CallAction, IncomingCall, MissedCall};
use whatsapp_rust::types::events::CallLogSync;
use whatsapp_rust::waproto::whatsapp::call_log_record::CallResult;

/// What the library calls a call that another of the user's devices answered, or declined.
const ANSWERED_ELSEWHERE: &str = "accepted_elsewhere";
const DECLINED_ELSEWHERE: &str = "rejected_elsewhere";

/// A day: a longer length is no call's, whatever its unit.
const LONGEST_CALL_S: i64 = 86_400;

pub(super) fn incoming(b: &mut Batch, call: &IncomingCall) -> Result<(), StoreError> {
    match &call.action {
        CallAction::Offer { call_id, call_creator, caller_pn, is_video, group_jid, .. } => {
            let caller = [call_creator].into_iter().chain(caller_pn);
            let at = call.timestamp.timestamp_millis();
            keep(b, call_id, caller, group_jid.as_ref(), &missed_type(group_jid.is_some(), *is_video), at)
        }
        CallAction::Terminate { call_id, reason, duration, .. } => {
            match reason.as_deref() {
                Some(ANSWERED_ELSEWHERE) => ended_elsewhere(b, call_id, "CALL_ANSWERED_", "calls_answered_elsewhere")?,
                Some(DECLINED_ELSEWHERE) => ended_elsewhere(b, call_id, "CALL_DECLINED_", "calls_declined_elsewhere")?,
                _ => {}
            }
            // Its length, when WhatsApp tells a linked device. None had by C4 retest 2: the call log has it.
            match duration.filter(|&seconds| seconds > 0) {
                Some(seconds) => lasted(b, call_id, i64::from(seconds)),
                None => Ok(()),
            }
        }
        _ => Ok(()),
    }
}

pub(super) fn missed(b: &mut Batch, call: &MissedCall) -> Result<(), StoreError> {
    keep(b, &call.call_id, [&call.from].into_iter(), None, "call_missed", call.timestamp.timestamp_millis())
}

fn missed_type(group: bool, video: bool) -> String {
    format!("CALL_MISSED_{}{}", if group { "GROUP_" } else { "" }, if video { "VIDEO" } else { "VOICE" })
}

/// A record of the phone's call log. A call that rang here gets its length and how it ended; one that
/// didn't (the user's own from the phone, or one that came while People was closed) is kept as the
/// phone shows it. The user's own call keeps the "missed" type, which the app words for the caller's
/// side as "Voice call" with its length or "No answer" (`MessageText.CallCard`).
pub(super) fn logged(b: &mut Batch, sync: &CallLogSync) -> Result<(), StoreError> {
    b.count("later_calls");
    let record = &sync.record;
    // Seconds, as WA Web's call log keeps them; not yet checked against a call of a known length.
    let seconds = record.duration.filter(|&seconds| (1..LONGEST_CALL_S).contains(&seconds));
    let result = record.call_result;
    if stored(b, &sync.call_id)? {
        b.count("later_calls_known");
        if !sync.from_me {
            match result {
                Some(CallResult::CONNECTED | CallResult::ACCEPTEDELSEWHERE) => {
                    ended_elsewhere(b, &sync.call_id, "CALL_ANSWERED_", "calls_answered_elsewhere")?;
                }
                Some(CallResult::REJECTED) => ended_elsewhere(b, &sync.call_id, "CALL_DECLINED_", "calls_declined_elsewhere")?,
                _ => {}
            }
        }
        return seconds.map_or(Ok(()), |seconds| lasted(b, &sync.call_id, seconds));
    }
    let group = record.group_jid.as_deref().and_then(|group| group.parse::<Jid>().ok());
    let video = record.is_video.unwrap_or_default();
    let at = start_ms(record.start_time).unwrap_or_else(|| sync.timestamp.timestamp_millis());
    let kind = if sync.from_me {
        missed_type(group.is_some(), video)
    } else {
        match result {
            Some(CallResult::CONNECTED | CallResult::ACCEPTEDELSEWHERE) => answered_type(group.is_some(), video),
            Some(CallResult::REJECTED) => missed_type(group.is_some(), video).replace("CALL_MISSED_", "call_declined_").to_lowercase(),
            _ => missed_type(group.is_some(), video),
        }
    };
    let kept = if sync.from_me {
        keep_mine(b, &sync.call_id, record, group.as_ref(), &kind, at)?
    } else {
        keep(b, &sync.call_id, [&sync.call_creator_jid].into_iter(), group.as_ref(), &kind, at)?;
        stored(b, &sync.call_id)?
    };
    if kept {
        b.count(if sync.from_me { "later_calls_mine" } else { "later_calls_theirs" });
        if let Some(seconds) = seconds {
            lasted(b, &sync.call_id, seconds)?;
        }
    }
    Ok(())
}

fn answered_type(group: bool, video: bool) -> String {
    missed_type(group, video).replace("CALL_MISSED_", "call_answered_").to_lowercase()
}

/// The call's start, in milliseconds: the record's unit isn't documented, so a value too small for
/// milliseconds since 2001 is taken as seconds.
fn start_ms(start: Option<i64>) -> Option<i64> {
    let start = start.filter(|&start| start > 0)?;
    Some(if start < 1_000_000_000_000 { start.saturating_mul(1000) } else { start })
}

/// Whether the call has its notice already.
fn stored(b: &mut Batch, call_id: &str) -> Result<bool, StoreError> {
    let found: Option<i64> = row!(b.c, BigInt, "SELECT msg_id FROM message WHERE wa_id = ? AND kind = ? LIMIT 1", call_id, Kind::System as i64)?;
    Ok(found.is_some())
}

/// Keeps the call's notice in the caller's chat, or the group's; a repeat changes nothing.
fn keep<'a>(
    b: &mut Batch,
    call_id: &str,
    caller: impl Iterator<Item = &'a Jid>,
    group: Option<&Jid>,
    kind: &str,
    ts_ms: i64,
) -> Result<(), StoreError> {
    let caller: Vec<&Jid> = caller.collect();
    let Some(sender) = identity::person(b, &Ids::of(caller.iter().copied()))? else { return Ok(()) };
    if sender == ME {
        // The user's own call from another device: the phone's call log brings it (`logged`).
        b.count("own_calls_rang");
        return Ok(());
    }
    let chat = match group {
        Some(group) => identity::chat(b, group, None)?,
        None => identity::chat(b, caller[0], caller.get(1).copied())?,
    };
    let Some(chat) = chat else { return Ok(()) };
    b.count("calls");
    store(b, chat, sender, call_id, kind, ts_ms)
}

/// The user's own call from the phone, in the group's chat or the chat with the one called. `false`
/// when the record says neither.
fn keep_mine(
    b: &mut Batch,
    call_id: &str,
    record: &whatsapp_rust::waproto::whatsapp::CallLogRecord,
    group: Option<&Jid>,
    kind: &str,
    ts_ms: i64,
) -> Result<bool, StoreError> {
    let chat = match group {
        Some(group) => identity::chat(b, group, None)?,
        None => {
            let mut called = None;
            for jid in record.participants.iter().filter_map(|one| one.user_jid.as_deref()?.parse::<Jid>().ok()) {
                if identity::person(b, &Ids::of([&jid]))? != Some(ME) {
                    called = Some(jid);
                    break;
                }
            }
            match called {
                Some(jid) => identity::chat(b, &jid, None)?,
                None => None,
            }
        }
    };
    let Some(chat) = chat else {
        b.count("later_calls_without_chat");
        return Ok(false);
    };
    store(b, chat, ME, call_id, kind, ts_ms)?;
    Ok(true)
}

fn store(b: &mut Batch, chat: i64, sender: i64, call_id: &str, kind: &str, ts_ms: i64) -> Result<(), StoreError> {
    let arrival = Arrival {
        chat,
        sender,
        wa_id: call_id,
        ts_ms,
        ack: 0,
        starred: false,
        expires_ms: 0,
        by_admin: false,
    };
    messages::apply(b, &arrival, Content::Message(Body { details: notice(kind, &[]), ..Body::of(Kind::System) }))
}

/// Another of the user's devices answered or declined the call: its notice says so ("call_answered_voice").
fn ended_elsewhere(b: &mut Batch, call_id: &str, prefix: &str, counter: &'static str) -> Result<(), StoreError> {
    let chat = row!(
        b.c,
        BigInt,
        "UPDATE message SET details = json_set(details, '$.type', lower(replace(json_extract(details, '$.type'), 'CALL_MISSED_', ?))),
             rev = ?
         WHERE wa_id = ? AND kind = ? AND json_extract(details, '$.type') LIKE 'CALL\\_MISSED\\_%' ESCAPE '\\'
         RETURNING chat_id",
        prefix,
        b.rev,
        call_id,
        Kind::System as i64,
    )?;
    if let Some(chat) = chat {
        b.count(counter);
        b.touch(chat);
    }
    Ok(())
}

/// The call's length in seconds, on its notice: `"seconds"` in the details.
fn lasted(b: &mut Batch, call_id: &str, seconds: i64) -> Result<(), StoreError> {
    let chat = row!(
        b.c,
        BigInt,
        "UPDATE message SET details = json_set(details, '$.seconds', ?), rev = ? WHERE wa_id = ? AND kind = ? RETURNING chat_id",
        seconds,
        b.rev,
        call_id,
        Kind::System as i64,
    )?;
    if let Some(chat) = chat {
        b.count("call_lengths");
        b.touch(chat);
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use crate::engine::ingest::tests::{ANA, ME_PN, Step, event, jid, message, one, play, reaction, shown, start, time};
    use crate::engine::store::sql::rows;
    use diesel::sql_types::Text;
    use whatsapp_rust::types::call::{CallAction, IncomingCall};
    use whatsapp_rust::types::events::{CallLogSync, Event};
    use whatsapp_rust::waproto::whatsapp as wa;
    use whatsapp_rust::waproto::whatsapp::call_log_record::CallResult;

    fn call(id: &str, action: CallAction, at: i64) -> Step {
        let call = IncomingCall::builder().from(jid(ANA)).stanza_id(id.into()).timestamp(time(at)).offline(false).action(action);
        event(Event::IncomingCall(Box::new(call.build())))
    }

    fn offer(id: &str, video: bool) -> CallAction {
        CallAction::Offer {
            call_id: id.into(),
            call_creator: jid(ANA),
            caller_pn: None,
            caller_country_code: None,
            device_class: None,
            joinable: false,
            is_video: video,
            audio: Vec::new(),
            group_jid: None,
        }
    }

    fn end(id: &str, reason: &str) -> CallAction {
        lasting(id, reason, None)
    }

    fn lasting(id: &str, reason: &str, seconds: Option<u32>) -> CallAction {
        CallAction::Terminate {
            call_id: id.into(),
            call_creator: jid(ANA),
            reason: Some(reason.into()),
            duration: seconds,
            audio_duration: None,
        }
    }

    #[tokio::test]
    async fn a_call_is_missed_unless_another_device_answers_it() {
        let (_folder, ingest) = start("calls").await;
        let steps = [
            call("S1", offer("C1", false), 10),
            call("S2", end("C1", "timeout"), 40),
            call("S3", offer("C2", true), 50),
            call("S4", end("C2", "accepted_elsewhere"), 55),
            // The same offer again changes nothing.
            call("S5", offer("C1", false), 60),
            // The answered call's end, with its length, if WhatsApp sends it to this device.
            call("S6", lasting("C2", "hangup", Some(8)), 70),
            call("S7", offer("C3", false), 80),
            call("S8", end("C3", "rejected_elsewhere"), 85),
        ];
        play(&ingest, &steps).await;
        let types = ingest
            .store
            .read(|c| {
                rows::<Text, String>(
                    c,
                    "SELECT wa_id || ' ' || json_extract(details, '$.type') || coalesce(' ' || json_extract(details, '$.seconds'), '') FROM message ORDER BY wa_id",
                    &[],
                )
            })
            .await
            .expect("read");
        assert_eq!(types, ["C1 CALL_MISSED_VOICE", "C2 call_answered_video 8", "C3 call_declined_voice"]);
        let chats: Vec<String> = shown(&ingest).await.into_iter().filter(|line| line.starts_with("chat ")).collect();
        assert_eq!(chats.len(), 1, "{chats:?}");
        // The newest call is the chat's line and time, as on the phone (C4 retest).
        assert!(chats[0].ends_with(" at=80000 last=C3"), "{chats:?}");
    }

    fn logged(id: &str, creator: &str, from_me: bool, record: wa::CallLogRecord) -> Step {
        let sync = CallLogSync::builder()
            .call_creator_jid(jid(creator))
            .call_id(id.into())
            .from_me(from_me)
            .timestamp(time(999))
            .record(Box::new(record))
            .from_full_sync(false)
            .build();
        event(Event::CallLogSync(sync))
    }

    async fn types(ingest: &crate::engine::ingest::Ingest) -> Vec<String> {
        {
            ingest
                .store
                .read(|c| {
                    rows::<Text, String>(
                        c,
                        "SELECT wa_id || ' ' || sender_key || ' ' || json_extract(details, '$.type') || coalesce(' ' || json_extract(details, '$.seconds'), '') || ' ' || ts_ms
                         FROM message WHERE kind = 16 ORDER BY wa_id",
                        &[],
                    )
                })
                .await
                .expect("read")
        }
    }

    /// C4 retest 2: the phone's call log is how a linked device hears of the user's own calls from the
    /// phone and of a call's length ("Voice call · 8 secs" on the phone, "Answered on another device" here).
    #[tokio::test]
    async fn the_phones_call_log_brings_own_calls_and_lengths() {
        let (_folder, ingest) = start("call-log").await;
        let answered = wa::CallLogRecord { call_result: Some(CallResult::CONNECTED), duration: Some(8), ..Default::default() };
        let mine = wa::CallLogRecord {
            call_result: Some(CallResult::CONNECTED),
            duration: Some(10),
            start_time: Some(50),
            participants: vec![wa::call_log_record::ParticipantInfo { user_jid: Some(ANA.into()), ..Default::default() }],
            ..Default::default()
        };
        let unanswered = wa::CallLogRecord { call_result: Some(CallResult::MISSED), start_time: Some(1_700_000_000_000), ..Default::default() };
        let nobody = wa::CallLogRecord { start_time: Some(70), ..Default::default() };
        play(&ingest, &[
            call("S1", offer("C1", false), 10),
            call("S2", end("C1", "accepted_elsewhere"), 20),
            logged("C1", ANA, false, answered.clone()),
            logged("C2", ME_PN, true, mine),
            logged("C3", ME_PN, true, wa::CallLogRecord { participants: vec![wa::call_log_record::ParticipantInfo { user_jid: Some(ANA.into()), ..Default::default() }], ..unanswered }),
            logged("C4", ME_PN, true, nobody),
            // The same record again changes nothing.
            logged("C1", ANA, false, answered),
        ]).await;
        let shown = types(&ingest).await;
        assert_eq!(shown.len(), 3, "{shown:?}");
        assert!(shown[0].starts_with("C1 ") && shown[0].ends_with(" call_answered_voice 8 10000"), "the length of a call that rang here: {shown:?}");
        assert_eq!(shown[1], "C2 0 CALL_MISSED_VOICE 10 50000", "the user's own call, from the phone, in seconds");
        assert_eq!(shown[2], "C3 0 CALL_MISSED_VOICE 1700000000000", "milliseconds stay milliseconds; no length: \"No answer\"");
        assert_eq!(one(&ingest, "SELECT value FROM counter WHERE name = 'later_calls_without_chat'").await, 1, "a call with nobody named");
    }

    /// C4 retest 2: a reaction to a call names the call by its ID, before or after the call is here.
    #[tokio::test]
    async fn a_reaction_to_a_call_finds_it() {
        let (_folder, ingest) = start("call-reaction").await;
        play(&ingest, &[
            call("S1", offer("C1", false), 10),
            message(ANA, ME_PN, "R1", 30, reaction("C1", false, None, "👍", 30)),
            message(ANA, ME_PN, "R2", 40, reaction("C2", false, None, "❤", 40)),
            call("S2", offer("C2", false), 20),
        ]).await;
        assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE kind = 0").await, 0, "nothing waits for a message");
        let on_calls = "SELECT count(*) FROM reaction AS r JOIN message AS m ON m.msg_id = r.msg_id WHERE m.kind = 16";
        assert_eq!(one(&ingest, on_calls).await, 2);
    }
}
