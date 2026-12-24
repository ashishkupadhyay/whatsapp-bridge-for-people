//! Calls in the chat, as they ring here (plan-09 C4, item 1, `UX-CHAT-64`). The phone's history
//! carried no call notices in his store, so live calls are the only ones People sees.
//!
//! People can't answer a call yet (plan-07), so a call that rings is kept as a notice the moment its
//! offer arrives, as a missed call ("CALL_MISSED_VOICE" and the others, the names the history uses).
//! If another of the user's devices answers it, WhatsApp ends the call here with "accepted_elsewhere"
//! and the notice becomes "call_answered_…"; one it declined ends with "rejected_elsewhere" and becomes
//! "call_declined_…" (C4 retest: an icon for each case). What the phone itself shows for a declined
//! call isn't checked yet. A call's end may carry its length, kept as "seconds" (not seen yet).
//!
//! An offer replayed from the offline queue comes without its kind (voice or video) and is kept as
//! "call_missed". Records of the phone's call log (`CallLogSync`) are counted, not kept yet: only one
//! arrived in his store's life.

use super::content::{Body, Content, Kind};
use super::messages::{self, Arrival, notice};
use super::{Batch, identity};
use crate::engine::identity::{Ids, ME};
use crate::engine::store::StoreError;
use crate::engine::store::sql::row;
use diesel::sql_types::BigInt;
use whatsapp_rust::Jid;
use whatsapp_rust::types::call::{CallAction, IncomingCall, MissedCall};

/// The message ID of a call's notice: the call's own ID, apart from WhatsApp's message IDs.
fn wa_id(call_id: &str) -> String {
    format!("call-{call_id}")
}

/// What the library calls a call that another of the user's devices answered, or declined.
const ANSWERED_ELSEWHERE: &str = "accepted_elsewhere";
const DECLINED_ELSEWHERE: &str = "rejected_elsewhere";

pub(super) fn incoming(b: &mut Batch, call: &IncomingCall) -> Result<(), StoreError> {
    match &call.action {
        CallAction::Offer { call_id, call_creator, caller_pn, is_video, group_jid, .. } => {
            let kind = if *is_video { "VIDEO" } else { "VOICE" };
            let group = if group_jid.is_some() { "GROUP_" } else { "" };
            let caller = [call_creator].into_iter().chain(caller_pn);
            let at = call.timestamp.timestamp_millis();
            keep(b, call_id, caller, group_jid.as_ref(), &format!("CALL_MISSED_{group}{kind}"), at)
        }
        CallAction::Terminate { call_id, reason, duration, .. } => {
            match reason.as_deref() {
                Some(ANSWERED_ELSEWHERE) => ended_elsewhere(b, call_id, "CALL_ANSWERED_", "calls_answered_elsewhere")?,
                Some(DECLINED_ELSEWHERE) => ended_elsewhere(b, call_id, "CALL_DECLINED_", "calls_declined_elsewhere")?,
                _ => {}
            }
            // Its length, when WhatsApp tells a linked device (C4 retest: the phone shows "8 secs"). Not
            // seen yet: the count says whether it ever comes.
            match duration.filter(|&seconds| seconds > 0) {
                Some(seconds) => lasted(b, call_id, seconds),
                None => Ok(()),
            }
        }
        _ => Ok(()),
    }
}

pub(super) fn missed(b: &mut Batch, call: &MissedCall) -> Result<(), StoreError> {
    keep(b, &call.call_id, [&call.from].into_iter(), None, "call_missed", call.timestamp.timestamp_millis())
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
        // The user's own call from another device doesn't ring here.
        return Ok(());
    }
    let chat = match group {
        Some(group) => identity::chat(b, group, None)?,
        None => identity::chat(b, caller[0], caller.get(1).copied())?,
    };
    let Some(chat) = chat else { return Ok(()) };
    b.count("calls");
    let wa_id = wa_id(call_id);
    let arrival = Arrival {
        chat,
        sender,
        wa_id: &wa_id,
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
        &wa_id(call_id),
        Kind::System as i64,
    )?;
    if let Some(chat) = chat {
        b.count(counter);
        b.touch(chat);
    }
    Ok(())
}

/// The call's length in seconds, on its notice: `"seconds"` in the details.
fn lasted(b: &mut Batch, call_id: &str, seconds: u32) -> Result<(), StoreError> {
    let chat = row!(
        b.c,
        BigInt,
        "UPDATE message SET details = json_set(details, '$.seconds', ?), rev = ? WHERE wa_id = ? AND kind = ? RETURNING chat_id",
        i64::from(seconds),
        b.rev,
        &wa_id(call_id),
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
    use crate::engine::ingest::tests::{ANA, Step, event, jid, play, shown, start, time};
    use crate::engine::store::sql::rows;
    use diesel::sql_types::Text;
    use whatsapp_rust::types::call::{CallAction, IncomingCall};
    use whatsapp_rust::types::events::Event;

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
        assert_eq!(types, ["call-C1 CALL_MISSED_VOICE", "call-C2 call_answered_video 8", "call-C3 call_declined_voice"]);
        let chats: Vec<String> = shown(&ingest).await.into_iter().filter(|line| line.starts_with("chat ")).collect();
        assert_eq!(chats.len(), 1, "{chats:?}");
        // The newest call is the chat's line and time, as on the phone (C4 retest).
        assert!(chats[0].ends_with(" at=80000 last=call-C3"), "{chats:?}");
    }
}
