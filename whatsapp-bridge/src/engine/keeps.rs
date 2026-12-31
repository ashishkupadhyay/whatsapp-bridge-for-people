//! "Keep" and "Unkeep" on a disappearing message from this PC (plan-09 E2), as WhatsApp Web sends them
//! (`keepInChatMessage`). Each shows at once, waits in the outbox as a change to the message (`changes`,
//! kinds 16 and 17) and goes as a message whose ack ends it; a refusal puts back what was there.
//!
//! Who may do which, as the phone does (31 Dec, the tester's phone in a group and in a chat of two):
//! - anyone in the chat keeps a message that has a timer, until its time is up, the others' too;
//! - anyone in the chat undoes a keep (Unkeep), whoever kept it, for about 30 days after it, WhatsApp's
//!   own setting (`Limits`);
//! - once its sender undid a keep, nobody else keeps it again (WhatsApp's help).
//!
//! The keep goes with the time the user made it, as a mute does (E1): it is also the time stored, so
//! its echo changes nothing and an older keep from the phone that comes late loses (`ending::keep`).
//! An Unkeep whose message's time has passed removes it only once WhatsApp has it (`ending`).

use super::batch::Batch;
use super::changes::{self, Kind};
use super::identity::ME;
use super::store::StoreError;
use super::store::sql::{row, sql};
use diesel::sql_types::BigInt;
use serde_json::{Value, json};

/// `message.kept`: not kept, kept, and not known (from before schema 16).
const NOT_KEPT: i64 = 0;
const KEPT: i64 = 1;

/// A message's keep, as a keep from here needs it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct KeepState {
    pub(crate) sender: i64,
    pub(crate) expires_ms: i64,
    pub(crate) kept: i64,
    /// When it was last kept or unkept, anywhere; 0 never.
    pub(crate) kept_ts_ms: i64,
}

/// Whether the user may keep (`keep`) or unkeep a message in `state` at `now_ms`, with WhatsApp's time
/// for an Unkeep (`unkeep_window_ms`). The app offers the same (`EngineConversationViewModel`).
pub(crate) fn may(state: KeepState, keep: bool, now_ms: i64, unkeep_window_ms: i64) -> bool {
    if keep {
        let timed = state.expires_ms > now_ms;
        let unkept_by_sender = state.sender != ME && state.kept == NOT_KEPT && state.kept_ts_ms > 0;
        timed && state.kept != KEPT && !unkept_by_sender
    } else {
        state.kept == KEPT && (state.kept_ts_ms == 0 || now_ms - state.kept_ts_ms <= unkeep_window_ms)
    }
}

fn state(b: &mut Batch, msg: i64) -> Result<Option<KeepState>, StoreError> {
    let found: Option<(i64, i64, i64, i64)> =
        row!(b.c, (BigInt, BigInt, BigInt, BigInt), "SELECT sender_key, expires_ms, kept, kept_ts_ms FROM message WHERE msg_id = ?", msg)?;
    Ok(found.map(|(sender, expires_ms, kept, kept_ts_ms)| KeepState { sender, expires_ms, kept, kept_ts_ms }))
}

/// The user keeps (`keep`) or unkeeps message `msg`, shown at once. `false`: it can't be (`may`).
/// A keep and an Unkeep before either went send nothing.
pub(crate) fn keep(b: &mut Batch, msg: i64, keep: bool, unkeep_window_ms: i64) -> Result<bool, StoreError> {
    let Some(t) = changes::changeable(b.c, msg)? else { return Ok(false) };
    let Some(now) = state(b, msg)? else { return Ok(false) };
    if !may(now, keep, b.now_ms, unkeep_window_ms) {
        b.count("keeps_not_offered");
        return Ok(false);
    }
    // Later than any keep stored, so that it wins here as on the phone.
    let at = b.now_ms.max(now.kept_ts_ms + 1);
    let kind = if keep { Kind::Keep } else { Kind::Unkeep };
    let waiting = match changes::waiting(b, msg, Kind::Keep)? {
        Some(found) => Some(found),
        None => changes::waiting(b, msg, Kind::Unkeep)?,
    };
    match waiting {
        // Back to what went last: the waiting one goes, nothing is sent.
        Some((id, payload)) if payload["was"].as_i64() == Some(i64::from(keep)) => {
            sql!(b.c, "DELETE FROM outbox WHERE outbox_id = ?", id)?;
            sql!(
                b.c,
                "UPDATE message SET kept = ?, kept_ts_ms = ? WHERE msg_id = ?",
                payload["was"].as_i64().unwrap_or(NOT_KEPT),
                payload["wasTsMs"].as_i64().unwrap_or(0),
                msg,
            )?;
            changes::changed(b, t.chat, msg)?;
            b.count("changes_keeps_taken_back");
            return Ok(true);
        }
        Some((id, mut payload)) => {
            payload["atMs"] = json!(at);
            changes::set_payload(b, id, &payload)?;
            sql!(b.c, "UPDATE outbox SET kind = ? WHERE outbox_id = ?", kind as i64, id)?;
            changes::changed(b, t.chat, msg)?;
        }
        None => {
            changes::queue(b, &t, msg, kind, &json!({ "atMs": at, "was": now.kept, "wasTsMs": now.kept_ts_ms }), 0)?;
        }
    }
    sql!(b.c, "UPDATE message SET kept = ?, kept_ts_ms = ? WHERE msg_id = ?", i64::from(keep), at, msg)?;
    b.count(if keep { "changes_keeps" } else { "changes_unkeeps" });
    Ok(true)
}

/// WhatsApp refused the keep or Unkeep in `payload`: what was there comes back, unless a newer keep,
/// from here or the phone, changed it meanwhile.
pub(crate) fn put_back(b: &mut Batch, msg: i64, payload: &Value) -> Result<(), StoreError> {
    sql!(
        b.c,
        "UPDATE message SET kept = ?, kept_ts_ms = ? WHERE msg_id = ? AND kept_ts_ms = ?",
        payload["was"].as_i64().unwrap_or(NOT_KEPT),
        payload["wasTsMs"].as_i64().unwrap_or(0),
        msg,
        payload["atMs"].as_i64().unwrap_or(0),
    )?;
    Ok(())
}

/// `wa_id` is the ID one of the user's keeps in `chat` went as (`messages::KEEP_ID`).
pub(crate) fn is_a_keeps_id(b: &mut Batch, chat: i64, wa_id: &str) -> Result<bool, StoreError> {
    let found = row!(
        b.c,
        BigInt,
        "SELECT count(*) FROM message WHERE chat_id = ? AND json_valid(details) AND json_extract(details, '$.keep_id') = ?",
        chat,
        wa_id,
    )?;
    Ok(found.unwrap_or(0) > 0)
}
