//! Sends that WhatsApp hasn't confirmed yet (plan-02 stage 2c).
//!
//! The app commits a message under its WhatsApp ID before sending it (REL-SEND-01), and the
//! bridge writes it under that ID. It stays "sending" until the server acks the ID: an ack
//! makes it Sent with the server's time, a nack makes it Failed (REL-SEND-02, REL-TIME-01).
//! A text that can't be written, or gets no ack, keeps showing as sending until it goes, as in
//! WhatsApp (Ashish's choice after the third 2c retest, 2026-12-11): the app's outbox writes it
//! again, and gives up only after two hours. This table is how the ack handler finds the
//! message without scanning every chat (performance review P16), and how a message the app asks
//! for twice (its outbox runs again on every reconnect) is not written twice while the first
//! write is still waiting for its ack.
//!
//! The app owns every write after the first: its outbox writes a message that is still
//! sending again after a reconnect or a restart, and the user's Retry writes a failed one,
//! always under the same ID, so the server and the recipients drop a duplicate. The bridge
//! never writes a message on its own, so a message the user deleted is never sent.
//!
//! Plain state only: no other lock and no I/O, so it can be unit tested. `PENDING_SENDS` is one
//! of the small maps in the lock order (see the note at the statics in lib.rs), so never take
//! CHATS or MESSAGES while holding it.

use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use whatsapp_rust::prelude::{Jid, wa};

/// How long a written message waits for its server ack, while connected, before the bridge logs
/// that it is still waiting. It keeps showing as sending: the library drops a dead connection
/// itself (20 s without data after a send), and the app's outbox writes the message again after
/// the reconnect.
pub(crate) const ACK_TIMEOUT: Duration = Duration::from_secs(30);

/// The app gives up on a message that hasn't gone for this long and shows it as not sent. A send
/// last written longer ago than this no longer keeps reconnect waits short.
pub(crate) const GIVE_UP_AFTER: Duration = Duration::from_secs(2 * 60 * 60);

/// Most sends the table holds. Past this the oldest is dropped, ones whose write failed first; a
/// dropped send that is still waiting simply never gets its ack applied, and the app's outbox
/// writes it again on the next reconnect.
pub(crate) const MAX_PENDING_SENDS: usize = 500;

pub(crate) static PENDING_SENDS: LazyLock<Mutex<PendingSends>> =
    LazyLock::new(|| Mutex::new(PendingSends::default()));

/// Bumped at the start of every connect, so a send knows which socket it was written on.
pub(crate) static SOCKET_GENERATION: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SendState {
    /// Claimed and being written. Its ack can arrive before the write returns.
    Writing,
    /// Written, waiting for the server's ack.
    AwaitingAck,
    /// Not in flight: the write failed. Only the app writes it again (its outbox, or the user's
    /// Retry); a late ack still confirms it, since the stanza may have gone out before the error.
    WriteFailed,
}

pub(crate) struct PendingSend {
    /// Key of the chat the message is stored under in MESSAGES.
    pub chat_key: String,
    pub to: Jid,
    /// What was written. A media message written again uses this instead of uploading the
    /// file again (the upload is still on the server).
    pub message: Arc<wa::Message>,
    /// A message to the user's own chat shows as read once acked, as before stage 2c.
    pub is_self: bool,
    pub state: SendState,
    /// `SOCKET_GENERATION` when it was last claimed.
    pub socket_gen: u64,
    /// Bumped on every claim, so a write result or a timer from an older attempt is ignored.
    pub attempt: u32,
    /// When it was last claimed for a write.
    last_claimed: Instant,
    /// Claim order, used to drop the oldest entry first.
    order: u64,
}

impl PendingSend {
    /// Being written, or written on the current socket and still waiting for its ack. A send
    /// written on a socket that has since dropped is not in flight: its ack went with the
    /// socket, so it is written again.
    fn in_flight(&self, socket_gen: u64) -> bool {
        match self.state {
            SendState::Writing => true,
            SendState::AwaitingAck => self.socket_gen == socket_gen,
            SendState::WriteFailed => false,
        }
    }
}

/// The result of claiming a send for writing.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Claim {
    /// Write it now. Pass `attempt` to `mark_written` or `write_failed`.
    Write { attempt: u32 },
    /// Already being written, or written on this socket and waiting for its ack. The caller
    /// reports success without writing it again.
    InFlight,
}

/// A send claimed again from what was stored for it, so it can be written without being
/// rebuilt (for media, without uploading the file again).
pub(crate) struct StoredWrite {
    pub chat_key: String,
    pub to: Jid,
    pub message: Arc<wa::Message>,
    pub attempt: u32,
}

pub(crate) enum StoredClaim {
    /// Nothing stored for this ID.
    None,
    /// Already in flight; report success without writing.
    InFlight,
    /// Claimed: write `StoredWrite::message` now.
    Write(StoredWrite),
}

/// What the ack timer of one attempt does when it fires. Neither changes the send: it keeps
/// showing as sending until an ack or a nack comes (Ashish, 2026-12-11).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TimeoutAction {
    /// Acked, superseded by a newer attempt, its write failed, offline, or written on a socket
    /// that has since dropped. In the last two cases the app's outbox writes it again after the
    /// reconnect.
    Nothing,
    /// Still no ack on the socket it was written on, which still looks connected. Only logged.
    StillWaiting,
}

#[derive(Default)]
pub(crate) struct PendingSends {
    map: HashMap<String, PendingSend>,
    next_order: u64,
}

impl PendingSends {
    /// Claims `id` for writing `message`. A send already in flight is not written twice: the
    /// app's outbox can ask again for a message whose first write is still waiting for its ack.
    pub fn claim(
        &mut self,
        id: &str,
        chat_key: &str,
        to: &Jid,
        message: Arc<wa::Message>,
        is_self: bool,
        socket_gen: u64,
    ) -> Claim {
        if let Some(entry) = self.map.get_mut(id) {
            if entry.in_flight(socket_gen) {
                return Claim::InFlight;
            }
            entry.chat_key = chat_key.to_owned();
            entry.to = to.clone();
            entry.message = message;
            entry.is_self = is_self;
            entry.state = SendState::Writing;
            entry.socket_gen = socket_gen;
            entry.attempt = entry.attempt.wrapping_add(1);
            entry.last_claimed = Instant::now();
            return Claim::Write { attempt: entry.attempt };
        }

        if self.map.len() >= MAX_PENDING_SENDS {
            self.drop_oldest();
        }
        let order = self.next_order;
        self.next_order += 1;
        self.map.insert(
            id.to_owned(),
            PendingSend {
                chat_key: chat_key.to_owned(),
                to: to.clone(),
                message,
                is_self,
                state: SendState::Writing,
                socket_gen,
                attempt: 1,
                last_claimed: Instant::now(),
                order,
            },
        );
        Claim::Write { attempt: 1 }
    }

    /// Claims `id` again from what was stored for it, if anything was.
    pub fn claim_stored(&mut self, id: &str, socket_gen: u64) -> StoredClaim {
        let Some(entry) = self.map.get_mut(id) else {
            return StoredClaim::None;
        };
        if entry.in_flight(socket_gen) {
            return StoredClaim::InFlight;
        }
        entry.state = SendState::Writing;
        entry.socket_gen = socket_gen;
        entry.attempt = entry.attempt.wrapping_add(1);
        entry.last_claimed = Instant::now();
        StoredClaim::Write(StoredWrite {
            chat_key: entry.chat_key.clone(),
            to: entry.to.clone(),
            message: Arc::clone(&entry.message),
            attempt: entry.attempt,
        })
    }

    /// The write of `attempt` returned without an error. True when the caller should start the
    /// ack timer; false when the ack already came (the entry is gone) or a newer attempt took over.
    pub fn mark_written(&mut self, id: &str, attempt: u32) -> bool {
        match self.map.get_mut(id) {
            Some(entry) if entry.attempt == attempt && entry.state == SendState::Writing => {
                entry.state = SendState::AwaitingAck;
                true
            }
            _ => false,
        }
    }

    /// The write of `attempt` failed. The entry stays, so a late ack (the stanza may have gone
    /// out before the error) still confirms it, and the app's next request writes it again.
    /// Returns the chat key when this attempt was still the current one, for a caller that
    /// shows the stored copy as not sent (a media message, until plan-02 stage 2b).
    pub fn write_failed(&mut self, id: &str, attempt: u32) -> Option<String> {
        let entry = self.map.get_mut(id)?;
        if entry.attempt != attempt || entry.state != SendState::Writing {
            return None;
        }
        entry.state = SendState::WriteFailed;
        Some(entry.chat_key.clone())
    }

    /// Removes the send an ack or nack is for.
    pub fn take(&mut self, id: &str) -> Option<PendingSend> {
        self.map.remove(id)
    }

    /// Decides what the ack timer of `attempt` does. `socket_gen` and `connected` describe the
    /// connection now. Changes nothing: a send that is still waiting stays in flight on its
    /// socket, so the outbox asking again on that socket doesn't write it twice, and is written
    /// again after a reconnect.
    pub fn on_ack_timeout(&self, id: &str, attempt: u32, socket_gen: u64, connected: bool) -> TimeoutAction {
        match self.map.get(id) {
            Some(entry)
                if entry.attempt == attempt
                    && entry.state == SendState::AwaitingAck
                    && connected
                    && entry.socket_gen == socket_gen =>
            {
                TimeoutAction::StillWaiting
            }
            _ => TimeoutAction::Nothing,
        }
    }

    /// Stops tracking a message the user deleted, so a late ack doesn't bring it back.
    pub fn forget(&mut self, id: &str) {
        self.map.remove(id);
    }

    pub fn clear(&mut self) {
        self.map.clear();
    }

    /// Whether a written message still has no ack (or a write is under way). While the
    /// connection is down this keeps the reconnect wait short (reconnect.rs). A send whose write
    /// failed doesn't count: the app has it queued and asks for the reconnect itself. Neither
    /// does one last written more than `GIVE_UP_AFTER` ago, which the app has given up on.
    pub fn has_unconfirmed(&self) -> bool {
        self.has_unconfirmed_at(Instant::now())
    }

    fn has_unconfirmed_at(&self, now: Instant) -> bool {
        self.map.values().any(|e| {
            e.state != SendState::WriteFailed && now.saturating_duration_since(e.last_claimed) <= GIVE_UP_AFTER
        })
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.map.len()
    }

    #[cfg(test)]
    pub fn state_of(&self, id: &str) -> Option<SendState> {
        self.map.get(id).map(|e| e.state)
    }

    /// Drops the oldest entry, one whose write failed if there is any.
    fn drop_oldest(&mut self) {
        let oldest = self
            .map
            .iter()
            .min_by_key(|(_, e)| (e.state != SendState::WriteFailed, e.order))
            .map(|(id, _)| id.clone());
        if let Some(id) = oldest {
            self.map.remove(&id);
        }
    }
}

/// True for an ID the app may ask the bridge to send under: the IDs `wa_new_message_id` makes
/// are 22 letters and digits, and other WhatsApp clients' IDs are 16 to 32 (SEC-FFI-06).
pub(crate) fn is_valid_outgoing_message_id(id: &str) -> bool {
    (8..=64).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_alphanumeric())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn jid() -> Jid {
        "15550001111@s.whatsapp.net".parse().expect("test jid")
    }

    fn msg() -> Arc<wa::Message> {
        Arc::new(wa::Message::default())
    }

    fn claim(sends: &mut PendingSends, id: &str, socket_gen: u64) -> Claim {
        sends.claim(id, "15550001111@s.whatsapp.net", &jid(), msg(), false, socket_gen)
    }

    #[test]
    fn a_new_send_is_claimed_then_waits_for_its_ack() {
        let mut sends = PendingSends::default();
        assert_eq!(claim(&mut sends, "3EB0AAAA", 1), Claim::Write { attempt: 1 });
        assert_eq!(sends.state_of("3EB0AAAA"), Some(SendState::Writing));
        assert!(sends.mark_written("3EB0AAAA", 1));
        assert_eq!(sends.state_of("3EB0AAAA"), Some(SendState::AwaitingAck));
    }

    #[test]
    fn the_outbox_asking_again_on_the_same_socket_does_not_write_twice() {
        let mut sends = PendingSends::default();
        claim(&mut sends, "3EB0AAAA", 1);
        // While it is being written.
        assert_eq!(claim(&mut sends, "3EB0AAAA", 1), Claim::InFlight);
        assert!(sends.mark_written("3EB0AAAA", 1));
        // While it waits for its ack.
        assert_eq!(claim(&mut sends, "3EB0AAAA", 1), Claim::InFlight);
    }

    #[test]
    fn a_send_whose_socket_dropped_is_written_again_after_the_reconnect() {
        let mut sends = PendingSends::default();
        claim(&mut sends, "3EB0AAAA", 1);
        sends.mark_written("3EB0AAAA", 1);
        // Generation 2 is the next connect: the ack for generation 1 went with its socket.
        assert_eq!(claim(&mut sends, "3EB0AAAA", 2), Claim::Write { attempt: 2 });
        // The first attempt's timer and write result no longer count.
        assert!(!sends.mark_written("3EB0AAAA", 1));
        assert_eq!(sends.on_ack_timeout("3EB0AAAA", 1, 2, true), TimeoutAction::Nothing);
    }

    #[test]
    fn an_ack_before_the_write_returns_wins() {
        let mut sends = PendingSends::default();
        claim(&mut sends, "3EB0AAAA", 1);
        // The ack handler runs on another task and can see the ID first.
        let taken = sends.take("3EB0AAAA").expect("tracked");
        assert_eq!(taken.state, SendState::Writing);
        // So the write's result starts no timer.
        assert!(!sends.mark_written("3EB0AAAA", 1));
        assert_eq!(sends.len(), 0);
    }

    #[test]
    fn no_ack_while_connected_keeps_it_sending() {
        let mut sends = PendingSends::default();
        claim(&mut sends, "3EB0AAAA", 1);
        sends.mark_written("3EB0AAAA", 1);
        // Ashish, 2026-12-11: no "Not sent" for want of an ack; the timer only logs.
        assert_eq!(sends.on_ack_timeout("3EB0AAAA", 1, 1, true), TimeoutAction::StillWaiting);
        assert_eq!(sends.state_of("3EB0AAAA"), Some(SendState::AwaitingAck));
        // Still in flight on its socket, so the outbox asking again doesn't write it twice...
        assert_eq!(claim(&mut sends, "3EB0AAAA", 1), Claim::InFlight);
        // ...it is written again after a reconnect, and a late ack still finds it.
        assert_eq!(claim(&mut sends, "3EB0AAAA", 2), Claim::Write { attempt: 2 });
        assert!(sends.take("3EB0AAAA").is_some());
    }

    #[test]
    fn no_ack_while_offline_keeps_it_sending() {
        let mut sends = PendingSends::default();
        claim(&mut sends, "3EB0AAAA", 1);
        sends.mark_written("3EB0AAAA", 1);
        assert_eq!(sends.on_ack_timeout("3EB0AAAA", 1, 1, false), TimeoutAction::Nothing);
        assert_eq!(sends.state_of("3EB0AAAA"), Some(SendState::AwaitingAck));
        // After the reconnect the outbox's request writes it again.
        assert_eq!(claim(&mut sends, "3EB0AAAA", 2), Claim::Write { attempt: 2 });
    }

    #[test]
    fn a_timeout_after_a_reconnect_changes_nothing() {
        let mut sends = PendingSends::default();
        claim(&mut sends, "3EB0AAAA", 1);
        sends.mark_written("3EB0AAAA", 1);
        // Written on socket 1, which dropped: its ack went with it, nothing to log.
        assert_eq!(sends.on_ack_timeout("3EB0AAAA", 1, 2, true), TimeoutAction::Nothing);
        assert_eq!(sends.state_of("3EB0AAAA"), Some(SendState::AwaitingAck));
        assert_eq!(claim(&mut sends, "3EB0AAAA", 2), Claim::Write { attempt: 2 });
    }

    #[test]
    fn only_sends_still_in_play_count_as_unconfirmed() {
        let mut sends = PendingSends::default();
        assert!(!sends.has_unconfirmed());
        claim(&mut sends, "3EB0AAAA", 1);
        assert!(sends.has_unconfirmed(), "being written");
        sends.mark_written("3EB0AAAA", 1);
        sends.on_ack_timeout("3EB0AAAA", 1, 1, true);
        assert!(sends.has_unconfirmed(), "still waiting for its ack after the timer");
        claim(&mut sends, "3EB0BBBB", 1);
        sends.write_failed("3EB0BBBB", 1);
        sends.take("3EB0AAAA");
        assert!(!sends.has_unconfirmed(), "a failed write: the app has it queued and asks itself");
    }

    #[test]
    fn a_send_the_app_has_given_up_on_no_longer_keeps_reconnects_short() {
        let mut sends = PendingSends::default();
        claim(&mut sends, "3EB0AAAA", 1);
        sends.mark_written("3EB0AAAA", 1);
        let now = Instant::now();
        assert!(sends.has_unconfirmed_at(now + GIVE_UP_AFTER - Duration::from_secs(60)));
        assert!(!sends.has_unconfirmed_at(now + GIVE_UP_AFTER + Duration::from_secs(60)));
    }

    #[test]
    fn a_failed_write_can_be_retried_and_still_takes_a_late_ack() {
        let mut sends = PendingSends::default();
        claim(&mut sends, "3EB0AAAA", 1);
        assert_eq!(sends.write_failed("3EB0AAAA", 1).as_deref(), Some("15550001111@s.whatsapp.net"));
        assert_eq!(sends.state_of("3EB0AAAA"), Some(SendState::WriteFailed));
        // The outbox, or Retry, on the same socket.
        assert_eq!(claim(&mut sends, "3EB0AAAA", 1), Claim::Write { attempt: 2 });
        // A stale failure report from attempt 1 changes nothing.
        assert_eq!(sends.write_failed("3EB0AAAA", 1), None);
        assert_eq!(sends.state_of("3EB0AAAA"), Some(SendState::Writing));
    }

    #[test]
    fn a_stored_send_is_written_again_without_rebuilding_it() {
        let mut sends = PendingSends::default();
        assert!(matches!(sends.claim_stored("3EB0AAAA", 1), StoredClaim::None));
        claim(&mut sends, "3EB0AAAA", 1);
        assert!(matches!(sends.claim_stored("3EB0AAAA", 1), StoredClaim::InFlight));
        sends.mark_written("3EB0AAAA", 1);
        match sends.claim_stored("3EB0AAAA", 2) {
            StoredClaim::Write(w) => {
                assert_eq!(w.attempt, 2);
                assert_eq!(w.chat_key, "15550001111@s.whatsapp.net");
            }
            _ => panic!("expected a stored write"),
        }
    }

    #[test]
    fn a_deleted_message_is_forgotten() {
        let mut sends = PendingSends::default();
        claim(&mut sends, "3EB0AAAA", 1);
        sends.forget("3EB0AAAA");
        assert!(sends.take("3EB0AAAA").is_none());
    }

    #[test]
    fn the_table_is_bounded_and_drops_failed_writes_first() {
        let mut sends = PendingSends::default();
        for i in 0..MAX_PENDING_SENDS {
            claim(&mut sends, &format!("3EB0{i:08}"), 1);
        }
        // One failed write in the middle.
        let failed = format!("3EB0{:08}", 100);
        sends.write_failed(&failed, 1);
        claim(&mut sends, "3EB0NEWONE", 1);
        assert_eq!(sends.len(), MAX_PENDING_SENDS);
        assert_eq!(sends.state_of(&failed), None, "the failed write goes first");
        assert!(sends.state_of("3EB000000000").is_some(), "then the oldest");
        claim(&mut sends, "3EB0NEWTWO", 1);
        assert_eq!(sends.state_of("3EB000000000"), None);
    }

    #[test]
    fn outgoing_message_ids_are_validated() {
        assert!(is_valid_outgoing_message_id("3EB0A1B2C3D4E5F6A7B8C9"));
        assert!(is_valid_outgoing_message_id("3A5F00112233445566778899AABBCCDD"));
        assert!(!is_valid_outgoing_message_id(""));
        assert!(!is_valid_outgoing_message_id("short"));
        assert!(!is_valid_outgoing_message_id("pending_0123456789abcdef"));
        assert!(!is_valid_outgoing_message_id("3EB0 A1B2C3D4E5F6"));
        assert!(!is_valid_outgoing_message_id(&"A".repeat(65)));
    }
}
