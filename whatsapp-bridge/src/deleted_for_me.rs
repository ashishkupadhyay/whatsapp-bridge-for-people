//! "Delete for me", from this PC and from the user's other devices (F-SYNC-07, REL-STATE-02).
//!
//! The phone announces it as the app-state event `DeleteMessageForMeUpdate`. Until 2026-12-19 the
//! event handler's catch-all arm dropped it, so a message deleted on the phone stayed here.
//!
//! `apply` is the local half for both directions: it removes the message and moves the chat's
//! preview. It is idempotent, since a delete made here comes back as the phone's event too.
//!
//! The IDs are remembered for this run, because the delete can arrive before its message (both
//! waiting while the PC was off), and an edit or a "delete for everyone" that arrives later would
//! otherwise put the message back as a new one.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Mutex;

use crate::LockOrRecover;

/// The longest message ID remembered (SEC-FFI-02: bounded input).
const MAX_ID_LEN: usize = 128;
/// How many IDs are kept in memory; the oldest goes first.
const MAX_REMEMBERED: usize = 4096;

struct Remembered {
    ids: HashSet<String>,
    order: VecDeque<String>,
}

static REMEMBERED: Mutex<Option<Remembered>> = Mutex::new(None);

impl Remembered {
    fn new() -> Self {
        Self { ids: HashSet::new(), order: VecDeque::new() }
    }

    fn insert(&mut self, id: &str, cap: usize) {
        if id.is_empty() || id.len() > MAX_ID_LEN || !self.ids.insert(id.to_string()) {
            return;
        }
        self.order.push_back(id.to_string());
        while self.order.len() > cap {
            if let Some(old) = self.order.pop_front() {
                self.ids.remove(&old);
            }
        }
    }
}

/// True when the user deleted message `id` for themselves during this run. By ID alone, as the
/// app's database keys its messages: an edit or revoke names only its target's ID.
pub fn contains(id: &str) -> bool {
    REMEMBERED.lock_or_recover().as_ref().is_some_and(|r| r.ids.contains(id))
}

/// Forgets every ID (sign-out).
pub fn clear() {
    *REMEMBERED.lock_or_recover() = None;
}

/// What `apply` did.
pub struct Applied {
    /// The chat the message belonged to, as the app knows it.
    pub chat_id: String,
    /// The stored message was removed or a chat's preview changed, so the cache needs saving.
    pub changed: bool,
}

/// Removes message `id` of chat `raw_chat` from the bridge's copies, the chat preview included,
/// and remembers it as deleted. Takes the global locks one at a time (ARCH-FFI-15).
pub fn apply(raw_chat: &str, id: &str, from_me: bool) -> Applied {
    REMEMBERED.lock_or_recover().get_or_insert_with(Remembered::new).insert(id, MAX_REMEMBERED);

    // Exact IDs only: the chat's own and its LID or phone number form (REL-INGEST-09).
    let (canonical, candidates) = {
        let guard = crate::LID_MAPPINGS.lock_or_recover();
        let none = HashMap::new();
        let lids = guard.as_ref().unwrap_or(&none);
        (crate::canonicalize_chat_id(raw_chat, lids), crate::get_chat_candidate_keys(raw_chat, lids))
    };

    let (stored_key, preview) = {
        let mut guard = crate::MESSAGES.lock_or_recover();
        match guard.as_mut() {
            Some(map) => {
                let holds = |key: &&String| {
                    map.get(*key).is_some_and(|list| list.iter().any(|m| m.id == id && m.isOutgoing == from_me))
                };
                let chat_key = candidates.iter().find(holds).unwrap_or(&canonical).clone();
                crate::remove_deleted_for_me(map, &chat_key, id, from_me)
            }
            None => (None, None),
        }
    };
    crate::PENDING_SENDS.lock_or_recover().forget(id);
    // A media message deleted while it uploads stops uploading (plan-02 stage 2b).
    if from_me {
        crate::uploads::cancel(id);
    }
    // CHATS only once MESSAGES is released (lock order above the statics in lib.rs).
    let preview_changed =
        crate::replace_deleted_preview(stored_key.as_deref().unwrap_or(&canonical), id, from_me, preview);
    if preview_changed {
        crate::schedule_chats_updated();
    }
    Applied { changed: stored_key.is_some() || preview_changed, chat_id: stored_key.unwrap_or(canonical) }
}

/// A delete the user made on another device.
pub fn on_remote(raw_chat: &str, id: &str, from_me: bool) {
    let applied = apply(raw_chat, id, from_me);
    if applied.changed {
        // Coalesced: a full app-state sync can bring thousands of these in a row.
        crate::request_send_state_save();
    }
    // Always, even when nothing changed here: the app's database can hold messages that the
    // bridge's cache no longer does.
    crate::events::push(crate::BridgeEvent::MessageDeleted { chat_id: &applied.chat_id, message_id: id });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_oldest_ids_go_first_and_odd_ones_are_refused() {
        let mut r = Remembered::new();
        for id in ["A", "B", "B", "C"] {
            r.insert(id, 2);
        }
        r.insert("", 2);
        r.insert(&"x".repeat(MAX_ID_LEN + 1), 2);
        assert!(!r.ids.contains("A"));
        assert!(r.ids.contains("B") && r.ids.contains("C"));
        assert_eq!((r.ids.len(), r.order.len()), (2, 2));
    }
}
