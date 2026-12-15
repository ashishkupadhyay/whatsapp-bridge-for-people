//! HD photos and videos (plan-02 part 2e, UX-CHAT-35, F-MED-14).
//!
//! "HD" is the sender's choice, not a resolution. WhatsApp sends the photo or video twice: the
//! standard copy as an ordinary message, then the HD copy as a second message wrapped in
//! `associatedChildMessage`, whose `messageContextInfo.messageAssociation` has the type
//! `HD_IMAGE_DUAL_UPLOAD` or `HD_VIDEO_DUAL_UPLOAD` and points at the standard copy's key.
//! Before part 2e the bridge dropped the HD copy (it has no text of its own).
//!
//! Now the HD copy never shows as a message of its own. Its download parameters replace the
//! standard copy's under the standard copy's ID, so opening the photo or video fetches the HD file,
//! as on Android (Ashish, 2026-12-16), and the standard copy is marked `isHd`. The two can arrive
//! in either order: `register` remembers which IDs have an HD copy, so a standard copy that comes
//! later neither overwrites the HD parameters nor loses the mark.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use whatsapp_rust::waproto::whatsapp as wa;
use wa::message_association::AssociationType;

/// The longest message ID taken from a sender's association (SEC-FFI-02: bounded input).
const MAX_ID_LEN: usize = 128;
/// How many HD marks are kept in memory; the oldest goes first. The mark itself is stored on the
/// message (`NativeMessage::isHd`), so this only has to cover the two copies arriving apart.
const MAX_REMEMBERED: usize = 2048;

/// The HD copy of a photo or video, unwrapped.
pub struct HdCopy<'a> {
    /// The standard copy's message ID.
    pub parent_id: String,
    /// The HD copy's own message, to extract its download parameters from.
    pub media: &'a wa::Message,
    /// `"image"` or `"video"`, as `extract_full_media_info` names them.
    pub media_type: &'static str,
}

/// The HD copy inside `raw`, or `None` when `raw` isn't one. An album child
/// (`MEDIA_ALBUM`) or any other association is not an HD copy and is left alone.
pub fn hd_copy(raw: &wa::Message) -> Option<HdCopy<'_>> {
    let child = raw.associated_child_message.as_option()?.message.as_option()?;
    // WhatsApp Web puts the association on the outer message (the library's
    // `wrap_as_album_child`); accept it on the inner one too.
    let association = raw
        .message_context_info
        .as_option()
        .and_then(|c| c.message_association.as_option())
        .or_else(|| child.message_context_info.as_option().and_then(|c| c.message_association.as_option()))?;
    let media_type = match association.association_type? {
        AssociationType::HD_IMAGE_DUAL_UPLOAD => "image",
        AssociationType::HD_VIDEO_DUAL_UPLOAD => "video",
        _ => return None,
    };
    let parent_id = association.parent_message_key.as_option()?.id.as_deref()?.trim();
    if parent_id.is_empty() || parent_id.len() > MAX_ID_LEN || parent_id.chars().any(char::is_control) {
        return None;
    }
    Some(HdCopy { parent_id: parent_id.to_string(), media: child, media_type })
}

/// What the HD copy brings to the standard one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HdInfo {
    /// The HD file's size, shown instead of the standard file's.
    pub file_size: Option<u64>,
}

struct Remembered {
    by_id: HashMap<String, HdInfo>,
    order: VecDeque<String>,
}

static REMEMBERED: Mutex<Option<Remembered>> = Mutex::new(None);

fn with_remembered<T>(f: impl FnOnce(&mut Remembered) -> T) -> T {
    let mut guard = REMEMBERED.lock().unwrap_or_else(|e| e.into_inner());
    let r = guard.get_or_insert_with(|| Remembered { by_id: HashMap::new(), order: VecDeque::new() });
    f(r)
}

impl Remembered {
    fn insert(&mut self, parent_id: &str, info: HdInfo, cap: usize) {
        if self.by_id.insert(parent_id.to_string(), info).is_none() {
            self.order.push_back(parent_id.to_string());
            while self.order.len() > cap {
                if let Some(old) = self.order.pop_front() {
                    self.by_id.remove(&old);
                }
            }
        }
    }
}

/// Remembers that `parent_id` has an HD copy.
pub fn register(parent_id: &str, info: HdInfo) {
    with_remembered(|r| r.insert(parent_id, info, MAX_REMEMBERED))
}

/// The HD copy's details if `id` has one.
pub fn lookup(id: &str) -> Option<HdInfo> {
    with_remembered(|r| r.by_id.get(id).copied())
}

/// Marks `msg` HD when its HD copy is known. Returns whether anything changed.
pub fn apply(msg: &mut crate::NativeMessage) -> bool {
    if msg.isRevoked || !(msg.mediaType == "image" || msg.mediaType == "video") {
        return false;
    }
    let Some(info) = lookup(&msg.id) else { return false };
    let mut changed = !msg.isHd;
    msg.isHd = true;
    if let Some(size) = info.file_size {
        changed |= msg.fileSize != Some(size);
        msg.fileSize = Some(size);
    }
    changed
}

#[cfg(test)]
mod tests {
    use super::*;
    use whatsapp_rust::buffa::MessageField;

    fn wrapped(kind: AssociationType, parent: &str, outer: bool) -> wa::Message {
        let association = wa::MessageAssociation {
            association_type: Some(kind),
            parent_message_key: MessageField::some(wa::MessageKey { id: Some(parent.to_string()), ..Default::default() }),
            ..Default::default()
        };
        let context = wa::MessageContextInfo { message_association: MessageField::some(association), ..Default::default() };
        let mut inner = wa::Message {
            image_message: MessageField::some(wa::message::ImageMessage::default()),
            ..Default::default()
        };
        if !outer {
            inner.message_context_info = MessageField::some(context.clone());
        }
        wa::Message {
            associated_child_message: MessageField::some(wa::message::FutureProofMessage { message: MessageField::some(inner) }),
            message_context_info: if outer { MessageField::some(context) } else { MessageField::none() },
            ..Default::default()
        }
    }

    #[test]
    fn hd_copies_are_found_with_the_association_outside_or_inside() {
        let outer = wrapped(AssociationType::HD_IMAGE_DUAL_UPLOAD, "3EB0PARENT", true);
        let copy = hd_copy(&outer).expect("outer association");
        assert_eq!((copy.parent_id.as_str(), copy.media_type), ("3EB0PARENT", "image"));
        assert!(copy.media.image_message.is_set());

        let inner = wrapped(AssociationType::HD_VIDEO_DUAL_UPLOAD, "3EB0OTHER", false);
        assert_eq!(hd_copy(&inner).map(|c| c.media_type), Some("video"));
    }

    #[test]
    fn album_children_and_plain_messages_are_not_hd_copies() {
        assert!(hd_copy(&wrapped(AssociationType::MEDIA_ALBUM, "3EB0PARENT", true)).is_none());
        assert!(hd_copy(&wa::Message::default()).is_none());
    }

    #[test]
    fn a_bad_parent_id_is_refused() {
        assert!(hd_copy(&wrapped(AssociationType::HD_IMAGE_DUAL_UPLOAD, "  ", true)).is_none());
        assert!(hd_copy(&wrapped(AssociationType::HD_IMAGE_DUAL_UPLOAD, &"A".repeat(129), true)).is_none());
        assert!(hd_copy(&wrapped(AssociationType::HD_IMAGE_DUAL_UPLOAD, "A\u{0}B", true)).is_none());
    }

    #[test]
    fn remembered_marks_are_capped() {
        let mut r = Remembered { by_id: HashMap::new(), order: VecDeque::new() };
        for i in 0..5 {
            r.insert(&format!("hd-cap-{i}"), HdInfo::default(), 3);
        }
        r.insert("hd-cap-4", HdInfo::default(), 3); // again: no second entry
        assert_eq!(r.order.len(), 3);
        assert!(!r.by_id.contains_key("hd-cap-1"), "the oldest marks go first");
        assert!(r.by_id.contains_key("hd-cap-2") && r.by_id.contains_key("hd-cap-4"));
    }
}
