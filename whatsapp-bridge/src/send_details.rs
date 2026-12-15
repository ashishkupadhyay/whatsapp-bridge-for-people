//! What a photo or video the app sends carries besides the file (plan-02 part 2e, UX-CHAT-35,
//! F-MED-13, F-MED-14): a small JPEG preview, the width and height, and a video's length. The
//! phone shows the preview and the length before it downloads the file, as it does for media
//! from the official clients. Before part 2e, media sent from the PC had none of them.
//!
//! Rules:
//! * The app reads these from the user's own file with Windows APIs; the bridge has no image or
//!   video decoder. It is trusted, but a bad value must never reach the other person's phone, so
//!   each one is checked here and dropped on its own if it fails (SEC-FFI-06). A dropped value
//!   is never a reason not to send: the message goes without it, as before part 2e.
//! * The preview is a JPEG of at most `MAX_THUMBNAIL_BYTES`. The ones phones send are about
//!   72 px on the longest side and 0.4 to 4 KB (measured on received messages, 2026-12-15).

/// Largest preview accepted. Received previews are under 4 KB; the cap leaves room for a busy
/// picture without letting a full-size image into the message.
pub const MAX_THUMBNAIL_BYTES: usize = 16 * 1024;
/// Largest width or height accepted, in pixels (beyond any camera or screen recording).
pub const MAX_DIMENSION: u32 = 16_384;
/// Longest video length accepted, in seconds.
pub const MAX_SECONDS: u32 = 24 * 60 * 60;

/// Checked details of one send. Every field is optional on its own.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SendDetails {
    pub thumbnail: Option<Vec<u8>>,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub seconds: Option<u32>,
}

/// Which values were dropped, for one warning line (no content, SEC-LOG-01).
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Dropped {
    pub thumbnail: bool,
    pub size: bool,
    pub seconds: bool,
}

impl Dropped {
    pub fn any(&self) -> bool {
        self.thumbnail || self.size || self.seconds
    }

    pub fn describe(&self) -> String {
        let mut parts = Vec::new();
        if self.thumbnail {
            parts.push("preview");
        }
        if self.size {
            parts.push("width and height");
        }
        if self.seconds {
            parts.push("length");
        }
        parts.join(", ")
    }
}

impl SendDetails {
    /// Checks the values the app passed. 0 and an empty preview mean "not known" and are not
    /// counted as dropped. Width and height go together: one without the other is dropped.
    pub fn checked(thumbnail: Option<&[u8]>, width: u32, height: u32, seconds: u32) -> (Self, Dropped) {
        let mut dropped = Dropped::default();

        let thumbnail = match thumbnail {
            None | Some([]) => None,
            Some(bytes) if is_acceptable_jpeg(bytes) => Some(bytes.to_vec()),
            Some(_) => {
                dropped.thumbnail = true;
                None
            }
        };

        let (width, height) = match (width, height) {
            (0, 0) => (None, None),
            (w, h) if (1..=MAX_DIMENSION).contains(&w) && (1..=MAX_DIMENSION).contains(&h) => (Some(w), Some(h)),
            _ => {
                dropped.size = true;
                (None, None)
            }
        };

        let seconds = match seconds {
            0 => None,
            s if s <= MAX_SECONDS => Some(s),
            _ => {
                dropped.seconds = true;
                None
            }
        };

        (Self { thumbnail, width, height, seconds }, dropped)
    }

    /// The preview as the data URI the app's bubbles already read for received media.
    pub fn thumbnail_data_uri(&self) -> Option<String> {
        use base64::Engine;
        self.thumbnail
            .as_ref()
            .map(|bytes| format!("data:image/jpeg;base64,{}", base64::engine::general_purpose::STANDARD.encode(bytes)))
    }
}

/// A JPEG of an accepted size: it starts with the SOI marker and a marker byte, and ends with EOI.
fn is_acceptable_jpeg(bytes: &[u8]) -> bool {
    bytes.len() <= MAX_THUMBNAIL_BYTES
        && bytes.len() >= 4
        && bytes[0] == 0xFF
        && bytes[1] == 0xD8
        && bytes[2] == 0xFF
        && bytes[bytes.len() - 2..] == [0xFF, 0xD9]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn jpeg(len: usize) -> Vec<u8> {
        let mut v = vec![0u8; len.max(4)];
        v[0] = 0xFF;
        v[1] = 0xD8;
        v[2] = 0xFF;
        let n = v.len();
        v[n - 2] = 0xFF;
        v[n - 1] = 0xD9;
        v
    }

    #[test]
    fn nothing_known_is_nothing_dropped() {
        let (d, dropped) = SendDetails::checked(None, 0, 0, 0);
        assert_eq!(d, SendDetails::default());
        assert!(!dropped.any());
        let (d, dropped) = SendDetails::checked(Some(&[]), 0, 0, 0);
        assert_eq!(d.thumbnail, None);
        assert!(!dropped.any());
    }

    #[test]
    fn good_values_pass() {
        let thumb = jpeg(600);
        let (d, dropped) = SendDetails::checked(Some(&thumb), 1080, 1920, 42);
        assert_eq!(d.thumbnail.as_deref(), Some(thumb.as_slice()));
        assert_eq!((d.width, d.height, d.seconds), (Some(1080), Some(1920), Some(42)));
        assert!(!dropped.any());
        assert!(d.thumbnail_data_uri().unwrap().starts_with("data:image/jpeg;base64,/9j/"));
    }

    #[test]
    fn a_preview_that_is_not_a_jpeg_is_dropped_alone() {
        let png = b"\x89PNG\r\n\x1a\n0000".to_vec();
        let (d, dropped) = SendDetails::checked(Some(&png), 640, 480, 0);
        assert_eq!(d.thumbnail, None);
        assert_eq!((d.width, d.height), (Some(640), Some(480)));
        assert_eq!(dropped, Dropped { thumbnail: true, size: false, seconds: false });
        assert_eq!(dropped.describe(), "preview");
    }

    #[test]
    fn a_cut_off_jpeg_is_dropped() {
        let mut cut = jpeg(600);
        cut.truncate(300);
        let (d, dropped) = SendDetails::checked(Some(&cut), 0, 0, 0);
        assert_eq!(d.thumbnail, None);
        assert!(dropped.thumbnail);
    }

    #[test]
    fn a_preview_over_the_cap_is_dropped() {
        let at_cap = jpeg(MAX_THUMBNAIL_BYTES);
        assert!(SendDetails::checked(Some(&at_cap), 0, 0, 0).0.thumbnail.is_some());
        let over = jpeg(MAX_THUMBNAIL_BYTES + 1);
        let (d, dropped) = SendDetails::checked(Some(&over), 0, 0, 0);
        assert_eq!(d.thumbnail, None);
        assert!(dropped.thumbnail);
    }

    #[test]
    fn width_and_height_go_together() {
        let (d, dropped) = SendDetails::checked(None, 1920, 0, 0);
        assert_eq!((d.width, d.height), (None, None));
        assert!(dropped.size);
        let (d, dropped) = SendDetails::checked(None, MAX_DIMENSION + 1, 100, 0);
        assert_eq!((d.width, d.height), (None, None));
        assert!(dropped.size);
        let (d, _) = SendDetails::checked(None, MAX_DIMENSION, MAX_DIMENSION, 0);
        assert_eq!((d.width, d.height), (Some(MAX_DIMENSION), Some(MAX_DIMENSION)));
    }

    #[test]
    fn length_over_a_day_is_dropped() {
        assert_eq!(SendDetails::checked(None, 0, 0, MAX_SECONDS).0.seconds, Some(MAX_SECONDS));
        let (d, dropped) = SendDetails::checked(None, 0, 0, MAX_SECONDS + 1);
        assert_eq!(d.seconds, None);
        assert_eq!(dropped.describe(), "length");
    }
}
