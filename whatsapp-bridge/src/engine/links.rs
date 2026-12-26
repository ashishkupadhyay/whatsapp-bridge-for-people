//! A link's preview that goes with a text the user sends (plan-09 D2, part 2). The app fetches it,
//! off the UI thread and with its limits (`People.Core/Engine/LinkPreviews.cs`); the core checks it
//! again, as anything from outside, and stores it with the message as a received one is stored
//! (`details` with `link`, `title` and `description`, and the small picture), so the bubble shows
//! it the same way and every try sends the same preview.

use super::batch::Batch;
use super::identity::clip;
use super::store::StoreError;
use super::store::sql::{row, sql};
use diesel::sql_types::{Binary, Nullable, Text};
use diesel::sqlite::SqliteConnection;
use serde_json::{Value, json};

/// The longest link, title and description kept, in bytes, as received ones.
const MAX_LINK: usize = 2048;
const MAX_WORDS: usize = 1024;
/// The small picture: a JPEG, as WhatsApp's own are, and no larger than this.
pub(crate) const MAX_THUMBNAIL: usize = 96 * 1024;
/// The larger picture (D2 test): what the phone shows across its card. A JPEG no larger than this,
/// with sides up to `MAX_SIDE`; it goes to WhatsApp's media server as the phone's own does.
pub(crate) const MAX_PICTURE: usize = 512 * 1024;
const MAX_SIDE: u64 = 4096;

/// The larger picture of a link the user sends, with its sides. Kept in memory only until it goes
/// (`Ingest::keep_link_picture`): after a restart, a waiting message goes with the small one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Picture {
    pub(crate) jpeg: Vec<u8>,
    pub(crate) width: u32,
    pub(crate) height: u32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Link {
    /// The link as it is in the text.
    pub(crate) link: String,
    pub(crate) title: Option<String>,
    pub(crate) description: Option<String>,
    pub(crate) thumbnail: Option<Vec<u8>>,
    /// Not stored: see `Picture`.
    pub(crate) picture: Option<Picture>,
}

fn words(value: Option<&Value>) -> Option<String> {
    let text = super::sends::clean_text(value?.as_str()?);
    let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
    (!text.is_empty()).then(|| clip(&text, MAX_WORDS).to_owned())
}

/// The app's `{"link", "title", "description"}` and picture, for `text`: None when the link isn't in
/// the text, or there is nothing to show. A picture that isn't a JPEG, or is too large, is left out.
pub(crate) fn from_app(json: &str, thumbnail: Option<Vec<u8>>, text: &str) -> Option<Link> {
    let value: Value = serde_json::from_str(json).ok()?;
    let link = value.get("link")?.as_str()?.trim();
    if link.is_empty() || link.len() > MAX_LINK || link.chars().any(char::is_control) || !text.contains(link) {
        return None;
    }
    let (title, description) = (words(value.get("title")), words(value.get("description")));
    if title.is_none() && description.is_none() {
        return None;
    }
    let thumbnail = thumbnail.filter(|jpeg| jpeg.len() <= MAX_THUMBNAIL && jpeg.starts_with(&[0xFF, 0xD8, 0xFF]));
    Some(Link { link: link.to_owned(), title, description, thumbnail, picture: None })
}

/// The app's larger picture, with the sides in its `{"width", "height"}`: None when it isn't a JPEG,
/// is too large, or its sides aren't given.
pub(crate) fn picture_of(json: &str, jpeg: Option<Vec<u8>>) -> Option<Picture> {
    let jpeg = jpeg.filter(|jpeg| jpeg.len() <= MAX_PICTURE && jpeg.starts_with(&[0xFF, 0xD8, 0xFF]))?;
    let value: Value = serde_json::from_str(json).ok()?;
    let side = |key: &str| value.get(key)?.as_u64().filter(|side| (1..=MAX_SIDE).contains(side)).and_then(|side| u32::try_from(side).ok());
    Some(Picture { jpeg, width: side("width")?, height: side("height")? })
}

/// Stores `link` with the new message `msg_id`.
pub(crate) fn store(b: &mut Batch, msg_id: i64, link: &Link) -> Result<(), StoreError> {
    let details = json!({ "link": link.link, "title": link.title, "description": link.description }).to_string();
    sql!(b.c, "UPDATE message SET details = ? WHERE msg_id = ?", &details, msg_id)?;
    if let Some(jpeg) = link.thumbnail.as_deref() {
        sql!(b.c, "INSERT OR REPLACE INTO thumbnail (msg_id, jpeg) VALUES (?, ?)", msg_id, Some(jpeg))?;
    }
    b.count("link_previews_stored");
    Ok(())
}

/// The preview message `msg_id` goes with, read back for each try.
pub(crate) fn of(c: &mut SqliteConnection, msg_id: i64) -> Result<Option<Link>, StoreError> {
    let found: Option<(Option<String>, Option<Vec<u8>>)> = row!(
        c,
        (Nullable<Text>, Nullable<Binary>),
        "SELECT m.details, t.jpeg FROM message AS m LEFT JOIN thumbnail AS t ON t.msg_id = m.msg_id
         WHERE m.msg_id = ? AND m.sender_key = 0 AND m.kind = 1",
        msg_id
    )?;
    let Some((Some(details), jpeg)) = found else { return Ok(None) };
    let Ok(value) = serde_json::from_str::<Value>(&details) else { return Ok(None) };
    let Some(link) = value.get("link").and_then(Value::as_str).filter(|link| !link.is_empty()) else { return Ok(None) };
    let text = |key: &str| value.get(key).and_then(Value::as_str).map(str::to_owned);
    Ok(Some(Link { link: link.to_owned(), title: text("title"), description: text("description"), thumbnail: jpeg, picture: None }))
}
