//! A link's preview sent with a text (plan-09 D2, part 2). Made-up links and words only.

use super::batch;
use super::ingest::Ingest;
use super::ingest::tests::{BEN, message, play, start, text};
use super::links::{self, Link};
use super::outbox_tests::chat_and_places;
use super::sends;
use super::store::StoreError;

const NOW: i64 = 1_800_000_000_000;
const JPEG: [u8; 6] = [0xFF, 0xD8, 0xFF, 0xE0, 1, 2];

async fn at<T: Send + 'static>(ingest: &Ingest, work: impl FnOnce(&mut batch::Batch) -> Result<T, StoreError> + Send + 'static) -> T {
    batch::write(ingest.store(), NOW, work).await.expect("stored").0
}

#[test]
fn only_a_preview_of_a_link_in_the_text_with_something_to_say_goes() {
    let text = "look at https://example.com/a now";
    let json = r#"{"link":"https://example.com/a","title":"  Made\nup  title ","description":"words"}"#;
    let link = links::from_app(json, Some(JPEG.to_vec()), text).expect("a preview");
    assert_eq!(link.title.as_deref(), Some("Made up title"), "one line, as the phone shows it");
    assert_eq!(link.thumbnail.as_deref(), Some(&JPEG[..]));
    assert_eq!(links::from_app(json, None, "another text"), None, "the link isn't in the text");
    assert_eq!(links::from_app(r#"{"link":"https://example.com/a"}"#, None, text), None, "nothing to show");
    assert_eq!(links::from_app("not json", None, text), None);
    let png = links::from_app(json, Some(vec![0x89, b'P', b'N', b'G']), text).expect("a preview");
    assert_eq!(png.thumbnail, None, "only a JPEG goes as the small picture");
    let big = links::from_app(json, Some([&JPEG[..], &vec![0; links::MAX_THUMBNAIL]].concat()), text).expect("a preview");
    assert_eq!(big.thumbnail, None, "nor a large one");
}

#[tokio::test]
async fn a_sent_preview_is_stored_as_a_received_one_and_read_back_for_each_try() {
    let (_folder, ingest) = start("link-sent").await;
    play(&ingest, &[message(BEN, BEN, "B1", 10, text("hi"))]).await;
    let ben = chat_and_places(&ingest, BEN).await.0;
    let link = Link { link: "https://example.com/a".into(), title: Some("Made up".into()), description: None, thumbnail: Some(JPEG.to_vec()) };
    let sent = link.clone();
    let id = at(&ingest, move |b| sends::send_text_with(b, ben, "3EB0LINK1", "see https://example.com/a", None, Some(&sent))).await.expect("stored");
    let read = ingest.store().read(move |c| links::of(c, id)).await.expect("read");
    assert_eq!(read, Some(link), "the same preview on every try");
    let plain = at(&ingest, move |b| sends::send_text(b, ben, "3EB0LINK2", "no link here", None)).await.expect("stored");
    assert_eq!(ingest.store().read(move |c| links::of(c, plain)).await.expect("read"), None);
}
