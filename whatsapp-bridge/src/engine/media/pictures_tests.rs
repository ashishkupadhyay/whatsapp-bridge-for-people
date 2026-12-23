//! Profile photos with made-up chats and a made-up WhatsApp (SEC-REL-03): when one is asked for, the
//! file's name and checks, and what a change, a hidden photo and the rate limit do.

use super::*;
use crate::engine::ingest::tests::{ANA, GROUP as GROUP_JID, message, play, start, text};
use crate::engine::store::sql::row;
use crate::engine::testing::Folder;
use diesel::sql_types::{BigInt, Nullable};
use std::collections::VecDeque;

const JPEG: &[u8] = &[0xFF, 0xD8, 0xFF, 0xE0, 1, 2, 3];

/// Answers in turn, and writes down who was asked.
#[derive(Clone, Default)]
struct Fake {
    answers: Arc<Mutex<VecDeque<Look>>>,
    asked: Arc<Mutex<Vec<(String, bool, Option<String>)>>>,
    body: Arc<Mutex<Vec<u8>>>,
}

impl Fake {
    fn will(&self, look: Look) {
        self.answers.lock_or_recover().push_back(look);
    }

    fn asked(&self) -> Vec<(String, bool, Option<String>)> {
        self.asked.lock_or_recover().clone()
    }
}

#[async_trait]
impl Looker for Fake {
    async fn look(&self, jid: &str, group: bool, known: Option<&str>) -> Look {
        self.asked.lock_or_recover().push((jid.to_owned(), group, known.map(str::to_owned)));
        self.answers.lock_or_recover().pop_front().unwrap_or(Look::Failed)
    }

    async fn fetch(&self, _: &str) -> Result<Vec<u8>, c_int> {
        Ok(self.body.lock_or_recover().clone())
    }
}

fn found(id: &str) -> Look {
    Look::Found { id: id.into(), url: format!("https://pps.example/{id}") }
}

struct Setup {
    _folder: Folder,
    ingest: Arc<Ingest>,
    avatars: PathBuf,
    fake: Fake,
    pictures: Pictures,
}

/// A chat with Ana and a group, with a message each.
async fn setup(name: &str) -> Setup {
    let (folder, ingest) = start(name).await;
    play(&ingest, &[message(ANA, ANA, "A1", 1000, text("made-up")), message(GROUP_JID, ANA, "G1", 1001, text("made-up"))]).await;
    let ingest = Arc::new(ingest);
    let fake = Fake::default();
    *fake.body.lock_or_recover() = JPEG.to_vec();
    let pictures = Pictures::new(ingest.clone(), Box::new(fake.clone()), None);
    Setup { avatars: folder.0.join("avatars"), _folder: folder, ingest, fake, pictures }
}

impl Setup {
    async fn chat(&self, wa_id: &'static str) -> i64 {
        let read = self.ingest.store().read(move |c| row!(c, BigInt, "SELECT chat_id FROM message WHERE wa_id = ?", wa_id));
        read.await.expect("read").expect("the chat")
    }

    async fn get(&self, chat: i64) -> Option<PathBuf> {
        self.pictures.get(chat, self.avatars.clone()).await.expect("no error")
    }

    async fn row(&self, chat: i64) -> crate::engine::query::chats::Chat {
        let read = self.ingest.store().read(move |c| crate::engine::query::chats::by_id(c, chat));
        read.await.expect("read").expect("the chat")
    }

    async fn changed(&self, kind: i64, chat: i64) {
        let owner = move |b: &mut Batch| {
            let person: Option<Option<i64>> = row!(b.c, Nullable<BigInt>, "SELECT person_id FROM chat WHERE chat_id = ?", chat)?;
            changed(b, kind, if kind == PERSON { person.flatten().expect("a person") } else { chat })
        };
        self.ingest.write(owner).await.expect("written");
    }
}

#[tokio::test]
async fn a_photo_is_asked_for_once_a_day_and_gets_a_new_name_when_it_changes() {
    let s = setup("pictures-daily").await;
    let ana = s.chat("A1").await;
    s.fake.will(found("1"));
    let first = s.get(ana).await.expect("a photo");
    assert_eq!(std::fs::read(&first).expect("the file"), JPEG);
    assert_eq!(s.get(ana).await, Some(first.clone()), "the one here, not asked again");
    assert_eq!(s.fake.asked(), [(ANA.to_owned(), false, None)]);

    s.changed(PERSON, ana).await;
    s.fake.will(found("2"));
    let second = s.get(ana).await.expect("the new photo");
    assert_ne!(second, first, "a new name, so no old copy shows");
    assert!(!first.exists(), "the old file is gone");
    assert_eq!(s.fake.asked()[1].2.as_deref(), Some("1"), "WhatsApp is told which photo is here");

    s.changed(PERSON, ana).await;
    s.fake.will(Look::None);
    assert_eq!(s.get(ana).await, None, "hidden or removed: none shows");
    assert!(!second.exists());
    assert_eq!(std::fs::read_dir(&s.avatars).expect("folder").count(), 0, "no file and no part file");
}

#[tokio::test]
async fn a_group_has_its_own_photo_and_bad_answers_keep_nothing() {
    let s = setup("pictures-group").await;
    let group = s.chat("G1").await;
    s.fake.will(Look::Found { id: "9".into(), url: "http://plain.example/9".into() });
    assert_eq!(s.get(group).await, None, "only from https");
    assert_eq!(s.get(group).await, None);
    assert_eq!(s.fake.asked(), [(GROUP_JID.to_owned(), true, None)], "a bad answer counts as asked: not again today");

    s.changed(GROUP, group).await;
    *s.fake.body.lock_or_recover() = b"<html>".to_vec();
    s.fake.will(found("9"));
    assert_eq!(s.get(group).await, None, "only a JPEG is kept");
    assert!(!s.avatars.exists() || std::fs::read_dir(&s.avatars).expect("folder").count() == 0);
}

#[tokio::test]
async fn after_the_rate_limit_nothing_is_asked_for_a_while() {
    let s = setup("pictures-limited").await;
    let (ana, group) = (s.chat("A1").await, s.chat("G1").await);
    s.fake.will(Look::Limited);
    assert_eq!(s.get(ana).await, None);
    assert_eq!(s.get(group).await, None);
    assert_eq!(s.get(ana).await, None);
    assert_eq!(s.fake.asked().len(), 1, "WhatsApp said wait");
}

#[tokio::test]
async fn the_chat_list_shows_the_photo_and_when_it_is_due() {
    let s = setup("pictures-row").await;
    let ana = s.chat("A1").await;
    let before = s.row(ana).await;
    assert!(before.picture.is_none(), "never asked: the app asks");
    s.fake.will(found("1"));
    let path = s.get(ana).await.expect("a photo");
    let after = s.row(ana).await;
    let picture = after.picture.expect("asked");
    assert_eq!(picture.local_path.as_deref(), path.file_name().and_then(|n| n.to_str()));
    assert!(now_ms() - picture.asked_ms < DAY_MS, "not due again today");
}

/// C3c: a group's sender beside their messages, and a shared contact's number, share the photo
/// rows of the chat list, so one person is asked for once a day wherever they show.
#[tokio::test]
async fn a_senders_photo_is_the_one_of_their_chat_and_asked_for_once() {
    let s = setup("pictures-sender").await;
    let ana = s.chat("A1").await;
    s.fake.will(found("1"));
    let got = s.pictures.person(ANA.to_owned(), s.avatars.clone()).await.expect("no error");
    assert!(got.path.as_ref().is_some_and(|path| path.is_file()), "the photo came");
    assert_eq!(got.chat, Some(ana), "their chat with the user, for Message");
    assert_eq!(s.get(ana).await, got.path, "the chat list shows the same one, not asked again");
    let again = s.pictures.person(ANA.to_owned(), s.avatars.clone()).await.expect("no error");
    assert_eq!(again, got);
    assert_eq!(s.fake.asked().len(), 1);
}

#[tokio::test]
async fn a_shared_contacts_new_number_becomes_a_person_with_a_photo() {
    let s = setup("pictures-contact").await;
    let number = "495555@s.whatsapp.net";
    s.fake.will(found("5"));
    let got = s.pictures.person(number.to_owned(), s.avatars.clone()).await.expect("no error");
    assert!(got.path.is_some());
    assert_eq!(got.chat, None, "no chat with them yet");
    assert_eq!(s.fake.asked(), [(number.to_owned(), false, None)]);
    let people = s.ingest.store().read(|c| row!(c, BigInt, "SELECT count(*) FROM person_jid WHERE jid = '495555@s.whatsapp.net'")).await;
    assert_eq!(people.expect("read"), Some(1), "one person, found again next time");
    let again = s.pictures.person(number.to_owned(), s.avatars.clone()).await.expect("no error");
    assert_eq!(again, got);

    for bad in [GROUP_JID, "not an id", "@s.whatsapp.net"] {
        assert_eq!(s.pictures.person(bad.to_owned(), s.avatars.clone()).await, Err(WA_ERR_INVALID_ARGUMENT), "{bad}");
    }
    assert_eq!(s.fake.asked().len(), 1);
}