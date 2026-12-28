//! "Add to group" (plan-09 D6) with a fake WhatsApp: only an admin asks, only for someone not in
//! the group, only while connected, and WhatsApp's answer is passed on. Made-up people (SEC-REL-03).

use super::members::{Adder, add};
use super::status::{Phase, Status};
use crate::engine::ingest::Ingest;
use crate::engine::ingest::tests::{ANA, BEN, GROUP, joins, message, play, start, text};
use crate::engine::members::{self, Added};
use crate::engine::outbox_tests::chat_and_places;
use crate::engine::store::sql::sql;
use std::sync::Mutex;
use tokio::sync::watch;
use whatsapp_rust::{Jid, async_trait};

const CY: &str = "493333@s.whatsapp.net";

/// Answers each add with `error`, and remembers who was asked for.
#[derive(Default)]
struct WhatsApp {
    error: Option<String>,
    silent: bool,
    asked: Mutex<Vec<(String, String)>>,
}

#[async_trait]
impl Adder for WhatsApp {
    async fn add(&self, group: &Jid, person: &Jid) -> Result<Option<String>, ()> {
        self.asked.lock().expect("asked").push((group.to_string(), person.to_string()));
        if self.silent { Err(()) } else { Ok(self.error.clone()) }
    }
}

fn status(phase: Phase) -> watch::Receiver<Status> {
    watch::channel(Status { phase, ..Status::START }).1
}

/// A group with Ana and Ben, where the user is an admin when `admin`: its chat ID.
async fn group(ingest: &Ingest, admin: bool) -> i64 {
    play(ingest, &[joins("J1", &[ANA, BEN], 5), message(GROUP, BEN, "G1", 10, text("made up"))]).await;
    let chat = chat_and_places(ingest, GROUP).await.0;
    let role = i64::from(admin);
    crate::engine::batch::write(ingest.store(), 0, move |b| {
        sql!(b.c, "INSERT OR REPLACE INTO member (chat_id, person_id, role) VALUES (?, 0, ?)", chat, role)
    })
    .await
    .expect("stored");
    chat
}

#[tokio::test]
async fn an_admin_adds_someone_not_in_the_group_while_connected() {
    let (_folder, ingest) = start("members-add").await;
    let chat = group(&ingest, true).await;
    let whatsapp = WhatsApp::default();
    assert_eq!(add(&ingest, &whatsapp, &status(Phase::Connected), chat, CY.into()).await.expect("asked"), Added::Done);
    assert_eq!(whatsapp.asked.lock().expect("asked").clone(), [(GROUP.to_owned(), CY.to_owned())]);
}

#[tokio::test]
async fn nothing_is_asked_for_a_member_a_non_admin_or_offline() {
    let (_folder, ingest) = start("members-refused").await;
    let chat = group(&ingest, true).await;
    let whatsapp = WhatsApp::default();
    let up = status(Phase::Connected);
    assert_eq!(add(&ingest, &whatsapp, &up, chat, ANA.into()).await.expect("read"), Added::Already);
    assert_eq!(add(&ingest, &whatsapp, &status(Phase::Connecting), chat, CY.into()).await.expect("read"), Added::Offline);
    assert_eq!(add(&ingest, &whatsapp, &up, 999_999, CY.into()).await.expect("read"), Added::NotAdmin, "no such group");
    assert!(whatsapp.asked.lock().expect("asked").is_empty());

    let (_folder2, ingest2) = start("members-not-admin").await;
    let chat2 = group(&ingest2, false).await;
    assert_eq!(add(&ingest2, &whatsapp, &up, chat2, CY.into()).await.expect("read"), Added::NotAdmin);
    assert!(whatsapp.asked.lock().expect("asked").is_empty());
}

#[tokio::test]
async fn whatsapps_answer_is_passed_on() {
    let (_folder, ingest) = start("members-answers").await;
    let chat = group(&ingest, true).await;
    let up = status(Phase::Connected);
    for (error, added) in [("403", Added::Privacy), ("408", Added::Left), ("409", Added::Already), ("500", Added::Full), ("401", Added::Failed)] {
        let whatsapp = WhatsApp { error: Some(error.into()), ..Default::default() };
        assert_eq!(add(&ingest, &whatsapp, &up, chat, CY.into()).await.expect("asked"), added, "{error}");
    }
    let silent = WhatsApp { silent: true, ..Default::default() };
    assert_eq!(add(&ingest, &silent, &up, chat, CY.into()).await.expect("asked"), Added::Failed, "no answer");
}

#[tokio::test]
async fn membership_is_read_under_any_of_the_persons_ids() {
    let (_folder, ingest) = start("members-read").await;
    let chat = group(&ingest, true).await;
    assert!(ingest.store().read(move |c| members::is_member(c, chat, ANA)).await.expect("read"));
    assert!(!ingest.store().read(move |c| members::is_member(c, chat, CY)).await.expect("read"));
    assert!(members::is_number_jid(CY));
    assert!(!members::is_number_jid("123@lid"));
    assert!(!members::is_number_jid("12a45@s.whatsapp.net"));
    assert!(!members::is_number_jid(GROUP));
}
