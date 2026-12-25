//! What keeps the store complete: the versions of the phone's changes, the members of groups, a disk
//! that is full, and stopping in the middle. Made-up data (SEC-REL-03).

use super::durability_tests::{chunk, long_history};
use super::tests::{ANA, BEN, GROUP, ME_PN, Step, contact, jid, joins, message, one, play, start, text};
use super::*;
use crate::engine::store::sql::rows;
use diesel::sql_types::Text;
use whatsapp_rust::features::{GroupMetadata, GroupParticipant, GroupParticipantDetails, ParticipantType};
use whatsapp_rust::types::events::AppStateApplied;

fn page(from: u64, version: u64) -> Arc<Event> {
    let page = AppStateApplied::builder().collection("regular".into()).from(from).version(version).build();
    Arc::new(Event::AppStateApplied(page))
}

async fn behind(ingest: &Ingest) -> bool {
    !ingest.store.read(app_state::behind).await.expect("read").is_empty()
}

#[tokio::test]
async fn a_missing_page_is_noticed_and_the_whole_collection_repairs_it() {
    let (_folder, ingest) = start("versions").await;
    ingest.events(vec![page(0, 5), page(5, 6), page(6, 9)]).await;
    assert!(!behind(&ingest).await);
    ingest.events(vec![page(11, 12)]).await;
    assert!(behind(&ingest).await, "9 to 11 never came");
    ingest.events(vec![page(12, 13)]).await;
    assert!(behind(&ingest).await, "what comes later doesn't bring it back");
    assert_eq!(one(&ingest, "SELECT value FROM counter WHERE name = 'phone_changes_missed'").await, 1);
    ingest.events(vec![page(0, 13), page(13, 14)]).await;
    assert!(!behind(&ingest).await);
    assert_eq!(one(&ingest, "SELECT version FROM app_state_version").await, 14);

    let library = |version| vec![("regular".to_owned(), version), ("regular_low".to_owned(), 0)];
    ingest.write(move |b| app_state::compare(b, &library(14))).await.expect("compared");
    assert!(!behind(&ingest).await);
    ingest.write(move |b| app_state::compare(b, &library(15))).await.expect("compared");
    assert!(behind(&ingest).await, "the library has one that never got here");
}

fn metadata(members: &[(&str, ParticipantType)]) -> GroupMetadata {
    let member = |(id, role): &(&str, ParticipantType)| GroupParticipant {
        jid: jid(id),
        phone_number: None,
        lid: None,
        username: None,
        participant_type: role.clone(),
        details: None,
    };
    GroupMetadata {
        id: jid(GROUP),
        subject: Some("Trip".into()),
        participants: members.iter().map(member).collect(),
        ..Default::default()
    }
}

async fn unknown(ingest: &Ingest) -> Vec<String> {
    ingest.store.read(|c| groups::unknown(c, 10)).await.expect("read")
}

async fn members(ingest: &Ingest) -> Vec<String> {
    let members = "SELECT p.pn || ' ' || m.role FROM member AS m JOIN person AS p USING (person_id) ORDER BY 1";
    ingest.store.read(move |c| rows::<Text, _>(c, members, &[])).await.expect("read")
}

async fn ask(ingest: &Ingest) {
    ingest.write(|b| groups::asked(b, GROUP)).await.expect("asked");
}

async fn answer(ingest: &Ingest, answer: Option<GroupMetadata>) {
    ingest.write(move |b| groups::answered(b, GROUP, answer.as_ref())).await.expect("answered");
}

#[tokio::test]
async fn the_servers_member_list_replaces_the_historys_and_follows_changes() {
    let (_folder, ingest) = start("members").await;
    let mut history = long_history(1, 1);
    history.conversations[0].id = GROUP.into();
    let old = whatsapp_rust::waproto::whatsapp::GroupParticipant { user_jid: BEN.into(), ..Default::default() };
    history.conversations[0].participant.push(old);
    ingest.events(vec![chunk(&history)]).await;
    super::durability_tests::finish_history(&ingest).await;
    assert_eq!(members(&ingest).await, [format!("{BEN} 0")]);

    let both = || metadata(&[(ME_PN, ParticipantType::Member), (ANA, ParticipantType::SuperAdmin)]);
    ask(&ingest).await;
    assert_eq!(unknown(&ingest).await, [GROUP], "until the answer is here");
    // Ben comes back while the question is on its way: the answer may be from before that.
    play(&ingest, &[joins("N1", &[BEN], 50)]).await;
    answer(&ingest, Some(both())).await;
    assert_eq!(members(&ingest).await, [format!("{BEN} 0")]);
    assert_eq!(unknown(&ingest).await, [GROUP], "asked again");

    ask(&ingest).await;
    answer(&ingest, Some(both())).await;
    let mut expected = [format!("{ME_PN} 0"), format!("{ANA} 2")];
    expected.sort();
    assert_eq!(members(&ingest).await, expected);
    assert_eq!(one(&ingest, "SELECT count(*) FROM chat WHERE title = 'Trip'").await, 1);
    assert!(unknown(&ingest).await.is_empty());

    // Later history is older than that, live changes are newer.
    ingest.events(vec![chunk(&history)]).await;
    super::durability_tests::finish_history(&ingest).await;
    assert_eq!(members(&ingest).await, expected);
    play(&ingest, &[joins("N2", &[BEN], 60)]).await;
    assert_eq!(members(&ingest).await.len(), 3);
    assert!(unknown(&ingest).await.is_empty());

    // Out of the group there is no answer. Added again, everything is new.
    play(&ingest, &[joins("N3", &[ME_PN], 70)]).await;
    assert_eq!(unknown(&ingest).await, [GROUP]);
    ask(&ingest).await;
    answer(&ingest, None).await;
    assert!(unknown(&ingest).await.is_empty());
    assert_eq!(members(&ingest).await.len(), 3, "the last known members stay");
}

/// Where the server sends a member's name, someone without one gets it; a name of their own stays (C2
/// test: group senders showed as numbers).
#[tokio::test]
async fn the_servers_member_names_fill_only_missing_ones() {
    let (_folder, ingest) = start("member-names").await;
    let mut from_ben = super::tests::inbound(GROUP, BEN, "B1", 10, text("hi"));
    Arc::make_mut(&mut from_ben.info).push_name = "Benny".into();
    play(&ingest, &[Step::Message(from_ben)]).await;
    let mut answer_with_names = metadata(&[(ANA, ParticipantType::Member), (BEN, ParticipantType::Member)]);
    for member in &mut answer_with_names.participants {
        let mut details = GroupParticipantDetails::default();
        details.display_name = Some(if member.jid == jid(ANA) { "Ana" } else { "Ben from the server" }.into());
        member.details = Some(Box::new(details));
    }
    ask(&ingest).await;
    answer(&ingest, Some(answer_with_names)).await;
    let names = "SELECT pn || ' ' || push_name FROM person WHERE push_name IS NOT NULL ORDER BY pn";
    let names: Vec<String> = ingest.store.read(move |c| rows::<Text, _>(c, names, &[])).await.expect("read");
    assert_eq!(names, [format!("{ANA} Ana"), format!("{BEN} Benny")]);
    assert_eq!(one(&ingest, "SELECT value FROM counter WHERE name = 'group_member_names'").await, 2);
}
/// Nobody sends an event again, so it waits for room. The clock is paused: waiting takes no time.
#[tokio::test(start_paused = true)]
async fn a_full_disk_loses_nothing() {
    let (_folder, ingest) = start("full").await;
    let limit = |pages: &'static str| {
        ingest.store.write(move |c| Ok(sql!(c, pages).map(drop)?))
    };
    // As many pages as there are now. SQLite then says what it says when the disk is full.
    limit("PRAGMA max_page_count = 1").await.expect("limit");
    let events = vec![contact(ANA, "Ana", None), contact(BEN, "Ben", None)];
    let events = events.into_iter().map(event_of).chain([chunk(&long_history(40, 100)), page(0, 7)]).collect();
    let storing = ingest.events(events);
    tokio::pin!(storing);
    let early = tokio::time::timeout(RETRY * 5, &mut storing).await;
    assert!(early.is_err(), "there is no room for the history");
    limit("PRAGMA max_page_count = 1000000").await.expect("limit");
    storing.await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM history_chunk").await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM person WHERE saved_name IS NOT NULL").await, 2);
    assert_eq!(one(&ingest, "SELECT version FROM app_state_version").await, 7);
    assert_eq!(one(&ingest, "SELECT count(*) FROM counter WHERE name = 'events_failed'").await, 0);
}

fn event_of(step: Step) -> Arc<Event> {
    let Step::Event(event) = step else { unreachable!("not an event") };
    event
}

#[tokio::test]
async fn stopping_stores_what_has_come_and_leaves_the_rest_of_the_history() {
    let (_folder, ingest) = start("stop").await;
    ingest.events(vec![chunk(&long_history(200, 100))]).await;
    let (inbox, events) = Ingest::inbox();
    let (stop, stopping) = watch::channel(false);
    let mut committed = ingest.committed();
    let feed = async {
        committed.changed().await.expect("running");
        inbox.handle_event(event_of(contact(ANA, "Ana", None)));
        stop.send_replace(true);
        // `run` has to end although the library still holds the inbox.
        inbox
    };
    let (_, inbox) = tokio::join!(ingest.run(events, stopping), feed);
    inbox.handle_event(event_of(contact(BEN, "Ben", None)));
    assert_eq!(one(&ingest, "SELECT count(*) FROM person WHERE saved_name = 'Ana'").await, 1);
    assert_eq!(one(&ingest, "SELECT count(*) FROM history_chunk WHERE tries = 0").await, 1, "not a failed try");
    super::durability_tests::finish_history(&ingest).await;
    assert_eq!(one(&ingest, "SELECT count(*) FROM message").await, 20_000);

    // A library that still has something to say finds a closed store.
    ingest.store.close().await;
    let late = message(ANA, ANA, "L1", 5, text("late"));
    assert!(matches!(ingest.write(move |b| late.apply(b)).await, Err(StoreError::Stopped)));
    assert!(matches!(ingest.store.read(|_| Ok(())).await, Err(StoreError::Stopped)));
}

/// UX-CHAT-68 follow-up: an old group notice that reads "Someone" gets its person from the server's
/// answer about the group: its maker, and who set the name now in use at the time the server gives.
/// An older rename stays "Someone". Made-up people (SEC-REL-03).
#[tokio::test]
async fn old_someone_notices_are_named_from_the_servers_answer() {
    let (_folder, ingest) = start("who-did-it").await;
    play(&ingest, &[joins("N1", &[ME_PN, ANA], 5)]).await;
    ingest
        .store
        .write(|c| {
            Ok(sql!(
                c,
                r#"INSERT INTO message (msg_id, chat_id, sender_key, wa_id, ts_ms, local_ts_ms, kind, details)
                   SELECT 9000 + n.i, chat_id, 0, 'H' || n.i, n.ts, 1, 16, n.details FROM chat,
                   (SELECT 1 AS i, 1000000 AS ts, '{"type":"GROUP_CREATE","values":["Trip"],"by":"unknown"}' AS details
                    UNION ALL SELECT 2, 2000000, '{"type":"GROUP_CHANGE_SUBJECT","values":["Old"],"by":"unknown"}'
                    UNION ALL SELECT 3, 3000000, '{"type":"GROUP_CHANGE_SUBJECT","values":["Trip"],"by":"unknown"}') AS n
                   WHERE kind = 1"#
            )
            .map(drop)?)
        })
        .await
        .expect("old rows");
    let mut answered = metadata(&[(ME_PN, ParticipantType::Member), (ANA, ParticipantType::SuperAdmin)]);
    answered.creator = Some(jid(ANA));
    answered.subject_owner = Some(jid(BEN));
    answered.subject_time = Some(3002);
    ask(&ingest).await;
    answer(&ingest, Some(answered)).await;

    let named = "SELECT group_concat(m.wa_id || ' ' || coalesce(p.pn, 'me') || ' ' || coalesce(json_extract(m.details, '$.by'), '-'), ', ')
                 FROM (SELECT * FROM message WHERE wa_id LIKE 'H%' ORDER BY wa_id) AS m LEFT JOIN person AS p ON p.person_id = m.sender_key";
    let named: Vec<String> = ingest.store.read(move |c| rows::<Text, _>(c, named, &[])).await.expect("read");
    assert_eq!(named, [format!("H1 {ANA} -, H2 {ME_PN} unknown, H3 {BEN} -")], "the older rename stays the user's row, marked unknown");
}