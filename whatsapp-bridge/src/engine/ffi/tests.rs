//! The `pe_` exports, without WhatsApp: the network leads nowhere and the data is made up
//! (SEC-REL-03).

use super::messages::{pe_mark_read, pe_message_changes, pe_message_page, pe_open_chat, pe_thumbnail};
use super::*;
use crate::engine::ingest::tests::{ANA, BEN, ME_PN, archive, contact, joins, message, play, text};
use crate::engine::session::tests::{Nowhere, nowhere};
use crate::engine::session::{End, Logout, Phase, Status};
use crate::engine::testing::Folder;
use crate::tests::{next_request_id, setup_completions, wait_for_completion};
use serde_json::Value;
use std::ffi::CString;

/// The one answer to `request`: its status, and its JSON when there is some.
fn answer(request: u64) -> (c_int, Value) {
    let answers = wait_for_completion(request);
    assert_eq!(answers.len(), 1, "exactly one answer");
    let (status, payload) = answers.into_iter().next().expect("one");
    let json = if payload.is_empty() { Value::Null } else { serde_json::from_slice(&payload).expect("JSON") };
    (status, json)
}

/// Asks with `ask` and returns the JSON of a good answer.
fn ask(ask: impl FnOnce(u64) -> c_int) -> Value {
    let request = next_request_id();
    assert_eq!(ask(request), WA_OK);
    let (status, json) = answer(request);
    assert_eq!(status, WA_OK);
    json
}

fn page(engine: *mut c_void, folder: c_int) -> Value {
    ask(|request| unsafe { pe_chat_page(engine, folder, 0, 0, 0, 0, 50, request) })
}

#[test]
fn exports_refuse_what_they_cant_use() {
    let _completions = setup_completions();
    let null = std::ptr::null_mut();
    let folder = CString::new("C:\\somewhere").expect("text");
    assert_eq!(pe_abi_version(), PE_ABI_VERSION);
    unsafe {
        assert_eq!(pe_start(null, folder.as_ptr(), 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_chat_page(null, 1, 0, 0, 0, 0, 50, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_changes(null, 0, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_unread(null, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_reconnect_now(null), WA_ERR_NO_CLIENT);
        assert_eq!(pe_shut_down(null, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_forget(null, folder.as_ptr(), 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_open_chat(null, 1, 40, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_message_page(null, 1, 1, 0, 0, 40, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_message_changes(null, 1, 0, 0, 0, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_thumbnail(null, 1, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_mark_read(null, 1, 0, 0, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_chat(null, 1, 1), WA_ERR_NO_CLIENT);
        pe_destroy(null);
    }

    let engine = pe_create();
    assert!(!engine.is_null());
    let relative = CString::new("engine").expect("text");
    let huge = CString::new(format!("C:\\{}", "a".repeat(crate::MAX_INPUT_STRING_BYTES))).expect("text");
    unsafe {
        for bad in [relative.as_ptr(), huge.as_ptr(), std::ptr::null()] {
            assert_eq!(pe_start(engine, bad, 1), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_forget(engine, bad, 1), WA_ERR_INVALID_ARGUMENT);
        }
        for (folder, count) in [(0, 50), (4, 50), (1, 0), (1, MAX_PAGE + 1)] {
            assert_eq!(pe_chat_page(engine, folder, 0, 0, 0, 0, count, 1), WA_ERR_INVALID_ARGUMENT);
        }
        assert_eq!(pe_changes(engine, -1, 1), WA_ERR_INVALID_ARGUMENT);
        for (chat, count) in [(0, 40), (-1, 40), (1, 0), (1, MAX_PAGE + 1)] {
            assert_eq!(pe_open_chat(engine, chat, count, 1), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_message_page(engine, chat, 1, 0, 0, count, 1), WA_ERR_INVALID_ARGUMENT);
        }
        for (part, ts_ms, id) in [(0, 0, 0), (3, 0, 0), (1, -1, 0), (2, 0, -1)] {
            assert_eq!(pe_message_page(engine, 1, part, ts_ms, id, 40, 1), WA_ERR_INVALID_ARGUMENT);
        }
        for (chat, ts_ms, id, rev) in [(0, 0, 0, 0), (1, -1, 0, 0), (1, 0, -1, 0), (1, 0, 0, -1)] {
            assert_eq!(pe_message_changes(engine, chat, ts_ms, id, rev, 1), WA_ERR_INVALID_ARGUMENT);
            assert_eq!(pe_mark_read(engine, chat, ts_ms, id.min(rev), 1), WA_ERR_INVALID_ARGUMENT);
        }
        assert_eq!(pe_thumbnail(engine, 0, 1), WA_ERR_INVALID_ARGUMENT);
        assert_eq!(pe_chat(engine, 0, 1), WA_ERR_INVALID_ARGUMENT);
        assert_eq!(pe_chat(engine, -1, 1), WA_ERR_INVALID_ARGUMENT);
        // Not started yet.
        assert_eq!(pe_chat(engine, 1, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_chat_page(engine, 1, 0, 0, 0, 0, 50, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_changes(engine, 0, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_unread(engine, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_reconnect_now(engine), WA_ERR_NO_CLIENT);
        assert_eq!(pe_open_chat(engine, 1, 40, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_message_page(engine, 1, 1, 0, 0, 40, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_message_changes(engine, 1, 0, 0, 0, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_thumbnail(engine, 1, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_mark_read(engine, 1, 0, 0, 1), WA_ERR_NO_CLIENT);
    }
    // Stopping what never ran is fine.
    assert_eq!(ask(|request| unsafe { pe_shut_down(engine, request) }), Value::Null);
    unsafe { pe_destroy(engine) };
}

#[test]
fn an_engine_reads_what_was_stored_and_what_changed() {
    let _completions = setup_completions();
    let folder = Folder::new("ffi");
    let raw = pe_create();
    let engine = unsafe { &*(raw as *const Engine) };
    *engine.slot.lock_or_recover() = Slot::Starting;
    let started = engine.runtime.block_on(start(folder.0.clone(), nowhere(&Nowhere::default()), engine.slot.clone()));
    assert_eq!(started, Ok(String::new()));
    let path = CString::new(folder.0.to_str().expect("path")).expect("text");
    assert_eq!(unsafe { pe_start(raw, path.as_ptr(), 1) }, WA_ERR_BUSY, "one account per engine");

    let ingest = engine.slot.lock_or_recover().running().expect("running").session.ingest().clone();
    let steps =
        [message(ANA, ANA, "A1", 10, text("hello")), message(BEN, BEN, "B1", 20, text("away")), archive(BEN, true, 21)];
    engine.runtime.block_on(play(&ingest, &steps));

    let chats = page(raw, 1);
    let rev = chats["rev"].as_i64().expect("a revision");
    assert!(rev > 0);
    let list = chats["chats"].as_array().expect("chats");
    assert_eq!(list.len(), 1);
    assert_eq!(list[0]["person"]["jid"], ANA);
    assert_eq!(list[0]["folder"], 1);
    assert_eq!(list[0]["preview"]["text"], "hello");
    assert_eq!(list[0]["preview"]["kind"], 1);
    assert_eq!(list[0]["preview"]["sender"]["jid"], ANA);
    let archived = page(raw, 2);
    assert_eq!(archived["chats"][0]["person"]["jid"], BEN);
    // C3c: one chat by its ID, archived too, whether or not the list read it.
    let ben = archived["chats"][0]["id"].as_i64().expect("an id");
    let one = ask(|request| unsafe { pe_chat(raw, ben, request) });
    assert_eq!(one["chats"].as_array().map(Vec::len), Some(1));
    assert_eq!(one["chats"][0]["person"]["jid"], BEN);
    assert_eq!(one["chats"][0]["folder"], 2, "it says it is archived");
    let none = ask(|request| unsafe { pe_chat(raw, 999_999, request) });
    assert_eq!(none["chats"], Value::Array(Vec::new()), "no such chat: none");
    let unread = ask(|request| unsafe { pe_unread(raw, request) });
    let in_archive = (unread["archived"].as_i64(), unread["archivedUnread"].as_i64());
    assert_eq!(in_archive, (Some(1), Some(1)), "one archived chat, with Ben's unread message");

    // The next page starts after the last row: there is none.
    let last = &list[0];
    let (pinned, at, id) = (last["pinnedTsMs"].as_i64(), last["lastTsMs"].as_i64(), last["id"].as_i64());
    let (pinned, at, id) = (pinned.expect("pin"), at.expect("time"), id.expect("id"));
    let next = ask(|request| unsafe { pe_chat_page(raw, 1, 1, pinned, at, id, 50, request) });
    assert_eq!(next["chats"], Value::Array(Vec::new()));

    engine.runtime.block_on(play(&ingest, &[message(ANA, ANA, "A2", 30, text("again")), archive(BEN, false, 31)]));
    let changes = ask(|request| unsafe { pe_changes(raw, rev, request) });
    assert!(changes["rev"].as_i64().expect("newer") > rev);
    let changed: Vec<&Value> = changes["chats"].as_array().expect("chats").iter().collect();
    assert_eq!(changed.len(), 2, "both chats changed");
    let ana = changed.iter().find(|chat| chat["person"]["jid"] == ANA).expect("Ana");
    assert_eq!(ana["preview"]["text"], "again");
    let ben = changed.iter().find(|chat| chat["person"]["jid"] == BEN).expect("Ben");
    assert_eq!(ben["folder"], 1, "out of the archive");
    assert_eq!(changes["historyWaiting"], 0);
    let nothing = ask(|request| unsafe { pe_changes(raw, changes["rev"].as_i64().expect("rev"), request) });
    assert_eq!(nothing["chats"], Value::Array(Vec::new()));

    let unread = ask(|request| unsafe { pe_unread(raw, request) });
    assert_eq!((unread["chats"].as_i64(), unread["messages"].as_i64()), (Some(2), Some(3)));
    assert_eq!((unread["archived"].as_i64(), unread["archivedUnread"].as_i64()), (Some(0), Some(0)));
    assert_eq!(unsafe { pe_reconnect_now(raw) }, WA_OK);

    assert_eq!(unsafe { pe_forget(raw, path.as_ptr(), 1) }, WA_ERR_BUSY, "not while it runs");

    let chat = ana["id"].as_i64().expect("id");
    open_a_chat(engine, raw, chat);

    assert_eq!(ask(|request| unsafe { pe_shut_down(raw, request) }), Value::Null);
    assert_eq!(unsafe { pe_unread(raw, 1) }, WA_ERR_NO_CLIENT, "stopped");
    assert_eq!(unsafe { pe_open_chat(raw, chat, 40, 1) }, WA_ERR_NO_CLIENT, "stopped");
    assert_eq!(unsafe { pe_mark_read(raw, chat, 0, 0, 1) }, WA_ERR_NO_CLIENT, "stopped");

    // The phone removed this device: its files go, and only they.
    let other = folder.0.join("notes.txt");
    std::fs::write(&other, "made up").expect("a file of somebody else");
    assert_eq!(ask(|request| unsafe { pe_forget(raw, path.as_ptr(), request) }), Value::Null);
    let left: Vec<_> = std::fs::read_dir(&folder.0).expect("folder").map(|entry| entry.expect("entry").file_name()).collect();
    assert_eq!(left, ["notes.txt"]);
    unsafe { pe_destroy(raw) };
}

/// Ana's chat holds A1 and A2: open it, page back, follow changes and mark it read.
fn open_a_chat(engine: &Engine, raw: *mut c_void, chat: i64) {
    let ingest = engine.slot.lock_or_recover().running().expect("running").session.ingest().clone();
    let opened = ask(|request| unsafe { pe_open_chat(raw, chat, 1, request) });
    let rev = opened["rev"].as_i64().expect("rev");
    assert_eq!((&opened["unread"], &opened["more"], &opened["movedTo"]), (&2.into(), &true.into(), &Value::Null));
    assert_eq!((&opened["read"]["tsMs"], &opened["members"]), (&0.into(), &Value::Array(Vec::new())));
    let newest = &opened["messages"][0];
    assert_eq!((&newest["waId"], &newest["text"], &newest["sender"]["jid"]), (&"A2".into(), &"again".into(), &ANA.into()));
    let (at, id) = (newest["tsMs"].as_i64().expect("time"), newest["id"].as_i64().expect("id"));
    let older = ask(|request| unsafe { pe_message_page(raw, chat, 1, at, id, 40, request) });
    assert_eq!((&older["messages"][0]["waId"], &older["more"]), (&"A1".into(), &false.into()));
    let again = ask(|request| unsafe { pe_message_page(raw, chat, 2, at, id, 40, request) });
    assert_eq!(again["messages"].as_array().map(Vec::len), Some(1));
    let none = ask(|request| unsafe { pe_thumbnail(raw, id, request) });
    assert_eq!(none["data"], Value::Null);

    engine.runtime.block_on(play(&ingest, &[message(ANA, ANA, "A3", 40, text("new")), contact(ANA, "Ana", None)]));
    let changes = ask(|request| unsafe { pe_message_changes(raw, chat, at, id, rev, request) });
    assert!(changes["rev"].as_i64().expect("rev") > rev);
    assert_eq!((&changes["messages"][0]["waId"], &changes["count"]), (&"A3".into(), &2.into()));
    assert_eq!((&changes["gone"], &changes["movedTo"]), (&Value::Array(Vec::new()), &Value::Null));
    let sender = changes["messages"][0]["sender"].clone();
    assert_eq!((&sender["name"], &sender["firstName"]), (&"Ana".into(), &"Ana".into()));
    assert_eq!(changes["people"], Value::Array(vec![sender["id"].clone()]));

    let a3 = &changes["messages"][0];
    let (at, id) = (a3["tsMs"].as_i64().expect("time"), a3["id"].as_i64().expect("id"));
    assert_eq!(ask(|request| unsafe { pe_mark_read(raw, chat, at, id, request) })["marked"], true);
    assert_eq!(ask(|request| unsafe { pe_mark_read(raw, chat, at, id, request) })["marked"], false, "already");
    let opened = ask(|request| unsafe { pe_open_chat(raw, chat, 40, request) });
    assert_eq!((&opened["unread"], &opened["read"]["id"]), (&0.into(), &id.into()));
    let missing = ask(|request| unsafe { pe_open_chat(raw, i64::MAX, 40, request) });
    assert_eq!(missing, Value::Null, "no such chat");
}

#[test]
fn a_notice_names_people_and_a_thumbnail_comes_as_base64() {
    let named = rows_of_notice();
    assert_eq!(named["details"]["type"], "add");
    let people = named["named"].as_array().expect("people");
    assert_eq!((people.len(), &people[1]["name"]), (2, &"Ben Ito".into()));
    let thumbnail: Value = serde_json::from_str(&message_rows::thumbnail(Some(&[1, 2, 3]))).expect("JSON");
    assert_eq!(thumbnail["data"], "AQID");
}

/// A group notice as the app gets it: Ana added the user and Ben.
fn rows_of_notice() -> Value {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
    runtime.block_on(async {
        let (_folder, ingest) = crate::engine::ingest::tests::start("ffi-notice-store").await;
        play(&ingest, &[contact(BEN, "Ben Ito", None), joins("N1", &[ME_PN, BEN], 10)]).await;
        let page = ingest.store().read(|c| {
            let chat = crate::engine::testing::number(c, "SELECT chat_id FROM chat WHERE kind = 1")?;
            let page = crate::engine::query::messages::page(c, chat, crate::engine::query::messages::Part::Newest, 10)?;
            let named = crate::engine::query::mentions::named(c, &page.messages)?;
            Ok(message_rows::page(0, &page, &named))
        });
        let page: Value = serde_json::from_str(&page.await.expect("read")).expect("JSON");
        assert_eq!(page["messages"].as_array().map(Vec::len), Some(1), "{page}");
        page["messages"][0].clone()
    })
}

#[test]
fn the_status_says_what_the_app_shows() {
    let json = |status: Status| serde_json::from_str::<Value>(&rows::status(&status)).expect("JSON");
    let linking = json(Status { phase: Phase::Linking { code: "made-up".into(), valid: Duration::from_secs(60) }, catching_up: 0 });
    assert_eq!(linking["type"], "engineStatus");
    assert_eq!((&linking["phase"], &linking["code"], &linking["validMs"]), (&"linking".into(), &"made-up".into(), &60_000.into()));
    let catching_up = json(Status { phase: Phase::Connected, catching_up: 240 });
    assert_eq!((&catching_up["phase"], &catching_up["catchingUp"]), (&"connected".into(), &240.into()));
    let banned = json(Status { phase: Phase::Ended(End::Banned(Duration::from_secs(3))), catching_up: 0 });
    assert_eq!((&banned["end"], &banned["bannedForMs"]), (&"banned".into(), &3000.into()));
    let why = Logout { code: 516, on_connect: false, device_removed: true };
    let removed = json(Status { phase: Phase::Ended(End::LoggedOut(why)), catching_up: 0 });
    assert_eq!((&removed["phase"], &removed["end"]), (&"ended".into(), &"loggedOut".into()));
    assert_eq!((&removed["logoutCode"], &removed["onConnect"], &removed["deviceRemoved"]), (&516.into(), &false.into(), &true.into()));
    let rev: Value = serde_json::from_str(&rows::committed(7)).expect("JSON");
    assert_eq!((&rev["type"], &rev["rev"]), (&"engineRev".into(), &7.into()));
}

/// C4 item 5: a group message's mention names the person and their chat; a number in its words that
/// the core has a chat with comes with that chat, one it doesn't know doesn't; "@all" says so in its
/// details. Made-up people and reserved numbers (SEC-REL-03).
#[test]
fn mentions_and_known_numbers_go_with_a_message() {
    use whatsapp_rust::buffa::MessageField;
    use whatsapp_rust::waproto::whatsapp as wa;
    const CARL: &str = "4930123456@s.whatsapp.net";
    const GROUP: &str = "120363000000000001@g.us";
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
    let row = runtime.block_on(async {
        let (_folder, ingest) = crate::engine::ingest::tests::start("ffi-mentions").await;
        let words = "@492222 and @all: call +49 30 123456 or +49 30 999999";
        let mentioning = wa::Message {
            extended_text_message: MessageField::some(wa::message::ExtendedTextMessage {
                text: Some(words.into()),
                context_info: MessageField::some(wa::ContextInfo {
                    mentioned_jid: vec![BEN.into()],
                    non_jid_mentions: Some(1),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        play(&ingest, &[contact(BEN, "Ben Ito", None), message(BEN, BEN, "B1", 5, text("hi")), message(CARL, CARL, "C1", 6, text("hello"))]).await;
        play(&ingest, &[message(GROUP, ANA, "G1", 10, mentioning)]).await;
        let page = ingest.store().read(|c| {
            let chat = crate::engine::testing::number(c, "SELECT chat_id FROM chat WHERE kind = 1")?;
            let page = crate::engine::query::messages::page(c, chat, crate::engine::query::messages::Part::Newest, 10)?;
            let named = crate::engine::query::mentions::named(c, &page.messages)?;
            let ben = crate::engine::testing::number(c, "SELECT c.chat_id FROM chat AS c JOIN person AS p ON p.person_id = c.person_id WHERE p.pn = '492222@s.whatsapp.net'")?;
            let carl = crate::engine::testing::number(c, "SELECT c.chat_id FROM chat AS c JOIN person AS p ON p.person_id = c.person_id WHERE p.pn = '4930123456@s.whatsapp.net'")?;
            Ok((message_rows::page(0, &page, &named), ben, carl))
        });
        page.await.expect("read")
    });
    let (page, ben, carl) = row;
    let page: Value = serde_json::from_str(&page).expect("JSON");
    let message = &page["messages"][0];
    assert_eq!(message["mentioned"]["492222"]["person"]["name"], "Ben Ito", "{message}");
    assert_eq!(message["mentioned"]["492222"]["chat"], ben);
    assert_eq!(message["numbers"]["4930123456"], carl);
    assert!(message["numbers"].get("4930999999").is_none(), "not a number the core knows");
    assert_eq!(message["details"]["everyone"], true);
    assert_eq!(message["details"]["mentions"][0], BEN);
}
