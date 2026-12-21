//! The `pe_` exports, without WhatsApp: the network leads nowhere and the data is made up
//! (SEC-REL-03).

use super::*;
use crate::engine::ingest::tests::{ANA, BEN, archive, message, play, text};
use crate::engine::session::tests::{Nowhere, nowhere};
use crate::engine::session::{End, Phase, Status};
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
        // Not started yet.
        assert_eq!(pe_chat_page(engine, 1, 0, 0, 0, 0, 50, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_changes(engine, 0, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_unread(engine, 1), WA_ERR_NO_CLIENT);
        assert_eq!(pe_reconnect_now(engine), WA_ERR_NO_CLIENT);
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

    assert_eq!(ask(|request| unsafe { pe_shut_down(raw, request) }), Value::Null);
    assert_eq!(unsafe { pe_unread(raw, 1) }, WA_ERR_NO_CLIENT, "stopped");

    // The phone removed this device: its files go, and only they.
    let other = folder.0.join("notes.txt");
    std::fs::write(&other, "made up").expect("a file of somebody else");
    assert_eq!(ask(|request| unsafe { pe_forget(raw, path.as_ptr(), request) }), Value::Null);
    let left: Vec<_> = std::fs::read_dir(&folder.0).expect("folder").map(|entry| entry.expect("entry").file_name()).collect();
    assert_eq!(left, ["notes.txt"]);
    unsafe { pe_destroy(raw) };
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
    let removed = json(Status { phase: Phase::Ended(End::LoggedOut), catching_up: 0 });
    assert_eq!((&removed["phase"], &removed["end"]), (&"ended".into(), &"loggedOut".into()));
    let rev: Value = serde_json::from_str(&rows::committed(7)).expect("JSON");
    assert_eq!((&rev["type"], &rev["rev"]), (&"engineRev".into(), &7.into()));
}
