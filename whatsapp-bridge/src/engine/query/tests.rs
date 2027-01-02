//! Reading what the ingest stored. The people and messages are made up (SEC-REL-03).

use super::chats::{self, Chat, Folder};
use super::messages::{self, Message, Part, Place};
use crate::engine::ingest::Ingest;
use crate::engine::ingest::tests::{
    ANA, ANA_LID, BEN, GROUP, ME_PN, Step, a_day, archive, clear, contact, delete, delete_chat, delete_for_me, edit, joins, mark_read,
    message, mute, one, pin, play, reaction, receipt, shuffled, start, text,
};
use crate::engine::store::sql::sql;
use crate::engine::store::StoreError;
use diesel::QueryableByName;
use diesel::prelude::*;
use diesel::sql_types::Text;
use std::collections::BTreeMap;
use whatsapp_rust::types::presence::ReceiptType;

async fn read<T: Send + 'static>(
    ingest: &Ingest,
    work: impl FnOnce(&mut SqliteConnection) -> Result<T, StoreError> + Send + 'static,
) -> T {
    ingest.store().read(work).await.expect("read")
}

async fn folder(ingest: &Ingest, folder: Folder) -> Vec<Chat> {
    read(ingest, move |c| chats::page(c, folder, None, 500)).await
}

async fn newest(ingest: &Ingest, chat: i64) -> Vec<Message> {
    read(ingest, move |c| messages::page(c, chat, Part::Newest, 500)).await.messages
}

/// The unread chats and messages, 1000 seconds after 1970.
async fn unread(ingest: &Ingest) -> (i64, i64) {
    let total = read(ingest, |c| chats::unread(c, 1_000_000)).await;
    (total.chats, total.messages)
}

/// What to call a chat in a test: its ID or that of the person.
fn who(chat: &Chat) -> &str {
    chat.jid.as_deref().or(chat.person.as_ref().and_then(|person| person.jid.as_deref())).expect("an ID")
}

fn names(chats: &[Chat]) -> Vec<&str> {
    chats.iter().map(who).collect()
}

/// The app as it is planned: it reads everything once, and then only what `changes` names.
struct App {
    rev: i64,
    chats: BTreeMap<i64, Chat>,
    open: BTreeMap<i64, Vec<Message>>,
}

impl App {
    async fn start(ingest: &Ingest) -> Self {
        let mut app =
            Self { rev: read(ingest, chats::rev).await, chats: BTreeMap::new(), open: BTreeMap::new() };
        for place in [Folder::Chats, Folder::Archived, Folder::Locked] {
            app.chats.extend(folder(ingest, place).await.into_iter().map(|chat| (chat.id, chat)));
        }
        for &chat in app.chats.keys() {
            app.open.insert(chat, newest(ingest, chat).await);
        }
        app
    }

    async fn update(&mut self, ingest: &Ingest) {
        let rev = self.rev;
        let changes = read(ingest, move |c| chats::changes(c, rev)).await;
        self.rev = changes.rev;
        for (gone, _) in changes.merged {
            self.chats.remove(&gone);
            self.open.remove(&gone);
        }
        let shows = |messages: &[Message]| {
            messages.iter().any(|message| {
                let quoted = message.quote.iter().filter_map(|quote| quote.sender.as_ref());
                let reacted = message.reactions.iter().map(|reaction| &reaction.sender);
                [&message.sender].into_iter().chain(quoted).chain(reacted).any(|one| changes.people.contains(&one.id))
            })
        };
        let mut read_again: Vec<i64> =
            self.open.iter().filter(|(_, messages)| shows(messages)).map(|(&chat, _)| chat).collect();
        for chat in changes.chats {
            if chat.folder == 0 {
                self.chats.remove(&chat.id);
                self.open.remove(&chat.id);
                read_again.retain(|&id| id != chat.id);
            } else {
                read_again.push(chat.id);
                self.chats.insert(chat.id, chat);
            }
        }
        for chat in read_again {
            self.open.insert(chat, newest(ingest, chat).await);
        }
    }
}

#[tokio::test]
async fn an_app_that_reads_only_changes_shows_the_same_as_a_new_one() {
    for round in 0..60 {
        let mut steps = a_day();
        // Things that move a chat between folders, rename people and take messages away.
        steps.extend([
            archive(BEN, true, 400),
            contact(BEN, "Ben", None),
            joins("N1", &[ME_PN, ANA, BEN], 290),
            mark_read(ANA, true, 160, 401),
            mute(GROUP, -1, 402),
            clear(GROUP, 301, true, 403),
            delete_chat(BEN, 200, 404),
            message(BEN, BEN, "B9", 500, text("back again")),
        ]);
        let steps = if round == 0 { steps } else { shuffled(steps, round) };
        let (_folder, ingest) = start(&format!("changes-{round}")).await;
        let mut app = App::start(&ingest).await;
        for some in steps.chunks(1 + round as usize % 3) {
            play(&ingest, some).await;
            app.update(&ingest).await;
            let fresh = App::start(&ingest).await;
            assert_eq!(app.rev, fresh.rev);
            assert_eq!(app.chats, fresh.chats, "round {round}");
            for (chat, messages) in &fresh.open {
                assert_eq!(app.open.get(chat), Some(messages), "round {round}");
            }
            assert_eq!(app.open.len(), fresh.open.len());
        }
        assert_eq!(app.chats.len(), 3);
    }
}

#[tokio::test]
async fn the_chat_list_has_only_what_there_is_to_show() {
    let (_folder, ingest) = start("folders").await;
    const PINNED: &str = "493333@s.whatsapp.net";
    const ARCHIVED: &str = "494444@s.whatsapp.net";
    const CLEARED: &str = "495555@s.whatsapp.net";
    const DELETED: &str = "496666@s.whatsapp.net";
    const EMPTY: &str = "498888@s.whatsapp.net";
    const NOBODY: &str = "497777@s.whatsapp.net";
    let mut steps = vec![
        message(ANA, ANA, "A1", 10, text("hello")),
        message(BEN, BEN, "B1", 20, text("newer")),
        // A new group, with nothing but the notice that the user was added.
        joins("N1", &[ME_PN, ANA], 15),
        pin(PINNED, true, 5),
        message(ARCHIVED, ARCHIVED, "C1", 30, text("away")),
        archive(ARCHIVED, true, 31),
        message(CLEARED, CLEARED, "D1", 12, text("old")),
        clear(CLEARED, 12, true, 13),
        message(DELETED, DELETED, "E1", 12, text("old")),
        delete_chat(DELETED, 12, 13),
        archive(EMPTY, true, 14),
        mark_read(NOBODY, true, 0, 14),
    ];
    for round in 0..10 {
        let (_folder, ingest) = start(&format!("folders-{round}")).await;
        play(&ingest, &steps).await;
        assert_eq!(names(&folder(&ingest, Folder::Chats).await), [PINNED, BEN, GROUP, ANA, CLEARED], "round {round}");
        assert_eq!(names(&folder(&ingest, Folder::Archived).await), [ARCHIVED, EMPTY]);
        steps = shuffled(steps, round + 1);
    }

    play(&ingest, &steps).await;
    assert_eq!(unread(&ingest).await, (2, 2), "not the archived one, and not the one that isn't shown");
    play(&ingest, &[mute(ANA, 1_000_001, 40)]).await;
    assert_eq!(unread(&ingest).await, (1, 1));
    play(&ingest, &[mute(ANA, 1_000_000, 41), mute(BEN, -1, 41)]).await;
    assert_eq!(unread(&ingest).await, (1, 1), "over for Ana, for good for Ben");
    play(&ingest, &[mark_read(ANA, true, 10, 42), mark_read(ANA, false, 10, 43)]).await;
    assert_eq!(unread(&ingest).await, (1, 0), "marked as unread");
    play(&ingest, &[message(DELETED, DELETED, "E2", 50, text("new"))]).await;
    assert_eq!(names(&folder(&ingest, Folder::Chats).await)[..2], [PINNED, DELETED], "back with a new message");
}

#[tokio::test]
async fn chats_and_messages_come_in_pages_without_gaps_or_repeats() {
    let (_folder, ingest) = start("pages").await;
    // Three to a second, so that the pages end between messages of the same time.
    let many = |chat: &str, count: i64| -> Vec<Step> {
        (0..count).map(|n| message(chat, chat, &format!("{chat}{n}"), 100 + n / 3, text(&n.to_string()))).collect()
    };
    play(&ingest, &many(ANA, 100)).await;
    for n in 0..70 {
        play(&ingest, &many(&format!("49{n:04}@s.whatsapp.net"), 1 + n % 4)).await;
    }

    let (mut all, mut after) = (Vec::new(), None);
    loop {
        let page = read(&ingest, move |c| chats::page(c, Folder::Chats, after, 9)).await;
        let Some(last) = page.last() else { break };
        after = Some(last.into());
        all.extend(page);
    }
    assert_eq!(all, folder(&ingest, Folder::Chats).await);
    assert_eq!(all.len(), 71);

    let chat = all.iter().find(|chat| who(chat) == ANA).expect("Ana's chat").id;
    let expected = newest(&ingest, chat).await;
    let mut shown = Vec::new();
    let mut part = Part::Newest;
    loop {
        let page = read(&ingest, move |c| messages::page(c, chat, part, 7)).await;
        let first = page.messages.first().expect("not empty").into();
        shown.splice(0..0, page.messages);
        if !page.more {
            break;
        }
        // Something new at the other end doesn't move the pages.
        if shown.len() == 14 {
            play(&ingest, &[message(ANA, ANA, "LATE", 900, text("new"))]).await;
        }
        part = Part::Before(first);
    }
    assert_eq!(shown, expected);
    assert_eq!(shown.iter().map(|message| message.row.text.clone()).collect::<Vec<_>>(),
        (0..100).map(|n: i32| Some(n.to_string())).collect::<Vec<_>>());

    // Read again from a message on: that one is first, and the new one is there.
    let from = Place::from(&shown[98]);
    let again = read(&ingest, move |c| messages::page(c, chat, Part::From(from), 3)).await;
    assert_eq!((&again.messages[..2], again.more), (&shown[98..], false));
    assert_eq!(again.messages[2].row.wa_id, "LATE");
    assert!(read(&ingest, move |c| messages::page(c, chat, Part::From(from), 2)).await.more);
}

#[tokio::test]
async fn a_message_has_everything_its_bubble_shows() {
    let (_folder, ingest) = start("bubble").await;
    play(&ingest, &a_day()).await;
    let chats = folder(&ingest, Folder::Chats).await;
    let find = |jid: &str| chats.iter().find(|chat| who(chat) == jid).expect("the chat").clone();

    let ana = find(ANA);
    let person = ana.person.clone().expect("Ana");
    assert_eq!((person.name.as_deref(), person.saved), (Some("Ana from work"), true));
    let preview = ana.preview.expect("a preview");
    assert_eq!((preview.text.as_deref(), preview.sender.id, preview.ack), (Some("last"), person.id, 0));
    let shown = newest(&ingest, ana.id).await;
    let ids: Vec<_> = shown.iter().map(|message| message.row.wa_id.as_str()).collect();
    assert_eq!(ids, ["A1", "A2", "M1", "A3", "A4", "A6"], "without the one that was deleted for me");
    let photo = &shown[3];
    assert_eq!((photo.row.caption.as_deref(), photo.row.has_thumbnail), (Some("look here"), true));
    assert!(photo.media.as_ref().is_some_and(|media| media.hd && media.state == 0));
    assert!(shown[4].row.revoked && shown[4].row.text.is_none() && shown[4].media.is_none());
    assert_eq!(shown[2].sender.id, 0);
    let id = photo.row.id;
    assert_eq!(read(&ingest, move |c| messages::thumbnail(c, id)).await, Some(vec![1, 2, 3]));

    let group = find(GROUP);
    let shown = newest(&ingest, group.id).await;
    let reaction = &shown[0].reactions[0];
    assert_eq!((reaction.emoji.as_str(), reaction.sender.jid.as_deref()), ("🎉", Some(BEN)));
    let (chat, sender) = (group.id, shown[0].sender.id);
    let found = read(&ingest, move |c| messages::by_key(c, chat, sender, "G1")).await;
    assert_eq!(found.as_ref(), Some(&shown[0]));
    let missing = read(&ingest, move |c| messages::by_key(c, chat, 0, "G1")).await;
    assert!(missing.is_none(), "another sender's message");
}

/// A business message's title, footer and buttons come with its page, read from its kept `raw` (plan-09 C4 item 3).
#[tokio::test]
async fn a_business_message_brings_its_buttons() {
    use whatsapp_rust::buffa::MessageField;
    use whatsapp_rust::waproto::whatsapp as wa;
    let buttons = wa::message::ButtonsMessage {
        content_text: Some("Is this your order?".into()),
        footer_text: Some("A made-up shop".into()),
        buttons: vec![wa::message::buttons_message::Button {
            button_text: MessageField::some(wa::message::buttons_message::button::ButtonText { display_text: Some("Yes".into()) }),
            ..Default::default()
        }],
        ..Default::default()
    };
    let business = wa::Message { buttons_message: MessageField::some(buttons), ..Default::default() };
    let (_folder, ingest) = start("business").await;
    play(&ingest, &[message(ANA, ANA, "B1", 100, business), message(ANA, ANA, "B2", 110, text("plain"))]).await;
    let ana = folder(&ingest, Folder::Chats).await.into_iter().find(|chat| who(chat) == ANA).expect("the chat");

    let shown = newest(&ingest, ana.id).await;

    assert_eq!(shown[0].row.text.as_deref(), Some("Is this your order?"));
    let template = shown[0].template.as_ref().expect("its template");
    assert_eq!(template["footer"], "A made-up shop");
    assert_eq!(template["buttons"][0]["text"], "Yes");
    assert!(shown[1].template.is_none(), "a plain text has none");
}

/// A reaction newer than the chat's last message shows in its row: the user's own, or one to the
/// user's message, not one between others (plan-09 C4 item 4).
#[tokio::test]
async fn a_new_reaction_shows_in_the_chat_list() {
    // A key's `from_me` is the reacting person's: "not mine" is the other one's message.
    let (_folder, ingest) = start("reaction-preview").await;
    let row = |chats: Vec<Chat>, jid: &str| {
        let chat = chats.into_iter().find(|chat| who(chat) == jid).expect("the chat");
        chat.preview.and_then(|preview| preview.reaction).map(|json| serde_json::from_str::<serde_json::Value>(&json).expect("json"))
    };
    play(&ingest, &[message(ANA, ANA, "A1", 100, text("hello")), message(ANA, ME_PN, "M1", 110, text("hi"))]).await;
    assert_eq!(row(folder(&ingest, Folder::Chats).await, ANA), None, "no reaction yet");

    play(&ingest, &[message(ANA, ME_PN, "R1", 120, reaction("A1", false, None, "👍", 120))]).await;
    let mine = row(folder(&ingest, Folder::Chats).await, ANA).expect("the user's own");
    assert_eq!((mine["emoji"].as_str(), mine["byMe"].as_bool(), mine["text"].as_str()), (Some("👍"), Some(true), Some("hello")));

    play(&ingest, &[message(ANA, ANA, "R2", 130, reaction("M1", false, None, "❤", 130))]).await;
    let theirs = row(folder(&ingest, Folder::Chats).await, ANA).expect("Ana's, to the user's message");
    assert_eq!((theirs["emoji"].as_str(), theirs["byMe"].as_bool(), theirs["text"].as_str()), (Some("❤"), Some(false), Some("hi")));

    play(&ingest, &[message(ANA, ANA, "A2", 140, text("later"))]).await;
    assert_eq!(row(folder(&ingest, Folder::Chats).await, ANA), None, "a newer message shows instead");

    play(&ingest, &[message(ANA, ANA, "R3", 150, reaction("A2", true, None, "😂", 150))]).await;
    assert_eq!(row(folder(&ingest, Folder::Chats).await, ANA), None, "Ana's to her own message doesn't show");
}

/// d17 test: a reaction line showed a mention as digits, and the emoji was cut off after a long name,
/// where the phone had the first name, the emoji and "@" with the name. The words reacted to name whom
/// they mention, also after an edit added the mention, and the one who reacted has the short name a
/// group's line gives a sender.
#[tokio::test]
async fn a_reaction_line_names_the_mentions_of_an_edited_message() {
    use whatsapp_rust::buffa::MessageField;
    use whatsapp_rust::waproto::whatsapp as wa;
    let (_folder, ingest) = start("reaction-mentions").await;
    let mentioning = wa::Message {
        extended_text_message: MessageField::some(wa::message::ExtendedTextMessage {
            text: Some("@492222 see this".into()),
            context_info: MessageField::some(wa::ContextInfo { mentioned_jid: vec![BEN.into()], ..Default::default() }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let edited = wa::Message {
        protocol_message: MessageField::some(wa::message::ProtocolMessage {
            r#type: Some(wa::message::protocol_message::Type::MESSAGE_EDIT),
            key: MessageField::some(wa::MessageKey { id: Some("G1".into()), from_me: Some(true), ..Default::default() }),
            edited_message: MessageField::some(mentioning),
            ..Default::default()
        }),
        ..Default::default()
    };
    play(&ingest, &[contact(BEN, "Ben Ito", None), message(GROUP, ME_PN, "G1", 300, text("see this"))]).await;
    play(&ingest, &[message(GROUP, ME_PN, "E1", 305, edited)]).await;
    play(&ingest, &[message(GROUP, BEN, "R1", 310, reaction("G1", false, Some(ME_PN), "👍", 310))]).await;

    let chats = folder(&ingest, Folder::Chats).await;
    let group = chats.into_iter().find(|chat| who(chat) == GROUP).expect("the group");
    let line: serde_json::Value = serde_json::from_str(&group.preview.and_then(|preview| preview.reaction).expect("Ben's reaction")).expect("json");
    assert_eq!((line["name"].as_str(), line["text"].as_str()), (Some("Ben"), Some("@492222 see this")), "{line}");
    // The first name, as the line of a message names whom it mentions (`mentions_sql`).
    assert_eq!(line["mentions"]["492222"], "Ben", "{line}");

    let details: Option<String> = read(&ingest, |c| {
        crate::engine::store::sql::row!(c, diesel::sql_types::Nullable<Text>, "SELECT details FROM message WHERE wa_id = 'G1'")
    })
    .await
    .flatten();
    let details: serde_json::Value = serde_json::from_str(&details.expect("details")).expect("json");
    assert_eq!(details["mentions"][0], BEN, "the edit's mention is the message's");
}

/// A place in the list and in a reaction line: its name, else its address, else nothing, which the
/// app shows as "Location" (C4 retest 2: the phone names the place).
#[tokio::test]
async fn a_place_is_named_in_the_chat_list() {
    use whatsapp_rust::buffa::MessageField;
    use whatsapp_rust::waproto::whatsapp as wa;
    let place = |name: Option<&str>, address: Option<&str>| wa::Message {
        location_message: MessageField::some(wa::message::LocationMessage {
            degrees_latitude: Some(52.5),
            degrees_longitude: Some(13.4),
            name: name.map(Into::into),
            address: address.map(Into::into),
            ..Default::default()
        }),
        ..Default::default()
    };
    let (_folder, ingest) = start("place-words").await;
    let shown = |chats: Vec<Chat>| chats.into_iter().next().and_then(|chat| chat.preview).expect("a preview");
    play(&ingest, &[message(ANA, ANA, "L1", 100, place(Some("A made-up cafe"), Some("1 Made-up Road")))]).await;
    assert_eq!(shown(folder(&ingest, Folder::Chats).await).text.as_deref(), Some("A made-up cafe"));
    play(&ingest, &[message(ANA, ANA, "L2", 110, place(None, Some("1 Made-up Road")))]).await;
    assert_eq!(shown(folder(&ingest, Folder::Chats).await).text.as_deref(), Some("1 Made-up Road"));
    play(&ingest, &[message(ANA, ANA, "L3", 120, place(None, None))]).await;
    assert_eq!(shown(folder(&ingest, Folder::Chats).await).text, None, "the app says \"Location\"");

    play(&ingest, &[message(ANA, ME_PN, "R1", 130, reaction("L2", false, None, "👍", 130))]).await;
    let line = shown(folder(&ingest, Folder::Chats).await).reaction.expect("the user's reaction");
    let line: serde_json::Value = serde_json::from_str(&line).expect("json");
    assert_eq!((line["kind"].as_i64(), line["text"].as_str()), (Some(10), Some("1 Made-up Road")));
}

#[tokio::test]
async fn a_chat_that_became_part_of_another_is_still_found() {
    let (_folder, ingest) = start("merged").await;
    play(&ingest, &[message(ANA, ANA, "A1", 10, text("by number"))]).await;
    play(&ingest, &[message(ANA_LID, ANA_LID, "A2", 20, text("by LID"))]).await;
    let before = folder(&ingest, Folder::Chats).await;
    assert_eq!(before.len(), 2);
    play(&ingest, &[contact(ANA, "Ana", Some(ANA_LID))]).await;
    let after = folder(&ingest, Folder::Chats).await;
    assert_eq!(after.len(), 1);
    for chat in before.into_iter().map(|chat| chat.id) {
        let found = read(&ingest, move |c| chats::by_id(c, chat)).await;
        assert_eq!(found.as_ref(), Some(&after[0]));
    }
    assert_eq!(newest(&ingest, after[0].id).await.len(), 2);
    assert_eq!(one(&ingest, "SELECT count(*) FROM merged_chat").await, 1);
    // A chat that is open when it goes: the app opens the other one.
    let gone = one(&ingest, "SELECT chat_id FROM merged_chat").await;
    let opening = read(&ingest, move |c| messages::opening(c, gone)).await.expect("found");
    let changes = read(&ingest, move |c| messages::changes(c, gone, Place { ts_ms: 0, id: 0 }, 0)).await;
    assert_eq!((opening.moved_to, changes.moved_to, changes.count), (Some(after[0].id), Some(after[0].id), 0));
}

/// Shows a person changed since: whatever shows them is read again.
fn shows_any(messages: &[Message], people: &[i64]) -> bool {
    messages.iter().any(|message| {
        let quoted = message.quote.iter().filter_map(|quote| quote.sender.as_ref());
        let reacted = message.reactions.iter().map(|reaction| &reaction.sender);
        [&message.sender].into_iter().chain(quoted).chain(reacted).any(|one| people.contains(&one.id))
    })
}

/// An open chat as the app keeps it (stage C2): a part from one message on, read once, then only
/// what `messages::changes` names.
#[tokio::test]
async fn an_open_chat_that_reads_only_changes_shows_the_same_as_a_new_one() {
    for round in 0..30 {
        let (_folder, ingest) = start(&format!("open-chat-{round}")).await;
        // Every fifth one is the user's.
        let many = (0..30).map(|n| message(ANA, if n % 5 == 0 { ME_PN } else { ANA }, &format!("A{n}"), 100 + n, text("hi")));
        play(&ingest, &many.collect::<Vec<_>>()).await;
        let chat = folder(&ingest, Folder::Chats).await[0].id;
        let mut rev = read(&ingest, chats::rev).await;
        let page = read(&ingest, move |c| messages::page(c, chat, Part::Newest, 10)).await;
        let from = Place::from(&page.messages[0]);
        let mut shown = page.messages;
        let steps = vec![
            message(ANA, ANA, "N1", 200, text("new")),
            message(ANA, ME_PN, "N2", 201, text("mine")),
            message(ANA, ME_PN, "E1", 202, edit("A25", "changed")),
            message(ANA, ME_PN, "E2", 202, edit("A5", "before the part")),
            delete_for_me(ANA, ANA, "A27", 203),
            message(ANA, ANA, "R1", 204, reaction("A25", false, None, "👍", 204)),
            receipt(ANA, ANA, &["A25"], ReceiptType::Read, 205),
            contact(ANA, "Ana Lima", None),
            message(ANA, ANA, "O1", 105, text("late, before the part")),
            message(BEN, BEN, "B1", 206, text("another chat")),
            clear(ANA, 121, true, 207),
        ];
        let steps = if round == 0 { steps } else { shuffled(steps, round) };
        let mut read_again = 0;
        for some in steps.chunks(1 + round as usize % 4) {
            play(&ingest, some).await;
            let since = rev;
            let changes = read(&ingest, move |c| messages::changes(c, chat, from, since)).await;
            assert!(changes.rev > rev && changes.moved_to.is_none());
            rev = changes.rev;
            shown.retain(|message| !changes.gone.contains(&message.row.id));
            for message in changes.messages {
                match shown.binary_search_by_key(&Place::from(&message), |shown| shown.into()) {
                    Ok(at) => shown[at] = message,
                    Err(at) => shown.insert(at, message),
                }
            }
            if shown.len() as i64 != changes.count || shows_any(&shown, &changes.people) {
                read_again += 1;
                shown = read(&ingest, move |c| messages::page(c, chat, Part::From(from), 500)).await.messages;
            }
            let fresh = read(&ingest, move |c| messages::page(c, chat, Part::From(from), 500)).await.messages;
            assert_eq!(shown, fresh, "round {round}");
        }
        let mut ids: Vec<_> = shown.iter().map(|message| message.row.wa_id.as_str()).collect();
        // An edit that comes after its message was cleared shows at its own time (the ingest's rule).
        ids.retain(|&id| id != "A5");
        assert_eq!(ids, ["A22", "A23", "A24", "A25", "A26", "A28", "A29", "N1", "N2"], "round {round}");
        assert!(read_again <= 2, "only for the new name and the cleared messages: {read_again}");
    }
}

#[tokio::test]
async fn a_chat_opens_with_where_it_was_read_and_who_is_in_it() {
    let (_folder, ingest) = start("opening").await;
    play(&ingest, &a_day()).await;
    play(&ingest, &[joins("N1", &[ME_PN, ANA, BEN], 290), contact(BEN, "Ben Ito", None)]).await;
    let chats = folder(&ingest, Folder::Chats).await;
    let find = |jid: &str| chats.iter().find(|chat| who(chat) == jid).expect("the chat").id;
    let (group, ana) = (find(GROUP), find(ANA));
    let members = |opening: messages::Opening| -> Vec<(Option<String>, Option<String>)> {
        opening.members.into_iter().map(|person| (person.name, person.first_name)).collect()
    };
    let opening = read(&ingest, move |c| messages::opening(c, group)).await.expect("opens");
    assert_eq!((opening.unread, opening.read, opening.moved_to), (2, Place { ts_ms: 0, id: 0 }, None));
    let first = |name: &str| (Some(name.to_owned()), name.split(' ').next().map(str::to_owned));
    assert_eq!(opening.members.last().map(|person| person.id), Some(0), "the user last, as the phone has it (C3a test)");
    let mut saved = members(opening);
    saved.pop();
    assert_eq!(saved, [first("Ana from work"), first("Ben Ito")], "saved names first");

    // The phone read Ana's chat up to A4: the line goes after it.
    let opening = read(&ingest, move |c| messages::opening(c, ana)).await.expect("opens");
    let a4 = newest(&ingest, ana).await.into_iter().find(|message| message.row.wa_id == "A4").expect("A4");
    assert_eq!((opening.unread, opening.read), (1, Place::from(&a4)));

    // A first name shows only beside a saved name: else the name is the one the person chose.
    ingest.write(|b| sql!(b.c, "UPDATE person SET saved_name = NULL, push_name = 'Ben' WHERE pn = ?", BEN)).await.expect("written");
    let opening = read(&ingest, move |c| messages::opening(c, group)).await.expect("opens");
    assert_eq!(members(opening)[1], (Some("Ben".to_owned()), None));
}

/// The message came under both IDs of its sender, and the copy that goes away was the preview.
#[tokio::test]
async fn a_group_keeps_its_preview_when_its_sender_becomes_one_person() {
    let (_folder, ingest) = start("merged-preview").await;
    play(&ingest, &[message(GROUP, ANA, "G1", 10, text("hello")), message(GROUP, ANA_LID, "G1", 10, text("hello"))]).await;
    let group = |chats: Vec<Chat>| chats.into_iter().find(|chat| chat.kind == 1).expect("the group");
    let before = group(folder(&ingest, Folder::Chats).await);
    assert_eq!(newest(&ingest, before.id).await.len(), 2);
    play(&ingest, &[contact(ANA, "Ana", Some(ANA_LID))]).await;
    let after = group(folder(&ingest, Folder::Chats).await);
    assert_eq!(newest(&ingest, after.id).await.len(), 1);
    assert_eq!(after.preview.and_then(|preview| preview.text).as_deref(), Some("hello"));
    assert_eq!(after.unread, 1);
}

#[derive(QueryableByName)]
struct Plan {
    #[diesel(sql_type = Text)]
    detail: String,
}

#[tokio::test]
async fn pages_come_from_their_index_without_sorting() {
    let (_folder, ingest) = start("query-plans").await;
    for (index, sql) in [
        ("chat_list", chats::page_sql()),
        ("chat_list", chats::UNREAD_SQL.to_owned()),
        ("chat_changes", chats::changed_sql()),
        ("person_changes", chats::CHANGED_PEOPLE_SQL.to_owned()),
        ("message_page", messages::page_sql(true)),
        ("message_page", messages::page_sql(false)),
        ("message_page", messages::changed_sql()),
        ("sqlite_autoindex_reaction_1", messages::reactions_sql()),
    ] {
        // A `?` without a value is NULL, which doesn't change the plan.
        let plan = read(&ingest, move |c| Ok(diesel::sql_query(format!("EXPLAIN QUERY PLAN {sql}")).load::<Plan>(c)?)).await;
        let steps: Vec<_> = plan.into_iter().map(|step| step.detail).filter(|step| !step.contains("VIRTUAL TABLE")).collect();
        let plan = steps.join("; ");
        let uses = plan.contains(index) || plan.contains("r USING PRIMARY KEY") && index.contains("reaction");
        assert!(uses && !plan.contains("SCAN") && !plan.contains("TEMP B-TREE"), "{index}: {plan}");
    }
}

/// The user's own name is the profile name, before what their own number is saved as (C3b retest 1).
#[tokio::test]
async fn the_users_own_name_is_the_profile_name() {
    use crate::engine::identity::{self, ME, Name};
    let (_folder, ingest) = start("query-own-name").await;
    let naming = |b: &mut crate::engine::batch::Batch| {
        identity::set_name(b, ME, Name::Saved, Some("@handle"))?;
        identity::set_name(b, ME, Name::Push, Some("Sam Lee"))?;
        let ana = identity::person(b, &crate::engine::identity::Ids::parse([Some(ANA)]))?.expect("Ana");
        identity::set_name(b, ana, Name::Saved, Some("Ana Saved"))?;
        identity::set_name(b, ana, Name::Push, Some("Ana Chosen"))
    };
    ingest.write(naming).await.expect("named");
    let sql = format!("SELECT {} FROM person AS p ORDER BY p.person_id", super::person("p.person_id", "p"));
    let people: Vec<super::Person> =
        read(&ingest, move |c| crate::engine::store::sql::rows::<super::PersonColumns, _>(c, &sql, &[])).await;
    let names: Vec<_> = people.iter().map(|person| person.name.as_deref()).collect();
    assert_eq!(names, [Some("Sam Lee"), Some("Ana Saved")], "the user: their profile name; others: the saved name first");
}

/// An album's photos and videos are counted for the list, as WhatsApp Web has it ("1 photo, 1 video",
/// C5 retest). A deleted one and another album's don't count; a photo of no album has no count.
#[tokio::test]
async fn an_album_is_counted_in_the_chat_list() {
    use whatsapp_rust::buffa::MessageField;
    use whatsapp_rust::waproto::whatsapp as wa;
    let item = |album: Option<&str>, video: bool| {
        let media = if video {
            wa::Message { video_message: MessageField::some(wa::message::VideoMessage { direct_path: Some("/v/made-up".into()), ..Default::default() }), ..Default::default() }
        } else {
            wa::Message { image_message: MessageField::some(wa::message::ImageMessage { direct_path: Some("/i/made-up".into()), ..Default::default() }), ..Default::default() }
        };
        let Some(album) = album else { return media };
        let association = wa::MessageAssociation {
            association_type: Some(wa::message_association::AssociationType::MEDIA_ALBUM),
            parent_message_key: MessageField::some(wa::MessageKey { id: Some(album.into()), from_me: Some(false), ..Default::default() }),
            ..Default::default()
        };
        wa::Message {
            associated_child_message: MessageField::some(wa::message::FutureProofMessage { message: MessageField::some(media) }),
            message_context_info: MessageField::some(wa::MessageContextInfo { message_association: MessageField::some(association), ..Default::default() }),
            ..Default::default()
        }
    };
    let (_folder, ingest) = start("album").await;
    let album = |chats: Vec<Chat>| {
        let preview = chats.into_iter().next().and_then(|chat| chat.preview).expect("a preview");
        preview.album.map(|json| serde_json::from_str::<serde_json::Value>(&json).expect("json")).map(|v| (v["photos"].as_i64(), v["videos"].as_i64()))
    };
    play(&ingest, &[message(ANA, ANA, "P0", 90, item(None, false))]).await;
    assert_eq!(album(folder(&ingest, Folder::Chats).await), None, "no album");
    play(&ingest, &[
        message(ANA, ANA, "OTHER1", 95, item(Some("ALB0"), false)),
        message(ANA, ANA, "A1", 100, item(Some("ALB1"), false)),
        message(ANA, ANA, "A2", 101, item(Some("ALB1"), false)),
        message(ANA, ANA, "A3", 102, item(Some("ALB1"), true)),
    ])
    .await;
    assert_eq!(album(folder(&ingest, Folder::Chats).await), Some((Some(2), Some(1))));
    play(&ingest, &[message(ANA, ANA, "DEL", 103, delete("A1", true, None))]).await;
    assert_eq!(album(folder(&ingest, Folder::Chats).await), Some((Some(1), Some(1))), "a deleted photo doesn't count");
}

/// A reaction to a whole grid shows in the chat's row as the phone has it, "You reacted 😮 to "6 photos""
/// (d10 test of 2026-12-29: its album's header has no time, so the list kept the last message; the grid
/// had 36 newer messages). The grid counts by its items' time, as any message within the newest 50; a
/// newer message shows instead.
#[tokio::test]
async fn a_reaction_to_a_grid_shows_in_the_chat_list() {
    use whatsapp_rust::buffa::MessageField;
    use whatsapp_rust::waproto::whatsapp as wa;
    let item = |video: bool| {
        let media = if video {
            wa::Message { video_message: MessageField::some(wa::message::VideoMessage { direct_path: Some("/v/made-up".into()), ..Default::default() }), ..Default::default() }
        } else {
            wa::Message { image_message: MessageField::some(wa::message::ImageMessage { direct_path: Some("/i/made-up".into()), ..Default::default() }), ..Default::default() }
        };
        let association = wa::MessageAssociation {
            association_type: Some(wa::message_association::AssociationType::MEDIA_ALBUM),
            parent_message_key: MessageField::some(wa::MessageKey { id: Some("ALB1".into()), from_me: Some(true), ..Default::default() }),
            ..Default::default()
        };
        wa::Message {
            associated_child_message: MessageField::some(wa::message::FutureProofMessage { message: MessageField::some(media) }),
            message_context_info: MessageField::some(wa::MessageContextInfo { message_association: MessageField::some(association), ..Default::default() }),
            ..Default::default()
        }
    };
    let (_folder, ingest) = start("reaction-grid").await;
    let line = |chats: Vec<Chat>| {
        let chat = chats.into_iter().find(|chat| who(chat) == ANA).expect("the chat");
        chat.preview.and_then(|preview| preview.reaction).map(|json| serde_json::from_str::<serde_json::Value>(&json).expect("json"))
    };
    play(&ingest, &[
        message(ANA, ME_PN, "A1", 100, item(false)),
        message(ANA, ME_PN, "A2", 101, item(false)),
        message(ANA, ME_PN, "A3", 102, item(true)),
    ])
    .await;
    // Messages after the grid, as in the test, all older than the reaction.
    let later: Vec<_> = (0..36).map(|i| message(ANA, ANA, &format!("T{i}"), 200 + i, text("made up"))).collect();
    play(&ingest, &later).await;
    play(&ingest, &[message(ANA, ME_PN, "R1", 300, reaction("ALB1", true, None, "😮", 300))]).await;
    let mine = line(folder(&ingest, Folder::Chats).await).expect("the user's reaction to the grid");
    assert_eq!((mine["emoji"].as_str(), mine["byMe"].as_bool(), mine["kind"].as_i64()), (Some("😮"), Some(true), Some(0)));
    assert_eq!((mine["album"]["photos"].as_i64(), mine["album"]["videos"].as_i64()), (Some(2), Some(1)));

    play(&ingest, &[message(ANA, ME_PN, "R2", 310, reaction("ALB1", true, None, "", 310))]).await;
    assert_eq!(line(folder(&ingest, Folder::Chats).await), None, "taken back: the last message shows again");
    play(&ingest, &[message(ANA, ANA, "R3", 320, reaction("ALB1", false, None, "❤", 320))]).await;
    let theirs = line(folder(&ingest, Folder::Chats).await).expect("Ana's, to the user's grid");
    assert_eq!((theirs["byMe"].as_bool(), theirs["album"]["photos"].as_i64()), (Some(false), Some(2)));
    play(&ingest, &[message(ANA, ANA, "T99", 330, text("newer"))]).await;
    assert_eq!(line(folder(&ingest, Folder::Chats).await), None, "a newer message shows instead");
}