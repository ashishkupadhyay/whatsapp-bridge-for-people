//! A business's checked name and WhatsApp's blue badge (UX-CHAT-61): the name is the title of the
//! chat only when a live message says WhatsApp verified it. The businesses are made up (SEC-REL-03).

use super::tests::{ANA, BEN, Step, contact, event, inbound, one, play, start, text, time};
use super::*;
use crate::engine::query::chats::{self, Folder};
use whatsapp_rust::types::events::BusinessStatusUpdate;
use whatsapp_rust::wacore::stanza::business::VerifiedName;

/// A message from a business with a checked name, and the level WhatsApp's envelope gives it.
fn from_business(sender: &str, id: &str, at: i64, name: &str, level: Option<&str>) -> Step {
    let mut message = inbound(sender, sender, id, at, text("Your order is on its way"));
    let info = Arc::make_mut(&mut message.info);
    info.verified_name = Some(Box::new(VerifiedName { name: Some(name.into()), serial: None, issuer: None, certificate: None }));
    info.verified_level = level.map(Into::into);
    Step::Message(message)
}

fn changed(business: &str, kind: BusinessUpdateType, name: Option<&str>) -> Step {
    let update = BusinessStatusUpdate::builder()
        .jid(super::tests::jid(business))
        .update_type(kind)
        .timestamp(time(50))
        .maybe_verified_name(name.map(Into::into))
        .product_ids(Vec::new())
        .collection_ids(Vec::new())
        .subscriptions(Vec::new());
    event(Event::BusinessStatusUpdate(update.build()))
}

/// The person of the chat with `who`: (name, saved, verified).
async fn shown(ingest: &Ingest, who: &'static str) -> (Option<String>, bool, bool) {
    let page = ingest.store.read(|c| chats::page(c, Folder::Chats, None, 50)).await.expect("a page");
    let person = page.into_iter().filter_map(|chat| chat.person).find(|p| p.jid.as_deref() == Some(who)).expect("their chat");
    (person.name, person.saved, person.verified)
}

#[tokio::test]
async fn only_a_live_message_marked_high_makes_a_business_verified() {
    let (_folder, ingest) = start("verified").await;
    play(&ingest, &[from_business(ANA, "A1", 10, "Pizza Place", Some("high")), from_business(BEN, "B1", 11, "Corner Shop", Some("unknown"))])
        .await;
    assert_eq!(shown(&ingest, ANA).await, (Some("Pizza Place".into()), false, true), "the blue badge");
    assert_eq!(shown(&ingest, BEN).await, (Some("Corner Shop".into()), false, false), "a business, not verified");

    // A message without the level, as some come, says nothing either way; a lower level takes the badge.
    play(&ingest, &[from_business(ANA, "A2", 12, "Pizza Place", None)]).await;
    assert!(shown(&ingest, ANA).await.2, "nothing said: still verified");
    play(&ingest, &[from_business(ANA, "A3", 13, "Pizza Place", Some("low"))]).await;
    assert!(!shown(&ingest, ANA).await.2);
    play(&ingest, &[from_business(ANA, "A4", 14, "Pizza Place", Some("high"))]).await;
    assert!(shown(&ingest, ANA).await.2);
    assert_eq!(one(&ingest, "SELECT value FROM counter WHERE name = 'business_verified_high'").await, 2);

    // A saved name still comes first; the badge stays with it.
    play(&ingest, &[contact(ANA, "Pizza From Contacts", None)]).await;
    assert_eq!(shown(&ingest, ANA).await, (Some("Pizza From Contacts".into()), true, true));
}

#[tokio::test]
async fn a_new_name_or_no_longer_a_business_takes_the_badge_away() {
    let (_folder, ingest) = start("unverified").await;
    play(&ingest, &[from_business(ANA, "A1", 10, "Pizza Place", Some("high")), from_business(BEN, "B1", 11, "Corner Shop", Some("high"))])
        .await;
    play(&ingest, &[changed(ANA, BusinessUpdateType::VerifiedNameChanged, Some("Pizza Place"))]).await;
    assert!(shown(&ingest, ANA).await.2, "the same name: still verified");
    play(&ingest, &[changed(ANA, BusinessUpdateType::VerifiedNameChanged, Some("Pizza Palace"))]).await;
    assert_eq!(shown(&ingest, ANA).await, (Some("Pizza Palace".into()), false, false), "a new name waits for a live message");
    play(&ingest, &[changed(BEN, BusinessUpdateType::RemovedAsBusiness, None)]).await;
    assert!(!shown(&ingest, BEN).await.2);
}

/// A checked name without WhatsApp's level, as the phone's history brings it (`verifiedBizName`): no badge.
#[tokio::test]
async fn a_name_from_history_alone_is_not_verified() {
    let (_folder, ingest) = start("history-name").await;
    play(&ingest, &[from_business(ANA, "A1", 10, "Pizza Place", None)]).await;
    assert_eq!(shown(&ingest, ANA).await, (Some("Pizza Place".into()), false, false));
}