//! "Add to group" (plan-09 D6): asks WhatsApp to add a shared contact to a group the user is an
//! admin of, while connected. The store's members change when WhatsApp's notice of the add comes, as
//! for an add on the phone. Nothing of the person is logged (SEC-LOG-01).

use super::status::{Phase, Status};
use crate::engine::ingest::Ingest;
use crate::engine::members::{self, Added};
use crate::engine::store::StoreError;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::timeout;
use whatsapp_rust::{Client, Jid, async_trait};

/// The longest wait for WhatsApp's answer.
const ADD_TIMEOUT: Duration = Duration::from_secs(30);

/// Who asks WhatsApp. The tests have their own.
#[async_trait]
pub(super) trait Adder: Send + Sync {
    /// WhatsApp's error for the person, `None` when they were added; `Err` when no answer came.
    async fn add(&self, group: &Jid, person: &Jid) -> Result<Option<String>, ()>;
}

#[async_trait]
impl Adder for Client {
    async fn add(&self, group: &Jid, person: &Jid) -> Result<Option<String>, ()> {
        match timeout(ADD_TIMEOUT, self.groups().add_participants(group.clone(), std::slice::from_ref(person))).await {
            Ok(Ok(answers)) => answers.into_iter().next().map(|answer| answer.error).ok_or(()),
            _ => Err(()),
        }
    }
}

/// Adds the person known by `jid` to chat `chat`.
pub(super) async fn add(ingest: &Ingest, adder: &impl Adder, status: &watch::Receiver<Status>, chat: i64, jid: String) -> Result<Added, StoreError> {
    let Some(group) = ingest.store().read(move |c| members::group(c, chat)).await? else { return Ok(Added::NotAdmin) };
    if !group.admin {
        return Ok(Added::NotAdmin);
    }
    let asked = jid.clone();
    if ingest.store().read(move |c| members::is_member(c, chat, &asked)).await? {
        return Ok(Added::Already);
    }
    if status.borrow().phase != Phase::Connected {
        return Ok(Added::Offline);
    }
    let (Ok(group), Ok(person)) = (group.jid.parse::<Jid>(), jid.parse::<Jid>()) else { return Ok(Added::Failed) };
    let added = match adder.add(&group, &person).await {
        Ok(error) => Added::of(error.as_deref()),
        Err(()) => Added::Failed,
    };
    crate::bridge_log(crate::BRIDGE_LOG_INFO, &format!("members: an add to a group answered {}", added.name()));
    Ok(added)
}
