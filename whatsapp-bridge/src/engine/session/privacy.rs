//! Whether the user's read receipts are off on the phone (C4 retest: blue ticks in People where the
//! phone showed grey). While they are off, the phone shows the user's own messages in a chat of two
//! as delivered, also those read while they were on; `query::shown_ack` does the same. The store
//! keeps each message's real ack, so nothing is lost when they are turned on again.
//!
//! People asks WhatsApp's server at each connect and every few minutes while connected: the library
//! asks once per connect for its own use, and doesn't pass on the notice the server sends when the
//! setting changes on the phone. The last answer is kept in the store, so the next start knows it
//! before it connects.

use super::status::{Phase, Status};
use crate::engine::batch::Batch;
use crate::engine::ingest::{Ingest, stopped};
use crate::engine::query::READ_RECEIPTS_OFF;
use crate::engine::store::StoreError;
use crate::engine::store::sql::{row, sql};
use diesel::sql_types::BigInt;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::sleep;
use whatsapp_rust::{Client, async_trait};

/// How often to ask again while connected. One small request; a change on the phone shows within it.
const AGAIN: Duration = Duration::from_secs(5 * 60);

/// Who answers. The tests have their own.
#[async_trait]
pub(super) trait Asker: Send + Sync {
    /// What the library last stored, for a store that doesn't know yet.
    fn known(&self) -> bool;

    /// The server's answer, or `None` when it didn't give one.
    async fn read_receipts_off(&self) -> Option<bool>;

    /// Has the library use the answer for its receipts. `true` when that changed it.
    async fn use_receipts_off(&self, _off: bool) -> bool {
        false
    }
}

#[async_trait]
impl Asker for Client {
    fn known(&self) -> bool {
        self.persistence_manager().get_device_snapshot().read_receipts_disabled
    }

    async fn read_receipts_off(&self) -> Option<bool> {
        use whatsapp_rust::wacore::iq::privacy::{PrivacyCategory, PrivacyValue};
        let settings = self.fetch_privacy_settings().await.ok()?;
        settings.get_value(&PrivacyCategory::ReadReceipts).map(|value| matches!(value, PrivacyValue::None))
    }

    async fn use_receipts_off(&self, off: bool) -> bool {
        tell_library(self, off).await
    }
}

/// The library picks "read" or "read-self" for a chat of two by its own copy of the setting, which it
/// asks for once per connect (C4 retest 2: a change on the phone while connected reached People's
/// ticks within 5 minutes, but not the library's receipts). `true` when its copy changed.
pub(super) async fn tell_library(client: &Client, off: bool) -> bool {
    use whatsapp_rust::wacore::store::commands::DeviceCommand;
    let manager = client.persistence_manager();
    if manager.get_device_snapshot().read_receipts_disabled == off {
        return false;
    }
    manager.process_command(DeviceCommand::SetReadReceiptsDisabled(off)).await;
    if manager.flush().await.is_err() {
        log("the library's copy of the setting changed but wasn't saved; the next connect asks again");
    }
    true
}

/// Runs until `stop`.
pub(super) async fn keep_in_step(
    ingest: &Ingest,
    asker: &impl Asker,
    mut status: watch::Receiver<Status>,
    stop: watch::Receiver<bool>,
) {
    let known = asker.known();
    if let Err(error) = ingest.write(move |b| first(b, known)).await {
        log(&format!("the setting couldn't be stored: {error}"));
    }
    loop {
        tokio::select! {
            connected = status.wait_for(|status| status.phase == Phase::Connected) => {
                if connected.is_err() {
                    return;
                }
            }
            () = stopped(stop.clone()) => return,
        }
        if let Some(off) = asker.read_receipts_off().await {
            if asker.use_receipts_off(off).await {
                log(if off { "read receipts turned off: chats of two now get read-self" } else { "read receipts turned on: chats of two now get read" });
            }
            match ingest.write(move |b| learned(b, off)).await {
                Ok(Some(chats)) => log(&format!(
                    "read receipts are {} on the phone; {chats} chats of two show it",
                    if off { "off" } else { "on" }
                )),
                Ok(None) => {}
                Err(error) => log(&format!("the setting couldn't be stored: {error}")),
            }
        }
        tokio::select! {
            () = sleep(AGAIN) => {}
            gone = status.wait_for(|status| status.phase != Phase::Connected) => {
                if gone.is_err() {
                    return;
                }
            }
            () = stopped(stop.clone()) => return,
        }
    }
}

/// What the library knew, only if the store has no answer of its own yet.
pub(crate) fn first(b: &mut Batch, off: bool) -> Result<(), StoreError> {
    let stored: Option<i64> = row!(b.c, BigInt, "SELECT value FROM meta WHERE key = ?", READ_RECEIPTS_OFF)?;
    if stored.is_none() {
        learned(b, off)?;
    }
    Ok(())
}

/// Keeps the setting. `Some`: it changed, with how many chats of two show it, whose rows go to the app
/// again (their messages read by the other person, and the chat list's row).
pub(crate) fn learned(b: &mut Batch, off: bool) -> Result<Option<i64>, StoreError> {
    let stored: Option<i64> = row!(b.c, BigInt, "SELECT value FROM meta WHERE key = ?", READ_RECEIPTS_OFF)?;
    if stored == Some(i64::from(off)) {
        return Ok(None);
    }
    sql!(
        b.c,
        "INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value",
        READ_RECEIPTS_OFF,
        i64::from(off),
    )?;
    sql!(
        b.c,
        "UPDATE message SET rev = ? WHERE sender_key = 0 AND ack > 2
             AND chat_id IN (SELECT chat_id FROM chat WHERE person_id > 0)",
        b.rev,
    )?;
    let chats = sql!(
        b.c,
        "UPDATE chat SET rev = ? WHERE person_id > 0
             AND EXISTS (SELECT 1 FROM message AS m WHERE m.chat_id = chat.chat_id AND m.sender_key = 0 AND m.ack > 2)",
        b.rev,
    )?;
    b.count(if off { "read_receipts_turned_off" } else { "read_receipts_turned_on" });
    Ok(Some(chats as i64))
}

fn log(line: &str) {
    crate::bridge_log(crate::BRIDGE_LOG_INFO, &format!("privacy: {line}"));
}
