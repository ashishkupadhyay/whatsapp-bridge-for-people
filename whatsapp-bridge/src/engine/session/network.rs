//! What Windows says about the network (C3a retest: with Wi-Fi off a download kept trying, and the
//! chat list said "Connecting" only minutes later). The connection notices a lost network by itself
//! only once three pings in a row go unanswered, a minute or more; Windows knows within a second.
//!
//! Windows' word is a hint (Microsoft Learn, `ConnectionProfile`: apps should still try whenever any
//! network is there). So only "no network at all" ends the connection and the downloads at once;
//! any other change checks the connection with one quick ping instead.

use super::reconnect::Signals;
use super::status::Status;
use crate::engine::media::Downloads;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use whatsapp_rust::Client;
use whatsapp_rust::wacore::iq::keepalive::KeepaliveSpec;
use whatsapp_rust::wacore::iq::spec::IqSpec;

/// How long the check of the connection may take after the network changed. The library's own
/// pings wait 20 s; a connection that doesn't answer in 5 after a change of network is gone.
const PROBE: Duration = Duration::from_secs(5);

/// What a change of network acts on.
pub(super) struct Parts {
    pub(super) client: Arc<Client>,
    pub(super) media: Arc<Downloads>,
    pub(super) status: Arc<watch::Sender<Status>>,
    pub(super) signals: Arc<Signals>,
}

/// Windows says this PC has a network (`has`) or none, after a change.
pub(super) async fn changed(has: bool, parts: Parts) {
    if !has {
        parts.media.lost_network(true);
        drop_connection(&parts).await;
        return;
    }
    parts.media.network_back();
    if !parts.client.is_connected() {
        // Don't wait for the next try.
        parts.signals.ask();
        return;
    }
    if !answers(&parts.client).await {
        crate::bridge_log(crate::BRIDGE_LOG_INFO, "pe_network: the connection didn't answer after the network changed; connecting again");
        parts.media.lost_network(false);
        drop_connection(&parts).await;
    }
}

/// Ends the connection; the library connects again by itself once it can. The library doesn't report
/// an end it was asked for, so the status says it here (`REL-SYNC-01`: on Windows' word, not a timer).
async fn drop_connection(parts: &Parts) {
    parts.status.send_if_modified(|status| {
        let connected = status.phase == super::Phase::Connected;
        if connected {
            *status = Status::START;
        }
        connected
    });
    if parts.client.is_connected() {
        parts.client.reconnect().await;
    }
}

/// One ping. A server's error is an answer too.
async fn answers(client: &Client) -> bool {
    use whatsapp_rust::request::IqError;
    match client.send_iq(KeepaliveSpec::with_timeout(PROBE).build_iq()).await {
        Ok(_) | Err(IqError::ServerError { .. }) => true,
        Err(_) => false,
    }
}
