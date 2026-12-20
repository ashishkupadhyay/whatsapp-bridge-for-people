//! Getting back online soon. The rules for that, and why the library alone takes too long, are in
//! crate::reconnect; this is the task that follows them for one session.

use crate::engine::ingest::stopped;
use crate::reconnect::ReconnectWatch;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::{Notify, watch};
use tokio::time::{Instant, timeout};
use whatsapp_rust::Client;
use whatsapp_rust::types::events::Event;

/// What the task has to know, from the library's events and from the app.
#[derive(Default)]
pub(super) struct Signals {
    wake: Notify,
    asked: AtomicBool,
    /// WhatsApp said "too many connections" (429). Until it lets us in again the library's own,
    /// longer waits stand.
    slow_down: AtomicBool,
}

impl Signals {
    /// The app wants to be online now, for example because Windows found a network.
    pub(super) fn ask(&self) {
        self.asked.store(true, Ordering::SeqCst);
        self.wake.notify_one();
    }

    pub(super) fn event(&self, event: &Event) {
        match event {
            Event::Disconnected(_) => self.wake.notify_one(),
            Event::Connected(_) => self.slow_down.store(false, Ordering::SeqCst),
            Event::StreamError(e) if e.code == "429" => self.slow_down.store(true, Ordering::SeqCst),
            _ => {}
        }
    }
}

/// Runs until `stop`, or until the library gives up (logged out, replaced, banned).
pub(super) async fn keep_connected(client: Weak<Client>, signals: Arc<Signals>, stop: watch::Receiver<bool>) {
    tokio::select! {
        () = watch_connection(client, &signals) => {}
        () = stopped(stop) => {}
    }
}

async fn watch_connection(client: Weak<Client>, signals: &Signals) {
    let start = Instant::now();
    let mut outage: Option<ReconnectWatch> = None;
    while let Some(client) = client.upgrade() {
        if !client.enable_auto_reconnect.load(Ordering::Relaxed) {
            return;
        }
        if client.is_connected() {
            outage = None;
            drop(client);
            signals.asked.store(false, Ordering::SeqCst);
            // The minute is for a drop that the library didn't report.
            let _ = timeout(Duration::from_secs(60), signals.wake.notified()).await;
            continue;
        }
        let now = start.elapsed().as_millis() as u64;
        let stats = client.stats();
        let watch =
            outage.get_or_insert_with(|| ReconnectWatch::new(stats.reconnects, stats.reconnect_errors, now));
        watch.observe(stats.reconnects, stats.reconnect_errors, now);
        if signals.asked.swap(false, Ordering::SeqCst) {
            watch.request(false);
        }
        // The outbox will say here whether a message waits (plan-09 phase D).
        if let Some(cut) = watch.decide(now, false, signals.slow_down.load(Ordering::SeqCst)) {
            watch.cut(now, cut);
            // The library's own way to end a wait: the try after a resume starts at once.
            client.pause().await;
            client.resume();
        }
        drop(client);
        let look_again = if watch.summary(now).0 < 120 { 1 } else { 5 };
        let _ = timeout(Duration::from_secs(look_again), signals.wake.notified()).await;
    }
}
