//! No call stays ringing (C4 retest 3). A call is kept as ringing while it rings, and its end makes it
//! missed or answered. When People is closed or loses its connection while one rings, the end may never
//! come: at each connect, and once more after the longest ring, a call that started ringing longer ago
//! than that is missed. The phone's call log can still make it answered later.

use super::status::{Phase, Status};
use crate::engine::ingest::calls::{LONGEST_RING_MS, rang_out};
use crate::engine::ingest::{Ingest, now_ms, stopped};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::sleep;

/// Runs until `stop`.
pub(super) async fn settle(ingest: &Ingest, mut status: watch::Receiver<Status>, stop: watch::Receiver<bool>) {
    loop {
        tokio::select! {
            connected = status.wait_for(|status| status.phase == Phase::Connected) => {
                if connected.is_err() {
                    return;
                }
            }
            () = stopped(stop.clone()) => return,
        }
        sweep(ingest).await;
        // A call that rang as the connection came back: its end is in the offline queue, or it is missed.
        tokio::select! {
            () = sleep(Duration::from_millis(LONGEST_RING_MS as u64)) => sweep(ingest).await,
            () = stopped(stop.clone()) => return,
        }
        tokio::select! {
            gone = status.wait_for(|status| status.phase != Phase::Connected) => {
                if gone.is_err() {
                    return;
                }
            }
            () = stopped(stop.clone()) => return,
        }
    }
}

async fn sweep(ingest: &Ingest) {
    let before = now_ms() - LONGEST_RING_MS;
    match ingest.write(move |b| rang_out(b, before)).await {
        Ok(0) => {}
        Ok(calls) => log(&format!("{calls} calls whose end never came are missed")),
        Err(error) => log(&format!("ringing calls couldn't be settled: {error}")),
    }
}

fn log(line: &str) {
    crate::bridge_log(crate::BRIDGE_LOG_INFO, &format!("calls: {line}"));
}