//! One log line, numbers only, for the unread counts (C5: Archived showed 97 where the phone showed
//! 112, and nothing said when the two parted). It comes at the first connect, when the messages that
//! waited are in, once an hour, and whenever a count changes, with what happened since the last line,
//! so that a later difference can be dated and explained. The same line has today's received messages
//! against the sum of their reasons (`ingest::REASONS`), which must be equal, and today's calls and
//! asks for group notices. Never a name, a number or an ID (SEC-LOG-01).

use super::status::{Phase, Status};
use crate::engine::ingest::{Ingest, RECEIVED, REASONS, stopped};
use crate::engine::store::StoreError;
use crate::engine::store::sql::rows;
use diesel::sql_types::BigInt;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio::time::sleep;

/// How often the counts are looked at; reading them takes a few milliseconds.
const LOOK: Duration = Duration::from_secs(60);
const HOURLY: Duration = Duration::from_secs(3600);

/// What changes the counts, as the counters name it, all days together.
const SINCE: &[(&str, &[&str])] = &[
    ("received", RECEIVED),
    ("read here", &["read_on_pc"]),
    ("read on another device", &["read_on_another_device"]),
    ("changes from the phone (archive, mark, pin)", &["phone_changes"]),
    ("history chunks", &["history_chunks"]),
    ("merges", &["chats_merged", "bot_chats_merged"]),
];
const TODAY: &[(&str, &[&str])] = &[("calls", &["calls"]), ("group notices asked", &["notices_asked"])];

#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Tally {
    /// Chats with something unread, or marked unread: in the list, and archived.
    pub(crate) chats: i64,
    pub(crate) archived: i64,
    since: Vec<i64>,
    today: Vec<i64>,
    received_today: i64,
    reasons_today: i64,
}

fn sum(names: &[&str], today: bool) -> String {
    let list = names.iter().map(|name| format!("'{name}'")).collect::<Vec<_>>().join(", ");
    let day = if today { " AND day = CAST(unixepoch('now') / 86400 AS INTEGER)" } else { "" };
    format!("(SELECT coalesce(sum(value), 0) FROM counter WHERE name IN ({list}){day})")
}

pub(crate) fn tally(c: &mut diesel::sqlite::SqliteConnection) -> Result<Tally, StoreError> {
    let mut parts = vec![
        "(SELECT count(*) FROM chat WHERE folder = 1 AND (unread > 0 OR marked_unread))".to_owned(),
        "(SELECT count(*) FROM chat WHERE folder = 2 AND (unread > 0 OR marked_unread))".to_owned(),
        sum(RECEIVED, true),
        sum(REASONS, true),
    ];
    parts.extend(SINCE.iter().map(|(_, names)| sum(names, false)));
    parts.extend(TODAY.iter().map(|(_, names)| sum(names, true)));
    let values: Vec<i64> = parts
        .iter()
        .map(|part| rows::<BigInt, i64>(c, &format!("SELECT {part}"), &[]).map(|found| found.first().copied().unwrap_or(0)))
        .collect::<Result<_, _>>()?;
    let since = values[4..4 + SINCE.len()].to_vec();
    let today = values[4 + SINCE.len()..].to_vec();
    Ok(Tally { chats: values[0], archived: values[1], received_today: values[2], reasons_today: values[3], since, today })
}

/// The line for `now`, after `before`.
pub(crate) fn line(why: &str, now: &Tally, before: Option<&Tally>) -> String {
    let since = SINCE
        .iter()
        .enumerate()
        .map(|(at, (name, _))| format!("{name} {}", now.since[at] - before.map_or(0, |before| before.since[at])))
        .collect::<Vec<_>>()
        .join(", ");
    let today = TODAY.iter().enumerate().map(|(at, (name, _))| format!("{name} {}", now.today[at])).collect::<Vec<_>>().join(", ");
    let sums = if now.received_today == now.reasons_today { "equal" } else { "NOT equal" };
    format!(
        "unread ({why}): chats {}, archived {}; since the last line: {since}; today: received {}, reasons {} ({sums}), {today}",
        now.chats,
        now.archived,
        now.received_today,
        now.reasons_today,
    )
}

/// Runs until `stop`.
pub(super) async fn keep_logging(ingest: &Ingest, mut status: watch::Receiver<Status>, stop: watch::Receiver<bool>) {
    tokio::select! {
        connected = status.wait_for(|status| status.phase == Phase::Connected) => {
            if connected.is_err() {
                return;
            }
        }
        () = stopped(stop.clone()) => return,
    }
    let mut last: Option<Tally> = None;
    let mut logged = Instant::now();
    let mut catching_up = status.borrow().catching_up > 0;
    let mut why = "start";
    loop {
        if let Ok(now) = ingest.store().read(tally).await {
            let changed = last.as_ref().is_none_or(|last| (last.chats, last.archived) != (now.chats, now.archived));
            let hourly = logged.elapsed() >= HOURLY;
            if changed || hourly || why != "changed" {
                let why = if why == "changed" && !changed { "hourly" } else { why };
                crate::bridge_log(crate::BRIDGE_LOG_INFO, &line(why, &now, last.as_ref()));
                logged = Instant::now();
                last = Some(now);
            }
        }
        tokio::select! {
            () = sleep(LOOK) => {}
            () = stopped(stop.clone()) => return,
        }
        let waiting = status.borrow().catching_up > 0;
        why = if catching_up && !waiting { "after the messages that waited" } else { "changed" };
        catching_up = waiting;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::ingest::tests::{ANA, archive, message, play, start, text};

    #[tokio::test]
    async fn the_line_says_how_many_are_unread_and_why() {
        let (_folder, ingest) = start("tallies").await;
        let before = ingest.store().read(tally).await.expect("tally");
        play(&ingest, &[message(ANA, ANA, "T1", 100, text("hello")), archive(ANA, true, 101)]).await;
        let after = ingest.store().read(tally).await.expect("tally");
        let line = line("changed", &after, Some(&before));
        assert!(line.starts_with("unread (changed): chats "), "{line}");
        assert!(line.contains("since the last line: received 1,"), "{line}");
        assert!(line.contains("(equal)"), "{line}");
        assert!(!line.contains(ANA.split('@').next().unwrap_or_default()), "no number in the log: {line}");
    }
}
