//! e4: how long the chat list's change read takes on a copy of the app's store (d17: 105 batches over
//! 100 ms, up to 234 ms for 92 chats), and which part of it. Not run by `cargo test`: run it with
//! `--ignored` and `PEOPLE_INSPECT_FOLDER` as `inspect.rs` says. Counts and times only (SEC-LOG-01).

use crate::engine::query::chats;
use crate::engine::store::StoreError;
use crate::engine::store::sql::rows;
use diesel::RunQueryDsl;
use diesel::sql_types::BigInt;
use diesel::sqlite::SqliteConnection;
use std::time::Instant;

#[tokio::test]
#[ignore = "looks at a copy of the app's store; see inspect.rs"]
async fn chat_changes_times() {
    let store = super::inspect::open_copy();
    let report = store
        .read(|c: &mut SqliteConnection| {
            // Revisions from which about n chats changed: the n-th newest chat revision.
            let revs = rows::<BigInt, i64>(c, "SELECT rev FROM chat ORDER BY rev DESC", &[])?;
            let mut out = String::from("round chats_asked chats people ms\n");
            for round in 1..=2 {
                for n in [1usize, 10, 50, 92, 200, 500] {
                    let Some(&rev) = revs.get(n) else { continue };
                    let started = Instant::now();
                    let changes = chats::changes(c, rev)?;
                    out.push_str(&format!("{round} {n} {} {} {}\n", changes.chats.len(), changes.people.len(), started.elapsed().as_millis()));
                }
            }
            // The same chats without the renamed people's part: every chat read by its ID.
            out.push_str("by id only: chats ms\n");
            for n in [10usize, 92, 200] {
                let ids: Vec<i64> = rows::<BigInt, i64>(c, "SELECT chat_id FROM chat ORDER BY rev DESC", &[])?.into_iter().take(n).collect();
                let started = Instant::now();
                for id in &ids {
                    chats::by_id(c, *id)?;
                }
                out.push_str(&format!("{n} {}\n", started.elapsed().as_millis()));
            }
            // Each part alone over the 92 chats changed last, twice; the second round is warm.
            let ids: Vec<i64> = rows::<BigInt, i64>(c, "SELECT chat_id FROM chat ORDER BY rev DESC LIMIT 92", &[])?;
            let ids = serde_json::Value::from_iter(ids).to_string();
            out.push_str("part ms_cold ms_warm (92 chats)\n");
            for (name, sql) in chats::part_sqls() {
                let mut times = Vec::new();
                for _ in 0..2 {
                    let started = Instant::now();
                    diesel::sql_query(&sql).bind::<diesel::sql_types::Text, _>(&ids).execute(c).map_err(StoreError::from)?;
                    times.push(started.elapsed().as_micros());
                }
                out.push_str(&format!("{name} {} {}\n", times[0] / 1000, times[1] / 1000));
            }
            Ok::<_, StoreError>(out)
        })
        .await
        .expect("read");
    println!("{report}");
    store.close().await;
}