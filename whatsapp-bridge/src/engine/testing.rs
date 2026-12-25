//! What the engine's tests share.

use super::session::{DATABASE, DEVICE_DATABASE, KEY_FILE};
use super::store::{Key, Store, StoreError};
use diesel::prelude::*;
use diesel::sql_types::BigInt;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

pub(crate) const ENTROPY: &[u8] = b"People.v1 test";

/// A folder for one test, removed afterwards.
pub(crate) struct Folder(pub(crate) PathBuf);

impl Folder {
    pub(crate) fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("people-store-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("folder");
        Self(path)
    }

    pub(crate) fn database(&self) -> PathBuf {
        self.0.join(DATABASE)
    }

    pub(crate) fn device_database(&self) -> PathBuf {
        self.0.join(DEVICE_DATABASE)
    }

    pub(crate) fn key_file(&self) -> PathBuf {
        self.0.join(KEY_FILE)
    }

    pub(crate) fn key(&self) -> Result<Key, StoreError> {
        Key::load_or_create(&self.key_file(), &[&self.database(), &self.device_database()], ENTROPY)
    }

    pub(crate) fn open(&self) -> Store {
        Store::open(&self.database(), self.key().expect("key")).expect("the store opens")
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        // A store that was dropped needs a moment to close its files.
        for _ in 0..100 {
            if std::fs::remove_dir_all(&self.0).is_ok() {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

/// The first number `sql` gives.
pub(crate) fn number(c: &mut SqliteConnection, sql: &str) -> Result<i64, StoreError> {
    Ok(diesel::dsl::sql::<BigInt>(sql).get_result(c)?)
}

const KILL_FOLDER: &str = "PEOPLE_STORE_KILL_FOLDER";

/// The folder of the app to be killed, if this process is that app.
pub(crate) fn kill_folder() -> Option<std::mem::ManuallyDrop<Folder>> {
    std::env::var_os(KILL_FOLDER).map(|folder| std::mem::ManuallyDrop::new(Folder(folder.into())))
}

/// The app to be killed tells what the store has confirmed.
pub(crate) fn confirm(number: i64) {
    println!("\nstored {number}");
}

/// The app to be killed tells that it committed a step of the history.
pub(crate) fn history_committed() {
    println!("\nhistory");
}

/// When `run_and_kill` kills the app.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Kill {
    /// Some time after it first confirmed something.
    After(Duration),
    /// Right after its second commit of the history: so in the middle of it, while there is more
    /// (C5: timed kills came during the history ever more rarely as it got faster).
    InTheHistory,
}

/// Runs `app`, an ignored test, in its own process, and kills it some time after it confirmed
/// something. Returns the last number it confirmed, `None` if it ended before that.
pub(crate) fn run_and_kill(app: &str, folder: &Folder, after: Duration) -> Option<i64> {
    run_and_kill_at(app, folder, Kill::After(after))
}

/// `run_and_kill`, at the given point.
pub(crate) fn run_and_kill_at(app: &str, folder: &Folder, at: Kill) -> Option<i64> {
    let mut process = Command::new(std::env::current_exe().expect("this test"))
        .args([app, "--exact", "--ignored", "--nocapture", "--test-threads=1"])
        .env(KILL_FOLDER, &folder.0)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("start");
    let mut lines = BufReader::new(process.stdout.take().expect("output")).lines().map_while(Result::ok);
    let number = |line: &str| line.strip_prefix("stored ").and_then(|n| n.parse().ok());
    let mut last = None;
    match at {
        Kill::After(after) => {
            last = lines.by_ref().find_map(|line| number(&line));
            std::thread::sleep(after);
        }
        Kill::InTheHistory => {
            let mut steps = 0;
            for line in lines.by_ref() {
                last = number(&line).or(last);
                steps += usize::from(line == "history");
                if steps == 2 {
                    break;
                }
            }
        }
    }
    let _ = process.kill();
    let rest = lines.filter_map(|line| number(&line)).last();
    process.wait().expect("ended");
    rest.or(last)
}