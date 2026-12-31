//! The encrypted store: the one place WhatsApp data lives (ADR-P1, plan-09).
//!
//! One thread writes, each job in its own transaction; up to three connections read at the same
//! time. A write that returned `Ok` is on the disk, also after a power cut (REL-INGEST-07).

mod cipher;
mod key;
pub(crate) mod sql;
#[cfg(test)]
mod tests;

use diesel::connection::SimpleConnection;
use diesel::prelude::*;
use diesel::sql_types::Integer;
use diesel::sqlite::SqliteConnection;
pub(crate) use key::{Key, is_plain};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use tokio::sync::{Semaphore, mpsc, oneshot};

/// The schema's steps, oldest first. A step never changes after it shipped: add a new one.
const MIGRATIONS: &[&str] = &[
    include_str!("schema_v1.sql"),
    include_str!("schema_v2.sql"),
    include_str!("schema_v3.sql"),
    include_str!("schema_v4.sql"),
    include_str!("schema_v5.sql"),
    include_str!("schema_v6.sql"),
    include_str!("schema_v7.sql"),
    include_str!("schema_v8.sql"),
    include_str!("schema_v9.sql"),
    include_str!("schema_v10.sql"),
    include_str!("schema_v11.sql"),
    include_str!("schema_v12.sql"),
    include_str!("schema_v13.sql"),
    include_str!("schema_v14.sql"),
    include_str!("schema_v15.sql"),
    include_str!("schema_v16.sql"),
    include_str!("schema_v17.sql"),
    include_str!("schema_v18.sql"),
    include_str!("schema_v19.sql"),
    include_str!("schema_v20.sql"),
];
const READERS: usize = 3;
/// Writes that may wait. With more than that, whoever asks for the next one waits.
const WAITING_WRITES: usize = 64;

#[derive(Debug)]
pub(crate) enum StoreError {
    Database(diesel::result::Error),
    File(std::io::ErrorKind),
    /// A Windows crypto call failed.
    Windows,
    /// The file can't be read with this key, or is damaged.
    CannotDecrypt,
    /// The databases are there, their key isn't. The device has to be linked again.
    KeyLost,
    /// A newer People made this database.
    TooNew,
    /// The store was closed, or the work panicked. Nothing was written.
    Stopped,
}

impl StoreError {
    /// The same write can work later: the disk is full, or another program holds the file.
    pub(crate) fn can_pass(&self) -> bool {
        // SQLite's own words. diesel doesn't give the code.
        const PASSING: [&str; 4] =
            ["database or disk is full", "disk I/O error", "database is locked", "unable to open database file"];
        matches!(self, Self::Database(diesel::result::Error::DatabaseError(_, info)) if PASSING.contains(&info.message()))
    }
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            // Only the kind: SQLite's own text can quote a value (SEC-LOG-01).
            Self::Database(diesel::result::Error::DatabaseError(kind, _)) => write!(f, "database error: {kind:?}"),
            Self::Database(_) => f.write_str("database error"),
            Self::File(kind) => write!(f, "file error: {kind}"),
            other => write!(f, "{other:?}"),
        }
    }
}

impl std::error::Error for StoreError {}

impl From<diesel::result::Error> for StoreError {
    fn from(error: diesel::result::Error) -> Self {
        Self::Database(error)
    }
}

impl From<std::io::Error> for StoreError {
    fn from(error: std::io::Error) -> Self {
        Self::File(error.kind())
    }
}

type Job = Box<dyn FnOnce(&mut SqliteConnection) + Send>;

pub(crate) struct Store {
    /// `None` ends the writer.
    writes: mpsc::Sender<Option<Job>>,
    writer: Mutex<Option<std::thread::JoinHandle<()>>>,
    readers: Arc<Readers>,
}

struct Readers {
    path: PathBuf,
    key: Key,
    idle: Mutex<Vec<SqliteConnection>>,
    free: Arc<Semaphore>,
}

impl Store {
    /// Opens the database, or makes it, and brings its schema up to date. Blocks: call it on a
    /// background thread.
    pub(crate) fn open(path: &Path, key: Key) -> Result<Self, StoreError> {
        let mut connection = connect(path, &key)?;
        // FULL: WhatsApp forgets a message once we confirm it, so "stored" has to mean on disk.
        // 4000 pages (16 MB) between checkpoints: with the usual 1000, history takes 15 to 25 % longer.
        connection.batch_execute(
            "PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA wal_autocheckpoint = 4000;",
        )?;
        migrate(&mut connection, MIGRATIONS)?;

        let (writes, mut jobs) = mpsc::channel::<Option<Job>>(WAITING_WRITES);
        let writer = std::thread::Builder::new().name("store-writer".into()).spawn(move || {
            while let Some(Some(job)) = jobs.blocking_recv() {
                job(&mut connection);
            }
            let _ = connection.batch_execute("PRAGMA optimize; PRAGMA wal_checkpoint(TRUNCATE);");
        })?;
        let readers =
            Readers { path: path.to_owned(), key, idle: Mutex::default(), free: Arc::new(Semaphore::new(READERS)) };
        Ok(Self { writes, writer: Mutex::new(Some(writer)), readers: Arc::new(readers) })
    }

    /// Runs `work` in one transaction. `Ok` means committed; after an error nothing was written.
    pub(crate) async fn write<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut SqliteConnection) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError> {
        let (done, result) = oneshot::channel();
        let job: Job = Box::new(move |connection| {
            let _ = done.send(in_transaction(connection, "BEGIN IMMEDIATE", work));
        });
        self.writes.send(Some(job)).await.map_err(|_| StoreError::Stopped)?;
        result.await.map_err(|_| StoreError::Stopped)?
    }

    /// Runs `work` on a connection that can't write. It sees one state of the data throughout,
    /// and doesn't wait for writes.
    pub(crate) async fn read<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut SqliteConnection) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError> {
        let turn = self.readers.free.clone().acquire_owned().await.map_err(|_| StoreError::Stopped)?;
        let readers = self.readers.clone();
        let reading = tokio::task::spawn_blocking(move || {
            let _turn = turn;
            let idle = readers.idle.lock().unwrap_or_else(PoisonError::into_inner).pop();
            let mut connection = match idle {
                Some(connection) => connection,
                None => {
                    let mut connection = connect(&readers.path, &readers.key)?;
                    connection.batch_execute("PRAGMA query_only = ON;")?;
                    connection
                }
            };
            let result = in_transaction(&mut connection, "BEGIN", work);
            readers.idle.lock().unwrap_or_else(PoisonError::into_inner).push(connection);
            result
        });
        reading.await.map_err(|_| StoreError::Stopped)?
    }

    /// Finishes the writes and reads that were asked for, then closes the file. Whoever still holds
    /// the store gets `Stopped` from now on.
    pub(crate) async fn close(&self) {
        let _ = self.readers.free.acquire_many(READERS as u32).await;
        self.readers.free.close();
        // Without readers, the writer can empty the write-ahead log when it ends.
        self.readers.idle.lock().unwrap_or_else(PoisonError::into_inner).clear();
        let _ = self.writes.send(None).await;
        let writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(writer) = writer {
            let _ = tokio::task::spawn_blocking(move || writer.join()).await;
        }
    }
}

/// Commits what `work` did, or nothing after an error or a panic. Not with diesel's transactions:
/// when the disk is full SQLite rolls back on its own, and after that diesel refuses everything on
/// this connection.
fn in_transaction<T>(
    connection: &mut SqliteConnection,
    begin: &str,
    work: impl FnOnce(&mut SqliteConnection) -> Result<T, StoreError>,
) -> Result<T, StoreError> {
    connection.batch_execute(begin)?;
    let result = catch_unwind(AssertUnwindSafe(|| work(connection))).unwrap_or(Err(StoreError::Stopped));
    let result = result.and_then(|value| {
        connection.batch_execute("COMMIT")?;
        Ok(value)
    });
    if result.is_err() {
        // Fails if SQLite has done it already.
        let _ = connection.batch_execute("ROLLBACK");
    }
    result
}

/// A connection to an encrypted database, unlocked with `key`. Also for the kept names (`names.rs`).
pub(crate) fn connect(path: &Path, key: &Key) -> Result<SqliteConnection, StoreError> {
    let path = path.to_str().ok_or(StoreError::File(std::io::ErrorKind::InvalidInput))?;
    let mut connection =
        SqliteConnection::establish(path).map_err(|_| StoreError::File(std::io::ErrorKind::Other))?;
    key.unlock(&mut connection)?;
    connection.batch_execute(
        "PRAGMA busy_timeout = 5000; PRAGMA foreign_keys = ON; PRAGMA temp_store = MEMORY; PRAGMA cache_size = -4096;",
    )?;
    Ok(connection)
}

/// Runs the steps the database doesn't have yet, in one transaction: if one fails, the database
/// stays as it was (ARCH-DATA-13, ARCH-DATA-14).
fn migrate(connection: &mut SqliteConnection, steps: &[&str]) -> Result<(), StoreError> {
    let version: i32 = diesel::dsl::sql::<Integer>("PRAGMA user_version").get_result(connection)?;
    let done = usize::try_from(version).map_err(|_| StoreError::TooNew)?;
    if done > steps.len() {
        return Err(StoreError::TooNew);
    }
    if done == steps.len() {
        return Ok(());
    }
    // Read again under the write lock: another opener of the same file may have migrated meanwhile
    // (seen when several store-copy looks opened one copy at once).
    connection.immediate_transaction(|c| {
        let version: i32 = diesel::dsl::sql::<Integer>("PRAGMA user_version").get_result(c)?;
        let done = usize::try_from(version).map_err(|_| StoreError::TooNew)?;
        if done >= steps.len() {
            return if done > steps.len() { Err(StoreError::TooNew) } else { Ok(()) };
        }
        for step in &steps[done..] {
            c.batch_execute(step)?;
        }
        c.batch_execute(&format!("PRAGMA user_version = {}", steps.len()))?;
        Ok(())
    })
}
