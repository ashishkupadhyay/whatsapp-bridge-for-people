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
pub(crate) use key::Key;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use tokio::sync::{Semaphore, mpsc, oneshot};

/// The schema's steps, oldest first. A step never changes after it shipped: add a new one.
const MIGRATIONS: &[&str] = &[include_str!("schema_v1.sql")];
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
    writes: mpsc::Sender<Job>,
    writer: std::thread::JoinHandle<()>,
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

        let (writes, mut jobs) = mpsc::channel::<Job>(WAITING_WRITES);
        let writer = std::thread::Builder::new().name("store-writer".into()).spawn(move || {
            while let Some(job) = jobs.blocking_recv() {
                job(&mut connection);
            }
            let _ = connection.batch_execute("PRAGMA optimize; PRAGMA wal_checkpoint(TRUNCATE);");
        })?;
        let readers =
            Readers { path: path.to_owned(), key, idle: Mutex::default(), free: Arc::new(Semaphore::new(READERS)) };
        Ok(Self { writes, writer, readers: Arc::new(readers) })
    }

    /// Runs `work` in one transaction. `Ok` means committed; after an error nothing was written.
    pub(crate) async fn write<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut SqliteConnection) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError> {
        let (done, result) = oneshot::channel();
        let job: Job = Box::new(move |connection| {
            let _ = done.send(connection.immediate_transaction(|c| guarded(c, work)));
        });
        self.writes.send(job).await.map_err(|_| StoreError::Stopped)?;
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
            let result = connection.transaction(|c| guarded(c, work));
            readers.idle.lock().unwrap_or_else(PoisonError::into_inner).push(connection);
            result
        });
        reading.await.map_err(|_| StoreError::Stopped)?
    }

    /// Finishes the writes and reads that were asked for, then closes the file.
    pub(crate) async fn close(self) {
        let Self { writes, writer, readers } = self;
        let _ = readers.free.acquire_many(READERS as u32).await;
        // Without readers, the writer can empty the write-ahead log when it ends.
        readers.idle.lock().unwrap_or_else(PoisonError::into_inner).clear();
        drop(writes);
        let _ = tokio::task::spawn_blocking(move || writer.join()).await;
    }
}

/// A panic in `work` becomes an error, so the transaction around it is rolled back.
fn guarded<T>(
    connection: &mut SqliteConnection,
    work: impl FnOnce(&mut SqliteConnection) -> Result<T, StoreError>,
) -> Result<T, StoreError> {
    catch_unwind(AssertUnwindSafe(|| work(connection))).unwrap_or(Err(StoreError::Stopped))
}

fn connect(path: &Path, key: &Key) -> Result<SqliteConnection, StoreError> {
    let path = path.to_str().ok_or(StoreError::File(std::io::ErrorKind::InvalidInput))?;
    let mut connection =
        SqliteConnection::establish(path).map_err(|_| StoreError::File(std::io::ErrorKind::Other))?;
    // The key has to come first. Without the log level SQLCipher writes messages to stderr.
    connection.batch_execute(&key.pragma())?;
    connection.batch_execute("PRAGMA cipher_log_level = NONE; PRAGMA busy_timeout = 5000;")?;
    // The first read: a wrong key shows here.
    connection.batch_execute("SELECT count(*) FROM sqlite_master;").map_err(|_| StoreError::CannotDecrypt)?;
    connection.batch_execute("PRAGMA foreign_keys = ON; PRAGMA temp_store = MEMORY; PRAGMA cache_size = -4096;")?;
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
    connection.immediate_transaction(|c| {
        for step in &steps[done..] {
            c.batch_execute(step)?;
        }
        c.batch_execute(&format!("PRAGMA user_version = {}", steps.len()))?;
        Ok(())
    })
}
