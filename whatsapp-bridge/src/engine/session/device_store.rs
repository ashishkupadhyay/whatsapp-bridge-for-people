//! The library's own database: the device's identity and the keys of every conversation. Encrypted
//! with the same key as the store (SEC-DATA-01, REL-INGEST-08). The old core left it as plain
//! SQLite, so the first start with this core makes an encrypted copy that takes its place.

use super::SessionError;
use crate::engine::store::{Key, StoreError, is_plain};
use diesel::connection::SimpleConnection;
use diesel::prelude::*;
use diesel::sql_types::{BigInt, Text};
use diesel::sqlite::SqliteConnection;
use std::path::{Path, PathBuf};
use whatsapp_rust::store::{SqliteStore, SqliteStoreConfig, Synchronous};

pub(super) async fn open(path: &Path, key: Key) -> Result<SqliteStore, SessionError> {
    let (database, for_copy) = (path.to_owned(), key.clone());
    tokio::task::spawn_blocking(move || encrypt(&database, &for_copy)).await.map_err(|_| StoreError::Stopped)??;
    let config = SqliteStoreConfig {
        // A conversation's keys change with every message. FULL: not even a power cut takes them back.
        synchronous: Synchronous::Full,
        ..SqliteStoreConfig::default()
    };
    let config = config.with_connection_init(move |connection| Ok(key.unlock(connection)?));
    SqliteStore::with_config(text(path)?, config).await.map_err(|_| SessionError::Library)
}

/// Replaces a plain database by an encrypted copy of it, if it is one. Until the copy is complete
/// and checked the original stays as it is, so this can stop anywhere and begin again (SEC-DATA-10).
fn encrypt(database: &Path, key: &Key) -> Result<(), StoreError> {
    let copy = with_ending(database, "-encrypted");
    for left_over in [copy.clone(), with_ending(&copy, "-journal")] {
        match std::fs::remove_file(left_over) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
            _ => {}
        }
    }
    if !database.exists() || !is_plain(database) {
        return Ok(());
    }
    let mut original = connect(database)?;
    // Brings what is still in the write-ahead log into the file, and removes the log. Fails if
    // another program has the database open.
    let mode: String = diesel::dsl::sql::<Text>("PRAGMA journal_mode = DELETE").get_result(&mut original)?;
    if mode != "delete" {
        return Err(StoreError::File(std::io::ErrorKind::ResourceBusy));
    }
    // Nothing may be added while it is copied.
    original.batch_execute("PRAGMA locking_mode = EXCLUSIVE; BEGIN IMMEDIATE; COMMIT;")?;
    diesel::sql_query("ATTACH DATABASE ? AS encrypted KEY ?")
        .bind::<Text, _>(text(&copy)?)
        .bind::<Text, _>(&*key.text())
        .execute(&mut original)?;
    let version: i32 = diesel::dsl::sql::<diesel::sql_types::Integer>("PRAGMA user_version").get_result(&mut original)?;
    original.batch_execute(&format!(
        "PRAGMA encrypted.synchronous = FULL; SELECT sqlcipher_export('encrypted');
         PRAGMA encrypted.user_version = {version}; DETACH DATABASE encrypted;"
    ))?;

    let mut encrypted = connect(&copy)?;
    key.unlock(&mut encrypted)?;
    let sound: String = diesel::dsl::sql::<Text>("PRAGMA integrity_check").get_result(&mut encrypted)?;
    if sound != "ok" || contents(&mut original)? != contents(&mut encrypted)? {
        return Err(StoreError::CannotDecrypt);
    }
    drop(encrypted);
    drop(original);
    // In one step, so there is always one whole database. The old blocks are free then, but an SSD may
    // keep them for a while (sec-01, "SSD remanence").
    std::fs::rename(&copy, database)?;
    Ok(())
}

/// Every table with its number of rows, and everything else the schema has.
fn contents(c: &mut SqliteConnection) -> Result<Vec<(String, i64)>, StoreError> {
    #[derive(QueryableByName)]
    struct Object {
        #[diesel(sql_type = Text)]
        kind: String,
        #[diesel(sql_type = Text)]
        name: String,
    }
    let objects = diesel::sql_query("SELECT type AS kind, name FROM sqlite_master ORDER BY type, name");
    let count = |c: &mut SqliteConnection, object: Object| {
        let rows = match &*object.kind {
            "table" => {
                let table = object.name.replace('"', "\"\"");
                diesel::dsl::sql::<BigInt>(&format!("SELECT count(*) FROM \"{table}\"")).get_result(c)?
            }
            _ => 0,
        };
        Ok((object.name, rows))
    };
    objects.load::<Object>(c)?.into_iter().map(|object| count(c, object)).collect()
}

fn connect(path: &Path) -> Result<SqliteConnection, StoreError> {
    let mut connection =
        SqliteConnection::establish(text(path)?).map_err(|_| StoreError::File(std::io::ErrorKind::Other))?;
    connection.batch_execute("PRAGMA cipher_log_level = NONE;")?;
    Ok(connection)
}

fn text(path: &Path) -> Result<&str, StoreError> {
    path.to_str().ok_or(StoreError::File(std::io::ErrorKind::InvalidInput))
}

fn with_ending(path: &Path, ending: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(ending);
    name.into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::testing::{Folder, confirm, kill_folder, number, run_and_kill};
    use std::time::Instant;
    use whatsapp_rust::store::traits::AppSyncStore;

    const ROWS: i64 = 20_000;

    /// The library's database as the old core leaves it when it is killed: plain, and a part of it
    /// only in the write-ahead log. Made-up content.
    async fn old_database(folder: &Folder) {
        let path = folder.device_database();
        drop(SqliteStore::new(text(&path).expect("path")).await.expect("the old core's way"));
        let mut c = connect(&path).expect("open");
        c.batch_execute(&format!(
            "PRAGMA user_version = 7; PRAGMA wal_autocheckpoint = 0;
             CREATE TABLE made_up (n INTEGER PRIMARY KEY, words TEXT); CREATE INDEX made_up_words ON made_up (words);
             WITH RECURSIVE s (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < {ROWS})
             INSERT INTO made_up SELECT n, 'a made-up secret ' || n FROM s;"
        ))
        .expect("fill");
        // Closing would tidy up, so the files are put back as they were before.
        let files = ["", "-wal"].map(|ending| with_ending(&path, ending));
        let before = files.each_ref().map(|file| std::fs::read(file).expect("read"));
        drop(c);
        for (file, bytes) in files.iter().zip(before) {
            std::fs::write(file, bytes).expect("put back");
        }
    }

    fn check(folder: &Folder) {
        let mut c = connect(&folder.device_database()).expect("open");
        folder.key().expect("key").unlock(&mut c).expect("encrypted");
        assert_eq!(number(&mut c, "SELECT count(*) FROM made_up").expect("count"), ROWS);
        assert_eq!(number(&mut c, "SELECT user_version FROM pragma_user_version").expect("version"), 7);
        for file in std::fs::read_dir(&folder.0).expect("folder").flatten().filter(|file| file.path().is_file()) {
            let name = file.file_name().into_string().expect("name");
            assert!(!name.contains("-encrypted"), "{name} was left");
            let bytes = std::fs::read(file.path()).expect("read");
            assert!(!bytes.windows(16).any(|window| window == b"a made-up secret"), "readable text in {name}");
        }
    }

    #[tokio::test]
    async fn a_plain_database_becomes_an_encrypted_one() {
        let folder = Folder::new("device-store");
        old_database(&folder).await;
        let key = folder.key().expect("a key, because nothing is encrypted yet");
        let path = folder.device_database();

        // Someone else still works with it: refused, and nothing is changed.
        let mut other = connect(&path).expect("open");
        other.batch_execute("BEGIN; SELECT count(*) FROM made_up;").expect("read");
        assert!(encrypt(&path, &key).is_err());
        other.batch_execute("COMMIT;").expect("end");
        assert_eq!(number(&mut other, "SELECT count(*) FROM made_up").expect("count"), ROWS);
        drop(other);

        for _ in 0..2 {
            let store = open(&path, key.clone()).await.expect("opens");
            assert!(store.get_version("regular").await.expect("read").is_none());
        }
        check(&folder);
    }

    #[tokio::test]
    async fn another_key_opens_nothing() {
        let folder = Folder::new("device-store-key");
        let path = folder.device_database();
        drop(open(&path, folder.key().expect("key")).await.expect("new"));
        assert!(!is_plain(&path));
        let other = Folder::new("device-store-other");
        assert!(open(&path, other.key().expect("key")).await.is_err());
        std::fs::remove_dir_all(folder.0.join("keys")).expect("remove");
        assert!(matches!(folder.key(), Err(StoreError::KeyLost)), "no new key over an encrypted database");
    }

    /// Not a test of its own: the app that `killed_while_encrypting_nothing_is_lost` kills.
    #[test]
    #[ignore = "started by killed_while_encrypting_nothing_is_lost"]
    fn kill_target() {
        let Some(folder) = kill_folder() else { return };
        let key = folder.key().expect("key");
        confirm(0);
        encrypt(&folder.device_database(), &key).expect("encrypted");
        confirm(1);
    }

    #[tokio::test]
    async fn killed_while_encrypting_nothing_is_lost() {
        // The kills are spread over the time it takes, which depends on what else the PC does.
        let folder = Folder::new("device-store-unharmed");
        old_database(&folder).await;
        let key = folder.key().expect("key");
        let start = Instant::now();
        encrypt(&folder.device_database(), &key).expect("encrypted");
        let takes = start.elapsed();
        let mut halfway = 0;
        for round in 0..20 {
            let folder = Folder::new(&format!("device-store-kill-{round}"));
            old_database(&folder).await;
            let path = folder.device_database();
            let app = "engine::session::device_store::tests::kill_target";
            run_and_kill(app, &folder, takes * round / 20).expect("the app began");
            halfway += i32::from(with_ending(&path, "-encrypted").exists());
            encrypt(&path, &folder.key().expect("key")).expect("after the kill");
            check(&folder);
        }
        assert!(halfway >= 3, "only {halfway} kills came in the middle");
    }
}
