//! Names people chose for themselves ("~Ana"), kept when the same account links again
//! (plan-09 relink-names plan, approved 2026-12-23).
//!
//! "Link again" deletes the account's files (SEC-DATA-14). Just before, `keep` copies those names
//! into a small database of their own, encrypted like the store with a key of its own (SEC-DATA-01).
//! After the next link, `restore` runs once the account is known: the same account gets back only
//! the names it is missing, another account none. Either way the file and its key go then.
//! Nothing here can stop a link: a file that can't be read is deleted and the link goes on.

use super::identity::{self, Ids};
use super::ingest::Ingest;
use super::session::DATABASE;
use super::store::sql::{row, rows, sql};
use super::store::{self, Key, StoreError};
use diesel::connection::SimpleConnection;
use diesel::sql_types::{Nullable, Text};
use diesel::sqlite::SqliteConnection;
use std::path::{Path, PathBuf};

pub(crate) const FILE: &str = "names.db";
const KEY_FILE: &str = "keys/names.key.dpapi";
/// What a crash can leave of a file being written.
const UNFINISHED: [&str; 4] = ["names.db.tmp", "names.db.tmp-journal", "names.db.tmp-wal", "names.db.tmp-shm"];
/// Binds the file's key to this use, so the store's key can't stand in for it (SEC-DATA-07).
const ENTROPY: &[u8] = b"People.v1 names";
const MOST: i64 = 50_000;
/// WhatsApp keeps these names to 25 characters; this leaves room and keeps the file small.
const LONGEST: i64 = 128;
/// Larger than anything `keep` writes: a larger file is deleted unread.
pub(crate) const LARGEST: u64 = 16 << 20;

/// Copies the names from the store in `folder`, unlocked with `key`, into the file. `Ok(false)` when
/// the store never knew its account (a link that never finished): an older file then stays as it is.
pub(crate) fn keep(folder: &Path, key: &Key) -> Result<bool, StoreError> {
    let database = folder.join(DATABASE);
    if !database.exists() {
        return Ok(false);
    }
    let mut c = store::connect(&database, key)?;
    let me: Option<(Option<String>, Option<String>)> =
        row!(&mut c, (Nullable<Text>, Nullable<Text>), "SELECT lid, pn FROM person WHERE person_id = 0")?;
    if !matches!(me, Some((Some(_), _) | (_, Some(_)))) {
        return Ok(false);
    }
    remove(folder, &UNFINISHED)?;
    let names_key = names_key(folder)?;
    let unfinished = folder.join(UNFINISHED[0]);
    let path = unfinished.to_str().ok_or(StoreError::File(std::io::ErrorKind::InvalidInput))?;
    // Both as values: the key then stays out of the statement's text, which diesel keeps.
    sql!(&mut c, "ATTACH DATABASE ? AS names KEY ?", path, names_key.text().as_str())?;
    let written = copy(&mut c);
    let _ = c.batch_execute("DETACH DATABASE names");
    drop(c);
    written?;
    // Only a whole file ever has the name that is read (ARCH-DATA-17).
    std::fs::rename(&unfinished, folder.join(FILE))?;
    Ok(true)
}

fn copy(c: &mut SqliteConnection) -> Result<(), StoreError> {
    c.batch_execute(
        "PRAGMA names.synchronous = FULL;
         BEGIN;
         CREATE TABLE names.account (lid TEXT, pn TEXT);
         INSERT INTO names.account SELECT lid, pn FROM main.person WHERE person_id = 0;
         CREATE TABLE names.name (lid TEXT, pn TEXT, name TEXT NOT NULL);",
    )?;
    let copied = sql!(
        c,
        "INSERT INTO names.name SELECT lid, pn, substr(push_name, 1, ?) FROM main.person
         WHERE person_id <> 0 AND push_name IS NOT NULL AND coalesce(lid, pn) IS NOT NULL
         ORDER BY rev DESC LIMIT ?",
        LONGEST,
        MOST,
    );
    // A hidden number kept as a name before version 6 is gone by now; no other can be stored
    // (identity::masked_number), and `restore` refuses one too.
    let committed = copied.and_then(|_| Ok(c.batch_execute("COMMIT")?));
    if committed.is_err() {
        let _ = c.batch_execute("ROLLBACK");
    }
    committed
}

/// The file's key. One that can't be unwrapped goes with its file, and a new one is made.
fn names_key(folder: &Path) -> Result<Key, StoreError> {
    let (key_file, file) = (folder.join(KEY_FILE), folder.join(FILE));
    match Key::load_or_create(&key_file, &[&file], ENTROPY) {
        Err(StoreError::KeyLost) => {
            discard(folder)?;
            Key::load_or_create(&key_file, &[&file], ENTROPY)
        }
        other => other,
    }
}

/// Deletes the file and its key: after it was used, for another account, and on a full sign-out.
pub(crate) fn discard(folder: &Path) -> Result<(), StoreError> {
    remove(folder, &UNFINISHED)?;
    remove(folder, &[FILE, KEY_FILE])
}

fn remove(folder: &Path, files: &[&str]) -> Result<(), StoreError> {
    for file in files {
        match std::fs::remove_file(folder.join(file)) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
            _ => {}
        }
    }
    Ok(())
}

/// What the file holds.
struct Kept {
    account: Ids,
    names: Vec<(Ids, String)>,
}

/// `None` without a file. Rows whose IDs don't parse are left out.
fn read(folder: &Path) -> Result<Option<Kept>, StoreError> {
    let file = folder.join(FILE);
    let size = match std::fs::metadata(&file) {
        Ok(metadata) => metadata.len(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if size > LARGEST {
        return Err(StoreError::CannotDecrypt);
    }
    let key_file = folder.join(KEY_FILE);
    // Never a new key for a file that is there.
    if !key_file.exists() {
        return Err(StoreError::KeyLost);
    }
    let key = Key::load_or_create(&key_file, &[&file], ENTROPY)?;
    let mut c = store::connect(&file, &key)?;
    c.batch_execute("PRAGMA query_only = ON;")?;
    let ids = |lid: Option<String>, pn: Option<String>| Ids::parse([lid.as_deref(), pn.as_deref()]);
    let account: Option<(Option<String>, Option<String>)> =
        row!(&mut c, (Nullable<Text>, Nullable<Text>), "SELECT lid, pn FROM account LIMIT 1")?;
    let account = account.map(|(lid, pn)| ids(lid, pn)).unwrap_or_default();
    let names: Vec<(Option<String>, Option<String>, String)> =
        rows::<(Nullable<Text>, Nullable<Text>, Text), _>(&mut c, "SELECT lid, pn, name FROM name LIMIT ?", &[MOST.into()])?;
    let names = names.into_iter().map(|(lid, pn, name)| (ids(lid, pn), name)).filter(|(ids, _)| !ids.is_empty());
    Ok(Some(Kept { account, names: names.collect() }))
}

/// Gives the account `me` the names in `folder`'s file if it is the account that kept them. The file
/// goes afterwards, unless the store couldn't write: then it stays for the next start.
pub(crate) async fn restore(ingest: &Ingest, folder: PathBuf, me: &Ids) {
    let reading = folder.clone();
    let read = tokio::task::spawn_blocking(move || read(&reading)).await.unwrap_or(Err(StoreError::Stopped));
    // Numbers and kinds only (SEC-LOG-01).
    let outcome = match read {
        Ok(None) => return,
        Ok(Some(kept)) if kept.account.same_account(me) => {
            let count = kept.names.len();
            let filling = move |b: &mut super::batch::Batch| {
                let mut filled = 0;
                for (ids, name) in &kept.names {
                    filled += usize::from(identity::fill_push_name(b, ids, name)?);
                }
                Ok(filled)
            };
            match ingest.write(filling).await {
                Ok(filled) => format!("{filled} of {count} kept names filled in for the same account"),
                Err(error) => {
                    crate::bridge_log(crate::BRIDGE_LOG_WARNING, &format!("names: not filled in yet ({error})"));
                    return;
                }
            }
        }
        Ok(Some(_)) => "another account linked: the kept names weren't used".to_owned(),
        Err(error) => format!("the kept names couldn't be read ({error})"),
    };
    let gone = match discard(&folder) {
        Ok(()) => "deleted",
        Err(_) => "not deleted",
    };
    crate::bridge_log(crate::BRIDGE_LOG_INFO, &format!("names: {outcome}; the file is {gone}"));
}
