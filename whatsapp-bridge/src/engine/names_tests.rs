//! Names kept across "Link again" (`names.rs`). The people, numbers and names are made up
//! (SEC-REL-03).

use super::ffi::forget_account;
use super::identity::{self, Ids, Name};
use super::ingest::Ingest;
use super::names::{self, FILE, LARGEST};
use super::store::sql::rows;
use super::testing::{ENTROPY, Folder};
use diesel::sql_types::Text;
use std::sync::Arc;

const ME: [&str; 2] = ["70000@lid", "490000@s.whatsapp.net"];
const ANA: [&str; 2] = ["71111@lid", "491111@s.whatsapp.net"];
const BEN: &str = "492222@s.whatsapp.net";
const CY: &str = "73333@lid";
const NAMES_KEY: &str = "keys/names.key.dpapi";

fn ids(jids: &[&str]) -> Ids {
    Ids::parse(jids.iter().map(|jid| Some(*jid)))
}

/// The store in `folder`, with the files kept from before restored when the account is learned.
fn open(folder: &Folder) -> Ingest {
    let ingest = Ingest::new(Arc::new(folder.open()));
    if folder.0.join(FILE).exists() {
        ingest.restore_names_from(folder.0.clone());
    }
    ingest
}

/// Gives each person (IDs, chosen name) to the store.
async fn add(ingest: &Ingest, people: &[(&[&str], &str)]) {
    let people: Vec<(Ids, String)> = people.iter().map(|(jids, name)| (ids(jids), (*name).to_owned())).collect();
    let adding = move |b: &mut super::batch::Batch| {
        for (ids, name) in &people {
            let person = identity::person(b, ids)?.expect("a person");
            identity::set_name(b, person, Name::Push, Some(name))?;
        }
        Ok(())
    };
    ingest.write(adding).await.expect("added");
}

/// The account the app links, as a received message tells it.
async fn link(ingest: &Ingest, me: &[&str]) {
    ingest.messages(ids(me), Vec::new()).await.expect("the link goes on");
}

/// Every person but the user, as "ID=name".
async fn names(ingest: &Ingest) -> Vec<String> {
    let query = "SELECT coalesce(pn, lid) || '=' || coalesce(push_name, '-') FROM person WHERE person_id <> 0 ORDER BY 1";
    ingest.store().read(|c| rows::<Text, String>(c, query, &[])).await.expect("read")
}

/// The old account with Ana, Ben and Cy, then "Link again" as the app does it.
async fn old_account_then_link_again(folder: &Folder) {
    let ingest = open(folder);
    link(&ingest, &ME).await;
    add(&ingest, &[(&ANA, "Ana"), (&[BEN], "Ben"), (&[CY], "Cy")]).await;
    ingest.store().close().await;
    drop(ingest);
    forget_account(&folder.0, ENTROPY).expect("forgotten");
}

fn kept(folder: &Folder) -> bool {
    folder.0.join(FILE).exists()
}

#[tokio::test]
async fn the_same_account_gets_back_only_the_names_it_is_missing() {
    let folder = Folder::new("names-same");
    old_account_then_link_again(&folder).await;
    assert!(kept(&folder), "the names were kept");
    assert!(!folder.database().exists() && !folder.key_file().exists(), "the account's files went as before");

    let ingest = open(&folder);
    // The new link knows Ana by her LID only, and Ben already wrote with a newer name.
    add(&ingest, &[(&[ANA[0]], ""), (&[BEN], "Benny")]).await;
    link(&ingest, &ME).await;
    assert_eq!(
        names(&ingest).await,
        ["492222@s.whatsapp.net=Benny", "71111@lid=Ana", "73333@lid=Cy"].map(str::to_owned),
        "Ana's name comes back, her number isn't added (the new link didn't say it); Ben keeps the newer one; Cy is added"
    );
    assert!(!kept(&folder) && !folder.0.join(NAMES_KEY).exists(), "used once, then deleted with its key");
}

#[tokio::test]
async fn another_account_gets_none_and_the_file_goes() {
    for (n, me) in [["79999@lid", "499999@s.whatsapp.net"], ["79999@lid", ME[1]]].iter().enumerate() {
        let folder = Folder::new(&format!("names-other-{n}"));
        old_account_then_link_again(&folder).await;
        let ingest = open(&folder);
        link(&ingest, me).await;
        assert!(names(&ingest).await.is_empty(), "case {n}: no name of the other account; a new LID is a new account");
        assert!(!kept(&folder) && !folder.0.join(NAMES_KEY).exists(), "case {n}: deleted");
    }
}

#[tokio::test]
async fn a_link_that_never_finished_keeps_the_older_file() {
    let folder = Folder::new("names-unfinished");
    old_account_then_link_again(&folder).await;
    // Link again, nobody scans the code, Link again once more.
    let ingest = open(&folder);
    ingest.store().close().await;
    drop(ingest);
    forget_account(&folder.0, ENTROPY).expect("forgotten");
    assert!(kept(&folder), "the store never knew its account, so the older file stays");

    let ingest = open(&folder);
    link(&ingest, &ME).await;
    assert_eq!(names(&ingest).await.len(), 3);
}

#[tokio::test]
async fn a_damaged_or_missing_file_never_stops_the_link() {
    type Damage = fn(&Folder);
    let damages: [(&str, Damage); 5] = [
        ("garbage", |folder| std::fs::write(folder.0.join(FILE), [7u8; 5000]).expect("written")),
        ("empty", |folder| std::fs::write(folder.0.join(FILE), []).expect("written")),
        ("too large", |folder| {
            std::fs::OpenOptions::new().write(true).open(folder.0.join(FILE)).and_then(|f| f.set_len(LARGEST + 1)).expect("grown")
        }),
        ("key missing", |folder| std::fs::remove_file(folder.0.join(NAMES_KEY)).expect("removed")),
        ("key damaged", |folder| std::fs::write(folder.0.join(NAMES_KEY), [1u8; 200]).expect("written")),
    ];
    for (name, damage) in damages {
        let folder = Folder::new(&format!("names-damaged-{}", name.replace(' ', "-")));
        old_account_then_link_again(&folder).await;
        damage(&folder);
        let ingest = open(&folder);
        link(&ingest, &ME).await;
        assert!(names(&ingest).await.is_empty(), "{name}: nothing from it");
        assert!(!kept(&folder), "{name}: deleted");
    }
    // No file at all: nothing happens.
    let folder = Folder::new("names-none");
    let ingest = open(&folder);
    link(&ingest, &ME).await;
    assert!(names(&ingest).await.is_empty());
}

#[tokio::test]
async fn a_crash_halfway_through_linking_again_loses_nothing_else() {
    // Before: a crash while a file was written left half of one.
    let folder = Folder::new("names-crash-writing");
    std::fs::write(folder.0.join("names.db.tmp"), [3u8; 4096]).expect("written");
    std::fs::write(folder.0.join("names.db.tmp-journal"), [3u8; 512]).expect("written");
    old_account_then_link_again(&folder).await;
    assert!(!folder.0.join("names.db.tmp").exists() && !folder.0.join("names.db.tmp-journal").exists());
    let ingest = open(&folder);
    link(&ingest, &ME).await;
    assert_eq!(names(&ingest).await.len(), 3, "the whole file was written again");

    // Between: the names were kept, then the PC went off before the account's files were deleted.
    let folder = Folder::new("names-crash-between");
    let ingest = open(&folder);
    link(&ingest, &ME).await;
    add(&ingest, &[(&ANA, "Ana")]).await;
    ingest.store().close().await;
    drop(ingest);
    assert!(names::keep(&folder.0, &folder.key().expect("key")).expect("kept"));
    forget_account(&folder.0, ENTROPY).expect("Link again once more");
    let ingest = open(&folder);
    link(&ingest, &ME).await;
    assert_eq!(names(&ingest).await, ["491111@s.whatsapp.net=Ana"].map(str::to_owned));

    // After: the names were filled in, then the PC went off before the file was deleted.
    let folder = Folder::new("names-crash-after");
    old_account_then_link_again(&folder).await;
    let copy = |from: &str, to: &str| std::fs::copy(folder.0.join(from), folder.0.join(to)).expect("copied");
    copy(FILE, "names.copy");
    copy(NAMES_KEY, "names-key.copy");
    let ingest = open(&folder);
    add(&ingest, &[(&[BEN], "Benny")]).await;
    link(&ingest, &ME).await;
    let first = names(&ingest).await;
    ingest.store().close().await;
    drop(ingest);
    copy("names.copy", FILE);
    copy("names-key.copy", NAMES_KEY);
    let ingest = open(&folder);
    link(&ingest, &ME).await;
    assert_eq!(names(&ingest).await, first, "filling in twice changes nothing");
    assert!(!kept(&folder));
}

#[tokio::test]
async fn a_full_sign_out_deletes_the_file_and_its_key() {
    let folder = Folder::new("names-sign-out");
    old_account_then_link_again(&folder).await;
    names::discard(&folder.0).expect("deleted");
    assert!(!kept(&folder) && !folder.0.join(NAMES_KEY).exists());
    let ingest = open(&folder);
    link(&ingest, &ME).await;
    assert!(names(&ingest).await.is_empty());
}

#[tokio::test]
async fn the_file_is_encrypted_and_a_store_it_cant_read_is_still_forgotten() {
    let folder = Folder::new("names-encrypted");
    old_account_then_link_again(&folder).await;
    let bytes = std::fs::read(folder.0.join(FILE)).expect("read");
    assert!(!bytes.starts_with(b"SQLite format 3"), "not a plain database");
    assert!(!bytes.windows(3).any(|w| w == b"Ana") && !bytes.windows(6).any(|w| w == b"491111"), "no name or number in it");

    // The store's key can't be unwrapped (another app's entropy): no names, the account still goes.
    let folder = Folder::new("names-unreadable-store");
    let ingest = open(&folder);
    link(&ingest, &ME).await;
    add(&ingest, &[(&ANA, "Ana")]).await;
    ingest.store().close().await;
    drop(ingest);
    forget_account(&folder.0, b"another entropy").expect("forgotten");
    assert!(!kept(&folder) && !folder.database().exists() && !folder.key_file().exists());
}

/// C3b retest 3: WhatsApp's server sent a group member's partly hidden number as their name, and the
/// chat showed it with "~". It is never stored as a name, from anywhere, nor kept across "Link again".
#[tokio::test]
async fn a_hidden_number_is_never_kept_as_a_name() {
    for masked in ["+91·······61", "~+91 •••• ••61", "+44\u{00A0}∙∙∙∙ ∙∙07", "(+1) ●●●-●●●-1234"] {
        assert!(identity::masked_number(masked), "{masked}");
    }
    for name in ["Ana", "Ana · Work", "2024", "•", "Ana 07 ••", "★ 12 ★", "+91 98765 43210"] {
        assert!(!identity::masked_number(name), "{name}");
    }

    let folder = Folder::new("names-masked");
    let ingest = open(&folder);
    link(&ingest, &ME).await;
    add(&ingest, &[(&ANA, "+91·······61"), (&[BEN], "Ben")]).await;
    add(&ingest, &[(&[BEN], "+49 ••••22")]).await;
    assert_eq!(names(&ingest).await, ["491111@s.whatsapp.net=-", "492222@s.whatsapp.net=Ben"], "a real name stays");
    let query = "SELECT coalesce(pn, lid) || '=' || coalesce(hidden_number, '-') FROM person WHERE person_id <> 0 ORDER BY 1";
    let hidden = ingest.store().read(|c| rows::<Text, String>(c, query, &[])).await.expect("read");
    assert_eq!(hidden, ["491111@s.whatsapp.net=+91·······61", "492222@s.whatsapp.net=+49 ••••22"], "kept apart, to show only without a name");
    let shown = format!("SELECT {} FROM person AS p WHERE p.person_id <> 0 ORDER BY p.person_id", super::query::person("p.person_id", "p"));
    let people = ingest.store().read(move |c| rows::<super::query::PersonColumns, super::query::Person>(c, &shown, &[])).await.expect("read");
    let hidden: Vec<_> = people.iter().map(|person| person.hidden_number.as_deref()).collect();
    assert_eq!(hidden, [Some("+91·······61"), None], "Ben has a name");
    let filled = ingest.write(|b| identity::fill_push_name(b, &ids(&ANA), "+91·······61")).await.expect("written");
    assert!(!filled, "nor from the names file");
    ingest.store().close().await;
}