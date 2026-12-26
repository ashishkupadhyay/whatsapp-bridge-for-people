//! A session without WhatsApp: the network leads nowhere, the server is made up, and so is the data
//! (SEC-REL-03).

use super::recover::{NoAnswer, Server, compare, keep_complete};
use super::status::Phase;
use super::*;
use crate::engine::ingest::{app_state, groups};
use crate::engine::store::is_plain;
use crate::engine::testing::{ENTROPY, Folder, confirm, kill_folder, number, run_and_kill};
use diesel::connection::SimpleConnection;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use whatsapp_rust::features::GroupMetadata;
use whatsapp_rust::http::{HttpRequest, HttpResponse};
use whatsapp_rust::store::traits::AppSyncStore;
use whatsapp_rust::transport::{Transport, TransportEvent};
use whatsapp_rust::types::events::{AppStateApplied, ContactUpdate};
use whatsapp_rust::wacore::appstate::hash::HashState;
use whatsapp_rust::waproto::whatsapp::sync_action_value::ContactAction;
use whatsapp_rust::{Jid, WAPatchName, anyhow, async_channel, async_trait, chrono};

/// No network. Counts how often someone tried.
#[derive(Clone, Default)]
pub(crate) struct Nowhere(pub(crate) Arc<AtomicUsize>);

#[async_trait]
impl TransportFactory for Nowhere {
    async fn create_transport(
        &self,
    ) -> Result<(Arc<dyn Transport>, async_channel::Receiver<TransportEvent>), anyhow::Error> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(anyhow::anyhow!("no network"))
    }
}

#[async_trait]
impl HttpClient for Nowhere {
    async fn execute(&self, _: HttpRequest) -> anyhow::Result<HttpResponse> {
        Err(anyhow::anyhow!("no network"))
    }
}

pub(crate) fn nowhere(network: &Nowhere) -> Network<Nowhere, Nowhere> {
    Network { sockets: network.clone(), http: network.clone() }
}

pub(super) async fn start(folder: &Folder, network: &Nowhere) -> Session {
    let network = nowhere(network);
    Session::start(&folder.0, ENTROPY, network).await.expect("starts")
}

async fn one(ingest: &Ingest, sql: &'static str) -> i64 {
    ingest.store().read(move |c| number(c, sql)).await.expect("a number")
}

#[tokio::test]
async fn a_session_without_a_network_keeps_trying_and_closes() {
    let folder = Folder::new("session");
    let network = Nowhere::default();
    let tries = |at_least: usize| {
        let count = network.0.clone();
        async move {
            while count.load(Ordering::SeqCst) < at_least {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    };
    for _ in 0..2 {
        network.0.store(0, Ordering::SeqCst);
        let session = start(&folder, &network).await;
        assert!(*session.status().borrow() == Status::START);
        timeout(Duration::from_secs(30), tries(2)).await.expect("tries again");
        session.reconnect_now();
        timeout(Duration::from_secs(30), tries(3)).await.expect("and again");
        let (ingest, mut committed) = (session.ingest.clone(), session.committed());
        committed.borrow_and_update();
        ingest.write(|b| Ok(b.count("test"))).await.expect("stored");
        assert!(committed.has_changed().expect("open"), "whoever shows data hears of it");
        timeout(Duration::from_secs(15), session.shut_down()).await.expect("closes");
        // The library may still hold the hook. It gets no confirmation any more, so WhatsApp keeps
        // the message.
        assert!(matches!(ingest.store().read(|_| Ok(())).await, Err(StoreError::Stopped)));
        let after = network.0.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(network.0.load(Ordering::SeqCst), after, "nobody tries any more");
    }
    for database in [folder.database(), folder.device_database()] {
        assert!(database.exists() && !is_plain(&database), "{database:?}");
    }
}

/// The only test that talks to WhatsApp: as a PC that isn't linked to any account it gets the code
/// that a phone would scan. Nobody scans it, and it isn't shown.
#[tokio::test]
#[ignore = "connects to WhatsApp, without an account"]
async fn whatsapp_gives_a_code_to_link_with() {
    let folder = Folder::new("session-real");
    let session = Session::start(&folder.0, ENTROPY, Network::real()).await.expect("starts");
    let mut status = session.status();
    let linking = status.wait_for(|status| matches!(&status.phase, Phase::Linking { code, .. } if !code.is_empty()));
    assert!(timeout(Duration::from_secs(60), linking).await.is_ok_and(|status| status.is_ok()), "no code came");
    session.shut_down().await;
}

#[tokio::test]
async fn without_its_key_nothing_is_opened_or_changed() {
    let folder = Folder::new("session-key");
    let network = Nowhere::default();
    start(&folder, &network).await.shut_down().await;
    let files = || [folder.database(), folder.device_database()].map(|file| std::fs::read(file).expect("file"));
    let before = files();
    std::fs::remove_file(folder.key_file()).expect("remove");
    let network = Network { sockets: network.clone(), http: network };
    let again = Session::start(&folder.0, ENTROPY, network).await;
    assert!(matches!(again.err(), Some(SessionError::Store(StoreError::KeyLost))));
    assert!(!folder.key_file().exists() && files() == before);
}

fn contact(n: u64) -> Arc<Event> {
    let jid: Jid = format!("49{n:06}@s.whatsapp.net").parse().expect("ID");
    let action = ContactAction { full_name: Some(format!("Contact {n}")), ..Default::default() };
    let update = ContactUpdate::builder().jid(jid).timestamp(chrono::DateTime::from_timestamp(1, 0).expect("time"));
    Arc::new(Event::ContactUpdate(update.action(Box::new(action)).from_full_sync(false).build()))
}

fn page(from: u64, version: u64) -> Arc<Event> {
    let page = AppStateApplied::builder().collection("regular".into()).from(from).version(version).build();
    Arc::new(Event::AppStateApplied(page))
}

const GROUP: &str = "123456@g.us";
const LEFT: &str = "654321@g.us";

/// Answers the second time it is asked.
struct MadeUp<'a> {
    ingest: &'a Ingest,
    asked: Mutex<Vec<String>>,
}

impl MadeUp<'_> {
    fn note(&self, what: String) -> usize {
        let mut asked = self.asked.lock().expect("asked");
        asked.push(what);
        asked.iter().filter(|&before| before == asked.last().expect("it")).count()
    }
}

#[async_trait]
impl Server for MadeUp<'_> {
    async fn send_again(&self, collections: &[WAPatchName]) -> Result<Vec<WAPatchName>, NoAnswer> {
        if self.note(format!("{collections:?}")) == 1 {
            return Err(NoAnswer);
        }
        let Event::AppStateApplied(whole) = &*page(0, 9) else { unreachable!() };
        let whole = whole.clone();
        self.ingest.write(move |b| app_state::page_applied(b, &whole)).await?;
        // "regular_low" was "synced" too, but nothing came for it.
        Ok(collections.to_vec())
    }

    async fn groups(&self, groups: &[Jid]) -> Result<Vec<GroupMetadata>, NoAnswer> {
        if self.note(format!("{groups:?}")) == 1 {
            return Err(NoAnswer);
        }
        Ok(vec![GroupMetadata { id: GROUP.parse().expect("ID"), subject: Some("Trip".into()), ..Default::default() }])
    }
}

#[tokio::test]
async fn what_is_missing_is_asked_for_until_it_came() {
    let folder = Folder::new("session-recover");
    let store = Arc::new(folder.open());
    let ingest = Ingest::new(store.clone());
    let missing = [("regular".to_owned(), 9), ("regular_low".to_owned(), 2)];
    ingest.write(move |b| app_state::compare(b, &missing)).await.expect("compared");
    let new_groups = format!("INSERT INTO chat (kind, jid) VALUES (1, '{GROUP}'), (1, '{LEFT}')");
    ingest.store().write(move |c| Ok(c.batch_execute(&new_groups)?)).await.expect("groups");

    let server = MadeUp { ingest: &ingest, asked: Mutex::default() };
    let (status, connected) = watch::channel(Status::START);
    let (stop, stopping) = watch::channel(false);
    let steps = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(server.asked.lock().expect("asked").is_empty(), "not connected yet");
        tokio::time::pause();
        status.send_replace(Status { phase: Phase::Connected, catching_up: 0 });
        while one(&ingest, "SELECT count(*) FROM chat WHERE members_known <> 1").await > 0 {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        // Something new is stored: it looks again, and finds nothing to ask for.
        ingest.write(|b| Ok(b.count("test"))).await.expect("write");
        tokio::time::sleep(Duration::from_secs(60)).await;
        stop.send_replace(true);
    };
    tokio::join!(keep_complete(&ingest, &server, connected, stopping), steps);
    assert_eq!(one(&ingest, "SELECT version FROM app_state_version WHERE collection = 'regular'").await, 9);
    assert_eq!(one(&ingest, "SELECT count(*) FROM chat WHERE title = 'Trip'").await, 1);
    let left = ingest.store().read(|c| Ok((app_state::behind(c)?, groups::unknown(c, 9)?))).await.expect("read");
    assert_eq!(left, (vec!["regular_low".to_owned()], vec![]), "the next start tries that one again");
    let asked = server.asked.into_inner().expect("asked");
    let collections = asked.iter().filter(|asked| asked.contains("Regular")).count();
    assert_eq!((collections, asked.len()), (2, 4), "{asked:?}");
}

#[tokio::test]
async fn a_collection_that_never_came_is_asked_for() {
    let folder = Folder::new("session-never-came");
    let library = device_store::open(&folder.device_database(), folder.key().expect("key")).await.expect("library");
    let ingest = Ingest::new(Arc::new(folder.open()));
    let came = async |collection: &'static str| {
        library.set_version(collection, HashState { version: 3, ..Default::default() }).await.expect("saved");
        let page = AppStateApplied::builder().collection(collection.into()).from(0).version(3).build();
        ingest.write(move |b| app_state::page_applied(b, &page)).await.expect("stored");
    };
    // Before the critical ones are there the others haven't been asked for yet.
    came("regular").await;
    compare(&ingest, &library).await.expect("compared");
    assert!(ingest.store().read(app_state::behind).await.expect("read").is_empty());
    // As on Ashish's PC: everything but one.
    for collection in ["critical_block", "critical_unblock_low", "regular_high"] {
        came(collection).await;
    }
    compare(&ingest, &library).await.expect("compared");
    assert_eq!(ingest.store().read(app_state::behind).await.expect("read"), ["regular_low"]);
}
/// Not a test of its own: the app that `killed_while_changes_come_every_one_is_known` kills.
#[tokio::test]
#[ignore = "started by killed_while_changes_come_every_one_is_known"]
async fn kill_target() {
    let Some(folder) = kill_folder() else { return };
    let library = device_store::open(&folder.device_database(), folder.key().expect("key")).await.expect("library");
    let ingest = Ingest::new(Arc::new(folder.open()));
    let (inbox, events) = Ingest::inbox();
    let (_stop, stopping) = watch::channel(false);
    let changes = async {
        let first = version(&library).await;
        for n in first + 1.. {
            // As the library does it: first its own version, then the events.
            library.set_version("regular", HashState { version: n, ..Default::default() }).await.expect("saved");
            confirm(n as i64);
            inbox.handle_event(contact(n));
            inbox.handle_event(page(n - 1, n));
        }
    };
    tokio::join!(changes, ingest.run(events, stopping));
}

async fn version(library: &impl AppSyncStore) -> u64 {
    library.get_version("regular").await.expect("read").map_or(0, |state| state.version)
}

#[tokio::test]
async fn killed_while_changes_come_every_one_is_known() {
    let folder = Folder::new("session-kill");
    let mut missed = 0;
    for round in 0..20u64 {
        let app = "engine::session::tests::kill_target";
        run_and_kill(app, &folder, Duration::from_millis(round * 17 % 200)).expect("the app saved something");
        let library = device_store::open(&folder.device_database(), folder.key().expect("key")).await.expect("library");
        let ingest = Ingest::new(Arc::new(folder.open()));
        compare(&ingest, &library).await.expect("compared");
        let version = version(&library).await;
        let names = one(&ingest, "SELECT count(*) FROM person WHERE saved_name IS NOT NULL").await as u64;
        if ingest.store().read(app_state::behind).await.expect("read").is_empty() {
            assert_eq!(names, version, "round {round}: nothing is missing, it says");
        } else {
            missed += 1;
            // WhatsApp sends the whole collection.
            let (inbox, events) = Ingest::inbox();
            (1..=version).map(contact).chain([page(0, version)]).for_each(|event| inbox.handle_event(event));
            drop(inbox);
            ingest.run(events, watch::channel(false).1).await;
            assert!(ingest.store().read(app_state::behind).await.expect("read").is_empty());
            assert_eq!(one(&ingest, "SELECT count(*) FROM person WHERE saved_name IS NOT NULL").await as u64, version);
        }
        ingest.store().close().await;
    }
    assert!(missed >= 3, "only {missed} kills came between the library and the store");
}

/// Answers every request at once, and remembers when each request about groups came and its size.
#[derive(Default)]
struct Counting {
    asks: Mutex<Vec<(tokio::time::Instant, usize)>>,
}

#[async_trait]
impl Server for Counting {
    async fn send_again(&self, collections: &[WAPatchName]) -> Result<Vec<WAPatchName>, NoAnswer> {
        Ok(collections.to_vec())
    }

    async fn groups(&self, groups: &[Jid]) -> Result<Vec<GroupMetadata>, NoAnswer> {
        self.asks.lock().expect("asks").push((tokio::time::Instant::now(), groups.len()));
        Ok(groups.iter().map(|id| GroupMetadata { id: id.clone(), ..Default::default() }).collect())
    }
}

#[tokio::test]
async fn after_a_store_step_groups_are_asked_a_few_at_a_time_once_the_start_settled() {
    let folder = Folder::new("session-many-groups");
    let ingest = Ingest::new(Arc::new(folder.open()));
    let made_up: Vec<String> = (0..45).map(|n| format!("('1', '1203630000000000{n:02}@g.us')")).collect();
    let new_groups = format!("INSERT INTO chat (kind, jid) VALUES {}", made_up.join(", "));
    ingest.store().write(move |c| Ok(c.batch_execute(&new_groups)?)).await.expect("groups");

    let server = Counting::default();
    let (status, connected) = watch::channel(Status::START);
    let (stop, stopping) = watch::channel(false);
    let mut settled = None;
    let steps = async {
        tokio::time::pause();
        status.send_replace(Status { phase: Phase::Connected, catching_up: 3 });
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert!(server.asks.lock().expect("asks").is_empty(), "not while waiting messages still come in");
        settled = Some(tokio::time::Instant::now());
        status.send_replace(Status { phase: Phase::Connected, catching_up: 0 });
        while one(&ingest, "SELECT count(*) FROM chat WHERE kind = 1 AND members_known <> 1").await > 0 {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        stop.send_replace(true);
    };
    tokio::join!(keep_complete(&ingest, &server, connected, stopping), steps);

    let asks = server.asks.into_inner().expect("asks");
    let sizes: Vec<usize> = asks.iter().map(|(_, size)| *size).collect();
    assert_eq!(sizes, [20, 20, 5]);
    let settled = settled.expect("settled");
    assert!(asks[0].0 - settled >= Duration::from_secs(10), "the start settles first");
    for pair in asks.windows(2) {
        assert!(pair[1].0 - pair[0].0 >= Duration::from_secs(5), "a pause between requests");
    }
}