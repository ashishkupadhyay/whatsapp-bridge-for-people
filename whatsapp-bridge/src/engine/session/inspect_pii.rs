//! Whether the repositories hold anything of the user's (25 Dec: a real phone number was found in a
//! comment by eye). Not run by `cargo test`: run it with `--ignored`, `PEOPLE_INSPECT_FOLDER` set as
//! for `inspect.rs`, and `PEOPLE_PII_DIR` set to a folder with, per repository, `<name>-history.txt`
//! (`git log --all -p --format="@@C %h %ad"`), `<name>-messages.txt` (the same with `%B`) and
//! `<name>-files.txt` (`git ls-files`) plus `<name>-root.txt` (the working folder). Every number, ID
//! and name in them is compared with the store's. It writes where each match is, never the value,
//! to `matches.txt` in that folder, and prints counts only (SEC-REL-04).

use super::inspect::open_copy;
use crate::engine::store::StoreError;
use crate::engine::store::sql::rows;
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

struct Known {
    numbers: HashSet<String>,
    /// A number without its country code: the last 1 to 3 digits of a known one dropped from the front.
    shorter: HashSet<String>,
    ids: HashSet<String>,
    names: Vec<String>,
}

fn digits_of(jid: &str) -> Vec<String> {
    let user = jid.split('@').next().unwrap_or_default();
    let user = user.split(':').next().unwrap_or_default();
    let mut out: Vec<String> = user.split('-').filter(|part| part.len() >= 7 && part.bytes().all(|b| b.is_ascii_digit())).map(str::to_owned).collect();
    let all: String = user.chars().filter(char::is_ascii_digit).collect();
    if all.len() >= 7 {
        out.push(all);
    }
    out
}

async fn known() -> Known {
    let store = open_copy();
    let lists = store
        .read(|c: &mut SqliteConnection| {
            let jids = rows::<Text, String>(c, "SELECT jid FROM person_jid UNION SELECT jid FROM chat WHERE jid IS NOT NULL
                UNION SELECT pn FROM person WHERE pn IS NOT NULL UNION SELECT lid FROM person WHERE lid IS NOT NULL", &[])?;
            let ids = rows::<Text, String>(c, "SELECT upper(wa_id) FROM message WHERE length(wa_id) >= 12
                UNION SELECT upper(quoted_wa_id) FROM message WHERE length(quoted_wa_id) >= 12", &[])?;
            let names = rows::<Text, String>(c, "SELECT saved_name FROM person WHERE saved_name IS NOT NULL UNION SELECT verified_name FROM person WHERE verified_name IS NOT NULL
                UNION SELECT push_name FROM person WHERE push_name IS NOT NULL UNION SELECT title FROM chat WHERE title IS NOT NULL
                UNION SELECT first_name FROM person WHERE first_name IS NOT NULL", &[])?;
            Ok::<_, StoreError>((jids, ids, names))
        })
        .await
        .expect("read");
    store.close().await;
    let (jids, ids, names) = lists;
    let numbers: HashSet<String> = jids.iter().flat_map(|jid| digits_of(jid)).collect();
    let shorter = numbers.iter().filter(|n| n.len() >= 10).flat_map(|n| (1..=3).map(move |cut| n[cut..].to_owned())).collect();
    // Each name whole, and its first word alone: a first name copied into a comment or a test (e4, 2 Jan
    // 2027: a contact's first name from a retest had been in a comment and a test since C4).
    let mut names: Vec<String> = names
        .iter()
        .map(|n| n.trim().trim_start_matches('~').trim().to_lowercase())
        .flat_map(|n| {
            let first = n.split_whitespace().next().unwrap_or_default().to_owned();
            [n, first]
        })
        .filter(|n| n.chars().count() >= 4)
        .collect();
    names.sort();
    names.dedup();
    Known { numbers, shorter, ids: ids.into_iter().collect(), names }
}

/// Where a line is: repository, what it is (a commit's change, its message, or a file now), date, path.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Place {
    repo: String,
    what: &'static str,
    date: String,
    path: String,
}

struct Corpus {
    lines: Vec<(usize, String)>,
    places: Vec<Place>,
}

fn place(corpus: &mut Corpus, place: Place) -> usize {
    if corpus.places.last() != Some(&place) {
        corpus.places.push(place);
    }
    corpus.places.len() - 1
}

fn read_text(path: &Path) -> String {
    std::fs::read(path).map(|bytes| String::from_utf8_lossy(&bytes).into_owned()).unwrap_or_default()
}

fn load(dir: &Path) -> Corpus {
    let mut corpus = Corpus { lines: Vec::new(), places: Vec::new() };
    for repo in ["People", "native"] {
        for (file, what) in [("history", "commit"), ("messages", "message")] {
            let text = read_text(&dir.join(format!("{repo}-{file}.txt")));
            let (mut date, mut path) = (String::new(), String::new());
            for line in text.lines() {
                if let Some(rest) = line.strip_prefix("@@C ") {
                    date = rest.split(' ').nth(1).unwrap_or_default().to_owned();
                    path = if what == "message" { "(commit message)".into() } else { String::new() };
                    continue;
                }
                if what == "commit" {
                    if let Some(p) = line.strip_prefix("+++ b/").or_else(|| line.strip_prefix("--- a/")) {
                        path = p.to_owned();
                        continue;
                    }
                    if !(line.starts_with('+') || line.starts_with('-')) || line.starts_with("+++") || line.starts_with("---") {
                        continue;
                    }
                }
                let at = place(&mut corpus, Place { repo: repo.into(), what, date: date.clone(), path: path.clone() });
                corpus.lines.push((at, line.to_owned()));
            }
        }
        let root = PathBuf::from(read_text(&dir.join(format!("{repo}-root.txt"))).trim());
        for file in read_text(&dir.join(format!("{repo}-files.txt"))).lines() {
            let Ok(bytes) = std::fs::read(root.join(file)) else { continue };
            if bytes.contains(&0) {
                continue;
            }
            let at = place(&mut corpus, Place { repo: repo.into(), what: "file now", date: String::new(), path: file.to_owned() });
            for line in String::from_utf8_lossy(&bytes).lines() {
                corpus.lines.push((at, line.to_owned()));
            }
        }
    }
    corpus
}

/// Phone-like runs: digits with single spaces, dashes, dots or brackets between, a `+` before.
fn number_runs(line: &str) -> Vec<String> {
    let mut out = Vec::new();
    let (mut run, mut grouped, mut gap) = (String::new(), String::new(), 0);
    let flush = |run: &mut String, grouped: &mut String, out: &mut Vec<String>| {
        for candidate in [std::mem::take(run), std::mem::take(grouped)] {
            if (7..=20).contains(&candidate.len()) && !out.contains(&candidate) {
                out.push(candidate);
            }
        }
    };
    for ch in line.chars() {
        if ch.is_ascii_digit() {
            run.push(ch);
            grouped.push(ch);
            gap = 0;
        } else if matches!(ch, ' ' | '-' | '.' | '(' | ')') && !grouped.is_empty() && gap == 0 {
            if run.len() >= 7 {
                let r = std::mem::take(&mut run);
                if !out.contains(&r) && r.len() <= 20 {
                    out.push(r);
                }
            }
            run.clear();
            gap = 1;
        } else {
            flush(&mut run, &mut grouped, &mut out);
            gap = 0;
        }
    }
    flush(&mut run, &mut grouped, &mut out);
    out
}

fn hex_ids(line: &str) -> Vec<String> {
    line.split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|w| w.len() >= 12 && w.bytes().all(|b| b.is_ascii_hexdigit()) && w.bytes().any(|b| b.is_ascii_alphabetic()))
        .map(str::to_uppercase)
        .collect()
}

#[tokio::test]
#[ignore = "compares the repositories with a copy of the app's store; see the file's comment"]
async fn personal_values() {
    let dir = PathBuf::from(std::env::var("PEOPLE_PII_DIR").expect("PEOPLE_PII_DIR"));
    let known = known().await;
    let corpus = load(&dir);
    println!("store: {} numbers, {} message IDs, {} names; corpus: {} lines in {} places", known.numbers.len(), known.ids.len(), known.names.len(), corpus.lines.len(), corpus.places.len());

    // value -> (kind, places)
    let mut found: BTreeMap<String, (&'static str, Vec<usize>)> = BTreeMap::new();
    let mut words: HashMap<String, Vec<usize>> = HashMap::new();
    for (index, (at, line)) in corpus.lines.iter().enumerate() {
        for number in number_runs(line) {
            let kind = if known.numbers.contains(&number) { Some("number") } else if number.len() >= 8 && known.shorter.contains(&number) { Some("number without country code") } else { None };
            if let Some(kind) = kind {
                found.entry(number).or_insert((kind, Vec::new())).1.push(*at);
            }
        }
        for id in hex_ids(line) {
            if known.ids.contains(&id) {
                found.entry(id).or_insert(("message ID", Vec::new())).1.push(*at);
            }
        }
        for word in line.to_lowercase().split(|c: char| !c.is_alphanumeric()).filter(|w| w.chars().count() >= 3) {
            let lines = words.entry(word.to_owned()).or_default();
            if lines.last() != Some(&index) && lines.len() < 5000 {
                lines.push(index);
            }
        }
    }
    for name in &known.names {
        let parts: Vec<&str> = name.split(|c: char| !c.is_alphanumeric()).filter(|w| !w.is_empty()).collect();
        let Some(first) = parts.iter().max_by_key(|w| w.chars().count()) else { continue };
        let Some(lines) = words.get(*first) else { continue };
        for &index in lines {
            let (at, line) = &corpus.lines[index];
            let lower = line.to_lowercase();
            let hit = lower.match_indices(name.as_str()).any(|(start, _)| {
                let before = lower[..start].chars().next_back().is_none_or(|c| !c.is_alphanumeric());
                let after = lower[start + name.len()..].chars().next().is_none_or(|c| !c.is_alphanumeric());
                before && after
            });
            if hit {
                found.entry(format!("name:{name}")).or_insert(("name", Vec::new())).1.push(*at);
            }
        }
    }

    let mut report = String::new();
    let mut summary: BTreeMap<String, usize> = BTreeMap::new();
    for (n, (value, (kind, places))) in found.iter().enumerate() {
        let mut places: Vec<&Place> = places.iter().map(|&at| &corpus.places[at]).collect();
        places.sort();
        places.dedup();
        let shape = if *kind == "name" {
            let name = value.trim_start_matches("name:");
            format!("{} chars, {} words, in {} places", name.chars().count(), name.split_whitespace().count(), places.len())
        } else {
            format!("{} chars, in {} places", value.len(), places.len())
        };
        let _ = writeln!(report, "v{n} {kind} ({shape})");
        for p in &places {
            let _ = writeln!(report, "    {} {} {} {}", p.repo, p.what, p.date, p.path);
            *summary.entry(format!("{} {kind}", p.repo)).or_default() += 1;
        }
    }
    std::fs::write(dir.join("matches.txt"), report).expect("write");
    println!("distinct values found: {}", found.len());
    for (what, count) in summary {
        println!("  {what}: {count} places");
    }
}