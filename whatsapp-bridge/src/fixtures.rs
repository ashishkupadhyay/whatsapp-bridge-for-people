//! Fixture recorder for replay tests (plan-09 stage A3, REL-TEST-02).
//!
//! Compiled only with the `fixture-recorder` feature (and for tests), so the shipping DLL has
//! none of it (SEC-REL-01). Even then it records nothing unless `record-fixtures.txt` lies next
//! to the session database. That file names the folder to write to and is deleted when the
//! recording starts, so each recording is asked for and lasts one run of the app.
//!
//! A recording is a folder with `events.jsonl` (one event per line, in the order the library
//! delivered them) and one `history-NNNN.pb` per history chunk (a `HistorySync` protobuf).
//!
//! Everything is scrubbed before it is written, and the rule is deny by default:
//! - Protobufs are walked with WhatsApp's own schema. Text becomes filler of the same length,
//!   bytes (media keys, hashes, thumbnails) become random-looking bytes, coordinates become 0,
//!   numbers are kept only for names on a list (times, counts, sizes), unknown fields are dropped.
//! - People, groups, names and message IDs become made-up ones. The same person gets the same
//!   made-up number through the whole recording. The table lives in memory only.
//! - A record in which a real phone number still shows up is thrown away.
//!
//! Times are kept, because message order is what the tests are about.

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, RandomState};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use base64::Engine;
use serde_json::{Value, json};
use whatsapp_rust::prelude::*;
use whatsapp_rust::waproto;

/// The switch. The Release build of the app refuses a DLL that contains this name.
pub(crate) const SWITCH_FILE: &str = "record-fixtures.txt";
/// A recording stops by itself at this size.
const MAX_RECORDING_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// Thumbnails and the like are cut to this. Keys and hashes are far shorter.
const MAX_BYTES_FIELD: usize = 1024;
const MAX_DEPTH: usize = 64;

// ---------------------------------------------------------------------------------------------
// WhatsApp's schema, read from the library's compiled descriptor
// ---------------------------------------------------------------------------------------------

static DESCRIPTOR: &[u8] = include_bytes!("../../whatsapp-rust-local/waproto/src/whatsapp.desc");
static SCHEMA: LazyLock<Schema> = LazyLock::new(|| Schema::parse(DESCRIPTOR).expect("whatsapp.desc"));

#[derive(Debug, Clone)]
struct Field {
    name: String,
    /// `FieldDescriptorProto.Type`
    kind: u64,
    type_name: String,
}

struct Schema {
    messages: HashMap<String, HashMap<u64, Field>>,
}

impl Schema {
    fn parse(set: &[u8]) -> Option<Self> {
        let mut schema = Schema { messages: HashMap::new() };
        for file in fields(set) {
            let (1, Wire::Bytes(file)) = file? else { continue };
            let mut package = String::new();
            let mut messages = Vec::new();
            for f in fields(file) {
                match f? {
                    (2, Wire::Bytes(b)) => package = format!(".{}", std::str::from_utf8(b).ok()?),
                    (4, Wire::Bytes(b)) => messages.push(b),
                    _ => {}
                }
            }
            for m in messages {
                schema.add_message(&package, m)?;
            }
        }
        Some(schema)
    }

    fn add_message(&mut self, scope: &str, message: &[u8]) -> Option<()> {
        let (mut name, mut fields_of, mut nested) = (String::new(), HashMap::new(), Vec::new());
        for f in fields(message) {
            match f? {
                (1, Wire::Bytes(b)) => name = std::str::from_utf8(b).ok()?.to_string(),
                (2, Wire::Bytes(b)) => {
                    let (mut number, mut field) =
                        (0, Field { name: String::new(), kind: 0, type_name: String::new() });
                    for part in fields(b) {
                        match part? {
                            (1, Wire::Bytes(b)) => field.name = std::str::from_utf8(b).ok()?.to_string(),
                            (3, Wire::Varint(v)) => number = v,
                            (5, Wire::Varint(v)) => field.kind = v,
                            (6, Wire::Bytes(b)) => field.type_name = std::str::from_utf8(b).ok()?.to_string(),
                            _ => {}
                        }
                    }
                    fields_of.insert(number, field);
                }
                (3, Wire::Bytes(b)) => nested.push(b),
                _ => {}
            }
        }
        let full = format!("{scope}.{name}");
        for n in nested {
            self.add_message(&full, n)?;
        }
        self.messages.insert(full, fields_of);
        Some(())
    }
}

// ---------------------------------------------------------------------------------------------
// Protobuf wire format
// ---------------------------------------------------------------------------------------------

enum Wire<'a> {
    Varint(u64),
    Fixed64([u8; 8]),
    Bytes(&'a [u8]),
    Fixed32([u8; 4]),
}

/// The fields of one message. Ends with `None` inside when the bytes aren't a valid message
/// (or use groups, which WhatsApp doesn't).
fn fields(mut buf: &[u8]) -> impl Iterator<Item = Option<(u64, Wire<'_>)>> {
    let mut failed = false;
    std::iter::from_fn(move || {
        if buf.is_empty() || failed {
            return None;
        }
        let next = read_field(&mut buf);
        failed = next.is_none();
        Some(next)
    })
}

fn read_field<'a>(buf: &mut &'a [u8]) -> Option<(u64, Wire<'a>)> {
    let tag = read_varint(buf)?;
    let value = match tag & 7 {
        0 => Wire::Varint(read_varint(buf)?),
        1 => Wire::Fixed64(take(buf, 8)?.try_into().ok()?),
        2 => {
            let len = usize::try_from(read_varint(buf)?).ok()?;
            Wire::Bytes(take(buf, len)?)
        }
        5 => Wire::Fixed32(take(buf, 4)?.try_into().ok()?),
        _ => return None,
    };
    Some((tag >> 3, value))
}

fn take<'a>(buf: &mut &'a [u8], len: usize) -> Option<&'a [u8]> {
    let (head, tail) = buf.split_at_checked(len)?;
    *buf = tail;
    Some(head)
}

fn read_varint(buf: &mut &[u8]) -> Option<u64> {
    let mut value = 0u64;
    for shift in (0..70).step_by(7) {
        let (&byte, rest) = buf.split_first()?;
        *buf = rest;
        if shift < 64 {
            value |= u64::from(byte & 0x7f) << shift;
        }
        if byte & 0x80 == 0 {
            return Some(value);
        }
    }
    None
}

fn write_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn write_bytes(out: &mut Vec<u8>, number: u64, bytes: &[u8]) {
    write_varint(out, number << 3 | 2);
    write_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

// ---------------------------------------------------------------------------------------------
// Scrubbing
// ---------------------------------------------------------------------------------------------

const SERVERS: &[&str] = &[
    "s.whatsapp.net", "c.us", "lid", "g.us", "broadcast", "newsletter", "call", "bot", "hosted",
    "hosted.lid", "msgr", "interop",
];

/// Made-up stand-ins, numbered in order of first appearance.
#[derive(Default)]
struct Table(HashMap<String, u64>);

impl Table {
    fn number(&mut self, real: &str) -> u64 {
        let next = self.0.len() as u64 + 1;
        *self.0.entry(real.to_string()).or_insert(next)
    }
}

#[derive(Default)]
struct Scrubber {
    phones: Table,
    lids: Table,
    groups: Table,
    others: Table,
    names: Table,
    ids: Table,
    /// Random for each recording and never written, so scrubbed bytes can't be traced back.
    bytes_key: RandomState,
    /// Real user numbers seen so far, for `leaks`.
    real_numbers: HashSet<String>,
}

impl Scrubber {
    /// The user part of an address ("15551234567", "15551234567:12", "1555…-1600000000").
    fn user(&mut self, server: &str, user: &str) -> String {
        if user.is_empty() || user == "0" || (server == "broadcast" && user == "status") {
            return user.to_string();
        }
        // ":12" (device) and "_1" or ".0" (agent) are small numbers and matter for matching.
        let cut = user.find([':', '_', '.']).unwrap_or(user.len());
        let (base, suffix) = user.split_at(cut);
        let suffix_is_plain = suffix.chars().all(|c| c.is_ascii_digit() || ":_.".contains(c))
            && suffix.split([':', '_', '.']).all(|part| part.len() <= 3);
        let suffix = if suffix_is_plain { suffix } else { "" };
        self.note_numbers(user);

        let made_up = match server {
            "s.whatsapp.net" | "c.us" | "hosted" | "" => self.phone(base),
            "lid" | "hosted.lid" => format!("9{:014}", self.lids.number(base)),
            // Old-style group IDs hold their creator's phone number.
            "g.us" => match base.split_once('-') {
                Some((creator, _)) => {
                    let creator = self.phone(creator);
                    format!("{creator}-{}", 1_500_000_000 + self.groups.number(base))
                }
                None => format!("120363{:012}", self.groups.number(base)),
            },
            _ => format!("700{:09}", self.others.number(&format!("{server}/{base}"))),
        };
        made_up + suffix
    }

    /// +1 555 numbers: nobody has them.
    fn phone(&mut self, digits: &str) -> String {
        format!("1555{:07}", self.phones.number(digits))
    }

    fn note_numbers(&mut self, text: &str) {
        for run in text.split(|c: char| !c.is_ascii_digit()).filter(|r| r.len() >= 7) {
            self.real_numbers.insert(run.to_string());
        }
    }

    /// `message` is the protobuf type, or the event kind in JSON.
    fn string(&mut self, message: &str, field: &str, value: &str) -> String {
        if value.is_empty() || SERVERS.contains(&value) {
            return value.to_string();
        }
        if let Some((user, server)) = value.split_once('@')
            && SERVERS.contains(&server)
            && !user.contains(char::is_whitespace)
        {
            return format!("{}@{server}", self.user(server, user));
        }
        let digits = value.strip_prefix('+').unwrap_or(value);
        if digits.len() >= 5 && digits.bytes().all(|b| b.is_ascii_digit()) {
            self.note_numbers(digits);
            let plus = if digits.len() < value.len() { "+" } else { "" };
            return format!("{plus}{}", self.phone(digits));
        }

        let field = field.replace('_', "").to_ascii_lowercase();
        match field.as_str() {
            "mimetype" if is_known_mimetype(value) => value.to_string(),
            "pushname" | "name" | "fullname" | "firstname" | "displayname" | "username" | "subject"
            | "notify" | "verifiedname" | "verifiedbizname" | "newname" | "oldname" => {
                format!("Name {}", self.names.number(value))
            }
            // A reaction needs an emoji; empty (removed) was handled above.
            "text" if message.ends_with(".ReactionMessage") || message.ends_with(".Reaction") => {
                "\u{1F44D}".to_string()
            }
            f if f.ends_with("id") || f.ends_with("ids") => format!("3EB0{:016X}", self.ids.number(value)),
            _ => "x".repeat(value.chars().count()),
        }
    }

    /// Same length, and equal bytes stay equal, but nothing of the content is left.
    fn bytes(&self, value: &[u8]) -> Vec<u8> {
        let seed = self.bytes_key.hash_one(value);
        (0..value.len().min(MAX_BYTES_FIELD))
            .map(|i| if i < 64 { (seed.rotate_left(i as u32 * 7) as u8) ^ i as u8 } else { 0 })
            .collect()
    }

    /// Rewrites one protobuf message. `None` when it isn't valid.
    fn protobuf(&mut self, type_name: &str, buf: &[u8], depth: usize) -> Option<Vec<u8>> {
        if depth > MAX_DEPTH {
            return None;
        }
        let known = SCHEMA.messages.get(type_name)?;
        let mut out = Vec::with_capacity(buf.len());
        for entry in fields(buf) {
            let (number, value) = entry?;
            // Not in the schema: nobody knows what it holds, so it goes.
            let Some(field) = known.get(&number) else { continue };
            let keep = match field.kind {
                8 | 14 => true, // bool, enum
                _ => is_harmless_number(&field.name),
            };
            match (field.kind, value) {
                (9, Wire::Bytes(b)) => {
                    let Ok(text) = std::str::from_utf8(b) else { continue };
                    let text = self.string(type_name, &field.name, text);
                    write_bytes(&mut out, number, text.as_bytes());
                }
                (11, Wire::Bytes(b)) => {
                    let inner = self.protobuf(&field.type_name, b, depth + 1)?;
                    write_bytes(&mut out, number, &inner);
                }
                (12, Wire::Bytes(b)) => write_bytes(&mut out, number, &self.bytes(b)),
                (3 | 4 | 5 | 8 | 13 | 14 | 17 | 18, Wire::Varint(v)) => {
                    write_varint(&mut out, number << 3);
                    write_varint(&mut out, if keep { v } else { 0 });
                }
                // Packed lists of numbers
                (3 | 4 | 5 | 8 | 13 | 14 | 17 | 18, Wire::Bytes(mut b)) => {
                    let mut list = Vec::new();
                    while !b.is_empty() {
                        let v = read_varint(&mut b)?;
                        write_varint(&mut list, if keep { v } else { 0 });
                    }
                    write_bytes(&mut out, number, &list);
                }
                (1 | 6 | 16, Wire::Fixed64(v)) => {
                    write_varint(&mut out, number << 3 | 1);
                    out.extend_from_slice(&if keep && field.kind != 1 { v } else { [0; 8] });
                }
                (2 | 7 | 15, Wire::Fixed32(v)) => {
                    write_varint(&mut out, number << 3 | 5);
                    out.extend_from_slice(&if keep && field.kind != 2 { v } else { [0; 4] });
                }
                // Wrong wire type for the field, groups, packed fixed numbers
                _ => {}
            }
        }
        Some(out)
    }

    /// Rewrites an event the library serialised to JSON.
    fn json(&mut self, kind: &str, key: &str, value: Value) -> Value {
        match value {
            Value::Null | Value::Bool(_) => value,
            Value::Number(n) => {
                if n.is_f64() || !(is_harmless_number(key) || is_event_count(key)) { json!(0) } else { Value::Number(n) }
            }
            Value::String(s) => {
                if is_time(key, &s) || is_protocol_word(kind, key, &s) {
                    Value::String(s)
                } else {
                    Value::String(self.string(kind, key, &s))
                }
            }
            Value::Array(items) => items.into_iter().map(|v| self.json(kind, key, v)).collect(),
            Value::Object(map) => {
                // The library writes an address as an object: user, server, agent, device, integrator.
                if let (Some(Value::String(user)), Some(Value::String(server))) = (map.get("user"), map.get("server")) {
                    let user = self.user(server, user);
                    let small = |k: &str| map.get(k).and_then(Value::as_u64).filter(|v| *v < 1000).unwrap_or(0);
                    return json!({
                        "user": user,
                        "server": if SERVERS.contains(&server.as_str()) { server } else { "other" },
                        "agent": small("agent"),
                        "device": small("device"),
                        "integrator": small("integrator"),
                    });
                }
                map.into_iter()
                    // "raw" is a whole stanza as it came from the server.
                    .filter(|(k, _)| k != "raw" && is_identifier(k))
                    .map(|(k, v)| {
                        let v = self.json(kind, &k, v);
                        (k, v)
                    })
                    .collect()
            }
        }
    }

    /// The last check: does any real user number still show up?
    fn leaks(&self, output: &[u8]) -> bool {
        output
            .split(|b| !b.is_ascii_digit())
            .filter(|run| run.len() >= 7)
            .any(|run| std::str::from_utf8(run).is_ok_and(|r| self.real_numbers.contains(r)))
    }
}

fn is_identifier(key: &str) -> bool {
    key.len() <= 64 && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') && !key.starts_with(|c: char| c.is_ascii_digit())
}

/// Times, counts, sizes and versions. IDs, coordinates, colours, birthdays and keys aren't here.
fn is_harmless_number(field: &str) -> bool {
    const PARTS: &[&str] = &[
        "timestamp", "time", "seconds", "secs", "count", "duration", "length", "width", "height",
        "progress", "chunkorder", "msgorder", "index", "expir", "ephemeral", "version", "filesize",
        "dayslimit", "forwardingscore",
    ];
    let field = field.replace('_', "").to_ascii_lowercase();
    PARTS.iter().any(|p| field.contains(p))
        || matches!(field.as_str(), "pinned" | "t" | "lastsentat")
}

/// Plain counts in the sync events (`OfflineSyncPreview` and its relatives).
fn is_event_count(key: &str) -> bool {
    matches!(
        key,
        "total" | "delivered" | "app_data_changes" | "messages" | "notifications" | "receipts" | "calls" | "statuses"
    )
}

fn is_time(key: &str, value: &str) -> bool {
    key.contains("time")
        && value.len() >= 19
        && value.as_bytes()[10] == b'T'
        && value.bytes().all(|b| b.is_ascii_digit() || b"-:.+TZ".contains(&b))
}

/// Words the library or the protocol chose, such as a receipt's "Read".
fn is_protocol_word(kind: &str, key: &str, value: &str) -> bool {
    let is_word = value.len() <= 40 && value.bytes().all(|b| b.is_ascii_alphabetic() || b == b'_' || b == b'-');
    match key {
        // What a message does to another one ("1" edit, "2" pin, "7" and "8" delete).
        "edit" if matches!(value.len(), 1 | 2) && value.bytes().all(|b| b.is_ascii_digit()) => true,
        "type" | "category" | "origin" | "addressing_mode" | "edit" | "media_type" | "update_type"
        | "unavailable_type" | "decrypt_fail_mode" | "class" | "dirty_type" | "request_method" => is_word,
        "reason" => is_word && matches!(kind, "Disconnected" | "ConnectFailure"),
        "fatal" | "retryable" | "skipped" => is_word && kind == "AppStateSyncFailed",
        "error" => kind == "ServerAck" && value.len() <= 4 && value.bytes().all(|b| b.is_ascii_digit()),
        _ => false,
    }
}

fn is_known_mimetype(value: &str) -> bool {
    let main = value.split(';').next().unwrap_or_default().trim();
    let rest = value[main.len().min(value.len())..].trim();
    matches!(
        main,
        "image/jpeg" | "image/png" | "image/webp" | "image/gif" | "video/mp4" | "video/3gpp" | "audio/ogg"
            | "audio/mpeg" | "audio/mp4" | "audio/aac" | "application/pdf" | "application/zip" | "text/plain"
            | "application/octet-stream" | "application/was"
    ) && matches!(rest, "" | "; codecs=opus" | ";codecs=opus")
}

// ---------------------------------------------------------------------------------------------
// Recording
// ---------------------------------------------------------------------------------------------

struct Output {
    folder: PathBuf,
    events: std::fs::File,
    scrubber: Scrubber,
    written: u64,
    lines: u64,
    history_files: u32,
    dropped: u64,
}

impl Output {
    fn create(folder: PathBuf) -> std::io::Result<Self> {
        std::fs::create_dir_all(&folder)?;
        let events = std::fs::File::create_new(folder.join("events.jsonl"))?;
        let mut output = Output {
            folder,
            events,
            scrubber: Scrubber::default(),
            written: 0,
            lines: 0,
            history_files: 0,
            dropped: 0,
        };
        output.line(&json!({ "format": 1, "scrubbed": true, "bridge_abi": crate::WA_ABI_VERSION }))?;
        Ok(output)
    }

    fn line(&mut self, value: &Value) -> std::io::Result<()> {
        let mut text = value.to_string();
        text.push('\n');
        self.events.write_all(text.as_bytes())?;
        self.written += text.len() as u64;
        self.lines += 1;
        Ok(())
    }

    fn event(&mut self, at: Duration, event: &Event) -> std::io::Result<()> {
        if self.written >= MAX_RECORDING_BYTES {
            return Ok(());
        }
        let kind = format!("{:?}", event.kind());
        // A panic in here must cost one record, not the app or the recording.
        let data = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.scrub(&kind, event)));
        let data = match data {
            Ok(Scrubbed::Skip) => return Ok(()),
            Ok(Scrubbed::Data(data)) if !self.scrubber.leaks(data.to_string().as_bytes()) => data,
            Ok(Scrubbed::History(mut data, proto)) if !self.scrubber.leaks(&proto) => {
                self.history_files += 1;
                let name = format!("history-{:04}.pb", self.history_files);
                std::fs::write(self.folder.join(&name), &proto)?;
                self.written += proto.len() as u64;
                data["file"] = json!(name);
                data
            }
            _ => {
                self.dropped += 1;
                json!({ "dropped": true })
            }
        };
        self.line(&json!({ "ms": at.as_millis() as u64, "kind": kind, "data": data }))
    }

    fn scrub(&mut self, kind: &str, event: &Event) -> Scrubbed {
        match event {
            Event::HistorySync(lazy) => {
                let Ok(raw) = lazy.decompress() else { return Scrubbed::Failed };
                let Some(proto) = self.scrubber.protobuf(".whatsapp.HistorySync", &raw, 0) else {
                    return Scrubbed::Failed;
                };
                let data = json!({
                    "sync_type": lazy.sync_type(),
                    "chunk_order": lazy.chunk_order(),
                    "progress": lazy.progress(),
                    "on_demand": lazy.peer_data_request_session_id().is_some(),
                });
                Scrubbed::History(data, proto)
            }
            Event::Messages(batch) => {
                let mut messages = Vec::new();
                for m in batch {
                    let raw = waproto::codec::message_to_vec(&m.message);
                    let (Some(proto), Ok(info)) = (
                        self.scrubber.protobuf(".whatsapp.Message", &raw, 0),
                        serde_json::to_value(&*m.info),
                    ) else {
                        return Scrubbed::Failed;
                    };
                    if self.scrubber.leaks(&proto) {
                        return Scrubbed::Failed;
                    }
                    messages.push(json!({
                        "info": self.scrubber.json(kind, "info", info),
                        "message": base64::engine::general_purpose::STANDARD.encode(proto),
                        "ephemeral_expiration": m.ephemeral_expiration,
                    }));
                }
                Scrubbed::Data(json!({ "origin": format!("{:?}", batch.origin), "messages": messages }))
            }
            // What the store and the chat list are built from.
            Event::Connected(_)
            | Event::Disconnected(_)
            | Event::ConnectFailure(_)
            | Event::Receipt(_)
            | Event::ServerAck(_)
            | Event::UndecryptableMessage(_)
            | Event::PictureUpdate(_)
            | Event::ContactUpdate(_)
            | Event::ContactUpdated(_)
            | Event::ContactRemoved(_)
            | Event::ContactNumberChanged(_)
            | Event::GroupUpdate(_)
            | Event::SelfPushNameUpdated(_)
            | Event::PinUpdate(_)
            | Event::MuteUpdate(_)
            | Event::ArchiveUpdate(_)
            | Event::StarUpdate(_)
            | Event::MarkChatAsReadUpdate(_)
            | Event::DeleteChatUpdate(_)
            | Event::ClearChatUpdate(_)
            | Event::DeleteMessageForMeUpdate(_)
            | Event::LockChatUpdate(_)
            | Event::DisappearingModeChanged(_)
            | Event::OfflineSyncPreview(_)
            | Event::OfflineSyncCompleted(_)
            | Event::OfflineSyncInterrupted(_)
            | Event::DirtyState(_)
            | Event::AppStateSyncFailed(_) => match serde_json::to_value(event) {
                Ok(Value::Object(map)) => {
                    let inner = map.into_iter().next().map_or(Value::Null, |(_, v)| v);
                    Scrubbed::Data(self.scrubber.json(kind, "", inner))
                }
                _ => Scrubbed::Failed,
            },
            // Everything else, pairing codes and raw stanzas included, isn't recorded at all.
            _ => Scrubbed::Skip,
        }
    }
}

enum Scrubbed {
    Skip,
    Data(Value),
    History(Value, Vec<u8>),
    Failed,
}

struct Recording {
    started: Instant,
    events: Sender<(Duration, Arc<Event>)>,
    done: Receiver<()>,
}

static RECORDING: Mutex<Option<Recording>> = Mutex::new(None);

/// Starts a recording when the switch file is there. Call it before the client connects.
pub(crate) fn start_if_asked(db_path: &str, log: fn(&str)) {
    let Some(switch) = Path::new(db_path).parent().map(|p| p.join(SWITCH_FILE)) else { return };
    let Ok(target) = std::fs::read_to_string(&switch) else { return };
    // Used up before anything is recorded. If it can't be deleted, it would record every run.
    if std::fs::remove_file(&switch).is_err() {
        log("Fixture recorder: the switch file can't be deleted, so nothing is recorded.");
        return;
    }
    let target = PathBuf::from(target.trim_start_matches('\u{feff}').trim());
    if !target.is_absolute() || !target.is_dir() {
        log("Fixture recorder: the folder in the switch file doesn't exist, so nothing is recorded.");
        return;
    }
    let mut slot = RECORDING.lock().unwrap_or_else(|e| e.into_inner());
    if slot.is_some() {
        return;
    }
    let folder = target.join(format!("run-{}", crate::now_unix_millis()));
    match start(folder, log) {
        Ok(recording) => {
            *slot = Some(recording);
            log("Fixture recorder: recording this run, scrubbed. It stops when People quits.");
        }
        Err(e) => log(&format!("Fixture recorder: can't write the recording ({:?}).", e.kind())),
    }
}

fn start(folder: PathBuf, log: fn(&str)) -> std::io::Result<Recording> {
    let mut output = Output::create(folder)?;
    let (events, queue) = channel::<(Duration, Arc<Event>)>();
    let (finished, done) = channel();
    std::thread::Builder::new().name("wa-fixtures".to_string()).spawn(move || {
        for (at, event) in queue {
            if let Err(e) = output.event(at, &event) {
                log(&format!("Fixture recorder: stopped, writing failed ({:?}).", e.kind()));
                break;
            }
        }
        log(&format!(
            "Fixture recorder: {} lines, {} history chunks, {} records dropped, {} KB.",
            output.lines, output.history_files, output.dropped, output.written / 1024
        ));
        let _ = finished.send(());
    })?;
    Ok(Recording { started: Instant::now(), events, done })
}

/// Hands an event to the recorder's own thread. Does nothing when nothing is being recorded.
pub(crate) fn record(event: &Arc<Event>) {
    if let Some(r) = RECORDING.lock().unwrap_or_else(|e| e.into_inner()).as_ref() {
        let _ = r.events.send((r.started.elapsed(), event.clone()));
    }
}

/// Ends the recording and waits until it is written, up to `limit`.
pub(crate) fn finish(limit: Duration) {
    let recording = RECORDING.lock().unwrap_or_else(|e| e.into_inner()).take();
    if let Some(Recording { events, done, .. }) = recording {
        drop(events);
        let _ = done.recv_timeout(limit);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use whatsapp_rust::buffa::MessageField;
    use whatsapp_rust::waproto::whatsapp as wa;

    const SECRET: &str = "CANARY";
    const NUMBER: &str = "919812345678";

    fn assert_clean(output: &[u8], what: &str) {
        for secret in [SECRET, NUMBER, "12345678", "CANA"] {
            assert!(
                !output.windows(secret.len()).any(|w| w == secret.as_bytes()),
                "{what} still holds {secret}"
            );
        }
    }

    /// A message with every field of `type_name` set to something private.
    fn fill(type_name: &str, depth: usize, variant: usize) -> Vec<u8> {
        let mut out = Vec::new();
        for (&number, field) in &SCHEMA.messages[type_name] {
            match field.kind {
                9 => {
                    let text = match variant {
                        0 => format!("{SECRET} call {NUMBER} now"),
                        1 => format!("{NUMBER}:7@s.whatsapp.net"),
                        2 => format!("+{NUMBER}"),
                        3 => format!("{NUMBER}-1609459200@g.us"),
                        _ => SECRET.to_string(),
                    };
                    write_bytes(&mut out, number, text.as_bytes());
                }
                11 if depth > 0 => write_bytes(&mut out, number, &fill(&field.type_name, depth - 1, variant)),
                12 => write_bytes(&mut out, number, format!("{SECRET}{NUMBER}").repeat(9).as_bytes()),
                3 | 4 | 5 | 13 | 17 | 18 => {
                    write_varint(&mut out, number << 3);
                    write_varint(&mut out, NUMBER.parse().unwrap());
                }
                1 | 6 | 16 => {
                    write_varint(&mut out, number << 3 | 1);
                    out.extend_from_slice(b"CANARY12");
                }
                2 | 7 | 15 => {
                    write_varint(&mut out, number << 3 | 5);
                    out.extend_from_slice(b"CANA");
                }
                _ => {}
            }
        }
        // A field WhatsApp adds later
        write_bytes(&mut out, 99_999, SECRET.as_bytes());
        out
    }

    #[test]
    fn no_text_or_number_survives_in_any_message_type_of_the_schema() {
        assert!(SCHEMA.messages.len() > 400, "only {} types", SCHEMA.messages.len());
        for type_name in SCHEMA.messages.keys() {
            for variant in 0..5 {
                let mut s = Scrubber::default();
                let out = s.protobuf(type_name, &fill(type_name, 1, variant), 0).expect(type_name);
                // Fixed-width times are kept by name; their test bytes are the only ones that may match.
                let has_fixed_time = |t: &str| {
                    SCHEMA.messages[t].values().any(|f| matches!(f.kind, 6 | 7 | 15 | 16) && is_harmless_number(&f.name))
                };
                let nested = SCHEMA.messages[type_name].values().filter(|f| f.kind == 11).any(|f| has_fixed_time(&f.type_name));
                if !has_fixed_time(type_name) && !nested {
                    assert_clean(&out, type_name);
                }
                assert!(!s.leaks(&out), "{type_name}");
            }
        }
    }

    #[test]
    fn numbers_are_kept_only_when_their_name_is_on_the_list() {
        for (type_name, message) in &SCHEMA.messages {
            for (&number, field) in message {
                if !matches!(field.kind, 3 | 4 | 5 | 13 | 17 | 18) {
                    continue;
                }
                let mut input = Vec::new();
                write_varint(&mut input, number << 3);
                write_varint(&mut input, 4_242_424_242);
                let out = Scrubber::default().protobuf(type_name, &input, 0).unwrap();
                let kept = matches!(fields(&out).next(), Some(Some((_, Wire::Varint(4_242_424_242)))));
                assert_eq!(kept, is_harmless_number(&field.name), "{type_name}.{}", field.name);
            }
        }
        for private in ["userId", "birthday", "phone", "pn", "keyId", "registrationId", "waFbid", "accuracyInMeters", "userFbid"] {
            assert!(!is_harmless_number(private), "{private}");
        }
        for needed in ["messageTimestamp", "unreadCount", "conversationTimestamp", "muteEndTime", "ephemeralExpiration", "fileLength", "chunkOrder", "progress"] {
            assert!(is_harmless_number(needed), "{needed}");
        }
    }

    fn history() -> wa::HistorySync {
        let chat = format!("{NUMBER}@s.whatsapp.net");
        wa::HistorySync {
            conversations: vec![wa::Conversation {
                id: chat.clone(),
                name: Some(SECRET.to_string()),
                unread_count: Some(3),
                messages: vec![wa::HistorySyncMsg {
                    message: MessageField::some(wa::WebMessageInfo {
                        key: MessageField::some(wa::MessageKey {
                            remote_jid: Some(chat.clone()),
                            from_me: Some(false),
                            id: Some("REALMESSAGEID".to_string()),
                            ..Default::default()
                        }),
                        message_timestamp: Some(1_766_000_000),
                        message: MessageField::some(wa::Message {
                            conversation: Some(format!("{SECRET} at 5")),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            pushnames: vec![wa::Pushname { id: Some(chat), pushname: Some(SECRET.to_string()), ..Default::default() }],
            ..Default::default()
        }
    }

    #[test]
    fn a_scrubbed_history_chunk_still_decodes_with_its_shape_and_times() {
        let raw = waproto::codec::history_sync_to_vec(&history());
        let out = Scrubber::default().protobuf(".whatsapp.HistorySync", &raw, 0).unwrap();
        assert_clean(&out, "history");

        let back = waproto::codec::history_sync_decode(&out).unwrap();
        let conv = &back.conversations[0];
        assert_eq!(conv.id, "15550000001@s.whatsapp.net");
        assert_eq!(conv.unread_count, Some(3));
        let msg = conv.messages[0].message.as_option().unwrap();
        let key = msg.key.as_option().unwrap();
        assert_eq!(key.remote_jid.as_deref(), Some(conv.id.as_str()));
        assert_eq!(key.id.as_deref(), Some("3EB00000000000000001"));
        assert_eq!(msg.message_timestamp, Some(1_766_000_000));
        assert_eq!(msg.message.as_option().unwrap().conversation.as_deref(), Some("xxxxxxxxxxx"));
        // The same person everywhere
        assert_eq!(back.pushnames[0].id.as_deref(), Some(conv.id.as_str()));
    }

    #[test]
    fn addresses_stay_consistent_and_keep_their_kind() {
        let mut s = Scrubber::default();
        let a = s.string("", "chat", &format!("{NUMBER}@s.whatsapp.net"));
        assert_eq!(s.string("", "participant", &format!("{NUMBER}:12@s.whatsapp.net")), a.replace('@', ":12@"));
        assert_ne!(s.string("", "chat", "919800000000@s.whatsapp.net"), a);
        assert!(s.string("", "chat", "123456789012345@lid").ends_with("@lid"));
        let old_group = s.string("", "chat", &format!("{NUMBER}-1609459200@g.us"));
        assert!(old_group.starts_with("15550000001-") && old_group.ends_with("@g.us"), "{old_group}");
        assert_eq!(s.string("", "chat", "status@broadcast"), "status@broadcast");
        // An email address is text, not a WhatsApp address
        assert_eq!(s.string("", "text", "me@mail.com"), "xxxxxxxxxxx");
        assert_eq!(s.string("", "mimetype", "image/jpeg"), "image/jpeg");
        assert_eq!(s.string("", "mimetype", "image/ana-silva"), "x".repeat(15));
    }

    #[test]
    fn equal_bytes_stay_equal_and_show_nothing() {
        let s = Scrubber::default();
        let key = [7u8; 32];
        assert_eq!(s.bytes(&key), s.bytes(&key));
        assert_eq!(s.bytes(&key).len(), 32);
        assert_ne!(s.bytes(&key), key);
        assert_ne!(s.bytes(&key), s.bytes(&[8u8; 32]));
        assert_ne!(s.bytes(&key), Scrubber::default().bytes(&key), "another recording, other bytes");
    }

    #[test]
    fn json_events_keep_only_what_is_known_to_be_harmless() {
        let mut s = Scrubber::default();
        let out = s.json("PinUpdate", "", json!({
            "jid": { "user": NUMBER, "server": "s.whatsapp.net", "agent": 0, "device": 3, "integrator": 0 },
            "timestamp": "2026-12-18T17:49:16Z",
            "action": { "pinned": true, "full_name": SECRET, "note": SECRET, "latitude": 12.5, "user_fbid": 919812345678u64 },
            "reason": SECRET, "type": "has spaces so not a word", "raw": { "tag": SECRET },
            "12345678": 1, "info": { "edit": "7" }, "note2": { "edit": "123" },
        }));
        assert_clean(out.to_string().as_bytes(), "event");
        assert_eq!(out["timestamp"], "2026-12-18T17:49:16Z");
        assert_eq!(out["jid"]["user"], "15550000001");
        assert_eq!(out["jid"]["device"], 3);
        assert_eq!(out["action"]["pinned"], true);
        assert!(out.get("raw").is_none());
        assert_eq!(out["info"]["edit"], "7", "tells an edit, a pin and a delete apart");
        assert_ne!(out["note2"]["edit"], "123");
    }

    #[test]
    fn a_record_with_a_real_number_left_in_it_is_caught() {
        let mut s = Scrubber::default();
        s.string("", "chat", &format!("{NUMBER}@s.whatsapp.net"));
        assert!(s.leaks(format!("abc{NUMBER}def").as_bytes()));
        assert!(!s.leaks(b"15550000001 1766000000"));
    }

    fn temp_folder(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("people-fixtures-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn records_real_events_to_disk_scrubbed_and_replayable() {
        let dir = temp_folder("events");
        let mut output = Output::create(dir.join("run")).unwrap();
        let chat: Jid = format!("{NUMBER}@s.whatsapp.net").parse().unwrap();
        let ack = whatsapp_rust::wacore::types::events::ServerAck::builder()
            .id("REALMESSAGEID".to_string())
            .class("message".to_string())
            .from(chat)
            .build();
        output.event(Duration::from_millis(5), &Event::ServerAck(ack)).unwrap();

        let text = std::fs::read_to_string(dir.join("run").join("events.jsonl")).unwrap();
        assert_clean(text.as_bytes(), "file");
        assert!(!text.contains("REALMESSAGEID"));
        let lines: Vec<Value> = text.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[1]["kind"], "ServerAck");
        assert_eq!(lines[1]["data"]["class"], "message");
        assert_eq!(lines[1]["data"]["from"]["user"], "15550000001");
        assert_eq!(output.dropped, 0);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// `data` as a zlib stream with one uncompressed block, the form WhatsApp's chunks have.
    fn zlib_stored(data: &[u8]) -> Vec<u8> {
        let len = u16::try_from(data.len()).unwrap();
        let (mut a, mut b) = (1u32, 0u32);
        for &byte in data {
            a = (a + u32::from(byte)) % 65_521;
            b = (b + a) % 65_521;
        }
        let mut out = vec![0x78, 0x01, 0x01];
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&(!len).to_le_bytes());
        out.extend_from_slice(data);
        out.extend_from_slice(&(b << 16 | a).to_be_bytes());
        out
    }

    #[test]
    fn messages_history_and_names_reach_the_disk_with_nothing_private_in_them() {
        use whatsapp_rust::wacore::types::events as ev;
        use whatsapp_rust::wacore::types::message::{MessageInfo, MessageSource};

        let dir = temp_folder("private");
        let mut output = Output::create(dir.join("run")).unwrap();
        let chat: Jid = format!("{NUMBER}@s.whatsapp.net").parse().unwrap();

        let message = wa::Message { conversation: Some(format!("{SECRET} {NUMBER}")), ..Default::default() };
        let info = MessageInfo {
            source: MessageSource { chat: chat.clone(), sender: chat, ..Default::default() },
            id: "REALMESSAGEID".into(),
            push_name: SECRET.into(),
            ..Default::default()
        };
        let inbound = ev::InboundMessage::builder().message(Arc::new(message)).info(Arc::new(info)).build();
        let batch = ev::MessageBatch::builder().messages(Arc::from(vec![inbound])).origin(ev::BatchOrigin::Live).build();
        output.event(Duration::ZERO, &Event::Messages(batch)).unwrap();

        let raw = waproto::codec::history_sync_to_vec(&history());
        let lazy = ev::LazyHistorySync::new(zlib_stored(&raw).into(), raw.len(), 0, Some(1), Some(10));
        output.event(Duration::ZERO, &Event::HistorySync(Box::new(lazy))).unwrap();

        let renamed = ev::SelfPushNameUpdated::builder()
            .from_server(true)
            .old_name(SECRET.to_string())
            .new_name(format!("{SECRET}2"))
            .build();
        output.event(Duration::ZERO, &Event::SelfPushNameUpdated(renamed)).unwrap();
        assert_eq!((output.dropped, output.history_files, output.lines), (0, 1, 4));

        for file in std::fs::read_dir(dir.join("run")).unwrap() {
            let path = file.unwrap().path();
            let bytes = std::fs::read(&path).unwrap();
            assert_clean(&bytes, &path.display().to_string());
            assert!(!bytes.windows(13).any(|w| w == b"REALMESSAGEID"));
        }
        // The message itself is base64 in its line, so check it decoded too.
        let text = std::fs::read_to_string(dir.join("run").join("events.jsonl")).unwrap();
        let line: Value = serde_json::from_str(text.lines().nth(1).unwrap()).unwrap();
        let m = &line["data"]["messages"][0];
        let proto = base64::engine::general_purpose::STANDARD.decode(m["message"].as_str().unwrap()).unwrap();
        assert_clean(&proto, "message");
        let back = waproto::codec::message_decode(&proto).unwrap();
        assert_eq!(back.conversation.map(|c| c.len()), Some(SECRET.len() + 1 + NUMBER.len()));
        assert_eq!(m["info"]["source"]["chat"]["user"], "15550000001");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn records_nothing_without_the_switch_and_uses_the_switch_up() {
        let dir = temp_folder("switch");
        let db = dir.join("whatsapp_session.db");
        let db = db.to_str().unwrap();
        let runs = || std::fs::read_dir(&dir).unwrap().filter(|e| e.as_ref().unwrap().path().is_dir()).count();

        start_if_asked(db, |_| {});
        assert_eq!(runs(), 0);
        assert!(RECORDING.lock().unwrap().is_none());

        std::fs::write(dir.join(SWITCH_FILE), dir.to_str().unwrap()).unwrap();
        start_if_asked(db, |_| {});
        assert!(!dir.join(SWITCH_FILE).exists());
        assert_eq!(runs(), 1);
        finish(Duration::from_secs(5));
        assert!(RECORDING.lock().unwrap().is_none());

        // Not asked again, not recorded again.
        start_if_asked(db, |_| {});
        assert_eq!(runs(), 1);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
