//! The people and the chats that a page of messages names (plan-09 C4 item 5): those in its notices,
//! those its words mention ("@491111", the number's or the LID's digits, as WhatsApp writes a mention),
//! and the phone numbers in its words that the core knows a chat with. Only the store is read: a
//! number in a message is never looked up on WhatsApp, which would tell it what the user reads
//! (plan C4 decision 4, SEC-PRIV-02). The app finds the same mentions and numbers in the words with
//! the same rules (`People.Core/Engine/MessageWords.cs`); keep the two in step.

use super::messages::{Message, NOTICE};
use super::{Person, PersonColumns, person};
use crate::engine::store::StoreError;
use crate::engine::store::sql::{row, rows};
use diesel::sql_types::{BigInt, Nullable, Text};
use diesel::sqlite::SqliteConnection;
use std::collections::HashMap;

/// A mention's digits are a number's or a LID's.
const MENTION_DIGITS: std::ops::RangeInclusive<usize> = 5..=20;
/// A phone number has this many digits, as E.164 allows at most 15.
const NUMBER_DIGITS: std::ops::RangeInclusive<usize> = 7..=15;
/// Characters before a number that make it part of something else: a link, an amount, a mention.
const NOT_BEFORE: &[char] = &['@', '/', ':', '=', '#', '.', '+', '_', '-', '&', '?', '%', '~', ','];

/// What a page of messages names.
#[derive(Default)]
pub(crate) struct Named {
    /// By the ID they are named with: a notice's value, or a mention's number or LID.
    pub(crate) people: HashMap<String, Person>,
    /// Their chat of two with the user, by person.
    pub(crate) chats: HashMap<i64, i64>,
    /// The numbers in the words that the core has a chat with, by their digits as written.
    pub(crate) numbers: HashMap<String, i64>,
}

impl Named {
    /// The person a mention's digits name, and their chat with the user.
    pub(crate) fn mentioned(&self, digits: &str) -> Option<(&Person, Option<i64>)> {
        let found = self.people.get(&format!("{digits}@s.whatsapp.net")).or_else(|| self.people.get(&format!("{digits}@lid")))?;
        Some((found, self.chats.get(&found.id).copied()))
    }
}

/// A message's words: its text, its caption and its quote's (D2 test: a quote showed "@" and digits).
fn words(message: &Message) -> impl Iterator<Item = &str> {
    let quoted = message.quote.as_ref().and_then(|quote| quote.preview.as_deref());
    [message.row.text.as_deref(), message.row.caption.as_deref(), quoted].into_iter().flatten()
}

pub(crate) fn named(c: &mut SqliteConnection, messages: &[Message]) -> Result<Named, StoreError> {
    let mut jids: Vec<String> = Vec::new();
    let mut numbers: Vec<(String, Vec<String>)> = Vec::new();
    let mut own: Option<Option<String>> = None;
    for message in messages {
        let details = message.row.details.as_deref().and_then(|details| serde_json::from_str::<serde_json::Value>(details).ok());
        if message.row.kind == NOTICE {
            let values = details.as_ref().and_then(|details| details.get("values")?.as_array().cloned()).unwrap_or_default();
            jids.extend(values.iter().filter_map(|value| value.as_str().filter(|text| text.contains('@')).map(str::to_owned)));
            continue;
        }
        let stored = details.as_ref().and_then(|details| details.get("mentions")?.as_array().cloned()).unwrap_or_default();
        jids.extend(stored.iter().filter_map(|jid| jid.as_str().map(str::to_owned)));
        for text in words(message) {
            for digits in mentions(text) {
                jids.push(format!("{digits}@s.whatsapp.net"));
                jids.push(format!("{digits}@lid"));
            }
            for (digits, international) in phone_numbers(text) {
                if numbers.iter().any(|(known, _)| *known == digits) {
                    continue;
                }
                let own = own.get_or_insert_with(|| own_digits(c).ok().flatten());
                let mut candidates = vec![format!("{digits}@s.whatsapp.net")];
                if let (false, Some(own)) = (international, own.as_deref()) {
                    candidates.extend(with_own_country(&digits, own).map(|full| format!("{full}@s.whatsapp.net")));
                }
                jids.extend(candidates.iter().cloned());
                numbers.push((digits, candidates));
            }
        }
    }
    if jids.is_empty() {
        return Ok(Named::default());
    }
    jids.sort_unstable();
    jids.dedup();
    let list = serde_json::to_string(&jids).unwrap_or_default();
    let people: HashMap<String, Person> = rows::<(Text, PersonColumns), (String, Person)>(
        c,
        &format!(
            "SELECT j.jid, {} FROM person_jid AS j JOIN person AS p ON p.person_id = j.person_id
             WHERE j.jid IN (SELECT value FROM json_each(?))",
            person("p.person_id", "p"),
        ),
        &[list.as_str().into()],
    )?
    .into_iter()
    .collect();
    let ids: Vec<i64> = people.values().map(|person| person.id).filter(|&id| id != 0).collect();
    let chats: HashMap<i64, i64> = if ids.is_empty() {
        HashMap::new()
    } else {
        let list = serde_json::to_string(&ids).unwrap_or_default();
        rows::<(BigInt, BigInt), (i64, i64)>(
            c,
            "SELECT person_id, min(chat_id) FROM chat WHERE kind = 0 AND person_id IN (SELECT value FROM json_each(?)) GROUP BY person_id",
            &[list.as_str().into()],
        )?
        .into_iter()
        .collect()
    };
    let numbers = numbers
        .into_iter()
        .filter_map(|(digits, candidates)| {
            let chat = candidates.iter().find_map(|jid| chats.get(&people.get(jid)?.id).copied())?;
            Some((digits, chat))
        })
        .collect();
    Ok(Named { people, chats, numbers })
}

/// The user's own number's digits.
fn own_digits(c: &mut SqliteConnection) -> Result<Option<String>, StoreError> {
    let pn: Option<Option<String>> = row!(c, Nullable<Text>, "SELECT pn FROM person WHERE person_id = 0")?;
    Ok(pn.flatten().map(|pn| pn.split('@').next().unwrap_or_default().to_owned()))
}

/// A number written without its country code, as people write their own country's numbers: the
/// user's country code goes before it, without a leading 0. The code is what the user's own number
/// has before as many digits as this one has (so it is right where the two have the same length).
fn with_own_country(digits: &str, own: &str) -> Option<String> {
    let national = digits.strip_prefix('0').unwrap_or(digits);
    let code = own.len().checked_sub(national.len()).filter(|length| (1..=3).contains(length))?;
    Some(format!("{}{national}", &own[..code]))
}

/// The digits of each "@" mention in `text`: an "@" not inside a word, then digits, then no letter
/// or digit. "@all" isn't one: the app shows it only when the message says it mentions everyone.
pub(crate) fn mentions(text: &str) -> Vec<&str> {
    let mut found = Vec::new();
    let mut previous: Option<char> = None;
    for (at, character) in text.char_indices() {
        if character == '@' && previous.is_none_or(|before| !before.is_alphanumeric()) {
            let rest = &text[at + 1..];
            let length = rest.find(|digit: char| !digit.is_ascii_digit()).unwrap_or(rest.len());
            let next = rest[length..].chars().next();
            if MENTION_DIGITS.contains(&length) && next.is_none_or(|after| !after.is_alphanumeric()) {
                found.push(&rest[..length]);
            }
        }
        previous = Some(character);
    }
    found
}

/// The phone numbers in `text`, as their digits, and whether each was written with a "+". A number
/// starts with "+" or a digit that nothing joins to a word, a link or an amount, has digits with one
/// space or hyphen at most between them, and ends with a digit before anything but a letter or digit.
/// Dates written with hyphens (2026-12-25, 25-12-2026) aren't numbers.
pub(crate) fn phone_numbers(text: &str) -> Vec<(String, bool)> {
    let characters: Vec<char> = text.chars().collect();
    let mut found = Vec::new();
    let mut at = 0;
    while at < characters.len() {
        let start = characters[at];
        let plus = start == '+' && characters.get(at + 1).is_some_and(char::is_ascii_digit);
        if !(plus || start.is_ascii_digit()) {
            at += 1;
            continue;
        }
        let joined = at > 0 && (characters[at - 1].is_alphanumeric() || NOT_BEFORE.contains(&characters[at - 1]));
        let mut end = if plus { at + 1 } else { at };
        let mut groups = vec![0usize];
        let mut hyphens = false;
        while end < characters.len() {
            let character = characters[end];
            if character.is_ascii_digit() {
                *groups.last_mut().unwrap_or(&mut 0) += 1;
                end += 1;
            } else if (character == ' ' || character == '-') && characters.get(end + 1).is_some_and(char::is_ascii_digit) {
                hyphens |= character == '-';
                groups.push(0);
                end += 1;
            } else {
                break;
            }
        }
        let after = characters.get(end).copied();
        let digits: String = characters[at..end].iter().filter(|digit| digit.is_ascii_digit()).collect();
        let date = hyphens && !plus && (groups == [4, 2, 2] || groups == [2, 2, 4]);
        if !joined && !date && NUMBER_DIGITS.contains(&digits.len()) && after.is_none_or(|after| !after.is_alphanumeric() && after != '@') {
            found.push((digits, plus));
        }
        at = end.max(at + 1);
    }
    found
}

#[cfg(test)]
mod tests {
    use super::{mentions, phone_numbers, with_own_country};

    /// Made-up numbers from the reserved ranges (SEC-REL-03).
    #[test]
    fn mentions_and_numbers_are_found_as_the_app_finds_them() {
        assert_eq!(mentions("hi @491111 and @71111, mail a@b.c, @all, x@4922223333"), ["491111", "71111"]);
        assert_eq!(mentions("@1234"), Vec::<&str>::new(), "too short");
        let found = |text| phone_numbers(text).into_iter().map(|(digits, plus)| format!("{digits}{}", if plus { "+" } else { "" })).collect::<Vec<_>>();
        assert_eq!(found("call +49 30 1234567 or 030-1234567"), ["49301234567+", "0301234567"]);
        assert_eq!(found("on 2026-12-25 at 10:30, 25-12-2026"), Vec::<String>::new(), "dates and times");
        assert_eq!(found("https://example.com/12345678 v1.2345678 x12345678 @12345678"), Vec::<String>::new(), "inside other things");
        assert_eq!(found("1234 56"), Vec::<String>::new(), "too short");
        assert_eq!(found("12345678901234567"), Vec::<String>::new(), "too long");
        assert_eq!(with_own_country("030 1234567".replace(' ', "").as_str(), "49301112222").as_deref(), Some("49301234567"));
        assert_eq!(with_own_country("12", "49301112222"), None);
    }
}
