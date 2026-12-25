//! Meta AI's replies (plan-09 C4, item 7): `richResponseMessage`, field 97 of `Message`, found in the
//! C4 store copy as every reply in the Meta AI chat. Its parts are put together as one text, as the
//! phone shows them one under the other: words as they are, code between ``` lines (the bubble's
//! formatting shows it in a fixed-width font), a table's rows with " | " between their cells.
//! Pictures, maps and other parts aren't shown yet.
//!
//! Newer replies (C5 test: the three that read "can't be shown here yet", of January, November and
//! December) have no parts: they come as `unifiedResponse`, JSON of sections, each a layout of
//! "primitives" such as `GenAIMarkdownTextUXPrimitive` (its `text`) and `GenAIImagePrimitive` (a
//! picture behind a link that runs out). Their words are read the same way, in order; so are the
//! words of a card, such as a scheduled task's title and time. Pictures aren't shown.

use whatsapp_rust::waproto::whatsapp as wa;

use crate::engine::identity::clip;

/// The reply's text; `None` when it has no words, code or table.
pub(super) fn reply(message: &wa::AIRichResponseMessage, max: usize) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    for part in &message.submessages {
        if let Some(text) = part.message_text.as_deref().map(str::trim).filter(|text| !text.is_empty()) {
            parts.push(text.to_owned());
        }
        if let Some(code) = part.code_metadata.as_option() {
            // A block is one run of the same highlighting: together they are the code.
            let content: String = code.code_blocks.iter().filter_map(|block| block.code_content.as_deref()).collect();
            if !content.trim().is_empty() {
                parts.push(format!("```\n{}\n```", content.trim_end()));
            }
        }
        if let Some(table) = part.table_metadata.as_option() {
            let mut lines: Vec<String> = table.title.iter().filter(|title| !title.trim().is_empty()).map(|title| title.trim().to_owned()).collect();
            lines.extend(table.rows.iter().map(|row| row.items.iter().map(|item| item.trim()).collect::<Vec<_>>().join(" | ")));
            if !lines.is_empty() {
                parts.push(lines.join("\n"));
            }
        }
        if parts.iter().map(String::len).sum::<usize>() > max {
            break;
        }
    }
    if let Some(data) = message.unified_response.as_option().and_then(|unified| unified.data.as_deref())
        && let Ok(json) = serde_json::from_slice::<serde_json::Value>(data)
    {
        let mut found = Vec::new();
        words_in(&json, &mut found, 0);
        for words in found {
            // The same words as a part above: a reply can have both.
            if !parts.iter().any(|part| part.contains(&words)) {
                parts.push(words);
            }
            if parts.iter().map(String::len).sum::<usize>() > max {
                break;
            }
        }
    }
    let text = parts.join("\n\n");
    (!text.is_empty()).then(|| clip(&text, max).to_owned())
}

/// The words of a unified reply's sections, in order: what a key that names words holds. Links, IDs,
/// hashes and type names aren't words.
fn words_in(value: &serde_json::Value, out: &mut Vec<String>, depth: usize) {
    const WORDS: &[&str] = &["text", "title", "subtitle", "description", "label", "caption", "time_text", "schedule_text"];
    if depth > 12 || out.len() > 64 {
        return;
    }
    match value {
        // The keys come sorted, not in the order sent: an object's words go in the order of `WORDS`
        // (a title before its time), then what is inside its other keys.
        serde_json::Value::Object(map) => {
            for key in WORDS {
                if let Some(words) = map.get(*key).and_then(serde_json::Value::as_str).map(str::trim).filter(|words| !words.is_empty()) {
                    out.push(words.to_owned());
                }
            }
            for (key, value) in map {
                if !(value.is_string() && WORDS.contains(&key.as_str())) {
                    words_in(value, out, depth + 1);
                }
            }
        }
        serde_json::Value::Array(items) => items.iter().for_each(|item| words_in(item, out, depth + 1)),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use whatsapp_rust::buffa::MessageField;
    use wa::ai_rich_response_code_metadata::AIRichResponseCodeBlock;

    fn words(text: &str) -> wa::AIRichResponseSubMessage {
        wa::AIRichResponseSubMessage { message_text: Some(text.into()), ..Default::default() }
    }

    #[test]
    fn a_reply_reads_as_its_parts_one_under_the_other() {
        let code = wa::AIRichResponseSubMessage {
            code_metadata: MessageField::some(wa::AIRichResponseCodeMetadata {
                code_blocks: vec![
                    AIRichResponseCodeBlock { code_content: Some("let x".into()), ..Default::default() },
                    AIRichResponseCodeBlock { code_content: Some(" = 1;".into()), ..Default::default() },
                ],
                ..Default::default()
            }),
            ..Default::default()
        };
        let table = wa::AIRichResponseSubMessage {
            table_metadata: MessageField::some(wa::AIRichResponseTableMetadata {
                rows: vec![
                    wa::ai_rich_response_table_metadata::AIRichResponseTableRow { items: vec!["a".into(), "b".into()], ..Default::default() },
                ],
                ..Default::default()
            }),
            ..Default::default()
        };
        let message = wa::AIRichResponseMessage { submessages: vec![words("Hello!"), code, table, words("  ")], ..Default::default() };

        assert_eq!(reply(&message, 1000).as_deref(), Some("Hello!\n\n```\nlet x = 1;\n```\n\na | b"));
    }

    #[test]
    fn a_unified_reply_reads_as_its_words_without_the_pictures() {
        let json = r#"{"response_id":"r1","sections":[
            {"view_model":{"__typename":"GenAIGridLayoutViewModel","primitives":[
                {"__typename":"GenAIImagePrimitive","full_image":{"url":"https://example.com/a.jpg","width":10}}]}},
            {"view_model":{"__typename":"GenAISingleLayoutViewModel","primitive":{"__typename":"GenAIMarkdownTextUXPrimitive","text":"Here are **three** ideas."}}},
            {"view_model":{"__typename":"GenAITaskCardViewModel","primitive":{"title":"A daily note","subtitle":"Today at 7:30 PM"}}}]}"#;
        let message = wa::AIRichResponseMessage {
            unified_response: MessageField::some(wa::AIRichResponseUnifiedResponse { data: Some(json.as_bytes().to_vec()), ..Default::default() }),
            ..Default::default()
        };
        assert_eq!(reply(&message, 1000).as_deref(), Some("Here are **three** ideas.\n\nA daily note\n\nToday at 7:30 PM"));
        let both = wa::AIRichResponseMessage { submessages: vec![words("Here are **three** ideas.")], ..message };
        assert_eq!(reply(&both, 1000).as_deref(), Some("Here are **three** ideas.\n\nA daily note\n\nToday at 7:30 PM"), "the same words once");
    }

    #[test]
    fn a_reply_without_words_has_none() {
        assert_eq!(reply(&wa::AIRichResponseMessage::default(), 1000), None);
        let long = wa::AIRichResponseMessage { submessages: vec![words("abcdef")], ..Default::default() };
        assert_eq!(reply(&long, 3).as_deref(), Some("abc"), "cut to the limit");
    }
}
