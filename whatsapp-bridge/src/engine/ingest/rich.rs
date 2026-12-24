//! Meta AI's replies (plan-09 C4, item 7): `richResponseMessage`, field 97 of `Message`, found in the
//! C4 store copy as every reply in the Meta AI chat. Its parts are put together as one text, as the
//! phone shows them one under the other: words as they are, code between ``` lines (the bubble's
//! formatting shows it in a fixed-width font), a table's rows with " | " between their cells.
//! Pictures, maps and other parts aren't shown yet.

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
    let text = parts.join("\n\n");
    (!text.is_empty()).then(|| clip(&text, max).to_owned())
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
    fn a_reply_without_words_has_none() {
        assert_eq!(reply(&wa::AIRichResponseMessage::default(), 1000), None);
        let long = wa::AIRichResponseMessage { submessages: vec![words("abcdef")], ..Default::default() };
        assert_eq!(reply(&long, 3).as_deref(), Some("abc"), "cut to the limit");
    }
}
