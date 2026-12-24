//! A business message's title, footer and buttons (plan-09 C4, item 3), read from the `raw` kept
//! with it since C2, so that messages already stored show them too. The words are the sender's,
//! like any message's; a button's link is checked by the app before it opens (SEC-FILE-05).

use serde_json::{Value, json};
use wa::__buffa::oneof::hydrated_template_button::HydratedButton;
use wa::__buffa::oneof::message::buttons_message::Header;
use wa::__buffa::oneof::message::interactive_message::InteractiveMessage;
use wa::__buffa::oneof::message::template_message::Format;
use wa::__buffa::oneof::message::template_message::hydrated_four_row_template::Title;
use whatsapp_rust::buffa::Message as _;
use whatsapp_rust::waproto::whatsapp as wa;

use crate::engine::identity::clip;

const MAX_WORDS: usize = 1024;
const MAX_LINK: usize = 2048;
/// The phone shows at most a few; more would only be a message built to fill the screen.
const MAX_BUTTONS: usize = 10;

fn words(text: Option<&str>, max: usize) -> Option<String> {
    text.map(str::trim).filter(|text| !text.is_empty()).map(|text| clip(text, max).to_owned())
}

fn button(kind: &str, text: Option<&str>, target: Option<(&str, Option<&str>)>) -> Option<Value> {
    let text = words(text, MAX_WORDS)?;
    let mut button = json!({ "kind": kind, "text": text });
    if let Some((name, Some(value))) = target {
        if let Some(value) = words(Some(value), MAX_LINK) {
            button[name] = Value::String(value);
        }
    }
    Some(button)
}

/// A native-flow button: its name says what it does, its JSON what it shows and where it goes.
fn flow_button(name: &str, params: Option<&str>) -> Option<Value> {
    let params: Value = serde_json::from_str(params.unwrap_or("{}")).ok()?;
    let text = params.get("display_text").and_then(Value::as_str);
    match name {
        "cta_url" => button("url", text, Some(("url", params.get("url").and_then(Value::as_str)))),
        "cta_call" => button("call", text, Some(("phone", params.get("phone_number").and_then(Value::as_str)))),
        "cta_copy" => button("copy", text, Some(("code", params.get("copy_code").and_then(Value::as_str)))),
        _ => button("reply", text, None),
    }
}

fn hydrated(template: &wa::message::template_message::HydratedFourRowTemplate) -> (Option<String>, Option<String>, Vec<Value>) {
    let title = words(title_text(template), MAX_WORDS);
    let buttons = template.hydrated_buttons.iter().filter_map(|one| match one.hydrated_button.as_ref()? {
        HydratedButton::QuickReplyButton(b) => button("reply", b.display_text.as_deref(), None),
        HydratedButton::UrlButton(b) => button("url", b.display_text.as_deref(), Some(("url", b.url.as_deref()))),
        HydratedButton::CallButton(b) => button("call", b.display_text.as_deref(), Some(("phone", b.phone_number.as_deref()))),
    });
    (title, words(template.hydrated_footer_text.as_deref(), MAX_WORDS), buttons.collect())
}

/// A template's filled-in rows: in `hydrated_template`, or, in most of the store's (119 of 184 in the
/// C4 store copy), in its `format` (plan-09 C4).
pub(crate) fn hydrated_of(m: &wa::message::TemplateMessage) -> Option<&wa::message::template_message::HydratedFourRowTemplate> {
    m.hydrated_template.as_option().or(match &m.format {
        Some(Format::HydratedFourRowTemplate(template)) => Some(&**template),
        _ => None,
    })
}

/// A template made of an interactive message, as some businesses send.
pub(crate) fn interactive_of(m: &wa::message::TemplateMessage) -> Option<&wa::message::InteractiveMessage> {
    match &m.format {
        Some(Format::InteractiveMessageTemplate(message)) => Some(&**message),
        _ => None,
    }
}

/// The words of a template's title, when it has words there.
pub(crate) fn title_text(template: &wa::message::template_message::HydratedFourRowTemplate) -> Option<&str> {
    match &template.title {
        Some(Title::HydratedTitleText(title)) => Some(title.as_str()).filter(|title| !title.trim().is_empty()),
        _ => None,
    }
}

fn interactive(m: &wa::message::InteractiveMessage) -> (Option<String>, Option<String>, Vec<Value>) {
    let title = m.header.as_option().and_then(|header| words(header.title.as_deref(), MAX_WORDS));
    let footer = m.footer.as_option().and_then(|footer| words(footer.text.as_deref(), MAX_WORDS));
    let buttons = match &m.interactive_message {
        Some(InteractiveMessage::NativeFlowMessage(flow)) => flow
            .buttons
            .iter()
            .filter_map(|b| flow_button(b.name.as_deref().unwrap_or_default(), b.button_params_json.as_deref()))
            .collect(),
        _ => Vec::new(),
    };
    (title, footer, buttons)
}

/// The title, footer and buttons of a business message's `raw`; `None` when it has none of them.
pub(crate) fn template(raw: &[u8]) -> Option<Value> {
    let message = wa::Message::decode_from_slice(raw).ok()?;
    let hsm = message.highly_structured_message.as_option().and_then(|m| m.hydrated_hsm.as_option());
    let (title, footer, buttons) = if let Some(m) = message.template_message.as_option().or(hsm) {
        match (hydrated_of(m), interactive_of(m)) {
            (Some(template), _) => hydrated(template),
            (None, Some(interactive_message)) => interactive(interactive_message),
            (None, None) => return None,
        }
    } else if let Some(m) = message.buttons_message.as_option() {
        let title = match &m.header {
            Some(Header::Text(title)) => words(Some(title), MAX_WORDS),
            _ => None,
        };
        let buttons = m.buttons.iter().filter_map(|b| button("reply", b.button_text.as_option()?.display_text.as_deref(), None));
        (title, words(m.footer_text.as_deref(), MAX_WORDS), buttons.collect())
    } else if let Some(m) = message.interactive_message.as_option() {
        interactive(m)
    } else {
        return None;
    };
    let buttons: Vec<Value> = buttons.into_iter().take(MAX_BUTTONS).collect();
    if title.is_none() && footer.is_none() && buttons.is_empty() {
        return None;
    }
    Some(json!({ "title": title, "footer": footer, "buttons": buttons }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use whatsapp_rust::buffa::MessageField;
    use wa::hydrated_template_button::{HydratedCallButton, HydratedURLButton};
    use wa::message::TemplateMessage;
    use wa::message::template_message::HydratedFourRowTemplate;

    fn url_button(text: &str, url: &str) -> wa::HydratedTemplateButton {
        wa::HydratedTemplateButton {
            hydrated_button: Some(HydratedButton::UrlButton(Box::new(HydratedURLButton {
                display_text: Some(text.into()),
                url: Some(url.into()),
                ..Default::default()
            }))),
            ..Default::default()
        }
    }

    #[test]
    fn a_template_brings_its_title_footer_and_buttons() {
        let call = wa::HydratedTemplateButton {
            hydrated_button: Some(HydratedButton::CallButton(Box::new(HydratedCallButton {
                display_text: Some("Call us".into()),
                phone_number: Some("+100".into()),
                ..Default::default()
            }))),
            ..Default::default()
        };
        let four_rows = HydratedFourRowTemplate {
            hydrated_content_text: Some("Your order is on its way".into()),
            hydrated_footer_text: Some("Reply STOP to opt out".into()),
            hydrated_buttons: vec![url_button("Check Now", "https://example.com/o/1"), call],
            title: Some(Title::HydratedTitleText("Order update".into())),
            ..Default::default()
        };
        let message = wa::Message {
            template_message: MessageField::some(TemplateMessage { hydrated_template: MessageField::some(four_rows), ..Default::default() }),
            ..Default::default()
        };

        let found = template(&message.encode_to_vec()).expect("a template");

        assert_eq!(found["title"], "Order update");
        assert_eq!(found["footer"], "Reply STOP to opt out");
        assert_eq!(found["buttons"][0], json!({ "kind": "url", "text": "Check Now", "url": "https://example.com/o/1" }));
        assert_eq!(found["buttons"][1], json!({ "kind": "call", "text": "Call us", "phone": "+100" }));
    }

    #[test]
    fn a_template_in_its_format_is_read_too() {
        let four_rows = HydratedFourRowTemplate {
            hydrated_content_text: Some("Your code is ready".into()),
            hydrated_buttons: vec![url_button("Open", "https://example.com")],
            ..Default::default()
        };
        let message = wa::Message {
            template_message: MessageField::some(TemplateMessage {
                format: Some(Format::HydratedFourRowTemplate(Box::new(four_rows))),
                ..Default::default()
            }),
            ..Default::default()
        };

        let found = template(&message.encode_to_vec()).expect("a template");

        assert_eq!(found["buttons"][0]["url"], "https://example.com");
    }

    #[test]
    fn a_native_flow_button_says_what_it_does() {
        assert_eq!(
            flow_button("cta_url", Some(r#"{"display_text":"Open","url":"https://example.com"}"#)),
            Some(json!({ "kind": "url", "text": "Open", "url": "https://example.com" }))
        );
        assert_eq!(flow_button("quick_reply", Some(r#"{"display_text":"Yes","id":"1"}"#)), Some(json!({ "kind": "reply", "text": "Yes" })));
        assert_eq!(flow_button("cta_url", Some("not json")), None);
        assert_eq!(flow_button("cta_url", Some(r#"{"url":"https://example.com"}"#)), None, "no words, no button");
    }

    #[test]
    fn a_plain_message_has_no_template() {
        let message = wa::Message { conversation: Some("hi".into()), ..Default::default() };
        assert_eq!(template(&message.encode_to_vec()), None);
        assert_eq!(template(b"\xff\xff"), None, "not a message");
    }
}
