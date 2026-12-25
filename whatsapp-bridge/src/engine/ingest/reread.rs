//! Messages stored as "can't be shown here yet" whose kept `raw` this version can show (plan-09 C4):
//! read again when the ingest starts, so they show without new history from the phone. In the C4
//! store copy they were 119 business templates, 4 Meta AI replies and 2 button answers. Only those
//! that become a text are changed, and only their words, details and quote: a picture or a file
//! would need its media rows, which only a new copy of the message brings.

use super::content::{Content, Kind, read};
use crate::engine::batch::Batch;
use crate::engine::identity;
use crate::engine::store::StoreError;
use crate::engine::store::sql::{rows, sql};
use diesel::sql_types::{BigInt, Binary};
use whatsapp_rust::buffa::Message as _;
use whatsapp_rust::waproto::whatsapp as wa;

/// More would make the first commit after a start long; the rest come at the next start.
const PER_START: i64 = 2000;

/// How many messages became texts.
pub(crate) fn texts(b: &mut Batch) -> Result<usize, StoreError> {
    let stored = rows::<(BigInt, BigInt, Binary), (i64, i64, Vec<u8>)>(
        b.c,
        "SELECT msg_id, chat_id, raw FROM message WHERE kind = ? AND raw IS NOT NULL ORDER BY msg_id LIMIT ?",
        &[(Kind::Unsupported as i64).into(), PER_START.into()],
    )?;
    let mut changed = 0;
    for (id, chat, raw) in stored {
        let Ok(message) = wa::Message::decode_from_slice(&raw) else { continue };
        let Content::Message(body) = read(&message) else { continue };
        if body.kind == Kind::System && body.details.is_some() {
            // A notice this version words, such as recent messages shared with new members.
            sql!(b.c, "UPDATE message SET kind = ?, text = NULL, details = ?, rev = ? WHERE msg_id = ? AND kind = ?",
                Kind::System as i64, body.details.as_deref(), b.rev, id, Kind::Unsupported as i64)?;
            b.touch(chat);
            b.count("read_again_as_notice");
            changed += 1;
            continue;
        }
        if body.kind != Kind::Text || body.text.is_none() {
            continue;
        }
        let quote = body.quote.as_ref();
        let quoted = quote.map_or(Ok(None), |quote| identity::person(b, &quote.sender))?;
        // An edit that came first keeps its words.
        sql!(
            b.c,
            "UPDATE message SET kind = ?, text = coalesce(text, ?), details = ?, rev = ?,
                 quoted_wa_id = coalesce(quoted_wa_id, ?), quoted_sender_key = coalesce(quoted_sender_key, ?),
                 quoted_kind = coalesce(quoted_kind, ?), quoted_preview = coalesce(quoted_preview, ?)
             WHERE msg_id = ? AND kind = ?",
            Kind::Text as i64,
            body.text.as_deref(),
            body.details.as_deref(),
            b.rev,
            quote.map(|quote| quote.wa_id),
            quoted,
            quote.map(|quote| quote.kind as i64),
            quote.and_then(|quote| quote.preview.as_deref()),
            id,
            Kind::Unsupported as i64,
        )?;
        b.touch(chat);
        b.count("read_again_as_text");
        changed += 1;
    }
    Ok(changed + headers(b)?)
}

/// Business messages stored as words whose `raw` has a picture, video or document above them (C5
/// retest): they become that media, with the words as its caption, downloaded as any other. Done once:
/// a row that stays words is no longer looked at.
fn headers(b: &mut Batch) -> Result<usize, StoreError> {
    let stored = rows::<(BigInt, BigInt, Binary), (i64, i64, Vec<u8>)>(
        b.c,
        "SELECT msg_id, chat_id, raw FROM message WHERE kind = ? AND raw IS NOT NULL AND msg_id > coalesce((SELECT value FROM meta WHERE key = 'headers_read_to'), 0)
         ORDER BY msg_id LIMIT ?",
        &[(Kind::Text as i64).into(), PER_START.into()],
    )?;
    let mut changed = 0;
    let mut last = None;
    for (id, chat, raw) in stored {
        last = Some(id);
        let Ok(message) = wa::Message::decode_from_slice(&raw) else { continue };
        let Content::Message(body) = read(&message) else { continue };
        if !matches!(body.kind, Kind::Image | Kind::Video | Kind::Document) || body.media.is_none() {
            continue;
        }
        sql!(b.c, "UPDATE message SET kind = ?, caption = coalesce(caption, text), text = NULL, rev = ? WHERE msg_id = ? AND kind = ?",
            body.kind as i64, b.rev, id, Kind::Text as i64)?;
        super::messages::add_files(b, id, &body)?;
        b.touch(chat);
        b.count("read_again_with_its_picture");
        changed += 1;
    }
    if let Some(last) = last {
        sql!(b.c, "INSERT INTO meta (key, value) VALUES ('headers_read_to', ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value", last)?;
    }
    Ok(changed)
}

#[cfg(test)]
mod tests {
    use crate::engine::ingest::tests::{ANA, edit, message, one, play, start, text};
    use crate::engine::store::sql::sql;
    use whatsapp_rust::buffa::{Message as _, MessageField};
    use whatsapp_rust::waproto::whatsapp as wa;

    #[tokio::test]
    async fn a_reply_an_older_version_could_not_show_becomes_a_text() {
        let (_folder, ingest) = start("reread").await;
        play(&ingest, &[message(ANA, ANA, "R1", 100, text("placeholder")), message(ANA, ANA, "R2", 110, text("other"))]).await;
        let reply = wa::Message {
            rich_response_message: MessageField::some(wa::AIRichResponseMessage {
                submessages: vec![wa::AIRichResponseSubMessage { message_text: Some("Hi there".into()), ..Default::default() }],
                ..Default::default()
            }),
            ..Default::default()
        };
        // As an older version stored it: "can't be shown", with the message kept.
        let raw = reply.encode_to_vec();
        ingest
            .write(move |b| {
                sql!(b.c, "UPDATE message SET kind = 17, text = NULL, details = '{\"fields\":[97]}', raw = ? WHERE wa_id = 'R1'", Some(raw.as_slice()))?;
                sql!(b.c, "UPDATE message SET kind = 17, raw = x'ff' WHERE wa_id = 'R2'")?;
                Ok(())
            })
            .await
            .expect("stored");

        let changed = ingest.write(super::texts).await.expect("read again");

        assert_eq!(changed, 1, "the one that can't be read stays");
        assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = 'R1' AND kind = 1 AND text = 'Hi there' AND details IS NULL").await, 1);
        assert_eq!(one(&ingest, "SELECT kind FROM message WHERE wa_id = 'R2'").await, 17);
        assert_eq!(ingest.write(super::texts).await.expect("again"), 0, "once is enough");

        // An edit with words this version reads makes it a text too (a Meta AI reply edited to the whole answer).
        play(&ingest, &[message(ANA, ANA, "E1", 120, edit("R2", "the whole answer"))]).await;
        assert_eq!(one(&ingest, "SELECT count(*) FROM message WHERE wa_id = 'R2' AND kind = 1 AND text = 'the whole answer'").await, 1);
    }

    /// C4: the group notice that recent messages were shared with new members, stored as "can't be
    /// shown" by an older version, becomes a notice with its count.
    #[tokio::test]
    async fn a_shared_history_notice_becomes_a_notice() {
        let (_folder, ingest) = start("reread-notice").await;
        play(&ingest, &[message(ANA, ANA, "H1", 100, text("placeholder"))]).await;
        let notice = wa::Message {
            message_history_notice: MessageField::some(wa::message::MessageHistoryNotice {
                message_history_metadata: MessageField::some(wa::message::MessageHistoryMetadata { message_count: Some(12), ..Default::default() }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let raw = notice.encode_to_vec();
        ingest
            .write(move |b| {
                sql!(b.c, "UPDATE message SET kind = 17, text = NULL, details = '{\"fields\":[102]}', raw = ? WHERE wa_id = 'H1'", Some(raw.as_slice()))?;
                Ok(())
            })
            .await
            .expect("stored");
        assert_eq!(ingest.write(super::texts).await.expect("read again"), 1);
        let found = "SELECT count(*) FROM message WHERE wa_id = 'H1' AND kind = 16 AND text IS NULL
                     AND json_extract(details, '$.type') = 'history_shared' AND json_extract(details, '$.count') = 12";
        assert_eq!(one(&ingest, found).await, 1);
    }

    /// C5 retest: a business template with a picture above its words, stored as words by an older
    /// version, becomes that picture with the words as its caption and a file to download; a new one
    /// arrives that way.
    #[tokio::test]
    async fn a_template_with_a_picture_shows_the_picture() {
        use wa::__buffa::oneof::message::template_message::{Format, hydrated_four_row_template::Title};
        let picture = wa::message::ImageMessage {
            mimetype: Some("image/jpeg".into()),
            direct_path: Some("/v/t62.7118-24/x".into()),
            media_key: Some(vec![7; 32]),
            file_sha256: Some(vec![1; 32]),
            file_enc_sha256: Some(vec![2; 32]),
            file_length: Some(1234),
            width: Some(800),
            height: Some(400),
            ..Default::default()
        };
        let template = wa::Message {
            template_message: MessageField::some(wa::message::TemplateMessage {
                format: Some(Format::HydratedFourRowTemplate(Box::new(wa::message::template_message::HydratedFourRowTemplate {
                    hydrated_content_text: Some("A deal for you".into()),
                    hydrated_footer_text: Some("Reply STOP".into()),
                    title: Some(Title::ImageMessage(Box::new(picture))),
                    ..Default::default()
                }))),
                ..Default::default()
            }),
            ..Default::default()
        };
        let (_folder, ingest) = start("reread-header").await;
        play(&ingest, &[message(ANA, ANA, "T1", 100, text("A deal for you"))]).await;
        let raw = template.encode_to_vec();
        ingest
            .write(move |b| {
                sql!(b.c, "UPDATE message SET raw = ? WHERE wa_id = 'T1'", Some(raw.as_slice()))?;
                Ok(())
            })
            .await
            .expect("stored as words");

        assert_eq!(ingest.write(super::texts).await.expect("read again"), 1);
        let found = "SELECT count(*) FROM message AS m JOIN media AS f ON f.msg_id = m.msg_id
                     WHERE m.wa_id = 'T1' AND m.kind = 2 AND m.text IS NULL AND m.caption = 'A deal for you' AND f.width = 800 AND f.direct_path IS NOT NULL";
        assert_eq!(one(&ingest, found).await, 1, "a picture with its words and a file to download");
        assert_eq!(ingest.write(super::texts).await.expect("again"), 0, "once is enough");

        play(&ingest, &[message(ANA, ANA, "T2", 200, template)]).await;
        let new = "SELECT count(*) FROM message AS m JOIN media AS f ON f.msg_id = m.msg_id WHERE m.wa_id = 'T2' AND m.kind = 2 AND m.caption = 'A deal for you' AND m.raw IS NOT NULL";
        assert_eq!(one(&ingest, new).await, 1, "a new one too, its footer still in its raw");
    }
}
