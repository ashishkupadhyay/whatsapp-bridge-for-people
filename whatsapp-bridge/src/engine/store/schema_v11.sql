-- Version 11 (plan-09 C4 follow-up, 2026-12-25). A step never changes after it shipped: add a version 12.

-- Old group notices that read "Someone ..." (UX-CHAT-68, schema 9) for a group made, renamed or
-- described: WhatsApp's server says who made the group and who set its name and description now in
-- use. 1: the group has such notices, and is asked about when the user opens it, once
-- (`session::notices`); 2: asked. The answer names the person where its time matches the notice
-- (`groups::who_did_it`). 0: nothing to ask.
ALTER TABLE chat ADD COLUMN notices_ask INTEGER NOT NULL DEFAULT 0;

UPDATE chat SET notices_ask = 1
WHERE kind = 1 AND chat_id IN (
    SELECT chat_id FROM message
    WHERE kind = 16 AND sender_key = 0 AND json_valid(details) AND json_extract(details, '$.by') = 'unknown'
      AND json_extract(details, '$.type') IN ('GROUP_CREATE', 'GROUP_CHANGE_SUBJECT', 'GROUP_CHANGE_DESCRIPTION'));
