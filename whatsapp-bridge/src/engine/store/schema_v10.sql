-- Version 10 (plan-09 C4, the rest). A step never changes after it shipped: add a version 11.

-- Who a message mentions, as WhatsApp sent it (UX-CHAT-73): JSON {"ids": [...], "all": true}, or NULL.
-- Messages stored before this have none; the app finds their "@number"s itself.
ALTER TABLE message ADD COLUMN mentions TEXT;

-- Group notices that read "Someone …" whose person People asked the phone for again (C4 retest).
-- 1 asked, waiting for the answer; 2 the phone answered, but without the person: never asked again;
-- 3 the phone didn't answer: may be asked again another day.
CREATE TABLE notice_ask (
  msg_id   INTEGER PRIMARY KEY REFERENCES message (msg_id) ON DELETE CASCADE,
  state    INTEGER NOT NULL,
  asked_ms INTEGER NOT NULL
) STRICT;
-- A call's notice has the call's ID as its message ID now: a reaction or a reply names a call by it
-- (C4 retest 2: reactions to calls waited for a message with the call's ID, which was there as
-- "call-" and the ID). Their reactions move to the call, the waiting rows go, then the IDs lose "call-".
INSERT INTO reaction (msg_id, sender_key, emoji, ts_ms)
SELECT c.msg_id, r.sender_key, r.emoji, r.ts_ms
FROM message AS c
JOIN message AS w ON w.chat_id = c.chat_id AND w.wa_id = substr(c.wa_id, 6) AND w.kind = 0
JOIN reaction AS r ON r.msg_id = w.msg_id
WHERE c.kind = 16 AND c.wa_id LIKE 'call-%'
ON CONFLICT (msg_id, sender_key) DO UPDATE SET emoji = excluded.emoji, ts_ms = excluded.ts_ms WHERE excluded.ts_ms > ts_ms;

DELETE FROM message
WHERE kind = 0 AND msg_id IN (SELECT w.msg_id FROM message AS c
                              JOIN message AS w ON w.chat_id = c.chat_id AND w.wa_id = substr(c.wa_id, 6) AND w.kind = 0
                              WHERE c.kind = 16 AND c.wa_id LIKE 'call-%');

UPDATE message SET wa_id = substr(wa_id, 6)
WHERE kind = 16 AND wa_id LIKE 'call-%'
  AND NOT EXISTS (SELECT 1 FROM message AS o WHERE o.chat_id = message.chat_id AND o.sender_key = message.sender_key
                  AND o.wa_id = substr(message.wa_id, 6));