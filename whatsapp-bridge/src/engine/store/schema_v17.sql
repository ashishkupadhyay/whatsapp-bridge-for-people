-- Version 17 (plan-09 stage D2b, 2026-12-26): changing a message from this PC. A step never changes after it shipped: add a version 18.

-- A change to a message (a reaction, an edit, a delete, a star, a pin) waits in the outbox like a text.
-- `msg_id`: the message it changes. `sent_id`: the ID the library gave the change when it went, which
-- WhatsApp's ack carries. `wa_id` stays unique: for a change it is "change:" and its `outbox_id`.
ALTER TABLE outbox ADD COLUMN msg_id INTEGER;
ALTER TABLE outbox ADD COLUMN sent_id TEXT;
CREATE INDEX outbox_target ON outbox (msg_id) WHERE msg_id IS NOT NULL;
CREATE INDEX outbox_sent ON outbox (sent_id) WHERE sent_id IS NOT NULL;

-- An ack that came before its change was marked as gone: kept a few minutes for it.
CREATE TABLE early_ack (
  sent_id TEXT PRIMARY KEY,
  error   INTEGER,
  ts_ms   INTEGER,
  at_ms   INTEGER NOT NULL
) STRICT, WITHOUT ROWID;

-- What WhatsApp didn't take, for the app's notice ("Couldn't react to this message."). Only the
-- newest few are kept.
CREATE TABLE refusal (
  refusal_id INTEGER PRIMARY KEY,
  chat_id    INTEGER NOT NULL,
  msg_id     INTEGER NOT NULL,
  kind       INTEGER NOT NULL,
  at_ms      INTEGER NOT NULL
) STRICT;

-- Pinned messages (as on the phone: up to 3 a chat, for 24 hours, 7 or 30 days). `pinned` 0 is an
-- unpin, kept so that an older pin that comes later changes nothing. `ts_ms` is the pin's or unpin's
-- own time.
CREATE TABLE pin (
  msg_id    INTEGER PRIMARY KEY REFERENCES message (msg_id) ON DELETE CASCADE,
  pinned    INTEGER NOT NULL,
  pinned_by INTEGER NOT NULL,
  ts_ms     INTEGER NOT NULL,
  ends_ms   INTEGER NOT NULL
) STRICT;

-- Groups where only admins may change the settings, which include pinning (WhatsApp's "locked";
-- `chat.locked` is the user's own chat lock).
ALTER TABLE chat ADD COLUMN admins_settings INTEGER NOT NULL DEFAULT 0;

-- The server's answer about each group has it: every group is asked about once more, as version 14 did.
UPDATE chat SET members_known = 0 WHERE kind = 1 AND members_known <> 0;
-- A change of the disappearing-messages timer is the chat's line also over older messages, as on Android
-- (D2b, `batch::TIMER_NOTICES`, copied here as it is on 27 Dec): the chats whose newest timer notice is newer
-- than their line take it, and their time.
UPDATE chat SET
    last_msg_id = (
        SELECT n.msg_id FROM message AS n WHERE n.chat_id = chat.chat_id AND n.kind = 16 AND n.deleted_for_me = 0
          AND json_extract(n.details, '$.type') IN ('ephemeral', 'CHANGE_EPHEMERAL_SETTING')
        ORDER BY n.ts_ms DESC, n.msg_id DESC LIMIT 1),
    last_ts_ms = max(last_ts_ms, (
        SELECT n.ts_ms FROM message AS n WHERE n.chat_id = chat.chat_id AND n.kind = 16 AND n.deleted_for_me = 0
          AND json_extract(n.details, '$.type') IN ('ephemeral', 'CHANGE_EPHEMERAL_SETTING')
        ORDER BY n.ts_ms DESC, n.msg_id DESC LIMIT 1))
WHERE last_msg_id IS NOT NULL AND EXISTS (
    SELECT 1 FROM message AS n WHERE n.chat_id = chat.chat_id AND n.kind = 16 AND n.deleted_for_me = 0
      AND json_extract(n.details, '$.type') IN ('ephemeral', 'CHANGE_EPHEMERAL_SETTING')
      AND (n.ts_ms, n.msg_id) > (SELECT l.ts_ms, l.msg_id FROM message AS l WHERE l.msg_id = chat.last_msg_id));