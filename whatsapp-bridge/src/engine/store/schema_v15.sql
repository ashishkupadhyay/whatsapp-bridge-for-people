-- Version 15 (plan-09 stage D2, 2026-12-26): drafts in the chat list, and replies. A step never changes after it shipped: add a version 16.

-- The chat list shows a draft as the phone does, "Draft: …" with its time, from when the user left the
-- chat with it (D1 test): what is typed meanwhile is saved too, but the row doesn't move while typing.
ALTER TABLE draft ADD COLUMN listed_text TEXT;
ALTER TABLE draft ADD COLUMN listed_ms INTEGER NOT NULL DEFAULT 0;
-- The message a draft replies to (UX-CHAT-22: the reply bar comes back with the draft, also after a restart).
ALTER TABLE draft ADD COLUMN quoted_msg_id INTEGER;
UPDATE draft SET listed_text = text, listed_ms = saved_ms;