-- Version 14 (plan-09 stage D1, 2026-12-26): sending text. A step never changes after it shipped: add a version 15.

-- What the user typed in a chat and didn't send (UX-CHAT-22), kept across restarts, as on the phone.
CREATE TABLE draft (
  chat_id  INTEGER PRIMARY KEY REFERENCES chat (chat_id) ON DELETE CASCADE,
  text     TEXT NOT NULL,
  saved_ms INTEGER NOT NULL
) STRICT;

-- Groups: only admins can send (`announce`), and the user is no longer a member (`not_member`). The
-- message box says so instead of offering to write (plan D1).
ALTER TABLE chat ADD COLUMN announce INTEGER NOT NULL DEFAULT 0;
ALTER TABLE chat ADD COLUMN not_member INTEGER NOT NULL DEFAULT 0;

-- The server's answer about each group has both: every group is asked about once more, as version 4 did.
UPDATE chat SET members_known = 0 WHERE kind = 1 AND members_known <> 0;
