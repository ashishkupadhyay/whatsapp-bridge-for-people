-- Version 16 (plan-09, disappearing messages, 2026-12-26): messages go at their time. A step never changes after it shipped: add a version 17.

-- "Keep in chat" on the phone: a kept message stays when its time is up, until the keep is undone.
-- `kept`: 0 not kept, 1 kept, 2 not known. `kept_ts_ms` is the time of the newest keep or undo, so an
-- older one that comes later changes nothing.
ALTER TABLE message ADD COLUMN kept INTEGER NOT NULL DEFAULT 0;
ALTER TABLE message ADD COLUMN kept_ts_ms INTEGER NOT NULL DEFAULT 0;

-- The pass that removes ended messages reads only rows with a time; a removed one loses its time.
UPDATE message SET expires_ms = 0 WHERE expires_ms > 0 AND deleted_for_me = 1;

-- Versions before this one dropped every keep. A message with a time that is already here may be kept
-- on the phone, so it is never removed until a keep or an undo for it comes (deleting too little is
-- better than deleting a kept message).
UPDATE message SET kept = 2 WHERE expires_ms > 0;
CREATE INDEX message_ends ON message (expires_ms) WHERE expires_ms > 0;

-- Files in the media folder whose message went: deleted once the core knows the folder, then forgotten.
CREATE TABLE left_file (
  name TEXT PRIMARY KEY
) STRICT, WITHOUT ROWID;
