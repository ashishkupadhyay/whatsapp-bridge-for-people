-- Version 19 (plan-09 stage D4b, 2026-12-27): files the user sends from this PC. A step never changes after it shipped: add a version 20.

-- A photo, video, document or voice note the user sends is a message with its `media` row, as a
-- received one has, and its file is copied into People's media folder. It waits in the outbox like a
-- text (kind 11, `outgoing.rs`). Its encrypted copy waits in the account's "outgoing" folder until the
-- message is acked, deleted or revoked: a restart or a lost connection uploads that same file again,
-- which is what lets the media server resume. The key and hashes are here, so that a copy that is gone
-- is made again, the same, from the file in the media folder. `copy` 0 is the message's file, 1 its HD
-- copy, which goes as a second message under `wa_id` (UX-CHAT-35) after the first's ack. An HD copy
-- keeps no copy in the media folder (its `local_name` is empty): only its encrypted file.
CREATE TABLE upload (
  msg_id          INTEGER NOT NULL REFERENCES message (msg_id) ON DELETE CASCADE,
  copy            INTEGER NOT NULL,
  wa_id           TEXT NOT NULL,
  media_type      INTEGER NOT NULL,           -- the library's: 0 image, 1 video, 2 audio, 3 document
  local_name      TEXT NOT NULL,              -- the file in the media folder
  enc_name        TEXT NOT NULL,              -- its encrypted copy in the outgoing folder
  file_len        INTEGER NOT NULL,
  enc_len         INTEGER NOT NULL,
  media_key       BLOB NOT NULL,
  file_sha256     BLOB NOT NULL,
  file_enc_sha256 BLOB NOT NULL,
  sidecar         BLOB,                       -- audio and video: for playing while it downloads
  width           INTEGER,                    -- an HD copy's own sides; NULL: the message's
  height          INTEGER,
  url             TEXT,
  direct_path     TEXT,
  uploaded_ms     INTEGER NOT NULL DEFAULT 0, -- 0: not on the media server yet
  key_at_s        INTEGER NOT NULL DEFAULT 0,
  tries           INTEGER NOT NULL DEFAULT 0, -- failed tries on an up connection
  next_ms         INTEGER NOT NULL DEFAULT 0,
  stopped         INTEGER NOT NULL DEFAULT 0, -- 1 the user cancelled, 2 the media server refused it
  PRIMARY KEY (msg_id, copy)
) STRICT, WITHOUT ROWID;
CREATE INDEX upload_waiting ON upload (next_ms) WHERE uploaded_ms = 0 AND stopped = 0;
