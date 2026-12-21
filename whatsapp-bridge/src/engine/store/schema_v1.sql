-- WhatsApp data of one account, version 1 (plan-03's schema with plan-09's changes).
-- Every account has its own file, so IDs need no account column (ARCH-DATA-03).
-- Times are UTC Unix milliseconds, 0 when missing (ARCH-DATA-04). STRICT keeps text out of them.
-- Messages are ordered by (ts_ms, msg_id) everywhere (REL-TIME-02).

CREATE TABLE person (                              -- one per human; person 0 is the user
  person_id     INTEGER PRIMARY KEY AUTOINCREMENT,
  lid           TEXT,                              -- the current IDs; person_jid has every one
  pn            TEXT,
  saved_name    TEXT,                              -- shown first, then the two below (ADR-006)
  verified_name TEXT,
  push_name     TEXT,
  avatar_id     TEXT,
  rev           INTEGER NOT NULL DEFAULT 0
) STRICT;
INSERT INTO person (person_id) VALUES (0);

CREATE TABLE person_jid (                          -- every ID a person was seen under (REL-INGEST-09)
  jid       TEXT PRIMARY KEY,                      -- no device part
  person_id INTEGER NOT NULL REFERENCES person (person_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX person_jid_person ON person_jid (person_id);

CREATE TABLE chat (
  chat_id             INTEGER PRIMARY KEY AUTOINCREMENT,
  kind                INTEGER NOT NULL,            -- 0 person, 1 group, 2 broadcast list
  person_id           INTEGER UNIQUE REFERENCES person (person_id), -- kind 0: name and IDs are there
  jid                 TEXT UNIQUE,                 -- the other kinds
  title               TEXT,                        -- the other kinds
  avatar_id           TEXT,
  last_msg_id         INTEGER,                     -- the newest message to show in the chat list
  last_ts_ms          INTEGER NOT NULL DEFAULT 0,  -- its time; without one last_phone_ts_ms or a notice's
  last_phone_ts_ms    INTEGER NOT NULL DEFAULT 0,  -- the phone's newest, to find gaps (REL-GAP-01)
  unread              INTEGER NOT NULL DEFAULT 0,  -- unread_older + received after (read_ts_ms, read_msg_id)
  unread_older        INTEGER NOT NULL DEFAULT 0,  -- the phone's count when the history was made
  read_ts_ms          INTEGER NOT NULL DEFAULT 0,
  read_msg_id         INTEGER NOT NULL DEFAULT 0,
  marked_unread       INTEGER NOT NULL DEFAULT 0,
  pinned_ts_ms        INTEGER NOT NULL DEFAULT 0,  -- 0 not pinned
  muted_until_ms      INTEGER NOT NULL DEFAULT 0,  -- 0 not muted, -1 for good
  archived            INTEGER NOT NULL DEFAULT 0,
  locked              INTEGER NOT NULL DEFAULT 0,
  folder              INTEGER NOT NULL DEFAULT 0,  -- 0 nothing to show, 1 chat list, 2 archived, 3 locked
  ephemeral_expiry_s  INTEGER NOT NULL DEFAULT 0,
  cleared_before_ms   INTEGER NOT NULL DEFAULT 0,  -- cleared or deleted: messages up to here stay away
  deleted_ms          INTEGER NOT NULL DEFAULT 0,  -- tombstone: late history can't bring it back
  history_complete    INTEGER NOT NULL DEFAULT 0,  -- the phone has nothing older (REL-SYNC-06)
  members_known       INTEGER NOT NULL DEFAULT 0,  -- groups: 1 WhatsApp's server gave the list, 2 it was asked
  rev                 INTEGER NOT NULL DEFAULT 0,  -- goes up on any change
  CHECK ((person_id IS NULL) <> (jid IS NULL))
) STRICT;
CREATE INDEX chat_list ON chat (folder, pinned_ts_ms DESC, last_ts_ms DESC, chat_id DESC);

CREATE TABLE merged_chat (                         -- became part of another one: one person had two IDs
  chat_id INTEGER PRIMARY KEY,
  into_id INTEGER NOT NULL,
  rev     INTEGER NOT NULL
) STRICT;

CREATE TABLE merged_person (                       -- became one with somebody else
  person_id INTEGER PRIMARY KEY,
  rev       INTEGER NOT NULL
) STRICT;

CREATE TABLE member (                              -- who is in a group now
  chat_id   INTEGER NOT NULL REFERENCES chat (chat_id) ON DELETE CASCADE,
  person_id INTEGER NOT NULL,
  role      INTEGER NOT NULL DEFAULT 0,            -- 0 member, 1 admin, 2 creator
  PRIMARY KEY (chat_id, person_id)
) STRICT, WITHOUT ROWID;

-- A change can arrive before its message: a receipt, reaction, star, edit or delete. It makes the
-- row, and the message fills it when it comes. Until then the row is kind 0 and isn't shown, or has
-- ts_source 3 if there is something to show.
CREATE TABLE message (
  msg_id            INTEGER PRIMARY KEY,           -- from meta: in order of arrival, never used again
  chat_id           INTEGER NOT NULL REFERENCES chat (chat_id) ON DELETE CASCADE,
  sender_key        INTEGER NOT NULL,              -- person_id, 0 me
  wa_id             TEXT NOT NULL,
  ts_ms             INTEGER NOT NULL DEFAULT 0,    -- WhatsApp's time (REL-TIME-01)
  ts_source         INTEGER NOT NULL DEFAULT 0,    -- 0 server, 1 this PC while pending, 2 missing, 3 the change's
  local_ts_ms       INTEGER NOT NULL,              -- when this PC first stored it
  kind              INTEGER NOT NULL,              -- content.rs lists them
  text              TEXT,
  caption           TEXT,
  details           TEXT,                          -- JSON, what else its kind needs
  raw               BLOB,                          -- as received, if this version can't show all of it
  forwarded         INTEGER NOT NULL DEFAULT 0,
  quoted_wa_id      TEXT,
  quoted_sender_key INTEGER,
  quoted_kind       INTEGER,
  quoted_preview    TEXT,
  ack               INTEGER NOT NULL DEFAULT 0,    -- 0 pending, 1 server, 2 delivered, 3 read, 4 played
  send_error        INTEGER,
  edited_ts_ms      INTEGER NOT NULL DEFAULT 0,
  expires_ms        INTEGER NOT NULL DEFAULT 0,    -- disappearing message: when it goes, 0 never
  revoked           INTEGER NOT NULL DEFAULT 0,    -- deleted for everyone, its content cleared
  starred           INTEGER NOT NULL DEFAULT 0,
  deleted_for_me    INTEGER NOT NULL DEFAULT 0,    -- never shown again, its content cleared
  rev               INTEGER NOT NULL DEFAULT 0,
  UNIQUE (chat_id, sender_key, wa_id)              -- one row per message (REL-INGEST-02)
) STRICT;
CREATE INDEX message_page ON message (chat_id, ts_ms);
CREATE INDEX message_quoted_sender ON message (quoted_sender_key) WHERE quoted_sender_key IS NOT NULL;

CREATE TABLE media (
  msg_id          INTEGER PRIMARY KEY REFERENCES message (msg_id) ON DELETE CASCADE,
  mime            TEXT,
  file_name       TEXT,
  size            INTEGER,
  width           INTEGER,
  height          INTEGER,
  duration_ms     INTEGER,
  waveform        BLOB,
  hd              INTEGER NOT NULL DEFAULT 0,      -- the HD copy replaced the standard one
  direct_path     TEXT,
  media_key       BLOB,
  file_sha256     BLOB,
  file_enc_sha256 BLOB,
  local_path      TEXT,
  state           INTEGER NOT NULL DEFAULT 0       -- 0 remote, 1 downloading, 2 here, 3 failed, 4 expired
) STRICT;

CREATE TABLE thumbnail (
  msg_id INTEGER PRIMARY KEY REFERENCES message (msg_id) ON DELETE CASCADE,
  jpeg   BLOB NOT NULL
) STRICT;

CREATE TABLE reaction (
  msg_id     INTEGER NOT NULL REFERENCES message (msg_id) ON DELETE CASCADE,
  sender_key INTEGER NOT NULL,
  emoji      TEXT NOT NULL,                        -- empty: taken back
  ts_ms      INTEGER NOT NULL,
  PRIMARY KEY (msg_id, sender_key)
) STRICT, WITHOUT ROWID;

CREATE TABLE receipt (                             -- who got it and when (REL-TIME-04)
  msg_id       INTEGER NOT NULL REFERENCES message (msg_id) ON DELETE CASCADE,
  recipient_id INTEGER NOT NULL,
  type         INTEGER NOT NULL,                   -- 2 delivered, 3 read, 4 played
  ts_ms        INTEGER NOT NULL,
  PRIMARY KEY (msg_id, recipient_id, type)
) STRICT, WITHOUT ROWID;

CREATE TABLE outbox (                              -- sends that survive a restart (REL-SEND-01)
  outbox_id       INTEGER PRIMARY KEY,             -- the order within a chat
  wa_id           TEXT NOT NULL UNIQUE,            -- made before the first try, kept on retries
  chat_id         INTEGER NOT NULL REFERENCES chat (chat_id) ON DELETE CASCADE,
  kind            INTEGER NOT NULL,                -- text, media, reaction, edit, revoke, chat state
  payload         BLOB NOT NULL,
  state           INTEGER NOT NULL DEFAULT 0,
  attempts        INTEGER NOT NULL DEFAULT 0,
  next_attempt_ms INTEGER NOT NULL DEFAULT 0,
  created_ms      INTEGER NOT NULL,
  last_error      INTEGER
) STRICT;
CREATE INDEX outbox_chat ON outbox (chat_id, outbox_id);

CREATE TABLE app_state_version (                   -- how far the phone's changes are applied
  collection TEXT PRIMARY KEY,
  version    INTEGER NOT NULL,                     -- -1: some were missed, all have to come again
  applied_ms INTEGER NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE sync_state (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE applied_change (                      -- the newest change the phone made (REL-STATE-02)
  action INTEGER NOT NULL,                         -- app_state.rs lists them
  id     INTEGER NOT NULL,                         -- the chat or message it is about
  ts_ms  INTEGER NOT NULL,
  PRIMARY KEY (action, id)
) STRICT, WITHOUT ROWID;

CREATE TABLE history_chunk (                       -- history from the phone that isn't stored yet
  chunk_id  INTEGER PRIMARY KEY,
  sync_type INTEGER NOT NULL,
  size      INTEGER NOT NULL,                      -- unpacked
  done      INTEGER NOT NULL DEFAULT 0,            -- conversations stored so far
  tries     INTEGER NOT NULL DEFAULT 0,            -- since the last progress
  packed    BLOB NOT NULL
) STRICT;

CREATE TABLE counter (                             -- numbers only (REL-OBS-01)
  day   INTEGER NOT NULL,
  name  TEXT NOT NULL,
  value INTEGER NOT NULL,
  PRIMARY KEY (day, name)
) STRICT, WITHOUT ROWID;

CREATE TABLE meta (
  key   TEXT PRIMARY KEY,
  value INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
INSERT INTO meta VALUES ('next_msg_id', 1), ('next_rev', 1);

-- Search, kept in step by triggers so that no write can forget it (ARCH-DATA-12). The index holds
-- no copy of the text.
CREATE VIRTUAL TABLE message_fts USING fts5 (
  text, caption, file_name,
  content = '', contentless_delete = 1, tokenize = 'unicode61 remove_diacritics 2'
);
CREATE TRIGGER message_fts_insert AFTER INSERT ON message
WHEN NEW.text IS NOT NULL OR NEW.caption IS NOT NULL BEGIN
  INSERT INTO message_fts (rowid, text, caption) VALUES (NEW.msg_id, NEW.text, NEW.caption);
END;
CREATE TRIGGER message_fts_update AFTER UPDATE OF text, caption ON message
WHEN NEW.text IS NOT OLD.text OR NEW.caption IS NOT OLD.caption BEGIN
  INSERT OR REPLACE INTO message_fts (rowid, text, caption, file_name)
  VALUES (NEW.msg_id, NEW.text, NEW.caption, (SELECT file_name FROM media WHERE msg_id = NEW.msg_id));
END;
CREATE TRIGGER message_fts_delete AFTER DELETE ON message BEGIN
  DELETE FROM message_fts WHERE rowid = OLD.msg_id;
END;
CREATE TRIGGER media_fts_insert AFTER INSERT ON media WHEN NEW.file_name IS NOT NULL BEGIN
  INSERT OR REPLACE INTO message_fts (rowid, text, caption, file_name)
  SELECT msg_id, text, caption, NEW.file_name FROM message WHERE msg_id = NEW.msg_id;
END;
CREATE TRIGGER media_fts_update AFTER UPDATE OF file_name ON media
WHEN NEW.file_name IS NOT OLD.file_name BEGIN
  INSERT OR REPLACE INTO message_fts (rowid, text, caption, file_name)
  SELECT msg_id, text, caption, NEW.file_name FROM message WHERE msg_id = NEW.msg_id;
END;
CREATE TRIGGER media_fts_delete AFTER DELETE ON media WHEN OLD.file_name IS NOT NULL BEGIN
  INSERT OR REPLACE INTO message_fts (rowid, text, caption)
  SELECT msg_id, text, caption FROM message WHERE msg_id = OLD.msg_id;
END;
