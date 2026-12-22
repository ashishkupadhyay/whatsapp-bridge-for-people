-- Version 5 (plan-09 C3a retest and stage C3b). A step never changes after it shipped: add a version 6.

-- The larger preview some links and documents carry on WhatsApp's own media servers, encrypted with
-- the message's key (C3a retest: the small one in the message looked poor beside the phone's).
CREATE TABLE preview (
  msg_id      INTEGER PRIMARY KEY REFERENCES message (msg_id) ON DELETE CASCADE,
  direct_path TEXT NOT NULL,
  media_key   BLOB NOT NULL,
  sha256      BLOB,
  enc_sha256  BLOB NOT NULL,
  width       INTEGER,
  height      INTEGER,
  local_path  TEXT,                                -- in the media folder once here
  state       INTEGER NOT NULL DEFAULT 0           -- as media.state: 0 remote, 2 here, 3 failed, 4 expired
) STRICT;

-- Profile photos (C3b): the small one of a person (kind 0) or a group (kind 1), asked for only when
-- on the screen, at most once a day unless WhatsApp says it changed.
CREATE TABLE picture (
  kind       INTEGER NOT NULL,
  owner_id   INTEGER NOT NULL,                     -- person_id or chat_id
  picture_id TEXT,                                 -- WhatsApp's ID of the photo; NULL: none, or hidden
  local_path TEXT,                                 -- in the avatars folder once here
  asked_ms   INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (kind, owner_id)
) STRICT, WITHOUT ROWID;
