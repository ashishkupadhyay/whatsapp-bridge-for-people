-- Version 20 (plan-09 phase E, 2026-12-31): a file's key time. A step never changes after it shipped: add a version 21.

-- When the sender's key for a file was made, in seconds (`media_key_timestamp`), as a received message
-- carries it and as the media server answers an upload from this PC. A forwarded copy sends it, as the
-- phone does, and its upload age comes from it. 0: not known (files stored before this step).
ALTER TABLE media ADD COLUMN key_at_s INTEGER NOT NULL DEFAULT 0;