-- Version 4 (plan-09 stage C3a). A step never changes after it shipped: add a version 5.

-- When a file was downloaded or last shown: the media folder drops the oldest first (decision 6).
ALTER TABLE media ADD COLUMN used_ms INTEGER NOT NULL DEFAULT 0;
CREATE INDEX media_here ON media (used_ms) WHERE state = 2;
-- Nothing was downloaded before this version, and "downloading" is never stored.
UPDATE media SET state = 0, local_path = NULL WHERE state <> 0;

-- Each group's members once more, with the names the server sends for them (C2 retest: most group
-- senders had no name). One request per 50 groups, as for a new link.
UPDATE chat SET members_known = 0 WHERE kind = 1 AND members_known <> 0;