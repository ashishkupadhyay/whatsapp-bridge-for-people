-- Version 2 (plan-09 stage C2). A step never changes after it shipped: add a version 3.

-- What changed since a revision is found by these, without reading every chat (C1 retest: 20 to 30 ms
-- a read once the store was full).
CREATE INDEX chat_changes ON chat (rev);
CREATE INDEX person_changes ON person (rev);

-- The first name from the phone's contacts. Group previews use it, as the phone does ("Ana: hi").
ALTER TABLE person ADD COLUMN first_name TEXT;

-- The contacts came without it so far: the phone is asked for them again (`app_state::BEHIND`).
UPDATE app_state_version SET version = -1 WHERE collection = 'critical_unblock_low';
