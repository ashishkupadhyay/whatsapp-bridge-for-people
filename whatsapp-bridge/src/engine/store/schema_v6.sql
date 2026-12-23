-- Version 6 (plan-09 C3b retest 3). A step never changes after it shipped: add a version 7.

-- When a received file last failed for good (state 4, the phone no longer has it, or state 5, its
-- new copy can't be opened), Unix ms: the app says so at once, after a restart too, and asks the
-- phone again only when the user taps "Try again", 30 s after the phone's last answer at the soonest.
ALTER TABLE media ADD COLUMN failed_ms INTEGER NOT NULL DEFAULT 0;

-- A file the phone no longer had was remembered for this run only: from now on, for good.
UPDATE media SET failed_ms = CAST(unixepoch('subsec') * 1000 AS INTEGER) WHERE state = 4;

-- WhatsApp's server sends a partly hidden number ("+91·······61") as the name of a group member
-- whose number is hidden from the user, and version 5 kept it as the name they chose. It is no name
-- (identity::masked_number): digits and a mask, and nothing but a number's signs besides. It shows,
-- without "~", only for someone with no name and no number the app knows.
ALTER TABLE person ADD COLUMN hidden_number TEXT;
UPDATE person SET hidden_number = trim(push_name, ' ~'), push_name = NULL
 WHERE push_name GLOB '*[·•∙●…*]*' AND push_name GLOB '*[0-9]*[0-9]*'
   AND NOT push_name GLOB '*[^0-9+ ~()·•∙●…*   -]*'; -- and the no-break and thin spaces
