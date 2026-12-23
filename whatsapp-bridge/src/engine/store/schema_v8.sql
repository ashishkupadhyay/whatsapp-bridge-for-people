-- Version 8 (plan-09 C3c, 2026-12-23). A step never changes after it shipped: add a version 9.

-- How far WhatsApp checked a business's name, as the newest live message from it said (the envelope's
-- "verified_level"): 2 "high", the blue badge, when the name shows as the chat's title (UX-CHAT-61);
-- 1 "low"; 0 unknown or never said. The phone's history doesn't carry it, so a business known only
-- from history stays 0 until it sends again. A new verified name sets it back to 0.
ALTER TABLE person ADD COLUMN verified_level INTEGER NOT NULL DEFAULT 0;